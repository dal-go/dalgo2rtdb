package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

func TestEmulatorWriteResponseLoss(t *testing.T) {
	reader := emulatorDB(t, http.DefaultTransport)
	for _, test := range []struct {
		name      string
		method    string
		cancel    bool
		transact  bool
		putStatus int
	}{
		{name: "conditional-put", method: http.MethodPut, transact: true},
		{name: "conditional-put-canceled", method: http.MethodPut, cancel: true, transact: true},
		{name: "unconditional-set", method: http.MethodPut},
		{name: "unconditional-batch", method: http.MethodPatch},
		{name: "conditional-503-after-dispatch", method: http.MethodPut, transact: true, putStatus: 503},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := testContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			dispatches := 0
			db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method != test.method {
					return http.DefaultTransport.RoundTrip(req)
				}
				dispatches++
				if test.transact && req.Header.Get("If-Match") == "" {
					t.Error("conditional transaction sent no ETag")
				}
				resp, err := http.DefaultTransport.RoundTrip(req)
				if err != nil {
					return nil, err
				}
				must(t, resp.Body.Close())
				if test.cancel {
					cancel()
				}
				if test.putStatus > 0 {
					resp.StatusCode = test.putStatus
					resp.Body = io.NopCloser(strings.NewReader("discarded reply"))
					return resp, nil
				}
				return nil, io.ErrUnexpectedEOF
			}))
			r := rec("faults", test.name, map[string]int{"revision": 1})
			calls := 0
			var err error
			switch {
			case test.transact:
				err = db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
					calls++
					return tx.Insert(ctx, r)
				})
			case test.method == http.MethodPatch:
				err = writes(db).SetMulti(ctx, []record.Record{r})
			default:
				err = writes(db).Set(ctx, r)
			}
			expectIs(t, err, ErrCommitUnknown)
			if test.cancel {
				expectIs(t, err, context.Canceled)
			}
			if dispatches != 1 || (test.transact && calls != 1) {
				t.Fatalf("ambiguous request was replayed: %d dispatches, %d worker calls", dispatches, calls)
			}
			exists(t, testContext(t), reader, r.Key(), true)
		})
	}
}

func TestMutationTransportClosesRejectedRequestBody(t *testing.T) {
	transport := mutationTransport{base: rtFunc(func(*http.Request) (*http.Response, error) {
		t.Error("rejected request was dispatched")
		return nil, ErrBackend
	})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"untracked", context.Background(), ErrCommitUnknown},
		{"replay", context.WithValue(context.Background(), mutationKey{}, &mutation{dispatched: true}), ErrCommitUnknown},
		{"canceled", context.WithValue(ctx, mutationKey{}, &mutation{}), context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := &trackedRequestBody{Reader: strings.NewReader("true")}
			req, err := http.NewRequestWithContext(test.ctx, http.MethodPut, "http://localhost:19121/test.json", body)
			must(t, err)
			_, err = transport.RoundTrip(req)
			expectIs(t, err, test.want)
			if !body.closed {
				t.Error("rejected request body was not closed")
			}
		})
	}
}

type trackedRequestBody struct {
	io.Reader
	closed bool
}

func (b *trackedRequestBody) Close() error {
	b.closed = true
	return nil
}

func TestEmulatorCancellationAndMissingETag(t *testing.T) {
	var writesOnWire int
	db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet {
			writesOnWire++
		}
		resp, err := http.DefaultTransport.RoundTrip(req)
		if strings.Contains(req.URL.Path, "missing-etag") && resp != nil {
			resp.Header.Del("Etag")
		}
		return resp, err
	}))
	ctx := testContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	k := key("faults", "before-write-cancel")
	err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Insert(ctx, record.NewRecordWithData(k, map[string]int{"n": 1})); err != nil {
			return err
		}
		cancel()
		return nil
	})
	expectIs(t, err, context.Canceled)
	if errors.Is(err, ErrCommitUnknown) || writesOnWire != 0 {
		t.Fatal("cancellation before commit resulted in a write or an unknown outcome")
	}
	err = writes(db).Insert(testContext(t), rec("faults", "missing-etag", map[string]int{"n": 1}))
	expectIs(t, err, ErrBackend)
	if writesOnWire != 0 {
		t.Fatal("missing ETag permitted an unconditional write")
	}
}

func TestEmulatorReadOnlyAndAbort(t *testing.T) {
	db := emulatorDB(t, http.DefaultTransport)
	ctx := testContext(t)
	must(t, writes(db).Set(ctx, rec("readonly", "single", map[string]int{"n": 1})))
	err := db.RunReadonlyTransaction(ctx, func(ctx context.Context, tx dal.ReadTransaction) error {
		if !tx.Options().IsReadonly() {
			return errors.New("read-only flag missing")
		}
		if err := tx.Get(ctx, rec("readonly", "single", &map[string]any{})); err != nil {
			return err
		}
		return tx.Get(ctx, rec("readonly", "other", &map[string]any{}))
	})
	expectIs(t, err, dal.ErrNotSupported)

	rejected := errors.New("rejected by application")
	err = db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Delete(ctx, key("readonly", "single")); err != nil {
			return err
		}
		ok, err := tx.Exists(ctx, key("readonly", "single"))
		if err != nil || ok {
			return fmt.Errorf("staged deletion not visible: %v %w", ok, err)
		}
		return rejected
	})
	expectIs(t, err, rejected)
	exists(t, ctx, db, key("readonly", "single"), true)
}

func TestEmulatorRedactsBackendAndCodecErrors(t *testing.T) {
	const secret = "private-record-value-credential"
	db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
		status := http.StatusForbidden
		if req.URL.Query().Has("orderBy") {
			status = http.StatusBadRequest
		}
		return &http.Response{
			StatusCode: status,
			Body:       io.NopCloser(strings.NewReader(`{"error":"` + secret + `"}`)),
			Header:     make(http.Header),
		}, nil
	}))
	ctx := testContext(t)
	r := rec("invalid", "value", map[string]string{"key": secret})
	query := queryBuilder("indexed", dal.NewFieldRef("", "dueAt"), 1).
		WhereField("dueAt", dal.LessOrEqual, int64(10)).SelectIntoRecord(rowFactory("indexed"))
	_, queryErr := db.ExecuteQueryToRecordsReader(ctx, query)
	_, existsErr := db.Exists(ctx, r.Key())
	for _, test := range []struct {
		err    error
		status string
	}{
		{db.Get(ctx, r), "HTTP 403"}, {existsErr, "HTTP 403"},
		{writes(db).Delete(ctx, r.Key()), "HTTP 403"}, {queryErr, "HTTP 400"},
	} {
		expectIs(t, test.err, ErrBackend)
		if strings.Contains(test.err.Error(), secret) || !strings.Contains(test.err.Error(), test.status) {
			t.Fatal("backend error should preserve the numeric HTTP status and redact the response body")
		}
	}
	err := writes(db).Set(ctx, rec("invalid", "value", fmt.Errorf("%s", secret)))
	expectIs(t, err, ErrInvalidData)
	if strings.Contains(err.Error(), secret) {
		t.Fatal("invalid data error exposed a record value")
	}
}
