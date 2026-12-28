package dalgo2rtdb

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

func TestQueryResponseLimitConfig(t *testing.T) {
	cfg := snapshotFixture(t)
	for _, limits := range []map[string]int64{
		{"observations": -1}, {"": 10}, {"nested/collection": 10},
		{"private%2Fpath": 0}, {"\xff": 20},
	} {
		db, err := newDBWithOptions(t.Context(), cfg, Options{QueryResponseLimits: limits}, http.DefaultTransport)
		if db != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected invalid configuration, got %v", err)
		}
		if strings.Contains(err.Error(), "private") {
			t.Fatalf("configuration error exposed a path: %v", err)
		}
	}
}

func queryFixtureConfig(server *httptest.Server) Config {
	return Config{
		ID: "query", ProjectID: demoProject,
		DatabaseURL: strings.TrimPrefix(server.URL, "http://") + "/?ns=" + demoProject,
	}
}

type measuredQueryBody struct {
	io.ReadCloser
	read   int64
	closed bool
}

func (b *measuredQueryBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	return n, err
}

func (b *measuredQueryBody) Close() error {
	b.closed = true
	return b.ReadCloser.Close()
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:bound-query-responses-before-sdk-buffering
func TestQueryResponseLimitHTTP(t *testing.T) {
	const collection = "private segment/tenant/observations"
	const content = "private response value"
	body := []byte(fmt.Sprintf(`{"a":{"value":%q},"b":{"value":%q}}`, content, strings.Repeat("q", 4096)))
	size := int64(len(body))
	var compressed bytes.Buffer
	compressor := gzip.NewWriter(&compressed)
	_, err := compressor.Write(body)
	must(t, err)
	must(t, compressor.Close())
	tests := []struct {
		name     string
		limit    int64
		encoding string
		status   int
		wantRead int64
		wantErr  error
	}{
		{name: "known below", limit: math.MaxInt64, wantRead: size},
		{name: "known exact", limit: size, wantRead: size},
		{name: "known overflow", limit: size - 1, wantErr: ErrQueryResponseTooLarge},
		{name: "chunked exact", limit: size, encoding: "chunked", wantRead: size},
		{name: "chunked overflow", limit: 256, encoding: "chunked", wantRead: 257, wantErr: ErrQueryResponseTooLarge},
		{name: "gzip exact", limit: size, encoding: "gzip", wantRead: size},
		{name: "gzip overflow", limit: 256, encoding: "gzip", wantRead: 257, wantErr: ErrQueryResponseTooLarge},
		{name: "retryable status overflow", limit: 256, encoding: "chunked", status: http.StatusServiceUnavailable,
			wantRead: 257, wantErr: ErrQueryResponseTooLarge},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				calls.Add(1)
				params := req.URL.Query()
				if req.Method != http.MethodGet || req.URL.Path != "/"+collection+".json" ||
					params.Get("orderBy") != `"$key"` || params.Get("limitToFirst") != "2" {
					t.Error("query did not reach the native bounded key GET")
				}
				wire := body
				if test.encoding == "gzip" {
					if req.Header.Get("Accept-Encoding") != "gzip" || int64(compressed.Len()) >= test.limit {
						t.Error("expected compressed payload smaller than the configured limit")
					}
					w.Header().Set("Content-Encoding", "gzip")
					wire = compressed.Bytes()
				}
				w.Header().Set("Content-Type", "application/json")
				if test.encoding != "chunked" {
					w.Header().Set("Content-Length", strconv.Itoa(len(wire)))
				}
				if test.status != 0 {
					w.Header().Set("Retry-After", "30")
					w.WriteHeader(test.status)
				}
				if test.encoding == "chunked" {
					w.(http.Flusher).Flush()
				}
				_, _ = w.Write(wire)
			}))
			defer server.Close()
			var bodies []*measuredQueryBody
			transport := rtFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := http.DefaultTransport.RoundTrip(req)
				if err != nil {
					return nil, err
				}
				if (test.encoding != "") != (resp.ContentLength == -1) ||
					(test.encoding == "gzip") != resp.Uncompressed {
					t.Error("fixture did not produce the expected HTTP response framing")
				}
				measured := &measuredQueryBody{ReadCloser: resp.Body}
				bodies = append(bodies, measured)
				resp.Body = measured
				return resp, nil
			})
			ctx := testContext(t)
			db, err := newDBWithOptions(ctx, queryFixtureConfig(server), Options{
				QueryResponseLimits: map[string]int64{"private segment": test.limit},
			}, transport)
			must(t, err)
			query := queryBuilder(collection, dal.DocumentID(), 2).SelectIntoRecord(rowFactory(collection))
			if test.wantErr == nil {
				if got := rowKeys(t, ctx, db, query); !slices.Equal(got, []string{"a", "b"}) {
					t.Fatalf("expected the full page, got %v", got)
				}
			} else {
				reader, err := db.ExecuteQueryToRecordsReader(ctx, query)
				expectIs(t, err, test.wantErr)
				if reader != nil || err.Error() != ErrQueryResponseTooLarge.Error() {
					t.Fatalf("overflow should return a redacted error and no reader, got %v, %v", reader, err)
				}
			}
			if calls.Load() != 1 || len(bodies) != 1 || !bodies[0].closed || bodies[0].read != test.wantRead {
				t.Fatalf("want one closed response with %d bytes read, got %d calls and bodies %+v", test.wantRead, calls.Load(), bodies)
			}
		})
	}
}

func TestQueryResponseLimitKeepsOrdinarySDKErrors(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusForbidden)
		}
		_, _ = io.WriteString(w, `{"error":"private response text"}`)
	}))
	defer server.Close()
	ctx := testContext(t)
	db, err := NewDBWithOptions(ctx, queryFixtureConfig(server), Options{QueryResponseLimits: map[string]int64{"items": 256}})
	must(t, err)
	q := queryBuilder("items", dal.DocumentID(), 2).SelectIntoRecord(rowFactory("items"))
	reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
	expectIs(t, err, ErrBackend)
	if reader != nil || err.Error() != "rtdb: backend request failed: bounded query returned HTTP 403" || calls.Load() != 2 {
		t.Fatalf("expected one ordinary SDK retry and a redacted 403 error, got %v, %v and %d requests", reader, err, calls.Load())
	}
}

func TestQueryResponseLimitCancellation(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadline=%t", deadline), func(t *testing.T) {
			var calls atomic.Int32
			started, stopped := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if calls.Add(1) == 1 {
					_, _ = io.WriteString(w, `{"a":`)
					w.(http.Flusher).Flush()
					close(started)
					<-req.Context().Done()
					close(stopped)
					return
				}
				_, _ = io.WriteString(w, `{"a":{"value":"working"}}`)
			}))
			defer server.Close()
			parent := testContext(t)
			db, err := NewDBWithOptions(parent, queryFixtureConfig(server), Options{QueryResponseLimits: map[string]int64{"items": 256}})
			must(t, err)
			var ctx context.Context
			var cancel context.CancelFunc
			want := context.Canceled
			if deadline {
				ctx, cancel = context.WithTimeout(parent, time.Second)
				want = context.DeadlineExceeded
			} else {
				ctx, cancel = context.WithCancel(parent)
				go func() {
					select {
					case <-started:
						cancel()
					case <-ctx.Done():
					}
				}()
			}
			defer cancel()
			q := queryBuilder("items", dal.DocumentID(), 2).SelectIntoRecord(rowFactory("items"))
			reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
			expectIs(t, err, want)
			if reader != nil || calls.Load() != 1 {
				t.Fatalf("expected no reader and one GET on cancellation, got %v and %d requests", reader, calls.Load())
			}
			select {
			case <-stopped:
			case <-parent.Done():
				t.Fatal("server request remained active after cancellation")
			}
			if got := rowKeys(t, parent, db, q); !slices.Equal(got, []string{"a"}) {
				t.Fatalf("subsequent query did not recover: %v", got)
			}
		})
	}
}

func TestEmulatorQueryResponseLimit(t *testing.T) {
	const root, selected, unselected = "byteLimited", "byteLimited/tenant/items", "byteHistory/byteLimited/items"
	ctx := testContext(t)
	opts := snapshotOptions()
	opts.GetMultiConcurrency = 2
	opts.QueryResponseLimits = map[string]int64{root: 128, "byteHistory": 0}
	var conditionals atomic.Int32
	var queries atomic.Int32
	transport := rtFunc(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("If-None-Match") != "" {
			conditionals.Add(1)
		}
		if req.URL.Query().Get("orderBy") != "" {
			queries.Add(1)
		}
		return http.DefaultTransport.RoundTrip(req)
	})
	db := snapshotEmulator(t, opts, transport)
	// Later caller changes should affect neither explicit nor absent limits.
	opts.QueryResponseLimits[root] = 0
	opts.QueryResponseLimits["byteHistory"] = 1
	large := strings.Repeat("x", 4096)
	must(t, writes(db).SetMulti(ctx, []record.Record{
		rec(selected, "a", map[string]string{"value": "small"}),
		rec(selected, "b", map[string]string{"value": large}),
		rec(unselected, "a", map[string]string{"value": large}),
	}))
	q := queryBuilder(selected, dal.DocumentID(), 2).SelectIntoRecord(rowFactory(selected))
	reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
	expectIs(t, err, ErrQueryResponseTooLarge)
	if reader != nil || queries.Load() != 1 {
		t.Fatalf("expected the first query to fail without a reader or retry, got %v and %d requests", reader, queries.Load())
	}
	history := queryBuilder(unselected, dal.DocumentID(), 2).SelectIntoRecord(rowFactory(unselected))
	if got := rowKeys(t, ctx, db, history); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("unexpected history response %v", got)
	}
	if readMap(t, ctx, db, key(selected, "b"))["value"] != large {
		t.Fatal("byte limit affected the exact-path record read")
	}
	var smallRead, largeRead map[string]string
	must(t, db.GetMulti(ctx, []record.Record{rec(selected, "a", &smallRead), rec(selected, "b", &largeRead)}))
	if smallRead["value"] != "small" || largeRead["value"] != large {
		t.Fatal("byte limit affected GetMulti")
	}
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		r := rec(selected, "b", &map[string]string{})
		if err := tx.Get(ctx, r); err != nil {
			return err
		}
		if dst := r.Data().(*map[string]string); (*dst)["value"] != large {
			return errors.New("byte limit affected the transaction snapshot")
		}
		return tx.Set(ctx, rec(selected, "b", map[string]string{"value": "compact"}))
	}))
	if conditionals.Load() != 2 {
		t.Fatalf("GetMulti and transaction should each revalidate the cached record, got %d conditional reads", conditionals.Load())
	}
	if got := rowKeys(t, ctx, db, q); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("query did not recover after the oversized record was replaced: %v", got)
	}
}
