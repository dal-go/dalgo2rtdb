package dalgo2rtdb

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

func TestGetMultiConcurrencyOptions(t *testing.T) {
	cfg := snapshotFixture(t)
	for _, limit := range []int{-1, maxGetMultiConcurrency + 1} {
		_, err := NewDBWithOptions(t.Context(), cfg, Options{GetMultiConcurrency: limit})
		expectIs(t, err, ErrInvalidConfig)
	}
	for _, limit := range []int{0, 1, maxGetMultiConcurrency} {
		_, err := NewDBWithOptions(t.Context(), cfg, Options{GetMultiConcurrency: limit})
		must(t, err)
	}
	for _, limit := range []int{0, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			requests := 0
			db, err := newDBWithOptions(t.Context(), cfg, Options{GetMultiConcurrency: limit}, rtFunc(func(req *http.Request) (*http.Response, error) {
				requests++
				resp := jsonResponse(req, `null`)
				if requests == 2 {
					resp.StatusCode = http.StatusForbidden
				}
				return resp, nil
			}))
			must(t, err)
			a, b, c := rec("multi", "a", nil), rec("multi", "b", nil), rec("multi", "c", nil)
			expectIs(t, db.GetMulti(t.Context(), []record.Record{a, b, c}), ErrBackend)
			must(t, a.Error())
			if a.Exists() {
				t.Fatal("missing record was marked present")
			}
			expectIs(t, b.Error(), ErrBackend)
			must(t, c.Error())
			if requests != 2 {
				t.Fatalf("serial GetMulti issued %d requests, want two", requests)
			}
		})
	}
}

func TestParallelGetMultiReturnsFirstErrorAndJoins(t *testing.T) {
	secondFinished := make(chan struct{})
	lastStarted := make(chan struct{})
	lastDone := make(chan struct{})
	db, err := newDBWithOptions(t.Context(), snapshotFixture(t), Options{GetMultiConcurrency: 4}, rtFunc(func(req *http.Request) (*http.Response, error) {
		resp := jsonResponse(req, `{"count":1}`)
		switch req.URL.Path {
		case "/multi/a.json":
			return resp, nil
		case "/multi/b.json":
			for _, gate := range []<-chan struct{}{secondFinished, lastStarted} {
				select {
				case <-gate:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			resp.StatusCode = http.StatusForbidden
			return resp, nil
		case "/multi/c.json":
			resp.StatusCode = http.StatusUnauthorized
			close(secondFinished)
			return resp, nil
		case "/multi/d.json":
			close(lastStarted)
			<-req.Context().Done()
			close(lastDone)
			return nil, req.Context().Err()
		default:
			return nil, fmt.Errorf("unexpected test path")
		}
	}))
	must(t, err)
	var first, b, c, d map[string]int
	firstRecord := rec("multi", "a", &first)
	secondRecord := rec("multi", "b", &b)
	thirdRecord := rec("multi", "c", &c)
	lastRecord := rec("multi", "d", &d)
	err = db.GetMulti(testContext(t), []record.Record{firstRecord, secondRecord, thirdRecord, lastRecord})
	expectIs(t, err, ErrBackend)
	if !strings.Contains(err.Error(), "HTTP 403") {
		t.Fatalf("GetMulti returned the wrong failure: %v", err)
	}
	expectIs(t, secondRecord.Error(), ErrBackend)
	must(t, thirdRecord.Error())
	must(t, lastRecord.Error())
	if first["count"] != 1 || b != nil || c != nil || d != nil {
		t.Fatal("GetMulti applied a result beyond the successful prefix")
	}
	select {
	case <-lastDone:
	default:
		t.Fatal("GetMulti returned before the last request stopped")
	}
}

func TestParallelGetMultiInvalidKeyStopsScheduling(t *testing.T) {
	var requests atomic.Int32
	db, err := newDBWithOptions(t.Context(), snapshotFixture(t), Options{GetMultiConcurrency: 4}, rtFunc(func(req *http.Request) (*http.Response, error) {
		requests.Add(1)
		return jsonResponse(req, `null`), nil
	}))
	must(t, err)
	valid := rec("multi", "a", nil)
	invalid := rec("multi", "bad/id", nil)
	skipped := rec("multi", "c", nil)
	expectIs(t, db.GetMulti(t.Context(), []record.Record{valid, invalid, skipped}), ErrInvalidKey)
	must(t, valid.Error())
	if valid.Exists() {
		t.Fatal("missing record was marked present")
	}
	expectIs(t, invalid.Error(), ErrInvalidKey)
	must(t, skipped.Error())
	expectIs(t, db.GetMulti(t.Context(), []record.Record{nil, skipped}), ErrInvalidKey)
	if requests.Load() != 1 {
		t.Fatalf("issued %d requests before invalid keys, want one", requests.Load())
	}
}

func TestParallelGetMultiCancellation(t *testing.T) {
	var active atomic.Int32
	started := make(chan struct{}, 2)
	db, err := newDBWithOptions(t.Context(), snapshotFixture(t), Options{GetMultiConcurrency: 2}, rtFunc(func(req *http.Request) (*http.Response, error) {
		active.Add(1)
		defer active.Add(-1)
		started <- struct{}{}
		<-req.Context().Done()
		return nil, req.Context().Err()
	}))
	must(t, err)
	deadline := testContext(t)
	ctx, cancel := context.WithCancel(deadline)
	defer cancel()
	a, b, c := rec("multi", "a", nil), rec("multi", "b", nil), rec("multi", "c", nil)
	result := make(chan error, 1)
	go func() { result <- db.GetMulti(ctx, []record.Record{a, b, c}) }()
	for range 2 {
		select {
		case <-started:
		case <-deadline.Done():
			t.Fatal("two GETs did not reach the barrier")
		}
	}
	cancel()
	select {
	case err := <-result:
		expectIs(t, err, context.Canceled)
	case <-deadline.Done():
		t.Fatal("GetMulti did not return after cancellation")
	}
	expectIs(t, a.Error(), context.Canceled)
	must(t, b.Error())
	must(t, c.Error())
	if active.Load() != 0 {
		t.Fatal("GetMulti returned with in-flight reads")
	}
}

func TestParallelGetMultiKeepsTransactionScope(t *testing.T) {
	var requests atomic.Int32
	db, err := newDBWithOptions(t.Context(), snapshotFixture(t), Options{GetMultiConcurrency: 4}, rtFunc(func(req *http.Request) (*http.Response, error) {
		requests.Add(1)
		if req.URL.Path != "/multi/a.json" {
			t.Errorf("transaction requested %s", req.URL.Path)
		}
		return jsonResponse(req, `{"count":1}`), nil
	}))
	must(t, err)
	one, duplicate := map[string]int{}, map[string]int{}
	a, b := rec("multi", "a", one), rec("multi", "a", duplicate)
	c := rec("multi", "c", nil)
	err = db.RunReadonlyTransaction(t.Context(), func(ctx context.Context, tx dal.ReadTransaction) error {
		return tx.GetMulti(ctx, []record.Record{a, b, c})
	})
	expectIs(t, err, dal.ErrNotSupported)
	if one["count"] != 1 || duplicate["count"] != 1 || requests.Load() != 1 {
		t.Fatal("transactional GetMulti did not reuse one pinned snapshot")
	}
}
