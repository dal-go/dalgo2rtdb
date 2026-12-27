package dalgo2rtdb

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dal-go/record"
)

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:preserve-ordered-results-with-overlapping-reads
func TestEmulatorParallelGetMulti(t *testing.T) {
	const collection = "cacheRuleRecords"
	const aID, bID, missingID = "parallel-a", "parallel-b", "parallel-missing"
	const aPath = "/" + collection + "/" + aID + ".json"
	const bPath = "/" + collection + "/" + bID + ".json"
	aStarted, bResponded := make(chan struct{}), make(chan struct{})
	var firstReleased atomic.Bool
	type response struct {
		conditional bool
		status      int
	}
	var mu sync.Mutex
	var active, peak int
	seen := map[string][]response{}
	barrier := true
	transport := rtFunc(func(req *http.Request) (*http.Response, error) {
		path := req.URL.Path
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()

		switch {
		case barrier && path == aPath:
			close(aStarted)
		case barrier && path == bPath && !firstReleased.Load():
			select {
			case <-aStarted:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			defer close(bResponded)
		case barrier && !firstReleased.Load():
			t.Error("third request started before the first result was released")
		}

		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			return resp, err
		}
		if barrier && path == aPath {
			select {
			case <-bResponded:
			case <-req.Context().Done():
				_ = resp.Body.Close()
				return nil, req.Context().Err()
			}
			firstReleased.Store(true)
		}
		mu.Lock()
		seen[path] = append(seen[path], response{req.Header.Get("If-None-Match") != "", resp.StatusCode})
		mu.Unlock()
		return resp, nil
	})
	opts := snapshotOptions()
	opts.GetMultiConcurrency = 2
	opts.RulesUID = "scoped-cache-test"
	reader := snapshotEmulator(t, opts, transport)
	admin := snapshotEmulator(t, Options{}, http.DefaultTransport)
	ctx := testContext(t)
	item := func(id string, count int) record.Record { return rec(collection, id, map[string]int{"count": count}) }
	must(t, writes(admin).Set(ctx, rec("cacheRuleControl", "allow", true)))
	must(t, writes(admin).SetMulti(ctx, []record.Record{item(aID, 1), item(bID, 2)}))
	must(t, writes(admin).Delete(ctx, key(collection, missingID)))

	shared := map[string]int{}
	a, b := rec(collection, aID, shared), rec(collection, bID, shared)
	absent := rec(collection, missingID, nil)
	must(t, reader.GetMulti(ctx, []record.Record{a, b, absent, absent}))
	if peak != 2 || active != 0 || !firstReleased.Load() {
		t.Fatalf("transport barrier observed peak=%d active=%d firstReleased=%v", peak, active, firstReleased.Load())
	}
	if shared["count"] != 2 || len(seen[aPath]) != 1 || len(seen[bPath]) != 1 {
		t.Fatal("parallel GetMulti did not apply exact-path results in order")
	}
	must(t, absent.Error())
	if absent.Exists() {
		t.Fatal("missing record was marked present")
	}
	t.Logf("transport barrier verified %d concurrent scoped GETs", peak)

	barrier = false
	seen = map[string][]response{}
	must(t, writes(admin).Set(ctx, item(bID, 3)))
	must(t, reader.GetMulti(ctx, []record.Record{a, b}))
	for path, status := range map[string]int{aPath: http.StatusNotModified, bPath: http.StatusOK} {
		got := seen[path]
		if len(got) != 1 || !got[0].conditional || got[0].status != status {
			t.Fatalf("expected conditional GET at %s with status %d, got %+v", path, status, got)
		}
	}
	if shared["count"] != 3 {
		t.Fatal("parallel GetMulti did not observe a changed cache entry")
	}

	disallowed := "parallelGetMultiDenied"
	must(t, writes(admin).Set(ctx, rec(disallowed, "outside", map[string]int{"count": 9})))
	var private map[string]int
	denied := rec(disallowed, "outside", &private)
	expectIs(t, reader.GetMulti(ctx, []record.Record{a, denied}), ErrBackend)
	must(t, a.Error())
	expectIs(t, denied.Error(), ErrBackend)
	outside := seen["/"+disallowed+"/outside.json"]
	if len(outside) != 1 || outside[0].status != http.StatusUnauthorized || private != nil {
		t.Fatal("scoped parallel GetMulti did not enforce read rules")
	}
}
