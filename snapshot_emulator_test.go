package dalgo2rtdb

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

func snapshotOptions() Options {
	return Options{SnapshotCache: &SnapshotCacheConfig{
		MaxEntries: 8,
		MaxBytes:   64 << 10,
		TTL:        time.Minute,
	}}
}

func snapshotEmulator(t *testing.T, opts Options, transport http.RoundTripper) dal.DB {
	t.Helper()
	db, err := newDBWithOptions(testContext(t), snapshotEmulatorConfig(t), opts, transport)
	must(t, err)
	return db
}

func snapshotEmulatorConfig(t *testing.T) Config {
	t.Helper()
	host := os.Getenv("FIREBASE_DATABASE_EMULATOR_HOST")
	if host == "" && os.Getenv("DALGO_RTDB_REQUIRE_EMULATOR") == "1" {
		t.Fatal("required FIREBASE_DATABASE_EMULATOR_HOST is missing")
	}
	if host == "" {
		t.Skip("FIREBASE_DATABASE_EMULATOR_HOST is absent")
	}
	return Config{
		ID: t.Name(), ProjectID: demoProject, DatabaseURL: host + "/?ns=" + demoProject + "-default-rtdb",
	}
}

type snapshotWireResult struct {
	method, path, ifNoneMatch, ifMatch, etag, print string
	status, bytes                                   int
}

// Each operation below completes before inspecting this recorder. Retain
// response sizes and selected metadata from synthetic requests.
type snapshotWire struct{ requests []snapshotWireResult }

func (w *snapshotWire) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	w.requests = append(w.requests, snapshotWireResult{
		method: req.Method, path: req.URL.Path, ifNoneMatch: req.Header.Get("If-None-Match"),
		ifMatch: req.Header.Get("If-Match"), etag: resp.Header.Get("ETag"),
		print: req.URL.Query().Get("print"), status: resp.StatusCode, bytes: len(body),
	})
	return resp, nil
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:revalidate-every-retained-snapshot
func TestEmulatorSnapshotCache(t *testing.T) {
	opts := snapshotOptions()
	opts.SnapshotCache.IncludePath = func(path string) bool { return strings.HasPrefix(path, "cacheRecords/") }
	var wire snapshotWire
	reader := snapshotEmulator(t, opts, &wire)
	admin := snapshotEmulator(t, Options{}, http.DefaultTransport)
	ctx := testContext(t)
	parent := key("cacheRecords", "parent")
	child := record.NewKeyWithParentAndID(parent, "items", "child")
	value := strings.Repeat("x", 4096)
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(parent, map[string]string{"value": value})))
	if got := readMap(t, ctx, reader, parent)["value"]; got != value {
		t.Fatal("cold read received the wrong value")
	}
	if len(wire.requests) != 1 {
		t.Fatal("cold read did not issue exactly one request")
	}
	first := wire.requests[0]
	if first.method != http.MethodGet || first.status != http.StatusOK ||
		first.ifNoneMatch != "" || first.etag == "" || first.bytes < len(value) {
		t.Fatalf("unexpected cold read: %+v", first)
	}
	must(t, reader.RunReadonlyTransaction(ctx, func(ctx context.Context, tx dal.ReadTransaction) error {
		data := map[string]string{}
		if err := tx.Get(ctx, record.NewRecordWithData(parent, data)); err != nil {
			return err
		}
		if data["value"] != value {
			return fmt.Errorf("transaction saw the wrong value")
		}
		return nil
	}))
	if len(wire.requests) != 2 {
		t.Fatal("transaction did not issue exactly one revalidation")
	}
	reused := wire.requests[1]
	if reused.ifNoneMatch != first.etag || reused.status != http.StatusNotModified || reused.bytes != 0 {
		t.Fatalf("expected empty 304 for the plain read's ETag, got %+v", reused)
	}
	t.Logf("cold GET %d bytes, unchanged transaction GET HTTP %d and %d bytes", first.bytes, reused.status, reused.bytes)

	must(t, writes(admin).Set(ctx, record.NewRecordWithData(child, map[string]int{"count": 1})))
	nested := readMap(t, ctx, reader, parent)["items"].(map[string]any)
	if _, ok := nested["child"]; !ok {
		t.Fatal("parent cache did not observe a child write")
	}
	changed := wire.requests[2]
	if changed.ifNoneMatch != first.etag || changed.status != http.StatusOK || changed.etag == "" ||
		changed.etag == first.etag || changed.bytes <= first.bytes {
		t.Fatalf("unexpected changed response: %+v", changed)
	}

	readMap(t, ctx, reader, child)
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(parent, map[string]string{"value": value})))
	expectIs(t, reader.Get(ctx, record.NewRecordWithData(child, &map[string]int{})), record.ErrRecordNotFound)
	deleted := wire.requests[4]
	if deleted.ifNoneMatch == "" || deleted.bytes != len("null") || deleted.etag == "" {
		t.Fatalf("child cache did not observe parent replacement: %+v", deleted)
	}
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(child, map[string]int{"count": 2})))
	if got := fmt.Sprint(readMap(t, ctx, reader, child)["count"]); got != "2" {
		t.Fatal("cache did not observe record recreation")
	}

	// A conflicting CAS must retry against the fresh subtree even though both
	// attempts are eligible for the shared cache.
	attempts := 0
	startCAS := len(wire.requests)
	must(t, reader.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		attempts++
		data := map[string]int{}
		if err := tx.Get(ctx, record.NewRecordWithData(child, data)); err != nil {
			return err
		}
		if attempts == 1 {
			if err := writes(admin).Set(ctx, record.NewRecordWithData(child, map[string]int{"count": 10})); err != nil {
				return err
			}
		}
		data["count"]++
		return tx.Set(ctx, record.NewRecordWithData(child, data))
	}))
	cas := wire.requests[startCAS:]
	if attempts != 2 || len(cas) != 4 || cas[0].status != http.StatusNotModified ||
		cas[1].status != http.StatusPreconditionFailed || cas[2].status != http.StatusOK ||
		cas[3].status != http.StatusOK || cas[3].ifMatch == "" || cas[3].print != "" ||
		cas[3].bytes != len(`{"count":11}`) || cas[3].etag != "" {
		t.Fatalf("unexpected conditional write sequence: attempts=%d requests=%+v", attempts, cas)
	}
	t.Logf("conditional PUT success HTTP %d echoed %d bytes with no ETag", cas[3].status, cas[3].bytes)
	if got := fmt.Sprint(readMap(t, ctx, reader, child)["count"]); got != "11" {
		t.Fatal("cache did not observe the successful conditional write")
	}
	after := wire.requests[len(wire.requests)-1]
	if after.ifNoneMatch != cas[3].ifMatch || after.status != http.StatusOK {
		t.Fatalf("cache used an unobserved write ETag: %+v", after)
	}

	outside := key("cacheExcluded", "record")
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(outside, map[string]string{"value": value})))
	for range 2 {
		readMap(t, ctx, reader, outside)
		last := wire.requests[len(wire.requests)-1]
		if last.ifNoneMatch != "" || last.etag != "" {
			t.Fatalf("excluded plain Get issued a conditional request: %+v", last)
		}
	}
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:enforce-emulator-rules
// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:enforce-service-identity-at-dispatch
func TestEmulatorRulesIdentity(t *testing.T) {
	t.Run("RulesUID", func(t *testing.T) {
		exerciseEmulatorRulesIdentity(t, func(opts *Options, uid string) { opts.RulesUID = uid })
	})
	t.Run("ServiceUID", func(t *testing.T) {
		exerciseEmulatorRulesIdentity(t, func(opts *Options, uid string) { opts.ServiceUID = uid })
	})
}

func exerciseEmulatorRulesIdentity(t *testing.T, setUID func(*Options, string)) {
	t.Helper()
	opts := snapshotOptions()
	setUID(&opts, "scoped-cache-test")
	var wire snapshotWire
	scoped := snapshotEmulator(t, opts, &wire)
	admin := snapshotEmulator(t, Options{}, http.DefaultTransport)
	ctx := testContext(t)
	state := key("cacheRuleControl", "allow")
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(state, true)))
	const collection = "cacheRuleRecords"
	item := func(id string, count int) record.Record { return rec(collection, id, map[string]int{"count": count}) }
	must(t, writes(admin).Set(ctx, item("locked", 5)))
	must(t, writes(scoped).SetMulti(ctx, []record.Record{item("a", 1), item("b", 2)}))
	if len(wire.requests) != 1 {
		t.Fatalf("allowed batch made %d requests, want one", len(wire.requests))
	}
	if patch := wire.requests[0]; patch.method != http.MethodPatch || patch.print != "silent" ||
		patch.status != http.StatusNoContent || patch.bytes != 0 {
		t.Fatalf("expected one silent PATCH with HTTP 204 and no response body: %+v", patch)
	}
	expectCount := func(db dal.DB, id, count string) {
		t.Helper()
		if got := fmt.Sprint(readMap(t, ctx, db, key(collection, id))["count"]); got != count {
			t.Fatalf("record %s got count %s, want %s", id, got, count)
		}
	}
	expectCount(scoped, "a", "1")
	must(t, scoped.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		return tx.Set(ctx, item("a", 3))
	}))
	expectCount(scoped, "a", "3")
	expectIs(t, scoped.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		return tx.Set(ctx, item("locked", 99))
	}), ErrBackend)
	last := wire.requests[len(wire.requests)-1]
	if last.method != http.MethodPut || last.ifMatch == "" || last.status != http.StatusUnauthorized {
		t.Fatalf("expected the rules to reject a conditional PUT: %+v", last)
	}
	expectCount(admin, "locked", "5")
	for _, invalid := range []record.Record{
		rec("cacheRuleDenied", "outside", map[string]int{"count": 9}),
		rec(collection, "b", map[string]bool{"invalid": true}),
	} {
		start := len(wire.requests)
		expectIs(t, writes(scoped).SetMulti(ctx, []record.Record{item("a", 9), invalid}), ErrBackend)
		patch := wire.requests[start:]
		if len(patch) != 1 || patch[0].method != http.MethodPatch || patch[0].path != "/.json" ||
			patch[0].status != http.StatusUnauthorized {
			t.Fatalf("expected one denied root PATCH: %+v", patch)
		}
	}
	expectCount(admin, "a", "3")
	expectCount(admin, "b", "2")
	exists(t, ctx, admin, key("cacheRuleDenied", "outside"), false)

	otherOpts := snapshotOptions()
	setUID(&otherOpts, "different-cache-test")
	var otherWire snapshotWire
	other := snapshotEmulator(t, otherOpts, &otherWire)
	expectIs(t, other.Get(ctx, item("a", 0)), ErrBackend)
	if len(otherWire.requests) != 1 || otherWire.requests[0].ifNoneMatch != "" ||
		otherWire.requests[0].status != http.StatusUnauthorized {
		t.Fatalf("the independent handle must begin without a validator: %+v", otherWire.requests)
	}
	must(t, writes(admin).Set(ctx, record.NewRecordWithData(state, false)))
	var dst map[string]int
	expectIs(t, scoped.Get(ctx, rec(collection, "a", &dst)), ErrBackend)
	if dst != nil {
		t.Fatal("failed revalidation populated the record from the cache")
	}
	last = wire.requests[len(wire.requests)-1]
	if last.ifNoneMatch == "" || last.status != http.StatusUnauthorized {
		t.Fatalf("expected revocation to reject a matching conditional GET: %+v", last)
	}
	expectCount(admin, "a", "3")
}

func TestEmulatorConcurrentSnapshotCache(t *testing.T) {
	db := snapshotEmulator(t, snapshotOptions(), http.DefaultTransport)
	ctx := testContext(t)
	type counter struct {
		Value int `json:"value"`
	}
	makeRecord := func(value *counter) record.Record { return rec("cacheRecords", "race", value) }
	must(t, writes(db).Set(ctx, makeRecord(&counter{})))
	var workers sync.WaitGroup
	for range 3 {
		workers.Go(func() {
			for range 4 {
				err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
					var state counter
					if err := tx.Get(ctx, makeRecord(&state)); err != nil {
						return err
					}
					state.Value++
					return tx.Set(ctx, makeRecord(&state))
				}, dal.TxWithAttempts(25))
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 3 {
		workers.Go(func() {
			last := 0
			for range 12 {
				var state counter
				if err := db.Get(ctx, makeRecord(&state)); err != nil {
					t.Error(err)
					return
				}
				if state.Value < last {
					t.Errorf("a successive read regressed from %d to %d", last, state.Value)
					return
				}
				last = state.Value
			}
		})
	}
	workers.Wait()
	var final counter
	must(t, db.Get(ctx, makeRecord(&final)))
	if final.Value != 12 {
		t.Fatalf("concurrent increments produced %d, want 12", final.Value)
	}
}
