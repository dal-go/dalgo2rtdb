package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/dalgotest"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

const demoProject = "demo-dalgo2rtdb"

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func emulatorDB(t *testing.T, transport http.RoundTripper, namespaceSuffix ...string) dal.DB {
	t.Helper()
	host := os.Getenv("FIREBASE_DATABASE_EMULATOR_HOST")
	if host == "" && os.Getenv("DALGO_RTDB_REQUIRE_EMULATOR") == "1" {
		t.Fatal("required FIREBASE_DATABASE_EMULATOR_HOST is missing")
	}
	if host == "" {
		t.Skip("FIREBASE_DATABASE_EMULATOR_HOST is absent")
	}
	cfg := Config{
		ID:          t.Name(),
		ProjectID:   demoProject,
		DatabaseURL: "https://" + demoProject + "-default-rtdb.firebaseio.com",
		IndexedFields: map[string][]string{
			"indexed":  {"dueAt", "dueOrder"},
			"recovery": {"dueAt"},
			"tied":     {"dueAt"},
		},
	}
	if len(namespaceSuffix) != 0 {
		cfg.DatabaseURL = host + "/?ns=" + demoProject + "-" + namespaceSuffix[0]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := newDB(ctx, cfg, transport)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func key(collection, id string) *record.Key { return record.NewKeyWithID(collection, id) }

func rec(collection, id string, value any) record.Record {
	return record.NewRecordWithData(key(collection, id), value)
}

func writes(db dal.DB) dal.WriteSession { return db.(dal.WriteSession) }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectIs(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func readMap(t *testing.T, ctx context.Context, db dal.DB, k *record.Key) map[string]any {
	t.Helper()
	data := make(map[string]any)
	must(t, db.Get(ctx, record.NewRecordWithData(k, data)))
	return data
}

func exists(t *testing.T, ctx context.Context, db dal.DB, key *record.Key, want bool) {
	t.Helper()
	got, err := db.Exists(ctx, key)
	must(t, err)
	if got != want {
		t.Fatalf("exists got %v, want %v", got, want)
	}
}

func TestEmulatorConformance(t *testing.T) {
	dalgotest.RunConformance(t, func(t *testing.T) (dal.DB, func()) {
		return emulatorDB(t, http.DefaultTransport), nil
	})
}

func TestEmulatorRoundTripAndNamespace(t *testing.T) {
	first := emulatorDB(t, http.DefaultTransport)
	fresh := emulatorDB(t, http.DefaultTransport)
	other := emulatorDB(t, http.DefaultTransport, "other")
	ctx := testContext(t)

	type sample struct {
		Name  string  `json:"name"`
		Extra string  `json:"extra,omitempty"`
		Count int64   `json:"count"`
		Items []int   `json:"items,omitempty"`
		Null  *string `json:"null"`
	}
	r := rec("roundtrip", "ní-a+b", &sample{})
	expectIs(t, fresh.Get(ctx, r), record.ErrRecordNotFound)
	if r.Exists() {
		t.Fatal("missing record exists")
	}
	must(t, writes(first).Insert(ctx, rec("roundtrip", "ní-a+b", &sample{
		Name: "old", Extra: "clear me", Count: maxSafeInteger, Items: []int{1, 2},
	})))
	exists(t, ctx, other, r.Key(), false)
	must(t, fresh.Get(ctx, r))
	got := r.Data().(*sample)
	if got.Count != maxSafeInteger || !reflect.DeepEqual(got.Items, []int{1, 2}) || !r.Exists() {
		t.Fatalf("unexpected stored value %#v", got)
	}
	if _, found := readMap(t, ctx, fresh, r.Key())["null"]; found {
		t.Fatal("RTDB stored a null child")
	}
	expectIs(t, writes(first).Insert(ctx, rec("roundtrip", "ní-a+b", &sample{Name: "duplicate"})), record.ErrRecordExists)
	must(t, writes(first).Set(ctx, rec("roundtrip", "ní-a+b", &sample{Name: "new"})))
	must(t, fresh.Get(ctx, r))
	if got.Name != "new" || got.Extra != "" || got.Items != nil {
		t.Fatalf("old fields persist in reused destination: %#v", got)
	}
	expectIs(t, writes(first).Set(ctx, rec("roundtrip", "ní-a+b", nil)), ErrInvalidData)
	expectIs(t, writes(first).Set(ctx, rec("roundtrip", "ní-a+b", map[string]any{"n": maxSafeInteger + 1})), ErrInvalidData)
	must(t, writes(first).Delete(ctx, r.Key()))
	expectIs(t, fresh.Get(ctx, r), record.ErrRecordNotFound)
	if got.Name != "" {
		t.Fatalf("missing read did not clear the destination: %#v", got)
	}
}

func TestEmulatorNestedKeyAndPatch(t *testing.T) {
	db := emulatorDB(t, http.DefaultTransport)
	session := writes(db)
	ctx := testContext(t)
	parent := key("nested", "parent")
	child := record.NewKeyWithParentAndID(parent, "items", "11")
	alias := key("nested/parent/items", "11")
	must(t, session.Insert(ctx, record.NewRecordWithData(child, map[string]int{"value": 1})))
	exists(t, ctx, db, parent, true)
	exists(t, ctx, db, alias, true)
	must(t, session.Set(ctx, record.NewRecordWithData(parent, map[string]int{"revision": 1})))
	exists(t, ctx, db, child, false)
	must(t, session.Delete(ctx, parent))
	exists(t, ctx, db, parent, false)

	changes := []update.Update{
		update.ByFieldPath([]string{"nested", "x"}, 1),
		update.ByFieldPath([]string{"nested", "y"}, "yes"),
	}
	expectIs(t, session.Update(ctx, child, changes, dal.WithExistsPrecondition()), record.ErrRecordNotFound)
	exists(t, ctx, db, child, false)
	must(t, session.Update(ctx, child, changes))
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Update(ctx, alias, []update.Update{update.DeleteByFieldPath("nested", "x")}); err != nil {
			return err
		}
		return tx.Update(ctx, child, []update.Update{update.ByFieldPath([]string{"nested", "z"}, "added")})
	}))
	nested := readMap(t, ctx, db, child)["nested"].(map[string]any)
	if _, found := nested["x"]; found || nested["y"] != "yes" || nested["z"] != "added" {
		t.Fatalf("unexpected nested update: %#v", nested)
	}
	must(t, session.Delete(ctx, parent))
	exists(t, ctx, db, child, false)
	expectIs(t, session.Update(ctx, parent, changes, dal.WithLastUpdateTimePrecondition(time.Now())), dal.ErrNotSupported)
	expectIs(t, session.Update(ctx, child, []update.Update{update.ByFieldName("timestamp", update.ServerTimestamp)}), dal.ErrNotSupported)
	must(t, session.Update(ctx, child, []update.Update{
		update.ByFieldName("shape", map[string]any{"items": []any{"one", map[string]string{"label": "two"}}}),
	}))
	value := readMap(t, ctx, db, child)["shape"].(map[string]any)["items"]
	if !reflect.DeepEqual(value, []any{"one", map[string]any{"label": "two"}}) {
		t.Fatalf("unexpected complex field value: %#v", value)
	}
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Update(ctx, child, []update.Update{
			update.ByFieldPath([]string{"shape", "items", "1", "label"}, "updated"),
		}); err != nil {
			return err
		}
		var staged struct {
			Shape struct{ Items []any }
		}
		if err := tx.Get(ctx, record.NewRecordWithData(child, &staged)); err != nil {
			return err
		}
		if !reflect.DeepEqual(staged.Shape.Items, []any{"one", map[string]any{"label": "updated"}}) {
			return fmt.Errorf("unexpected staged array: %#v", staged.Shape.Items)
		}
		return nil
	}))
	value = readMap(t, ctx, db, child)["shape"].(map[string]any)["items"]
	if !reflect.DeepEqual(value, []any{"one", map[string]any{"label": "updated"}}) {
		t.Fatalf("unexpected conditional array field update: %#v", value)
	}
}

func TestEmulatorCreateAfterMissingRead(t *testing.T) {
	db := emulatorDB(t, http.DefaultTransport)
	ctx := testContext(t)
	k := key("test", "create-after-missing")
	var data struct{ Revision int }
	r := record.NewRecordWithData(k, &data)
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Get(ctx, r); !record.IsNotFound(err) {
			return fmt.Errorf("expected a missing record, got %v", err)
		}
		data.Revision = 1
		return tx.Set(ctx, r)
	}))
	data.Revision = 0
	must(t, db.Get(ctx, r))
	if data.Revision != 1 {
		t.Fatalf("got revision %d, want 1", data.Revision)
	}
}

func TestEmulatorStagedAndStoredArrayShapes(t *testing.T) {
	db := emulatorDB(t, http.DefaultTransport)
	ctx := testContext(t)
	k := key("test", "array-shapes")
	data := map[string]any{
		"dense":   map[string]string{"0": "a", "2": "c"},
		"sparse":  map[string]string{"0": "a", "4": "e"},
		"padded":  map[string]string{"0": "a", "01": "b"},
		"named":   map[string]string{"0": "a", "name": "b"},
		"leading": map[string]string{"1": "b"},
	}
	want := map[string]any{
		"dense":   []any{"a", nil, "c"},
		"sparse":  map[string]any{"0": "a", "4": "e"},
		"padded":  map[string]any{"0": "a", "01": "b"},
		"named":   map[string]any{"0": "a", "name": "b"},
		"leading": []any{nil, "b"},
	}
	var staged map[string]any
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Set(ctx, record.NewRecordWithData(k, data)); err != nil {
			return err
		}
		return tx.Get(ctx, record.NewRecordWithData(k, &staged))
	}))
	if !reflect.DeepEqual(staged, want) {
		t.Fatalf("unexpected staged shapes: %#v", staged)
	}
	if stored := readMap(t, ctx, db, k); !reflect.DeepEqual(stored, staged) {
		t.Fatalf("stored shapes differ from staged shapes: %#v", stored)
	}
}

func TestEmulatorAtomicBatchAndInvalidInputs(t *testing.T) {
	var requests []*http.Request
	db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req)
		return http.DefaultTransport.RoundTrip(req)
	}))
	ctx := testContext(t)
	session := writes(db)

	a := rec("batch", "a", map[string]int{"initial": 1})
	b := rec("batch", "b", map[string]int{"initial": 2})
	must(t, session.SetMulti(ctx, []record.Record{a, b}))
	if len(requests) != 1 || requests[0].Method != http.MethodPatch || requests[0].URL.Path != "/.json" {
		t.Fatalf("a batch used %d requests instead of one root PATCH", len(requests))
	}
	exists(t, ctx, db, a.Key(), true)
	exists(t, ctx, db, b.Key(), true)
	requests = nil
	bad := rec("batch", "late-invalid", &dalgotest.Record{})
	expectIs(t, session.SetMulti(ctx, []record.Record{a, bad}), dalgotest.ErrInvalidRecord)
	expectIs(t, session.SetMulti(ctx, []record.Record{
		a, rec("batch/a/child", "next", map[string]int{"stored": 1}),
	}), ErrInvalidKey)
	expectIs(t, session.SetMulti(ctx, []record.Record{a, b, a}), ErrInvalidKey)
	expectIs(t, session.InsertMulti(ctx, []record.Record{a, b}), dal.ErrNotSupported)
	expectIs(t, session.Insert(ctx, a, dal.WithAdapterGeneratedID()), dal.ErrNotSupported)
	expectIs(t, session.Update(ctx, a.Key(), []update.Update{
		update.ByFieldName("branch", "x"), update.ByFieldName("branch.leaf", "y"),
	}), ErrInvalidKey)
	for _, id := range []string{"a/b", "a%2fb", "a?b", "a.b", "a#b", "", "a\x7fb", "a\\b"} {
		_, err := db.Exists(ctx, key("batch", id))
		expectIs(t, err, ErrInvalidKey)
	}
	for _, collection := range []string{"batch//extra", "batch/", "/batch"} {
		_, err := db.Exists(ctx, key(collection, "a"))
		expectIs(t, err, ErrInvalidKey)
	}
	must(t, session.SetMulti(ctx, nil))
	must(t, session.DeleteMulti(ctx, nil))
	must(t, session.UpdateMulti(ctx, nil, nil))
	must(t, session.InsertMulti(ctx, nil))
	if len(requests) != 0 {
		t.Fatalf("rejected or empty operation made %d requests", len(requests))
	}
	must(t, session.UpdateMulti(ctx, []*record.Key{a.Key(), b.Key()}, []update.Update{update.ByFieldName("state", "ready")}))
	if len(requests) != 1 || requests[0].Method != http.MethodPatch {
		t.Fatal("multi-record update did not use one PATCH")
	}
	for _, r := range []record.Record{a, b} {
		if readMap(t, ctx, db, r.Key())["state"] != "ready" {
			t.Fatal("missing patched state")
		}
	}
	requests = nil
	must(t, session.DeleteMulti(ctx, []*record.Key{a.Key(), b.Key()}))
	if len(requests) != 1 || requests[0].Method != http.MethodPatch {
		t.Fatal("multi-record delete did not use one PATCH")
	}
	exists(t, ctx, db, a.Key(), false)
	exists(t, ctx, db, b.Key(), false)
}

func TestEmulatorTransactionContention(t *testing.T) {
	first := emulatorDB(t, http.DefaultTransport)
	second := emulatorDB(t, http.DefaultTransport)
	ctx := testContext(t)
	const collection, id = "transaction", "counter"
	type counter struct {
		Revision int `json:"revision"`
	}
	must(t, writes(first).Set(ctx, rec(collection, id, &counter{Revision: 1})))

	ready, release := make(chan struct{}, 2), make(chan struct{})
	type outcome struct {
		err      error
		attempts int
	}
	done := make(chan outcome, 2)
	for _, db := range []dal.DB{first, second} {
		go func() {
			attempts := 0
			err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
				attempts++
				data := &counter{}
				r := rec(collection, id, data)
				if err := tx.Get(ctx, r); err != nil {
					return err
				}
				if attempts == 1 {
					ready <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				data.Revision++
				return tx.Set(ctx, r)
			})
			done <- outcome{err: err, attempts: attempts}
		}()
	}
	for range 2 {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	attempts := 0
	for range 2 {
		result := <-done
		must(t, result.err)
		attempts += result.attempts
	}
	got := &counter{}
	must(t, second.Get(ctx, rec(collection, id, got)))
	if got.Revision != 3 || attempts != 3 {
		t.Fatalf("want two commits with one retry, got revision %d with %d attempts", got.Revision, attempts)
	}
}

func TestEmulatorParentChildContentionAndTransactionScope(t *testing.T) {
	first := emulatorDB(t, http.DefaultTransport)
	other := emulatorDB(t, http.DefaultTransport)
	ctx := testContext(t)
	parent := key("scope", "parent")
	child := key("scope/parent/children", "a")
	must(t, writes(first).Set(ctx, record.NewRecordWithData(parent, map[string]int{"revision": 1})))
	attempts := 0
	err := first.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		attempts++
		value := make(map[string]any)
		r := record.NewRecordWithData(parent, value)
		if err := tx.Get(ctx, r); err != nil {
			return err
		}
		if attempts == 1 {
			// Another instance writes under the CAS reference to force a conflict.
			if err := writes(other).Set(ctx, record.NewRecordWithData(child, map[string]int{"independent": 1})); err != nil {
				return err
			}
		}
		value["done"] = true
		return tx.Set(ctx, r)
	})
	must(t, err)
	if attempts != 2 {
		t.Fatalf("expected child write to force a retry, attempts %d", attempts)
	}
	exists(t, ctx, first, child, true)

	err = first.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Set(ctx, record.NewRecordWithData(parent, map[string]bool{"mustNotCommit": true})); err != nil {
			return err
		}
		_, _ = tx.Exists(ctx, child)
		return nil
	})
	expectIs(t, err, dal.ErrNotSupported)
	if readMap(t, ctx, other, parent)["done"] != true {
		t.Fatal("ignored scope violation committed prior write")
	}

	err = first.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		if err := tx.Set(ctx, record.NewRecordWithData(parent, map[string]bool{"mustNotCommit": true})); err != nil {
			return err
		}
		return tx.Set(ctx, record.NewRecordWithData(child, &dalgotest.Record{}))
	})
	expectIs(t, err, dalgotest.ErrInvalidRecord)
	if readMap(t, ctx, other, parent)["done"] != true {
		t.Fatal("propagated framework validation error committed prior write")
	}
	unexpectedWorker := func(context.Context, dal.ReadwriteTransaction) error {
		t.Error("invalid transaction options reached the worker")
		return nil
	}
	expectIs(t, first.RunReadwriteTransaction(ctx, unexpectedWorker, dal.TxWithCrossGroup()), dal.ErrNotSupported)
	expectIs(t, first.RunReadwriteTransaction(ctx, unexpectedWorker, dal.TxWithIsolationLevel(dal.TxSerializable)), dal.ErrNotSupported)
	expectIs(t, first.RunReadwriteTransaction(ctx, unexpectedWorker, dal.TxWithAttempts(-1)), ErrInvalidData)
	expectIs(t, first.RunReadwriteTransaction(ctx, unexpectedWorker, dal.TxWithAttempts(maxAttempts+1)), ErrInvalidData)

	for _, setting := range []int{1, 0} {
		t.Run(fmt.Sprint("attempts-", setting), func(t *testing.T) {
			got := 0
			err := first.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
				got++
				if _, err := tx.Exists(ctx, parent); err != nil {
					return err
				}
				if err := writes(other).Set(ctx, record.NewRecordWithData(child, map[string]int{"cycle": setting*100 + got})); err != nil {
					return err
				}
				return tx.Set(ctx, record.NewRecordWithData(parent, map[string]bool{"mustNotCommit": true}))
			}, dal.TxWithAttempts(setting))
			expectIs(t, err, ErrConflict)
			want := setting
			if want == 0 {
				want = defaultAttempts
			}
			if got != want {
				t.Fatalf("got %d attempts, want %d", got, want)
			}
		})
	}
}
