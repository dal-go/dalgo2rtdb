package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

func queryBuilder(collection string, field dal.FieldRef, limit int) dal.IQueryBuilder {
	return dal.From(dal.NewRootCollectionRef(collection, "")).NewQuery().OrderBy(dal.Ascending(field)).Limit(limit)
}

func rowFactory(collection string) func() record.Record {
	return func() record.Record {
		return record.NewRecordWithIncompleteKey(collection, reflect.String, &map[string]any{})
	}
}

func rowKeys(t *testing.T, ctx context.Context, db dal.DB, query dal.Query) []string {
	t.Helper()
	reader, err := db.ExecuteQueryToRecordsReader(ctx, query)
	must(t, err)
	defer func() { must(t, reader.Close()) }()
	var keys []string
	for {
		r, err := reader.Next()
		if errors.Is(err, dal.ErrNoMoreRecords) {
			return keys
		}
		must(t, err)
		keys = append(keys, r.Key().ID.(string))
	}
}

func TestEmulatorRecoverUpdatedRecordThroughNewHandle(t *testing.T) {
	type job struct {
		DueAt    int64 `json:"dueAt"`
		Revision int   `json:"revision"`
	}
	const collection = "recovery"
	const target = "rescheduled"
	t.Run("persist", func(t *testing.T) {
		ctx := testContext(t)
		db := emulatorDB(t, http.DefaultTransport)
		session := writes(db)
		must(t, session.Insert(ctx, rec(collection, target, job{DueAt: 50, Revision: 1})))
		must(t, session.SetMulti(ctx, []record.Record{
			rec(collection, "also-due", job{DueAt: 11, Revision: 1}),
			rec(collection, "future", job{DueAt: 25, Revision: 1}),
		}))
		k := key(collection, target)
		must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
			var existing job
			if err := tx.Get(ctx, record.NewRecordWithData(k, &existing)); err != nil {
				return err
			}
			if existing.Revision != 1 {
				return fmt.Errorf("unexpected revision %d", existing.Revision)
			}
			return tx.Update(ctx, k, []update.Update{
				update.ByFieldName("dueAt", int64(10)), update.ByFieldName("revision", existing.Revision+1),
			})
		}))
	})
	t.Run("discover through fresh handle", func(t *testing.T) {
		var requests []*http.Request
		db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
			requests = append(requests, req)
			return http.DefaultTransport.RoundTrip(req)
		}))
		query := queryBuilder(collection, dal.NewFieldRef("", "dueAt"), 1).
			WhereField("dueAt", dal.LessOrEqual, int64(20)).
			SelectIntoRecord(func() record.Record {
				return record.NewRecordWithIncompleteKey(collection, reflect.String, &job{})
			})
		reader, err := db.ExecuteQueryToRecordsReader(testContext(t), query)
		must(t, err)
		defer func() { must(t, reader.Close()) }()
		r, err := reader.Next()
		must(t, err)
		if got := *r.Data().(*job); r.Key().ID != target || got != (job{DueAt: 10, Revision: 2}) {
			t.Fatalf("got record %v with data %+v", r.Key(), got)
		}
		_, err = reader.Next()
		expectIs(t, err, dal.ErrNoMoreRecords)
		if len(requests) != 1 || requests[0].Method != http.MethodGet {
			t.Fatalf("recovery should make one bounded GET, got %d requests", len(requests))
		}
		params := requests[0].URL.Query()
		if params.Get("orderBy") != `"dueAt"` || params.Get("limitToFirst") != "1" || params.Get("endAt") != "20" {
			t.Fatalf("query did not send its order, bounds, and limit: %v", params)
		}
	})
}

func TestEmulatorBoundedQueries(t *testing.T) {
	var seen []*http.Request
	db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
		seen = append(seen, req)
		return http.DefaultTransport.RoundTrip(req)
	}))
	ctx := testContext(t)
	session := writes(db)
	batch := []record.Record{
		rec("indexed", "missing", map[string]bool{"empty": true}),
		rec("indexed", "bool", map[string]bool{"dueAt": true}),
		rec("indexed", "string", map[string]string{"dueAt": "−1"}),
		rec("indexed", "object", map[string]any{"dueAt": map[string]int{"x": 1}}),
		rec("indexed", "due-first", map[string]int{"dueAt": 5}),
		rec("indexed", "due-next", map[string]int{"dueAt": 10}),
		rec("indexed", "future", map[string]int{"dueAt": 11}),
	}
	for i, id := range []string{"a", "b", "c", "later"} {
		deadline := 1700000000000
		if i == 3 {
			deadline++
		}
		batch = append(batch, rec("indexed", id, map[string]string{"dueOrder": fmt.Sprintf("%013d:%s", deadline, id)}))
	}
	must(t, session.SetMulti(ctx, batch))

	numeric := queryBuilder("indexed", dal.NewFieldRef("", "dueAt"), 2).
		WhereField("dueAt", dal.LessOrEqual, int64(10)).SelectIntoRecord(rowFactory("indexed"))
	seen = nil
	if got := rowKeys(t, ctx, db, numeric); !reflect.DeepEqual(got, []string{"due-first", "due-next"}) {
		t.Fatalf("unexpected due results: %v", got)
	}
	if len(seen) != 1 {
		t.Fatalf("numeric query made %d requests", len(seen))
	}
	wire := seen[0].URL.Query()
	if wire.Get("limitToFirst") != "2" || wire.Get("orderBy") != `"dueAt"` ||
		wire.Get("startAt") != "-"+strconv.FormatInt(maxSafeInteger, 10) || wire.Get("endAt") != "10" {
		t.Fatalf("indexed query did not push down bounds: %v", wire)
	}

	stringRange := func(after string, op dal.Operator) dal.Query {
		return queryBuilder("indexed", dal.NewFieldRef("", "dueOrder"), 1).
			Where(dal.WhereField("dueOrder", op, after), dal.WhereField("dueOrder", dal.LessOrEqual, "1700000000000;")).
			SelectIntoRecord(rowFactory("indexed"))
	}
	if got := rowKeys(t, ctx, db, stringRange("", dal.GreaterOrEqual)); !reflect.DeepEqual(got, []string{"a"}) {
		t.Fatalf("unexpected first due page: %v", got)
	}
	if got := rowKeys(t, ctx, db, stringRange("1700000000000:a", dal.GreaterThen)); !reflect.DeepEqual(got, []string{"b"}) {
		t.Fatalf("unexpected continued due page: %v", got)
	}
	if got := rowKeys(t, ctx, db, stringRange("1700000000000:b", dal.GreaterThen)); !reflect.DeepEqual(got, []string{"c"}) {
		t.Fatalf("unexpected final due page: %v", got)
	}
	if got := rowKeys(t, ctx, db, stringRange("1700000000000:c", dal.GreaterThen)); len(got) != 0 {
		t.Fatalf("future results leaked into due page %v", got)
	}

	seen = nil
	notIndexed := queryBuilder("indexed", dal.NewFieldRef("", "unknown"), 2).
		WhereField("unknown", dal.LessOrEqual, 10).SelectIntoRecord(rowFactory("indexed"))
	_, err := db.ExecuteQueryToRecordsReader(ctx, notIndexed)
	expectIs(t, err, dal.ErrNotSupported)
	tooMany := queryBuilder("indexed", dal.DocumentID(), maxQueryLimit+1).SelectIntoRecord(rowFactory("indexed"))
	_, err = db.ExecuteQueryToRecordsReader(ctx, tooMany)
	expectIs(t, err, dal.ErrNotSupported)
	noFactory := queryBuilder("indexed", dal.DocumentID(), 2).SelectIntoRecord(nil)
	_, err = db.ExecuteQueryToRecordsReader(ctx, noFactory)
	expectIs(t, err, dal.ErrNotSupported)
	keyWithOffset := queryBuilder("indexed", dal.DocumentID(), 2).Offset(1).SelectIntoRecord(rowFactory("indexed"))
	_, err = db.ExecuteQueryToRecordsReader(ctx, keyWithOffset)
	expectIs(t, err, dal.ErrNotSupported)
	if len(seen) != 0 {
		t.Fatalf("unsupported queries unexpectedly made %d requests", len(seen))
	}
}

func TestEmulatorRTDBKeyOrderAndPagination(t *testing.T) {
	var last *http.Request
	db := emulatorDB(t, rtFunc(func(req *http.Request) (*http.Response, error) {
		last = req
		return http.DefaultTransport.RoundTrip(req)
	}))
	ctx := testContext(t)
	session := writes(db)
	must(t, session.SetMulti(ctx, []record.Record{
		rec("tied", "10", map[string]int{"dueAt": 1}),
		rec("tied", "z", map[string]int{"dueAt": 1}),
		rec("tied", "2", map[string]int{"dueAt": 1}),
	}))
	q := queryBuilder("tied", dal.NewFieldRef("", "dueAt"), 3).
		WhereField("dueAt", dal.LessOrEqual, 1).SelectIntoRecord(rowFactory("tied"))
	if got := rowKeys(t, ctx, db, q); !reflect.DeepEqual(got, []string{"2", "10", "z"}) {
		t.Fatalf("unexpected RTDB key tie order %v", got)
	}

	first := queryBuilder("tied", dal.DocumentID(), 1).SelectIntoRecord(rowFactory("tied"))
	if got := rowKeys(t, ctx, db, first); !reflect.DeepEqual(got, []string{"2"}) {
		t.Fatalf("unexpected first key %v", got)
	}
	reader, err := db.ExecuteQueryToRecordsReader(ctx, first)
	must(t, err)
	_, err = reader.Cursor()
	expectIs(t, err, dal.ErrReaderNotStarted)
	_, err = reader.Next()
	must(t, err)
	position, err := reader.Cursor()
	must(t, err)
	_, err = reader.Next()
	expectIs(t, err, dal.ErrNoMoreRecords)
	must(t, reader.Close())
	_, err = reader.Next()
	expectIs(t, err, dal.ErrReaderClosed)
	_, err = reader.Cursor()
	expectIs(t, err, dal.ErrReaderClosed)
	cursor, err := dal.NewDocumentIDCursor(position)
	must(t, err)
	next := queryBuilder("tied", dal.DocumentID(), 2).StartAfter(cursor).SelectIntoRecord(rowFactory("tied"))
	if got := rowKeys(t, ctx, db, next); !reflect.DeepEqual(got, []string{"10", "z"}) {
		t.Fatalf("unexpected continued key page %v", got)
	}
	params := last.URL.Query()
	if params.Get("orderBy") != `"$key"` || params.Get("startAt") != `"2"` || params.Get("limitToFirst") != "3" {
		t.Fatalf("keys query did not push down continuation: %v", params)
	}
	must(t, session.Delete(ctx, key("tied", "2")))
	if got := rowKeys(t, ctx, db, next); !reflect.DeepEqual(got, []string{"10", "z"}) {
		t.Fatalf("deleting boundary skipped a key: %v", got)
	}
	must(t, session.SetMulti(ctx, []record.Record{
		rec("dense", "0", map[string]int{"n": 0}),
		rec("dense", "1", map[string]int{"n": 1}),
		rec("dense", "3", map[string]int{"n": 3}),
	}))
	dense := queryBuilder("dense", dal.DocumentID(), 4).SelectIntoRecord(rowFactory("dense"))
	if got := rowKeys(t, ctx, db, dense); !reflect.DeepEqual(got, []string{"0", "1", "3"}) {
		t.Fatalf("array-shaped query lost IDs or returned a null child: %v", got)
	}
}
