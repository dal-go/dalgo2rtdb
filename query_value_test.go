package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

func greatestValueQuery(collection string) dal.IQueryBuilder {
	return dal.From(dal.NewRootCollectionRef(collection, "")).NewQuery().
		OrderBy(dal.Descending(dal.Field("$value"))).Limit(1)
}

func rawValueFactory(collection string) func() record.Record {
	return func() record.Record {
		return record.NewRecordWithIncompleteKey(collection, reflect.String, new(json.RawMessage))
	}
}

func expectGreatestRow(t *testing.T, ctx context.Context, db dal.DB, q dal.Query, wantKey, wantJSON string) {
	t.Helper()
	reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
	must(t, err)
	defer func() { must(t, reader.Close()) }()
	_, err = reader.Cursor()
	expectIs(t, err, dal.ErrNotSupported)
	if wantKey != "" {
		row, err := reader.Next()
		must(t, err)
		var got, want any
		must(t, json.Unmarshal(*row.Data().(*json.RawMessage), &got))
		must(t, json.Unmarshal([]byte(wantJSON), &want))
		if row.Key().ID != wantKey || !reflect.DeepEqual(got, want) {
			t.Fatal("unexpected greatest-value record")
		}
	}
	row, err := reader.Next()
	expectIs(t, err, dal.ErrNoMoreRecords)
	if row != nil {
		t.Fatal("greatest-value query exposed an extra row")
	}
}

func TestGreatestValueRejectsUnsupportedQueryBeforeIO(t *testing.T) {
	const root = "ranked"
	ctx := testContext(t)
	cfg := snapshotFixture(t)
	noIO := rtFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid configuration or query reached HTTP")
		return nil, errors.New("unexpected HTTP request")
	})
	for _, invalid := range []string{"", "ranked/nested", "bad%2Fname", "\xff"} {
		cfg.ValueIndexRoots = []string{invalid}
		db, err := newDB(ctx, cfg, noIO)
		expectIs(t, err, ErrInvalidConfig)
		if db != nil || strings.Contains(err.Error(), invalid) && invalid != "" {
			t.Fatal("invalid configuration did not fail privately")
		}
	}
	cfg.ValueIndexRoots = []string{root}
	db, err := newDB(ctx, cfg, noIO)
	must(t, err)
	q := greatestValueQuery(root)
	field := dal.Field("$value")
	for name, query := range map[string]dal.Query{
		"undeclared root": greatestValueQuery("another/ranked").SelectIntoRecord(rawValueFactory("another/ranked")),
		"ascending":       q.Clone().OrderBy(dal.Ascending(field)).SelectIntoRecord(rawValueFactory(root)),
		"descending key":  q.Clone().OrderBy(dal.Descending(dal.DocumentID())).SelectIntoRecord(rawValueFactory(root)),
		"qualified field": q.Clone().OrderBy(dal.Descending(dal.NewFieldRef(root, "$value"))).SelectIntoRecord(rawValueFactory(root)),
		"multiple orders": q.Clone().OrderBy(dal.Descending(field), dal.Ascending(dal.DocumentID())).SelectIntoRecord(rawValueFactory(root)),
		"limit two":       q.Clone().Limit(2).SelectIntoRecord(rawValueFactory(root)),
		"offset":          q.Clone().Offset(1).SelectIntoRecord(rawValueFactory(root)),
		"filter":          q.Clone().WhereField("$value", dal.LessOrEqual, 1).SelectIntoRecord(rawValueFactory(root)),
		"cursor from":     q.Clone().StartFrom("first").SelectIntoRecord(rawValueFactory(root)),
		"cursor after":    q.Clone().StartAfter("first").SelectIntoRecord(rawValueFactory(root)),
		"projection":      q.Clone().SelectKeysOnly(reflect.String),
		"recordset":       q.Clone().SelectIntoRecordset(),
	} {
		t.Run(name, func(t *testing.T) {
			reader, err := db.ExecuteQueryToRecordsReader(ctx, query)
			expectIs(t, err, dal.ErrNotSupported)
			if reader != nil {
				t.Fatal("unsupported query returned a reader")
			}
		})
	}
}

func requireGreatestValueRequest(t *testing.T, req *http.Request, collection string) {
	t.Helper()
	params := req.URL.Query()
	if req.Method != http.MethodGet || req.URL.Path != "/"+collection+".json" ||
		params.Get("orderBy") != `"$value"` || params.Get("limitToLast") != "1" ||
		params.Has("limitToFirst") || params.Has("startAt") || params.Has("endAt") || params.Has("equalTo") {
		t.Error("query did not send exactly its native value order and single-row limit")
	}
}

func TestGreatestValueResponseEnvelopes(t *testing.T) {
	const collection = "ranked/account/events"
	for _, test := range []struct {
		name, body, key, value string
		want                   error
	}{
		{name: "native empty", body: " null "},
		{name: "raw integer", body: `{"event":9007199254740991}`, key: "event", value: "9007199254740991"},
		{name: "raw string", body: `{"event":"retired"}`, key: "event", value: `"retired"`},
		{name: "object", body: `{"event":{"live":true}}`, key: "event", value: `{"live":true}`},
		{name: "keyed numeric ID", body: `{"12":42}`, key: "12", value: "42"},
		{name: "empty object not native null", body: `{}`, want: ErrInvalidData},
		{name: "array", body: `[12]`, want: ErrInvalidData},
		{name: "empty array", body: `[]`, want: ErrInvalidData},
		{name: "null array row", body: `[null]`, want: ErrInvalidData},
		{name: "null object row", body: `{"private":null}`, want: ErrInvalidData},
		{name: "primitive", body: `42`, want: ErrInvalidData},
		{name: "two rows", body: `{"private":4,"b":5}`, want: ErrInvalidData},
		{name: "duplicate row name", body: `{"private":4,"private":5}`, want: ErrInvalidData},
		{name: "escaped duplicate name", body: `{"private":4,"privat\u0065":5}`, want: ErrInvalidData},
		{name: "duplicate nested name", body: `{"a":{"private":4,"private":5}}`, want: ErrInvalidData},
		{name: "malformed child key", body: `{"private%2Fpath":5}`, want: ErrInvalidKey},
		{name: "partial response", body: `{"private":`, want: ErrBackend},
		{name: "trailing JSON", body: `{"private":4} null`, want: ErrBackend},
		{name: "empty response", body: "", want: ErrBackend},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requireGreatestValueRequest(t, req, collection)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			ctx := testContext(t)
			cfg := queryFixtureConfig(server, nil)
			cfg.ValueIndexRoots = []string{"ranked"}
			db, err := NewDB(ctx, cfg)
			must(t, err)
			cfg.ValueIndexRoots[0] = "changed"
			query := greatestValueQuery(collection).SelectIntoRecord(rawValueFactory(collection))
			if test.want == nil {
				expectGreatestRow(t, ctx, db, query, test.key, test.value)
				return
			}
			reader, err := db.ExecuteQueryToRecordsReader(ctx, query)
			expectIs(t, err, test.want)
			if reader != nil || strings.Contains(err.Error(), "private") {
				t.Fatal("invalid response exposed rows or response data")
			}
		})
	}
}

func TestGreatestValueResponseLimitAndCancellation(t *testing.T) {
	const collection = "ranked/account/events"
	for _, cancelDuringRead := range []bool{false, true} {
		t.Run(map[bool]string{false: "overflow", true: "cancellation"}[cancelDuringRead], func(t *testing.T) {
			parent := testContext(t)
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requireGreatestValueRequest(t, req, collection)
				w.(http.Flusher).Flush()
				if cancelDuringRead {
					_, _ = io.WriteString(w, `{"event":`)
					w.(http.Flusher).Flush()
					cancel()
					<-req.Context().Done()
					return
				}
				_, _ = io.WriteString(w, `{"event":"`+strings.Repeat("x", 128)+`"}`)
			}))
			defer server.Close()
			cfg := queryFixtureConfig(server, map[string]int64{"ranked": 64})
			cfg.ValueIndexRoots = []string{"ranked"}
			db, err := NewDB(parent, cfg)
			must(t, err)
			reader, err := db.ExecuteQueryToRecordsReader(ctx, greatestValueQuery(collection).SelectIntoRecord(rawValueFactory(collection)))
			if cancelDuringRead {
				expectIs(t, err, context.Canceled)
			} else {
				expectIs(t, err, ErrQueryResponseTooLarge)
			}
			if reader != nil {
				t.Fatal("interrupted query returned a reader")
			}
		})
	}
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:select-one-greatest-indexed-value
func TestEmulatorGreatestIndexedValue(t *testing.T) {
	const collection = "valueIndexRecords/tenant/events"
	cfg := snapshotEmulatorConfig(t)
	cfg.ValueIndexRoots = []string{"valueIndexRecords"}
	cfg.IndexedFields = map[string][]string{"literalValueRecords/*/items": {"*/rank"}}
	ctx := testContext(t)
	admin, err := NewDB(ctx, cfg)
	must(t, err)
	var queries int
	reader, err := newDBWithOptions(ctx, cfg, Options{RulesUID: "value-index-test"}, rtFunc(func(req *http.Request) (*http.Response, error) {
		queries++
		requireGreatestValueRequest(t, req, collection)
		return http.DefaultTransport.RoundTrip(req)
	}))
	must(t, err)

	must(t, writes(admin).SetMulti(ctx, []record.Record{
		rec(collection, "numeric-a", 42),
		rec(collection, "numeric-z", 42),
		rec(collection, "string", "retired"),
		rec(collection, "object-a", map[string]bool{"live": true}),
		rec(collection, "object-z", map[string]bool{"live": true}),
		rec("literalValueRecords/*/items", "exact", map[string]any{"*": map[string]int{"rank": 3}}),
	}))
	q := greatestValueQuery(collection).SelectIntoRecord(rawValueFactory(collection))
	for _, step := range []struct {
		key, value string
	}{
		{"object-z", `{"live":true}`},
		{"object-a", `{"live":true}`},
		{"string", `"retired"`},
		{"numeric-z", "42"},
		{"numeric-a", "42"},
		{},
	} {
		expectGreatestRow(t, ctx, reader, q, step.key, step.value)
		if step.key != "" {
			must(t, writes(admin).Delete(ctx, key(collection, step.key)))
		}
	}
	if queries != 6 {
		t.Fatal("greatest-value path must use one request per call")
	}

	const literal = "literalValueRecords/*/items"
	byField := queryBuilder(literal, dal.Field("*/rank"), 1).
		WhereField("*/rank", dal.LessOrEqual, 4).SelectIntoRecord(rowFactory(literal))
	if got := rowKeys(t, ctx, admin, byField); !slices.Equal(got, []string{"exact"}) {
		t.Fatal("literal child-index path changed")
	}
	undeclared, err := admin.ExecuteQueryToRecordsReader(ctx,
		greatestValueQuery(literal).SelectIntoRecord(rawValueFactory(literal)))
	expectIs(t, err, dal.ErrNotSupported)
	if undeclared != nil {
		t.Fatal("child-index declaration granted a value-index query")
	}
}
