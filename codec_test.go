package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

type jsonTextKey string

func (k jsonTextKey) MarshalText() ([]byte, error) { return []byte(k), nil }

type invalidTextKey byte

func (k invalidTextKey) MarshalText() ([]byte, error) { return []byte{byte(k)}, nil }

func TestInvalidJSONChildNames(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{"colliding", map[string]int{"\xfe": 1, "\xff": 2}},
		{"named", map[jsonTextKey]int{"\xff": 1}},
		{"nested", []any{map[string]int{"\xff": 1}}},
		{"text marshaler", map[invalidTextKey]int{0xfe: 1, 0xff: 2}},
		{"duplicate", json.RawMessage(`{"same":1,"same":2}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := encodeValue(test.value, "test/invalid-json")
			expectIs(t, err, ErrInvalidData)
		})
	}
}

func TestUnsupportedUpdateSentinels(t *testing.T) {
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	ctx := context.Background()
	db, err := newDB(ctx, Config{
		ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19121/?ns=demo-test",
	}, rtFunc(func(req *http.Request) (*http.Response, error) {
		t.Errorf("unexpected %s for unsupported sentinel", req.Method)
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return jsonResponse(req, `{"existing":true}`), nil
	}))
	must(t, err)
	k := key("test", "sentinels")
	changes := []update.Update{update.ByFieldName("stamp", update.ServerTimestamp)}
	expectIs(t, writes(db).Update(ctx, k, changes), dal.ErrNotSupported)
	expectIs(t, writes(db).Update(ctx, k, changes, dal.WithExistsPrecondition()), dal.ErrNotSupported)
	expectIs(t, writes(db).UpdateMulti(ctx, []*record.Key{k, key("test", "other")}, changes), dal.ErrNotSupported)
	for _, sentinel := range []any{
		update.ServerTimestamp,
		map[string]any{"nested": update.DeleteField},
		[]any{update.ServerTimestamp},
		&struct{ Field any }{update.DeleteField},
	} {
		changes := []update.Update{update.ByFieldName("field", sentinel)}
		err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
			return tx.Update(ctx, k, changes)
		})
		expectIs(t, err, dal.ErrNotSupported)
		expectIs(t, writes(db).Set(ctx, record.NewRecordWithData(k, sentinel)), dal.ErrNotSupported)
	}
	changes = []update.Update{update.DeleteByFieldName("deleted"), update.ByFieldName("ordinary", 0)}
	patch, err := fieldUpdates("test/sentinels", changes)
	must(t, err)
	if string(patch["deleted"]) != "null" || string(patch["ordinary"]) != "0" {
		t.Fatalf("unexpected patch: %#v", patch)
	}
}

func TestDALgoTransformRejectedBeforeIO(t *testing.T) {
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	ctx := context.Background()
	requests := 0
	db, err := newDB(ctx, Config{
		ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19121/?ns=demo-test",
	}, rtFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		if req.Body != nil {
			must(t, req.Body.Close())
		}
		return jsonResponse(req, `null`), nil
	}))
	must(t, err)
	k := key("test", "increment")
	increment := dal.Increment(1)
	for _, test := range []struct {
		name  string
		value any
	}{
		{"direct", increment},
		{"pointer", &increment},
		{"nested", map[string]any{"list": []any{struct{ Change dal.Transform }{increment}}}},
		{"nested pointer", &struct{ Change *dal.Transform }{&increment}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changes := []update.Update{update.ByFieldName("count", test.value)}
			session := writes(db)
			r := record.NewRecordWithData(k, test.value)
			expectIs(t, session.Update(ctx, k, changes), dal.ErrNotSupported)
			expectIs(t, session.Update(ctx, k, changes, dal.WithExistsPrecondition()), dal.ErrNotSupported)
			expectIs(t, session.UpdateMulti(ctx, []*record.Key{k, key("test", "other")}, changes), dal.ErrNotSupported)
			expectIs(t, session.Set(ctx, r), dal.ErrNotSupported)
			expectIs(t, session.SetMulti(ctx, []record.Record{rec("test", "valid", true), r}), dal.ErrNotSupported)
			expectIs(t, session.Insert(ctx, r), dal.ErrNotSupported)
			err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
				return tx.Update(ctx, k, changes)
			})
			expectIs(t, err, dal.ErrNotSupported)
			err = db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
				return tx.Set(ctx, r)
			})
			expectIs(t, err, dal.ErrNotSupported)
		})
	}
	if requests != 0 {
		t.Errorf("unsupported transforms dispatched %d HTTP requests", requests)
	}
}
