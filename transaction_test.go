package dalgo2rtdb

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/dalgotest"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

func TestTransactionReadsStagedArrays(t *testing.T) {
	type model struct {
		List     []int `json:"list"`
		Revision int   `json:"revision"`
	}
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	for _, operation := range []string{"insert", "set", "update"} {
		t.Run(operation, func(t *testing.T) {
			ctx := context.Background()
			snapshot := `{"list":[1,2],"revision":1}`
			if operation == "insert" {
				snapshot = `null`
			}
			reads, writes := 0, 0
			db, err := newDB(ctx, Config{
				ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19121/?ns=demo-test",
			}, rtFunc(func(req *http.Request) (*http.Response, error) {
				switch req.Method {
				case http.MethodGet:
					reads++
				case http.MethodPut:
					writes++
					must(t, req.Body.Close())
					if req.Header.Get("If-Match") != `"snapshot"` {
						t.Error("missing conditional PUT")
					}
				default:
					t.Errorf("unexpected %s", req.Method)
				}
				return jsonResponse(req, snapshot), nil
			}))
			must(t, err)
			k := key("test", "arrays")
			err = db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
				want := model{List: []int{1, 2}, Revision: 2}
				var err error
				switch operation {
				case "insert":
					err = tx.Insert(ctx, record.NewRecordWithData(k, &want))
				case "set":
					err = tx.Set(ctx, record.NewRecordWithData(k, &want))
				case "update":
					err = tx.Update(ctx, k, []update.Update{update.ByFieldName("revision", 2)})
				}
				if err != nil {
					return err
				}
				var got model
				if err := tx.Get(ctx, record.NewRecordWithData(k, &got)); err != nil {
					return fmt.Errorf("read staged value: %w", err)
				}
				if !reflect.DeepEqual(got, want) {
					return fmt.Errorf("unexpected staged value: %#v", got)
				}
				return nil
			})
			must(t, err)
			if reads != 1 || writes != 1 {
				t.Fatalf("got %d snapshot reads and %d conditional PUTs, want one each", reads, writes)
			}
		})
	}
}

func TestTransactionUsesValidatedWorkerHandle(t *testing.T) {
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	ctx := context.Background()
	db, err := newDB(ctx, Config{
		ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19121/?ns=demo-test",
	}, rtFunc(func(req *http.Request) (*http.Response, error) {
		t.Errorf("adapter received %s for an invalid record", req.Method)
		return nil, fmt.Errorf("unexpected request")
	}))
	must(t, err)
	err = db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		ctx = dal.NewContextWithTransaction(ctx, tx)
		bound := dal.GetTransaction(ctx).(dal.ReadwriteTransaction)
		return bound.Set(ctx, rec("test", "invalid", &dalgotest.Record{}))
	})
	expectIs(t, err, dalgotest.ErrInvalidRecord)
}
