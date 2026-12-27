package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/recordset"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

const defaultAttempts = 5
const maxAttempts = 25

type transaction struct {
	db      *database
	options dal.TransactionOptions
	path    string
	etag    string
	value   json.RawMessage
	dirty   bool
	failure error
}

var _ dal.ReadwriteTransaction = (*transaction)(nil)

func (d *database) RunReadonlyTransaction(ctx context.Context, worker dal.ROTxWorker, opts ...dal.TransactionOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	options := dal.NewTransactionOptions(append(opts[:len(opts):len(opts)], dal.TxWithReadonly())...)
	if _, err := transactionAttempts(options); err != nil {
		return err
	}
	if worker == nil {
		return fmt.Errorf("%w: missing transaction worker", ErrInvalidData)
	}
	tx := &transaction{db: d, options: options}
	if err := worker(ctx, tx); err != nil {
		return err
	}
	if tx.failure != nil {
		return tx.failure
	}
	return ctx.Err()
}

func (d *database) RunReadwriteTransaction(ctx context.Context, worker dal.RWTxWorker, opts ...dal.TransactionOption) error {
	return d.runReadwrite(ctx, worker, opts...)
}

func (d *database) runReadwrite(ctx context.Context, worker dal.RWTxWorker, opts ...dal.TransactionOption) error {
	options := dal.NewTransactionOptions(opts...)
	attempts, err := transactionAttempts(options)
	if err != nil {
		return err
	}
	if options.IsReadonly() {
		return fmt.Errorf("%w: read-only option on a read-write transaction", dal.ErrNotSupported)
	}
	if worker == nil {
		return fmt.Errorf("%w: missing transaction worker", ErrInvalidData)
	}
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx := &transaction{db: d, options: options}
		if err := worker(ctx, tx); err != nil {
			return err
		}
		if tx.failure != nil {
			return tx.failure
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !tx.dirty {
			return nil
		}
		written, err := d.replaceIfUnchanged(ctx, tx.path, tx.etag, tx.value)
		if err != nil || written {
			return err
		}
		if i+1 < attempts {
			if err := pauseForConflict(ctx, i); err != nil {
				return err
			}
		}
	}
	return ErrConflict
}

func transactionAttempts(opts dal.TransactionOptions) (int, error) {
	if opts.IsCrossGroup() || opts.IsolationLevel() != dal.TxUnspecified {
		return 0, fmt.Errorf("%w: requested transaction scope or isolation", dal.ErrNotSupported)
	}
	attempts := opts.Attempts()
	if attempts < 0 || attempts > maxAttempts {
		return 0, fmt.Errorf("%w: transaction attempt count must be between zero and %d", ErrInvalidData, maxAttempts)
	}
	if attempts == 0 {
		return defaultAttempts, nil
	}
	return attempts, nil
}

func pauseForConflict(ctx context.Context, i int) error {
	timer := time.NewTimer((5 * time.Millisecond) << min(i, 4))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (tx *transaction) Options() dal.TransactionOptions { return tx.options }

func (tx *transaction) ID() string { return "" }

func (tx *transaction) fail(err error) error {
	if tx.failure == nil {
		tx.failure = err
	}
	return err
}

func (tx *transaction) bind(ctx context.Context, key *record.Key) error {
	path, err := tx.scopePath(ctx, key)
	if err != nil {
		return err
	}
	return tx.bindPath(ctx, path)
}

func (tx *transaction) scopePath(ctx context.Context, key *record.Key) (string, error) {
	if tx.failure != nil {
		return "", tx.failure
	}
	if err := ctx.Err(); err != nil {
		return "", tx.fail(err)
	}
	path, err := keyPath(key)
	if err != nil {
		return "", tx.fail(err)
	}
	if tx.path != "" && tx.path != path {
		return "", tx.fail(fmt.Errorf("%w: transaction is confined to its first record", dal.ErrNotSupported))
	}
	return path, nil
}

func (tx *transaction) bindPath(ctx context.Context, path string) error {
	if tx.path == path {
		return nil
	}
	value, etag, err := tx.db.readSnapshot(ctx, path)
	if err != nil {
		return tx.fail(err)
	}
	tx.path, tx.value, tx.etag = path, value, etag
	return nil
}

func (tx *transaction) Get(ctx context.Context, r record.Record) error {
	if r == nil {
		return tx.fail(ErrInvalidKey)
	}
	if err := tx.bind(ctx, r.Key()); err != nil {
		r.SetError(err)
		return err
	}
	return loadRecord(r, tx.value)
}

func (tx *transaction) Exists(ctx context.Context, key *record.Key) (bool, error) {
	if err := tx.bind(ctx, key); err != nil {
		return false, err
	}
	return !missing(tx.value), nil
}

func (tx *transaction) GetMulti(ctx context.Context, records []record.Record) error {
	return getMulti(ctx, tx, records)
}

func (tx *transaction) Set(ctx context.Context, r record.Record) error {
	return tx.stageRecord(ctx, r, false)
}

func (tx *transaction) stageRecord(ctx context.Context, r record.Record, insert bool) error {
	if r == nil {
		return tx.fail(ErrInvalidKey)
	}
	path, err := tx.scopePath(ctx, r.Key())
	if err != nil {
		return err
	}
	value, err := encodeRecord(r, path)
	if err != nil {
		return err
	}
	if err := tx.bindPath(ctx, path); err != nil {
		return err
	}
	if insert && !missing(tx.value) {
		return record.ErrRecordExists
	}
	tx.value, tx.dirty = value, true
	return nil
}

func (tx *transaction) SetMulti(ctx context.Context, records []record.Record) error {
	return singleMutation(tx, ctx, records, tx.Set)
}

func (tx *transaction) Insert(ctx context.Context, r record.Record, opts ...dal.InsertOption) error {
	options := dal.NewInsertOptions(opts...)
	if options.IDGenerator() != nil || options.PreferAdapterGeneratedID() {
		return fmt.Errorf("%w: generated record ID", dal.ErrNotSupported)
	}
	return tx.stageRecord(ctx, r, true)
}

func (tx *transaction) InsertMulti(ctx context.Context, records []record.Record, opts ...dal.InsertOption) error {
	return singleMutation(tx, ctx, records, func(ctx context.Context, r record.Record) error {
		return tx.Insert(ctx, r, opts...)
	})
}

func (tx *transaction) Delete(ctx context.Context, key *record.Key) error {
	if err := tx.bind(ctx, key); err != nil {
		return err
	}
	tx.dirty = tx.dirty || !missing(tx.value)
	tx.value = null
	return nil
}

func (tx *transaction) DeleteMulti(ctx context.Context, keys []*record.Key) error {
	return singleMutation(tx, ctx, keys, tx.Delete)
}

func (tx *transaction) Update(ctx context.Context, key *record.Key, updates []update.Update, conditions ...dal.Precondition) error {
	exists, err := existsCondition(conditions)
	if err != nil {
		return err
	}
	path, err := tx.scopePath(ctx, key)
	if err != nil {
		return err
	}
	patch, err := fieldUpdates(path, updates)
	if err != nil {
		return err
	}
	if err := tx.bindPath(ctx, path); err != nil {
		return err
	}
	if exists && missing(tx.value) {
		return record.ErrRecordNotFound
	}
	if len(patch) == 0 {
		return nil
	}
	value, err := applyUpdates(tx.value, tx.path, patch)
	if err != nil {
		return err
	}
	tx.value, tx.dirty = value, true
	return nil
}

func (tx *transaction) UpdateRecord(ctx context.Context, r record.Record, updates []update.Update, conditions ...dal.Precondition) error {
	return tx.Update(ctx, r.Key(), updates, conditions...)
}

func (tx *transaction) UpdateMulti(ctx context.Context, keys []*record.Key, updates []update.Update, conditions ...dal.Precondition) error {
	return singleMutation(tx, ctx, keys, func(ctx context.Context, key *record.Key) error {
		return tx.Update(ctx, key, updates, conditions...)
	})
}

func singleMutation[T any](tx *transaction, ctx context.Context, items []T, apply func(context.Context, T) error) error {
	switch len(items) {
	case 0:
		return ctx.Err()
	case 1:
		return apply(ctx, items[0])
	default:
		return tx.fail(fmt.Errorf("%w: multi-record write inside transaction", dal.ErrNotSupported))
	}
}

func (tx *transaction) ExecuteQueryToRecordsReader(context.Context, dal.Query) (dal.RecordsReader, error) {
	return nil, tx.fail(fmt.Errorf("%w: transactional query", dal.ErrNotSupported))
}

func (tx *transaction) ExecuteQueryToRecordsetReader(context.Context, dal.Query, ...recordset.Option) (dal.RecordsetReader, error) {
	return nil, tx.fail(fmt.Errorf("%w: transactional query", dal.ErrNotSupported))
}
