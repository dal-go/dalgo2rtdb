package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

func (d *database) Set(ctx context.Context, r record.Record) error {
	path, err := recordPath(r)
	if err != nil {
		return err
	}
	value, err := encodeRecord(r, path)
	if err != nil {
		return err
	}
	_, err = mutate(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, d.client.NewRef(path).Set(ctx, value)
	})
	return err
}

func (d *database) SetMulti(ctx context.Context, records []record.Record) error {
	batch := make(map[string]json.RawMessage, len(records))
	for _, r := range records {
		path, err := recordPath(r)
		if err != nil {
			return err
		}
		value, err := encodeRecord(r, path)
		if err != nil {
			return err
		}
		if err := addPath(batch, path, value); err != nil {
			return err
		}
	}
	return d.patch(ctx, "", batch)
}

func (d *database) Insert(ctx context.Context, r record.Record, opts ...dal.InsertOption) error {
	// Execute via the backend; the caller-facing write pipeline already ran.
	return d.runReadwrite(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		return tx.Insert(ctx, r, opts...)
	})
}

func (d *database) InsertMulti(ctx context.Context, records []record.Record, opts ...dal.InsertOption) error {
	switch len(records) {
	case 0:
		return ctx.Err()
	case 1:
		return d.Insert(ctx, records[0], opts...)
	default:
		return fmt.Errorf("%w: multi-record conditional insert", dal.ErrNotSupported)
	}
}

func (d *database) Delete(ctx context.Context, key *record.Key) error {
	path, err := keyPath(key)
	if err != nil {
		return err
	}
	_, err = mutate(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, d.client.NewRef(path).Delete(ctx)
	})
	return err
}

func (d *database) DeleteMulti(ctx context.Context, keys []*record.Key) error {
	batch := make(map[string]json.RawMessage, len(keys))
	for _, key := range keys {
		path, err := keyPath(key)
		if err != nil {
			return err
		}
		if err := addPath(batch, path, null); err != nil {
			return err
		}
	}
	return d.patch(ctx, "", batch)
}

func (d *database) Update(ctx context.Context, key *record.Key, updates []update.Update, conditions ...dal.Precondition) error {
	exists, err := existsCondition(conditions)
	if err != nil {
		return err
	}
	if exists {
		return d.runReadwrite(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
			return tx.Update(ctx, key, updates, conditions...)
		})
	}
	path, err := keyPath(key)
	if err != nil {
		return err
	}
	patch, err := fieldUpdates(path, updates)
	if err != nil {
		return err
	}
	return d.patch(ctx, path, patch)
}

func (d *database) UpdateRecord(ctx context.Context, r record.Record, updates []update.Update, conditions ...dal.Precondition) error {
	return d.Update(ctx, r.Key(), updates, conditions...)
}

func (d *database) UpdateMulti(ctx context.Context, keys []*record.Key, updates []update.Update, conditions ...dal.Precondition) error {
	switch len(keys) {
	case 0:
		return ctx.Err()
	case 1:
		return d.Update(ctx, keys[0], updates, conditions...)
	}
	exists, err := existsCondition(conditions)
	if err != nil {
		return err
	}
	if exists {
		return fmt.Errorf("%w: multi-record precondition", dal.ErrNotSupported)
	}
	paths := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		path, err := keyPath(key)
		if err != nil {
			return err
		}
		if err := addPath(paths, path, struct{}{}); err != nil {
			return err
		}
	}
	if err := validateDisjoint(paths); err != nil {
		return err
	}
	batch := make(map[string]json.RawMessage)
	for path := range paths {
		fields, err := fieldUpdates(path, updates)
		if err != nil {
			return err
		}
		for field, value := range fields {
			batch[path+"/"+field] = value
		}
	}
	return d.patch(ctx, "", batch)
}

func (d *database) patch(ctx context.Context, base string, items map[string]json.RawMessage) error {
	if len(items) == 0 {
		return ctx.Err()
	}
	if err := validateDisjoint(items); err != nil {
		return err
	}
	patch := make(map[string]any, len(items))
	for path, value := range items {
		patch[path] = value
	}
	_, err := mutate(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, d.client.NewRef(base).Update(ctx, patch)
	})
	return err
}

func existsCondition(conditions []dal.Precondition) (bool, error) {
	filtered := make([]dal.Precondition, 0, len(conditions))
	for _, condition := range conditions {
		if condition != nil {
			filtered = append(filtered, condition)
		}
	}
	parsed := dal.GetPreconditions(filtered...)
	if !parsed.LastUpdateTime().IsZero() {
		return false, fmt.Errorf("%w: last update time precondition", dal.ErrNotSupported)
	}
	return parsed.Exists(), nil
}
