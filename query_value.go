package dalgo2rtdb

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
)

func validateValueIndexRoots(roots []string) (map[string]struct{}, error) {
	if len(roots) == 0 {
		return nil, nil
	}
	configured := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		if !validSegment(root) {
			return nil, fmt.Errorf("%w: invalid value index root", ErrInvalidConfig)
		}
		configured[root] = struct{}{}
	}
	return configured, nil
}

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:greatest-indexed-value
func (d *database) greatestValueRows(ctx context.Context, collection string) ([]queryRow, error) {
	var raw json.RawMessage
	query := d.client.NewRef(collection).OrderByValue().LimitToLast(1)
	if err := d.getQueryResponse(ctx, collection, query, &raw); err != nil {
		return nil, err
	}

	// Only native null establishes emptiness. Require the singleton keyed
	// envelope to avoid interpreting a numeric-key array as absent or guessing
	// its selected child. JSON v2 rejects duplicate names.
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, null) {
		return nil, nil
	}
	var nodes map[string]json.RawMessage
	if len(raw) == 0 || raw[0] != '{' || jsonv2.Unmarshal(raw, &nodes) != nil || len(nodes) != 1 {
		return nil, fmt.Errorf("%w: invalid greatest-value query response", ErrInvalidData)
	}
	for key, value := range nodes {
		if missing(value) {
			break
		}
		return []queryRow{{key: key, value: value}}, nil
	}
	return nil, fmt.Errorf("%w: missing greatest-value query row", ErrInvalidData)
}
