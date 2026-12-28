package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	firedb "firebase.google.com/go/v4/db"
)

func validateQueryResponseLimits(limits map[string]int64) (map[string]int64, error) {
	var configured map[string]int64
	for segment, limit := range limits {
		if !validSegment(segment) || limit < 0 {
			return nil, fmt.Errorf("%w: invalid query response limit or path segment", ErrInvalidConfig)
		}
		if limit > 0 {
			if configured == nil {
				configured = make(map[string]int64, len(limits))
			}
			configured[segment] = limit
		}
	}
	return configured, nil
}

type queryResponseKey struct{}

type queryResponseBudget struct {
	limit    int64
	cancel   context.CancelFunc
	exceeded bool
}

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:bounded-query-response-bytes
func (d *database) getQueryResponse(ctx context.Context, collection string, query *firedb.Query, out *json.RawMessage) error {
	root, _, _ := strings.Cut(collection, "/")
	limit := d.queryResponseLimits[root]
	if limit == 0 {
		return backendError(ctx, "bounded query", query.Get(ctx, out))
	}
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	budget := &queryResponseBudget{limit: limit, cancel: cancel}
	err := query.Get(context.WithValue(reqCtx, queryResponseKey{}, budget), out)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if budget.exceeded {
		return ErrQueryResponseTooLarge
	}
	return backendError(ctx, "bounded query", err)
}

func (b *queryResponseBudget) exceed() error {
	b.exceeded = true
	// The Firebase SDK retries body read failures and transport errors. Cancel
	// this query before it can dispatch another attempt or wait for backoff.
	b.cancel()
	return ErrQueryResponseTooLarge
}

type queryResponseTransport struct{ base http.RoundTripper }

func (t queryResponseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	budget, _ := req.Context().Value(queryResponseKey{}).(*queryResponseBudget)
	if err != nil || budget == nil || resp == nil || resp.Body == nil {
		return resp, err
	}
	if resp.ContentLength > budget.limit {
		err := budget.exceed()
		_ = resp.Body.Close()
		return nil, err
	}
	resp.Body = &queryResponseBody{ReadCloser: resp.Body, budget: budget, remaining: budget.limit}
	return resp, nil
}

type queryResponseBody struct {
	io.ReadCloser
	budget    *queryResponseBudget
	remaining int64
}

func (b *queryResponseBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.remaining > 0 {
		n, err := b.ReadCloser.Read(p[:min(int64(len(p)), b.remaining)])
		b.remaining -= int64(n)
		return n, err
	}
	// The exact limit is valid. Probe for EOF without passing an excess byte
	// to the SDK or adding one to a potentially maximal configured limit.
	var probe [1]byte
	n, err := b.ReadCloser.Read(probe[:])
	if n != 0 {
		return 0, b.budget.exceed()
	}
	return 0, err
}
