package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	firedb "firebase.google.com/go/v4/db"
	"firebase.google.com/go/v4/errorutils"
)

type mutationKey struct{}

type mutation struct {
	cancel     context.CancelFunc
	dispatched bool
	uncertain  bool
	status     int
}

// The SDK retries network and 503 responses, including writes. A replay of
// the same HTTP request could replace a new value or hide a prior commit
// behind a subsequent 412. Permit only one underlying dispatch per mutation.
type mutationTransport struct{ base http.RoundTripper }

func (t mutationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		return t.base.RoundTrip(req)
	}
	m, _ := req.Context().Value(mutationKey{}).(*mutation)
	if m == nil || m.dispatched {
		return rejectRequest(req, ErrCommitUnknown)
	}
	if err := req.Context().Err(); err != nil {
		return rejectRequest(req, err)
	}
	m.dispatched = true
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		m.markUncertain()
		return resp, err
	}
	m.status = resp.StatusCode
	if m.status >= 500 {
		m.markUncertain()
	}
	if resp.Body != nil {
		resp.Body = guardedBody{ReadCloser: resp.Body, mutation: m}
	}
	return resp, nil
}

func rejectRequest(req *http.Request, err error) (*http.Response, error) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return nil, err
}

func (m *mutation) markUncertain() {
	m.uncertain = true
	m.cancel()
}

type guardedBody struct {
	io.ReadCloser
	mutation *mutation
}

func (b guardedBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		b.mutation.markUncertain()
	}
	return n, err
}

func backendError(ctx context.Context, operation string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// The SDK's errors can include the endpoint and untrusted response body.
	if response := errorutils.HTTPResponse(err); response != nil {
		return fmt.Errorf("%w: %s returned HTTP %d", ErrBackend, operation, response.StatusCode)
	}
	return fmt.Errorf("%w: %s", ErrBackend, operation)
}

func mutate[T any](ctx context.Context, action func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	state := &mutation{cancel: cancel}
	value, err := action(context.WithValue(reqCtx, mutationKey{}, state))
	if state.uncertain || (err != nil && state.dispatched && ctx.Err() != nil &&
		(state.status < 400 || state.status >= 500)) {
		return zero, errors.Join(ErrCommitUnknown, ctx.Err())
	}
	if err != nil && state.status >= 300 {
		return zero, fmt.Errorf("%w: write returned HTTP %d", ErrBackend, state.status)
	}
	return value, backendError(ctx, "write", err)
}

func (d *database) read(ctx context.Context, path string) (json.RawMessage, error) {
	if d.cache.includes(path) {
		value, err := d.revalidateSnapshot(ctx, path)
		return value.raw, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var raw json.RawMessage
	err := d.client.NewRef(path).Get(ctx, &raw)
	return raw, backendError(ctx, "read", err)
}

func (d *database) readSnapshot(ctx context.Context, path string) (json.RawMessage, string, error) {
	if d.cache.includes(path) {
		value, err := d.revalidateSnapshot(ctx, path)
		return value.raw, value.etag, err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	value, err := d.fetchSnapshot(ctx, d.client.NewRef(path))
	return value.raw, value.etag, err
}

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:revalidated-snapshot-cache
func (d *database) revalidateSnapshot(ctx context.Context, path string) (snapshot, error) {
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}
	ref := d.client.NewRef(path)
	previous, found := d.cache.get(path)
	if !found {
		value, err := d.fetchSnapshot(ctx, ref)
		if err == nil {
			d.cache.put(path, value)
		}
		return value, err
	}
	var raw json.RawMessage
	changed, etag, err := ref.GetIfChanged(ctx, previous.etag, &raw)
	if err != nil {
		return snapshot{}, backendError(ctx, "revalidate conditional snapshot", err)
	}
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}
	if !changed {
		return previous, nil
	}
	if etag == "" {
		return snapshot{}, fmt.Errorf("%w: missing ETag", ErrBackend)
	}
	value := snapshot{raw: raw, etag: etag}
	d.cache.put(path, value)
	return value, nil
}

func (d *database) fetchSnapshot(ctx context.Context, ref *firedb.Ref) (snapshot, error) {
	var raw json.RawMessage
	etag, err := ref.GetWithETag(ctx, &raw)
	if err != nil {
		return snapshot{}, backendError(ctx, "read conditional snapshot", err)
	}
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}
	if etag == "" {
		return snapshot{}, fmt.Errorf("%w: missing ETag", ErrBackend)
	}
	return snapshot{raw: raw, etag: etag}, nil
}

func (d *database) replaceIfUnchanged(ctx context.Context, path, etag string, value json.RawMessage) (bool, error) {
	return mutate(ctx, func(ctx context.Context) (bool, error) {
		return d.client.NewRef(path).SetIfUnchanged(ctx, etag, value)
	})
}

type emulatorTransport struct {
	base         http.RoundTripper
	address      string
	authOverride string
}

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:emulator-rules-identity
func (t emulatorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.authOverride != "" {
		query, err := url.ParseQuery(req.URL.RawQuery)
		overrides := query["auth_variable_override"]
		if err != nil || len(overrides) != 1 || overrides[0] != t.authOverride {
			return rejectRequest(req, fmt.Errorf("%w: missing or invalid Security Rules override", ErrBackend))
		}
	}
	local := req.Clone(req.Context())
	local.URL.Host = t.address
	local.Host = t.address
	return t.base.RoundTrip(local)
}
