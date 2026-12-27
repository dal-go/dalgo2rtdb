package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func snapshotFixture(t *testing.T) Config {
	t.Helper()
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	return Config{ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19621/?ns=demo-test"}
}

func TestSnapshotCacheLimitsAndExpiry(t *testing.T) {
	tests := []struct {
		name        string
		cfg         SnapshotCacheConfig
		paths       string
		conditional []bool
	}{
		{
			name: "entry limit", cfg: SnapshotCacheConfig{MaxEntries: 1, MaxBytes: 128, TTL: time.Minute},
			paths: "aaba", conditional: []bool{false, true, false, false},
		},
		{
			name: "cumulative byte limit", cfg: SnapshotCacheConfig{MaxEntries: 4, MaxBytes: 24, TTL: time.Minute},
			paths: "aaba", conditional: []bool{false, true, false, false},
		},
		{
			name: "oversized entry", cfg: SnapshotCacheConfig{MaxEntries: 4, MaxBytes: 10, TTL: time.Minute},
			paths: "aa", conditional: []bool{false, false},
		},
		{
			name: "expiry", cfg: SnapshotCacheConfig{MaxEntries: 4, MaxBytes: 128, TTL: time.Nanosecond},
			paths: "aa", conditional: []bool{false, false},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := snapshotFixture(t)
			ctx := context.Background()
			calls := 0
			db, err := newDBWithOptions(ctx, cfg, Options{SnapshotCache: &test.cfg}, rtFunc(func(req *http.Request) (*http.Response, error) {
				hasValidator := req.Header.Get("If-None-Match") != ""
				if calls >= len(test.conditional) || hasValidator != test.conditional[calls] {
					t.Errorf("request %d conditional = %v", calls+1, hasValidator)
				}
				calls++
				resp := jsonResponse(req, `{"n":1}`)
				resp.Header = http.Header{"Etag": []string{`"test"`}}
				if hasValidator {
					resp.StatusCode = http.StatusNotModified
					must(t, resp.Body.Close())
					resp.Body = http.NoBody
				}
				return resp, nil
			}))
			must(t, err)
			for _, id := range test.paths {
				readMap(t, ctx, db, key("test", string(id)))
			}
			if calls != len(test.conditional) {
				t.Fatalf("issued %d requests, want %d", calls, len(test.conditional))
			}
		})
	}
}

func TestSnapshotCacheFailedRevalidation(t *testing.T) {
	cfg := snapshotFixture(t)
	const private = "synthetic-private-data"
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	calls := 0
	db, err := newDBWithOptions(ctx, cfg, snapshotOptions(), rtFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		resp := jsonResponse(req, `{"data":"`+private+`"}`)
		switch calls {
		case 1:
			resp.Header = http.Header{"Etag": []string{`"initial"`}}
		case 2:
			resp.StatusCode = http.StatusForbidden
		case 3:
			// A changed response without an ETag cannot seed the cache.
			resp.Header.Del("Etag")
		case 4:
			cancel()
			resp.StatusCode = http.StatusNotModified
			must(t, resp.Body.Close())
			resp.Body = http.NoBody
		case 5:
			resp.Header = http.Header{"Etag": []string{`"next"`}}
		default:
			t.Errorf("unexpected request %d", calls)
		}
		if calls > 1 && req.Header.Get("If-None-Match") != `"initial"` {
			t.Error("failed revalidation replaced the validator")
		}
		return resp, nil
	}))
	must(t, err)
	r := key("test", "a")
	readMap(t, ctx, db, r)
	for _, call := range []struct {
		ctx  context.Context
		want error
	}{{ctx, ErrBackend}, {ctx, ErrBackend}, {canceled, context.Canceled}, {canceled, context.Canceled}} {
		var dst map[string]string
		err := db.Get(call.ctx, rec("test", "a", &dst))
		if !errors.Is(err, call.want) || strings.Contains(fmt.Sprint(err), private) || dst != nil {
			t.Fatalf("failed read did not return a private %v with no data", call.want)
		}
	}
	readMap(t, ctx, db, r)
	if calls != 5 {
		t.Fatalf("issued %d requests, want 5", calls)
	}
}

func TestSnapshotOptionsRejectedBeforeIO(t *testing.T) {
	cfg := snapshotFixture(t)
	ctx := context.Background()
	for _, cache := range []SnapshotCacheConfig{
		{MaxEntries: 0, MaxBytes: 128, TTL: time.Minute},
		{MaxEntries: 1, MaxBytes: -1, TTL: time.Minute},
		{MaxEntries: 1, MaxBytes: 128, TTL: 0},
	} {
		_, err := NewDBWithOptions(ctx, cfg, Options{SnapshotCache: &cache})
		expectIs(t, err, ErrInvalidConfig)
	}
	_, err := NewDBWithOptions(ctx, cfg, Options{RulesUID: " "})
	expectIs(t, err, ErrInvalidConfig)
	cfg.DatabaseURL = "https://demo-test.firebaseio.com"
	_, err = NewDBWithOptions(ctx, cfg, Options{RulesUID: "scoped"})
	expectIs(t, err, ErrInvalidConfig)
}

func TestScopedTransportRequiresExactOverride(t *testing.T) {
	const override = `{"uid":"scoped"}`
	calls := 0
	transport := emulatorTransport{
		address:      "localhost:19621",
		authOverride: override,
		base: rtFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			return jsonResponse(req, "null"), nil
		}),
	}
	for _, query := range []string{"", "auth_variable_override=null", "auth_variable_override=%7B%22uid%22%3A%22scoped%22%7D&auth_variable_override=null"} {
		req, err := http.NewRequest(http.MethodGet, "http://localhost:19621/test.json?"+query, nil)
		must(t, err)
		_, err = transport.RoundTrip(req)
		expectIs(t, err, ErrBackend)
	}
	if calls != 0 {
		t.Fatalf("mis-scoped requests were dispatched: %d", calls)
	}
}
