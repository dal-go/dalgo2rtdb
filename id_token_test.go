package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

const fixtureToken = "fixture.test.signature"

func idTokenConfig(t *testing.T) Config {
	t.Helper()
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing-adc.json"))
	t.Setenv("GOOGLE_SDK_GO_LOGGING_LEVEL", "debug")
	return Config{ID: "token", ProjectID: demoProject, DatabaseURL: "https://" + publisherHost}
}

func staticIDToken() *FirebaseIDTokenSource {
	return &FirebaseIDTokenSource{Token: func(context.Context) (string, error) { return fixtureToken, nil }}
}

func TestFirebaseIDTokenConfig(t *testing.T) {
	cfg := idTokenConfig(t)
	source := staticIDToken()
	for _, opts := range []Options{
		{FirebaseIDToken: &FirebaseIDTokenSource{}},
		{FirebaseIDToken: source, ServiceUID: "service"},
		{FirebaseIDToken: source, RulesUID: "emulator"},
	} {
		_, err := NewDBWithOptions(t.Context(), cfg, opts)
		expectIs(t, err, ErrInvalidConfig)
	}
	opts := Options{FirebaseIDToken: source}
	for _, endpoint := range []string{
		"https://demo.firebaseio.com", "https://" + publisherHost + "/", "https://demo.asia-southeast1.firebasedatabase.app",
	} {
		cfg.DatabaseURL = endpoint
		_, err := NewDBWithOptions(t.Context(), cfg, opts)
		must(t, err)
	}
	for _, endpoint := range []string{
		"127.0.0.1:1234/?ns=demo", "http://demo.firebaseio.com",
		"https://demo.firestore.com", "https://demo.firebasedatabase.app",
		"https://a.b.c.firebasedatabase.app", "https://a.firebaseio.com.attacker.invalid",
		"https://demo.firebaseio.com:443", "https://user@demo.firebaseio.com", "https://demo.firebaseio.com/#",
		"https://demo.firebaseio.com/?auth=" + fixtureToken,
	} {
		cfg.DatabaseURL = endpoint
		_, err := NewDBWithOptions(t.Context(), cfg, opts)
		expectIs(t, err, ErrInvalidConfig)
		if strings.Contains(err.Error(), fixtureToken) {
			t.Fatal("configuration error disclosed a credential")
		}
	}
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "127.0.0.1:1234")
	cfg.DatabaseURL = "https://" + publisherHost
	_, err := NewDBWithOptions(t.Context(), cfg, opts)
	expectIs(t, err, ErrInvalidConfig)
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:firebase-id-token-dispatch
func TestFirebaseIDTokenRefreshAndConditionalWrites(t *testing.T) {
	cfg := idTokenConfig(t)
	cfg.QueryResponseLimits = map[string]int64{"jobs": 8}
	var refresh, dispatch, etags, patches, queries int
	source := &FirebaseIDTokenSource{Token: func(ctx context.Context) (string, error) {
		refresh++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("operation deadline missing")
		}
		return fmt.Sprintf("%s%d", fixtureToken, refresh), nil
	}}
	base := rtFunc(func(r *http.Request) (*http.Response, error) {
		dispatch++
		if r.Body != nil {
			defer func() { must(t, r.Body.Close()) }()
		}
		q := r.URL.Query()
		if r.URL.Scheme != "https" || r.URL.Host != publisherHost || len(q["auth"]) != 1 ||
			q.Get("auth") != fmt.Sprintf("%s%d", fixtureToken, dispatch) || q.Has("access_token") ||
			q.Has("ns") || q.Has(rulesOverrideParam) || r.Header.Get("Authorization") != "" {
			t.Fatal("expected the current token only on the configured instance")
		}
		switch r.Method {
		case http.MethodGet:
			if q.Has("orderBy") {
				queries++
				if q.Get("limitToFirst") != "2" || q.Get("orderBy") != `"$key"` {
					t.Fatal("bounded query parameters changed")
				}
				return jsonResponse(r, `{"a":{"count":1}}`), nil
			}
		case http.MethodPut:
			if r.Header.Get("If-Match") != `"snapshot"` {
				t.Fatal("conditional PUT lost its validator")
			}
			etags++
			if etags == 1 {
				resp := jsonResponse(r, `{"count":3}`)
				resp.StatusCode = http.StatusPreconditionFailed
				return resp, nil
			}
		case http.MethodPatch:
			patches++
			if r.URL.Path != "/.json" || q.Get("print") != "silent" {
				t.Fatal("unexpected multi-path patch")
			}
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
		default:
			t.Fatal("unexpected method")
		}
		return jsonResponse(r, `{"count":1}`), nil
	})
	db, err := newDBWithOptions(t.Context(), cfg, Options{FirebaseIDToken: source}, base)
	must(t, err)
	source.Token = nil // a constructed handle retains its original callback
	ctx := testContext(t)
	must(t, db.Get(ctx, rec("jobs", "snow 雪", &map[string]int{})))
	job := rec("jobs", "a", map[string]int{"count": 2})
	must(t, db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		return tx.Set(ctx, job)
	}))
	must(t, writes(db).SetMulti(ctx, []record.Record{job, rec("jobs", "b", true)}))
	query := queryBuilder("jobs", dal.DocumentID(), 2).SelectIntoRecord(rowFactory("jobs"))
	_, err = db.ExecuteQueryToRecordsReader(ctx, query)
	expectIs(t, err, ErrQueryResponseTooLarge)
	if refresh != dispatch || dispatch != 7 || etags != 2 || queries != 1 || patches != 1 {
		t.Fatalf("refresh=%d dispatch=%d etags=%d queries=%d patches=%d", refresh, dispatch, etags, queries, patches)
	}
}

func TestFirebaseIDTokenRejectsAmbiguousRequests(t *testing.T) {
	guard := idTokenTransport{
		host: publisherHost,
		token: func(context.Context) (string, error) {
			t.Fatal("invalid request acquired a credential")
			return "", nil
		},
		base: rtFunc(func(*http.Request) (*http.Response, error) {
			t.Fatal("invalid request dispatched")
			return nil, nil
		}),
	}
	const target = "https://" + publisherHost + "/jobs/a.json"
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.URL.Scheme = "http" },
		func(r *http.Request) { r.Host = "other.firebaseio.com" },
		func(r *http.Request) { r.URL.Host = "other.firebaseio.com" },
		func(r *http.Request) { r.URL.User = url.User("fixture") },
		func(r *http.Request) { r.URL.Opaque = "//other.invalid/jobs/a.json" },
		func(r *http.Request) { r.URL.Fragment = "fragment" },
		func(r *http.Request) { r.URL.Path = "/.settings/rules.json" },
		func(r *http.Request) { r.URL.Path = "/../jobs/a.json" },
		func(r *http.Request) { r.URL.Path = "/.json" },
		func(r *http.Request) { r.URL.RawPath = "/jobs%2fa.json" },
		func(r *http.Request) { r.RequestURI = target },
		func(r *http.Request) { r.Method = "POST" },
		func(r *http.Request) { r.Header["aUTHORIZATION"] = []string{"Bearer other"} },
		func(r *http.Request) { r.Header.Set("X-HTTP-Method-Override", "DELETE") },
		func(r *http.Request) { r.Header.Set("Cookie", "X=Y") },
	} {
		req, err := http.NewRequest(http.MethodGet, target, nil)
		must(t, err)
		change(req)
		_, err = guard.RoundTrip(req)
		expectIs(t, err, ErrBackend)
	}
	for _, query := range []string{"auth=owner", "%61uth=one", "AUTH=one", "access_token=x", "NS=x", "auth_variable_override=null", "ns=other", "orderBy=x&orderBy=y", "orderBy=%XX"} {
		req, err := http.NewRequest(http.MethodGet, target+"?"+query, nil)
		must(t, err)
		_, err = guard.RoundTrip(req)
		expectIs(t, err, ErrBackend)
	}
}

func TestFirebaseIDTokenErrors(t *testing.T) {
	for _, outcome := range []string{"blank", "invalid", "source", "cancel", "redirect", "denied", "lost"} {
		t.Run(outcome, func(t *testing.T) {
			cfg := idTokenConfig(t)
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			var acquisitions int
			source := &FirebaseIDTokenSource{Token: func(context.Context) (string, error) {
				acquisitions++
				switch outcome {
				case "blank":
					return "", nil
				case "invalid":
					return "owner", nil
				case "source":
					return fixtureToken, errors.New(fixtureToken)
				case "cancel":
					cancel()
				}
				return fixtureToken, nil
			}}
			calls := 0
			db, err := newDBWithOptions(ctx, cfg, Options{FirebaseIDToken: source}, rtFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Body != nil {
					defer func() { must(t, r.Body.Close()) }()
				}
				resp := jsonResponse(r, `{"error":"`+fixtureToken+`"}`)
				switch outcome {
				case "redirect":
					resp.StatusCode = http.StatusTemporaryRedirect
					resp.Header.Set("Location", "https://other.firebaseio.com/jobs/a.json")
				case "denied":
					resp.StatusCode = http.StatusUnauthorized
				case "lost":
					return nil, fmt.Errorf("lost %s", r.URL)
				default:
					t.Fatalf("dispatched after %s", outcome)
				}
				return resp, nil
			}))
			must(t, err)
			err = writes(db).Set(ctx, rec("jobs", "a", true))
			want := ErrBackend
			dispatches := 0
			switch outcome {
			case "cancel":
				want = context.Canceled
			case "lost":
				want, dispatches = ErrCommitUnknown, 1
			case "redirect", "denied":
				dispatches = 1
			}
			expectIs(t, err, want)
			if acquisitions != 1 || calls != dispatches || strings.Contains(err.Error(), fixtureToken) {
				t.Fatal("wrong number of attempts or leaked credential")
			}
		})
	}
}

func TestFirebaseIDTokenLeavesSDKRequestClean(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://"+publisherHost+"/jobs.json?limitToFirst=1", nil)
	must(t, err)
	guard := idTokenTransport{host: publisherHost, token: staticIDToken().Token,
		base: rtFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("auth") != fixtureToken {
				t.Error("missing token")
			}
			return jsonResponse(r, "null"), nil
		})}
	resp, err := guard.RoundTrip(req)
	must(t, err)
	defer func() { must(t, resp.Body.Close()) }()
	if resp.Request != req || req.URL.RawQuery != "limitToFirst=1" {
		t.Fatal("outbound credential exposed on SDK request")
	}
	canceled, cancel := context.WithCancel(req.Context())
	cancel()
	body := &measuredQueryBody{ReadCloser: io.NopCloser(strings.NewReader("test"))}
	req.Body = body
	_, err = guard.RoundTrip(req.WithContext(canceled))
	expectIs(t, err, context.Canceled)
	if !body.closed {
		t.Fatal("request body left open")
	}
}

func TestFirebaseIDTokenDiagnostics(t *testing.T) {
	// Enable diagnostics before SDK initialization and exercise both a
	// rejected source and a backend which echoes the secret in its error.
	executable, err := os.Executable()
	must(t, err)
	cmd := exec.CommandContext(testContext(t), executable, "-test.v", "-test.run=^TestFirebaseIDTokenErrors$")
	cmd.Env = append(os.Environ(), "GOOGLE_SDK_GO_LOGGING_LEVEL=debug")
	out, err := cmd.CombinedOutput()
	must(t, err)
	if strings.Contains(string(out), fixtureToken) || !strings.Contains(string(out), "--- PASS: TestFirebaseIDTokenErrors") {
		t.Fatal("ID token diagnostic isolation failed")
	}
}
