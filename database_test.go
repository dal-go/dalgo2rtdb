package dalgo2rtdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Existing callers can use Options as a map key. Keep that contract checked
// at compile time alongside the connection tests.
var _ map[Options]struct{}

func TestEndpointConfiguration(t *testing.T) {
	tests := []struct {
		name     string
		database string
		host     string
		endpoint string
		emulator string
	}{
		{
			name:     "production",
			database: "https://example.europe-west1.firebasedatabase.app/",
			endpoint: "https://example.europe-west1.firebasedatabase.app",
		},
		{
			name:     "environment emulator",
			database: "https://example.firebaseio.com",
			host:     "127.0.0.1:19121",
			endpoint: "localhost:19121?ns=example",
			emulator: "127.0.0.1:19121",
		},
		{
			name:     "explicit emulator takes precedence",
			database: "[::1]:19121/?ns=demo-instance",
			host:     "localhost:9000",
			endpoint: "localhost:19121?ns=demo-instance",
			emulator: "[::1]:19121",
		},
		{name: "unknown domain", database: "https://example.org"},
		{name: "invalid scheme", database: "http://example.firebaseio.com"},
		{name: "credentials", database: "https://secrets@example.firebaseio.com"},
		{name: "empty hosted port", database: "https://example.firebaseio.com:"},
		{name: "invalid emulator port", database: "localhost:87777/?ns=demo-instance"},
		{name: "emulator without namespace", database: "localhost:19121"},
		{name: "duplicate emulator namespace", database: "localhost:19121/?ns=one&ns=two"},
		{name: "malformed emulator query", database: "localhost:19121/?ns=one&extra=%ZZ"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint, emulator, err := endpointFor(test.database, test.host)
			if test.endpoint == "" {
				expectIs(t, err, ErrInvalidConfig)
				return
			}
			must(t, err)
			if endpoint != test.endpoint || emulator != test.emulator {
				t.Fatalf("got endpoint %q with emulator %q", endpoint, emulator)
			}
		})
	}
}

func TestGetRecordsInvalidKeyOnReusedRecord(t *testing.T) {
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	ctx := context.Background()
	requests := 0
	db, err := newDB(ctx, Config{
		ID: "test", ProjectID: "demo-test", DatabaseURL: "localhost:19121/?ns=demo-test",
	}, rtFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		return jsonResponse(req, `true`), nil
	}))
	must(t, err)
	var data bool
	r := rec("test", "valid", &data)
	must(t, db.Get(ctx, r))
	if !r.Exists() || !data {
		t.Fatal("initial read did not load the record")
	}
	r.Key().ID = "invalid/id"
	expectIs(t, db.Get(ctx, r), ErrInvalidKey)
	expectIs(t, r.Error(), ErrInvalidKey)
	expectIs(t, db.Get(ctx, nil), ErrInvalidKey)
	if requests != 1 {
		t.Fatalf("invalid reads issued a request: %d total requests", requests)
	}
	r.Key().ID = "valid"
	must(t, db.Get(ctx, r))
	must(t, r.Error())
}

func TestADCOperationContext(t *testing.T) {
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	credentialFile := filepath.Join(t.TempDir(), "credentials.json")
	must(t, os.WriteFile(credentialFile, []byte(`{"type":"authorized_user","client_id":"fixture","client_secret":"fixture","refresh_token":"fixture"}`), 0600))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentialFile)
	for _, test := range []struct {
		name     string
		tokenErr error
	}{
		{name: "after constructor cancellation"},
		{name: "operation canceled during token request", tokenErr: context.Canceled},
		{name: "operation deadline during token request", tokenErr: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			constructor, cancelConstructor := context.WithCancel(context.Background())
			defer cancelConstructor()
			var cancelOperation context.CancelFunc
			var tokenCalls, operationCalls int
			var observedTokenErr error
			db, err := newDB(constructor, Config{
				ID: "test", ProjectID: "demo-test", DatabaseURL: "https://demo-test.firebaseio.com",
			}, rtFunc(func(req *http.Request) (*http.Response, error) {
				if req.Body != nil {
					defer func() { must(t, req.Body.Close()) }()
				}
				switch req.URL.Host {
				case "oauth2.googleapis.com":
					tokenCalls++
					if tokenCalls == 1 && test.tokenErr != nil {
						if test.tokenErr == context.Canceled {
							cancelOperation()
						}
						select {
						case <-req.Context().Done():
							observedTokenErr = req.Context().Err()
							return nil, observedTokenErr
						case <-time.After(3 * time.Second):
							return nil, fmt.Errorf("token request lost its operation context")
						}
					}
					if err := req.Context().Err(); err != nil {
						return nil, err
					}
					return jsonResponse(req, `{"access_token":"fixture","token_type":"Bearer","expires_in":3600}`), nil
				case "demo-test.firebaseio.com":
					operationCalls++
					if req.Header.Get("Authorization") != "Bearer fixture" {
						t.Error("RTDB operation did not use fixture ADC")
					}
					if req.Method == http.MethodGet && req.URL.Query().Get("shallow") != "true" {
						t.Error("existence check requested the full subtree")
					}
					return jsonResponse(req, `true`), nil
				default:
					return nil, fmt.Errorf("unexpected HTTP host %s", req.URL.Host)
				}
			}))
			must(t, err)
			cancelConstructor()
			wantTokenCalls := 1
			if test.tokenErr != nil {
				ctx := context.Background()
				if test.tokenErr == context.DeadlineExceeded {
					ctx, cancelOperation = context.WithTimeout(ctx, time.Second)
				} else {
					ctx, cancelOperation = context.WithCancel(ctx)
				}
				defer cancelOperation()
				err = writes(db).Set(ctx, rec("test", "adc", true))
				expectIs(t, err, test.tokenErr)
				if operationCalls != 0 || tokenCalls != 1 || observedTokenErr != test.tokenErr || errors.Is(err, ErrCommitUnknown) {
					t.Fatalf("RTDB requests %d, token requests %d, token error %v, operation error %v", operationCalls, tokenCalls, observedTokenErr, err)
				}
				wantTokenCalls++
			}
			exists(t, context.Background(), db, key("test", "adc"), true)
			if operationCalls != 1 || tokenCalls != wantTokenCalls {
				t.Fatalf("RTDB requests %d, token requests %d", operationCalls, tokenCalls)
			}
		})
	}
}

func TestADCMetadataDiagnostics(t *testing.T) {
	const (
		childEnv = "DALGO_RTDB_TEST_METADATA_CHILD"
		logEnv   = "GOOGLE_SDK_GO_LOGGING_LEVEL"
		token    = "synthetic-dalgo-metadata-token"
		complete = "fixture metadata ADC assertions completed"
	)

	if os.Getenv(childEnv) != "1" {
		// Metadata availability is cached in the SDK. Start a fresh process
		// with debug logging enabled before any SDK code runs.
		executable, err := os.Executable()
		must(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "-test.v", "-test.run=^"+regexp.QuoteMeta(t.Name())+"$")
		cmd.Env = append(os.Environ(), childEnv+"=1", logEnv+"=debug")
		output, err := cmd.CombinedOutput()
		if strings.Contains(string(output), token) {
			t.Fatal("SDK diagnostics emitted a metadata access token")
		}
		if err != nil {
			t.Fatalf("isolated metadata ADC test failed: %v", err)
		}
		if !strings.Contains(string(output), complete) {
			t.Fatal("isolated metadata ADC test did not complete its assertions")
		}
		return
	}

	// Prevent selection of either a real credential file or a real metadata
	// endpoint. The fake server is the only network endpoint used.
	credentialHome := t.TempDir()
	t.Setenv("HOME", credentialHome)
	t.Setenv("APPDATA", credentialHome)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/computeMetadata/v1/instance/service-accounts/default/token" ||
			req.Header.Get("Metadata-Flavor") != "Google" {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, token); err != nil {
			t.Error("could not write fixture metadata response")
		}
	}))
	defer server.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(server.URL, "http://"))

	defaultLogger := slog.Default()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := newDB(ctx, Config{
		ID: "test", ProjectID: "demo-test", DatabaseURL: "https://demo-test.firebaseio.com",
	}, rtFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "demo-test.firebaseio.com" || req.Header.Get("Authorization") != "Bearer "+token {
			return nil, errors.New("RTDB request did not use fixture metadata ADC")
		}
		return jsonResponse(req, `true`), nil
	}))
	must(t, err)
	exists(t, ctx, db, key("test", "adc"), true)
	if os.Getenv(logEnv) != "debug" {
		t.Fatal("adapter changed the process SDK logging configuration")
	}
	if slog.Default() != defaultLogger {
		t.Fatal("adapter replaced the process default logger")
	}
	t.Log(complete)
}

func jsonResponse(req *http.Request, payload string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}, "Etag": {`"snapshot"`}},
		Body:       io.NopCloser(strings.NewReader(payload)),
		Request:    req,
	}
}
