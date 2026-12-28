package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
)

const publisherHost = "demo-publisher.europe-west1.firebasedatabase.app"

func hostedPublisherConfig(t *testing.T) Config {
	t.Helper()
	t.Setenv("FIREBASE_DATABASE_EMULATOR_HOST", "")
	credentialFile := filepath.Join(t.TempDir(), "credentials.json")
	must(t, os.WriteFile(credentialFile, []byte(`{"type":"authorized_user","client_id":"fixture","client_secret":"fixture","refresh_token":"fixture"}`), 0600))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credentialFile)
	return Config{ID: "publisher", ProjectID: "demo-publisher", DatabaseURL: "https://" + publisherHost}
}

func publisherADC(t *testing.T, rtdb rtFunc) http.RoundTripper {
	t.Helper()
	return rtFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer func() { must(t, req.Body.Close()) }()
		}
		switch req.URL.Host {
		case "oauth2.googleapis.com":
			return jsonResponse(req, `{"access_token":"fixture","token_type":"Bearer","expires_in":3600}`), nil
		case publisherHost:
			if req.URL.Scheme != "https" || req.Header.Get("Authorization") != "Bearer fixture" {
				t.Error("hosted RTDB did not use HTTPS and fixture ADC")
			}
			return rtdb(req)
		default:
			t.Error("fixture received an unexpected endpoint")
			return nil, ErrBackend
		}
	})
}

// specscore:verifies https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#ac:enforce-service-identity-at-dispatch
func TestServiceUIDHostedWire(t *testing.T) {
	cfg := hostedPublisherConfig(t)
	ctx := testContext(t)
	type outbound struct {
		method, path, ifMatch, print string
		uid                          string
	}
	var requests []outbound
	base := publisherADC(t, func(req *http.Request) (*http.Response, error) {
		query, err := url.ParseQuery(req.URL.RawQuery)
		must(t, err)
		var identity map[string]string
		if values := query[rulesOverrideParam]; len(values) != 0 {
			if len(values) != 1 {
				t.Fatal("scoped request carried multiple identities")
			}
			must(t, json.Unmarshal([]byte(values[0]), &identity))
			if len(identity) != 1 || identity["uid"] == "" {
				t.Fatal("override did not contain exactly one service UID")
			}
		}
		requests = append(requests, outbound{
			method: req.Method, path: req.URL.Path, ifMatch: req.Header.Get("If-Match"),
			print: query.Get("print"), uid: identity["uid"],
		})
		if req.Method == http.MethodPatch {
			if print := query["print"]; len(print) != 1 || print[0] != "silent" {
				t.Fatal("PATCH did not request one silent response")
			}
			body, err := io.ReadAll(req.Body)
			must(t, err)
			if string(body) != `{"publish/a":{"count":1},"publish/b":{"count":2}}` {
				t.Error("PATCH did not include both replacements atomically")
			}
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
		}
		return jsonResponse(req, `{"count":1}`), nil
	})
	const firstUID = "publisher-\"雪&+%<>"
	writer, err := newDBWithOptions(ctx, cfg, Options{ServiceUID: firstUID}, base)
	must(t, err)
	other, err := newDBWithOptions(ctx, cfg, Options{ServiceUID: "second-publisher"}, base)
	must(t, err)
	admin, err := newDB(ctx, cfg, base)
	must(t, err)

	a := rec("publish", "a", map[string]int{"count": 1})
	b := rec("publish", "b", map[string]int{"count": 2})
	must(t, writes(writer).SetMulti(ctx, []record.Record{a, b}))
	must(t, other.Get(ctx, rec("publish", "a", &map[string]int{})))
	must(t, admin.Get(ctx, rec("publish", "a", &map[string]int{})))
	must(t, writes(writer).Set(ctx, b))
	must(t, writer.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		return tx.Set(ctx, a)
	}))
	must(t, writes(writer).Delete(ctx, b.Key()))
	want := []outbound{
		{method: http.MethodPatch, path: "/.json", print: "silent", uid: firstUID},
		{method: http.MethodGet, path: "/publish/a.json", uid: "second-publisher"},
		{method: http.MethodGet, path: "/publish/a.json"},
		{method: http.MethodPut, path: "/publish/b.json", print: "silent", uid: firstUID},
		{method: http.MethodGet, path: "/publish/a.json", uid: firstUID},
		{method: http.MethodPut, path: "/publish/a.json", ifMatch: `"snapshot"`, uid: firstUID},
		{method: http.MethodDelete, path: "/publish/b.json", uid: firstUID},
	}
	if len(requests) != len(want) {
		t.Fatalf("got %d RTDB requests, want %d", len(requests), len(want))
	}
	for i, w := range want {
		if requests[i] != w {
			t.Errorf("RTDB request %d did not match the expected method, path, parameters and identity", i)
		}
	}
}

func TestServiceUIDSilentPatchAmbiguousDelivery(t *testing.T) {
	cfg := hostedPublisherConfig(t)
	for _, outcome := range []string{"lost", "canceled", "server-error", "redirect", "denied"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			requests := 0
			base := publisherADC(t, func(req *http.Request) (*http.Response, error) {
				requests++
				if req.Method != http.MethodPatch || req.URL.Query().Get("print") != "silent" {
					t.Error("unexpected request during scoped PATCH")
				}
				switch outcome {
				case "canceled":
					cancel()
					return nil, context.Canceled
				case "lost":
					return nil, io.ErrUnexpectedEOF
				default:
					resp := jsonResponse(req, `{"error":"private-fixture-content"}`)
					resp.StatusCode = http.StatusServiceUnavailable
					if outcome == "redirect" {
						resp.StatusCode = http.StatusTemporaryRedirect
						resp.Header.Set("Location", "https://elsewhere.firebaseio.com/publish.json")
					}
					if outcome == "denied" {
						resp.StatusCode = http.StatusUnauthorized
					}
					return resp, nil
				}
			})
			db, err := newDBWithOptions(ctx, cfg, Options{ServiceUID: "private-fixture-uid"}, base)
			must(t, err)
			batch := []record.Record{rec("publish", "a", true)}
			beforeDispatch, cancelBefore := context.WithCancel(ctx)
			cancelBefore()
			expectIs(t, writes(db).SetMulti(beforeDispatch, batch), context.Canceled)
			if requests != 0 {
				t.Fatal("pre-canceled PATCH was dispatched")
			}
			err = writes(db).SetMulti(ctx, batch)
			switch outcome {
			case "denied", "redirect":
				expectIs(t, err, ErrBackend)
				if errors.Is(err, ErrCommitUnknown) {
					t.Error("a confirmed rejection was reported as uncertain")
				}
			case "canceled":
				expectIs(t, err, context.Canceled)
				fallthrough
			default:
				expectIs(t, err, ErrCommitUnknown)
			}
			if requests != 1 {
				t.Fatalf("PATCH dispatched %d times", requests)
			}
			if message := err.Error(); strings.Contains(message, "private-fixture") || strings.Contains(message, publisherHost) {
				t.Error("failure disclosed request or response details")
			}
		})
	}
}

func TestServiceUIDRejectsBadConfig(t *testing.T) {
	cfg := hostedPublisherConfig(t)
	base := rtFunc(func(*http.Request) (*http.Response, error) {
		t.Error("invalid configuration made an HTTP request")
		return nil, ErrBackend
	})
	for _, uid := range []string{" ", " leading", "trailing\u00a0", "line\nbreak", "\xff", strings.Repeat("雪", 129)} {
		_, err := newDBWithOptions(testContext(t), cfg, Options{ServiceUID: uid}, base)
		expectIs(t, err, ErrInvalidConfig)
	}
	_, err := newDBWithOptions(testContext(t), cfg, Options{RulesUID: "legacy"}, base)
	expectIs(t, err, ErrInvalidConfig)
	cfg.DatabaseURL = "localhost:19121/?ns=demo-publisher"
	_, err = newDBWithOptions(testContext(t), cfg, Options{RulesUID: "same", ServiceUID: "same"}, base)
	expectIs(t, err, ErrInvalidConfig)
}

func TestRulesTransportRejectsUnsafeRequests(t *testing.T) {
	const override = `{"uid":"scoped"}`
	const endpoint = "https://" + publisherHost
	valid := url.Values{rulesOverrideParam: {override}}.Encode()
	base := rtFunc(func(*http.Request) (*http.Response, error) {
		t.Error("unsafe request reached the dispatch boundary")
		return nil, io.ErrUnexpectedEOF
	})
	for _, tc := range []struct {
		name, target, query string
		change              func(*http.Request)
	}{
		{name: "missing", target: endpoint},
		{name: "null", target: endpoint, query: rulesOverrideParam + "=null"},
		{name: "mis-scoped", target: endpoint, query: rulesOverrideParam + "=%7B%22uid%22%3A%22other%22%7D"},
		{name: "malformed encoding", target: endpoint, query: valid + "&unrelated=%ZZ"},
		{name: "semicolon separator", target: endpoint, query: valid + ";other=1"},
		{name: "duplicate", target: endpoint, query: valid + "&" + valid},
		{name: "encoded duplicate", target: endpoint, query: valid + "&%61uth_variable_override=null"},
		{name: "case alias", target: endpoint, query: valid + "&AUTH_VARIABLE_OVERRIDE=null"},
		{name: "alternate auth", target: endpoint, query: valid + "&auth=fixture"},
		{name: "alternate token", target: endpoint, query: valid + "&access_token=fixture"},
		{name: "hosted namespace", target: endpoint, query: valid + "&ns=other"},
		{name: "other Firebase instance", target: "https://other.firebaseio.com", query: valid},
		{name: "wrong scheme", target: "http://" + publisherHost, query: valid},
		{name: "authority mismatch", target: endpoint, query: valid, change: func(req *http.Request) { req.Host = "other.firebaseio.com" }},
		{name: "opaque authority", target: endpoint, query: valid, change: func(req *http.Request) { req.URL.Opaque = "//other.firebaseio.com/publish.json" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport, err := newRulesTransport(mutationTransport{base: base}, endpoint, false, override)
			must(t, err)
			body := &trackedRequestBody{Reader: strings.NewReader("true")}
			_, err = mutate(context.Background(), func(ctx context.Context) (struct{}, error) {
				req, err := http.NewRequestWithContext(ctx, http.MethodPatch, tc.target+"/publish.json?"+tc.query, body)
				must(t, err)
				if tc.change != nil {
					tc.change(req)
				}
				_, err = transport.RoundTrip(req)
				return struct{}{}, err
			})
			expectIs(t, err, ErrBackend)
			if errors.Is(err, ErrCommitUnknown) || !body.closed {
				t.Fatal("guard rejection did not close the body cleanly before dispatch")
			}
		})
	}
	for i, namespace := range []string{"", "&ns=other", "&ns=demo&ns=demo", "&NS=demo", "&ns=demo&NS=other"} {
		t.Run(fmt.Sprintf("emulator-namespace-%d", i), func(t *testing.T) {
			transport, err := newRulesTransport(base, "localhost:19121?ns=demo", true, override)
			must(t, err)
			req, err := http.NewRequest(http.MethodGet, "http://localhost:19121/publish.json?"+valid+namespace, nil)
			must(t, err)
			_, err = transport.RoundTrip(req)
			expectIs(t, err, ErrBackend)
		})
	}
}
