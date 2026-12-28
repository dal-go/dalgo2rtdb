package dalgo2rtdb

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

// FirebaseIDTokenSource obtains a current Firebase Auth ID token. The caller
// owns credential verification and renewal. Keep one identity per handle.
type FirebaseIDTokenSource struct {
	// Token must respect cancellation and be safe for concurrent calls.
	Token func(context.Context) (string, error)
}

// Bind the handle to a single DNS label and, for regional instances, one
// region. Ports, alternate encodings and arbitrary subdomains are excluded.
var (
	tokenEndpoint = regexp.MustCompile(`^https://[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.(firebaseio\.com|[a-z]+-[a-z]+[0-9]+\.firebasedatabase\.app)/?$`)
	compactToken  = regexp.MustCompile(`^[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+$`)
)

type idTokenTransport struct {
	base  http.RoundTripper
	host  string
	token func(context.Context) (string, error)
}

// Only the final HTTP transport sees the credential. The SDK's request,
// retry state and diagnostics retain the original URL. The caller verifies
// the identity and manages token renewal, and Firebase evaluates its rules.
//
// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:firebase-id-token
func (t idTokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !t.validRequest(req) {
		return rejectRequest(req, fmt.Errorf("%w: invalid Firebase ID token request", ErrBackend))
	}
	ctx := req.Context()
	if err := ctx.Err(); err != nil {
		return rejectRequest(req, err)
	}
	token, err := t.token(ctx)
	if ctx.Err() != nil {
		return rejectRequest(req, ctx.Err())
	}
	if err != nil || !compactToken.MatchString(token) {
		// The Firebase SDK retries all transport errors. Report a local
		// authentication rejection so a failed refresh cannot silently
		// retry with another credential or be marked as a sent write.
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return &http.Response{StatusCode: http.StatusUnauthorized, Status: "401 Unauthorized",
			Header: make(http.Header), Body: http.NoBody, Request: req}, nil
	}

	out := req.Clone(ctx)
	query := out.URL.Query()
	query.Set("auth", token)
	out.URL.RawQuery = query.Encode()
	resp, err := t.base.RoundTrip(out)
	if err != nil {
		// Network errors may quote the outgoing URL.
		return nil, ErrBackend
	}
	resp.Request = req
	return resp, nil
}

func (t idTokenTransport) validRequest(req *http.Request) bool {
	u := req.URL
	if u == nil || u.Scheme != "https" || u.Host != t.host || req.Host != "" && req.Host != t.host ||
		u.Opaque != "" || u.User != nil || u.Fragment != "" || u.RawFragment != "" || req.RequestURI != "" ||
		u.RawPath != "" && u.RawPath != u.Path || !strings.HasPrefix(u.Path, "/") || !strings.HasSuffix(u.Path, ".json") {
		return false
	}
	path := strings.TrimSuffix(u.Path[1:], ".json")
	if path != "" && validatePath(path) != nil || path == "" && req.Method != http.MethodPatch {
		return false
	}
	switch req.Method {
	case http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return false
	}
	for name := range req.Header {
		switch strings.ToLower(name) {
		case "authorization", "proxy-authorization", "cookie", "host", "x-http-method-override":
			return false
		}
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	// Permit only the SDK parameters this adapter uses. Never combine auth
	// with a namespace selector, an override or another credential.
	for name, values := range query {
		if len(values) != 1 {
			return false
		}
		switch name {
		case "print", "shallow", "orderBy", "startAt", "endAt", "limitToFirst", "limitToLast":
		default:
			return false
		}
	}
	return true
}
