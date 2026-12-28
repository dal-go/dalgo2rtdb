package dalgo2rtdb

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"
)

const rulesOverrideParam = "auth_variable_override"

// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:emulator-rules-identity
// specscore:implements https://specscore.org/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter#req:scoped-service-identity
func (opts Options) rulesOverride(emulator bool) (map[string]any, string, error) {
	uid := opts.ServiceUID
	if opts.RulesUID != "" {
		if uid != "" || !emulator {
			return nil, "", fmt.Errorf("%w: RulesUID requires an emulator and cannot be combined with ServiceUID", ErrInvalidConfig)
		}
		uid = opts.RulesUID
	}
	if uid == "" {
		return nil, "", nil
	}
	if !utf8.ValidString(uid) || utf8.RuneCountInString(uid) > 128 ||
		strings.TrimSpace(uid) != uid || strings.ContainsFunc(uid, unicode.IsControl) {
		return nil, "", fmt.Errorf("%w: invalid Security Rules UID", ErrInvalidConfig)
	}
	override := map[string]any{"uid": uid}
	encoded, err := json.Marshal(override)
	if err != nil {
		return nil, "", fmt.Errorf("%w: invalid Security Rules override", ErrInvalidConfig)
	}
	return override, string(encoded), nil
}

type rulesTransport struct {
	base         http.RoundTripper
	scheme       string
	host         string
	namespace    string
	authOverride string
}

func newRulesTransport(base http.RoundTripper, endpoint string, emulator bool, override string) (rulesTransport, error) {
	if emulator {
		// Match the SDK's loopback destination before emulatorTransport reroutes
		// the validated request to the configured emulator address.
		endpoint = "http://" + endpoint
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return rulesTransport{}, fmt.Errorf("%w: invalid scoped database endpoint", ErrInvalidConfig)
	}
	return rulesTransport{
		base: base, scheme: parsed.Scheme, host: parsed.Host,
		namespace: parsed.Query().Get("ns"), authOverride: override,
	}, nil
}

// RoundTrip guards the SDK's exact override and destination before the mutation
// transport records a dispatch. A rejected request cannot use admin privileges.
func (t rulesTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	if u == nil || u.Opaque != "" || u.User != nil || u.Fragment != "" || req.RequestURI != "" ||
		u.Scheme != t.scheme || u.Host != t.host || req.Host != "" && req.Host != t.host {
		return rejectRequest(req, fmt.Errorf("%w: unexpected Security Rules endpoint", ErrBackend))
	}
	query, err := url.ParseQuery(u.RawQuery)
	overrides := query[rulesOverrideParam]
	if err != nil || t.authOverride == "" || len(overrides) != 1 || overrides[0] != t.authOverride {
		return rejectRequest(req, fmt.Errorf("%w: missing or invalid Security Rules override", ErrBackend))
	}
	for key := range query {
		switch lower := strings.ToLower(key); lower {
		case "auth", "access_token":
			return rejectRequest(req, fmt.Errorf("%w: unexpected query credentials", ErrBackend))
		case rulesOverrideParam, "ns":
			if key != lower {
				return rejectRequest(req, fmt.Errorf("%w: ambiguous Security Rules query", ErrBackend))
			}
		}
	}
	if ns := query["ns"]; (t.namespace == "" && len(ns) != 0) ||
		(t.namespace != "" && (len(ns) != 1 || ns[0] != t.namespace)) {
		return rejectRequest(req, fmt.Errorf("%w: unexpected Security Rules namespace", ErrBackend))
	}
	return t.base.RoundTrip(req)
}
