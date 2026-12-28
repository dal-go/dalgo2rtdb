// Package dalgo2rtdb adapts Firebase Realtime Database to DALgo. Its optimistic
// transactions operate on one record subtree.
package dalgo2rtdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/auth/credentials"
	"cloud.google.com/go/auth/httptransport"
	firebase "firebase.google.com/go/v4"
	firedb "firebase.google.com/go/v4/db"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"golang.org/x/oauth2"
	"google.golang.org/api/option"
)

const maxDepth = 32

var (
	// ErrInvalidConfig identifies invalid connection or adapter configuration.
	ErrInvalidConfig = errors.New("rtdb: invalid configuration")
	// ErrInvalidKey identifies keys that do not map safely to an RTDB path.
	ErrInvalidKey = errors.New("rtdb: invalid key")
	// ErrInvalidData identifies values that cannot safely be read or written.
	ErrInvalidData = errors.New("rtdb: invalid data")
	// ErrConflict identifies exhaustion of the confirmed ETag conflict budget.
	ErrConflict = errors.New("rtdb: transaction conflict")
	// ErrCommitUnknown means a write may have been accepted. Read authoritative
	// state before retrying an application operation.
	ErrCommitUnknown = errors.New("rtdb: commit outcome unknown")
	// ErrBackend identifies a Firebase operation failure whose details are private.
	ErrBackend = errors.New("rtdb: backend request failed")
	// ErrQueryResponseTooLarge identifies a query's HTTP response body that
	// exceeded its configured byte limit. Non-success response bodies count.
	// The redacted error identifies only the response overflow and omits the
	// HTTP status. The query returns a nil reader.
	ErrQueryResponseTooLarge = errors.New("rtdb: query response exceeded byte limit")
)

// Config identifies one RTDB instance. Each field index must also exist in the
// database rules at its collection path. Key-order queries need no declaration.
type Config struct {
	ID            string
	ProjectID     string
	DatabaseURL   string
	IndexedFields map[string][]string

	// QueryResponseLimits limits structured query response bytes by the first
	// canonical collection path segment. A zero or absent entry is unlimited.
	QueryResponseLimits map[string]int64

	// ValueIndexRoots enables greatest-value queries at the listed literal
	// root segments and their descendants. Configure .indexOn: ".value"
	// in RTDB Security Rules for every collection queried this way.
	ValueIndexRoots []string
}

// Options enables optional behavior for a single RTDB database handle.
type Options struct {
	SnapshotCache *SnapshotCacheConfig

	// GetMultiConcurrency limits concurrent reads per database-level GetMulti
	// call. Zero and one use serial reads. Values up to 32 are supported.
	GetMultiConcurrency int

	// RulesUID applies a Firebase Security Rules auth override in the emulator.
	// A nonempty UID is refused on hosted endpoints.
	RulesUID string

	// ServiceUID applies a literal Firebase Security Rules identity to this
	// handle on hosted RTDB or its configured emulator namespace. An empty UID
	// leaves authentication unchanged. ServiceUID and RulesUID are exclusive.
	ServiceUID string

	// FirebaseIDToken supplies a current Firebase Auth ID token for one fixed
	// identity. The callback must be safe for concurrent calls. Hosted only,
	// mutually exclusive with UID overrides. This mode does not use ADC.
	FirebaseIDToken *FirebaseIDTokenSource
}

type database struct {
	dal.ConcurrencyAvailable
	id                  string
	client              *firedb.Client
	indexes             map[string]map[string]bool
	cache               *snapshotCache
	getMultiConcurrency int
	queryResponseLimits map[string]int64
	valueIndexRoots     map[string]struct{}
}

var (
	_ dal.Backend      = (*database)(nil)
	_ dal.WriteSession = (*database)(nil)
)

// NewDB returns a DALgo database with a validated dal.WriteSession capability.
// Production connections use Application Default Credentials. An emulator can
// be configured with FIREBASE_DATABASE_EMULATOR_HOST or an explicit
// host:port/?ns=namespace DatabaseURL.
func NewDB(ctx context.Context, cfg Config) (dal.DB, error) {
	return NewDBWithOptions(ctx, cfg, Options{})
}

// NewDBWithOptions constructs a database handle with optional per-handle
// read policies, a scoped Security Rules identity or a Firebase ID token.
func NewDBWithOptions(ctx context.Context, cfg Config, opts Options) (dal.DB, error) {
	return newDBWithOptions(ctx, cfg, opts, http.DefaultTransport)
}

func newDB(ctx context.Context, cfg Config, base http.RoundTripper) (dal.DB, error) {
	return newDBWithOptions(ctx, cfg, Options{}, base)
}

func newDBWithOptions(ctx context.Context, cfg Config, opts Options, base http.RoundTripper) (dal.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.ID) == "" || strings.TrimSpace(cfg.ProjectID) == "" {
		return nil, fmt.Errorf("%w: ID and ProjectID are required", ErrInvalidConfig)
	}
	if opts.GetMultiConcurrency < 0 || opts.GetMultiConcurrency > maxGetMultiConcurrency {
		return nil, fmt.Errorf("%w: GetMultiConcurrency must be between zero and %d", ErrInvalidConfig, maxGetMultiConcurrency)
	}
	queryLimits, err := validateQueryResponseLimits(cfg.QueryResponseLimits)
	if err != nil {
		return nil, err
	}
	valueIndexRoots, err := validateValueIndexRoots(cfg.ValueIndexRoots)
	if err != nil {
		return nil, err
	}
	endpoint, emulatorAddr, err := endpointFor(cfg.DatabaseURL, os.Getenv("FIREBASE_DATABASE_EMULATOR_HOST"))
	if err != nil {
		return nil, err
	}
	scope, authOverride, err := opts.rulesOverride(emulatorAddr != "")
	if err != nil {
		return nil, err
	}
	if source := opts.FirebaseIDToken; source != nil {
		if source.Token == nil || scope != nil || emulatorAddr != "" || !tokenEndpoint.MatchString(cfg.DatabaseURL) {
			return nil, fmt.Errorf("%w: FirebaseIDToken requires a token callback and a hosted instance without UID overrides", ErrInvalidConfig)
		}
	}
	cache, err := newSnapshotCache(opts.SnapshotCache)
	if err != nil {
		return nil, err
	}
	firebaseConfig := firebase.Config{ProjectID: cfg.ProjectID, DatabaseURL: endpoint}
	if scope != nil {
		firebaseConfig.AuthOverride = &scope
	}
	indexes := make(map[string]map[string]bool, len(cfg.IndexedFields))
	for collection, fields := range cfg.IndexedFields {
		if err := validatePath(collection); err != nil || strings.Count(collection, "/") >= maxDepth-1 {
			return nil, fmt.Errorf("%w: invalid indexed collection", ErrInvalidConfig)
		}
		indexes[collection] = make(map[string]bool, len(fields))
		for _, field := range fields {
			if err := validatePath(field); err != nil || strings.Count(collection, "/")+strings.Count(field, "/") >= maxDepth-1 {
				return nil, fmt.Errorf("%w: invalid indexed child", ErrInvalidConfig)
			}
			indexes[collection][field] = true
		}
	}

	var transport http.RoundTripper = mutationTransport{base: base}
	if emulatorAddr != "" {
		transport = emulatorTransport{base: transport, address: emulatorAddr}
	}
	if scope != nil {
		transport, err = newRulesTransport(transport, endpoint, emulatorAddr != "", authOverride)
		if err != nil {
			return nil, err
		}
	}
	if opts.FirebaseIDToken != nil {
		transport = idTokenTransport{base: transport, host: strings.TrimPrefix(endpoint, "https://"), token: opts.FirebaseIDToken.Token}
	} else if emulatorAddr != "" {
		transport = &oauth2.Transport{
			Base:   transport,
			Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "owner"}),
		}
	} else {
		// The Cloud auth transport acquires tokens using each request's context.
		// The instance can outlive setup without detaching request cancellation.
		// A nil SDK logger can inherit process debug logging and emit
		// credential responses, including from the ADC metadata client.
		logger := slog.New(slog.DiscardHandler)
		authClient, err := httptransport.NewClient(&httptransport.Options{
			BaseRoundTripper: transport,
			Logger:           logger,
			DetectOpts: &credentials.DetectOptions{
				Scopes: []string{
					"https://www.googleapis.com/auth/firebase.database",
					"https://www.googleapis.com/auth/userinfo.email",
				},
				Client: &http.Client{Transport: base, Timeout: 30 * time.Second},
				Logger: logger,
			},
		})
		if err != nil {
			return nil, backendError(ctx, "initialize ADC", err)
		}
		transport = authClient.Transport
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(queryLimits) != 0 {
		transport = queryResponseTransport{base: transport}
	}
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	app, err := firebase.NewApp(ctx, &firebaseConfig, option.WithHTTPClient(client))
	if err != nil {
		return nil, backendError(ctx, "initialize app", err)
	}
	rtdb, err := app.Database(ctx)
	if err != nil {
		return nil, backendError(ctx, "initialize database", err)
	}
	return dal.NewDB(&database{
		id: cfg.ID, client: rtdb, indexes: indexes, cache: cache,
		getMultiConcurrency: opts.GetMultiConcurrency, queryResponseLimits: queryLimits, valueIndexRoots: valueIndexRoots,
	}), nil
}

func endpointFor(databaseURL, emulatorHost string) (endpoint, emulatorAddr string, err error) {
	if !strings.HasPrefix(databaseURL, "https://") {
		explicit, parseErr := url.Parse("http://" + databaseURL)
		if parseErr != nil || explicit == nil || explicit.User != nil || explicit.Fragment != "" ||
			(explicit.Path != "/" && explicit.Path != "") {
			return "", "", fmt.Errorf("%w: expected an HTTPS Firebase URL or host:port/?ns=namespace", ErrInvalidConfig)
		}
		query, parseErr := url.ParseQuery(explicit.RawQuery)
		if parseErr != nil || len(query) != 1 || len(query["ns"]) != 1 {
			return "", "", fmt.Errorf("%w: expected exactly one emulator namespace", ErrInvalidConfig)
		}
		return emulatorEndpoint(explicit.Host, query.Get("ns"))
	}

	production, parseErr := url.Parse(databaseURL)
	if parseErr != nil || production == nil || production.User != nil || production.Fragment != "" ||
		production.RawQuery != "" || production.ForceQuery || production.Host != production.Hostname() ||
		(production.Path != "" && production.Path != "/") {
		return "", "", fmt.Errorf("%w: expected a Firebase database instance URL", ErrInvalidConfig)
	}
	namespace, domain, ok := strings.Cut(production.Hostname(), ".")
	if !ok || !namespaceAllowed(namespace) || (domain != "firebaseio.com" &&
		domain != "firebasedatabase.app" && !strings.HasSuffix(domain, ".firebasedatabase.app")) {
		return "", "", fmt.Errorf("%w: expected a Firebase database instance hostname", ErrInvalidConfig)
	}
	if emulatorHost == "" {
		return "https://" + production.Host, "", nil
	}
	return emulatorEndpoint(emulatorHost, namespace)
}

func emulatorEndpoint(host, namespace string) (string, string, error) {
	hostname, port, err := net.SplitHostPort(host)
	if err != nil || hostname == "" || strings.ContainsAny(hostname, "/?@#%") || !namespaceAllowed(namespace) {
		return "", "", fmt.Errorf("%w: expected emulator host:port and namespace", ErrInvalidConfig)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", "", fmt.Errorf("%w: invalid emulator port", ErrInvalidConfig)
	}
	// The SDK parses a schema-less emulator authority as an opaque URI,
	// which excludes IP literals. The transport applies the actual authority.
	return "localhost:" + port + "?ns=" + namespace, host, nil
}

func namespaceAllowed(name string) bool {
	return name != "" && strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789-") == ""
}

func (d *database) ID() string { return d.id }

func (d *database) Adapter() dal.Adapter { return dal.NewAdapter("dalgo2rtdb", "") }

func (d *database) Schema() dal.Schema { return nil }

func (d *database) Get(ctx context.Context, r record.Record) error {
	path, err := recordPath(r)
	if err != nil {
		return applyRead(r, nil, err)
	}
	raw, err := d.read(ctx, path)
	return applyRead(r, raw, err)
}

func applyRead(r record.Record, raw json.RawMessage, err error) error {
	if err != nil {
		if r != nil {
			r.SetError(err)
		}
		return err
	}
	return loadRecord(r, raw)
}

func (d *database) Exists(ctx context.Context, key *record.Key) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	path, err := keyPath(key)
	if err != nil {
		return false, err
	}
	var raw json.RawMessage
	err = d.client.NewRef(path).GetShallow(ctx, &raw)
	return err == nil && !missing(raw), backendError(ctx, "check existence", err)
}

func (d *database) GetMulti(ctx context.Context, records []record.Record) error {
	if d.getMultiConcurrency > 1 && len(records) > 1 {
		return d.getMultiParallel(ctx, records)
	}
	return getMulti(ctx, d, records)
}

func getMulti(ctx context.Context, getter dal.Getter, records []record.Record) error {
	for _, r := range records {
		if err := getter.Get(ctx, r); err != nil && !record.IsNotFound(err) {
			return err
		}
	}
	return ctx.Err()
}
