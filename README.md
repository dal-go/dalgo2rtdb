# dalgo2rtdb

A [DALgo](https://github.com/dal-go/dalgo) adapter for Firebase Realtime Database. It uses the official Firebase Admin Go SDK and returns a standard `dal.DB`.

```sh
go get github.com/dal-go/dalgo2rtdb
```

The module requires Go 1.27 or newer. The adapter uses DALgo v0.105.6 and Firebase Admin Go SDK v4.23.0.

## Connect and store records

Construct the database at the composition root and pass `dal.DB` into application code. A distinct handle can connect to each database instance.

```go
db, err := dalgo2rtdb.NewDB(ctx, dalgo2rtdb.Config{
    ID:          "jobs",
    ProjectID:   "my-project",
    DatabaseURL: "https://my-project-default-rtdb.firebaseio.com",
    IndexedFields: map[string][]string{
        "jobs": {"dueAt"},
    },
})
if err != nil {
    return err
}

type Job struct {
    Revision int64 `json:"revision"`
    DueAt    int64 `json:"dueAt"`
}

key := record.NewKeyWithID("jobs", "job-1")
job := Job{Revision: 1, DueAt: time.Now().UnixMilli()}
if err := db.(dal.WriteSession).Insert(ctx, record.NewRecordWithData(key, &job)); err != nil {
    return err
}
return db.Get(ctx, record.NewRecordWithData(key, &job))
```

By default, hosted connections use Application Default Credentials (ADC). The handle can outlive the constructor's context. Each operation supplies the context for its RTDB request and any token request needed to authorize it. The adapter disables Google SDK HTTP and credential diagnostics for its connection, including metadata-based credentials, even when the process enables `GOOGLE_SDK_GO_LOGGING_LEVEL`. Configure least-privilege credentials and authorize calls in the application. Admin credentials can bypass Firebase Security Rules. A local emulator connection accepts `FIREBASE_DATABASE_EMULATOR_HOST=host:port` and derives the database namespace from the configured HTTPS hostname. An explicit `host:port/?ns=namespace` URL also works and selects that emulator namespace.

## Revalidate retained snapshots

Use `NewDBWithOptions` to opt in when a handle repeatedly reads large, frequently unchanged record subtrees.

```go
db, err := dalgo2rtdb.NewDBWithOptions(ctx, cfg, dalgo2rtdb.Options{
    SnapshotCache: &dalgo2rtdb.SnapshotCacheConfig{
        MaxEntries: 64,
        MaxBytes:   4 << 20,
        TTL:        time.Minute,
        IncludePath: func(path string) bool {
            return strings.HasPrefix(path, "jobs/")
        },
    },
})
```

Each selected path shares its server-issued ETag and JSON snapshot between ordinary `Get` calls and transactional snapshot reads on that handle. Every snapshot acquisition still checks with Firebase. A matching ETag returns HTTP 304 with no response body. A changed ETag returns the current body and validator. Errors and cancellations are returned to the caller. A transaction already bound to the path continues using its pinned snapshot.

The limits cover retained entries and the bytes used by their path, ETag, and JSON buffer. A full snapshot starts its TTL. An expired entry is discarded when next accessed, and capacity pressure evicts the least recently used entry. Omit `IncludePath` to select all record paths. The predicate receives the validated path without a leading slash and must be pure and safe to call concurrently. Standalone existence and query reads retain their existing request behavior.

A preflight `Get` can warm the cache for a subsequent transaction. That transaction still makes one request to revalidate its first snapshot, and a successful commit is followed by a full response on the next read when the subtree changed. With Firebase Admin Go SDK v4.23.0 and Firebase Tools v15.22.4, an emulator test measured a 4,108-byte cold response and a 0-byte unchanged transaction response. Conditional PUT echoed the full committed JSON and omitted its ETag. The emulator rejected `print=silent` combined with `If-Match`. A future API that lets a verified preflight snapshot feed a compare-and-set would need a separate DALgo capability contract for ownership, authorization, conflicts, and retries.

## Connect with a Firebase Auth ID token

If a service has no database IAM role, give its dedicated Firebase Auth identity access to the required paths in Realtime Database Security Rules. Supply a function with signature `func(context.Context) (string, error)` returning a current Firebase ID token for that identity.

```go
db, err := dalgo2rtdb.NewDBWithOptions(ctx, cfg, dalgo2rtdb.Options{
    FirebaseIDToken: &dalgo2rtdb.FirebaseIDTokenSource{Token: currentIDToken},
})
```

The callback runs before each request and must handle concurrent use, renewal, identity verification and cancellation. Keep one identity per handle. A failed callback, malformed token or denied request stops that operation without falling back to ADC. The adapter checks the compact token format. Firebase authenticates the token and enforces the database rules.

Use the canonical HTTPS URL for a hosted instance. This mode refuses emulators and UID overrides. Firebase REST sends the ID token in the `auth` query parameter. Keep request URLs out of wire logs, traces and proxy diagnostics. [Firebase REST authentication](https://firebase.google.com/docs/database/rest/auth#firebase_id_tokens)

## Connect with a scoped service identity

Set `Options.ServiceUID` to the literal UID your RTDB Security Rules expect in `auth.uid`. Use it with a hosted database backed by Application Default Credentials or with the emulator.

```go
publisher, err := dalgo2rtdb.NewDBWithOptions(ctx, cfg, dalgo2rtdb.Options{
    ServiceUID: "projection-publisher",
})
```

The adapter checks every scoped database request for the configured endpoint and the exact Admin SDK auth override before dispatch. RTDB Security Rules determine what that UID may read and write. Grant the service only the required paths and exercise both permitted and denied operations with those rules. Keep the UID in trusted service configuration. [Firebase Admin database authentication](https://firebase.google.com/docs/database/admin/start#authenticate-with-limited-privileges)

`Options.RulesUID` remains available for emulator-only testing. A hosted handle with `RulesUID`, conflicting UID options, or a malformed UID returns `ErrInvalidConfig`. Create a separate default handle when an emulator fixture needs admin setup.

## Transactions and batches

```go
return db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
    var current Job
    r := record.NewRecordWithData(key, &current)
    if err := tx.Get(ctx, r); err != nil {
        return err
    }
    if current.Revision != expectedRevision {
        return errStaleRevision
    }
    current.Revision++
    return tx.Set(ctx, r)
})
```

The first key binds the transaction to one subtree. Reads use its pinned value and see writes staged by the same transaction. Commit uses an ETag compare-and-set. A confirmed conflict reruns the worker against a fresh snapshot, up to five total attempts by default. Change the budget with `dal.TxWithAttempts` (1–25, or 0 for the default). Read-only transactions use one pinned snapshot. Use the default isolation setting.

Return every failed operation from the callback. A second key reaching the adapter aborts the transaction, including parent and child keys. DALgo can reject a write before the adapter sees it. Keep retryable workers and record hooks deterministic and free of external side effects. Include a monotonic revision in a subtree when equal values must remain distinguishable across successive commits. Keep independently written data at disjoint paths. Concurrent child writes can invalidate the parent's ETag, and subsequent unconditional writes can replace previously committed values.

Use the callback's `tx` for transactional operations. If your code retrieves the transaction from its context, call `dal.NewContextWithTransaction(ctx, tx)` inside the callback to attach the handle supplied by DALgo. The DALgo wrapper supplies the validated transaction after the adapter starts the callback.

For unconditional batches, use `db.(dal.WriteSession).SetMulti`, `DeleteMulti`, or `UpdateMulti`. Each emits one atomic PATCH for disjoint paths through DALgo's write-validation pipeline. Empty batches do no I/O. Single-record insert fails with `record.ErrRecordExists` if the key already exists. Supply an explicit string ID. Multi-record conditional insertion, ID generation, cross-group transactions, update-time preconditions, and server transforms are unsupported. The adapter rejects `dal.Increment` and `update.ServerTimestamp` with `dal.ErrNotSupported`. `update.DeleteField` deletes a field when supplied as the entire field update value and returns `dal.ErrNotSupported` inside stored JSON. Use `dal.WithExistsPrecondition()` for a single-record patch that must fail on a missing record. An unconditional patch can create a partial record. Key-only updates do not validate the whole model. When that invariant matters, read and replace the record within a transaction. To populate an absent record inside a transaction, handle `record.ErrRecordNotFound`, fill the destination, and call `tx.Set` with that record.

### Write outcomes

- `record.IsNotFound(err)` and `record.IsAlreadyExists(err)` distinguish absence and duplicate insert.
- `errors.Is(err, dal.ErrNotSupported)` identifies out-of-scope capabilities.
- `errors.Is(err, dalgo2rtdb.ErrConflict)` means the confirmed ETag conflict budget was exhausted.
- `errors.Is(err, dalgo2rtdb.ErrCommitUnknown)` means a write may have committed. Reread persisted state before retrying an application operation. A post-dispatch cancellation can also match `context.Canceled` or `context.DeadlineExceeded`.

The transport prevents Firebase SDK retries from dispatching a mutation twice after a lost response. Adapter-generated backend errors include the numeric HTTP status when Firebase supplies one, with record values, credential details, and raw SDK response bodies omitted. Treat errors from your own validation or hooks as untrusted data before logging.

The Admin SDK requests `print=silent` on PATCH. The adapter accepts Firebase's HTTP 204 success response without a body. For an uncertain PATCH, rely on the same reconciliation procedure as for other uncertain writes. [Firebase REST parameters](https://firebase.google.com/docs/reference/rest/database#print)

## Keys and JSON

A key consists of a collection path and one literal ID. `record.NewKeyWithID("jobs", "job-1")` maps to `/jobs/job-1`. For a child level with no distinct record node at the container, `record.NewKeyWithID("history/job-1", "42")` maps to `/history/job-1/42`. Parent keys append collection and ID segments. Validate dynamic IDs before interpolating them into collection paths. The adapter rejects invalid, empty, reserved, or overlong segments. Each segment may contain at most 768 bytes, and the total tree depth may not exceed 32.

Replacing or deleting a record affects the entire subtree. In an RTDB tree an ancestor also exists when it has descendants. Use disjoint paths for independent lifecycles.

Data is stored using Go JSON tags. A missing node and JSON null have the same RTDB meaning. Null and empty child containers are pruned. A full record must have a stored value. Empty arrays, maps, and null fields may read back as absent. RTDB may return dense numeric-key objects as arrays with null entries for gaps. Transactional reads of staged values use the same shape. Use explicit string field names for maps whose object shape must round-trip. Encoded JSON must use valid UTF-8 and unique child names.

Custom JSON marshalers must emit only stored data. The adapter sees the resulting JSON, so it cannot identify DALgo update commands that a custom marshaler has already encoded.

Writes accept numbers within ±9,007,199,254,740,991, including floating-point values in that range. A transactional field update validates the entire snapshot before replacing it, so an out-of-range stored number anywhere in the record prevents that write. Numbers decoded into `any` fields or `map[string]any` values use `json.Number`.

Read into a pointer or a non-nil map. Successful reads replace its old contents. Deletes are idempotent. `Exists` fetches only the shallow node, which includes immediate child names for object values.

## Read multiple records

Database-level `GetMulti` uses independent exact-path GETs. Use `Options.GetMultiConcurrency` to let them overlap.

```go
db, err := dalgo2rtdb.NewDBWithOptions(ctx, cfg, dalgo2rtdb.Options{
    GetMultiConcurrency: 4,
})
if err != nil {
    return err
}
return db.GetMulti(ctx, records)
```

Zero and one use serial reads. Values from 2 through 32 limit the number of reads in flight or awaiting application per call. Results are applied in input order, including when records share a destination. Missing records have `Exists() == false` and the batch continues. The first non-missing error in input order ends the batch. Earlier results are applied, later records receive no results, and any in-flight requests are canceled and joined before return.

Each GET uses the handle's normal authorization and cache revalidation. Both serial and parallel batches read independent snapshots. A transactional `GetMulti` uses its single pinned record path.

## Indexed work discovery

Declare the field in `Config.IndexedFields` and configure the same `.indexOn` under the collection in RTDB rules. The example uses an inclusive numeric upper bound. An indexed numeric lower bound excludes missing and nonnumeric values.

```go
q := dal.From(dal.NewRootCollectionRef("jobs", "")).NewQuery().
    WhereField("dueAt", dal.LessOrEqual, time.Now().UnixMilli()).
    OrderBy(dal.AscendingField("dueAt")).
    Limit(100).
    SelectIntoRecord(func() record.Record {
        return record.NewRecordWithIncompleteKey("jobs", reflect.String, &Job{})
    })
reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
```

To continue across equal deadlines, use one unique orderable string per row, for example `fmt.Sprintf("%013d:%s", dueMillis, id)`. Order by that indexed field and use `WhereField(field, dal.GreaterThen, lastValue)` together with `WhereField(field, dal.LessOrEqual, through)`. Use `dal.GreaterOrEqual` for an inclusive lower bound. Keep the range and limit fixed while retrieving a page. For key-order pages, use `OrderBy(dal.Ascending(dal.DocumentID()))` and optionally `StartAfter` or `StartFrom` with a cursor from `dal.NewDocumentIDCursor`. For key-order pages, `reader.Cursor()` returns the last record ID. Key-order scans are indexed automatically.

Request a page limit between 1 and 1,000 records. A strict key continuation can fetch one additional boundary record. Firebase returns whole child subtrees. Use compact records to control read bandwidth and small transaction boundaries to limit the cost of contention and retries. Read selected records with a typed factory, limiting the fields that it decodes when only the index value is needed. General joins, offsets, projections, aggregate queries, and backend watch subscriptions are outside this adapter's scope. Unsupported queries have no full-collection fallback.

A malformed row or a foreign key that violates the adapter's path rules fails its page. To recover, inspect the affected collection and query range with authorized Firebase tooling, then repair or remove the incompatible row before retrying the same page. This preserves pagination without silently omitting rows.

### Read one greatest child value

Add the first canonical segment to `Config.ValueIndexRoots` and deploy `.indexOn: ".value"` at each collection you query that way. For example, declare `cfg.ValueIndexRoots = []string{"observations"}` and index the collection `observations/acme/events` in RTDB Security Rules. A Rules wildcard can index collections with the same structure. Go declarations use literal root names. Existing `Config.IndexedFields` entries still match their exact paths.

```go
const collection = "observations/acme/events"
q := dal.From(dal.NewRootCollectionRef(collection, "")).NewQuery().
    OrderBy(dal.Descending(dal.Field("$value"))).
    Limit(1).
    SelectIntoRecord(func() record.Record {
        return record.NewRecordWithIncompleteKey(collection, reflect.String, new(json.RawMessage))
    })
reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
```

This form uses native `OrderByValue().LimitToLast(1)`. RTDB chooses the greatest value, including its type order, and uses the greatest child key for ties. A mixed collection can therefore return an object ahead of a string or number. Choose a destination that can read the stored value. The adapter returns no rows for native JSON `null`. It rejects other envelopes unless they contain exactly one keyed, non-null child. Use nonnumeric IDs to avoid RTDB's array encoding of dense numeric keys. Filters, continuation, offsets and limits other than one are unsupported. The query also honors `Config.QueryResponseLimits` when configured.

### Limit query response bytes

Set `Config.QueryResponseLimits` when a small page must also fit a byte budget. Entries select the first segment of the canonical RTDB collection path. This handle caps queries on `observations` and descendants such as `observations/acme/pending` at 4 KiB. It allows up to 128 KiB for `history` queries.

```go
cfg.QueryResponseLimits = map[string]int64{
    "observations": 4 << 10,
    "history":     128 << 10,
}
db, err := dalgo2rtdb.NewDB(ctx, cfg)
if err != nil {
    return err
}
q := dal.From(dal.NewRootCollectionRef("observations", "")).NewQuery().
    OrderBy(dal.Ascending(dal.DocumentID())).
    Limit(2).
    SelectIntoRecord(func() record.Record {
        return record.NewRecordWithIncompleteKey("observations", reflect.String, &Observation{})
    })
reader, err := db.ExecuteQueryToRecordsReader(ctx, q)
if errors.Is(err, dalgo2rtdb.ErrQueryResponseTooLarge) {
    // The response body exceeded the budget. This can include a backend error.
    return err
}
if err != nil {
    return err
}
defer reader.Close()
```

A zero or omitted limit preserves normal behavior. Negative values or invalid path segments return `ErrInvalidConfig`. The limit counts the full HTTP response body. That includes JSON structure, any extra boundary row used for `StartAfter`, and non-success HTTP response bodies. When the transport decompresses the response, the decompressed bytes count. On overflow, the adapter stops reading before the Firebase SDK decodes the body and returns the redacted `ErrQueryResponseTooLarge` with a nil reader. The error omits the HTTP status. An oversized authorization or availability error body can trigger it even when all stored rows fit within the limit.

The adapter preserves caller cancellation and allows the same handle to run later queries. An exact record read, cache revalidation, `GetMulti`, and transactions keep their existing behavior. Network transfer, backend billing, and process memory can differ from the response limit.

## Verification

A local Firebase CLI and Java runtime are required for integration tests. Run from the repository root:

```sh
DALGO_RTDB_REQUIRE_EMULATOR=1 firebase emulators:exec \
  --project demo-dalgo2rtdb --only database \
  --config testdata/emulator/firebase.json \
  'go test -race -count=1 ./... && go vet ./...'
```

The suite runs DALgo conformance checks, independent-client contention, fault injection, atomic batch verification, and bounded indexed and key-ordered queries against the demo database. The test runner tears the emulator down after the tests.

[Adapter specification](spec/features/rtdb-adapter/README.md) · [MIT License](LICENSE)
