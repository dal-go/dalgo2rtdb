---
format: https://specscore.org/feature-specification
status: Implementing
---
# Feature: Realtime Database adapter

> [SpecsCore.**Studio**](https://specscore.studio): | [Explore](https://specscore.studio/app/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter?op=explore) | [Edit](https://specscore.studio/app/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter?op=edit) | [Ask question](https://specscore.studio/app/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter?op=ask) | [Request change](https://specscore.studio/app/github.com/dal-go/dalgo2rtdb/spec/features/rtdb-adapter?op=request-change) |
**Status:** Implementing
**Source Ideas:** —

## Summary

Provide a reusable Go adapter for consumers that need Firebase Realtime Database (RTDB) persistence through an ordinary `dal.DB`. A caller can create a record, load it from a new database handle, and atomically replace its JSON subtree after checking the current value.

Tracked by [dal-go/dalgo2rtdb#1](https://github.com/dal-go/dalgo2rtdb/issues/1). See [DALgo capability assessment](https://github.com/dal-go/dalgo/issues/263) and the [implementation plan](../../plans/rtdb-adapter/README.md).

## Problem

The repository starts with a README and MIT license. DALgo consumers need a durable store and a way to discover a bounded set of records ready for work. RTDB stores a JSON tree. Its transaction at one reference reads and conditionally replaces that reference's complete subtree. DALgo exposes general read and write sessions, so the adapter must enforce the supported scope when executing those operations.

## Behavior

### Connection and identity

#### REQ: dalgo-db

The constructor `NewDB(ctx context.Context, cfg Config) (dal.DB, error)` MUST return a `dal.NewDB`-wrapped backend using the Firebase Admin Go SDK. `Config` carries a logical database ID, Firebase project ID, database instance URL, and optional indexed fields by collection path. Hosted handles use Application Default Credentials by default. Local integration tests use a demo project and the RTDB emulator. Each handle is scoped to one configured database instance so callers can inject independent instances. Admin credentials can bypass RTDB Security Rules. Deploy with the least privilege needed and authorize each operation before calling the adapter. Adapter-generated errors must exclude record values and credentials. DALgo validation and hook errors come from caller code and pass through unchanged.

#### REQ: private-auth-diagnostics

The adapter MUST disable HTTP and credential diagnostics for its Google SDK clients, including the metadata client created by ADC. This applies when the host process enables `GOOGLE_SDK_GO_LOGGING_LEVEL`. The adapter MUST leave the process logging configuration unchanged.

#### REQ: emulator-rules-identity

`Options.RulesUID` configures a separate emulator handle using Firebase Admin Go's database auth variable override. It remains emulator-only. Exercise the rules for reads, conditional writes, validation, and atomic multi-path writes through that handle.

#### REQ: scoped-service-identity

For [dal-go/dalgo2rtdb#13](https://github.com/dal-go/dalgo2rtdb/issues/13), `Options.ServiceUID` MAY configure a handle for one literal Firebase Security Rules identity on an official hosted RTDB instance or its configured emulator namespace. An empty option leaves authentication unchanged. Reject use with `RulesUID`, invalid UTF-8, more than 128 Unicode code points, leading or trailing whitespace, and control characters. Keep hosted ADC and the emulator owner credential on their respective paths. The Admin SDK MUST send a single `auth_variable_override` containing only the exact configured UID on every scoped RTDB request. Verify the destination and override before RTDB dispatch, including on reads and conditional writes. Reject malformed or ambiguous query parameters affecting identity or namespace, a missing or changed override, and a mismatched endpoint. Never follow a redirect or fall back to admin privileges. Scope the identity per handle and omit the UID and credentials from adapter errors. Use the UID in Security Rules and test both allowed and denied operations. [Firebase Admin database authentication](https://firebase.google.com/docs/database/admin/start#authenticate-with-limited-privileges)

#### REQ: firebase-id-token

`Options.FirebaseIDToken` MAY supply a concurrent, context-aware source of Firebase Auth ID tokens for one fixed identity per handle. An enabled source MUST have a callback and a canonical HTTPS instance URL. Reject emulators and UID overrides. The adapter MUST skip ADC and must never fall back to another authentication mode. The caller manages renewal and verifies the identity.

Validate the destination, request path and query before acquiring a token. Reject competing credentials, namespace selectors and redirects. Send one current token as the [Firebase REST auth parameter](https://firebase.google.com/docs/database/rest/auth#firebase_id_tokens) on a private copy of the HTTP request. Keep credentials and provider errors out of SDK request URLs and adapter diagnostics. Preserve query budgets, conditional writes, single-dispatch mutation guarantees and caller cancellation.

#### REQ: canonical-keys

A DALgo key MUST map to collection segments followed by one string ID. Walk parent keys root-first and append each collection and ID. A collection can explicitly contain multiple slash-separated segments. Thus `games` plus `g7` maps to `/games/g7`, and `history/g7` plus `42` maps to `/history/g7/42`. Use stable digit strings or validated caller-supplied values when constructing collection paths. A key ID is a literal segment. Reject empty, repeated and trailing separators, invalid UTF-8, reserved characters, URI-ambiguous characters, overlong segments, and excessive depth before issuing a request. Canonically equivalent DALgo key shapes identify the same RTDB location. Collision and transaction scope checks use the validated physical path. When descendants exist, their ancestor can also appear present. Replacing or deleting the ancestor replaces or deletes all of its descendants. Use disjoint paths for records with independent lifecycles.

### Records and writes

#### REQ: revalidated-snapshot-cache

For [dal-go/dalgo2rtdb#5](https://github.com/dal-go/dalgo2rtdb/issues/5), callers MAY opt in to a per-handle cache for plain record reads and transaction snapshot reads. The caller specifies positive retained-entry and byte limits, expiry since the last full snapshot, and optionally a predicate over canonical record paths. The cache keeps each exact JSON snapshot with its server-issued ETag. Every cache hit MUST revalidate the exact path and tag using Firebase's conditional GET. Reuse the snapshot only on HTTP 304. A changed response supplies the next snapshot and tag. Cancellation, backend errors, and missing ETags return errors. No cached data is returned in those cases. The cache is never shared between handles, and transactions keep their existing pinned snapshot and conditional write semantics. Writes, including successful compare-and-set, never populate the cache. Query and standalone existence reads retain their current wire behavior. With the cache disabled, all requests retain their current behavior.

#### REQ: records-and-errors

Use JSON with RTDB tree semantics. Standard Go struct tags apply. Reads MUST preserve supported numeric values and replace the destination rather than leaving stale fields from an earlier read. A missing reference returns `record.ErrRecordNotFound` or a wrapped equivalent, and `Exists` returns false. RTDB treats null as absence and drops null and empty containers from the stored tree. Require record replacements to contain data that survives those semantics, reserving explicit deletion for `Delete`. Document JSON shape limits, the safe integer range, and RTDB's numeric-key array behavior. Reject writes that would lose integer precision or pass backend directives as field names. Insert requires an explicit string ID. ID-generation options return an error wrapping `dal.ErrNotSupported` without doing I/O. Duplicate explicit-key create MUST return `record.ErrRecordExists` or a wrapped equivalent. Return stable adapter errors for invalid input, exhausted conflicts, and indeterminate commits. Preserve context cancellation and deadline classification.

#### REQ: bounded-parallel-getmulti

For [dal-go/dalgo2rtdb#7](https://github.com/dal-go/dalgo2rtdb/issues/7), a handle MAY opt in to overlapping HTTP reads for a database-level `GetMulti`. Validate `Options.GetMultiConcurrency` from zero through 32. Zero and one use serial reads. At larger values, cap both concurrent reads and the total requests awaiting ordered application at the configured value per call. Validate and capture each record path on the calling goroutine, and apply results to records serially in input order. Missing records are marked absent and do not interrupt the batch. Return the first other error in input order, apply only the prefix through that error, and cancel and join outstanding reads before returning. Later requests may already be in flight. Reads still fetch independent snapshots at exact paths using the handle's normal auth and cache revalidation. A transactional `GetMulti` retains its existing single-record scope and pinned snapshot.

#### REQ: single-key-transactions

A read-write transaction MUST bind to its first physical record path. The transaction fetches that snapshot with its ETag, lets the DALgo worker validate and stage mutations, and commits a changed subtree with a conditional PUT at that exact path. A confirmed ETag mismatch reruns the worker against a fresh snapshot within a finite attempt budget. Reads of the bound path see the pinned snapshot plus staged writes. A callback error, scope error, or cancellation observed before commit sends no writes. A second key, including a parent or child, aborts the transaction with an error wrapping `dal.ErrNotSupported` when the operation reaches the backend. The DALgo wrapper can reject a write before it reaches the adapter, so workers MUST propagate all operation errors and return nil only when they intend to commit. Cross-group requests, transactional queries and explicit isolation settings return an error wrapping `dal.ErrNotSupported`. The accepted isolation setting is `dal.TxUnspecified`. A read-only transaction accepts the same single-key snapshot boundary with no write and no retry. A read-write transaction defaults to five total attempts when `TxWithAttempts` is absent or zero, accepts one to 25 attempts, and rejects negative and out-of-range values before invoking the worker. Use cancellable exponential backoff of 5–80 ms between conflicts. Transaction workers and record hooks must tolerate re-execution and avoid external side effects. External side effects and application-level monotonic revisions and command deduplication are caller responsibilities.

One conditional attempt writes the pinned snapshot's successor only if the stored ETag still matches. Concurrent child changes underneath that reference can invalidate the ETag. Overlapping unconditional writes can replace committed values afterward. Keep independently written data at disjoint paths. An ETag tracks current content, so an application that needs to distinguish successive versions with the same logical value must store a monotonic revision in that subtree. Handle missing ETags as an error. Distinguish a confirmed conflict from a lost response, retryable transport error, or cancellation during a write request. Use a request-scoped transport guard beneath the Admin SDK to count dispatches and prevent any mutation from reaching the wire twice through SDK retries. The transport preserves Application Default Credentials in production and uses the emulator client only for the configured emulator endpoint. The worker MUST NOT rerun after an indeterminate commit. An indeterminate cancellation after dispatch matches both the adapter’s indeterminate commit error and the relevant context error. The caller resolves uncertainty by rereading persisted state, using a stable command ID when an effect must be applied at most once.

#### REQ: disjoint-batches

Callers obtain database-level writes, including batches, through `db.(dal.WriteSession)`. The adapter backend implements the interface and `dal.NewDB` returns the validated write decorator, which applies DALgo record invariants and the relevant before-save or before-delete hooks to the entire batch before dispatch. See [the DALgo constructor](https://github.com/dal-go/dalgo/blob/v0.105.6/dal/db_new.go#L22-L36) and [write pipeline](https://github.com/dal-go/dalgo/blob/v0.105.6/dal/write_pipeline.go). Database-level `SetMulti`, `DeleteMulti`, and unconditional field patches use one native RTDB multi-path PATCH per call. Validate the entire batch before making the request. Reject duplicate or ancestor–descendant locations, including overlapping field paths, without writing any records. Set is replacement, Delete is idempotent, and unconditioned Update is a field patch that can create a missing subtree. The same upsert behavior applies to an unconditional update inside a single-key transaction. A key-only patch can create a partial record without whole-record model validation. Callers requiring an existing record use `dal.WithExistsPrecondition()`, implemented through a single-key conditional update. Callers requiring full-record model validation load and replace the record inside a transaction. Field deletion uses `update.DeleteField` or JSON null. Reject server timestamp transforms, update-time preconditions, and conditional writes across multiple records. A multi-record create-only batch returns an error wrapping `dal.ErrNotSupported` because a PATCH has no per-path preconditions. Empty batches are no-ops. Single-record forms of batch calls retain their corresponding single-record semantics. Direct multi-record reads provide independent snapshots.

### Queries and observation

#### REQ: indexed-bounded-query

Accept a DALgo structured records query that selects one collection, compares one indexed numeric child with `<=` and a safe integer literal, orders by that same child ascending, and has a positive limit no greater than 1,000. Use the SDK to transmit `OrderByChild`, a numeric lower bound of −9,007,199,254,740,991, the inclusive upper bound, and `LimitToFirst`. The two bounds exclude null, booleans, strings, and objects. Also accept two comparisons on one indexed string child with an inclusive upper bound and an inclusive or strict lower bound. Push both bounds and the limit to RTDB. The strict lower bound uses the inclusive start immediately above the previous string (previous string plus U+0000), verified against the emulator. Choose a stable, unique ordered string value per record when using that form for continuation. Sort only the bounded response by indexed field and by RTDB child-key order for ties. For equal values, signed 32-bit integer-shaped keys precede other keys and sort numerically with Firebase’s tie rules. Other keys sort lexically. Do not rely on REST response order or the SDK’s lexical comparator for numeric-looking object keys. Use the typed record factory provided by `SelectIntoRecord`. The operator declares the index in `Config.IndexedFields` and in RTDB rules with `.indexOn` for the same collection path. Support one additional bounded form: ascending `dal.DocumentID()` with a positive limit no greater than 1,000, no field filter, and an optional `StartFrom` or `StartAfter` document ID cursor. Use native `OrderByKey`, request one additional key only for strict continuation, and remove the boundary if present. Key ordering uses the built-in RTDB index. Missing field index config or an unsupported query shape MUST fail without a fallback download. The adapter does not provide non-key cursor or offset pagination, collection-group queries, joins, arbitrary scans, projections, or aggregation. A repeated work-discovery query relies on the application removing or moving processed items beyond the due bound.

#### REQ: greatest-indexed-value

For [dal-go/dalgo2rtdb#11](https://github.com/dal-go/dalgo2rtdb/issues/11), accept a structured records query with a single unqualified `OrderBy(dal.Descending(dal.Field("$value")))`, exactly `Limit(1)` and the existing record factory. Reject filters, cursors, offsets, additional orders, joins, projections and undeclared collections before I/O. Use the first canonical path segment to match the caller's copied `Config.ValueIndexRoots` declaration. Validate every declared segment using the existing path rules. Match root names literally and preserve the meaning of `Config.IndexedFields`, including literal asterisks in existing paths. Deploy `.indexOn: ".value"` at each selected RTDB collection, directly or through Firebase Rules wildcards.

Use exactly the official SDK's native `OrderByValue().LimitToLast(1)` query. RTDB selects the greatest value using its native type ordering and resolves ties by its child-key ordering. The adapter MUST preserve that result and MUST NOT sort, scan, fetch missing rows or select a smaller value when the returned value or shape is unsuitable. Reuse the configured query-response byte limit and caller cancellation. Use the existing record codec for a single child with its original string key. Only the complete JSON `null` response proves an empty collection. Every nonempty response must be a complete object with exactly one valid, non-null child. Reject empty objects, array envelopes, primitives, duplicate keys and partial or multiple rows. RTDB may serialize dense numeric keys as arrays, so use nonnumeric IDs for reliable results. This form offers no continuation cursor.

#### REQ: bounded-query-response-bytes

For [dal-go/dalgo2rtdb#9](https://github.com/dal-go/dalgo2rtdb/issues/9), a handle MAY configure `Config.QueryResponseLimits` as a map from the first canonical RTDB path segment to a byte limit. Validate every map key using the record segment rules, reject negative limits with `ErrInvalidConfig`, and copy the configuration at construction. An absent key or zero limit preserves existing behavior. Every supported structured query on a selected root or descendant collection uses the limit for that first segment. The query shape, index requirements, ordering, and native row limit are independent of this limit.

The adapter MUST limit each selected HTTP response body before the Firebase Admin SDK buffers or decodes it. Count the bytes delivered by the HTTP transport, including the JSON envelope, error payloads, and decompressed bytes when the transport decompresses the response. The limit is inclusive. Reject a known oversized body before reading it; otherwise read no more than the limit plus one byte to detect overflow. On overflow, close the body, stop SDK retry, and return `ErrQueryResponseTooLarge` with a nil records reader. Preserve caller cancellation and deadline classification. Errors MUST omit URLs, paths, credentials, query parameters, and response content. The bound is on the application response body, so transport buffering, wire transfer, and backend billing can differ.

##### Invariants

- Only the validated canonical collection of a supported structured query selects the budget. Writes, `GetMulti`, ordinary record reads, `Exists`, snapshots, and non-selected collection queries retain their existing behavior.
- The SDK receives at most the configured number of body bytes per response. Any overflow ends that query before decoding or exposing any rows and prevents further SDK request attempts.
- An overflow or cancellation on one call leaves the handle usable by other and subsequent calls.
- `Options` remains comparable and can be used as a map key.

#### REQ: observation-boundary

Leave DALgo read and write interfaces intact. Browsers can use Firebase subscriptions against authorized projection paths without a corresponding backend subscription. A future adapter-neutral optional watch capability would need a separate contract for initial snapshot, ordered changes with a resume position or resnapshot, cancellation and ownership, and reconnect and terminal errors. The Admin Go RTDB package has no watch API. Track the upstream evaluation separately.

## Acceptance Criteria

### AC: configure-independent-handles (verifies REQ:dalgo-db)

**Given** two connections to independent demo namespaces and a model with a DALgo write invariant
**When** a valid record is written and read through a newly constructed handle, and an invalid record is submitted
**Then** only the original namespace contains the valid record, and the invariant prevents the invalid write.

### AC: keep-adc-tokens-private (verifies REQ:private-auth-diagnostics)

**Given** SDK debug logging is enabled and ADC is served by an isolated metadata fixture
**When** a production-configured handle obtains an access token and authorizes an RTDB request
**Then** the token reaches the request and is absent from process output, and the logging setting is preserved.

### AC: enforce-emulator-rules (verifies REQ:emulator-rules-identity)

**Given** independent admin and scoped handles and demo rules allowing the UID to read and write selected records
**When** a scoped handle reads and updates an allowed record, attempts a disallowed conditional write, and sends allowed and denied multi-path patches
**Then** allowed operations succeed, forbidden operations fail, a rejected patch changes none of its records, and another handle or a revoked UID grant cannot reuse the scoped snapshot.

### AC: enforce-service-identity-at-dispatch (verifies REQ:scoped-service-identity)

**Given** separate hosted and emulator handles scoped to a service UID, another handle with a different UID, and a default admin handle
**When** a service handle reads, conditionally writes, and submits an atomic patch, or an outgoing request has the wrong destination or an invalid override
**Then** every allowed wire request has the exact UID and its configured destination, access denied by the rules stays denied, malformed requests make no RTDB dispatch, and a rejected batch changes none of its records. A successful PATCH accepts HTTP 204 with no body. A lost PATCH reply returns `ErrCommitUnknown` after only one dispatch, so the caller can reconcile persisted state.

### AC: firebase-id-token-dispatch (verifies REQ:firebase-id-token)

**Given** a hosted handle with a renewable ID token source and no usable ADC
**When** a read, bounded query, conditional replacement or multi-path update is attempted
**Then** only the configured destination receives the current token. Malformed requests and token acquisition failures dispatch nothing, denied requests stay denied, and a lost write response returns `ErrCommitUnknown` without replay. A confirmed ETag conflict is retried using a fresh snapshot and token.

### AC: revalidate-every-retained-snapshot (verifies REQ:revalidated-snapshot-cache)

**Given** a bounded cache with a path selector and an independently writable subtree
**When** a caller reads that record and a transaction reads it again, including after descendant or ancestor changes, expiry, authorization loss, and cancellation
**Then** a matching conditional response avoids transferring the snapshot, changed data reaches the caller, expired or evicted entries trigger a full read, and a failed revalidation cannot expose cached content. Concurrent cache access and transaction conflicts preserve the same read and write guarantees.

### AC: map-exact-paths (verifies REQ:canonical-keys)

**Given** flat, nested, explicit multi-segment and hostile keys
**When** they are mapped and used against the emulator
**Then** valid keys reach their exact node, path aliases compare identically, and invalid keys fail before I/O. A parent with only stored descendants exists, and a parent replacement or deletion removes those descendants.

### AC: round-trip-and-classify (verifies REQ:records-and-errors)

**Given** an absent record and a JSON model with nested data
**When** a caller reads, creates, replaces, attempts duplicate insert, and deletes
**Then** presence and ordinary errors are classified correctly, reusable destinations contain current values, and precision-losing and null record replacements are rejected, and an existence-conditioned update cannot create a missing record. Adapter-generated backend and serialization errors omit sensitive values and credentials.

### AC: preserve-ordered-results-with-overlapping-reads (verifies REQ:bounded-parallel-getmulti)

**Given** a handle configured for overlapping GETs and ordered inputs that include shared destinations, missing records, and a failure
**When** a transport barrier forces out-of-order responses and the adapter reads against the emulator
**Then** sibling reads overlap within the configured limit, valid results are applied in input order, the first non-missing error stops record updates, cancellation drains in-flight reads, and each request retains the handle's authorization and revalidation.

### AC: replay-only-confirmed-conflicts (verifies REQ:single-key-transactions)

**Given** competing independent connections, deliberate child contention, a worker that rejects an operation, and a response loss after an accepted write
**When** transactions attempt to update the same record
**Then** only one successor wins each ETag race, the confirmed loser rereads, cross-key operations reaching the backend and propagated operation errors abort the transaction, including when the wrapper rejects a second invalid record after a valid first write was staged, and ambiguous writes end without worker replay. A transport test counts one wire dispatch even when the SDK would retry. Exhaustion and cancellation are distinguishable, including bounded defaults, option rejection, and cancellation that still reports commit uncertainty after dispatch.

### AC: patch-whole-batch (verifies REQ:disjoint-batches)

**Given** disjoint record and field paths, overlapping paths, and a batch whose last record fails model validation
**When** the caller runs each database-level operation through `db.(dal.WriteSession)`
**Then** all valid changes are visible after one request. The two invalid batches send zero storage requests and leave the previous data intact.

### AC: limit-at-source (verifies REQ:indexed-bounded-query)

**Given** an indexed collection with numeric, missing, and differently typed child values and tied child keys `2`, `10`, and `z`
**When** a numeric range and a strict string continuation are requested
**Then** only the earliest matching records return, with stable tie ordering, and a unique string continuation can reach records with the same deadline on later pages. Document ID pagination resumes in RTDB key order, even after deleting the page boundary. Unsupported shape and undeclared-index cases fail before a storage read.

### AC: select-one-greatest-indexed-value (verifies REQ:greatest-indexed-value)

**Given** a declared collection family with native RTDB value indexes and a mix of object, string, numeric, tied and absent values
**When** a caller requests the greatest value and later the selected rows are removed
**Then** exactly one native indexed result or an empty reader is returned each time, using RTDB tie ordering and preserving the selected raw type. Invalid query forms perform no I/O. Invalid envelopes, over-budget responses and cancellation expose no rows, and existing literal indexed paths still work.

### AC: bound-query-responses-before-sdk-buffering (verifies REQ:bounded-query-response-bytes)

**Given** a handle with a byte limit for a canonical first segment and equally large records in selected and unselected collections
**When** a caller runs a two-row structured query against a successful response at or below the limit, an oversized response with a known or unknown length, a compressed oversized response, and a response interrupted by caller cancellation
**Then** only complete in-budget results are returned, overflow is redacted and triggers no SDK retry, cancellation retains its classification, and large record reads, revalidated snapshots, and unselected queries continue to work. A demo emulator run verifies the same handle can reject an oversized row and then execute a smaller native query after the row is replaced.

### AC: standalone-dalgo-contract (verifies REQ:observation-boundary)

**Given** a consumer using standard DALgo read and write interfaces
**When** it compiles and runs against the adapter
**Then** its record storage contract has no Firebase import and requires no new DALgo API.

## Open Questions

An optional cross-provider observation contract remains an upstream evaluation. No upstream change is required for the initial adapter.

---
*This document follows the https://specscore.org/feature-specification*
