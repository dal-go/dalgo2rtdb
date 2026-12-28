---
format: https://specscore.org/plan-specification
status: Executing
---
# Plan: Implement the Realtime Database adapter

**Status:** Executing
**Source Feature:** rtdb-adapter
**Date:** 2026-12-27
**Owner:** alex
**Supersedes:** —

## Summary

The consumer creates a record through DALgo, starts a new process or sends work to another instance, and reads back the committed record. Two workers contend for the same record. The losing worker rereads the new revision and resolves the caller's command check before it can commit. With no connected consumers submitting updates, a worker can find a bounded batch of due records and resume from persisted state.

Build [the adapter feature](../../features/rtdb-adapter/README.md) under [dal-go/dalgo2rtdb#1](https://github.com/dal-go/dalgo2rtdb/issues/1). The separate [DALgo assessment](https://github.com/dal-go/dalgo/issues/263) tracks upstream capability questions.

## Approach

The current repository is a greenfield module. DALgo and its Go Firestore and Datastore adapters use MIT. Keep the existing MIT license and use module path `github.com/dal-go/dalgo2rtdb`. The latest published versions checked for this design are DALgo `v0.105.6` and Firebase Admin Go SDK `v4.23.0`. That DALgo release exposes the sealed database constructor, writes with invariant enforcement, transaction options, structured queries, and `dalgotest`. A compile-time interface assertion on the backend plus conformance and emulator runs will check usage.

| Approach | Decision |
| --- | --- |
| Root or common-ancestor transaction for multiple independent records | Reject. The success case still downloads and replaces the shared subtree and makes unrelated writes contend. |
| SDK's fixed-callback `Ref.Transaction` | Use its ETag primitives instead. The DALgo callback discovers scope on its first operation, can bind only one record, and needs caller-controlled retry limits, staged reads and writes, and explicit handling of uncertain HTTP outcomes. |
| ETag compare-and-set on the first exact record followed by retry only on a documented conflict | Adopt. The SDK supplies `GetWithETag` and `SetIfUnchanged`. Bound retries and validate the scope and semantic error before attempting commit. The pinned SDK retries network and 503 outcomes, so guard every mutation at the write transport boundary. Build a scoped ADC HTTP transport in production and use an emulator-only test transport locally. Use request-scoped mutation state to bar additional SDK wire dispatches. Distinguish a confirmed precondition failure from indeterminate completion. |
| Unconditional atomic PATCH for disjoint record or field changes | Adopt through the validated `db.(dal.WriteSession)` capability provided by `dal.NewDB`. A single native PATCH can span paths. Conditional changes across multiple records are outside this scope. |
| Scale work discovery by scanning a collection when query translation fails | Reject. Translate a declared indexed numeric or string range and limit to RTDB. Use a numeric lower bound to prevent absent fields consuming early results. A unique ordered string can resume work across records sharing a numeric deadline. |
| Add server-side watches or a new general storage abstraction | Defer upstream. Consumers can use their intended client subscriptions separately. |

Sources: [Firebase conditional writes and multi-path updates](https://firebase.google.com/docs/database/rest/save-data), [REST query ordering and bounds](https://firebase.google.com/docs/database/rest/retrieve-data), [Firebase emulator configuration](https://firebase.google.com/docs/emulator-suite/connect_rtdb), and [pinned SDK implementation](https://github.com/firebase/firebase-admin-go/tree/v4.23.0/db).

```mermaid
sequenceDiagram
    participant App as DALgo worker
    participant Adapter as dalgo2rtdb
    participant DB as RTDB record subtree
    App->>Adapter: RunReadwriteTransaction
    App->>Adapter: tx.Get(key)
    Adapter->>DB: GET with ETag
    DB-->>Adapter: Snapshot and ETag
    Adapter-->>App: Decode pinned snapshot
    App->>Adapter: Stage same-key write and return
    Adapter->>DB: PUT if ETag matches
    alt accepted
        DB-->>Adapter: Committed
    else confirmed precondition failure
        DB-->>Adapter: 412
        Adapter->>App: Rerun worker under attempt budget
    else ambiguous result
        Adapter-->>App: Return indeterminate commit
    end
```

The formalizable property is that a conditional write with a monotonic revision consumes at most one predecessor and rejected attempts have no effect. Express it as a trace of reads, accepted conditional writes, confirmed conflicts, and unknown outcomes. Validate the correspondence using emulator contention and injected transport faults. Treat Firebase's conditional write as an external verified contract for that trace. A proof about abstract compare-and-set alone would provide no independent evidence about the transport implementation.

## Tasks

### Task 1: Connect and map records

**Id:** task-1
**Verifies:** rtdb-adapter#ac:configure-independent-handles, rtdb-adapter#ac:map-exact-paths, rtdb-adapter#ac:round-trip-and-classify
**Depends-On:** —
**Status:** complete
**Implemented-by:** d25e81d09e0a5ba224c78f32a887f4f70e3251f3

After discovery and specification review, build the released-dependency connector and JSON codec. Test key isolation and valid and invalid data against the emulator, verify DALgo invariant enforcement, and test fresh clients with separate namespaces. Verify that ancestors containing descendants appear present and that ancestor replacement and deletion remove nested values.

### Task 2: Commit conditional and atomic writes

**Id:** task-2
**Verifies:** rtdb-adapter#ac:replay-only-confirmed-conflicts, rtdb-adapter#ac:patch-whole-batch
**Depends-On:** 1
**Status:** complete
**Implemented-by:** d25e81d09e0a5ba224c78f32a887f4f70e3251f3

Exercise deterministic contenders with independent clients. Assert one winner, successful retry against the new snapshot, no effect on abort, and no retry on cancellation, missing ETag, or response loss after a committed write. Count wire dispatches after response loss for conditional and unconditional requests. Check atomic replacement, deletion, rejected overlapping fields, and zero I/O when a trailing record is rejected by the DALgo validation pipeline.

### Task 3: Query and verify the consumer journey

**Id:** task-3
**Verifies:** rtdb-adapter#ac:limit-at-source, rtdb-adapter#ac:standalone-dalgo-contract
**Depends-On:** 2
**Status:** complete
**Implemented-by:** d25e81d09e0a5ba224c78f32a887f4f70e3251f3

Run native indexed queries against mixed values and assert server-side bounds, stable RTDB order for mixed numeric-looking and named keys, and absence of an unbounded fallback. Demonstrate create through DALgo, conditional update, and recovery from a fresh adapter via the bounded query. Add conformance coverage using `dalgotest.RunConformance`, plus documentation, usage examples, and one CI workflow that runs the demo emulator and the Go race and vet checks. Have Claude Opus independently review the exact implementation head. Record the review and executable evidence before a version tag is published.

The initial implementation reviews found issues in staged array shape, ADC cancellation, and JSON key handling. Regression tests cover staged reads after insert, set, and update, token I/O cancellation and recovery on the same handle, and rejection of malformed or duplicate JSON keys. Create after a missing read, shallow existence, explicit reader closure, and intercepted request body closure have executable checks. The README documents recovery from incompatible query rows and how a caller can attach the validated transaction in its callback. Automatic attachment of the validated handle belongs in the DALgo wrapper. See [initial Opus review](https://github.com/dal-go/dalgo2rtdb/commit/09d20265aad0eb8233810a7e53af016655ce41a0#commitcomment-217382385), [initial Sol review](https://github.com/dal-go/dalgo2rtdb/commit/09d20265aad0eb8233810a7e53af016655ce41a0#commitcomment-217382479), and [DALgo context assessment](https://github.com/dal-go/dalgo/issues/263#issuecomment-8113479524).

The follow-up review reproduced a silent deletion when an update carried `dal.Increment`. The pinned core `dal` package defines this transform separately from `record/update`'s `DeleteField` and `ServerTimestamp` sentinels. Regression tests verify that `dal.Increment` and unsupported sentinel uses fail before dispatch, including pointers and nested values. Top-level field deletion remains supported. Follow-up checks also verify redacted read and query failures with a numeric HTTP status and discovery of the committed revision through a fresh handle's bounded query. See [follow-up Sol review](https://github.com/dal-go/dalgo2rtdb/commit/e2be06468f750638a25c4723195f4c04021601c3#commitcomment-217384923) and [follow-up Opus review](https://github.com/dal-go/dalgo2rtdb/commit/e2be06468f750638a25c4723195f4c04021601c3#commitcomment-217384907).

Tasks 1–3 were implemented in `d25e81d09e0a5ba224c78f32a887f4f70e3251f3` and integrated into `batch/rtdb`. Both CI jobs passed on that exact head. The final review follow-up records invalid-key read errors on the record, documents the custom marshaler boundary, and gives the ADC deadline test more scheduling time. See [implementation](https://github.com/dal-go/dalgo2rtdb/commit/d25e81d09e0a5ba224c78f32a887f4f70e3251f3), [Sol review](https://github.com/dal-go/dalgo2rtdb/commit/d25e81d09e0a5ba224c78f32a887f4f70e3251f3#commitcomment-217385557), [Opus review](https://github.com/dal-go/dalgo2rtdb/commit/d25e81d09e0a5ba224c78f32a887f4f70e3251f3#commitcomment-217385613), and [hosted CI](https://github.com/dal-go/dalgo2rtdb/actions/runs/52070114574).

```sh
DALGO_RTDB_REQUIRE_EMULATOR=1 npx --yes firebase-tools@15.22.4 emulators:exec \
  --project demo-dalgo2rtdb --only database \
  --config testdata/emulator/firebase.json \
  'go test -race -count=1 ./... && go vet ./...'
go mod tidy -diff
```

The demo emulator exercises conformance, ETag conflicts and indeterminate writes, atomic batches, and bounded recovery through a fresh handle. Production ETag, index, and ordering behavior are outside that verification. The ADC tests use mocked authorized-user credentials for cancellation and a local metadata fixture for credential diagnostics.

### Task 4: Keep ADC diagnostics private

**Id:** task-4
**Verifies:** rtdb-adapter#ac:keep-adc-tokens-private
**Depends-On:** 1
**Status:** complete
**Implemented-by:** 19253c1fe904f8855a4b53b8cac0297310e619a4
**Note:** The reviewed head passed the metadata diagnostic regression, ADC cancellation, and Firebase emulator conformance under the race detector, plus go vet.
**Evidence:** https://github.com/dal-go/dalgo2rtdb/commit/19253c1fe904f8855a4b53b8cac0297310e619a4#commitcomment-217393918, https://github.com/dal-go/dalgo2rtdb/commit/19253c1fe904f8855a4b53b8cac0297310e619a4#commitcomment-217393893

For [dal-go/dalgo2rtdb#3](https://github.com/dal-go/dalgo2rtdb/issues/3), supply a scoped discard logger to the Cloud auth transport and ADC options. Verify the pinned ADC implementation forwards it when constructing the metadata client. In a separate test process running with Google SDK debug logging enabled, resolve ADC against a local metadata fixture and verify that the synthetic token authorizes an intercepted RTDB request without appearing in process output. Rerun the existing credential cancellation and emulator conformance checks.

### Task 5: Revalidate retained snapshots and exercise scoped emulator rules

**Id:** task-5
**Verifies:** rtdb-adapter#ac:revalidate-every-retained-snapshot, rtdb-adapter#ac:enforce-emulator-rules
**Depends-On:** 2, 4
**Status:** complete
**Note:** Firebase Tools v15.22.4 passed the RTDB emulator suite with go test -race -count=1 and go vet. Scoped UID tests cover conditional CAS, revoked reads, allowed batches and denied atomic batches.
**Evidence:** snapshot_emulator_test.go, snapshot_cache_test.go

For [dal-go/dalgo2rtdb#5](https://github.com/dal-go/dalgo2rtdb/issues/5), connect a handle with explicit cache limits, read a selected record, and pass the same handle to a DALgo transaction. Capture response sizes on unchanged, changed, and conflicting operations. Use a second handle to change overlapping paths and to revoke a scoped handle's grant. Verify the same cache entry cannot satisfy a revoked read. Submit a permitted multi-path update, then repeat with a denied or invalid path and check that none of the second batch persists.

### Task 6: Overlap database-level multi-record reads

**Id:** task-6
**Verifies:** rtdb-adapter#ac:preserve-ordered-results-with-overlapping-reads
**Depends-On:** 1, 5
**Status:** complete
**Note:** A loopback RTDB emulator transport barrier measured two concurrent scoped reads at a limit of two. The uncached suite passed under the race detector, with vet and pinned golangci-lint also passing.
**Evidence:** get_multi_emulator_test.go, get_multi_test.go

For [dal-go/dalgo2rtdb#7](https://github.com/dal-go/dalgo2rtdb/issues/7), a consumer configures a concurrency limit and passes its existing records to `GetMulti`. It waits while multiple exact-path HTTP GETs run, then sees the same ordered record updates, missing record markers, and first-error behavior it expects from serial reads. Explicit transport barriers verify that reads overlap within the bound and that cancellation joins outstanding work. The demo emulator verifies cache revalidation and scoped rules on every read. A transactional call continues using its first record's snapshot.

### Task 7: Bound the ingress size of selected structured queries

**Id:** task-7
**Verifies:** rtdb-adapter#ac:bound-query-responses-before-sdk-buffering
**Depends-On:** 3, 5, 6
**Status:** complete
**Note:** The RTDB emulator suite, including DALgo conformance, passed under the race detector. Go vet passed in the same emulator run.
**Evidence:** query_response_test.go, .github/workflows/ci.yml

For [dal-go/dalgo2rtdb#9](https://github.com/dal-go/dalgo2rtdb/issues/9), a consumer opens a handle with separate policies for its compact observations and history. It issues its existing two-row key query and waits for a complete page. An unexpectedly large child returns the byte-limit error with no reader and no further request after overflow. A subsequent query on an unselected collection and an exact-path snapshot on the same handle still succeeds. The existing query returns normally after the large child is replaced with an in-budget value.

Copy and validate `Config.QueryResponseLimits` in the constructor. Select the limit from the validated physical collection path and tag only that SDK call's request context. Wrap the selected response at the HTTP transport boundary. Reject oversized declared lengths before reading a body. For streaming or decompressed responses, allow up to the limit and probe one further byte without delivering it to the SDK. Cancel the internal request context on overflow to stop the pinned SDK's retry loop. Map the failure back to the public sentinel and preserve errors from the caller context.

Compile a map keyed by `Options` in the tests to preserve its comparability. Exercise exact, under- and over-limit responses, known and unknown lengths, decompression, retryable failures, early close, cancellation and reuse through the Admin SDK's real HTTP client. Use the existing demo emulator for native query, cache and exact-path isolation, and rerun repository conformance, race and vet checks. Review the exact implementation head before publishing a version of the adapter.

### Task 8: Read the greatest indexed child value

**Id:** task-8
**Verifies:** rtdb-adapter#ac:select-one-greatest-indexed-value
**Depends-On:** 3, 7
**Status:** in_progress
**Note:** Local RTDB emulator race tests, Go vet and conformance passed. Independent review and exact-head CI remain pending.
**Evidence:** query_value_test.go, testdata/emulator/database.rules.json

For [dal-go/dalgo2rtdb#11](https://github.com/dal-go/dalgo2rtdb/issues/11), a consumer declares its indexed root and requests the greatest value in a nested collection without loading its siblings. The native result preserves both key and value. The caller treats an invalid response as failure and can use the same handle for a later query.

Validate and copy the root declaration without changing literal child-index configuration. Match only a single descending unqualified `$value` with limit one and the existing record destination. Route it through the Admin SDK's native limit and existing byte-bound transport. Reject malformed or incomplete responses and ambiguous numeric-key array envelopes. Verify wire parameters, native ordering and ties with a scoped loopback emulator identity, and exercise byte overflow, cancellation, literal indexed paths and unsupported query forms. Run the existing emulator, race, vet and spec checks.

### Task 9: Publish through a scoped service handle

**Id:** task-9
**Verifies:** rtdb-adapter#ac:enforce-service-identity-at-dispatch
**Depends-On:** 2, 4, 5
**Status:** in_progress
**Evidence:** rules_transport_test.go, snapshot_emulator_test.go

For [dal-go/dalgo2rtdb#13](https://github.com/dal-go/dalgo2rtdb/issues/13), a DALgo consumer opts into a service UID, submits one atomic publisher batch and can read back the authorized records. A failure from Security Rules leaves the batch uncommitted. If the reply is lost, the consumer reads persisted state before deciding whether to try again. A caller using another handle keeps its existing identity.

Apply the UID via the Admin SDK's declared auth override. An SDK change that drops the override could accidentally send an admin request, so validate the exact serialized value and configured destination at the dispatch boundary. Only change the emulator's SDK-compatible loopback authority to the configured emulator address after validation. Keep production credentials and emulator authorization separate. Verify lost replies, response privacy, and duplicate or malformed query parameters without contacting a hosted database. Keep the existing SDK PATCH `print=silent` request and show that a successful HTTP 204 completes without decoding a payload. Test both successful and denied reads and writes with the demo emulator and include the existing conformance, race, vet, and SpecsCore checks. Hosted wire tests do not establish the deployment's Security Rules or credential configuration.

### Task 10: Authenticate with a Firebase Auth ID token

**Id:** task-10
**Verifies:** rtdb-adapter#ac:firebase-id-token-dispatch
**Depends-On:** 2, 4, 5, 7
**Status:** in_progress
**Evidence:** id_token_test.go

A service uses a renewable token to work with records its Firebase identity can access. Test per-request renewal, conflict recovery, rejected credentials and a lost response using a hosted transport fixture. Verify that unsafe URLs and mixed authentication modes fail before any authenticated request and that existing emulator and ADC clients remain compatible.

## Open Questions

Upstream optional capability descriptions for transaction scope and observation are separate from releasing the adapter.

---
*This document follows the https://specscore.org/plan-specification*
