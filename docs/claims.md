# Claims and leases

Claims coordinate live invocations in Go and Python. Set
`WorkflowOptions.claim_owner_id` and use a store with atomic create-if-absent.
The owner ID is diagnostic. Two invocations with the same owner still
contend. Without claims, overlapping invocations are at-least-once.

Claims coordinate framework records. Keep external writes idempotent
because a crash can occur after a side effect but before its checkpoint.

## Backend behavior

| Backend | Claim capability | Fenced execution capability |
| --- | --- | --- |
| Python OpenDAL | Create-only when the selected operator advertises `write_with_if_not_exists`. | `UNSUPPORTED` (fail-closed; no cross-key atomic transactions). |
| Go OpenDAL | Point records. Use a separate [GoCDK claim adapter](../adapters/go/gocdkclaims/README.md) or an atomic-capable remote store for claims. | `UNSUPPORTED` (fail-closed). |
| GoCDK | Conditional creation with `WriterOptions.IfNotExist`. Use a driver with native preconditions for distributed execution. Fileblob coordination is local to the adapter instance. | `UNSUPPORTED` (fail-closed). |
| Rust OpenDAL | Low-level conditional write on capable operators. | `UNSUPPORTED` (fail-closed). |
| Qualified transactional stores (`TransactionalStore` in Go/Python/Rust; durable `SQLiteStore` in Python; ConnectStore fronting one) | Create-only claims for unprotected runs (refused on fenced-protected runs). | `ATOMIC_RUN_MUTATIONS` with automatic heartbeat renewal, expired-lease takeover, and stale-writer exclusion. |

`CLAIM_CAPABILITY_CREATE_ONLY_CLAIMS` lets applications opt into
coordination. `NO_CLAIMS` and `UNSPECIFIED` reject claim-dependent options.
`CAS_CLAIMS` is reserved and rejected by the current create-only interface.
For application-owned adapters, use native create-if-absent, such as
`If-None-Match: *` on S3 or `ifGenerationMatch=0` on GCS.

## Record identity

The protobuf `ClaimRecord` contains the authoritative `ClaimKey`, owner ID,
resource kind and ID, and timestamps. Run-scoped claims live at
`temporaless/v2/{namespace}/{workflow_id}/{run_id}/claim/{claim_id}.binpb`.

| Claim ID | Scope |
| --- | --- |
| `workflow:execution` | One workflow run. |
| `activity:{activity_id}` | One activity in that run. |
| `slot:{n}` | A shared concurrency scope. Its synthetic workflow ID is `__concurrency__` and its run ID is the application concurrency key. |

A concurrency key requires a nonempty owner and a compatible claim backend.
Run deletion and indexed retention require quiescent runs and a backend that
can list run-scoped claims. Shared slots are recovered separately.

## Workflow execution single-flight

1. Read the workflow record. A terminal record always replays.
2. Atomically acquire `workflow:execution` before executing missing or
   in-progress work.
3. On contention, re-read the record. Replay if it became terminal.
   Otherwise return a claim-busy error, mapped to `ALREADY_EXISTS`.
4. Release the invocation claim on an orderly return. Surface release
   failures to the caller. A terminal result already written remains
   replayable.

## Activity claim lifecycle

Acquire the activity claim and re-read its authoritative record before
executing. Release when execution has not begun, the terminal result was
persisted, or a durable retry boundary makes redelivery safe. A prepared
retry timer can keep a retry visible while its paired `RETRYING` record
catches up. See [retry recovery](hard-cases.md#retries).

A claim can remain after cancellation during the body, an ambiguous
checkpoint failure, a crash, or a failed release. Review the activity record
and reconcile external effects before allowing execution again.

## Lease lifecycle

Create-only claims remain busy after `lease_expires_at`. To recover one,
stop dispatch for the affected scope, prove the previous worker has stopped,
and delete the exact claim with the authorized claim API. Retry with the same
run ID and observe the result before resuming normal delivery.

For automatic heartbeat renewal and expired-lease takeover with split-brain
writer exclusion, use `WorkflowOptions.fenced_execution` against a qualified
transactional store (`TransactionalStore`, Python `SQLiteStore`, or a
ConnectStore service backed by one). Direct non-transactional object stores
(`OpenDALStore`) fail closed when `fenced_execution` is requested.
See [fenced execution](fenced-execution.md) and the
[operator recovery procedures](runbook.md#2-spike-in-claimbusy-errors-codealready_exists).
