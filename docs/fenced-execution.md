# Fenced execution

Automatic CAS-fenced lease renewal and expired-lease takeover are **shipped and
qualified** for single-transaction atomic stores advertising
`FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS` with a non-empty
`fenced_execution_store_incarnation`:

- **Qualified atomic stores**: Go `storage.TransactionalStore`
  (`core/go/storage/transactional.go`), Python `TransactionalStore` and durable
  ACID `SQLiteStore` (`core/py/src/temporaless/fenced_store.py`), and Rust
  `TransactionalStore` (`core/rs/temporaless/src/fenced.rs`).
- **ConnectRPC transport**: Go (`adapters/go/connectstore`), Python
  (`temporaless.connectstore`), and Rust (`temporaless::connectstore`)
  `RecordStoreService` handlers and `ConnectStore` clients forward all five
  fenced RPCs (`AcquireExecution`, `RenewExecution`, `ReleaseExecution`,
  `ApplyExecutionMutations`, `GetExecutionOperation`), validate capabilities,
  incarnations, and operation receipts, and enforce tokenless-mutation exclusion
  on protected runs server-side. TypeScript (`core/ts/src/connectstore.ts`)
  exposes typed client methods and capability/incarnation checks for all five
  RPCs.
- **Workflow runtimes**: Go (`core/go/workflow`), Python
  (`core/py/src/temporaless/workflow.py`), and Rust
  (`core/rs/temporaless/src/workflow.rs`) execute `WorkflowOptions.fenced_execution`
  end-to-end against any store (direct or ConnectStore) advertising
  `FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS`.

**Fail-closed honesty invariant (non-transactional stores):** Direct object and
filesystem stores (`OpenDALStore` over S3/GCS/Azure/fs, GoCDK adapters, and
derived `IndexedStore`) cannot atomically validate a lease across multiple
record keys in a single commit. They continue to advertise
`FENCED_EXECUTION_CAPABILITY_UNSUPPORTED`, return `UNIMPLEMENTED` for all five
fenced RPCs, and cause Go, Python, and Rust runtimes to reject
`WorkflowOptions.fenced_execution` before reading records or executing a
workflow body. Callers requiring fenced execution alongside object storage route
fenced runs through a qualified transactional store or ConnectStore service.
Missing capability fields from older servers mean unsupported; the Go, Python,
Rust, and TypeScript clients also reject unknown capabilities and missing or
oversized store incarnations.

The canonical wire contract is in
[`temporaless.proto`](../api/temporaless/v1/temporaless.proto). Existing
unclaimed/create-only v2 stores retain their current semantics and binary record
layout with no storage migration required. Combining `fenced_execution` with
legacy create-only `claim_owner_id` or `concurrency_key` options remains
rejected fail-closed.

## Why a conditional claim is insufficient

Current record stores put and delete workflow, activity, timer and event records
without an execution authority token. Create-if-absent claims prevent two live
owners from creating the same claim, but cannot recover an expired holder safely:
an unconditional delete permits a paused owner to delete its successor's claim
and publish stale results. A separate lease read followed by an unconditional
record write has the same race. Per-process locks and scheduler overlap policies
do not serialize different processes or independently submitted jobs.

The Go and Python timer stores also maintain a due-ledger shadow before the
canonical timer. `due_timers`/`DueTimers` repair canonical records and delete
canceled ones outside the runner. These are mutations that require fencing,
even though their callers look like query/scanner code. Latest-run pointers and
optional query indexes are derived views, not a second authority.

Per-object conditional writes cannot validate a lease in one object atomically
with a change to another object. A snapshot SQL executor or an in-memory mutex
cannot supply a distributed transaction boundary either. A future backend must
prove its actual durable transaction and uncertain-outcome behavior.

## Reserved ownership and mutation boundary

`FencedExecutionOptions` names a caller-supplied owner and unique acquisition
identity and requests a positive lease duration. `ExecutionToken` binds those
identities to a complete workflow key, a durable store incarnation and a
monotonically increasing generation. Matching an owner name grants no reentry.
Store time governs expiry. Release/deletion retain generation tombstones;
retirement prevents the same run identity from executing again. Generation
exhaustion fails closed. Transport authorization remains separate from the token.

`AcquireExecution` conditionally acquires an unowned run or takes over an expired
holder. A live holder is busy. `RenewExecution` and `ReleaseExecution` compare the
exact still-live token; they cannot recreate expired authority. Acquisition also
binds the expected store incarnation returned by capabilities, so a recreated
store cannot impersonate the store that may have accepted an uncertain request.

`ApplyExecutionMutations` validates that token and its expiry in the **same atomic
boundary** as all changes and the operation receipt. It carries at most 100 typed
puts/deletes over existing records and keys, with protobuf validation requiring
every key to belong to the token's namespace/workflow/run. Stores must still
perform existing record validation and may enforce an additional byte bound.
Terminal results are immutable. Tokenless legacy mutations must refuse protected
runs; wrapping the new RPC around legacy unconditional puts is insufficient.

Each acquisition, renewal, release and mutation batch has a caller-supplied
operation identity. `ExecutionOperationReceipt` binds the run, incarnation,
validated typed request digest and complete result in the same commit. The server
computes that digest. Deterministic protobuf serialization is not cross-language
canonical encoding; clients treat the returned digest as an opaque receipt binding,
not something they precompute. The store must preserve its request comparison and
digest normalization within an incarnation. Reusing
an identity with different contents is a conflict. `GetExecutionOperation` only
reads a past receipt: it neither reexecutes work nor grants current authority.
Missing receipts do not prove that an interrupted request cannot still commit.
A caller cannot replace an uncertain operation identity and blindly retry. A
recovered old acquisition must establish current authority before starting work.

A stale holder must receive a coordination error for every mutation. It must not
convert lease loss into a FAILED workflow, retry timer, annotation, or unconditional
claim release. Cancellation is useful for stopping new work, but the backend's
atomic check supplies the stale-writer exclusion when a paused process resumes.

External `DeliverEvent` remains a distinct producer operation: immutable create,
idempotent replay, or conflict. A future fenced implementation must serialize
its run-incarnation/retirement check and event insertion against the same fence.
It must not require producers to impersonate the executing owner. Execution-owned
event replacement/deletion does require the token.

Retention needs a separate reviewed authority: atomically retire an eligible
terminal, unowned run, excluding acquire/delivery/mutation, then remove children
idempotently while retaining the generation tombstone. Legacy `DeleteRun` and
`Sweep` must refuse protected runs until that path exists. Removing claims first
would reopen an ownership race.

## Mutation audit and implementation status

| Path | Implementation status |
| --- | --- |
| Go, Python, and Rust initial, annotation, and terminal workflow writes | Qualified: run-scoped execution sessions (`fencedSession` / `FencedSession`) acquire a lease (automatically taking over expired holders with a strictly higher generation), run a background `RenewExecution` heartbeat that cancels the workflow context/task on lease loss, route all writes through `ApplyExecutionMutations`, and release conditionally via `ReleaseExecution` on orderly exit. Read-only terminal replay stays read-only. |
| Activity completion, failure, retry state, and durable retry timers | Qualified: every activity checkpoint and durable retry `(PutTimer, PutActivity)` transition commits atomically under the active session token with deterministic operation IDs. |
| Sleep, polling, wake consumption, and event mutations | Qualified: session-scoped store wrappers route timer puts/cancellations and event mutations through `ApplyExecutionMutations` with no legacy-store escape. External `DeliverEvent` stays serialized against run retirement and event uniqueness without requiring an execution token. |
| Stale-holder coordination errors | Qualified: lease loss / fence rejection aborts execution cleanly with a typed coordination error without writing `FAILED`, scheduling retry timers, adding failure annotations, or releasing the successor's lease. |
| Connect store handlers and clients (Go, Python, Rust, TS) | Qualified: servers verify backend capability, validate requests/responses, enforce server-side tokenless-mutation exclusion on fenced-protected runs, and map typed coordination errors (`ALREADY_EXISTS` busy, `ABORTED` op conflict, `FAILED_PRECONDITION` fence/incarnation/protected/terminal/exhausted/retired). Clients validate receipts and incarnations fail-closed. |
| Non-transactional `OpenDALStore` (S3/GCS/Azure/fs) and derived `IndexedStore` | Intentionally fail-closed (`UNSUPPORTED` / `UNIMPLEMENTED`): multi-object writes have no cross-key atomic lease check. |
| Legacy `DeleteRun`, `Sweep`, and tokenless `Put*` / `Delete*` | Refused with a protected-run precondition error on any fenced-protected run. Explicit unowned retirement (`RetireRun` / `retire_run`) atomically seals the run while retaining its generation tombstone. |
| Multi-node distributed SQL/consensus backend adapters | Application/deployment-owned: bundled `SQLiteStore` provides single-node ACID disk durability (WAL + `BEGIN IMMEDIATE` + persisted incarnation) and `TransactionalStore` provides process-local in-memory transactional semantics; multi-node distributed transactional adapters implement the same `FencedExecutionStore` / `Store` contract and must pass the same qualification suite against their real distributed cluster. |

Combining `fenced_execution` with legacy create-only `claim_owner_id` or
`concurrency_key` options remains rejected until their interaction has a
separately qualified contract.

## Qualification suites and boundaries

The shipped qualification suites verify both the protobuf contract corpus and
end-to-end atomic fenced execution across all four SDKs:

- **Go**: `core/go/storage/transactional_test.go`,
  `core/go/workflow/fenced_execution_test.go`, and
  `adapters/go/connectstore/fenced_execution_test.go` (run under `go test -race`).
- **Python**: `core/py/tests/test_fenced_execution.py` (parametrized across
  in-memory `TransactionalStore`, in-memory `SQLiteStore`, on-disk `SQLiteStore`
  including reopen incarnation/lease persistence, runtime split-brain takeover,
  heartbeat renewal, and live Uvicorn HTTP `ConnectStore` roundtrips).
- **Rust**: `core/rs/temporaless/tests/fenced_execution.rs` (store invariants,
  runtime split-brain takeover, wall-clock background heartbeat renewal, fenced
  sleep/events/durable retries, `OpenDALStore` fail-closed checks, and live
  Axum HTTP `ConnectStore` roundtrips).
- **TypeScript**: `core/ts/test/connectstore.test.ts` (capability/incarnation
  validation and all five typed fenced RPC client methods + receipt checks).

Every qualification suite proves:

- Live holder contention returns busy (`ExecutionBusy` / `ALREADY_EXISTS`),
  including for the same `owner_id` with a different `acquisition_id`.
- Expired lease triggers automatic fenced takeover by a successor with a
  strictly higher monotonic generation; generation exhaustion and retired runs
  fail closed.
- A paused stale holder that resumes after takeover is rejected on
  `RenewExecution`, `ReleaseExecution`, and `ApplyExecutionMutations` with a
  coordination error, leaving the successor's lease and writes intact and
  never converting lease loss into a `FAILED` workflow.
- Background `RenewExecution` heartbeats sustain runs longer than the initial
  lease duration and cancel in-flight execution on renewal failure.
- Same `operation_id` + identical payload replays the persisted
  `ExecutionOperationReceipt`; same `operation_id` + different payload or cross-RPC
  reuse fails with `OperationConflict`; `GetExecutionOperation` is strictly
  read-only and never grants authority.
- Store incarnation mismatch fails closed on every RPC.
- Atomic batch rollback discards earlier mutations when a later mutation fails
  (for example terminal immutability), and cross-run mutations are rejected.
- Legacy tokenless `Put*`, `Delete*`, `DeleteRun`, and `Sweep` fail closed on
  fenced-protected runs, while external `DeliverEvent` retains create-once,
  idempotent, and conflict semantics.
- Direct and HTTP-fronted `OpenDALStore` backends continue to fail closed.

Any custom multi-node distributed transactional backend claiming
`FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS` must run these same
qualification scenarios against separate processes and its actual distributed
storage cluster to prove real transaction rollback, crash recovery, and
uncertain-outcome receipt recovery.

Durable fencing excludes stale **publications**, not arbitrary provider effects.
An old owner may finish an already-started provider call after expiry. Applications
remain responsible for side-effect idempotency, reconciliation, provider fencing
where available, and quota ledgers. There is no exactly-once provider guarantee.

## Later migration and rollback

The next phases are a complete shared runtime session, an independently qualified
durable backend adapter, then explicit application wiring and migration. Keep
application-specific clients and relational schemas outside the generic core.
Do not silently reinterpret old claims or dual-write two equal authorities.

Before new-store writes, rollback restores the old config/image and its existing
serialization. After new writes, drain all writers and validate a reverse export
of the newest accepted records, retry lineage and timer deadlines before returning
to v2 storage. An old snapshot would discard progress. Keep both stores through
the reviewed rollback window; quota/accounting state needs its own reconciliation.
No automatic downgrade or data deletion is part of this foundation.
