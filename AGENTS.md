# Temporaless contributor instructions

Read the contract before editing behavior. Start with
[`api/temporaless/v1/`](api/temporaless/v1) for wire and state semantics,
[architecture](docs/architecture.md) for replay, and
[adapter contract](docs/adapter-contract.md) for compatibility boundaries.

## Layers and contracts

- **Business** lives in the workflow packages under `core/`. Put replay rules,
  orchestration, and consumer-owned ports there. Commands compose the system.
  Storage packages and `adapters/` implement infrastructure seams.
- Core application code must never import an adapter or command. The gate
  enforces the boundary for Go and Python. OpenDAL point storage lives in
  core storage. Go's Connect store lives in `adapters/go/connectstore`.
  Python's generated Connect ASGI store lives in `temporaless.connectstore`.
- Every workflow and activity has one protobuf request, one protobuf
  response, and ordinary error semantics. Use one options-driven wrapper per
  boundary. Keep code-defined orchestration and replay in the business layer.
  Keep ConnectRPC and Invariant Protocol at the serving boundary.
- Put record shapes, cross-language options, enums, and errors in
  `temporaless.v1`. Use generated types, Protovalidate, and deterministic
  protobuf encoding for digests. Keep generated output in its language's
  generation path. Run Buf generation after changing an authored schema.
- Keep point operations on `RecordStoreService`, optional cross-run indexes
  on `RecordQueryService`, and bounded read-only views on
  `RunInspectionService`. Inspectors must never repair, claim, or execute.
- Use async handlers and stores in Python. `wrap_workflow` and
  `wrap_activity` are synchronous factories that require coroutine bodies.
  Prefer `Workflow.execute_activity` in application code. Keep Go handlers
  context-aware and synchronous. TypeScript is a generated client and
  projection SDK. Rust is experimental.
- Keep Temporal-specific retry, heartbeat, and timeout behavior in adapters
  backed by the real SDK. Prove compatibility or state the limits. The
  [SDK matrix](docs/sdks.md) names supported surfaces.

## Replay and storage

- Protobuf binary point records are authoritative. Derive v2 paths from
  generated key fields. Read identity from records. Never reconstruct it
  from a path. Check [storage RPC](docs/storage-rpc.md) before changing keys.
- Callers provide workflow, run, activity, timer, event, and claim-owner IDs.
  Validate ASCII letters, digits, `.`, `_`, `-`, `:`, and `=` as allowed
  by the existing key validator. Preserve reserved namespaces and workflow
  prefixes beginning with `_`.
- Replay uses terminal records and canonical protobuf type names. Pending
  records resume current application code. Preserve each durable ID's
  meaning and distinguish terminal replay from a fresh side effect.
- A timer persists a wake and returns a typed pending result. Cron and
  dispatch choose when to invoke a run. Keep cross-run search and retention
  indexes outside replay and bound run-scoped and due-timer listings.
- Use storage-native conditional writes for claims and create-once events.
  Advertise the generated `ClaimCapability` only when the backend provides
  it. GoCDK belongs in the narrow claims adapter. Never emulate atomicity
  with check-then-write. OpenDAL remains the default point store.
- Optional CloudEvents carry typed keys for downstream reconciliation.
  Persisted records remain the source of truth. Catalog, analytics, and
  retention policy belong to application adapters.
- Start with [claims](docs/claims.md), [hard cases](docs/hard-cases.md),
  and [fenced execution](docs/fenced-execution.md) for race, retry, and
  recovery changes.

## Changes and verification

- Use idiomatic APIs with equivalent wire and replay behavior. Keep
  functions direct. Add regression tests at the affected boundary, using
  OpenDAL `fs` with temporary directories for ordinary storage tests.
- Run `flox activate -- make validate`. Use `make test-<lang>` for focused
  feedback and `make audit` for networked supply-chain checks. Keep CI on the
  same Flox gate. List new Python projects once in `scripts/python-projects`.
- Preserve compatibility checks against the published protobuf baseline.
  Follow [MAKEFILE-CONTRACT.md](MAKEFILE-CONTRACT.md) for gate and release
  semantics.
- Keep one root `VERSION` and one `vX.Y.Z` Git tag. Update mirrors with
  `make version-set VERSION=X.Y.Z`. Temporaless packages install from Git.
  Production consumers pin immutable revisions. Keep npm and Cargo
  publication disabled in their manifests.
