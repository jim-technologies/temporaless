# Temporaless contributor instructions

| Change | Read first |
| --- | --- |
| Replay, workflow handlers, or options | [Protobuf contracts](api/temporaless/v1/), [architecture](docs/architecture.md) |
| Storage, clients, or operator views | [Storage RPC](docs/storage-rpc.md), [adapter contract](docs/adapter-contract.md), [SDKs](docs/sdks.md) |
| Claims, timers, or recovery | [Claims](docs/claims.md), [hard cases](docs/hard-cases.md), [fenced execution](docs/fenced-execution.md) |
| Dependencies, validation, or release | [Conventions](docs/CONVENTIONS.md), [Makefile contract](docs/MAKEFILE-CONTRACT.md) |

## Layers

- Workflow packages own business rules and consumer-owned ports. Adapters
  translate policies and infrastructure. Commands compose them. Core
  application code must never import an adapter or command.
- Workflows and activities take one protobuf request and return one
  protobuf response. Keep options and statuses in `temporaless.v1`.
  Use generated types, Protovalidate, and deterministic protobuf encoding
  for digests.
- Keep one options-driven wrapper per boundary. Go handlers honor their
  context. Python uses async bodies with synchronous wrapper factories.
  Keep ConnectRPC, Invariant Protocol, and Temporal SDK policy outside replay.
- Put point operations on `RecordStoreService`, optional indexes on
  `RecordQueryService`, and bounded read-only views on `RunInspectionService`.
  Separate inspection from repair, claims, and execution.

## Replay and storage

- Binary point records are authoritative. Derive v2 paths from generated
  keys and read identity from the record. Callers own run, activity, wake,
  event, and claim identities. Use the existing validators and preserve
  reserved namespaces and workflow prefixes.
- Replay terminal records with the same message identity. Pending work
  resumes the current handler. Preserve durable IDs and keep external
  operations idempotent.
- Timers persist wakes. Triggers choose when to invoke a run. Bound
  run-scoped and due-timer listings. Keep cross-run indexes outside replay.
- Use storage-native conditional writes for claims and create-once events.
  Advertise capabilities only when the backend supports them. Keep the
  GoCDK claims adapter narrow. Use the repository's OpenDAL Go binding for
  operators passed to the default Go store.
- CloudEvents and query indexes derive from authoritative records.
  Keep catalog and warehouse policy at the application boundary.

## Wire & Protocol Standards

- Follow RFC 6648: use unprefixed custom HTTP headers (such as `Request-Id`)
  and do not introduce new `X-` custom header names.
- Propagate W3C Trace Context (`traceparent` and `tracestate`) across RPC and
  activity boundaries for distributed tracing.
- Emit event notifications using CNCF CloudEvents v1.0 derived from
  authoritative point records.
- Name emitted metrics with OpenMetrics base units and standard suffixes
  (`_total`, `_seconds`, `_bytes`).
- Follow RFC 9110 and RFC 9111 for HTTP status codes, conditional semantics,
  caching, and transport error behavior.

## Verification

- Test behavior at the affected boundary. Use temporary OpenDAL `fs` stores
  for ordinary storage tests. Use the real upstream SDK for compatibility
  claims.
- Run `flox activate -- make validate` for the same gate as CI.
  Use `make test-<lang>` for focused checks and `make audit` for dependency
  and Git-install checks.
- Run `make generate` after changing protobuf. Preserve the published
  compatibility check and list every Python test project in
  `scripts/python-projects`.
- Keep one root `VERSION` and one Git tag. Use
  `make version-set VERSION=X.Y.Z` to update the package metadata together.
