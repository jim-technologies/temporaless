# Design principles

## Use ordinary protobuf handlers

Workflows accept one protobuf request and return one protobuf response.
Go uses context-aware functions. Python uses coroutines. Connect, gRPC,
and Invariant projections stay at the serving boundary.
[Canonical workflow handlers](canonical-workflows.md)

## Keep replay in the records

Object storage holds authoritative run state. Matching terminal records
replay. Pending work uses the current handler. An atomic claim store
coordinates competing invocations when the application opts in.
[Architecture](architecture.md) · [Claims](claims.md)

## Let applications own triggers

A timer records a wake. A scheduler or queue invokes the owning handler.
Applications choose run IDs, polling cadence, and idempotency for external
effects. [Scheduling](scheduling.md) · [Recovery cases](hard-cases.md)

## Keep search and compatibility at the boundary

Point storage serves replay. A query index supports cross-run search, and
CloudEvents help consumers update derived views. Orchestrator-specific
behavior stays in the adapter that owns it.
[Storage RPC](storage-rpc.md) · [CloudEvents](cloudevents.md) ·
[Adapter contract](adapter-contract.md)
