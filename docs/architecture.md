# Architecture

Temporaless invokes ordinary protobuf handlers and stores enough state to
replay their results. Applications own scheduling, run identities, and
external effects. The [readiness guide](readiness.md) explains the guarantees
for each deployment boundary.

## Domain boundary

| Layer | Owns |
| --- | --- |
| [Protobuf contracts](../api/temporaless/v1/) | Records, keys, options, statuses, and service methods |
| Workflow packages in [core](../core/) | Replay, activity execution, and ports used by application code |
| Point storage and [adapters](../adapters/) | Object access, remote clients, claims, scheduling, and compatibility |
| [Commands](../cmd/) and [examples](../examples/) | Composition of handlers, stores, transports, and triggers |

Business code operates on typed messages. Core uses local storage interfaces
and has no dependency on adapters or commands. OpenDAL is the default point
storage implementation. ConnectRPC carries the same protobuf contract when
storage or the workflow handler is remote.

## Core model

A workflow record is keyed by namespace, workflow ID, and run ID. Activity
records add an activity ID. The runtime checks the full protobuf names of the
request and response against the stored type identity.

1. For a matching terminal record, return its stored result or failure.
2. For matching pending work, resume with the current handler and replay any
   terminal activity records.
3. For a fresh execution, store the in-progress state and persist the
   resulting records as the handler runs.

The caller supplies stable IDs. Reusing an ID replays matching terminal
results regardless of input bytes. An incompatible type identity fails.
[Storage RPC](storage-rpc.md) defines the keys and record shapes.

Durable sleeps store a wake and return a pending result. Application triggers
reinvoke the same run when it is ready. A wait for an external event can be
reinvoked by the caller or can use a caller-owned poll timer. Event delivery
requires a backend with atomic create-once semantics. Live single-flight
requires an atomic claim backend. External side effects need their own
idempotency key or outbox. See [scheduling](scheduling.md), [claims](claims.md),
and [recovery cases](hard-cases.md).

## RPC-shaped wrappers

Use a unary protobuf request and response. Go handlers take
`context.Context`. Python handlers are coroutines. The options-driven
wrappers accept fixed options or resolve them from the request. Pass stable
business IDs explicitly. Map transport metadata at the adapter boundary.

For a generated Connect method, use Go's `connectworkflow.Handle` or
Python's `wrap_workflow_method`. [Canonical workflows](canonical-workflows.md)
shows the same service with Connect and Invariant Protocol.

An optional [workflow plan](visual-workflows.md) describes nodes and edges for
review and inspection. Applications that execute a plan validate it against
trusted protobuf descriptors, an exact operation allowlist, and approval.
Core executes the compiled workflow handler.

## Events, logs, and query projections

| Service | Owns |
| --- | --- |
| `RecordStoreService` | Authoritative records and point operations |
| `RecordQueryService` | Optional cross-run indexes and indexed retention |
| `RunInspectionService` | Bounded read-only views of stored runs |

Storage keeps protobuf binary records. A local store and a generated
Connect client implement the same point contract. Put large search and
retention workloads behind an indexed query service.

Optional CloudEvents are best-effort observations after successful record
writes. Consumers reconcile missed observations from the records. Authoritative
incoming workflow events use create-once `EventRecord` delivery.
[CloudEvents](cloudevents.md) covers reconciliation and audit-history limits.

## Application changes

Pending runs use the currently deployed handler. Completed activities reuse
their stored results. Keep the meaning of existing boundary IDs stable and
deploy compatible changes additively. Use new caller-owned identities or an
explicit quiesced reset for incompatible behavior. Record the build SHA in
logs or annotations for diagnosis.
