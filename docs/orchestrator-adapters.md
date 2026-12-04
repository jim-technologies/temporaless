# Orchestrator adapters

Use a unary protobuf request and response as the business boundary. A handler
that uses ordinary language APIs can keep its body across runtimes. Add
runtime-specific activity calls, waits, and IDs where the workflow is
composed. See the [portability examples](adapter-portability.md).

| Runtime | Integration | Who owns run state |
| --- | --- | --- |
| Temporal | Go and Python adapters wrap handlers with the real Temporal SDK. | Temporal owns execution through its SDK, including configured retries, timeouts, and sleep. |
| Prefect | The Python adapter wraps async handlers in Prefect flow and task APIs. | Prefect owns its scheduling, work pools, UI, automations, and flow or task state. |
| Dagster | A separate Dagster process calls the generated application ConnectRPC service. | Dagster owns jobs, schedules, assets, and lineage. Temporaless owns replay inside the called service. |

## Prefect

Install [the Prefect adapter](../adapters/py/prefectcompat/README.md) from the
same Git revision as the Python SDK. The adapter passes deterministic protobuf
bytes in a typed deployment parameter, so workers reconstruct the original
request.

Temporaless replay applies when the handler calls the core or a Temporaless
workflow RPC. A typed pending result leaves the Temporaless run in progress
and surfaces as an error to Prefect. Use the same workflow and run IDs on
retry. The timer scanner can dispatch timed waits and optional polls.
Application delivery re-invokes manual event or dependency waits.
Remote `UNAVAILABLE` can also indicate infrastructure failure, so use the
[scheduler acknowledgement rules](scheduling.md#external-scheduler-and-queue-contract).

## Dagster

Generate the application service bindings from one protobuf contract and run
the client and server in separate environments. Pass caller-owned workflow
and run IDs with every invocation. Reuse them on retries. The server alone
owns Temporaless record storage.

The [Dagster process-boundary fixture](../adapters/py/dagstercompat/README.md)
pins Dagster 1.13.31 and protobuf 7.36.2 in a separate environment. A real
Dagster job invokes a separate Temporaless service backed by OpenDAL
filesystem storage. Two calls with the same IDs return the stored response
and execute the workflow body once.

The fixture covers application RPC and terminal workflow replay. Same-process
integration, per-activity replay across orchestrator retries, pending and
failure mapping, scheduling, and authentication require their own runtime
tests.

## Temporal

See the [Temporal adapter contract](temporal-adapter.md) for activity retries,
timeouts, and sleep. Existing Temporal workflows with signals, queries,
updates, child workflows, or custom payload converters should keep their
native Temporal API.

## Minimum integration proof

- Pin the SDKs and run the real orchestrator and transport under test.
- Verify a generated protobuf request, explicit workflow and run IDs, and
  the expected response across the boundary.
- Invoke twice with the same IDs and assert that the side effect runs once.
- Verify each advertised behavior against the runtime that owns it.
- Keep the orchestrator SDK in the adapter.
