# Adapter Portability

Reuse the async unary protobuf activity body across runtimes. Adapt calls to
activities, timers, events, and run identity to the target runtime. See the
[adapter contract](adapter-contract.md) for required compatibility evidence.

## What's portable: activity bodies

Activity bodies are typed protobuf-RPC handlers — one input message, one output message, plain `async def`. Nothing in the body references a specific framework:

```python
from google.protobuf.wrappers_pb2 import StringValue


async def fetch_price(symbol: StringValue) -> StringValue:
    """Vanilla async function. Lives in your code; no framework imports."""
    # ... real vendor SDK call here ...
    return StringValue(value=f"{symbol.value} 100.00")
```

This body can be reused as:

- A Temporaless activity (`Workflow.execute_activity` with `fetch_price` as the body).
- A Temporal SDK activity (`@temporalio.activity.defn` decoration via `temporaless_temporalcompat.wrap_activity`).
- A Prefect `@task` through `temporaless_prefectcompat.wrap_activity`.
- Code behind a Dagster or Airflow boundary that uses generated application
  protobuf types.

## What needs a shim: workflow bodies

Each runtime invokes the same `fetch_price` activity through its own
workflow or job boundary.

### Temporaless

```python
from temporaless import (
    ActivityOptions,
    OpenDALStore,
    Options,
    Workflow,
    run,
)

async def price_workflow(workflow: Workflow, request: StringValue) -> StringValue:
    return await workflow.execute_activity(
        ActivityOptions(activity_id="fetch:price"),
        request,
        StringValue,
        fetch_price,  # ← portable activity body, unchanged
    )

# Trigger:
result = await run(
    store, Options(workflow_id="prices:aapl", run_id="2026-05-04"),
    StringValue(value="AAPL"), StringValue, price_workflow,
)
```

### Temporal (via `adapters/py/temporalcompat`)

```python
from datetime import timedelta
from temporaless_temporalcompat import (
    ActivityCall, ActivityWrapOptions, WorkflowWrapOptions,
    execute_activity, wrap_activity, wrap_workflow,
)

# Adapter wraps the SAME body as a Temporal activity:
fetch_price_activity = wrap_activity(
    fetch_price, ActivityWrapOptions(name="fetch_price")
)


async def price_workflow_body(request: StringValue) -> StringValue:
    return await execute_activity(
        ActivityCall(
            activity=fetch_price_activity,
            result_type=StringValue,
            start_to_close_timeout=timedelta(seconds=10),
        ),
        request,
    )


PriceWorkflow = wrap_workflow(
    price_workflow_body, WorkflowWrapOptions(name="PriceWorkflow")
)

# Trigger via Temporal SDK:
result = await client.execute_workflow(
    PriceWorkflow.run, StringValue(value="AAPL"),
    id="prices:aapl/2026-05-04", task_queue="prices",
    result_type=StringValue,
)
```

### Dagster (process-isolated)

```python
import dagster
from price.v1.price_connect import PriceServiceClient
from price.v1.price_pb2 import FetchPriceRequest


@dagster.op
async def fetch_price_op(context) -> str:
    async with PriceServiceClient("https://workflow.example.com") as client:
        response = await client.fetch_price(
            FetchPriceRequest(
                symbol="AAPL",
                workflow_id="prices:AAPL",
                run_id=context.run_id,
            )
        )
    return response.price
```

Use the same application `.proto` for both processes. The
[tested Dagster boundary](orchestrator-adapters.md#dagster) exchanges the
request and response through ConnectRPC. Dagster owns job state and lineage.
Temporaless owns workflow replay.

### Prefect (via `adapters/py/prefectcompat`)

```python
from temporaless_prefectcompat import (
    ActivityWrapOptions,
    WorkflowWrapOptions,
    wrap_activity,
    wrap_workflow,
)

# Same activity body — wrapped as a Prefect task with explicit supported options.
fetch_price_task = wrap_activity(
    fetch_price,
    ActivityWrapOptions(name="fetch_price", retries=3, retry_delay_seconds=10),
)


async def price_flow_body(symbol: StringValue) -> StringValue:
    return await fetch_price_task(symbol)


# Prefect flow wrapper around the runtime-specific orchestration body.
PriceFlow = wrap_workflow(
    price_flow_body,
    WorkflowWrapOptions(name="PriceFlow"),
)

# Direct and deployed calls enter Prefect with a protobuf-safe parameter.
result = await PriceFlow(StringValue(value="AAPL"))
```

Prefect owns the flow/task run in this example. Temporaless object-store replay
applies only if `price_flow_body` invokes `temporaless.run` or calls a
canonical Temporaless ConnectRPC workflow service. The Prefect adapter enforces
the protobuf contract and uses a protobuf-binary deployment envelope; it does
not silently turn a normal Prefect flow into a Temporaless workflow.

### Airflow (illustrative pattern)

```python
from airflow import DAG
from airflow.operators.python import PythonOperator


def call_fetch(symbol: str, **_kwargs) -> str:
    import asyncio
    return asyncio.run(fetch_price(StringValue(value=symbol))).value


with DAG("prices", schedule_interval="@daily") as dag:
    fetch = PythonOperator(
        task_id="fetch", python_callable=call_fetch,
        op_kwargs={"symbol": "AAPL"},
    )
```

The Airflow DAG declaration replaces the workflow body; activity bodies are reusable.

## What does NOT port across runtimes

Things that work in Temporaless but not in others (or vice versa):

## Migration

1. Keep activity handlers that accept and return protobuf messages and use
   ordinary language APIs.
2. Rewrite orchestration around the target runtime's activity dispatch,
   wait, retry, and failure semantics.
3. Choose stable workflow, run, and activity IDs. Document which retries
   keep their IDs and which requests should execute again.
4. Mount the application service with its generated request and response
   types. Verify compatibility against the real orchestrator.

## What's tested

| Boundary | Test coverage |
| --- | --- |
| [Python Temporal](../adapters/py/temporalcompat/tests) | Registration, activity execution, retries, sleep, timeouts, and validation in the real SDK test environment. |
| [Go Temporal](../adapters/go/temporalcompat) | Workflow and activity wrapper registration and execution in the SDK test environment. |
| [Prefect](../adapters/py/prefectcompat/tests) | Direct flow and task execution, retries, Temporaless replay composition, and protobuf deployment parameters. |
| [Dagster](../adapters/py/dagstercompat/tests) | An isolated Dagster 1.13.31 job invokes a generated application ConnectRPC client twice. The Temporaless service replays the first response and executes the workflow body once. |
| [Python Connect workflow](../adapters/py/connectworkflow/tests) | Real generated ASGI methods carry protobuf requests, replay, and map errors. |

See the [orchestrator adapters](orchestrator-adapters.md) for integration
limits and the Dagster dependency pins.
