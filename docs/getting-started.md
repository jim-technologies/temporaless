# Getting started

Temporaless runs unary protobuf workflows against durable records. Your
application supplies the workflow code, run IDs, and trigger. Temporaless
checks the stored records on every invocation.

## Run an example

From the repository root, use the Flox environment and the locked SDK.

```sh
flox activate -- uv run --project core/py --locked python examples/py/fetch_prices.py
flox activate -- go run ./examples/go/fetch-prices
```

Both examples use OpenDAL filesystem storage and print `AAPL 100.00`. To
install the SDK into a different project, follow the
[Git installation instructions](../README.md#install-from-git).

## Write a workflow

Give each step a stable activity ID. Use an application-generated protobuf
request and response in real services. This example uses protobuf's
`StringValue` for both.

```python
import asyncio
from tempfile import TemporaryDirectory

import opendal
from google.protobuf.wrappers_pb2 import StringValue
from temporaless import ActivityOptions, OpenDALStore, Options, Workflow, run


async def fetch_price(request: StringValue) -> StringValue:
    return StringValue(value=f"{request.value} 100.00")


async def fetch(workflow: Workflow, request: StringValue) -> StringValue:
    return await workflow.execute_activity(
        ActivityOptions(activity_id="fetch:price"),
        request,
        StringValue,
        fetch_price,
    )


async def main() -> None:
    with TemporaryDirectory() as root:
        store = OpenDALStore(opendal.AsyncOperator("fs", root=root))
        options = Options(workflow_id="prices:aapl", run_id="2026-05-04")
        for _ in range(2):
            response = await run(
                store, options, StringValue(value="AAPL"), StringValue, fetch
            )
            print(response.value)


asyncio.run(main())
```

The first call records the activity and completes the run. The second returns
the recorded result. An unfinished run uses the current workflow handler and
replays the completed activities it reaches. Start a new run with a new run
ID. Keep external writes idempotent because a crash can occur between the
side effect and its checkpoint.

## Add a boundary

| Use case | Start here |
| --- | --- |
| Mount a generated ConnectRPC method or call the workflow from a queue worker | [Canonical workflow handlers](canonical-workflows.md) |
| Retry a failed activity, run activities in parallel, or checkpoint partitions | [Retries and checkpoints](hard-cases.md#retries) |
| Sleep until a deadline, wait for an event, or schedule a run | [Scheduling](scheduling.md), [approval example](../examples/py/approval_workflow.py) |
| Inspect records or reset a failed run | [Operator CLI](operator-cli.md), [read-only console](console.md), [runbook](runbook.md) |
| Run against shared object storage | [Deployment](deployment.md), [production checklist](production-checklist.md) |
| Compare SDK capabilities and choose a language | [SDK matrix](sdks.md) |

The [Python](../examples/py) and [Go](../examples/go) examples cover request
handlers, retries, fan-out, and scheduling.
