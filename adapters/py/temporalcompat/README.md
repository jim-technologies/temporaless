# Temporal Python adapter

Run async unary protobuf handlers on a Temporal worker. The adapter uses
Temporal's SDK for activities, timers, retries, and timeouts. Temporal owns
run history and execution state. The tested SDK pin is in `pyproject.toml`
and applies to Git installs.

```python
from temporaless_temporalcompat import (
    ActivityWrapOptions,
    WorkflowWrapOptions,
    wrap_activity,
    wrap_workflow,
)

fetch_activity = wrap_activity(fetch_price, ActivityWrapOptions(name="fetch_price"))
PriceWorkflow = wrap_workflow(price_workflow, WorkflowWrapOptions(name="PriceWorkflow"))
```

Register both values with a Temporal worker. Inside the workflow, use
`execute_activity` with an `ActivityCall` and use `sleep` for durable timers.
Generated workflow classes run with Temporal's sandbox disabled. For sandboxed
workflows, define a native `@workflow.defn` class and use the adapter's activity
and timer helpers there.

```sh
flox activate -- uv run --locked --project adapters/py/temporalcompat \
  pytest adapters/py/temporalcompat/tests
```

The integration suite starts Temporal's SDK-managed time-skipping server.

[Git install](../../../docs/sdks.md#install-python-adapters-from-git) ·
[Temporal adapter contract](../../../docs/temporal-adapter.md)
