# Prefect Python adapter

Wrap async unary protobuf handlers as Prefect flows and tasks. Prefect owns
scheduling, retries, and run history. To add Temporaless replay, have the
handler call `temporaless.run` or a wrapped workflow RPC. The adapter pins
the tested Prefect dependency in `pyproject.toml`.

```python
from temporaless_prefectcompat import WorkflowWrapOptions, wrap_workflow

PriceFlow = wrap_workflow(price_workflow, WorkflowWrapOptions(name="PriceFlow", retries=2))
```

The handler must declare concrete protobuf request and response annotations.
For a served or deployed flow, bind it at module scope in the module that
defines its handler so workers can import the entry point. Set name and retry
behavior on the adapter's options.

Deployment and schedule parameters are encoded as protobuf bytes with their
full message type. When calling Prefect's `run_deployment` directly, pass
`PriceFlow.serialize_parameters({"input_message": request})` as the
`parameters` argument.

[Git install](../../../docs/sdks.md#install-python-adapters-from-git) ·
[Prefect integration pattern](../../../docs/orchestrator-adapters.md#prefect)
