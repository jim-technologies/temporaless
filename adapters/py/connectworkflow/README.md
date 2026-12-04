# Python ConnectRPC workflow handler

Apply `wrap_workflow_method` to a generated async unary service method.
Supply its store, generated response class, and a function that derives stable
workflow options from the caller's request. Application code owns routing,
authorization, and identity.

```python
from temporaless import Options
from temporaless_connectworkflow import WorkflowMethodWrapOptions, wrap_workflow_method

class PriceService:
    @wrap_workflow_method(WorkflowMethodWrapOptions(
        store=lambda service: service.store,
        result_type=FetchResponse,
        options_for=lambda _service, request: Options(
            workflow_id=f"prices:{request.symbol}",
            run_id=request.run_id,
        ),
    ))
    async def fetch(self, request: FetchRequest, ctx) -> FetchResponse:
        return await fetch_price(request)
```

The wrapper maps typed framework errors to ConnectRPC codes and preserves
unrecognized errors. For remote backfills, explicitly pass
`pending_error=is_pending_error` to `backfill`. The helper treats
`UNAVAILABLE`, `ALREADY_EXISTS`, and `RESOURCE_EXHAUSTED` as retryable,
so a remote `UNAVAILABLE` can also represent an infrastructure outage.

[Git install](../../../docs/sdks.md#install-python-adapters-from-git) ·
[Runnable service](../../../examples/py/quant_service.py) ·
[Deployment](../../../docs/deployment.md)
