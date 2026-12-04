# Temporaless for Python

An async workflow runtime for unary protobuf handlers. Each workflow and
activity accepts one generated protobuf request and returns one generated
protobuf response. Durable replay reads protobuf records from an OpenDAL store.

## Install from Git

```sh
pip install "temporaless @ git+https://github.com/jim-technologies/temporaless.git@COMMIT_SHA#subdirectory=core/py"
```

Use Python 3.14 or later and pin the same release tag or full commit for core
and adapters. ConnectRPC 0.13 matches the generated ASGI service and clients.
The package installs the shared Protovalidate protobuf modules from pinned
Buf wheels.

If you're upgrading from 0.12.1 or earlier, use a fresh virtual environment.
The older package layout could share ownership of generated validation files
with other installed packages.

## Run a workflow

```python
from temporaless import Options, run

result = await run(
    store,
    Options(workflow_id="prices:aapl", run_id="daily:2026-05-02"),
    request,
    FetchResponse,
    fetch_price_workflow,
)
```

Provide an async body that takes a workflow context and the request. Reinvoke
with the same IDs to replay completed results or continue pending work.
The application chooses how to dispatch wakes and make external side effects
idempotent.

[Runnable example](https://github.com/jim-technologies/temporaless/blob/main/examples/py/fetch_prices.py) ·
[SDK and adapter reference](https://github.com/jim-technologies/temporaless/blob/main/docs/sdks.md) ·
[Visual plans](https://github.com/jim-technologies/temporaless/blob/main/docs/visual-workflows.md)
