# Dagster process boundary

A Dagster job uses the generated ConnectRPC client for the application's
protobuf service. Temporaless runs the workflow in a separate service and
owns durable replay. Dagster owns its own schedules, assets, and run state.

This development fixture installs Dagster 1.13.31 in its own Python environment.
Both processes use the bindings generated from `tests/proto`. The client only
imports its application contract. An integration test runs the real Dagster
job against the separate Temporaless service and checks that two calls with the
same workflow and run IDs replay the stored response and execute one side effect.

```sh
flox activate -- uv sync --project adapters/py/dagstercompat --locked
flox activate -- uv run --project adapters/py/dagstercompat \
  pytest adapters/py/dagstercompat/tests
```

Regenerate the shared application fixture after schema edits.

```sh
flox activate -- buf generate --template adapters/py/dagstercompat/buf.gen.yaml
```
