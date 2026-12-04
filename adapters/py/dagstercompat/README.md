# Dagster process-boundary fixture

The integration test runs a real Dagster job in a separate Python environment.
Dagster imports the application's generated ConnectRPC client and owns its
schedules, assets, and run state. The service process owns Temporaless replay.
Two invocations with the same run IDs return the same response after one
execution of the workflow's side effect.

```sh
flox activate -- uv run --locked --project adapters/py/dagstercompat \
  pytest adapters/py/dagstercompat/tests
```

Edit the fixture contract under `tests/proto`. Use
`flox activate -- make generate` to regenerate bindings. This directory is
part of the repository test suite.

[Dagster integration pattern](../../../docs/orchestrator-adapters.md#dagster)
