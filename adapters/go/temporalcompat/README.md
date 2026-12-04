# Temporal Go adapter

Run unary protobuf handlers in a Temporal worker through the real Temporal Go
SDK. Temporal owns scheduling, retries, timers, and run history. This
repository's `go.mod` records the SDK version tested by the adapter.

```go
wrapped := temporalcompat.WrapActivity(
    temporalcompat.ActivityWrapOptions[*FetchRequest, *FetchResponse]{
        Execute: fetchPrice,
    },
)
worker.RegisterActivityWithOptions(wrapped, activity.RegisterOptions{Name: "FetchPrice"})
```

Use `WrapWorkflow` for a body that takes Temporal's `workflow.Context`.
Register it with a stable name. Use the adapter's `ExecuteActivity` and
`Sleep` inside that workflow. Activity options support Temporal's retry
policy, timeouts, task queue, and caller-supplied activity ID.

Use the native SDK directly for signals, queries, updates, and child
workflows. Keep Temporal run history separate from Temporaless records.

[Temporal adapter contract](../../../docs/temporal-adapter.md)
