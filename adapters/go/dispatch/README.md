# Asynchronous dispatch

Submit unary protobuf RPC handlers for asynchronous execution. Register each
handler with its gRPC procedure path.

```go
dispatcher := dispatch.New(dispatch.Options{
    Proto: &temporalessv1.DispatchOptions{MaxInflight: 32},
})
dispatch.Register(dispatcher, "/payments.Charges/Charge", server.Charge)

taskID, err := dispatcher.DoAsync(ctx, "/payments.Charges/Charge", request)
```

The default in-process queue is best-effort. Process exit can lose accepted
work. `MaxInflight` caps concurrent handlers and makes `DoAsync` wait for a
slot. A zero cap leaves concurrency unbounded. `Status(taskID)` reports the
local status, response, or error. Finished entries expire after `TaskTtl`,
which defaults to one hour.

Supply `Options.Queue` to send deterministic protobuf bytes with the method
and task ID to an external queue. The consumer calls `Invoke` on its own
registered dispatcher. Configure acknowledgement, retries, and dead-lettering
at the queue boundary. The producer's local status stays pending for remote
consumers. Use the broker or a separate store to track their results.

A durable workflow wait is acknowledged on a **direct** `*workflow.TimerPendingError`,
`*workflow.EventPendingError`, or `*workflow.WorkflowDependencyPendingError`.
Classify direct results with a type switch. Wrapped or joined failures and
remote status codes need their own receipt or retry policy.

Call `Shutdown(ctx)` with a deadline. It stops admission, closes an external
queue once, and drains local handlers. The drain window defaults to 15 seconds
per phase. The queue's `Close` must honor its context and unblock producers.

[Queue acknowledgement and durable workflow waits](../../../docs/scheduling.md#external-scheduler-and-queue-contract)
