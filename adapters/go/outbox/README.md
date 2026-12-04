# Activity idempotency keys

Derive one key for an activity run and reuse it across retries. Pass the key
to an endpoint that supports idempotency, or use it as a unique database key.
External systems own deduplication when a process dies after a side effect
and before the activity result is persisted.

```go
key := outbox.Derive(namespace, workflowID, runID, activityID)
```

`IdempotencyKey(wf, activityID)` uses the framework's default namespace.
For records in another namespace, use `Derive`. Use the same activity ID
as the workflow record. A code deploy keeps the key stable. A new run or
activity ID creates a new key.

The format is `temporaless-` followed by 32 hex characters, the first 16
bytes of SHA-256 over `namespace|workflow_id|run_id|activity_id`. Python's
`temporaless.outbox.derive` uses the same format.

[Replay and side-effect recovery](../../../docs/hard-cases.md)
