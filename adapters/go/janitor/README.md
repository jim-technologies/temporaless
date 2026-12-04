# Retention sweeps

`Sweep` deletes completed runs older than the requested maximum age. Supply a
`WorkflowQueryStore` for candidates, a point `Store` for records, and a claim
store if claims live separately. Use an indexed query adapter in production.

The adapter preflights claim listing and validates every candidate snapshot
before deleting. It removes claims, activities, timers, and events before
the workflow record. After a partial failure, another sweep can resume
cleanup. Quiesce eligible runs before invoking `Sweep` to keep concurrent
writes outside the operation.

Keep canonical timers and prepared due-ledger objects through the maximum
timer horizon plus outage and recovery grace. Due-ledger compaction is a
separate quiescent operation.

[Retention and due-ledger compaction](../../../docs/scheduling.md#retention-and-ledger-compaction)
