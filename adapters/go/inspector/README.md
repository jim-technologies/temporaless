# Operator record helpers

`ListWorkflowsByStatus`, `ListInFlightWorkflows`, and
`ListFailedWorkflows` read a `WorkflowQueryStore`. They buffer results.
Use the query service directly for paginated listings. `ListActivities`
reads one run from the authoritative point store.

`ResetWorkflow`, `ResetActivity`, and `ResetEvent` delete only the selected
record. Quiesce the run before using them. A workflow reset leaves the run's
activity, timer, event, and claim records in place. Follow the retry runbook
when resetting a failed activity with a paired retry timer.

[Retry runbook](../../../docs/runbook.md#1a-retry-only-failed-partitions-or-repair-a-durable-retry) ·
[Read-only console](../../../docs/console.md)
