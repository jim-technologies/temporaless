# Cron scheduler

`New` takes five-field cron schedules and a dispatcher. `Tick` computes due fire
times for each schedule and dispatches that schedule's missed fires in order.
A first tick anchors an unseeded schedule at the supplied time.

- Recover with `Seed`, restore a saved `Snapshot`, or use
  `LastFireFromRuns` to read the retained latest-run pointer for each schedule.
  Use the fire time as the run's `run_order_time`.
- Advance the cursor after successful dispatch. Queue dispatchers return after
  durable acceptance. A direct dispatcher treats an expected typed pending
  result as successful when the workflow has persisted its wait.
- `Tick` serializes calls within one scheduler. Across replicas, use stable
  caller-supplied workflow and run IDs and expect at-least-once dispatch.

[Scheduling and recovery](../../../docs/scheduling.md)
