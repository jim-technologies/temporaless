# Due timer scanner

`DueTimers(ctx, store, now, namespace)` returns due timers and the
corresponding in-progress workflow records. It delegates to `Store.DueTimers`,
including when the store is a remote ConnectRPC client. The bucket store
serves this operation from the prepared due ledger.

Route the wake to the application trigger using the stored workflow and run
IDs. Expect duplicate wakes until replay persists a later boundary or the
workflow reaches a terminal state. Sleep, activity retries, and opt-in polls
use this ledger. Application event delivery can also trigger replay directly.

A scan may repair a prepared timer's canonical record before a later scan
returns it. Use the read-only inspection service for visibility. Preserve
canonical timers and prepared ledger objects through the configured wake and
outage horizon.

[Scheduling and due ledger](../../../docs/scheduling.md)
