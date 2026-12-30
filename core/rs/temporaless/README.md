# Temporaless for Rust

The Rust SDK reads and writes canonical v2 records over OpenDAL (`fs` and `s3`),
runs durable workflow and activity replay with claims, concurrency keys, durable
retry backoffs, sleeps, and event/poll waits, provides an HTTP/ConnectRPC
`ConnectStore` client and reusable Axum `RecordStoreService` /
`RecordQueryService` routers, and ships a distroless `temporaless-server`
binary. Install the crate from the repository's Git workspace.
[Git install](../../../README.md#install-from-git)

## Implemented Parity Surface

- **Storage (`storage::OpenDALStore`, `Store` & `QueryStore` traits)**:
  - OpenDAL `fs` and `s3` (`services-s3` + `http-transport-reqwest` rustls transport via the default `s3` feature)
  - Canonical flat v2 point records (`workflow`, `activity`, `timer`, `event`, `claim`)
  - Live `if_not_exists` capability probe (`probe_conditional_write`, `OpenDALStore::new_probed`, `OpenDALStore::with_conditional_writes`) and atomic conditional create for `try_create_claim` and `deliver_event` (`Created` / `Idempotent` / `EventConflict`)
  - Monotonic `_latest` workflow run pointer updates on `put_workflow` and verified reads via `get_latest_workflow_run`
  - Write-ahead `_due` timer ledger (`DueTimerEntry`) on `put_timer`, `get_timer`, `list_timers`, `delete_timer` (tombstone), and `due_timers` (with interrupted canonical repair)
  - Validated `delete_run`, `sweep`, and cross-run `QueryStore` filtering/ordering/pagination
- **ConnectRPC Client & Axum Handlers (`connectstore`)**:
  - `ConnectStore` HTTP/ConnectRPC client implementing both `Store` and `QueryStore` (Bearer auth, rustls TLS, configurable timeouts, bounded responses, structured `EventDeliveryErrorDetail` decoding, and trust-boundary record validation)
  - Reusable `RecordStoreService` / `RecordQueryService` Axum routers (`record_store_router`, `record_query_router`, `combined_router`, `with_bearer_auth`) serving both binary `application/proto` and canonical ProtoJSON `application/json`
- **Workflow & Dispatcher (`workflow` & `dispatch`)**:
  - Replay branches (`COMPLETED`, `FAILED`, `IN_PROGRESS`), `run_order_time` verification, claim-aware `run()` & `execute_activity()` (`claim_owner_id`, fail-closed capability checks), cluster-wide `concurrency_key`/`concurrency_limit` slot claims, durable activity retry backoffs (`durable_backoff_threshold`, `TIMER_KIND_ACTIVITY_RETRY`, timer-first repair), `Retry-After`, `annotate`, `sleep` (`TIMER_KIND_SLEEP`), `wait_event` / `wait_event_with_poll` (`TIMER_KIND_POLL`), and `send_event`
  - `dispatch::Dispatcher` for bounded fire-and-forget tasks and external `Queue` adapters
- **Server (`temporaless-server`)**:
  - Standalone distroless-compatible Axum binary (`Dockerfile --target temporaless`) serving `/healthz`, `/readyz`, and bearer-authenticated `RecordStoreService` / `RecordQueryService` (`application/proto` + `application/json`) over OpenDAL `s3` or `fs`

## Remaining Optional Adapters vs Go / Python

Use Go or Python when you require optional operator/orchestrator adapters not yet ported to Rust:

1. **Operator inspection & orchestration adapters**: `RunInspectionService`, `fan_out`/`gather_activities`, CloudEvents emission, SQLite `RecordQueryService` index, and Temporal/Prefect/Dagster adapters live in Go and Python.
2. **Additional cloud OpenDAL drivers**: `services-gcs` and `services-azblob` can be constructed externally as `opendal::Operator` and passed to `OpenDALStore::new_probed`.

See the [SDK reference](../../../docs/sdks.md) and [Cross-language replay test](tests/interop.rs).

```sh
flox activate -- make test-rs
```
