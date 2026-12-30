// The public `RunError` enum carries variants with boxed errors and structured
// fields; clippy considers the resulting Result "large" (~128B). The error
// type IS the public surface — keeping it ergonomic avoids extra boxing on the
// happy path.
#![allow(clippy::result_large_err)]

//! Temporaless SDK for Rust.
//!
//! - [`OpenDALStore`]: canonical v2 point storage over OpenDAL `fs` and `s3`
//!   (with `_latest` monotonic workflow pointers, `_due` write-ahead timer
//!   ledgers, and runtime `if_not_exists` capability probing via
//!   [`probe_conditional_write`]).
//! - [`connectstore::ConnectStore`]: HTTP/ConnectRPC client implementing both
//!   [`Store`] and [`QueryStore`] with Bearer authentication, rustls TLS, and
//!   bounded response limits.
//! - [`connectstore::record_store_router`] & [`connectstore::record_query_router`]:
//!   reusable Axum ConnectRPC routers serving binary protobuf
//!   (`application/proto`) and canonical ProtoJSON (`application/json`).
//! - [`workflow`]: async replay runtime with [`run`], [`execute_activity`],
//!   [`sleep`], [`wait_event`], [`wait_event_with_poll`], [`send_event`],
//!   [`annotate`], single-flight create-only claims, concurrency slots, and
//!   durable retry backoffs (`TIMER_KIND_ACTIVITY_RETRY`).
//! - [`dispatch`]: bounded in-process and external-queue dispatcher.

pub mod connectstore;
pub mod dispatch;
pub mod fenced;
pub mod storage;
pub mod workflow;

#[cfg(test)]
#[path = "../proto_defaults.rs"]
mod proto_defaults;

pub mod runtime_defaults {
    //! Runtime bounds and defaults generated from protobuf Edition defaults.
    include!(concat!(env!("OUT_DIR"), "/runtime_defaults.rs"));
}

#[allow(clippy::all)]
#[allow(missing_docs)]
pub mod v1 {
    //! Generated protobuf types — `temporaless.v1.*`. Built via `build.rs`
    //! with `prost-build` + `protox` at compile time.
    include!(concat!(env!("OUT_DIR"), "/temporaless.v1.rs"));
}

pub mod reserved_names {
    //! Framework-reserved names generated from protobuf Edition defaults.
    include!(concat!(env!("OUT_DIR"), "/reserved_names.rs"));
}

pub use connectstore::{
    ConnectCode, ConnectError, ConnectStore, ConnectStoreOptions, RecordQueryService,
    RecordStoreService, RouterOptions,
};
pub use fenced::{
    DEFAULT_MAX_EXECUTION_BATCH_BYTES, MAX_EXECUTION_GENERATION, TransactionalStore,
    validate_fenced_execution_capabilities,
};
pub use storage::{
    ActivityKey, ClaimKey, DueTimer, EventKey, OpenDALStore, QueryStore, Store, StoreError,
    TimerKey, WorkflowKey, probe_conditional_write,
};
#[cfg(feature = "s3")]
pub use storage::{S3Config, build_s3_operator};
pub use workflow::{
    ActivityError, ActivityOptions, PollOptions, RetryPolicy, RunError, Workflow, WorkflowOptions,
    annotate, current, execute_activity, run, send_event, sleep, wait_event, wait_event_with_poll,
};
