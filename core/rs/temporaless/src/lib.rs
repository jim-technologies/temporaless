// The public `RunError` enum carries a handful of variants that include
// boxed errors from upstream crates; clippy considers the resulting Result
// "large" (~128B). The error type IS the public surface — reshaping it just
// to satisfy the lint would worsen ergonomics for callers. Allow it.
#![allow(clippy::result_large_err)]

//! Experimental Temporaless SDK for Rust.
//!
//! Use [`OpenDALStore`](storage::OpenDALStore) for canonical point records,
//! [`run`](workflow::run) and [`execute_activity`](workflow::execute_activity)
//! for async replay, and [`dispatch`] for in-process invocation.
//! The SDK uses the native `opendal` crate and shared v2 protobuf records.
//!
//! Use the Go or Python runtime for claim-aware execution, durable waits,
//! retry timers, and Connect serving. Generated messages are in [`v1`].
//! Workflow and activity messages implement `prost::Name`.

pub mod dispatch;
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

pub use storage::{
    ActivityKey, ClaimKey, EventKey, OpenDALStore, Store, StoreError, TimerKey, WorkflowKey,
};
pub use workflow::{
    ActivityError, ActivityOptions, RetryPolicy, RunError, Workflow, WorkflowOptions, annotate,
    current, execute_activity, run,
};
