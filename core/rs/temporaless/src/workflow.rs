//! Workflow and activity runtime for the Rust SDK.
//!
//! Mirrors the Go (`core/go/workflow`) and Python (`core/py/src/temporaless/
//! workflow.py`) runtimes — same replay semantics, same record shapes,
//! same proto-descriptor-derived `workflow_type` / `activity_type` strings
//! (via `prost::Name::full_name()`), same claim coordination, concurrency
//! slots, durable activity retry backoffs (`TIMER_KIND_ACTIVITY_RETRY`),
//! durable sleeps (`TIMER_KIND_SLEEP`), and event/poll waits (`TIMER_KIND_POLL`).
//!
//! Works uniformly against any [`Store`] implementation ([`crate::OpenDALStore`],
//! [`crate::connectstore::ConnectStore`], or custom scoped stores).

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use prost::{Message, Name};
use thiserror::Error;

use crate::fenced::{
    sha256, validate_acquire_response, validate_apply_mutations_response,
    validate_fenced_execution_capabilities, validate_fenced_options, validate_release_response,
    validate_renew_response,
};
use crate::storage::{
    ActivityKey, ClaimKey, DueTimer, EventKey, Store, StoreError, TimerKey, WorkflowKey,
    activity_key_from_proto, duration_from_proto, event_key_from_proto, normalized_namespace,
    proto_duration, proto_timestamp, system_time_from_proto, timer_key_from_proto,
    validate_component, workflow_key_from_proto,
};
use crate::{reserved_names, runtime_defaults, v1};

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

/// One workflow execution's identity, coordination, and replay options.
#[derive(Debug, Clone)]
pub struct WorkflowOptions {
    pub workflow_id: String,
    pub run_id: String,
    /// Caller-supplied coordination owner ID. When non-empty, opts the run into
    /// create-only single-flight workflow and activity claims.
    pub claim_owner_id: Option<String>,
    /// Optional cluster-wide concurrency cap key. Requires `claim_owner_id` and
    /// `concurrency_limit > 0`.
    pub concurrency_key: Option<String>,
    /// Maximum concurrent in-flight invocations sharing `concurrency_key`.
    pub concurrency_limit: u32,
    /// Optional caller-supplied logical ordering time for `_latest` pointer comparison.
    pub run_order_time: Option<SystemTime>,
    /// Optional atomic fenced-execution options. Requires a store advertising
    /// `FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS` and cannot be combined
    /// with create-only claims or concurrency slots.
    pub fenced_execution: Option<v1::FencedExecutionOptions>,
}

impl WorkflowOptions {
    pub fn new(workflow_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            claim_owner_id: None,
            concurrency_key: None,
            concurrency_limit: 0,
            run_order_time: None,
            fenced_execution: None,
        }
    }

    pub fn with_fenced_execution(mut self, options: v1::FencedExecutionOptions) -> Self {
        self.fenced_execution = Some(options);
        self
    }

    pub fn with_claim_owner(mut self, owner_id: impl Into<String>) -> Self {
        self.claim_owner_id = Some(owner_id.into());
        self
    }

    pub fn with_concurrency(mut self, key: impl Into<String>, limit: u32) -> Self {
        self.concurrency_key = Some(key.into());
        self.concurrency_limit = limit;
        self
    }

    pub fn with_run_order_time(mut self, order_time: SystemTime) -> Self {
        self.run_order_time = Some(order_time);
        self
    }

    /// Construct [`WorkflowOptions`] from a protobuf [`v1::WorkflowOptions`].
    pub fn from_proto(proto: &v1::WorkflowOptions) -> Result<Self, RunError> {
        let run_order_time = match proto.run_order_time.as_ref() {
            Some(ts) => Some(
                system_time_from_proto("run_order_time", ts)
                    .map_err(|err| RunError::InvalidOptions(err.to_string()))?,
            ),
            None => None,
        };
        Ok(Self {
            workflow_id: proto.workflow_id.clone(),
            run_id: proto.run_id.clone(),
            claim_owner_id: if proto.claim_owner_id.is_empty() {
                None
            } else {
                Some(proto.claim_owner_id.clone())
            },
            concurrency_key: if proto.concurrency_key.is_empty() {
                None
            } else {
                Some(proto.concurrency_key.clone())
            },
            concurrency_limit: proto.concurrency_limit,
            run_order_time,
            fenced_execution: proto.fenced_execution.clone(),
        })
    }
}

/// One activity invocation's identity and retry behavior.
#[derive(Debug, Clone)]
pub struct ActivityOptions {
    pub activity_id: String,
    pub retry_policy: Option<RetryPolicy>,
    /// Caller-supplied durable timer ID used when a retry backoff meets or
    /// exceeds [`RetryPolicy::durable_backoff_threshold`].
    pub retry_timer_id: Option<String>,
}

impl ActivityOptions {
    pub fn new(activity_id: impl Into<String>) -> Self {
        Self {
            activity_id: activity_id.into(),
            retry_policy: None,
            retry_timer_id: None,
        }
    }

    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }

    pub fn with_retry_timer_id(mut self, timer_id: impl Into<String>) -> Self {
        self.retry_timer_id = Some(timer_id.into());
        self
    }
}

/// Retry behavior for a single activity. Matches `temporaless.v1.RetryPolicy`.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub maximum_attempts: u32,
    pub initial_interval: Duration,
    pub backoff_coefficient: f64,
    pub maximum_interval: Duration,
    pub non_retryable_error_codes: Vec<String>,
    /// When positive and the next retry wait is at least this long, persist a
    /// `TIMER_KIND_ACTIVITY_RETRY` wake and return [`RunError::TimerPending`]
    /// instead of sleeping in-process.
    pub durable_backoff_threshold: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::single_attempt()
    }
}

impl RetryPolicy {
    /// Single-attempt policy (no retries).
    pub fn single_attempt() -> Self {
        Self {
            maximum_attempts: 1,
            initial_interval: Duration::ZERO,
            backoff_coefficient: 1.0,
            maximum_interval: Duration::ZERO,
            non_retryable_error_codes: Vec::new(),
            durable_backoff_threshold: Duration::ZERO,
        }
    }

    /// Standard durable-retry default (3 attempts, 1s initial, 2x backoff, 30s
    /// max interval, 30s durable threshold).
    pub fn default_durable() -> Self {
        Self {
            maximum_attempts: 3,
            initial_interval: Duration::from_secs(1),
            backoff_coefficient: 2.0,
            maximum_interval: Duration::from_secs(30),
            non_retryable_error_codes: Vec::new(),
            durable_backoff_threshold: Duration::from_secs(30),
        }
    }

    pub fn with_durable_backoff_threshold(mut self, threshold: Duration) -> Self {
        self.durable_backoff_threshold = threshold;
        self
    }
}

/// Durable polling wake options for [`wait_event_with_poll`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollOptions {
    pub timer_id: String,
    pub interval: Duration,
}

impl PollOptions {
    pub fn new(timer_id: impl Into<String>, interval: Duration) -> Self {
        Self {
            timer_id: timer_id.into(),
            interval,
        }
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// What an activity body returns on failure. Matches `ActivityFailure` on
/// the wire: a stable `code`, a human-readable `message`, and an optional
/// `retry_after` (vendor-supplied minimum wait).
#[derive(Debug, Clone, Error)]
#[error("activity error [{code}]: {message}")]
pub struct ActivityError {
    pub code: String,
    pub message: String,
    pub retry_after: Option<Duration>,
}

impl ActivityError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retry_after: None,
        }
    }

    /// Attach a vendor-supplied minimum wait (for example an HTTP `Retry-After`
    /// header). The retry planner uses `max(computed_interval, retry_after)`.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.retry_after = Some(retry_after);
        self
    }
}

/// Top-level error type for the workflow runtime.
#[derive(Debug, Error)]
pub enum RunError {
    #[error("fenced execution is not implemented")]
    FencedExecutionUnsupported,
    #[error("fenced execution for {workflow_id:?}/{run_id:?} is busy: {message}")]
    ExecutionBusy {
        workflow_id: String,
        run_id: String,
        message: String,
    },
    #[error("execution authority lost or fenced: {0}")]
    ExecutionFence(String),
    #[error("execution operation conflict: {0}")]
    OperationConflict(String),
    #[error("invalid workflow/activity options: {0}")]
    InvalidOptions(String),
    #[error("storage: {0}")]
    Storage(StoreError),
    #[error("encode proto: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("decode proto: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("workflow conflict: {0}")]
    WorkflowConflict(String),
    #[error("activity conflict: {0}")]
    ActivityConflict(String),
    #[error("activity failed: {0}")]
    Activity(#[from] ActivityError),
    #[error("timer {timer_id:?} is pending until {wake_at:?}")]
    TimerPending {
        timer_id: String,
        wake_at: SystemTime,
    },
    #[error("event {event_id:?} is pending")]
    EventPending {
        event_id: String,
        wake_at: Option<SystemTime>,
    },
    #[error("timer conflict: {0}")]
    TimerConflict(String),
    #[error("event conflict: {0}")]
    EventConflict(String),
    #[error("claim {claim_id:?} is busy")]
    ClaimBusy {
        claim_id: String,
        owner_id: Option<String>,
        lease_expires_at: Option<SystemTime>,
    },
    #[error("claim capability {capability:?} does not support {option}")]
    ClaimCapabilityUnsupported {
        capability: v1::ClaimCapability,
        option: String,
    },
    #[error("failed to release {resource}: {source}")]
    ClaimReleaseFailed {
        resource: String,
        #[source]
        source: Box<StoreError>,
    },
    #[error("concurrency cap {key:?} at limit {limit}")]
    ConcurrencyBusy { key: String, limit: u32 },
    #[error("workflow result was missing on a completed record")]
    MissingResult,
}

impl From<StoreError> for RunError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::ExecutionBusy(message) => Self::ExecutionBusy {
                workflow_id: String::new(),
                run_id: String::new(),
                message,
            },
            StoreError::OperationConflict(msg) => Self::OperationConflict(msg),
            StoreError::ExecutionFence(msg)
            | StoreError::StoreIncarnationMismatch(msg)
            | StoreError::FencedRunProtected(msg)
            | StoreError::TerminalImmutable(msg)
            | StoreError::GenerationExhausted(msg)
            | StoreError::RunRetired(msg) => Self::ExecutionFence(msg),
            other => Self::Storage(other),
        }
    }
}

impl RunError {
    /// Whether this error leaves the parent workflow `IN_PROGRESS` for a later
    /// wake or retry instead of recording a terminal `FAILED` outcome.
    pub fn is_continuation(&self) -> bool {
        matches!(
            self,
            Self::TimerPending { .. }
                | Self::EventPending { .. }
                | Self::ClaimBusy { .. }
                | Self::ClaimReleaseFailed { .. }
                | Self::ConcurrencyBusy { .. }
                | Self::ExecutionBusy { .. }
                | Self::ExecutionFence(_)
                | Self::OperationConflict(_)
                | Self::Storage(_)
        )
    }

    pub fn is_fenced_coordination(&self) -> bool {
        matches!(self, Self::ExecutionFence(_) | Self::OperationConflict(_))
    }

    /// Return the scheduled wake timestamp for timer or polled-event pending errors.
    pub fn wake_at(&self) -> Option<SystemTime> {
        match self {
            Self::TimerPending { wake_at, .. } => Some(*wake_at),
            Self::EventPending { wake_at, .. } => *wake_at,
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Workflow context
// ---------------------------------------------------------------------------

/// In-flight workflow context handed to the workflow body.
#[derive(Clone)]
pub struct Workflow {
    pub(crate) store: Arc<dyn Store>,
    pub(crate) workflow_id: String,
    pub(crate) run_id: String,
    pub(crate) claim_owner_id: Option<String>,
    pub(crate) claim_capability: Option<v1::ClaimCapability>,
    pub(crate) fenced_session: Option<Arc<FencedSession>>,
    pub(crate) annotations: Arc<Mutex<HashMap<String, String>>>,
    pub(crate) due_wake_timer_ids: Arc<Mutex<Vec<String>>>,
}

impl Workflow {
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }
}

tokio::task_local! {
    static CURRENT: Workflow;
}

/// Return the in-flight [`Workflow`] for the current task. Panics if called
/// outside a [`run`] scope.
pub fn current() -> Workflow {
    CURRENT.with(|w| w.clone())
}

/// Attach a key/value annotation to the in-flight record (activity if called
/// inside [`execute_activity`], workflow otherwise). Survives replay.
pub fn annotate(key: impl Into<String>, value: impl Into<String>) {
    if let Ok(w) = CURRENT.try_with(|w| w.annotations.clone())
        && let Ok(mut map) = w.lock()
    {
        map.insert(key.into(), value.into());
    }
}

/// Deliver a create-once external event payload to `key` via [`Store::deliver_event`].
pub async fn send_event<Ev: Message + Name>(
    store: &dyn Store,
    key: &EventKey,
    payload: &Ev,
) -> Result<v1::EventDeliveryDisposition, StoreError> {
    key.validate()?;
    let record = v1::EventRecord {
        schema_version: v1::RecordSchemaVersion::Event as i32,
        key: Some(key.to_proto()),
        payload: Some(prost_types::Any {
            type_url: format!("type.googleapis.com/{}", Ev::full_name()),
            value: payload.encode_to_vec(),
        }),
        received_at: Some(proto_timestamp(SystemTime::now())),
    };
    store.deliver_event(&record).await
}

// ---------------------------------------------------------------------------
// Workflow entry point
// ---------------------------------------------------------------------------

struct NormalizedWorkflowOptions {
    workflow_id: String,
    run_id: String,
    claim_owner_id: Option<String>,
    concurrency_key: Option<String>,
    concurrency_limit: u32,
    run_order_time: Option<prost_types::Timestamp>,
    fenced_execution: Option<(v1::FencedExecutionOptions, Duration)>,
}

fn normalize_workflow_options(
    options: WorkflowOptions,
) -> Result<NormalizedWorkflowOptions, RunError> {
    let fenced_execution = match options.fenced_execution {
        Some(fenced) => {
            if options
                .claim_owner_id
                .as_deref()
                .is_some_and(|v| !v.is_empty())
                || options
                    .concurrency_key
                    .as_deref()
                    .is_some_and(|v| !v.is_empty())
                || options.concurrency_limit > 0
            {
                return Err(RunError::InvalidOptions(
                    "fenced execution cannot use create-only claims or concurrency slots".into(),
                ));
            }
            let lease_dur = validate_fenced_options(&fenced)
                .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
            Some((fenced, lease_dur))
        }
        None => None,
    };
    validate_component("workflow_id", &options.workflow_id, true)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    validate_component("run_id", &options.run_id, false)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;

    let claim_owner_id = options.claim_owner_id.filter(|v| !v.is_empty());
    if let Some(owner) = claim_owner_id.as_deref() {
        validate_component("claim_owner_id", owner, false)
            .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    }

    let concurrency_key = options.concurrency_key.filter(|v| !v.is_empty());
    if let Some(key) = concurrency_key.as_deref() {
        validate_component("concurrency_key", key, false)
            .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    }

    match (&concurrency_key, options.concurrency_limit) {
        (None, 0) => {}
        (Some(_), limit) if limit > 0 => {
            if limit > runtime_defaults::MAXIMUM_CONCURRENCY_SLOTS {
                return Err(RunError::InvalidOptions(format!(
                    "concurrency_limit must be <= {}",
                    runtime_defaults::MAXIMUM_CONCURRENCY_SLOTS
                )));
            }
            if claim_owner_id.is_none() {
                return Err(RunError::InvalidOptions(
                    "claim_owner_id must be set when concurrency_key is set".into(),
                ));
            }
        }
        _ => {
            return Err(RunError::InvalidOptions(
                "concurrency_key and concurrency_limit must both be set or both empty".into(),
            ));
        }
    }

    let run_order_time = options.run_order_time.map(proto_timestamp);
    Ok(NormalizedWorkflowOptions {
        workflow_id: options.workflow_id,
        run_id: options.run_id,
        claim_owner_id,
        concurrency_key,
        concurrency_limit: options.concurrency_limit,
        run_order_time,
        fenced_execution,
    })
}

// ---------------------------------------------------------------------------
// Fenced execution session & store wrapper
// ---------------------------------------------------------------------------

fn fenced_operation_id(prefix: &str, acquisition_id: &str, generation: u64, seq: u64) -> String {
    let raw = if generation == 0 {
        format!("{prefix}:{acquisition_id}")
    } else if seq == 0 {
        format!("{prefix}:{acquisition_id}:g{generation}")
    } else {
        format!("{prefix}:{acquisition_id}:g{generation}:{seq}")
    };
    if raw.len() <= 256 {
        return raw;
    }
    let digest = sha256(acquisition_id.as_bytes());
    let short_id: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
    if generation == 0 {
        format!("{prefix}:{short_id}")
    } else if seq == 0 {
        format!("{prefix}:{short_id}:g{generation}")
    } else {
        format!("{prefix}:{short_id}:g{generation}:{seq}")
    }
}

fn heartbeat_interval(lease_duration: Duration) -> Duration {
    let third = lease_duration / 3;
    if third >= Duration::from_millis(1) {
        third
    } else {
        (lease_duration / 2).max(Duration::from_millis(1))
    }
}

#[derive(Debug, Clone)]
enum LostReason {
    Fence(String),
    Conflict(String),
}

impl LostReason {
    fn from_store_error(err: &StoreError) -> Self {
        match err {
            StoreError::OperationConflict(m) => Self::Conflict(m.clone()),
            other => Self::Fence(other.to_string()),
        }
    }

    fn into_run_error(self) -> RunError {
        match self {
            Self::Fence(m) => RunError::ExecutionFence(m),
            Self::Conflict(m) => RunError::OperationConflict(m),
        }
    }
}

pub(crate) struct FencedSession {
    raw_store: Arc<dyn Store>,
    run: WorkflowKey,
    token: v1::ExecutionToken,
    lease_duration: Duration,
    op_seq: AtomicU64,
    lost: Mutex<Option<LostReason>>,
    lost_notify: tokio::sync::Notify,
    stop_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    renew_handle: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl FencedSession {
    fn start(
        raw_store: Arc<dyn Store>,
        run: WorkflowKey,
        lease: v1::ExecutionLease,
        lease_duration: Duration,
    ) -> Arc<Self> {
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel();
        let session = Arc::new(Self {
            raw_store,
            run,
            token: lease.token.expect("validated lease has token"),
            lease_duration,
            op_seq: AtomicU64::new(0),
            lost: Mutex::new(None),
            lost_notify: tokio::sync::Notify::new(),
            stop_tx: Mutex::new(Some(stop_tx)),
            renew_handle: tokio::sync::Mutex::new(None),
        });
        let bg = Arc::clone(&session);
        let handle = tokio::spawn(async move {
            let base_interval = heartbeat_interval(bg.lease_duration);
            let mut interval = base_interval;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => return,
                    _ = tokio::time::sleep(interval) => {}
                }
                if bg.lost_reason().is_some() {
                    return;
                }
                let req = v1::RenewExecutionRequest {
                    token: Some(bg.token.clone()),
                    lease_duration: Some(proto_duration(bg.lease_duration)),
                    operation_id: bg.next_op_id("ren"),
                };
                match bg.raw_store.renew_execution(&req).await {
                    Ok(resp) => {
                        if let Err(err) = validate_renew_response(&req, &resp) {
                            bg.mark_lost(&err);
                            return;
                        }
                        interval = base_interval;
                    }
                    Err(err) => {
                        if err.is_fenced_coordination() {
                            bg.mark_lost(&err);
                            return;
                        }
                        interval = (interval / 2).max(Duration::from_millis(1));
                    }
                }
            }
        });
        if let Ok(mut guard) = session.renew_handle.try_lock() {
            *guard = Some(handle);
        }
        session
    }

    fn next_op_id(&self, prefix: &str) -> String {
        let seq = self.op_seq.fetch_add(1, Ordering::Relaxed) + 1;
        fenced_operation_id(
            prefix,
            &self.token.acquisition_id,
            self.token.generation,
            seq,
        )
    }

    fn mark_lost(&self, err: &StoreError) {
        let mut guard = self.lost.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some(LostReason::from_store_error(err));
        }
        drop(guard);
        self.lost_notify.notify_waiters();
    }

    fn lost_reason(&self) -> Option<LostReason> {
        self.lost.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn lost_error(&self) -> Option<RunError> {
        self.lost_reason().map(LostReason::into_run_error)
    }

    async fn wait_lost(&self) -> RunError {
        loop {
            let notified = self.lost_notify.notified();
            if let Some(err) = self.lost_error() {
                return err;
            }
            notified.await;
        }
    }

    async fn apply_mutations(
        &self,
        mutations: Vec<v1::ExecutionMutation>,
    ) -> Result<v1::ExecutionMutationResults, StoreError> {
        if let Some(reason) = self.lost_reason() {
            return Err(match reason {
                LostReason::Conflict(m) => StoreError::OperationConflict(m),
                LostReason::Fence(m) => StoreError::ExecutionFence(m),
            });
        }
        let req = v1::ApplyExecutionMutationsRequest {
            token: Some(self.token.clone()),
            operation_id: self.next_op_id("mut"),
            mutations,
        };
        match self.raw_store.apply_execution_mutations(&req).await {
            Ok(resp) => {
                validate_apply_mutations_response(&req, &resp)?;
                match resp.receipt.and_then(|r| r.result) {
                    Some(v1::execution_operation_receipt::Result::Applied(applied)) => Ok(applied),
                    _ => Err(StoreError::CorruptRecord(
                        "apply receipt missing applied results".into(),
                    )),
                }
            }
            Err(err) => {
                if err.is_fenced_coordination() {
                    self.mark_lost(&err);
                }
                Err(err)
            }
        }
    }

    async fn stop_and_release(&self, terminal_committed: bool) -> Result<(), RunError> {
        if let Some(tx) = self
            .stop_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(());
        }
        if let Some(handle) = self.renew_handle.lock().await.take() {
            let _ = handle.await;
        }
        if self.lost_reason().is_some() {
            return Ok(());
        }
        let req = v1::ReleaseExecutionRequest {
            token: Some(self.token.clone()),
            operation_id: fenced_operation_id(
                "rel",
                &self.token.acquisition_id,
                self.token.generation,
                0,
            ),
        };
        match self.raw_store.release_execution(&req).await {
            Ok(resp) => {
                validate_release_response(&req, &resp)?;
                Ok(())
            }
            Err(err) => {
                if err.is_fenced_coordination() {
                    self.mark_lost(&err);
                    if terminal_committed {
                        return Ok(());
                    }
                }
                Err(RunError::from(err))
            }
        }
    }
}

struct FencedSessionStore {
    session: Arc<FencedSession>,
}

impl FencedSessionStore {
    fn new(session: Arc<FencedSession>) -> Self {
        Self { session }
    }

    fn ensure_in_scope(&self, ns: &str, wf_id: &str, run_id: &str) -> Result<(), StoreError> {
        if normalized_namespace(ns) != normalized_namespace(&self.session.run.namespace)
            || wf_id != self.session.run.workflow_id
            || run_id != self.session.run.run_id
        {
            return Err(StoreError::ExecutionFence(format!(
                "fenced session for {}/{} cannot mutate {wf_id}/{run_id}",
                self.session.run.workflow_id, self.session.run.run_id
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Store for FencedSessionStore {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        self.session.raw_store.get_store_capabilities().await
    }

    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        self.session.raw_store.get_workflow(key).await
    }

    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        let key = workflow_key_from_proto(
            record
                .key
                .as_ref()
                .ok_or_else(|| StoreError::InvalidKey("workflow key is required".into()))?,
        );
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let _ = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    record.clone(),
                )),
            }])
            .await?;
        Ok(())
    }

    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        self.session
            .raw_store
            .get_latest_workflow_run(namespace, workflow_id)
            .await
    }

    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError> {
        self.session
            .raw_store
            .list_workflows(namespace, workflow_id, status)
            .await
    }

    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let res = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::DeleteWorkflow(
                    key.to_proto(),
                )),
            }])
            .await?;
        Ok(res.results.first().is_some_and(|r| r.existed))
    }

    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        Err(StoreError::FencedRunProtected(format!(
            "tokenless delete_run is refused inside fenced session for {}/{}",
            key.workflow_id, key.run_id
        )))
    }

    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        self.session.raw_store.get_activity(key).await
    }

    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        let key = activity_key_from_proto(
            record
                .key
                .as_ref()
                .ok_or_else(|| StoreError::InvalidKey("activity key is required".into()))?,
        );
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let _ = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutActivity(
                    record.clone(),
                )),
            }])
            .await?;
        Ok(())
    }

    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        self.session.raw_store.list_activities(key).await
    }

    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let res = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::DeleteActivity(
                    key.to_proto(),
                )),
            }])
            .await?;
        Ok(res.results.first().is_some_and(|r| r.existed))
    }

    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        self.session.raw_store.get_timer(key).await
    }

    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        let key = timer_key_from_proto(
            record
                .key
                .as_ref()
                .ok_or_else(|| StoreError::InvalidKey("timer key is required".into()))?,
        );
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let _ = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutTimer(record.clone())),
            }])
            .await?;
        Ok(())
    }

    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        self.session.raw_store.list_timers(key, status).await
    }

    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let res = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::DeleteTimer(
                    key.to_proto(),
                )),
            }])
            .await?;
        Ok(res.results.first().is_some_and(|r| r.existed))
    }

    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        self.session.raw_store.get_event(key).await
    }

    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        let key = event_key_from_proto(
            record
                .key
                .as_ref()
                .ok_or_else(|| StoreError::InvalidKey("event key is required".into()))?,
        );
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let _ = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutEvent(record.clone())),
            }])
            .await?;
        Ok(())
    }

    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        self.session.raw_store.deliver_event(record).await
    }

    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        self.session.raw_store.list_events(key).await
    }

    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        self.ensure_in_scope(&key.namespace, &key.workflow_id, &key.run_id)?;
        let res = self
            .session
            .apply_mutations(vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::DeleteEvent(
                    key.to_proto(),
                )),
            }])
            .await?;
        Ok(res.results.first().is_some_and(|r| r.existed))
    }

    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        self.session.raw_store.get_claim(key).await
    }

    async fn try_create_claim(&self, _record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        Err(StoreError::FencedRunProtected(
            "create-only claims cannot be used inside a fenced execution session".into(),
        ))
    }

    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        self.session.raw_store.list_claims(key).await
    }

    async fn delete_claim(&self, _key: &ClaimKey) -> Result<bool, StoreError> {
        Err(StoreError::FencedRunProtected(
            "create-only claims cannot be used inside a fenced execution session".into(),
        ))
    }

    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        self.session.raw_store.sweep(namespace, now, max_age).await
    }

    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        self.session.raw_store.due_timers(namespace, now).await
    }
}

fn default_claim_lease_duration() -> Duration {
    Duration::from_secs(u64::from(runtime_defaults::CLAIM_LEASE_DURATION_SECONDS))
}

fn inspect_workflow_record<Resp: Message + Name + Default>(
    record: Option<&v1::WorkflowRecord>,
    workflow_type: &str,
    run_order_time: Option<prost_types::Timestamp>,
) -> Result<(Option<Resp>, Option<prost_types::Timestamp>), RunError> {
    let Some(record) = record else {
        return Ok((None, None));
    };
    match v1::WorkflowStatus::try_from(record.status) {
        Ok(v1::WorkflowStatus::Completed) => {
            assert_workflow_identity(record, workflow_type, run_order_time)?;
            Ok((Some(decode_workflow_result::<Resp>(record)?), None))
        }
        Ok(v1::WorkflowStatus::Failed) => {
            assert_workflow_identity(record, workflow_type, run_order_time)?;
            let failure = record.failure.as_ref().ok_or_else(|| {
                RunError::WorkflowConflict("stored FAILED workflow has no failure".into())
            })?;
            Err(RunError::Activity(ActivityError::new(
                failure.code.clone(),
                failure.message.clone(),
            )))
        }
        Ok(v1::WorkflowStatus::InProgress) => {
            assert_workflow_identity(record, workflow_type, run_order_time)?;
            Ok((None, record.created_at))
        }
        _ => Err(RunError::WorkflowConflict(format!(
            "stored workflow has unknown status {}",
            record.status
        ))),
    }
}

async fn check_claim_capability(
    store: &dyn Store,
    option: &str,
) -> Result<v1::ClaimCapability, RunError> {
    let caps = store.get_store_capabilities().await?;
    let cap = v1::ClaimCapability::try_from(caps.claim_capability)
        .unwrap_or(v1::ClaimCapability::NoClaims);
    if cap != v1::ClaimCapability::CreateOnlyClaims {
        return Err(RunError::ClaimCapabilityUnsupported {
            capability: cap,
            option: option.to_string(),
        });
    }
    Ok(cap)
}

async fn acquire_concurrency_slot(
    store: &dyn Store,
    concurrency_key: &str,
    limit: u32,
    owner_id: &str,
) -> Result<Option<String>, RunError> {
    let lease = default_claim_lease_duration();
    for i in 0..limit {
        let slot_id = format!("{}{i}", reserved_names::CONCURRENCY_SLOT_ID_PREFIX);
        let slot_key = ClaimKey::new(
            reserved_names::CONCURRENCY_WORKFLOW_ID,
            concurrency_key,
            &slot_id,
        );
        let now = SystemTime::now();
        let created_at = proto_timestamp(now);
        let expires_at = proto_timestamp(now + lease);
        let claim = v1::ClaimRecord {
            schema_version: v1::RecordSchemaVersion::Claim as i32,
            key: Some(slot_key.to_proto()),
            owner_id: owner_id.to_string(),
            resource_type: v1::ClaimResourceType::ConcurrencyKey as i32,
            resource_id: concurrency_key.to_string(),
            lease_expires_at: Some(expires_at),
            created_at: Some(created_at),
            heartbeat_at: Some(created_at),
        };
        if store.try_create_claim(&claim).await? {
            return Ok(Some(slot_id));
        }
    }
    Ok(None)
}

async fn release_invocation_claims(
    store: &dyn Store,
    concurrency_key: Option<&str>,
    acquired_slot_id: Option<&str>,
    workflow_claim_key: Option<&ClaimKey>,
) -> Result<(), RunError> {
    let mut first_error: Option<RunError> = None;
    if let (Some(conc_key), Some(slot_id)) = (concurrency_key, acquired_slot_id) {
        let slot_key = ClaimKey::new(reserved_names::CONCURRENCY_WORKFLOW_ID, conc_key, slot_id);
        if let Err(err) = store.delete_claim(&slot_key).await {
            first_error = Some(RunError::ClaimReleaseFailed {
                resource: "concurrency slot".into(),
                source: Box::new(err),
            });
        }
    }
    if let Some(claim_key) = workflow_claim_key
        && let Err(err) = store.delete_claim(claim_key).await
        && first_error.is_none()
    {
        first_error = Some(RunError::ClaimReleaseFailed {
            resource: "workflow execution claim".into(),
            source: Box::new(err),
        });
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Run a workflow body against any [`Store`].
///
/// Supports terminal replay (`COMPLETED` / `FAILED`), `IN_PROGRESS` resume,
/// single-flight create-only workflow and activity claims (`claim_owner_id`),
/// cluster-wide concurrency slot caps (`concurrency_key` + `concurrency_limit`),
/// monotonic `_latest` pointer ordering (`run_order_time`), durable sleeps,
/// durable activity retry backoffs, and event/poll waits.
pub async fn run<Req, Resp, F, Fut>(
    store: Arc<dyn Store>,
    options: WorkflowOptions,
    input: Req,
    execute: F,
) -> Result<Resp, RunError>
where
    Req: Message + Name + Default,
    Resp: Message + Name + Default,
    F: FnOnce(Workflow, Req) -> Fut,
    Fut: Future<Output = Result<Resp, RunError>>,
{
    let fenced_incarnation = if options.fenced_execution.is_some() {
        let caps = store.get_store_capabilities().await?;
        let (cap, incarnation) = validate_fenced_execution_capabilities(&caps)
            .map_err(|_| RunError::FencedExecutionUnsupported)?;
        if cap != v1::FencedExecutionCapability::AtomicRunMutations {
            return Err(RunError::FencedExecutionUnsupported);
        }
        Some(incarnation)
    } else {
        None
    };

    let opts = normalize_workflow_options(options)?;
    let key = WorkflowKey::new(&opts.workflow_id, &opts.run_id);
    let workflow_type = message_pair_type::<Req, Resp>("workflow");

    // Read terminal state before acquiring any claim or lease so COMPLETED / FAILED
    // runs remain pure read-only replay.
    let mut existing = store.get_workflow(&key).await?;
    let (replayed, mut created_at) =
        inspect_workflow_record::<Resp>(existing.as_ref(), &workflow_type, opts.run_order_time)?;
    if let Some(resp) = replayed {
        return Ok(resp);
    }

    let claim_option = if opts.concurrency_key.is_some() {
        Some("concurrency_key")
    } else if opts.claim_owner_id.is_some() {
        Some("claim_owner_id")
    } else {
        None
    };
    let claim_capability = match claim_option {
        Some(opt) => Some(check_claim_capability(store.as_ref(), opt).await?),
        None => None,
    };

    let mut held_workflow_claim: Option<ClaimKey> = None;
    let mut acquired_slot_id: Option<String> = None;
    let mut active_fenced_session: Option<Arc<FencedSession>> = None;
    let mut terminal_committed = false;

    let outcome = async {
        let exec_store: Arc<dyn Store> =
            if let Some((ref fenced_opts, lease_dur)) = opts.fenced_execution {
                let store_incarnation = fenced_incarnation.expect("validated above");
                let acq_req = v1::AcquireExecutionRequest {
                    key: Some(key.to_proto()),
                    options: Some(fenced_opts.clone()),
                    operation_id: fenced_operation_id("acq", &fenced_opts.acquisition_id, 0, 0),
                    store_incarnation,
                };
                let acq_resp = match store.acquire_execution(&acq_req).await {
                    Ok(resp) => resp,
                    Err(StoreError::ExecutionBusy(message)) => {
                        let fresh = store.get_workflow(&key).await?;
                        let (fresh_replay, _) = inspect_workflow_record::<Resp>(
                            fresh.as_ref(),
                            &workflow_type,
                            opts.run_order_time,
                        )?;
                        if let Some(resp) = fresh_replay {
                            return Ok(resp);
                        }
                        return Err(RunError::ExecutionBusy {
                            workflow_id: opts.workflow_id.clone(),
                            run_id: opts.run_id.clone(),
                            message,
                        });
                    }
                    Err(err) => return Err(RunError::from(err)),
                };
                validate_acquire_response(&acq_req, &acq_resp)?;
                let lease = match acq_resp.receipt.and_then(|r| r.result) {
                    Some(v1::execution_operation_receipt::Result::Acquired(lease)) => lease,
                    _ => {
                        return Err(RunError::Storage(StoreError::CorruptRecord(
                            "acquire response missing acquired lease".into(),
                        )));
                    }
                };
                let session = FencedSession::start(store.clone(), key.clone(), lease, lease_dur);
                active_fenced_session = Some(session.clone());

                existing = store.get_workflow(&key).await?;
                let (fresh_replay, fresh_created) = inspect_workflow_record::<Resp>(
                    existing.as_ref(),
                    &workflow_type,
                    opts.run_order_time,
                )?;
                if let Some(resp) = fresh_replay {
                    return Ok(resp);
                }
                created_at = fresh_created;
                Arc::new(FencedSessionStore::new(session))
            } else {
                store.clone()
            };

        // Acquire workflow execution claim first so duplicate invocations do
        // not consume cluster-wide concurrency slots.
        if let Some(owner_id) = opts.claim_owner_id.as_deref() {
            let claim_key = ClaimKey::new(
                &opts.workflow_id,
                &opts.run_id,
                reserved_names::WORKFLOW_EXECUTION_CLAIM_ID,
            );
            let lease = default_claim_lease_duration();
            let mut acquired = false;
            for attempt in 0..2 {
                let now = SystemTime::now();
                let claim_created = proto_timestamp(now);
                let claim_expires = proto_timestamp(now + lease);
                let claim = v1::ClaimRecord {
                    schema_version: v1::RecordSchemaVersion::Claim as i32,
                    key: Some(claim_key.to_proto()),
                    owner_id: owner_id.to_string(),
                    resource_type: v1::ClaimResourceType::Workflow as i32,
                    resource_id: opts.workflow_id.clone(),
                    lease_expires_at: Some(claim_expires),
                    created_at: Some(claim_created),
                    heartbeat_at: Some(claim_created),
                };
                if store.try_create_claim(&claim).await? {
                    acquired = true;
                    break;
                }
                // A competing winner may have completed between our initial read
                // and failed conditional create.
                let fresh = store.get_workflow(&key).await?;
                let (fresh_replay, _) = inspect_workflow_record::<Resp>(
                    fresh.as_ref(),
                    &workflow_type,
                    opts.run_order_time,
                )?;
                if let Some(resp) = fresh_replay {
                    return Ok(resp);
                }

                let competing = store.get_claim(&claim_key).await?;
                if competing.is_some() || attempt == 1 {
                    let existing_owner = competing.as_ref().map(|c| c.owner_id.clone());
                    let lease_expires_at = competing
                        .as_ref()
                        .and_then(|c| c.lease_expires_at.as_ref())
                        .and_then(|ts| system_time_from_proto("lease_expires_at", ts).ok());
                    return Err(RunError::ClaimBusy {
                        claim_id: claim_key.claim_id,
                        owner_id: existing_owner,
                        lease_expires_at,
                    });
                }
            }
            if !acquired {
                return Err(RunError::ClaimBusy {
                    claim_id: claim_key.claim_id,
                    owner_id: None,
                    lease_expires_at: None,
                });
            }
            held_workflow_claim = Some(claim_key);

            // Re-read after claim acquisition in case a prior holder completed
            // and released right before we won the claim.
            existing = store.get_workflow(&key).await?;
            let (fresh_replay, fresh_created) = inspect_workflow_record::<Resp>(
                existing.as_ref(),
                &workflow_type,
                opts.run_order_time,
            )?;
            if let Some(resp) = fresh_replay {
                return Ok(resp);
            }
            created_at = fresh_created;
        }

        if let (Some(conc_key), Some(owner_id)) = (
            opts.concurrency_key.as_deref(),
            opts.claim_owner_id.as_deref(),
        ) {
            match acquire_concurrency_slot(
                store.as_ref(),
                conc_key,
                opts.concurrency_limit,
                owner_id,
            )
            .await?
            {
                Some(slot_id) => acquired_slot_id = Some(slot_id),
                None => {
                    return Err(RunError::ConcurrencyBusy {
                        key: conc_key.to_string(),
                        limit: opts.concurrency_limit,
                    });
                }
            }
        }

        let input_any = pack_any(&input)?;
        let created_at = created_at.unwrap_or_else(|| proto_timestamp(SystemTime::now()));
        let in_progress = if let Some(record) = existing {
            record
        } else {
            let record = v1::WorkflowRecord {
                schema_version: v1::RecordSchemaVersion::Workflow as i32,
                key: Some(key.to_proto()),
                workflow_type: workflow_type.clone(),
                input: Some(input_any.clone()),
                status: v1::WorkflowStatus::InProgress as i32,
                result: None,
                failure: None,
                created_at: Some(created_at),
                completed_at: None,
                annotations: Default::default(),
                run_order_time: opts.run_order_time,
            };
            exec_store.put_workflow(&record).await?;
            record
        };

        let initial_annotations = in_progress.annotations.clone();
        let annotations = Arc::new(Mutex::new(initial_annotations.clone()));
        let due_wake_timer_ids = Arc::new(Mutex::new(Vec::new()));
        let workflow = Workflow {
            store: exec_store.clone(),
            workflow_id: opts.workflow_id.clone(),
            run_id: opts.run_id.clone(),
            claim_owner_id: opts.claim_owner_id.clone(),
            claim_capability,
            fenced_session: active_fenced_session.clone(),
            annotations: annotations.clone(),
            due_wake_timer_ids: due_wake_timer_ids.clone(),
        };

        let result = if let Some(ref session) = active_fenced_session {
            let body_fut =
                CURRENT.scope(
                    workflow.clone(),
                    async move { execute(workflow, input).await },
                );
            tokio::select! {
                biased;
                lost = session.wait_lost() => Err(lost),
                res = body_fut => res,
            }
        } else {
            CURRENT
                .scope(
                    workflow.clone(),
                    async move { execute(workflow, input).await },
                )
                .await
        };

        if let Some(ref session) = active_fenced_session
            && let Some(lost) = session.lost_error()
        {
            return Err(lost);
        }

        if let Err(ref err) = result
            && err.is_continuation()
        {
            if !matches!(err, RunError::Storage(_)) && !err.is_fenced_coordination() {
                let snapshot = take_annotations(&annotations);
                if snapshot != initial_annotations {
                    let mut updated = in_progress;
                    updated.annotations = snapshot;
                    exec_store.put_workflow(&updated).await?;
                }
            }
            return result;
        }

        match result {
            Ok(resp) => {
                let result_any = pack_any(&resp)?;
                let snapshot = take_annotations(&annotations);
                let completed = v1::WorkflowRecord {
                    schema_version: v1::RecordSchemaVersion::Workflow as i32,
                    key: Some(key.to_proto()),
                    workflow_type,
                    input: Some(input_any),
                    status: v1::WorkflowStatus::Completed as i32,
                    result: Some(result_any),
                    failure: None,
                    created_at: Some(created_at),
                    completed_at: Some(proto_timestamp(SystemTime::now())),
                    annotations: snapshot,
                    run_order_time: opts.run_order_time,
                };
                // Persist authoritative terminal record FIRST, then best-effort
                // consume traversed due wake timers.
                exec_store.put_workflow(&completed).await?;
                terminal_committed = true;
                let _ = reconcile_due_wake_timers(
                    exec_store.as_ref(),
                    &opts.workflow_id,
                    &opts.run_id,
                    &due_wake_timer_ids,
                    None,
                )
                .await;
                Ok(resp)
            }
            Err(err) => {
                let failure = match &err {
                    RunError::Activity(a) => Some(v1::ActivityFailure {
                        code: a.code.clone(),
                        message: a.message.clone(),
                        retry_after: a.retry_after.map(proto_duration),
                    }),
                    _ => Some(v1::ActivityFailure {
                        code: String::new(),
                        message: err.to_string(),
                        retry_after: None,
                    }),
                };
                let snapshot = take_annotations(&annotations);
                let failed = v1::WorkflowRecord {
                    schema_version: v1::RecordSchemaVersion::Workflow as i32,
                    key: Some(key.to_proto()),
                    workflow_type,
                    input: Some(input_any),
                    status: v1::WorkflowStatus::Failed as i32,
                    result: None,
                    failure,
                    created_at: Some(created_at),
                    completed_at: Some(proto_timestamp(SystemTime::now())),
                    annotations: snapshot,
                    run_order_time: opts.run_order_time,
                };
                exec_store.put_workflow(&failed).await?;
                terminal_committed = true;
                let _ = reconcile_due_wake_timers(
                    exec_store.as_ref(),
                    &opts.workflow_id,
                    &opts.run_id,
                    &due_wake_timer_ids,
                    None,
                )
                .await;
                Err(err)
            }
        }
    }
    .await;

    if let Some(session) = active_fenced_session {
        if let Err(rel_err) = session.stop_and_release(terminal_committed).await
            && !terminal_committed
        {
            return Err(rel_err);
        }
        if !terminal_committed && let Some(lost) = session.lost_error() {
            return Err(lost);
        }
    }

    if acquired_slot_id.is_some() || held_workflow_claim.is_some() {
        release_invocation_claims(
            store.as_ref(),
            opts.concurrency_key.as_deref(),
            acquired_slot_id.as_deref(),
            held_workflow_claim.as_ref(),
        )
        .await?;
    }

    outcome
}

// ---------------------------------------------------------------------------
// Activity execution (with claims + durable retry backoffs)
// ---------------------------------------------------------------------------

struct ValidatedRetryPlan {
    maximum_attempts: u32,
    intervals: Vec<Duration>,
    durable_threshold: Duration,
    non_retryable_codes: BTreeSet<String>,
    record_policy: Option<v1::RetryPolicy>,
    retry_timer_id: String,
}

fn validate_activity_plan(options: &ActivityOptions) -> Result<ValidatedRetryPlan, RunError> {
    validate_component("activity_id", &options.activity_id, false)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    let retry_timer_id = options.retry_timer_id.clone().unwrap_or_default();
    if !retry_timer_id.is_empty() {
        validate_component("retry_timer_id", &retry_timer_id, false)
            .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    }

    let Some(raw_policy) = options.retry_policy.as_ref() else {
        return Ok(ValidatedRetryPlan {
            maximum_attempts: 1,
            intervals: Vec::new(),
            durable_threshold: Duration::ZERO,
            non_retryable_codes: BTreeSet::new(),
            record_policy: None,
            retry_timer_id,
        });
    };

    let mut plan = raw_policy.clone();
    let intervals = plan_retry_intervals(&mut plan)?;
    if plan.maximum_attempts > 1
        && !plan.durable_backoff_threshold.is_zero()
        && retry_timer_id.is_empty()
    {
        return Err(RunError::InvalidOptions(
            "retry_timer_id is required when retry_policy enables durable backoff".into(),
        ));
    }

    let non_retryable_codes: BTreeSet<String> =
        plan.non_retryable_error_codes.iter().cloned().collect();
    let record_policy = v1::RetryPolicy {
        initial_interval: if plan.initial_interval.is_zero() {
            None
        } else {
            Some(proto_duration(plan.initial_interval))
        },
        backoff_coefficient: plan.backoff_coefficient,
        maximum_interval: if plan.maximum_interval.is_zero() {
            None
        } else {
            Some(proto_duration(plan.maximum_interval))
        },
        maximum_attempts: plan.maximum_attempts,
        non_retryable_error_codes: non_retryable_codes.iter().cloned().collect(),
        durable_backoff_threshold: if plan.durable_backoff_threshold.is_zero() {
            None
        } else {
            Some(proto_duration(plan.durable_backoff_threshold))
        },
    };

    Ok(ValidatedRetryPlan {
        maximum_attempts: plan.maximum_attempts,
        intervals,
        durable_threshold: plan.durable_backoff_threshold,
        non_retryable_codes,
        record_policy: Some(record_policy),
        retry_timer_id,
    })
}

async fn put_activity_retry_timer(
    store: &dyn Store,
    workflow_id: &str,
    run_id: &str,
    activity_id: &str,
    retry_timer_id: &str,
    duration: Duration,
    fire_at: SystemTime,
) -> Result<(), RunError> {
    let key = TimerKey::new(workflow_id, run_id, retry_timer_id);
    let record = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(key.to_proto()),
        timer_kind: v1::TimerKind::ActivityRetry as i32,
        duration: Some(proto_duration(duration)),
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(proto_timestamp(fire_at)),
        created_at: Some(proto_timestamp(SystemTime::now())),
        fired_at: None,
        retry_activity_id: activity_id.to_string(),
    };
    store.put_timer(&record).await?;
    Ok(())
}

async fn mark_activity_retry_timer_fired(
    store: &dyn Store,
    workflow_id: &str,
    run_id: &str,
    activity_id: &str,
    retry_timer_id: &str,
) {
    if retry_timer_id.is_empty() {
        return;
    }
    let key = TimerKey::new(workflow_id, run_id, retry_timer_id);
    let Ok(Some(mut record)) = store.get_timer(&key).await else {
        return;
    };
    if record.timer_kind != v1::TimerKind::ActivityRetry as i32
        || record.retry_activity_id != activity_id
        || record.status != v1::TimerStatus::Scheduled as i32
    {
        return;
    }
    record.status = v1::TimerStatus::Fired as i32;
    record.fired_at = Some(proto_timestamp(SystemTime::now()));
    let _ = store.put_timer(&record).await;
}

fn inspect_retry_timer_record(
    timer: &v1::TimerRecord,
    activity_id: &str,
) -> Result<(SystemTime, Duration, v1::TimerStatus), RunError> {
    if timer.timer_kind != v1::TimerKind::ActivityRetry as i32 {
        return Err(RunError::ActivityConflict(
            "stored activity retry timer collides with another timer kind".into(),
        ));
    }
    if timer.retry_activity_id != activity_id {
        return Err(RunError::ActivityConflict(
            "stored activity retry timer belongs to another activity".into(),
        ));
    }
    let fire_at_proto = timer.fire_at.as_ref().ok_or_else(|| {
        RunError::ActivityConflict("stored activity retry timer has no fire_at".into())
    })?;
    let fire_at = system_time_from_proto("retry timer fire_at", fire_at_proto)
        .map_err(|e| RunError::ActivityConflict(e.to_string()))?;
    let dur_proto = timer.duration.as_ref().ok_or_else(|| {
        RunError::ActivityConflict("stored activity retry timer has no duration".into())
    })?;
    let duration = duration_from_proto("retry timer duration", dur_proto)
        .map_err(|e| RunError::ActivityConflict(e.to_string()))?;
    let status = v1::TimerStatus::try_from(timer.status).map_err(|_| {
        RunError::ActivityConflict("stored activity retry timer has unknown status".into())
    })?;
    match status {
        v1::TimerStatus::Scheduled => {
            if timer.fired_at.is_some() {
                return Err(RunError::ActivityConflict(
                    "stored SCHEDULED activity retry timer has fired_at".into(),
                ));
            }
            Ok((fire_at, duration, status))
        }
        v1::TimerStatus::Fired => {
            if timer.fired_at.is_none() {
                return Err(RunError::ActivityConflict(
                    "stored FIRED activity retry timer has no fired_at".into(),
                ));
            }
            Ok((fire_at, duration, status))
        }
        v1::TimerStatus::Canceled => Err(RunError::ActivityConflict(
            "stored activity retry timer was canceled".into(),
        )),
        v1::TimerStatus::Unspecified => Err(RunError::ActivityConflict(
            "stored activity retry timer has unspecified status".into(),
        )),
    }
}

async fn ensure_retry_timer(
    workflow: &Workflow,
    activity_id: &str,
    plan: &ValidatedRetryPlan,
    stored: Option<&v1::ActivityRecord>,
    attempts: &[v1::ActivityAttempt],
    wake_at: Option<SystemTime>,
) -> Result<Option<SystemTime>, RunError> {
    if plan.durable_threshold.is_zero() || plan.retry_timer_id.is_empty() {
        return Ok(wake_at);
    }

    let timer_key = TimerKey::new(
        &workflow.workflow_id,
        &workflow.run_id,
        &plan.retry_timer_id,
    );
    let timer = workflow.store.get_timer(&timer_key).await?;
    let inspected = match timer.as_ref() {
        Some(t) => Some(inspect_retry_timer_record(t, activity_id)?),
        None => None,
    };

    if stored.is_none() || wake_at.is_none() {
        // Timer-first publication can survive a crash before ActivityRecord was written.
        let Some((timer_fire_at, timer_duration, timer_status)) = inspected else {
            return Ok(wake_at);
        };
        let prepared_after_attempt = if stored.is_some() {
            attempts.len() as u32 + 1
        } else {
            1
        };
        if prepared_after_attempt >= plan.maximum_attempts {
            return Err(RunError::ActivityConflict(
                "stored prepared retry timer would follow the terminal attempt".into(),
            ));
        }
        let min_interval = plan
            .intervals
            .get((prepared_after_attempt - 1) as usize)
            .copied()
            .unwrap_or(Duration::ZERO);
        if timer_duration < min_interval || timer_duration < plan.durable_threshold {
            return Err(RunError::ActivityConflict(
                "stored prepared retry timer duration is below its required retry interval".into(),
            ));
        }
        if timer_status == v1::TimerStatus::Fired {
            put_activity_retry_timer(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                activity_id,
                &plan.retry_timer_id,
                timer_duration,
                timer_fire_at,
            )
            .await?;
        }
        let _ = reconcile_due_wake_timers(
            workflow.store.as_ref(),
            &workflow.workflow_id,
            &workflow.run_id,
            &workflow.due_wake_timer_ids,
            None,
        )
        .await;
        return Ok(Some(timer_fire_at));
    }

    let wake_at = wake_at.expect("checked above");
    let mut retry_interval = plan
        .intervals
        .get(attempts.len().saturating_sub(1))
        .copied()
        .unwrap_or(Duration::ZERO);
    if let Some(ra_proto) = attempts
        .last()
        .and_then(|a| a.failure.as_ref())
        .and_then(|f| f.retry_after.as_ref())
    {
        let persisted_ra = duration_from_proto("persisted retry_after", ra_proto)
            .map_err(|e| RunError::ActivityConflict(e.to_string()))?;
        if persisted_ra > retry_interval {
            retry_interval = persisted_ra;
        }
    }

    match inspected {
        None => {
            put_activity_retry_timer(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                activity_id,
                &plan.retry_timer_id,
                retry_interval,
                wake_at,
            )
            .await?;
            let _ = reconcile_due_wake_timers(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                &workflow.due_wake_timer_ids,
                None,
            )
            .await;
            Ok(Some(wake_at))
        }
        Some((timer_fire_at, timer_duration, timer_status)) => {
            if timer_fire_at == wake_at && timer_duration != retry_interval {
                return Err(RunError::ActivityConflict(
                    "stored activity retry timer duration does not match its retry policy".into(),
                ));
            }
            if timer_status == v1::TimerStatus::Scheduled && timer_fire_at == wake_at {
                let _ = reconcile_due_wake_timers(
                    workflow.store.as_ref(),
                    &workflow.workflow_id,
                    &workflow.run_id,
                    &workflow.due_wake_timer_ids,
                    None,
                )
                .await;
                return Ok(Some(wake_at));
            }
            if timer_fire_at > wake_at {
                let prepared_after_attempt = attempts.len() as u32 + 1;
                if prepared_after_attempt >= plan.maximum_attempts {
                    return Err(RunError::ActivityConflict(
                        "stored newer retry timer would follow the terminal attempt".into(),
                    ));
                }
                if timer_status == v1::TimerStatus::Fired {
                    put_activity_retry_timer(
                        workflow.store.as_ref(),
                        &workflow.workflow_id,
                        &workflow.run_id,
                        activity_id,
                        &plan.retry_timer_id,
                        timer_duration,
                        timer_fire_at,
                    )
                    .await?;
                }
                let _ = reconcile_due_wake_timers(
                    workflow.store.as_ref(),
                    &workflow.workflow_id,
                    &workflow.run_id,
                    &workflow.due_wake_timer_ids,
                    None,
                )
                .await;
                return Ok(Some(timer_fire_at));
            }
            put_activity_retry_timer(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                activity_id,
                &plan.retry_timer_id,
                retry_interval,
                wake_at,
            )
            .await?;
            let _ = reconcile_due_wake_timers(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                &workflow.due_wake_timer_ids,
                None,
            )
            .await;
            Ok(Some(wake_at))
        }
    }
}

struct RetryingActivityState {
    attempts: Vec<v1::ActivityAttempt>,
    annotations: HashMap<String, String>,
    wake_at: Option<SystemTime>,
}

fn inspect_retrying_activity(
    record: &v1::ActivityRecord,
    activity_type: &str,
    plan: &ValidatedRetryPlan,
) -> Result<RetryingActivityState, RunError> {
    assert_activity_identity(record, activity_type)?;
    if record.retry_policy != plan.record_policy {
        return Err(RunError::ActivityConflict(
            "activity retry policy changed while activity is RETRYING".into(),
        ));
    }
    if record.retry_timer_id != plan.retry_timer_id {
        return Err(RunError::ActivityConflict(
            "activity retry timer ID changed while activity is RETRYING".into(),
        ));
    }
    if record.attempts.is_empty() {
        return Err(RunError::ActivityConflict(
            "stored RETRYING activity has no attempts".into(),
        ));
    }
    if record.attempts.len() as u32 >= plan.maximum_attempts {
        return Err(RunError::ActivityConflict(format!(
            "stored RETRYING activity has exhausted its {}-attempt policy",
            plan.maximum_attempts
        )));
    }
    for (idx, attempt) in record.attempts.iter().enumerate() {
        let ordinal = idx as u32 + 1;
        if attempt.attempt != ordinal {
            return Err(RunError::ActivityConflict(format!(
                "stored RETRYING activity attempt {ordinal} is out of sequence"
            )));
        }
        if attempt.failure.is_none() {
            return Err(RunError::ActivityConflict(format!(
                "stored RETRYING activity attempt {ordinal} has no failure"
            )));
        }
    }
    let wake_at = match record.next_attempt_at.as_ref() {
        Some(ts) => Some(
            system_time_from_proto("activity next_attempt_at", ts)
                .map_err(|e| RunError::ActivityConflict(e.to_string()))?,
        ),
        None => None,
    };
    Ok(RetryingActivityState {
        attempts: record.attempts.clone(),
        annotations: record.annotations.clone(),
        wake_at,
    })
}

/// Run an activity body, replaying from storage if possible. Honors in-process
/// and durable retry policies (`Retry-After`, `durable_backoff_threshold`,
/// `TIMER_KIND_ACTIVITY_RETRY`) and per-activity claims when `claim_owner_id`
/// is configured on the enclosing workflow.
pub async fn execute_activity<Req, Resp, F, Fut>(
    options: ActivityOptions,
    input: Req,
    execute: F,
) -> Result<Resp, RunError>
where
    Req: Message + Name + Default + Clone,
    Resp: Message + Name + Default,
    F: Fn(Req) -> Fut,
    Fut: Future<Output = Result<Resp, ActivityError>>,
{
    let workflow = current();
    let plan = validate_activity_plan(&options)?;
    let activity_type = message_pair_type::<Req, Resp>("activity");
    let key = ActivityKey::new(
        &workflow.workflow_id,
        &workflow.run_id,
        &options.activity_id,
    );

    let mut existing = workflow.store.get_activity(&key).await?;
    let (mut attempts, mut seeded_annotations, mut retry_wake_at) = match existing.as_ref() {
        Some(record) => {
            match v1::ActivityStatus::try_from(record.status)
                .unwrap_or(v1::ActivityStatus::Unspecified)
            {
                v1::ActivityStatus::Completed => {
                    assert_activity_identity(record, &activity_type)?;
                    mark_activity_retry_timer_fired(
                        workflow.store.as_ref(),
                        &workflow.workflow_id,
                        &workflow.run_id,
                        &options.activity_id,
                        &record.retry_timer_id,
                    )
                    .await;
                    return decode_activity_result::<Resp>(record);
                }
                v1::ActivityStatus::Failed => {
                    assert_activity_identity(record, &activity_type)?;
                    mark_activity_retry_timer_fired(
                        workflow.store.as_ref(),
                        &workflow.workflow_id,
                        &workflow.run_id,
                        &options.activity_id,
                        &record.retry_timer_id,
                    )
                    .await;
                    let failure = record.failure.clone().unwrap_or_default();
                    return Err(RunError::Activity(ActivityError::new(
                        failure.code,
                        failure.message,
                    )));
                }
                v1::ActivityStatus::Retrying => {
                    let state = inspect_retrying_activity(record, &activity_type, &plan)?;
                    (state.attempts, state.annotations, state.wake_at)
                }
                _ => {
                    return Err(RunError::ActivityConflict(format!(
                        "stored activity has unknown status {}",
                        record.status
                    )));
                }
            }
        }
        None => (Vec::new(), HashMap::new(), None),
    };

    retry_wake_at = ensure_retry_timer(
        &workflow,
        &options.activity_id,
        &plan,
        existing.as_ref(),
        &attempts,
        retry_wake_at,
    )
    .await?;
    if let Some(wake_at) = retry_wake_at
        && SystemTime::now() < wake_at
    {
        return Err(RunError::TimerPending {
            timer_id: plan.retry_timer_id.clone(),
            wake_at,
        });
    }

    let mut held_activity_claim: Option<ClaimKey> = None;
    let outcome = async {
        if let Some(owner_id) = workflow.claim_owner_id.as_deref() {
            if workflow.claim_capability != Some(v1::ClaimCapability::CreateOnlyClaims) {
                let cap = workflow
                    .claim_capability
                    .unwrap_or(v1::ClaimCapability::NoClaims);
                return Err(RunError::ClaimCapabilityUnsupported {
                    capability: cap,
                    option: "claim_owner_id".into(),
                });
            }
            let claim_id = format!(
                "{}{}",
                reserved_names::ACTIVITY_CLAIM_ID_PREFIX,
                options.activity_id
            );
            let claim_key = ClaimKey::new(&workflow.workflow_id, &workflow.run_id, &claim_id);
            let lease = default_claim_lease_duration();
            let mut acquired = false;
            for attempt in 0..2 {
                let now = SystemTime::now();
                let created = proto_timestamp(now);
                let expires = proto_timestamp(now + lease);
                let claim = v1::ClaimRecord {
                    schema_version: v1::RecordSchemaVersion::Claim as i32,
                    key: Some(claim_key.to_proto()),
                    owner_id: owner_id.to_string(),
                    resource_type: v1::ClaimResourceType::Activity as i32,
                    resource_id: options.activity_id.clone(),
                    lease_expires_at: Some(expires),
                    created_at: Some(created),
                    heartbeat_at: Some(created),
                };
                if workflow.store.try_create_claim(&claim).await? {
                    acquired = true;
                    break;
                }
                if let Some(fresh) = workflow.store.get_activity(&key).await? {
                    match v1::ActivityStatus::try_from(fresh.status)
                        .unwrap_or(v1::ActivityStatus::Unspecified)
                    {
                        v1::ActivityStatus::Completed => {
                            assert_activity_identity(&fresh, &activity_type)?;
                            mark_activity_retry_timer_fired(
                                workflow.store.as_ref(),
                                &workflow.workflow_id,
                                &workflow.run_id,
                                &options.activity_id,
                                &fresh.retry_timer_id,
                            )
                            .await;
                            return decode_activity_result::<Resp>(&fresh);
                        }
                        v1::ActivityStatus::Failed => {
                            assert_activity_identity(&fresh, &activity_type)?;
                            mark_activity_retry_timer_fired(
                                workflow.store.as_ref(),
                                &workflow.workflow_id,
                                &workflow.run_id,
                                &options.activity_id,
                                &fresh.retry_timer_id,
                            )
                            .await;
                            let failure = fresh.failure.unwrap_or_default();
                            return Err(RunError::Activity(ActivityError::new(
                                failure.code,
                                failure.message,
                            )));
                        }
                        v1::ActivityStatus::Retrying => {}
                        _ => {
                            return Err(RunError::ActivityConflict(format!(
                                "stored activity has unknown status {}",
                                fresh.status
                            )));
                        }
                    }
                }
                let competing = workflow.store.get_claim(&claim_key).await?;
                if competing.is_some() || attempt == 1 {
                    let existing_owner = competing.as_ref().map(|c| c.owner_id.clone());
                    let lease_expires_at = competing
                        .as_ref()
                        .and_then(|c| c.lease_expires_at.as_ref())
                        .and_then(|ts| system_time_from_proto("lease_expires_at", ts).ok());
                    return Err(RunError::ClaimBusy {
                        claim_id,
                        owner_id: existing_owner,
                        lease_expires_at,
                    });
                }
            }
            if !acquired {
                return Err(RunError::ClaimBusy {
                    claim_id,
                    owner_id: None,
                    lease_expires_at: None,
                });
            }
            held_activity_claim = Some(claim_key);

            // Refresh activity state after winning the claim in case a previous
            // holder completed or advanced a retry just before releasing.
            existing = workflow.store.get_activity(&key).await?;
            if let Some(record) = existing.as_ref() {
                match v1::ActivityStatus::try_from(record.status)
                    .unwrap_or(v1::ActivityStatus::Unspecified)
                {
                    v1::ActivityStatus::Completed => {
                        assert_activity_identity(record, &activity_type)?;
                        mark_activity_retry_timer_fired(
                            workflow.store.as_ref(),
                            &workflow.workflow_id,
                            &workflow.run_id,
                            &options.activity_id,
                            &record.retry_timer_id,
                        )
                        .await;
                        return decode_activity_result::<Resp>(record);
                    }
                    v1::ActivityStatus::Failed => {
                        assert_activity_identity(record, &activity_type)?;
                        mark_activity_retry_timer_fired(
                            workflow.store.as_ref(),
                            &workflow.workflow_id,
                            &workflow.run_id,
                            &options.activity_id,
                            &record.retry_timer_id,
                        )
                        .await;
                        let failure = record.failure.clone().unwrap_or_default();
                        return Err(RunError::Activity(ActivityError::new(
                            failure.code,
                            failure.message,
                        )));
                    }
                    v1::ActivityStatus::Retrying => {
                        let state = inspect_retrying_activity(record, &activity_type, &plan)?;
                        attempts = state.attempts;
                        seeded_annotations = state.annotations;
                        retry_wake_at = state.wake_at;
                    }
                    _ => {
                        return Err(RunError::ActivityConflict(format!(
                            "stored activity has unknown status {}",
                            record.status
                        )));
                    }
                }
            }
            retry_wake_at = ensure_retry_timer(
                &workflow,
                &options.activity_id,
                &plan,
                existing.as_ref(),
                &attempts,
                retry_wake_at,
            )
            .await?;
            if let Some(wake_at) = retry_wake_at
                && SystemTime::now() < wake_at
            {
                return Err(RunError::TimerPending {
                    timer_id: plan.retry_timer_id.clone(),
                    wake_at,
                });
            }
        }

        let input_any = pack_any(&input)?;
        let start_attempt = attempts.len() as u32 + 1;
        let annotations = Arc::new(Mutex::new(seeded_annotations));

        for attempt_idx in start_attempt..=plan.maximum_attempts {
            let started_at = SystemTime::now();
            let activity_workflow = Workflow {
                store: workflow.store.clone(),
                workflow_id: workflow.workflow_id.clone(),
                run_id: workflow.run_id.clone(),
                claim_owner_id: workflow.claim_owner_id.clone(),
                claim_capability: workflow.claim_capability,
                fenced_session: workflow.fenced_session.clone(),
                annotations: annotations.clone(),
                due_wake_timer_ids: workflow.due_wake_timer_ids.clone(),
            };
            let exec_input = input.clone();
            let result = CURRENT.scope(activity_workflow, execute(exec_input)).await;
            if let Some(ref session) = workflow.fenced_session
                && let Some(lost) = session.lost_error()
            {
                return Err(lost);
            }
            let completed_at = SystemTime::now();

            match result {
                Ok(resp) => {
                    attempts.push(v1::ActivityAttempt {
                        attempt: attempt_idx,
                        started_at: Some(proto_timestamp(started_at)),
                        completed_at: Some(proto_timestamp(completed_at)),
                        failure: None,
                    });
                    let result_any = pack_any(&resp)?;
                    let snapshot = take_annotations(&annotations);
                    let record = v1::ActivityRecord {
                        schema_version: v1::RecordSchemaVersion::Activity as i32,
                        key: Some(key.to_proto()),
                        activity_type,
                        input: Some(input_any),
                        status: v1::ActivityStatus::Completed as i32,
                        result: Some(result_any),
                        failure: None,
                        created_at: attempts.first().and_then(|a| a.started_at),
                        completed_at: Some(proto_timestamp(completed_at)),
                        attempts,
                        annotations: snapshot,
                        next_attempt_at: None,
                        retry_policy: plan.record_policy.clone(),
                        retry_timer_id: plan.retry_timer_id.clone(),
                    };
                    workflow.store.put_activity(&record).await?;
                    mark_activity_retry_timer_fired(
                        workflow.store.as_ref(),
                        &workflow.workflow_id,
                        &workflow.run_id,
                        &options.activity_id,
                        &plan.retry_timer_id,
                    )
                    .await;
                    return Ok(resp);
                }
                Err(err) => {
                    attempts.push(v1::ActivityAttempt {
                        attempt: attempt_idx,
                        started_at: Some(proto_timestamp(started_at)),
                        completed_at: Some(proto_timestamp(completed_at)),
                        failure: Some(v1::ActivityFailure {
                            code: err.code.clone(),
                            message: err.message.clone(),
                            retry_after: err.retry_after.map(proto_duration),
                        }),
                    });

                    let non_retryable = plan.non_retryable_codes.contains(&err.code);
                    if attempt_idx >= plan.maximum_attempts || non_retryable {
                        let snapshot = take_annotations(&annotations);
                        let record = v1::ActivityRecord {
                            schema_version: v1::RecordSchemaVersion::Activity as i32,
                            key: Some(key.to_proto()),
                            activity_type,
                            input: Some(input_any),
                            status: v1::ActivityStatus::Failed as i32,
                            result: None,
                            failure: Some(v1::ActivityFailure {
                                code: err.code.clone(),
                                message: err.message.clone(),
                                retry_after: err.retry_after.map(proto_duration),
                            }),
                            created_at: attempts.first().and_then(|a| a.started_at),
                            completed_at: Some(proto_timestamp(completed_at)),
                            attempts,
                            annotations: snapshot,
                            next_attempt_at: None,
                            retry_policy: plan.record_policy.clone(),
                            retry_timer_id: plan.retry_timer_id.clone(),
                        };
                        workflow.store.put_activity(&record).await?;
                        mark_activity_retry_timer_fired(
                            workflow.store.as_ref(),
                            &workflow.workflow_id,
                            &workflow.run_id,
                            &options.activity_id,
                            &plan.retry_timer_id,
                        )
                        .await;
                        return Err(RunError::Activity(err));
                    }

                    let mut interval =
                        *plan
                            .intervals
                            .get((attempt_idx - 1) as usize)
                            .ok_or_else(|| {
                                RunError::ActivityConflict(format!(
                                    "retry schedule has no interval after attempt {attempt_idx}"
                                ))
                            })?;
                    if let Some(ra) = err.retry_after
                        && ra > interval
                    {
                        interval = ra;
                    }

                    let snapshot = annotations.lock().map(|m| m.clone()).unwrap_or_default();

                    if !plan.durable_threshold.is_zero() && interval >= plan.durable_threshold {
                        let wake_at = SystemTime::now().checked_add(interval).ok_or_else(|| {
                            RunError::ActivityConflict(
                                "durable retry deadline overflows SystemTime".into(),
                            )
                        })?;
                        let retrying = v1::ActivityRecord {
                            schema_version: v1::RecordSchemaVersion::Activity as i32,
                            key: Some(key.to_proto()),
                            activity_type: activity_type.clone(),
                            input: Some(input_any.clone()),
                            status: v1::ActivityStatus::Retrying as i32,
                            result: None,
                            failure: Some(v1::ActivityFailure {
                                code: err.code.clone(),
                                message: err.message.clone(),
                                retry_after: err.retry_after.map(proto_duration),
                            }),
                            created_at: attempts.first().and_then(|a| a.started_at),
                            completed_at: None,
                            attempts: attempts.clone(),
                            annotations: snapshot,
                            next_attempt_at: Some(proto_timestamp(wake_at)),
                            retry_policy: plan.record_policy.clone(),
                            retry_timer_id: plan.retry_timer_id.clone(),
                        };
                        if let Some(ref session) = workflow.fenced_session {
                            let timer_key = TimerKey::new(
                                &workflow.workflow_id,
                                &workflow.run_id,
                                &plan.retry_timer_id,
                            );
                            let retry_timer = v1::TimerRecord {
                                schema_version: v1::RecordSchemaVersion::Timer as i32,
                                key: Some(timer_key.to_proto()),
                                timer_kind: v1::TimerKind::ActivityRetry as i32,
                                duration: Some(proto_duration(interval)),
                                status: v1::TimerStatus::Scheduled as i32,
                                fire_at: Some(proto_timestamp(wake_at)),
                                created_at: Some(proto_timestamp(SystemTime::now())),
                                fired_at: None,
                                retry_activity_id: options.activity_id.clone(),
                            };
                            session
                                .apply_mutations(vec![
                                    v1::ExecutionMutation {
                                        mutation: Some(v1::execution_mutation::Mutation::PutTimer(
                                            retry_timer,
                                        )),
                                    },
                                    v1::ExecutionMutation {
                                        mutation: Some(
                                            v1::execution_mutation::Mutation::PutActivity(retrying),
                                        ),
                                    },
                                ])
                                .await?;
                            let _ = reconcile_due_wake_timers(
                                workflow.store.as_ref(),
                                &workflow.workflow_id,
                                &workflow.run_id,
                                &workflow.due_wake_timer_ids,
                                None,
                            )
                            .await;
                            return Err(RunError::TimerPending {
                                timer_id: plan.retry_timer_id.clone(),
                                wake_at,
                            });
                        }
                        // Publish the wake timer BEFORE persisting RETRYING so a
                        // crash between writes can never strand the workflow.
                        put_activity_retry_timer(
                            workflow.store.as_ref(),
                            &workflow.workflow_id,
                            &workflow.run_id,
                            &options.activity_id,
                            &plan.retry_timer_id,
                            interval,
                            wake_at,
                        )
                        .await?;
                        let _ = reconcile_due_wake_timers(
                            workflow.store.as_ref(),
                            &workflow.workflow_id,
                            &workflow.run_id,
                            &workflow.due_wake_timer_ids,
                            None,
                        )
                        .await;
                        workflow.store.put_activity(&retrying).await?;
                        return Err(RunError::TimerPending {
                            timer_id: plan.retry_timer_id.clone(),
                            wake_at,
                        });
                    }

                    let retrying = v1::ActivityRecord {
                        schema_version: v1::RecordSchemaVersion::Activity as i32,
                        key: Some(key.to_proto()),
                        activity_type: activity_type.clone(),
                        input: Some(input_any.clone()),
                        status: v1::ActivityStatus::Retrying as i32,
                        result: None,
                        failure: Some(v1::ActivityFailure {
                            code: err.code.clone(),
                            message: err.message.clone(),
                            retry_after: err.retry_after.map(proto_duration),
                        }),
                        created_at: attempts.first().and_then(|a| a.started_at),
                        completed_at: None,
                        attempts: attempts.clone(),
                        annotations: snapshot,
                        next_attempt_at: None,
                        retry_policy: plan.record_policy.clone(),
                        retry_timer_id: plan.retry_timer_id.clone(),
                    };
                    workflow.store.put_activity(&retrying).await?;

                    tokio::time::sleep(interval).await;
                }
            }
        }

        Err(RunError::ActivityConflict(format!(
            "activity {:?} exhausted retry plan",
            options.activity_id
        )))
    }
    .await;

    if let Some(claim_key) = held_activity_claim
        && let Err(err) = workflow.store.delete_claim(&claim_key).await
    {
        return Err(RunError::ClaimReleaseFailed {
            resource: "activity claim".into(),
            source: Box::new(err),
        });
    }

    outcome
}

// ---------------------------------------------------------------------------
// Durable timers and external events
// ---------------------------------------------------------------------------

/// Pause the workflow durably until `duration` has elapsed.
///
/// Writes a `TIMER_STATUS_SCHEDULED` record (and its `_due` write-ahead entry)
/// and returns [`RunError::TimerPending`], leaving the workflow `IN_PROGRESS`
/// so a scheduler can re-invoke it once `fire_at` passes.
pub async fn sleep(timer_id: impl Into<String>, duration: Duration) -> Result<(), RunError> {
    let workflow = current();
    let timer_id = timer_id.into();
    validate_component("timer_id", &timer_id, false)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    let key = TimerKey::new(&workflow.workflow_id, &workflow.run_id, &timer_id);
    let now = SystemTime::now();

    if let Some(record) = workflow.store.get_timer(&key).await? {
        let (fire_at, status) = inspect_sleep_timer(&record, duration)?;
        if status == v1::TimerStatus::Scheduled {
            if now < fire_at {
                let _ = reconcile_due_wake_timers(
                    workflow.store.as_ref(),
                    &workflow.workflow_id,
                    &workflow.run_id,
                    &workflow.due_wake_timer_ids,
                    Some(&timer_id),
                )
                .await;
                return Err(RunError::TimerPending {
                    timer_id,
                    wake_at: fire_at,
                });
            }
            if let Ok(mut due_ids) = workflow.due_wake_timer_ids.lock()
                && !due_ids.contains(&timer_id)
            {
                due_ids.push(timer_id);
            }
        }
        return Ok(());
    }

    let wake_at = now
        .checked_add(duration)
        .ok_or_else(|| RunError::TimerConflict("sleep duration overflows SystemTime".into()))?;
    let record = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(key.to_proto()),
        timer_kind: v1::TimerKind::Sleep as i32,
        duration: Some(proto_duration(duration)),
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(proto_timestamp(wake_at)),
        created_at: Some(proto_timestamp(now)),
        fired_at: None,
        retry_activity_id: String::new(),
    };
    workflow.store.put_timer(&record).await?;
    if now >= wake_at {
        if let Ok(mut due_ids) = workflow.due_wake_timer_ids.lock()
            && !due_ids.contains(&timer_id)
        {
            due_ids.push(timer_id);
        }
        return Ok(());
    }
    let _ = reconcile_due_wake_timers(
        workflow.store.as_ref(),
        &workflow.workflow_id,
        &workflow.run_id,
        &workflow.due_wake_timer_ids,
        Some(&timer_id),
    )
    .await;
    Err(RunError::TimerPending { timer_id, wake_at })
}

/// Wait for an external signal delivered under `event_id`.
///
/// If no `EventRecord` exists yet, returns [`RunError::EventPending`] with
/// `wake_at: None` and leaves the workflow `IN_PROGRESS`.
pub async fn wait_event<Ev: Message + Name + Default>(
    event_id: impl Into<String>,
) -> Result<Ev, RunError> {
    wait_event_inner(event_id.into(), None).await
}

/// Wait for an external signal delivered under `event_id`, arming or rearming a
/// durable `TIMER_KIND_POLL` wake via [`PollOptions`] while the event is absent.
pub async fn wait_event_with_poll<Ev: Message + Name + Default>(
    event_id: impl Into<String>,
    poll: PollOptions,
) -> Result<Ev, RunError> {
    wait_event_inner(event_id.into(), Some(poll)).await
}

async fn wait_event_inner<Ev: Message + Name + Default>(
    event_id: String,
    poll: Option<PollOptions>,
) -> Result<Ev, RunError> {
    let workflow = current();
    validate_component("event_id", &event_id, false)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    if let Some(ref poll) = poll {
        validate_poll_options(poll)?;
    }

    let key = EventKey::new(&workflow.workflow_id, &workflow.run_id, &event_id);
    let Some(record) = workflow.store.get_event(&key).await? else {
        let wake_at = match poll {
            Some(poll) => Some(arm_poll(&workflow, &poll).await?),
            None => None,
        };
        return Err(RunError::EventPending { event_id, wake_at });
    };
    let payload = record.payload.as_ref().ok_or_else(|| {
        RunError::EventConflict(format!("stored event {event_id:?} is missing payload"))
    })?;
    if let Some(ref poll) = poll {
        resolve_poll(&workflow, poll).await?;
    }
    assert_any_type::<Ev>(payload).map_err(RunError::EventConflict)?;
    Ev::decode(payload.value.as_slice()).map_err(RunError::from)
}

fn validate_poll_options(poll: &PollOptions) -> Result<(), RunError> {
    validate_component("timer_id", &poll.timer_id, false)
        .map_err(|e| RunError::InvalidOptions(e.to_string()))?;
    if poll.interval.is_zero() {
        return Err(RunError::InvalidOptions("poll interval must be > 0".into()));
    }
    Ok(())
}

fn inspect_poll_timer(
    record: &v1::TimerRecord,
    expected_interval: Duration,
) -> Result<(SystemTime, v1::TimerStatus), RunError> {
    if record.timer_kind != v1::TimerKind::Poll as i32 {
        return Err(RunError::TimerConflict(format!(
            "timer kind changed from {} to {}",
            record.timer_kind,
            v1::TimerKind::Poll as i32
        )));
    }
    if !record.retry_activity_id.is_empty() {
        return Err(RunError::TimerConflict(
            "stored poll timer belongs to an activity retry".into(),
        ));
    }
    let stored_dur = record
        .duration
        .as_ref()
        .ok_or_else(|| RunError::TimerConflict("stored poll timer has no interval".into()))?;
    let stored_interval = duration_from_proto("poll timer interval", stored_dur)
        .map_err(|e| RunError::TimerConflict(e.to_string()))?;
    if stored_interval.is_zero() {
        return Err(RunError::TimerConflict(
            "stored poll timer interval must be positive".into(),
        ));
    }
    if stored_interval != expected_interval {
        return Err(RunError::TimerConflict(format!(
            "poll interval changed from {stored_interval:?} to {expected_interval:?}"
        )));
    }
    let fire_at_proto = record
        .fire_at
        .as_ref()
        .ok_or_else(|| RunError::TimerConflict("stored poll timer has no fire_at".into()))?;
    let fire_at = system_time_from_proto_ts("poll timer fire_at", fire_at_proto)?;
    let status = v1::TimerStatus::try_from(record.status)
        .map_err(|_| RunError::TimerConflict("stored poll timer has unknown status".into()))?;
    match status {
        v1::TimerStatus::Scheduled => {
            if record.fired_at.is_some() {
                return Err(RunError::TimerConflict(
                    "stored SCHEDULED poll timer has fired_at".into(),
                ));
            }
            Ok((fire_at, status))
        }
        v1::TimerStatus::Fired => {
            if record.fired_at.is_none() {
                return Err(RunError::TimerConflict(
                    "stored FIRED poll timer has no fired_at".into(),
                ));
            }
            Ok((fire_at, status))
        }
        v1::TimerStatus::Canceled => Err(RunError::TimerConflict("poll timer was canceled".into())),
        v1::TimerStatus::Unspecified => Err(RunError::TimerConflict(
            "stored poll timer has unspecified status".into(),
        )),
    }
}

async fn arm_poll(workflow: &Workflow, poll: &PollOptions) -> Result<SystemTime, RunError> {
    let key = TimerKey::new(&workflow.workflow_id, &workflow.run_id, &poll.timer_id);
    let now = SystemTime::now();
    let existing = workflow.store.get_timer(&key).await?;
    if let Some(record) = existing.as_ref() {
        let (fire_at, status) = inspect_poll_timer(record, poll.interval)?;
        if status == v1::TimerStatus::Scheduled && now < fire_at {
            let _ = reconcile_due_wake_timers(
                workflow.store.as_ref(),
                &workflow.workflow_id,
                &workflow.run_id,
                &workflow.due_wake_timer_ids,
                Some(&poll.timer_id),
            )
            .await;
            return Ok(fire_at);
        }
    }

    let wake_at = now
        .checked_add(poll.interval)
        .ok_or_else(|| RunError::TimerConflict("poll interval overflows SystemTime".into()))?;
    let mut updated = existing.unwrap_or_else(|| v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(key.to_proto()),
        timer_kind: v1::TimerKind::Poll as i32,
        duration: Some(proto_duration(poll.interval)),
        created_at: Some(proto_timestamp(now)),
        ..Default::default()
    });
    updated.status = v1::TimerStatus::Scheduled as i32;
    updated.fire_at = Some(proto_timestamp(wake_at));
    updated.fired_at = None;
    workflow.store.put_timer(&updated).await?;
    let _ = reconcile_due_wake_timers(
        workflow.store.as_ref(),
        &workflow.workflow_id,
        &workflow.run_id,
        &workflow.due_wake_timer_ids,
        Some(&poll.timer_id),
    )
    .await;
    Ok(wake_at)
}

async fn resolve_poll(workflow: &Workflow, poll: &PollOptions) -> Result<(), RunError> {
    let key = TimerKey::new(&workflow.workflow_id, &workflow.run_id, &poll.timer_id);
    let Some(record) = workflow.store.get_timer(&key).await? else {
        return Ok(());
    };
    let (_, status) = inspect_poll_timer(&record, poll.interval)?;
    if status == v1::TimerStatus::Scheduled
        && let Ok(mut due_ids) = workflow.due_wake_timer_ids.lock()
        && !due_ids.contains(&poll.timer_id)
    {
        due_ids.push(poll.timer_id.clone());
    }
    Ok(())
}

fn inspect_sleep_timer(
    record: &v1::TimerRecord,
    expected_duration: Duration,
) -> Result<(SystemTime, v1::TimerStatus), RunError> {
    if record.timer_kind != v1::TimerKind::Sleep as i32 {
        return Err(RunError::TimerConflict(format!(
            "timer kind changed from {} to {}",
            record.timer_kind,
            v1::TimerKind::Sleep as i32
        )));
    }
    if !record.retry_activity_id.is_empty() {
        return Err(RunError::TimerConflict(
            "stored sleep timer belongs to an activity retry".into(),
        ));
    }
    let stored_dur = record
        .duration
        .as_ref()
        .ok_or_else(|| RunError::TimerConflict("stored sleep timer has no duration".into()))?;
    if stored_dur.seconds < 0 || stored_dur.nanos < 0 || stored_dur.nanos >= 1_000_000_000 {
        return Err(RunError::TimerConflict(
            "stored sleep timer has invalid duration".into(),
        ));
    }
    let stored_duration = Duration::new(stored_dur.seconds as u64, stored_dur.nanos as u32);
    if stored_duration != expected_duration {
        return Err(RunError::TimerConflict(format!(
            "timer duration changed from {stored_duration:?} to {expected_duration:?}"
        )));
    }
    let fire_at_proto = record
        .fire_at
        .as_ref()
        .ok_or_else(|| RunError::TimerConflict("stored sleep timer has no fire_at".into()))?;
    let fire_at = system_time_from_proto_ts("sleep timer fire_at", fire_at_proto)?;
    let status = v1::TimerStatus::try_from(record.status)
        .map_err(|_| RunError::TimerConflict("stored sleep timer has unknown status".into()))?;
    match status {
        v1::TimerStatus::Scheduled => {
            if record.fired_at.is_some() {
                return Err(RunError::TimerConflict(
                    "stored SCHEDULED sleep timer has fired_at".into(),
                ));
            }
            Ok((fire_at, status))
        }
        v1::TimerStatus::Fired => {
            if record.fired_at.is_none() {
                return Err(RunError::TimerConflict(
                    "stored FIRED sleep timer has no fired_at".into(),
                ));
            }
            Ok((fire_at, status))
        }
        v1::TimerStatus::Canceled => Err(RunError::TimerConflict("timer was canceled".into())),
        v1::TimerStatus::Unspecified => Err(RunError::TimerConflict(
            "stored sleep timer has unspecified status".into(),
        )),
    }
}

fn system_time_from_proto_ts(
    name: &str,
    ts: &prost_types::Timestamp,
) -> Result<SystemTime, RunError> {
    if !(-62_135_596_800..=253_402_300_799).contains(&ts.seconds)
        || !(0..1_000_000_000).contains(&ts.nanos)
    {
        return Err(RunError::TimerConflict(format!(
            "{name} has invalid protobuf timestamp"
        )));
    }
    let nanos = Duration::from_nanos(ts.nanos as u64);
    let base = if ts.seconds >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(ts.seconds as u64))
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(ts.seconds.unsigned_abs()))
    };
    base.and_then(|t| t.checked_add(nanos))
        .ok_or_else(|| RunError::TimerConflict(format!("{name} is outside SystemTime range")))
}

async fn reconcile_due_wake_timers(
    store: &dyn Store,
    workflow_id: &str,
    run_id: &str,
    due_wake_timer_ids: &Arc<Mutex<Vec<String>>>,
    except_timer_id: Option<&str>,
) -> Result<(), RunError> {
    let ids = {
        let mut guard = due_wake_timer_ids
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut remaining = Vec::new();
        let mut to_mark = Vec::new();
        for id in guard.drain(..) {
            if except_timer_id == Some(id.as_str()) {
                remaining.push(id);
            } else {
                to_mark.push(id);
            }
        }
        *guard = remaining;
        to_mark
    };
    let now = proto_timestamp(SystemTime::now());
    for timer_id in ids {
        let key = TimerKey::new(workflow_id, run_id, &timer_id);
        let Some(mut record) = store.get_timer(&key).await? else {
            continue;
        };
        if record.status == v1::TimerStatus::Scheduled as i32
            && matches!(
                v1::TimerKind::try_from(record.timer_kind),
                Ok(v1::TimerKind::Sleep | v1::TimerKind::Poll)
            )
        {
            record.status = v1::TimerStatus::Fired as i32;
            record.fired_at = Some(now);
            store.put_timer(&record).await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn message_pair_type<Req: Name, Resp: Name>(kind: &str) -> String {
    format!("{kind}:{}->{}", Req::full_name(), Resp::full_name())
}

fn assert_workflow_identity(
    record: &v1::WorkflowRecord,
    workflow_type: &str,
    run_order_time: Option<prost_types::Timestamp>,
) -> Result<(), RunError> {
    if record.workflow_type != workflow_type {
        return Err(RunError::WorkflowConflict(format!(
            "workflow type changed from {:?} to {:?}",
            record.workflow_type, workflow_type
        )));
    }
    if record.run_order_time != run_order_time {
        return Err(RunError::WorkflowConflict(
            "run_order_time changed for an existing workflow run".into(),
        ));
    }
    Ok(())
}

fn assert_activity_identity(
    record: &v1::ActivityRecord,
    activity_type: &str,
) -> Result<(), RunError> {
    if record.activity_type != activity_type {
        return Err(RunError::ActivityConflict(format!(
            "activity type changed from {:?} to {:?}",
            record.activity_type, activity_type
        )));
    }
    Ok(())
}

fn decode_workflow_result<Resp: Message + Name + Default>(
    record: &v1::WorkflowRecord,
) -> Result<Resp, RunError> {
    let any = record.result.as_ref().ok_or(RunError::MissingResult)?;
    assert_any_type::<Resp>(any).map_err(RunError::WorkflowConflict)?;
    Resp::decode(any.value.as_slice()).map_err(RunError::from)
}

fn decode_activity_result<Resp: Message + Name + Default>(
    record: &v1::ActivityRecord,
) -> Result<Resp, RunError> {
    let any = record.result.as_ref().ok_or(RunError::MissingResult)?;
    assert_any_type::<Resp>(any).map_err(RunError::ActivityConflict)?;
    Resp::decode(any.value.as_slice()).map_err(RunError::from)
}

fn pack_any<M: Message + Name>(message: &M) -> Result<prost_types::Any, RunError> {
    let bytes = message.encode_to_vec();
    Ok(prost_types::Any {
        type_url: format!("type.googleapis.com/{}", M::full_name()),
        value: bytes,
    })
}

fn assert_any_type<M: Name>(any: &prost_types::Any) -> Result<(), String> {
    let expected = M::full_name();
    if any
        .type_url
        .strip_suffix(expected.as_str())
        .is_some_and(|prefix| prefix.ends_with('/'))
    {
        return Ok(());
    }
    Err(format!(
        "stored result type URL {:?} does not name protobuf type {:?}",
        any.type_url, expected
    ))
}

fn plan_retry_intervals(plan: &mut RetryPolicy) -> Result<Vec<Duration>, RunError> {
    if plan.maximum_attempts == 0 {
        return Err(RunError::ActivityConflict(
            "retry policy maximum_attempts must be > 0".into(),
        ));
    }
    if plan.maximum_attempts > runtime_defaults::MAXIMUM_RETRY_ATTEMPTS {
        return Err(RunError::ActivityConflict(format!(
            "retry policy maximum_attempts must be <= {}",
            runtime_defaults::MAXIMUM_RETRY_ATTEMPTS,
        )));
    }
    if plan.maximum_attempts > 1 && plan.initial_interval.is_zero() {
        return Err(RunError::ActivityConflict(
            "retry policy initial_interval must be > 0 when maximum_attempts > 1".into(),
        ));
    }
    if plan.backoff_coefficient == 0.0 {
        plan.backoff_coefficient = 1.0;
    }
    if !plan.backoff_coefficient.is_finite() || plan.backoff_coefficient <= 0.0 {
        return Err(RunError::ActivityConflict(
            "retry policy backoff_coefficient must be finite and > 0".into(),
        ));
    }
    if !plan.maximum_interval.is_zero() && plan.initial_interval > plan.maximum_interval {
        return Err(RunError::ActivityConflict(
            "retry policy maximum_interval must be >= initial_interval".into(),
        ));
    }

    let mut intervals = Vec::with_capacity(plan.maximum_attempts.saturating_sub(1) as usize);
    if plan.maximum_attempts == 1 {
        return Ok(intervals);
    }

    let mut interval = plan.initial_interval;
    intervals.push(interval);
    for _ in 2..plan.maximum_attempts {
        interval = next_interval(interval, plan)?;
        intervals.push(interval);
    }
    Ok(intervals)
}

fn next_interval(prev: Duration, plan: &RetryPolicy) -> Result<Duration, RunError> {
    let next_seconds = prev.as_secs_f64() * plan.backoff_coefficient;
    if !plan.maximum_interval.is_zero() && next_seconds >= plan.maximum_interval.as_secs_f64() {
        return Ok(plan.maximum_interval);
    }
    let next = Duration::try_from_secs_f64(next_seconds).map_err(|_| {
        RunError::ActivityConflict("retry policy produced an out-of-range backoff interval".into())
    })?;
    if !prev.is_zero() && next.is_zero() {
        return Err(RunError::ActivityConflict(
            "retry policy produced a non-positive backoff interval".into(),
        ));
    }
    Ok(next)
}

fn take_annotations(bag: &Arc<Mutex<HashMap<String, String>>>) -> HashMap<String, String> {
    bag.lock()
        .map(|guard| {
            if guard.is_empty() {
                HashMap::new()
            } else {
                guard.clone()
            }
        })
        .unwrap_or_default()
}
