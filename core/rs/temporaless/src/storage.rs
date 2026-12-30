//! OpenDAL-backed storage for temporaless records (Rust SDK).
//!
//! Uses the same flat v2 paths, protobuf records, and on-disk bytes as Go and
//! Python, so Rust can read and write canonical records across runtimes:
//! - `_latest` monotonic workflow run pointers on `put_workflow` /
//!   `get_latest_workflow_run`
//! - `_due` write-ahead timer ledger on `put_timer` / `get_timer` /
//!   `list_timers` / `delete_timer` / `due_timers`
//! - Capability-checked `if_not_exists` atomic create on `try_create_claim`
//!   and `deliver_event`
//!
//! Paths are constructed from validated protobuf key fields. Runtime code
//! never parses identity back out of an object path; list operations fetch
//! each protobuf payload and validate its embedded key and schema.
//!
//! ```text
//! temporaless/v2/{namespace}/_latest/{workflow_id}.binpb
//! temporaless/v2/{namespace}/_due/{workflow_id}/{run_id}/{timer_id}.binpb
//! temporaless/v2/{namespace}/{workflow_id}/{run_id}/workflow.binpb
//! temporaless/v2/{namespace}/{workflow_id}/{run_id}/activity/{activity_id}.binpb
//! temporaless/v2/{namespace}/{workflow_id}/{run_id}/timer/{timer_id}.binpb
//! temporaless/v2/{namespace}/{workflow_id}/{run_id}/event/{event_id}.binpb
//! temporaless/v2/{namespace}/{workflow_id}/{run_id}/claim/{claim_id}.binpb
//! ```

use std::collections::BTreeMap;
#[cfg(feature = "s3")]
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use opendal::Operator;
use prost::Message;
use thiserror::Error;

use crate::{reserved_names, v1};

pub const DEFAULT_NAMESPACE: &str = "default";
pub const STORAGE_ROOT_PREFIX: &str = "temporaless/v2";
const CAPABILITY_PROBE_PREFIX: &str = "_capability_probe";

/// All errors the storage layer can surface to callers. The opendal /
/// prost errors are flattened so application code never has to depend on
/// those crates directly.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error("opendal: {0}")]
    OpenDal(#[from] opendal::Error),
    #[error("decode proto: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("encode proto: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("invalid key: {0}")]
    InvalidKey(String),
    #[error("corrupt storage record: {0}")]
    CorruptRecord(String),
    #[error("unsupported storage operation: {0}")]
    Unsupported(String),
    #[error("event conflict: {0}")]
    EventConflict(String),
    #[error("invalid storage configuration: {0}")]
    InvalidConfig(String),
    #[error("storage transport error: {0}")]
    Transport(String),
    #[error("remote store error [{code}]: {message}")]
    Remote { code: String, message: String },
    #[error("execution lease is busy: {0}")]
    ExecutionBusy(String),
    #[error("execution authority lost or fenced: {0}")]
    ExecutionFence(String),
    #[error("store incarnation mismatch: {0}")]
    StoreIncarnationMismatch(String),
    #[error("execution operation id conflict: {0}")]
    OperationConflict(String),
    #[error("tokenless mutation refused on fenced-protected run: {0}")]
    FencedRunProtected(String),
    #[error("terminal record is immutable: {0}")]
    TerminalImmutable(String),
    #[error("execution generation exhausted: {0}")]
    GenerationExhausted(String),
    #[error("execution run is retired: {0}")]
    RunRetired(String),
}

impl StoreError {
    /// Whether this error represents a fenced coordination/authority failure
    /// that must abort a stale holder without recording workflow failure.
    pub fn is_fenced_coordination(&self) -> bool {
        matches!(
            self,
            Self::ExecutionFence(_)
                | Self::StoreIncarnationMismatch(_)
                | Self::OperationConflict(_)
                | Self::FencedRunProtected(_)
                | Self::TerminalImmutable(_)
                | Self::GenerationExhausted(_)
                | Self::RunRetired(_)
        )
    }
}

pub fn validate_component(
    name: &str,
    value: &str,
    reserve_system_prefix: bool,
) -> Result<(), StoreError> {
    if value.is_empty() {
        return Err(StoreError::InvalidKey(format!("{name} must not be empty")));
    }
    if value == "." || value == ".." {
        return Err(StoreError::InvalidKey(format!(
            "{name} must not be {value}"
        )));
    }
    if !value.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':' | b'=')
    }) {
        return Err(StoreError::InvalidKey(format!(
            "{name} must contain only ASCII letters, numbers, '.', '_', '-', ':', or '='"
        )));
    }
    if reserve_system_prefix && value.starts_with('_') {
        return Err(StoreError::InvalidKey(format!(
            "{name} values beginning with '_' are reserved"
        )));
    }
    Ok(())
}

pub(crate) fn normalized_namespace(namespace: &str) -> &str {
    if namespace.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        namespace
    }
}

fn run_prefix(namespace: &str, workflow_id: &str, run_id: &str) -> String {
    format!("{STORAGE_ROOT_PREFIX}/{namespace}/{workflow_id}/{run_id}")
}

fn latest_pointer_path(namespace: &str, workflow_id: &str) -> Result<String, StoreError> {
    let ns = normalized_namespace(namespace);
    validate_component("namespace", ns, true)?;
    validate_component("workflow_id", workflow_id, true)?;
    Ok(format!(
        "{STORAGE_ROOT_PREFIX}/{ns}/_latest/{workflow_id}.binpb"
    ))
}

fn due_root(namespace: &str) -> String {
    format!("{STORAGE_ROOT_PREFIX}/{namespace}/_due/")
}

fn due_run_root(key: &WorkflowKey) -> Result<String, StoreError> {
    key.validate()?;
    let ns = normalized_namespace(&key.namespace);
    Ok(format!(
        "{}{}/{}/",
        due_root(ns),
        key.workflow_id,
        key.run_id
    ))
}

fn due_entry_path(key: &TimerKey) -> Result<String, StoreError> {
    key.validate()?;
    let ns = normalized_namespace(&key.namespace);
    Ok(format!(
        "{}{}/{}/{}.binpb",
        due_root(ns),
        key.workflow_id,
        key.run_id,
        key.timer_id
    ))
}

/// `workflow_id + run_id` addresses one workflow execution.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkflowKey {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
}

impl WorkflowKey {
    pub fn new(workflow_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        validate_component("namespace", normalized_namespace(&self.namespace), true)?;
        validate_component("workflow_id", &self.workflow_id, true)?;
        validate_component("run_id", &self.run_id, false)
    }

    fn path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/workflow.binpb",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            )
        ))
    }

    pub fn to_proto(&self) -> v1::WorkflowKey {
        v1::WorkflowKey {
            namespace: normalized_namespace(&self.namespace).to_string(),
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ActivityKey {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub activity_id: String,
}

impl ActivityKey {
    pub fn new(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        activity_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            activity_id: activity_id.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        validate_component("namespace", normalized_namespace(&self.namespace), true)?;
        validate_component("workflow_id", &self.workflow_id, true)?;
        validate_component("run_id", &self.run_id, false)?;
        validate_component("activity_id", &self.activity_id, false)
    }

    fn path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/activity/{}.binpb",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            ),
            self.activity_id
        ))
    }

    fn dir_path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/activity/",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            )
        ))
    }

    pub fn to_proto(&self) -> v1::ActivityKey {
        v1::ActivityKey {
            namespace: normalized_namespace(&self.namespace).to_string(),
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
            activity_id: self.activity_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerKey {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub timer_id: String,
}

impl TimerKey {
    pub fn new(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        timer_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            timer_id: timer_id.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        validate_component("namespace", normalized_namespace(&self.namespace), true)?;
        validate_component("workflow_id", &self.workflow_id, true)?;
        validate_component("run_id", &self.run_id, false)?;
        validate_component("timer_id", &self.timer_id, false)
    }

    fn path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/timer/{}.binpb",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            ),
            self.timer_id
        ))
    }

    fn dir_path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/timer/",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            )
        ))
    }

    pub fn to_proto(&self) -> v1::TimerKey {
        v1::TimerKey {
            namespace: normalized_namespace(&self.namespace).to_string(),
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
            timer_id: self.timer_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EventKey {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub event_id: String,
}

impl EventKey {
    pub fn new(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        event_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            event_id: event_id.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        validate_component("namespace", normalized_namespace(&self.namespace), true)?;
        validate_component("workflow_id", &self.workflow_id, true)?;
        validate_component("run_id", &self.run_id, false)?;
        validate_component("event_id", &self.event_id, false)
    }

    fn path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/event/{}.binpb",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            ),
            self.event_id
        ))
    }

    fn dir_path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/event/",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            )
        ))
    }

    pub fn to_proto(&self) -> v1::EventKey {
        v1::EventKey {
            namespace: normalized_namespace(&self.namespace).to_string(),
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
            event_id: self.event_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClaimKey {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub claim_id: String,
}

impl ClaimKey {
    pub fn new(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        claim_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            claim_id: claim_id.into(),
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn validate(&self) -> Result<(), StoreError> {
        validate_component("namespace", normalized_namespace(&self.namespace), true)?;
        validate_component("workflow_id", &self.workflow_id, false)?;
        if self.workflow_id.starts_with('_')
            && self.workflow_id != reserved_names::CONCURRENCY_WORKFLOW_ID
        {
            return Err(StoreError::InvalidKey(
                "workflow_id values beginning with '_' are reserved".into(),
            ));
        }
        validate_component("run_id", &self.run_id, false)?;
        validate_component("claim_id", &self.claim_id, false)
    }

    fn path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/claim/{}.binpb",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            ),
            self.claim_id
        ))
    }

    fn dir_path(&self) -> Result<String, StoreError> {
        self.validate()?;
        Ok(format!(
            "{}/claim/",
            run_prefix(
                normalized_namespace(&self.namespace),
                &self.workflow_id,
                &self.run_id
            )
        ))
    }

    pub fn to_proto(&self) -> v1::ClaimKey {
        v1::ClaimKey {
            namespace: normalized_namespace(&self.namespace).to_string(),
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
            claim_id: self.claim_id.clone(),
        }
    }
}

/// Generic point-store contract across the Rust workflow and storage surface.
///
/// Object-safe (`#[async_trait]`) so workflow execution and ConnectRPC/Axum
/// handlers work uniformly across [`OpenDALStore`], [`crate::connectstore::ConnectStore`],
/// and custom application-scoped stores.
#[async_trait]
pub trait Store: Send + Sync {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError>;

    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError>;
    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError>;
    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError>;
    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError>;
    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError>;
    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError>;

    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError>;
    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError>;
    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError>;
    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError>;

    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError>;
    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError>;
    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError>;
    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError>;

    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError>;
    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError>;
    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError>;
    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError>;
    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError>;

    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError>;
    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError>;
    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError>;
    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError>;

    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError>;

    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError>;

    async fn acquire_execution(
        &self,
        _request: &v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, StoreError> {
        Err(StoreError::Unsupported(
            "fenced execution is not implemented".into(),
        ))
    }

    async fn renew_execution(
        &self,
        _request: &v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, StoreError> {
        Err(StoreError::Unsupported(
            "fenced execution is not implemented".into(),
        ))
    }

    async fn release_execution(
        &self,
        _request: &v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, StoreError> {
        Err(StoreError::Unsupported(
            "fenced execution is not implemented".into(),
        ))
    }

    async fn apply_execution_mutations(
        &self,
        _request: &v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, StoreError> {
        Err(StoreError::Unsupported(
            "fenced execution is not implemented".into(),
        ))
    }

    async fn get_execution_operation(
        &self,
        _request: &v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, StoreError> {
        Err(StoreError::Unsupported(
            "fenced execution is not implemented".into(),
        ))
    }
}

/// Optional cross-run query and retention contract backing `RecordQueryService`.
#[async_trait]
pub trait QueryStore: Send + Sync {
    async fn query_workflows(
        &self,
        request: &v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, StoreError>;

    async fn query_activities(
        &self,
        request: &v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, StoreError>;

    async fn query_sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError>;

    async fn query_due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError>;
}

#[async_trait]
impl<T: Store + ?Sized> Store for Arc<T> {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        (**self).get_store_capabilities().await
    }
    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        (**self).get_workflow(key).await
    }
    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        (**self).put_workflow(record).await
    }
    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        (**self)
            .get_latest_workflow_run(namespace, workflow_id)
            .await
    }
    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError> {
        (**self)
            .list_workflows(namespace, workflow_id, status)
            .await
    }
    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        (**self).delete_workflow(key).await
    }
    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        (**self).delete_run(key).await
    }
    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        (**self).get_activity(key).await
    }
    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        (**self).put_activity(record).await
    }
    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        (**self).list_activities(key).await
    }
    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        (**self).delete_activity(key).await
    }
    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        (**self).get_timer(key).await
    }
    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        (**self).put_timer(record).await
    }
    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        (**self).list_timers(key, status).await
    }
    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        (**self).delete_timer(key).await
    }
    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        (**self).get_event(key).await
    }
    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        (**self).put_event(record).await
    }
    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        (**self).deliver_event(record).await
    }
    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        (**self).list_events(key).await
    }
    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        (**self).delete_event(key).await
    }
    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        (**self).get_claim(key).await
    }
    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        (**self).try_create_claim(record).await
    }
    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        (**self).list_claims(key).await
    }
    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError> {
        (**self).delete_claim(key).await
    }
    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        (**self).sweep(namespace, now, max_age).await
    }
    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        (**self).due_timers(namespace, now).await
    }
    async fn acquire_execution(
        &self,
        request: &v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, StoreError> {
        (**self).acquire_execution(request).await
    }
    async fn renew_execution(
        &self,
        request: &v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, StoreError> {
        (**self).renew_execution(request).await
    }
    async fn release_execution(
        &self,
        request: &v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, StoreError> {
        (**self).release_execution(request).await
    }
    async fn apply_execution_mutations(
        &self,
        request: &v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, StoreError> {
        (**self).apply_execution_mutations(request).await
    }
    async fn get_execution_operation(
        &self,
        request: &v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, StoreError> {
        (**self).get_execution_operation(request).await
    }
}

#[async_trait]
impl<T: QueryStore + ?Sized> QueryStore for Arc<T> {
    async fn query_workflows(
        &self,
        request: &v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, StoreError> {
        (**self).query_workflows(request).await
    }
    async fn query_activities(
        &self,
        request: &v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, StoreError> {
        (**self).query_activities(request).await
    }
    async fn query_sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        (**self).query_sweep(namespace, now, max_age).await
    }
    async fn query_due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        (**self).query_due_timers(namespace, now).await
    }
}

/// Configuration for building an OpenDAL S3-compatible [`Operator`].
#[cfg(feature = "s3")]
#[derive(Clone, Default)]
pub struct S3Config {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub root: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    pub enable_virtual_host_style: bool,
    pub disable_config_load: bool,
}

#[cfg(feature = "s3")]
impl S3Config {
    pub fn new(bucket: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: region.into(),
            ..Default::default()
        }
    }

    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    pub fn with_root(mut self, root: impl Into<String>) -> Self {
        self.root = Some(root.into());
        self
    }

    pub fn with_credentials(
        mut self,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        self.access_key_id = Some(access_key_id.into());
        self.secret_access_key = Some(secret_access_key.into());
        self
    }

    pub fn with_session_token(mut self, session_token: impl Into<String>) -> Self {
        self.session_token = Some(session_token.into());
        self
    }

    pub fn with_virtual_host_style(mut self, enabled: bool) -> Self {
        self.enable_virtual_host_style = enabled;
        self
    }

    pub fn with_disable_config_load(mut self, disabled: bool) -> Self {
        self.disable_config_load = disabled;
        self
    }
}

#[cfg(feature = "s3")]
impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("root", &self.root)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("enable_virtual_host_style", &self.enable_virtual_host_style)
            .field("disable_config_load", &self.disable_config_load)
            .finish()
    }
}

/// Build an OpenDAL [`Operator`] targeting an S3-compatible bucket using the
/// reqwest rustls HTTP transport.
#[cfg(feature = "s3")]
pub fn build_s3_operator(config: &S3Config) -> Result<Operator, StoreError> {
    let bucket = config.bucket.trim();
    if bucket.is_empty() {
        return Err(StoreError::InvalidConfig("s3 bucket is required".into()));
    }
    let region = if config.region.trim().is_empty() {
        "us-east-1"
    } else {
        config.region.trim()
    };

    // Because Temporaless disables OpenDAL's `auto-register-services` ctor,
    // install the default reqwest rustls transport explicitly (idempotent).
    opendal::install_default();

    let mut builder = opendal::services::S3::default()
        .bucket(bucket)
        .region(region);
    if let Some(endpoint) = config
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        builder = builder.endpoint(endpoint);
    }
    if let Some(root) = config
        .root
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        builder = builder.root(root);
    }
    let has_static_creds = config
        .access_key_id
        .as_deref()
        .is_some_and(|v| !v.is_empty())
        && config
            .secret_access_key
            .as_deref()
            .is_some_and(|v| !v.is_empty());
    if let Some(ak) = config.access_key_id.as_deref().filter(|v| !v.is_empty()) {
        builder = builder.access_key_id(ak);
    }
    if let Some(sk) = config
        .secret_access_key
        .as_deref()
        .filter(|v| !v.is_empty())
    {
        builder = builder.secret_access_key(sk);
    }
    if let Some(token) = config.session_token.as_deref().filter(|v| !v.is_empty()) {
        builder = builder.session_token(token);
    }
    if config.enable_virtual_host_style {
        builder = builder.enable_virtual_host_style();
    }
    if config.disable_config_load || has_static_creds {
        builder = builder.disable_config_load().disable_ec2_metadata();
    }
    Operator::new(builder).map_err(StoreError::from)
}

/// Prove atomic create-if-absent (`if_not_exists`) against the live backend
/// rather than trusting OpenDAL's static per-service capability flag.
///
/// S3-compatible servers may accept and silently ignore `If-None-Match: *`.
/// This probe writes a temporary object under
/// `_capability_probe/{probe_id}.probe` twice with `if_not_exists(true)`,
/// requires the second write to fail with `ConditionNotMatch` or
/// `AlreadyExists`, and cleans up the probe object afterwards.
pub async fn probe_conditional_write(op: &Operator, probe_id: &str) -> Result<bool, StoreError> {
    validate_component("probe_id", probe_id, false)?;
    if !op.info().capability().write_with_if_not_exists {
        return Ok(false);
    }
    let path = format!("{CAPABILITY_PROBE_PREFIX}/{probe_id}.probe");
    let _ = op.delete(&path).await;
    op.write_with(&path, b"first".to_vec())
        .if_not_exists(true)
        .await?;
    let enforced = match op
        .write_with(&path, b"second".to_vec())
        .if_not_exists(true)
        .await
    {
        Ok(_) => false,
        Err(err)
            if matches!(
                err.kind(),
                opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::AlreadyExists
            ) =>
        {
            true
        }
        Err(err) => {
            let _ = op.delete(&path).await;
            return Err(err.into());
        }
    };
    let _ = op.delete(&path).await;
    Ok(enforced)
}

/// A SCHEDULED timer whose `fire_at` has passed, paired with the workflow
/// that owns it. Returned by [`Store::due_timers`] so the operator can
/// re-invoke the workflow handler.
#[derive(Debug, Clone)]
pub struct DueTimer {
    pub key: TimerKey,
    pub record: v1::TimerRecord,
    pub workflow: v1::WorkflowRecord,
}

/// OpenDAL-backed Store implementation. Holds an [`Operator`] (any
/// OpenDAL service: fs, s3, gcs, azblob, ...) and translates each
/// record-level method into get / put / list / delete on the operator.
pub struct OpenDALStore {
    op: Operator,
    claim_capability: v1::ClaimCapability,
    event_delivery_capability: v1::EventDeliveryCapability,
    latest_pointer_lock: tokio::sync::Mutex<()>,
}

impl OpenDALStore {
    pub fn new(op: Operator) -> Self {
        let supports_if_not_exists = op.info().capability().write_with_if_not_exists;
        Self::with_conditional_writes(op, supports_if_not_exists)
    }

    /// Construct a store with explicitly verified conditional-write capability.
    ///
    /// Use this after running [`probe_conditional_write`] once per deployment so
    /// S3-compatible backends that ignore `If-None-Match: *` do not falsely
    /// advertise atomic claims or create-once event delivery.
    pub fn with_conditional_writes(op: Operator, supports_if_not_exists: bool) -> Self {
        let effective = supports_if_not_exists && op.info().capability().write_with_if_not_exists;
        let claim_capability = if effective {
            v1::ClaimCapability::CreateOnlyClaims
        } else {
            v1::ClaimCapability::NoClaims
        };
        let event_delivery_capability = if effective {
            v1::EventDeliveryCapability::CreateOnly
        } else {
            v1::EventDeliveryCapability::NoAtomicCreate
        };
        Self {
            op,
            claim_capability,
            event_delivery_capability,
            latest_pointer_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Run [`probe_conditional_write`] against `op` and construct a store whose
    /// advertised claim and event-delivery capabilities reflect actual backend
    /// enforcement.
    pub async fn new_probed(op: Operator, probe_id: &str) -> Result<Self, StoreError> {
        let enforced = probe_conditional_write(&op, probe_id).await?;
        Ok(Self::with_conditional_writes(op, enforced))
    }

    /// Construct a filesystem-backed store rooted at `root`.
    pub fn from_fs(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let root_str = root
            .as_ref()
            .to_str()
            .ok_or_else(|| StoreError::InvalidConfig("fs root path must be valid UTF-8".into()))?;
        if root_str.is_empty() {
            return Err(StoreError::InvalidConfig(
                "fs root must not be empty".into(),
            ));
        }
        let op = Operator::new(opendal::services::Fs::default().root(root_str))?;
        Ok(Self::new(op))
    }

    /// Construct an S3-backed store from [`S3Config`].
    #[cfg(feature = "s3")]
    pub fn from_s3(config: &S3Config) -> Result<Self, StoreError> {
        let op = build_s3_operator(config)?;
        Ok(Self::new(op))
    }

    /// Construct a store from an OpenDAL scheme name (`"fs"` or `"s3"`) and
    /// string options map (matching `TEMPORALESS_STORAGE_SCHEME` /
    /// `TEMPORALESS_STORAGE_OPTIONS`). Refuses ephemeral `"memory"` storage.
    pub fn from_scheme(
        scheme: &str,
        options: &BTreeMap<String, String>,
    ) -> Result<Self, StoreError> {
        match scheme.trim().to_ascii_lowercase().as_str() {
            "memory" => Err(StoreError::InvalidConfig(
                "ephemeral memory storage is unsupported; configure durable storage".into(),
            )),
            "fs" => {
                let root = options
                    .get("root")
                    .map(String::as_str)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| {
                        StoreError::InvalidConfig("fs storage options must set \"root\"".into())
                    })?;
                Self::from_fs(root)
            }
            #[cfg(feature = "s3")]
            "s3" => {
                let bucket = options
                    .get("bucket")
                    .map(String::as_str)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| {
                        StoreError::InvalidConfig("s3 storage options must set \"bucket\"".into())
                    })?;
                let region = options
                    .get("region")
                    .map(String::as_str)
                    .unwrap_or("us-east-1");
                let config = S3Config {
                    bucket: bucket.to_string(),
                    endpoint: options.get("endpoint").cloned(),
                    region: region.to_string(),
                    root: options.get("root").cloned(),
                    access_key_id: options.get("access_key_id").cloned(),
                    secret_access_key: options.get("secret_access_key").cloned(),
                    session_token: options.get("session_token").cloned(),
                    enable_virtual_host_style: parse_bool_option(
                        options.get("enable_virtual_host_style"),
                    )?,
                    disable_config_load: parse_bool_option(options.get("disable_config_load"))?,
                };
                Self::from_s3(&config)
            }
            other => Err(StoreError::InvalidConfig(format!(
                "unsupported storage scheme {other:?}"
            ))),
        }
    }

    pub fn operator(&self) -> &Operator {
        &self.op
    }

    pub fn claim_capability(&self) -> v1::ClaimCapability {
        self.claim_capability
    }

    pub fn event_delivery_capability(&self) -> v1::EventDeliveryCapability {
        self.event_delivery_capability
    }

    async fn read_latest_pointer_raw(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        let path = latest_pointer_path(namespace, workflow_id)?;
        let Some(bytes) = read_optional(&self.op, &path).await? else {
            return Ok(None);
        };
        let pointer = v1::LatestWorkflowRunPointer::decode(bytes)
            .map_err(|error| corrupt_decode("latest_pointer", &path, error))?;
        validate_latest_pointer(&pointer, namespace, workflow_id)?;
        Ok(Some(pointer))
    }

    async fn put_latest_pointer(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        let Some(record_time_proto) = workflow_record_time(record) else {
            return Ok(());
        };
        let Ok(record_time) = system_time_from_proto("workflow record_time", &record_time_proto)
        else {
            return Ok(());
        };
        let run_order_time_proto = record.run_order_time.unwrap_or(record_time_proto);
        let Ok(run_order_time) =
            system_time_from_proto("workflow run_order_time", &run_order_time_proto)
        else {
            return Ok(());
        };
        let key = workflow_record_key(record)?;
        let ns = normalized_namespace(&key.namespace);

        let _guard = self.latest_pointer_lock.lock().await;
        if let Some(existing) = self.read_latest_pointer_raw(ns, &key.workflow_id).await?
            && !should_replace_latest_pointer(
                &existing,
                &key,
                record.status,
                run_order_time,
                record_time,
            )?
        {
            return Ok(());
        }

        let pointer = v1::LatestWorkflowRunPointer {
            key: Some(key.to_proto()),
            status: record.status,
            record_time: Some(record_time_proto),
            updated_at: Some(proto_timestamp(SystemTime::now())),
            run_order_time: Some(run_order_time_proto),
        };
        let path = latest_pointer_path(ns, &key.workflow_id)?;
        write_bytes(&self.op, &path, &pointer.encode_to_vec()).await
    }

    async fn write_due_entry(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        let key = timer_record_key(record)?;
        let workflow_key = WorkflowKey {
            namespace: normalized_namespace(&key.namespace).to_string(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        };
        let entry = v1::DueTimerEntry {
            key: Some(key.to_proto()),
            workflow_key: Some(workflow_key.to_proto()),
            fire_at: record.fire_at,
            record: Some(record.clone()),
        };
        let path = due_entry_path(&key)?;
        write_bytes(&self.op, &path, &entry.encode_to_vec()).await
    }

    async fn read_due_entry(
        &self,
        key: &TimerKey,
    ) -> Result<Option<v1::DueTimerEntry>, StoreError> {
        let path = due_entry_path(key)?;
        let Some(bytes) = read_optional(&self.op, &path).await? else {
            return Ok(None);
        };
        let entry = v1::DueTimerEntry::decode(bytes)
            .map_err(|error| corrupt_decode("due_timer", &path, error))?;
        validate_due_entry(&entry, Some(key), None, None, &path)?;
        Ok(Some(entry))
    }

    async fn read_canonical_timer(
        &self,
        key: &TimerKey,
    ) -> Result<Option<v1::TimerRecord>, StoreError> {
        let path = key.path()?;
        match read_optional(&self.op, &path).await? {
            None => Ok(None),
            Some(bytes) => {
                let record = v1::TimerRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("timer", &path, error))?;
                let actual = timer_record_key(&record)?;
                ensure_timer_key(&actual, key)?;
                Ok(Some(record))
            }
        }
    }

    async fn due_timers_in_namespace(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let root = due_root(namespace);
        let paths = walk_binpb(&self.op, &root).await?;
        let mut out = Vec::new();
        for path in paths {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let entry = v1::DueTimerEntry::decode(bytes)
                .map_err(|error| corrupt_decode("due_timer", &path, error))?;
            let timer_key = validate_due_entry(&entry, None, None, Some(namespace), &path)?;
            let prepared = entry
                .record
                .as_ref()
                .ok_or_else(|| StoreError::CorruptRecord("due_timer missing record".into()))?;
            if prepared.status == v1::TimerStatus::Scheduled as i32 {
                let ts = prepared.fire_at.as_ref().ok_or_else(|| {
                    StoreError::CorruptRecord("scheduled due_timer missing fire_at".into())
                })?;
                let _ = system_time_from_proto("timer fire_at", ts)?;
            }

            let canonical = self.read_canonical_timer(&timer_key).await;
            match canonical {
                Err(_) => {
                    if prepared.status == v1::TimerStatus::Canceled as i32 {
                        let _ = delete_if_exists(&self.op, &timer_key.path()?).await?;
                    } else {
                        write_bytes(&self.op, &timer_key.path()?, &prepared.encode_to_vec())
                            .await?;
                    }
                    continue;
                }
                Ok(None) => {
                    if prepared.status == v1::TimerStatus::Scheduled as i32 {
                        write_bytes(&self.op, &timer_key.path()?, &prepared.encode_to_vec())
                            .await?;
                    }
                    continue;
                }
                Ok(Some(ref point)) if point.encode_to_vec() != prepared.encode_to_vec() => {
                    if prepared.status == v1::TimerStatus::Canceled as i32 {
                        let _ = delete_if_exists(&self.op, &timer_key.path()?).await?;
                    } else {
                        write_bytes(&self.op, &timer_key.path()?, &prepared.encode_to_vec())
                            .await?;
                    }
                    continue;
                }
                Ok(Some(_)) => {}
            }

            if prepared.status != v1::TimerStatus::Scheduled as i32 {
                continue;
            }
            let Some(ts) = &prepared.fire_at else {
                continue;
            };
            if system_time_from_proto("timer fire_at", ts)? > now {
                continue;
            }
            let wf_key = WorkflowKey {
                namespace: normalized_namespace(&timer_key.namespace).to_string(),
                workflow_id: timer_key.workflow_id.clone(),
                run_id: timer_key.run_id.clone(),
            };
            let Some(workflow) = self.get_workflow(&wf_key).await? else {
                continue;
            };
            if workflow.status != v1::WorkflowStatus::InProgress as i32 {
                continue;
            }
            out.push(DueTimer {
                key: timer_key,
                record: prepared.clone(),
                workflow,
            });
        }
        Ok(out)
    }
}

/// Single-read path: try to read, treat NotFound as absent. Same pattern
/// the Python SDK uses to dodge TOCTOU races between get and concurrent
/// delete (e.g. concurrency-slot churn).
async fn read_optional(
    op: &Operator,
    path: &str,
) -> Result<Option<prost::bytes::Bytes>, StoreError> {
    match op.read(path).await {
        Ok(buf) => Ok(Some(buf.to_bytes())),
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

async fn write_bytes(op: &Operator, path: &str, data: &[u8]) -> Result<(), StoreError> {
    op.write(path, data.to_vec()).await?;
    Ok(())
}

async fn delete_if_exists(op: &Operator, path: &str) -> Result<bool, StoreError> {
    match op.stat(path).await {
        Ok(_) => {
            op.delete(path).await?;
            Ok(true)
        }
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Walk a path prefix and collect every `*.binpb` leaf the operator can see.
async fn walk_binpb(op: &Operator, root: &str) -> Result<Vec<String>, StoreError> {
    let entries = match op.list_with(root).recursive(true).await {
        Ok(es) => es,
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut paths: Vec<String> = entries
        .into_iter()
        .map(|e| e.path().to_string())
        .filter(|p| p.ends_with(".binpb"))
        .collect();
    paths.sort();
    Ok(paths)
}

#[cfg(feature = "s3")]
fn parse_bool_option(value: Option<&String>) -> Result<bool, StoreError> {
    let Some(raw) = value.map(String::as_str).map(str::trim) else {
        return Ok(false);
    };
    if raw.is_empty() {
        return Ok(false);
    }
    match raw.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        other => Err(StoreError::InvalidConfig(format!(
            "invalid boolean storage option {other:?}"
        ))),
    }
}

fn is_workflow_object(path: &str) -> bool {
    path.starts_with(&format!("{STORAGE_ROOT_PREFIX}/"))
        && !path.contains("/_latest/")
        && !path.contains("/_due/")
        && path.ends_with("/workflow.binpb")
        // The three variable segments are namespace, workflow_id, and run_id.
        // This recognizes the record kind without reading any segment as
        // identity; the decoded protobuf key remains authoritative.
        && path.split('/').count() == 6
}

fn is_activity_object(path: &str) -> bool {
    if !path.starts_with(&format!("{STORAGE_ROOT_PREFIX}/"))
        || path.contains("/_latest/")
        || path.contains("/_due/")
        || !path.ends_with(".binpb")
    {
        return false;
    }
    let parts: Vec<&str> = path.split('/').collect();
    parts.len() == 7 && parts[5] == "activity"
}

async fn discover_namespaces(op: &Operator) -> Result<Vec<String>, StoreError> {
    let root = format!("{STORAGE_ROOT_PREFIX}/");
    let entries = match op.list(&root).await {
        Ok(es) => es,
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut namespaces = Vec::new();
    for entry in entries {
        let path = entry.path();
        let Some(rest) = path.strip_prefix(&root) else {
            continue;
        };
        let segment = rest.trim_end_matches('/');
        if segment.is_empty() || segment.contains('/') || segment.starts_with('_') {
            continue;
        }
        if validate_component("namespace", segment, true).is_ok() {
            namespaces.push(segment.to_string());
        }
    }
    namespaces.sort();
    namespaces.dedup();
    Ok(namespaces)
}

fn workflow_record_time(record: &v1::WorkflowRecord) -> Option<prost_types::Timestamp> {
    match v1::WorkflowStatus::try_from(record.status) {
        Ok(v1::WorkflowStatus::InProgress) => record.created_at,
        Ok(v1::WorkflowStatus::Completed | v1::WorkflowStatus::Failed) => {
            record.completed_at.or(record.created_at)
        }
        _ => None,
    }
}

pub fn validate_latest_pointer(
    pointer: &v1::LatestWorkflowRunPointer,
    namespace: &str,
    workflow_id: &str,
) -> Result<WorkflowKey, StoreError> {
    let ns = normalized_namespace(namespace);
    validate_component("namespace", ns, true)?;
    validate_component("workflow_id", workflow_id, true)?;
    let proto = pointer
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("latest pointer key is required".into()))?;
    let key = workflow_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("latest_pointer", error))?;
    if normalized_namespace(&key.namespace) != ns || key.workflow_id != workflow_id {
        return Err(StoreError::CorruptRecord(
            "latest pointer key does not match requested workflow".into(),
        ));
    }
    if !matches!(
        v1::WorkflowStatus::try_from(pointer.status),
        Ok(v1::WorkflowStatus::InProgress
            | v1::WorkflowStatus::Completed
            | v1::WorkflowStatus::Failed)
    ) {
        return Err(StoreError::CorruptRecord(
            "latest pointer has invalid status".into(),
        ));
    }
    let record_time = pointer
        .record_time
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("latest pointer missing record_time".into()))?;
    let updated_at = pointer
        .updated_at
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("latest pointer missing updated_at".into()))?;
    let run_order_time = pointer
        .run_order_time
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("latest pointer missing run_order_time".into()))?;
    let _ = system_time_from_proto("latest pointer record_time", record_time)?;
    let _ = system_time_from_proto("latest pointer updated_at", updated_at)?;
    let _ = system_time_from_proto("latest pointer run_order_time", run_order_time)?;
    Ok(key)
}

fn should_replace_latest_pointer(
    existing: &v1::LatestWorkflowRunPointer,
    new_key: &WorkflowKey,
    new_status: i32,
    new_order_time: SystemTime,
    new_record_time: SystemTime,
) -> Result<bool, StoreError> {
    let existing_order = system_time_from_proto(
        "latest pointer run_order_time",
        existing.run_order_time.as_ref().ok_or_else(|| {
            StoreError::CorruptRecord("latest pointer missing run_order_time".into())
        })?,
    )?;
    if new_order_time != existing_order {
        return Ok(new_order_time > existing_order);
    }
    let existing_record_time = system_time_from_proto(
        "latest pointer record_time",
        existing.record_time.as_ref().ok_or_else(|| {
            StoreError::CorruptRecord("latest pointer missing record_time".into())
        })?,
    )?;
    if new_record_time != existing_record_time {
        return Ok(new_record_time > existing_record_time);
    }
    let existing_key = existing
        .key
        .as_ref()
        .map(workflow_key_from_proto)
        .ok_or_else(|| StoreError::CorruptRecord("latest pointer key is required".into()))?;
    Ok(existing_key == *new_key
        && existing.status == v1::WorkflowStatus::InProgress as i32
        && new_status != v1::WorkflowStatus::InProgress as i32)
}

pub fn validate_latest_pointer_reference(
    pointer: &v1::LatestWorkflowRunPointer,
    workflow: Option<&v1::WorkflowRecord>,
) -> Result<bool, StoreError> {
    let Some(workflow) = workflow else {
        return Ok(false);
    };
    if workflow.status != pointer.status {
        return Ok(false);
    }
    if let Some(expected_record_time) = workflow_record_time(workflow) {
        let ptr_record = pointer.record_time.as_ref().ok_or_else(|| {
            StoreError::CorruptRecord("latest pointer missing record_time".into())
        })?;
        let ptr_order = pointer.run_order_time.as_ref().ok_or_else(|| {
            StoreError::CorruptRecord("latest pointer missing run_order_time".into())
        })?;
        let expected_order = workflow.run_order_time.unwrap_or(expected_record_time);
        if system_time_from_proto("latest pointer record_time", ptr_record)?
            != system_time_from_proto("workflow record_time", &expected_record_time)?
            || system_time_from_proto("latest pointer run_order_time", ptr_order)?
                != system_time_from_proto("workflow run_order_time", &expected_order)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn validate_due_entry(
    entry: &v1::DueTimerEntry,
    expected_key: Option<&TimerKey>,
    expected_run: Option<&WorkflowKey>,
    expected_namespace: Option<&str>,
    storage_path: &str,
) -> Result<TimerKey, StoreError> {
    let record = entry
        .record
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("due_timer record is required".into()))?;
    if !matches!(
        v1::TimerStatus::try_from(record.status),
        Ok(v1::TimerStatus::Scheduled | v1::TimerStatus::Fired | v1::TimerStatus::Canceled)
    ) {
        return Err(StoreError::CorruptRecord(
            "due_timer embedded record has invalid status".into(),
        ));
    }
    let timer_key = timer_record_key(record)?;
    if let Some(expected) = expected_key {
        ensure_timer_key(&timer_key, expected)?;
    }
    if let Some(run) = expected_run {
        let actual_run = WorkflowKey {
            namespace: timer_key.namespace.clone(),
            workflow_id: timer_key.workflow_id.clone(),
            run_id: timer_key.run_id.clone(),
        };
        ensure_workflow_key("due_timer", &actual_run, run)?;
    }
    if let Some(ns) = expected_namespace
        && normalized_namespace(&timer_key.namespace) != normalized_namespace(ns)
    {
        return Err(StoreError::CorruptRecord(
            "due_timer key does not belong to requested namespace".into(),
        ));
    }
    let entry_key = entry
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("due_timer key is required".into()))?;
    if record.key.as_ref() != Some(entry_key) {
        return Err(StoreError::CorruptRecord(
            "due_timer key does not match embedded record".into(),
        ));
    }
    let wf_proto = entry
        .workflow_key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("due_timer workflow_key is required".into()))?;
    let wf_key = workflow_key_from_proto(wf_proto);
    wf_key
        .validate()
        .map_err(|error| corrupt_key("due_timer_workflow", error))?;
    if normalized_namespace(&wf_key.namespace) != normalized_namespace(&timer_key.namespace)
        || wf_key.workflow_id != timer_key.workflow_id
        || wf_key.run_id != timer_key.run_id
    {
        return Err(StoreError::CorruptRecord(
            "due_timer workflow_key does not match timer key".into(),
        ));
    }
    if entry.fire_at != record.fire_at {
        return Err(StoreError::CorruptRecord(
            "due_timer fire_at does not match embedded record".into(),
        ));
    }
    let expected_path = due_entry_path(&timer_key)?;
    ensure_path("due_timer", expected_path, storage_path)?;
    Ok(timer_key)
}

fn corrupt_key(record_kind: &str, error: StoreError) -> StoreError {
    StoreError::CorruptRecord(format!("{record_kind} payload has invalid key: {error}"))
}

fn corrupt_decode(record_kind: &str, path: &str, error: prost::DecodeError) -> StoreError {
    StoreError::CorruptRecord(format!("decode {record_kind} payload at {path}: {error}"))
}

fn ensure_path(record_kind: &str, actual: String, expected: &str) -> Result<(), StoreError> {
    if actual != expected {
        return Err(StoreError::CorruptRecord(format!(
            "{record_kind} payload key does not match its object location"
        )));
    }
    Ok(())
}

fn ensure_workflow_key(
    record_kind: &str,
    actual: &WorkflowKey,
    expected: &WorkflowKey,
) -> Result<(), StoreError> {
    if normalized_namespace(&actual.namespace) != normalized_namespace(&expected.namespace)
        || actual.workflow_id != expected.workflow_id
        || actual.run_id != expected.run_id
    {
        return Err(StoreError::CorruptRecord(format!(
            "{record_kind} payload key does not match requested key"
        )));
    }
    Ok(())
}

fn ensure_activity_key(actual: &ActivityKey, expected: &ActivityKey) -> Result<(), StoreError> {
    if normalized_namespace(&actual.namespace) != normalized_namespace(&expected.namespace)
        || actual.workflow_id != expected.workflow_id
        || actual.run_id != expected.run_id
        || actual.activity_id != expected.activity_id
    {
        return Err(StoreError::CorruptRecord(
            "activity payload key does not match requested key".into(),
        ));
    }
    Ok(())
}

fn ensure_timer_key(actual: &TimerKey, expected: &TimerKey) -> Result<(), StoreError> {
    if normalized_namespace(&actual.namespace) != normalized_namespace(&expected.namespace)
        || actual.workflow_id != expected.workflow_id
        || actual.run_id != expected.run_id
        || actual.timer_id != expected.timer_id
    {
        return Err(StoreError::CorruptRecord(
            "timer payload key does not match requested key".into(),
        ));
    }
    Ok(())
}

fn ensure_event_key(actual: &EventKey, expected: &EventKey) -> Result<(), StoreError> {
    if normalized_namespace(&actual.namespace) != normalized_namespace(&expected.namespace)
        || actual.workflow_id != expected.workflow_id
        || actual.run_id != expected.run_id
        || actual.event_id != expected.event_id
    {
        return Err(StoreError::CorruptRecord(
            "event payload key does not match requested key".into(),
        ));
    }
    Ok(())
}

fn ensure_claim_key(actual: &ClaimKey, expected: &ClaimKey) -> Result<(), StoreError> {
    if normalized_namespace(&actual.namespace) != normalized_namespace(&expected.namespace)
        || actual.workflow_id != expected.workflow_id
        || actual.run_id != expected.run_id
        || actual.claim_id != expected.claim_id
    {
        return Err(StoreError::CorruptRecord(
            "claim payload key does not match requested key".into(),
        ));
    }
    Ok(())
}

fn workflow_record_key(record: &v1::WorkflowRecord) -> Result<WorkflowKey, StoreError> {
    if record.schema_version != v1::RecordSchemaVersion::Workflow as i32 {
        return Err(StoreError::CorruptRecord(format!(
            "workflow payload has schema_version {}, want {}",
            record.schema_version,
            v1::RecordSchemaVersion::Workflow as i32
        )));
    }
    let proto = record
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("workflow payload key is required".into()))?;
    let key = workflow_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("workflow", error))?;
    if let Some(order_time) = record.run_order_time.as_ref() {
        let _ = system_time_from_proto("workflow run_order_time", order_time)?;
    }
    Ok(key)
}

/// Validate a workflow record payload against an optional requested key.
pub fn validate_workflow_record(
    record: &v1::WorkflowRecord,
    expected: Option<&WorkflowKey>,
) -> Result<WorkflowKey, StoreError> {
    let actual = workflow_record_key(record)?;
    if let Some(expected) = expected {
        ensure_workflow_key("workflow", &actual, expected)?;
    }
    Ok(actual)
}

/// Validate an activity record payload against an optional requested key.
pub fn validate_activity_record(
    record: &v1::ActivityRecord,
    expected: Option<&ActivityKey>,
) -> Result<ActivityKey, StoreError> {
    let actual = activity_record_key(record)?;
    if let Some(expected) = expected {
        ensure_activity_key(&actual, expected)?;
    }
    Ok(actual)
}

/// Validate a timer record payload against an optional requested key.
pub fn validate_timer_record(
    record: &v1::TimerRecord,
    expected: Option<&TimerKey>,
) -> Result<TimerKey, StoreError> {
    let actual = timer_record_key(record)?;
    if let Some(expected) = expected {
        ensure_timer_key(&actual, expected)?;
    }
    Ok(actual)
}

/// Validate an event record payload against an optional requested key.
pub fn validate_event_record(
    record: &v1::EventRecord,
    expected: Option<&EventKey>,
) -> Result<EventKey, StoreError> {
    let actual = event_record_key(record)?;
    if let Some(expected) = expected {
        ensure_event_key(&actual, expected)?;
    }
    Ok(actual)
}

/// Validate an application event-delivery payload (requires payload and valid `received_at`).
pub fn validate_event_delivery_record(
    record: &v1::EventRecord,
    expected: Option<&EventKey>,
) -> Result<EventKey, StoreError> {
    let actual = validate_event_record(record, expected)?;
    if record.payload.is_none() {
        return Err(StoreError::CorruptRecord(
            "event delivery payload is required".into(),
        ));
    }
    let received_at = record.received_at.as_ref().ok_or_else(|| {
        StoreError::CorruptRecord("event delivery received_at is required".into())
    })?;
    let _ = system_time_from_proto("event received_at", received_at)?;
    Ok(actual)
}

/// Validate a claim record payload against an optional requested key.
pub fn validate_claim_record(
    record: &v1::ClaimRecord,
    expected: Option<&ClaimKey>,
) -> Result<ClaimKey, StoreError> {
    let actual = claim_record_key(record)?;
    if let Some(expected) = expected {
        ensure_claim_key(&actual, expected)?;
    }
    Ok(actual)
}

/// Validate a due-timer entry returned across a storage or RPC boundary.
pub fn validate_due_timer(
    due: &DueTimer,
    namespace: &str,
    now: SystemTime,
) -> Result<(), StoreError> {
    due.key.validate()?;
    validate_timer_record(&due.record, Some(&due.key))?;
    let wf_key = WorkflowKey {
        namespace: due.key.namespace.clone(),
        workflow_id: due.key.workflow_id.clone(),
        run_id: due.key.run_id.clone(),
    };
    validate_workflow_record(&due.workflow, Some(&wf_key))?;
    if !namespace.is_empty() && normalized_namespace(&due.key.namespace) != namespace {
        return Err(StoreError::CorruptRecord(
            "due timer payload crosses the requested namespace".into(),
        ));
    }
    if due.record.status != v1::TimerStatus::Scheduled as i32 {
        return Err(StoreError::CorruptRecord(
            "due timer payload is not scheduled".into(),
        ));
    }
    if due.workflow.status != v1::WorkflowStatus::InProgress as i32 {
        return Err(StoreError::CorruptRecord(
            "due timer workflow is not in progress".into(),
        ));
    }
    let fire_at = due
        .record
        .fire_at
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("due timer payload has no fire_at".into()))?;
    if system_time_from_proto("due timer fire_at", fire_at)? > now {
        return Err(StoreError::CorruptRecord(
            "due timer payload fire_at is later than the requested time".into(),
        ));
    }
    Ok(())
}

fn activity_record_key(record: &v1::ActivityRecord) -> Result<ActivityKey, StoreError> {
    if record.schema_version != v1::RecordSchemaVersion::Activity as i32 {
        return Err(StoreError::CorruptRecord(format!(
            "activity payload has schema_version {}, want {}",
            record.schema_version,
            v1::RecordSchemaVersion::Activity as i32
        )));
    }
    let proto = record
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("activity payload key is required".into()))?;
    let key = activity_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("activity", error))?;
    Ok(key)
}

fn timer_record_key(record: &v1::TimerRecord) -> Result<TimerKey, StoreError> {
    if record.schema_version != v1::RecordSchemaVersion::Timer as i32 {
        return Err(StoreError::CorruptRecord(format!(
            "timer payload has schema_version {}, want {}",
            record.schema_version,
            v1::RecordSchemaVersion::Timer as i32
        )));
    }
    let proto = record
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("timer payload key is required".into()))?;
    let key = timer_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("timer", error))?;
    Ok(key)
}

fn event_record_key(record: &v1::EventRecord) -> Result<EventKey, StoreError> {
    if record.schema_version != v1::RecordSchemaVersion::Event as i32 {
        return Err(StoreError::CorruptRecord(format!(
            "event payload has schema_version {}, want {}",
            record.schema_version,
            v1::RecordSchemaVersion::Event as i32
        )));
    }
    let proto = record
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("event payload key is required".into()))?;
    let key = event_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("event", error))?;
    Ok(key)
}

fn claim_record_key(record: &v1::ClaimRecord) -> Result<ClaimKey, StoreError> {
    if record.schema_version != v1::RecordSchemaVersion::Claim as i32 {
        return Err(StoreError::CorruptRecord(format!(
            "claim payload has schema_version {}, want {}",
            record.schema_version,
            v1::RecordSchemaVersion::Claim as i32
        )));
    }
    let proto = record
        .key
        .as_ref()
        .ok_or_else(|| StoreError::CorruptRecord("claim payload key is required".into()))?;
    let key = claim_key_from_proto(proto);
    key.validate()
        .map_err(|error| corrupt_key("claim", error))?;
    Ok(key)
}

#[async_trait]
impl Store for OpenDALStore {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        Ok(v1::GetStoreCapabilitiesResponse {
            claim_capability: self.claim_capability as i32,
            event_delivery_capability: self.event_delivery_capability as i32,
            fenced_execution_capability: v1::FencedExecutionCapability::Unsupported as i32,
            fenced_execution_store_incarnation: String::new(),
        })
    }

    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        let path = key.path()?;
        match read_optional(&self.op, &path).await? {
            None => Ok(None),
            Some(bytes) => {
                let record = v1::WorkflowRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("workflow", &path, error))?;
                let actual = workflow_record_key(&record)?;
                ensure_workflow_key("workflow", &actual, key)?;
                Ok(Some(record))
            }
        }
    }

    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        let key = workflow_record_key(record)?;
        write_bytes(&self.op, &key.path()?, &record.encode_to_vec()).await?;
        if matches!(
            v1::WorkflowStatus::try_from(record.status),
            Ok(v1::WorkflowStatus::InProgress
                | v1::WorkflowStatus::Completed
                | v1::WorkflowStatus::Failed)
        ) {
            self.put_latest_pointer(record).await?;
        }
        Ok(())
    }

    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        let Some(pointer) = self.read_latest_pointer_raw(namespace, workflow_id).await? else {
            return Ok(None);
        };
        let pointer_key = pointer
            .key
            .as_ref()
            .map(workflow_key_from_proto)
            .ok_or_else(|| StoreError::CorruptRecord("latest pointer key is required".into()))?;
        let workflow = self.get_workflow(&pointer_key).await?;
        if !validate_latest_pointer_reference(&pointer, workflow.as_ref())? {
            return Ok(None);
        }
        Ok(Some(pointer))
    }

    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError> {
        if !namespace.is_empty() {
            validate_component("namespace", namespace, true)?;
        }
        if !workflow_id.is_empty() {
            validate_component("workflow_id", workflow_id, true)?;
        }
        let root = match (namespace.is_empty(), workflow_id.is_empty()) {
            (true, _) => format!("{STORAGE_ROOT_PREFIX}/"),
            (false, true) => format!("{STORAGE_ROOT_PREFIX}/{namespace}/"),
            (false, false) => format!("{STORAGE_ROOT_PREFIX}/{namespace}/{workflow_id}/"),
        };
        let paths = walk_binpb(&self.op, &root).await?;
        let mut out = Vec::new();
        for path in paths {
            if !is_workflow_object(&path) {
                continue;
            }
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let record = v1::WorkflowRecord::decode(bytes)
                .map_err(|error| corrupt_decode("workflow", &path, error))?;
            let key = workflow_record_key(&record)?;
            let expected_path = key.path().map_err(|error| corrupt_key("workflow", error))?;
            ensure_path("workflow", expected_path, &path)?;
            if (!namespace.is_empty() && normalized_namespace(&key.namespace) != namespace)
                || (!workflow_id.is_empty() && key.workflow_id != workflow_id)
            {
                continue;
            }
            if status == v1::WorkflowStatus::Unspecified || record.status == status as i32 {
                out.push(record);
            }
        }
        Ok(out)
    }

    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        delete_if_exists(&self.op, &key.path()?).await
    }

    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        key.validate()?;
        // Validate the complete deletion plan before mutating storage. A
        // misplaced/corrupt child must never leave a partially deleted run.
        let claims = self.list_claims(key).await?;
        let activities = self.list_activities(key).await?;
        let timers = self.list_timers(key, v1::TimerStatus::Unspecified).await?;
        let events = self.list_events(key).await?;

        let mut claim_keys = Vec::with_capacity(claims.len());
        for claim in claims {
            claim_keys.push(claim_record_key(&claim)?);
        }
        let mut activity_keys = Vec::with_capacity(activities.len());
        for activity in activities {
            activity_keys.push(activity_record_key(&activity)?);
        }
        let mut timer_keys = Vec::with_capacity(timers.len());
        for timer in timers {
            timer_keys.push(timer_record_key(&timer)?);
        }
        let mut event_keys = Vec::with_capacity(events.len());
        for event in events {
            event_keys.push(event_record_key(&event)?);
        }

        let mut deleted = 0u32;
        for claim_key in claim_keys {
            if self.delete_claim(&claim_key).await? {
                deleted += 1;
            }
        }
        for activity_key in activity_keys {
            if self.delete_activity(&activity_key).await? {
                deleted += 1;
            }
        }
        for timer_key in timer_keys {
            if self.delete_timer(&timer_key).await? {
                deleted += 1;
            }
        }
        for event_key in event_keys {
            if self.delete_event(&event_key).await? {
                deleted += 1;
            }
        }
        if self.delete_workflow(key).await? {
            deleted += 1;
        }
        Ok(deleted)
    }

    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        let path = key.path()?;
        match read_optional(&self.op, &path).await? {
            None => Ok(None),
            Some(bytes) => {
                let record = v1::ActivityRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("activity", &path, error))?;
                let actual = activity_record_key(&record)?;
                ensure_activity_key(&actual, key)?;
                Ok(Some(record))
            }
        }
    }

    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        let key = activity_record_key(record)?;
        write_bytes(&self.op, &key.path()?, &record.encode_to_vec()).await
    }

    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        key.validate()?;
        let dir = ActivityKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            activity_id: "placeholder".into(),
        }
        .dir_path()?;
        let paths = walk_binpb(&self.op, &dir).await?;
        let mut out = Vec::new();
        for path in paths {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let record = v1::ActivityRecord::decode(bytes)
                .map_err(|error| corrupt_decode("activity", &path, error))?;
            let actual = activity_record_key(&record)?;
            let actual_run = WorkflowKey {
                namespace: actual.namespace.clone(),
                workflow_id: actual.workflow_id.clone(),
                run_id: actual.run_id.clone(),
            };
            ensure_workflow_key("activity", &actual_run, key)?;
            let expected_path = actual
                .path()
                .map_err(|error| corrupt_key("activity", error))?;
            ensure_path("activity", expected_path, &path)?;
            out.push(record);
        }
        Ok(out)
    }

    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        delete_if_exists(&self.op, &key.path()?).await
    }

    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        let ledger = self.read_due_entry(key).await?;
        let canonical = self.read_canonical_timer(key).await;
        match (ledger, canonical) {
            (None, Err(err)) => Err(err),
            (None, Ok(record)) => Ok(record),
            (Some(entry), canonical_res) => {
                let prepared = entry
                    .record
                    .ok_or_else(|| StoreError::CorruptRecord("due_timer missing record".into()))?;
                if prepared.status == v1::TimerStatus::Canceled as i32 {
                    return Ok(None);
                }
                if let Ok(Some(record)) = canonical_res
                    && record.encode_to_vec() == prepared.encode_to_vec()
                {
                    return Ok(Some(record));
                }
                Ok(Some(prepared))
            }
        }
    }

    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        let key = timer_record_key(record)?;
        self.write_due_entry(record).await?;
        write_bytes(&self.op, &key.path()?, &record.encode_to_vec()).await
    }

    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        key.validate()?;
        let mut shadows: BTreeMap<TimerKey, v1::TimerRecord> = BTreeMap::new();
        let ledger_root = due_run_root(key)?;
        for path in walk_binpb(&self.op, &ledger_root).await? {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let entry = v1::DueTimerEntry::decode(bytes)
                .map_err(|error| corrupt_decode("due_timer", &path, error))?;
            let timer_key = validate_due_entry(&entry, None, Some(key), None, &path)?;
            if let Some(record) = entry.record {
                shadows.insert(timer_key, record);
            }
        }

        let mut records: BTreeMap<TimerKey, v1::TimerRecord> = BTreeMap::new();
        let dir = TimerKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            timer_id: "placeholder".into(),
        }
        .dir_path()?;
        for path in walk_binpb(&self.op, &dir).await? {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let parsed = (|| -> Result<(TimerKey, v1::TimerRecord), StoreError> {
                let record = v1::TimerRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("timer", &path, error))?;
                let actual = timer_record_key(&record)?;
                let actual_run = WorkflowKey {
                    namespace: actual.namespace.clone(),
                    workflow_id: actual.workflow_id.clone(),
                    run_id: actual.run_id.clone(),
                };
                ensure_workflow_key("timer", &actual_run, key)?;
                let expected_path = actual.path().map_err(|error| corrupt_key("timer", error))?;
                ensure_path("timer", expected_path, &path)?;
                Ok((actual, record))
            })();
            match parsed {
                Ok((actual, record)) => {
                    records.insert(actual, record);
                }
                Err(err) => {
                    let has_shadow = shadows
                        .keys()
                        .any(|tk| tk.path().ok().as_deref() == Some(path.as_str()));
                    if !has_shadow {
                        return Err(err);
                    }
                }
            }
        }

        for (timer_key, shadow_record) in shadows {
            if shadow_record.status == v1::TimerStatus::Canceled as i32 {
                records.remove(&timer_key);
            } else {
                records.insert(timer_key, shadow_record);
            }
        }

        Ok(records
            .into_values()
            .filter(|record| {
                status == v1::TimerStatus::Unspecified || record.status == status as i32
            })
            .collect())
    }

    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        key.validate()?;
        let canonical = self.read_canonical_timer(key).await.ok().flatten();
        let canonical_exists = match self.op.stat(&key.path()?).await {
            Ok(_) => true,
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        let ledger = self.read_due_entry(key).await?;
        let ledger_live = ledger
            .as_ref()
            .and_then(|e| e.record.as_ref())
            .is_some_and(|r| r.status != v1::TimerStatus::Canceled as i32);
        if !canonical_exists && !ledger_live {
            return Ok(false);
        }

        let mut tombstone = if let Some(record) = canonical {
            record
        } else if let Some(record) = ledger.as_ref().and_then(|e| e.record.clone())
            && record.status != v1::TimerStatus::Canceled as i32
        {
            record
        } else {
            v1::TimerRecord {
                schema_version: v1::RecordSchemaVersion::Timer as i32,
                key: Some(key.to_proto()),
                ..Default::default()
            }
        };
        tombstone.status = v1::TimerStatus::Canceled as i32;
        tombstone.fired_at = None;
        self.write_due_entry(&tombstone).await?;
        let _ = delete_if_exists(&self.op, &key.path()?).await?;
        Ok(canonical_exists || ledger.is_some())
    }

    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        let path = key.path()?;
        match read_optional(&self.op, &path).await? {
            None => Ok(None),
            Some(bytes) => {
                let record = v1::EventRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("event", &path, error))?;
                let actual = event_record_key(&record)?;
                ensure_event_key(&actual, key)?;
                Ok(Some(record))
            }
        }
    }

    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        let key = event_record_key(record)?;
        write_bytes(&self.op, &key.path()?, &record.encode_to_vec()).await
    }

    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        if self.event_delivery_capability != v1::EventDeliveryCapability::CreateOnly {
            return Err(StoreError::Unsupported(
                "OpenDAL backend does not support atomic event delivery".into(),
            ));
        }
        let key = event_record_key(record)?;
        if record.payload.is_none() {
            return Err(StoreError::CorruptRecord(
                "event delivery payload is required".into(),
            ));
        }
        let received_at = record.received_at.as_ref().ok_or_else(|| {
            StoreError::CorruptRecord("event delivery received_at is required".into())
        })?;
        let _ = system_time_from_proto("event received_at", received_at)?;

        let path = key.path()?;
        match self
            .op
            .write_with(&path, record.encode_to_vec())
            .if_not_exists(true)
            .await
        {
            Ok(_) => Ok(v1::EventDeliveryDisposition::Created),
            Err(error)
                if matches!(
                    error.kind(),
                    opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch
                ) =>
            {
                let existing = self.get_event(&key).await?.ok_or_else(|| {
                    StoreError::CorruptRecord(
                        "conditional event create reported an existing object that could not be read"
                            .into(),
                    )
                })?;
                if existing.payload.is_none() {
                    return Err(StoreError::CorruptRecord(
                        "existing event payload is missing".into(),
                    ));
                }
                let existing_received_at = existing.received_at.as_ref().ok_or_else(|| {
                    StoreError::CorruptRecord("existing event received_at is missing".into())
                })?;
                let _ = system_time_from_proto("existing event received_at", existing_received_at)?;

                let same_payload = existing.payload.as_ref().map(|p| (&p.type_url, &p.value))
                    == record.payload.as_ref().map(|p| (&p.type_url, &p.value));
                if same_payload {
                    Ok(v1::EventDeliveryDisposition::Idempotent)
                } else {
                    Err(StoreError::EventConflict(format!(
                        "event {:?}/{:?}/{:?} already contains a different payload",
                        key.workflow_id, key.run_id, key.event_id
                    )))
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        key.validate()?;
        let dir = EventKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            event_id: "placeholder".into(),
        }
        .dir_path()?;
        let paths = walk_binpb(&self.op, &dir).await?;
        let mut out = Vec::new();
        for path in paths {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let record = v1::EventRecord::decode(bytes)
                .map_err(|error| corrupt_decode("event", &path, error))?;
            let actual = event_record_key(&record)?;
            let actual_run = WorkflowKey {
                namespace: actual.namespace.clone(),
                workflow_id: actual.workflow_id.clone(),
                run_id: actual.run_id.clone(),
            };
            ensure_workflow_key("event", &actual_run, key)?;
            let expected_path = actual.path().map_err(|error| corrupt_key("event", error))?;
            ensure_path("event", expected_path, &path)?;
            out.push(record);
        }
        Ok(out)
    }

    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        delete_if_exists(&self.op, &key.path()?).await
    }

    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        let path = key.path()?;
        match read_optional(&self.op, &path).await? {
            None => Ok(None),
            Some(bytes) => {
                let record = v1::ClaimRecord::decode(bytes)
                    .map_err(|error| corrupt_decode("claim", &path, error))?;
                let actual = claim_record_key(&record)?;
                ensure_claim_key(&actual, key)?;
                Ok(Some(record))
            }
        }
    }

    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        if self.claim_capability == v1::ClaimCapability::NoClaims {
            return Err(StoreError::Unsupported(
                "OpenDAL backend does not support atomic create-if-absent claims".into(),
            ));
        }
        let key = claim_record_key(record)?;
        let path = key.path()?;
        match self
            .op
            .write_with(&path, record.encode_to_vec())
            .if_not_exists(true)
            .await
        {
            Ok(_) => Ok(true),
            Err(error)
                if matches!(
                    error.kind(),
                    opendal::ErrorKind::AlreadyExists | opendal::ErrorKind::ConditionNotMatch
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        key.validate()?;
        let dir = ClaimKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            claim_id: "placeholder".into(),
        }
        .dir_path()?;
        let paths = walk_binpb(&self.op, &dir).await?;
        let mut out = Vec::new();
        for path in paths {
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let record = v1::ClaimRecord::decode(bytes)
                .map_err(|error| corrupt_decode("claim", &path, error))?;
            let actual = claim_record_key(&record)?;
            let actual_run = WorkflowKey {
                namespace: actual.namespace.clone(),
                workflow_id: actual.workflow_id.clone(),
                run_id: actual.run_id.clone(),
            };
            ensure_workflow_key("claim", &actual_run, key)?;
            let expected_path = actual.path().map_err(|error| corrupt_key("claim", error))?;
            ensure_path("claim", expected_path, &path)?;
            out.push(record);
        }
        Ok(out)
    }

    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError> {
        delete_if_exists(&self.op, &key.path()?).await
    }

    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        if max_age.is_zero() {
            return Err(StoreError::InvalidKey("max_age must be > 0".into()));
        }
        let cutoff = now
            .checked_sub(max_age)
            .ok_or_else(|| StoreError::InvalidKey("max_age precedes the system epoch".into()))?;
        let completed = self
            .list_workflows(namespace, "", v1::WorkflowStatus::Completed)
            .await?;
        let mut deleted = 0u32;
        for record in completed {
            let completed_at = match &record.completed_at {
                Some(ts) => system_time_from_proto("workflow completed_at", ts)?,
                None => continue,
            };
            if completed_at > cutoff {
                continue;
            }
            let key = workflow_record_key(&record)?;
            self.delete_run(&key).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let namespaces = if namespace.is_empty() {
            discover_namespaces(&self.op).await?
        } else {
            validate_component("namespace", namespace, true)?;
            vec![namespace.to_string()]
        };
        let mut out = Vec::new();
        for ns in namespaces {
            out.extend(self.due_timers_in_namespace(&ns, now).await?);
        }
        out.sort_by(|a, b| {
            let a_fire = a
                .record
                .fire_at
                .as_ref()
                .and_then(|ts| system_time_from_proto("fire_at", ts).ok())
                .unwrap_or(UNIX_EPOCH);
            let b_fire = b
                .record
                .fire_at
                .as_ref()
                .and_then(|ts| system_time_from_proto("fire_at", ts).ok())
                .unwrap_or(UNIX_EPOCH);
            a_fire
                .cmp(&b_fire)
                .then_with(|| a.key.namespace.cmp(&b.key.namespace))
                .then_with(|| a.key.workflow_id.cmp(&b.key.workflow_id))
                .then_with(|| a.key.run_id.cmp(&b.key.run_id))
                .then_with(|| a.key.timer_id.cmp(&b.key.timer_id))
        });
        Ok(out)
    }
}

#[derive(Debug, Clone, Copy)]
enum OrderField {
    CreatedAt,
    CompletedAt,
}

#[derive(Debug, Clone, Copy)]
struct ParsedOrderBy {
    field: OrderField,
    descending: bool,
}

fn parse_order_by(raw: &str) -> Result<Option<ParsedOrderBy>, StoreError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() > 2 {
        return Err(StoreError::InvalidKey(format!(
            "unsupported order_by {raw:?}"
        )));
    }
    let field = match parts[0] {
        "created_at" => OrderField::CreatedAt,
        "completed_at" => OrderField::CompletedAt,
        _ => {
            return Err(StoreError::InvalidKey(format!(
                "unsupported order_by field {:?}",
                parts[0]
            )));
        }
    };
    let descending = match parts.get(1).copied() {
        None | Some("asc") | Some("ASC") => false,
        Some("desc") | Some("DESC") => true,
        Some(dir) => {
            return Err(StoreError::InvalidKey(format!(
                "unsupported order_by direction {dir:?}"
            )));
        }
    };
    Ok(Some(ParsedOrderBy { field, descending }))
}

fn parse_page_window(
    page_size: i32,
    page_token: &str,
) -> Result<(usize, Option<usize>), StoreError> {
    if page_size < 0 {
        return Err(StoreError::InvalidKey("page_size must be >= 0".into()));
    }
    let offset = if page_token.trim().is_empty() {
        0
    } else {
        page_token
            .trim()
            .parse::<usize>()
            .map_err(|_| StoreError::InvalidKey("invalid page_token".into()))?
    };
    let limit = if page_size == 0 {
        None
    } else {
        Some(page_size as usize)
    };
    Ok((offset, limit))
}

fn timestamp_sort_key(ts: Option<&prost_types::Timestamp>) -> (bool, i64, i32) {
    match ts {
        Some(t) => (true, t.seconds, t.nanos),
        None => (false, i64::MIN, 0),
    }
}

fn paginate<T>(mut items: Vec<T>, offset: usize, limit: Option<usize>) -> (Vec<T>, String) {
    if offset >= items.len() {
        return (Vec::new(), String::new());
    }
    items.drain(..offset);
    match limit {
        Some(limit) if items.len() > limit => {
            items.truncate(limit);
            (items, (offset + limit).to_string())
        }
        _ => (items, String::new()),
    }
}

#[async_trait]
impl QueryStore for OpenDALStore {
    async fn query_workflows(
        &self,
        request: &v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, StoreError> {
        let order = parse_order_by(&request.order_by)?;
        let (offset, limit) = parse_page_window(request.page_size, &request.page_token)?;
        let status = v1::WorkflowStatus::try_from(request.status).map_err(|_| {
            StoreError::InvalidKey(format!("unknown workflow status {}", request.status))
        })?;
        let mut records = self
            .list_workflows(&request.namespace, &request.workflow_id, status)
            .await?;

        records.sort_by(|a, b| {
            let cmp = match order {
                Some(ParsedOrderBy {
                    field: OrderField::CreatedAt,
                    descending,
                }) => {
                    let ord = timestamp_sort_key(a.created_at.as_ref())
                        .cmp(&timestamp_sort_key(b.created_at.as_ref()));
                    if descending { ord.reverse() } else { ord }
                }
                Some(ParsedOrderBy {
                    field: OrderField::CompletedAt,
                    descending,
                }) => {
                    let ord = timestamp_sort_key(a.completed_at.as_ref())
                        .cmp(&timestamp_sort_key(b.completed_at.as_ref()));
                    if descending { ord.reverse() } else { ord }
                }
                None => std::cmp::Ordering::Equal,
            };
            cmp.then_with(|| {
                let ak = a.key.as_ref();
                let bk = b.key.as_ref();
                (
                    ak.map(|k| k.namespace.as_str()).unwrap_or(""),
                    ak.map(|k| k.workflow_id.as_str()).unwrap_or(""),
                    ak.map(|k| k.run_id.as_str()).unwrap_or(""),
                )
                    .cmp(&(
                        bk.map(|k| k.namespace.as_str()).unwrap_or(""),
                        bk.map(|k| k.workflow_id.as_str()).unwrap_or(""),
                        bk.map(|k| k.run_id.as_str()).unwrap_or(""),
                    ))
            })
        });

        let (page, next_page_token) = paginate(records, offset, limit);
        Ok(v1::ListWorkflowsResponse {
            records: page,
            next_page_token,
        })
    }

    async fn query_activities(
        &self,
        request: &v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, StoreError> {
        if !request.namespace.is_empty() {
            validate_component("namespace", &request.namespace, true)?;
        }
        if !request.workflow_id.is_empty() {
            validate_component("workflow_id", &request.workflow_id, true)?;
        }
        if !request.run_id.is_empty() {
            validate_component("run_id", &request.run_id, false)?;
        }
        let order = parse_order_by(&request.order_by)?;
        let (offset, limit) = parse_page_window(request.page_size, &request.page_token)?;
        let status = v1::ActivityStatus::try_from(request.status).map_err(|_| {
            StoreError::InvalidKey(format!("unknown activity status {}", request.status))
        })?;

        let root = match (
            request.namespace.is_empty(),
            request.workflow_id.is_empty(),
            request.run_id.is_empty(),
        ) {
            (true, _, _) => format!("{STORAGE_ROOT_PREFIX}/"),
            (false, true, _) => format!("{STORAGE_ROOT_PREFIX}/{}/", request.namespace),
            (false, false, true) => {
                format!(
                    "{STORAGE_ROOT_PREFIX}/{}/{}/",
                    request.namespace, request.workflow_id
                )
            }
            (false, false, false) => format!(
                "{STORAGE_ROOT_PREFIX}/{}/{}/{}/activity/",
                request.namespace, request.workflow_id, request.run_id
            ),
        };
        let paths = walk_binpb(&self.op, &root).await?;
        let mut records = Vec::new();
        for path in paths {
            if !is_activity_object(&path) {
                continue;
            }
            let Some(bytes) = read_optional(&self.op, &path).await? else {
                continue;
            };
            let record = v1::ActivityRecord::decode(bytes)
                .map_err(|error| corrupt_decode("activity", &path, error))?;
            let key = activity_record_key(&record)?;
            let expected_path = key.path().map_err(|error| corrupt_key("activity", error))?;
            ensure_path("activity", expected_path, &path)?;
            if (!request.namespace.is_empty()
                && normalized_namespace(&key.namespace) != request.namespace)
                || (!request.workflow_id.is_empty() && key.workflow_id != request.workflow_id)
                || (!request.run_id.is_empty() && key.run_id != request.run_id)
            {
                continue;
            }
            if status == v1::ActivityStatus::Unspecified || record.status == status as i32 {
                records.push(record);
            }
        }

        records.sort_by(|a, b| {
            let cmp = match order {
                Some(ParsedOrderBy {
                    field: OrderField::CreatedAt,
                    descending,
                }) => {
                    let ord = timestamp_sort_key(a.created_at.as_ref())
                        .cmp(&timestamp_sort_key(b.created_at.as_ref()));
                    if descending { ord.reverse() } else { ord }
                }
                Some(ParsedOrderBy {
                    field: OrderField::CompletedAt,
                    descending,
                }) => {
                    let ord = timestamp_sort_key(a.completed_at.as_ref())
                        .cmp(&timestamp_sort_key(b.completed_at.as_ref()));
                    if descending { ord.reverse() } else { ord }
                }
                None => std::cmp::Ordering::Equal,
            };
            cmp.then_with(|| {
                let ak = a.key.as_ref();
                let bk = b.key.as_ref();
                (
                    ak.map(|k| k.namespace.as_str()).unwrap_or(""),
                    ak.map(|k| k.workflow_id.as_str()).unwrap_or(""),
                    ak.map(|k| k.run_id.as_str()).unwrap_or(""),
                    ak.map(|k| k.activity_id.as_str()).unwrap_or(""),
                )
                    .cmp(&(
                        bk.map(|k| k.namespace.as_str()).unwrap_or(""),
                        bk.map(|k| k.workflow_id.as_str()).unwrap_or(""),
                        bk.map(|k| k.run_id.as_str()).unwrap_or(""),
                        bk.map(|k| k.activity_id.as_str()).unwrap_or(""),
                    ))
            })
        });

        let (page, next_page_token) = paginate(records, offset, limit);
        Ok(v1::RecordQueryServiceListActivitiesResponse {
            records: page,
            next_page_token,
        })
    }

    async fn query_sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        self.sweep(namespace, now, max_age).await
    }

    async fn query_due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        self.due_timers(namespace, now).await
    }
}

// ---------------------------------------------------------------------------
// Proto key conversions. Object paths are never parsed back into identity.
// ---------------------------------------------------------------------------

pub fn workflow_key_from_proto(k: &v1::WorkflowKey) -> WorkflowKey {
    WorkflowKey {
        namespace: if k.namespace.is_empty() {
            DEFAULT_NAMESPACE.into()
        } else {
            k.namespace.clone()
        },
        workflow_id: k.workflow_id.clone(),
        run_id: k.run_id.clone(),
    }
}

pub fn activity_key_from_proto(k: &v1::ActivityKey) -> ActivityKey {
    ActivityKey {
        namespace: if k.namespace.is_empty() {
            DEFAULT_NAMESPACE.into()
        } else {
            k.namespace.clone()
        },
        workflow_id: k.workflow_id.clone(),
        run_id: k.run_id.clone(),
        activity_id: k.activity_id.clone(),
    }
}

pub fn timer_key_from_proto(k: &v1::TimerKey) -> TimerKey {
    TimerKey {
        namespace: if k.namespace.is_empty() {
            DEFAULT_NAMESPACE.into()
        } else {
            k.namespace.clone()
        },
        workflow_id: k.workflow_id.clone(),
        run_id: k.run_id.clone(),
        timer_id: k.timer_id.clone(),
    }
}

pub fn event_key_from_proto(k: &v1::EventKey) -> EventKey {
    EventKey {
        namespace: if k.namespace.is_empty() {
            DEFAULT_NAMESPACE.into()
        } else {
            k.namespace.clone()
        },
        workflow_id: k.workflow_id.clone(),
        run_id: k.run_id.clone(),
        event_id: k.event_id.clone(),
    }
}

pub fn claim_key_from_proto(k: &v1::ClaimKey) -> ClaimKey {
    ClaimKey {
        namespace: if k.namespace.is_empty() {
            DEFAULT_NAMESPACE.into()
        } else {
            k.namespace.clone()
        },
        workflow_id: k.workflow_id.clone(),
        run_id: k.run_id.clone(),
        claim_id: k.claim_id.clone(),
    }
}

/// Seconds of 0001-01-01T00:00:00Z and 9999-12-31T23:59:59Z, the range
/// `google.protobuf.Timestamp` allows (Go's `CheckValid`).
const MIN_TIMESTAMP_SECONDS: i64 = -62_135_596_800;
const MAX_TIMESTAMP_SECONDS: i64 = 253_402_300_799;

/// Whether `timestamp` is inside the protobuf range with normalized nanos.
fn timestamp_is_valid(timestamp: &prost_types::Timestamp) -> bool {
    (MIN_TIMESTAMP_SECONDS..=MAX_TIMESTAMP_SECONDS).contains(&timestamp.seconds)
        && (0..1_000_000_000).contains(&timestamp.nanos)
}

pub fn system_time_from_proto(
    name: &str,
    ts: &prost_types::Timestamp,
) -> Result<SystemTime, StoreError> {
    if !timestamp_is_valid(ts) {
        return Err(StoreError::CorruptRecord(format!(
            "{name} is not a valid protobuf timestamp"
        )));
    }
    let nanos = Duration::from_nanos(ts.nanos as u64);
    let base = if ts.seconds >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(ts.seconds as u64))
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(ts.seconds.unsigned_abs()))
    };
    base.and_then(|t| t.checked_add(nanos))
        .ok_or_else(|| StoreError::CorruptRecord(format!("{name} is outside SystemTime range")))
}

/// Convert a non-negative `google.protobuf.Duration` into a [`Duration`].
pub fn duration_from_proto(name: &str, d: &prost_types::Duration) -> Result<Duration, StoreError> {
    if d.seconds < 0 || d.nanos < 0 || d.nanos >= 1_000_000_000 {
        return Err(StoreError::CorruptRecord(format!(
            "{name} is not a valid non-negative protobuf duration"
        )));
    }
    Ok(Duration::new(d.seconds as u64, d.nanos as u32))
}

/// Build a `google.protobuf.Duration` from a Rust [`Duration`].
pub fn proto_duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.as_secs().min(i64::MAX as u64) as i64,
        nanos: d.subsec_nanos() as i32,
    }
}

/// Helper: build a `prost_types::Timestamp` from a `SystemTime`. Exposed so
/// tests and benchmarks can construct records without depending on prost
/// directly.
pub fn proto_timestamp(t: SystemTime) -> prost_types::Timestamp {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => prost_types::Timestamp {
            seconds: d.as_secs().min(i64::MAX as u64) as i64,
            nanos: d.subsec_nanos() as i32,
        },
        Err(err) => {
            let d = err.duration();
            let secs = d.as_secs().min(i64::MAX as u64) as i64;
            let nanos = d.subsec_nanos() as i32;
            if nanos == 0 {
                prost_types::Timestamp {
                    seconds: -secs,
                    nanos: 0,
                }
            } else {
                prost_types::Timestamp {
                    seconds: -secs - 1,
                    nanos: 1_000_000_000 - nanos,
                }
            }
        }
    }
}
