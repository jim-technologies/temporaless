//! ConnectRPC HTTP client ([`ConnectStore`]) and reusable Axum service
//! routers ([`RecordStoreService`], [`RecordQueryService`]).
//!
//! Wire semantics match Go (`adapters/go/connectstore`) and Python
//! (`temporaless.connectstore`):
//! - Unary ConnectRPC paths `POST /temporaless.v1.RecordStoreService/<Method>`
//!   and `POST /temporaless.v1.RecordQueryService/<Method>`
//! - Both binary protobuf (`application/proto`) and canonical ProtoJSON
//!   (`application/json`) on server handlers; binary protobuf on [`ConnectStore`]
//! - Structured Connect error envelopes including `EventDeliveryErrorDetail`
//!   details on `DeliverEvent` precondition failures
//! - Trust-boundary record and key validation on both client and server sides
//! - Case-insensitive RFC 9110 §11.4 `Bearer` auth with constant-time comparison
//!   and RFC 6750 §3 `WWW-Authenticate` challenges via [`with_bearer_auth`]

use std::fmt;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::{StatusCode, header::CONTENT_TYPE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use base64::Engine as _;
use prost::{Message, Name};
use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::fenced::{
    DEFAULT_MAX_EXECUTION_BATCH_BYTES, validate_acquire_request, validate_acquire_response,
    validate_apply_mutations_request, validate_apply_mutations_response,
    validate_fenced_execution_capabilities, validate_get_operation_request,
    validate_get_operation_response, validate_release_request, validate_release_response,
    validate_renew_request, validate_renew_response,
};
use crate::storage::{
    ActivityKey, ClaimKey, DueTimer, EventKey, QueryStore, Store, StoreError, TimerKey,
    WorkflowKey, activity_key_from_proto, claim_key_from_proto, duration_from_proto,
    event_key_from_proto, normalized_namespace, proto_duration, proto_timestamp,
    system_time_from_proto, timer_key_from_proto, validate_activity_record, validate_claim_record,
    validate_component, validate_due_timer, validate_event_delivery_record, validate_event_record,
    validate_latest_pointer, validate_latest_pointer_reference, validate_timer_record,
    validate_workflow_record, workflow_key_from_proto,
};
use crate::v1;

pub const RECORD_STORE_SERVICE: &str = "temporaless.v1.RecordStoreService";
pub const RECORD_QUERY_SERVICE: &str = "temporaless.v1.RecordQueryService";
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 8 << 20;
pub const DEFAULT_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const CONNECT_PROTOCOL_VERSION_HEADER: &str = "connect-protocol-version";
const CONNECT_TIMEOUT_MS_HEADER: &str = "connect-timeout-ms";
const EVENT_DELIVERY_ERROR_DETAIL_TYPE: &str = "temporaless.v1.EventDeliveryErrorDetail";

/// All unary RPC method names on `temporaless.v1.RecordStoreService`.
pub const RECORD_STORE_METHODS: &[&str] = &[
    "GetStoreCapabilities",
    "AcquireExecution",
    "RenewExecution",
    "ReleaseExecution",
    "ApplyExecutionMutations",
    "GetExecutionOperation",
    "GetWorkflow",
    "PutWorkflow",
    "GetLatestWorkflowRun",
    "GetTimer",
    "PutTimer",
    "GetActivity",
    "PutActivity",
    "GetClaim",
    "TryCreateClaim",
    "DeleteClaim",
    "GetEvent",
    "PutEvent",
    "DeliverEvent",
    "ListActivities",
    "ListTimers",
    "ListEvents",
    "ListClaims",
    "DeleteWorkflow",
    "DeleteActivity",
    "DeleteTimer",
    "DeleteEvent",
    "DeleteRun",
    "DueTimers",
];

/// All unary RPC method names on `temporaless.v1.RecordQueryService`.
pub const RECORD_QUERY_METHODS: &[&str] =
    &["ListWorkflows", "ListActivities", "Sweep", "DueTimers"];

const DESCRIPTOR_BYTES: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/temporaless.binpb"));

static DESCRIPTOR_POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(DESCRIPTOR_BYTES).expect("compiled temporaless descriptor set is valid")
});

/// Serialized protobuf `FileDescriptorSet` for `temporaless.v1`.
pub fn descriptor_bytes() -> &'static [u8] {
    DESCRIPTOR_BYTES
}

// ---------------------------------------------------------------------------
// Connect wire errors & codecs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectCode {
    Canceled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

impl ConnectCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Canceled => "canceled",
            Self::Unknown => "unknown",
            Self::InvalidArgument => "invalid_argument",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::NotFound => "not_found",
            Self::AlreadyExists => "already_exists",
            Self::PermissionDenied => "permission_denied",
            Self::ResourceExhausted => "resource_exhausted",
            Self::FailedPrecondition => "failed_precondition",
            Self::Aborted => "aborted",
            Self::OutOfRange => "out_of_range",
            Self::Unimplemented => "unimplemented",
            Self::Internal => "internal",
            Self::Unavailable => "unavailable",
            Self::DataLoss => "data_loss",
            Self::Unauthenticated => "unauthenticated",
        }
    }

    pub fn from_http_status(status: StatusCode) -> Self {
        match status.as_u16() {
            400 => Self::Internal,
            401 => Self::Unauthenticated,
            403 => Self::PermissionDenied,
            404 => Self::Unimplemented,
            429 | 502 | 503 | 504 => Self::Unavailable,
            _ => Self::Unknown,
        }
    }

    pub fn to_http_status(self) -> StatusCode {
        match self {
            Self::Canceled => StatusCode::from_u16(499).unwrap_or(StatusCode::REQUEST_TIMEOUT),
            Self::InvalidArgument | Self::FailedPrecondition | Self::OutOfRange => {
                StatusCode::BAD_REQUEST
            }
            Self::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::AlreadyExists | Self::Aborted => StatusCode::CONFLICT,
            Self::PermissionDenied => StatusCode::FORBIDDEN,
            Self::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            Self::Unimplemented => StatusCode::NOT_IMPLEMENTED,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Unauthenticated => StatusCode::UNAUTHORIZED,
            Self::Unknown | Self::Internal | Self::DataLoss => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireErrorDetail {
    #[serde(rename = "type")]
    detail_type: String,
    value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireErrorEnvelope {
    code: Option<String>,
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    details: Vec<WireErrorDetail>,
}

/// Structured ConnectRPC error returned by [`RecordStoreService`] and
/// [`RecordQueryService`].
#[derive(Debug, Clone)]
pub struct ConnectError {
    pub code: ConnectCode,
    pub message: String,
    details: Vec<WireErrorDetail>,
    http_status_override: Option<StatusCode>,
}

impl ConnectError {
    pub fn new(code: ConnectCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: Vec::new(),
            http_status_override: None,
        }
    }

    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(ConnectCode::InvalidArgument, message)
    }

    pub fn failed_precondition(message: impl Into<String>) -> Self {
        Self::new(ConnectCode::FailedPrecondition, message)
    }

    pub fn unimplemented(message: impl Into<String>) -> Self {
        Self::new(ConnectCode::Unimplemented, message)
    }

    pub fn data_loss(message: impl Into<String>) -> Self {
        Self::new(ConnectCode::DataLoss, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ConnectCode::Internal, message)
    }

    pub fn with_detail<M: Message + Name>(mut self, detail: &M) -> Self {
        let encoded =
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(detail.encode_to_vec());
        self.details.push(WireErrorDetail {
            detail_type: M::full_name(),
            value: encoded,
        });
        self
    }

    fn with_http_status(mut self, status: StatusCode) -> Self {
        self.http_status_override = Some(status);
        self
    }

    fn from_store_error(err: StoreError) -> Self {
        match err {
            StoreError::InvalidKey(msg) | StoreError::InvalidConfig(msg) => {
                Self::invalid_argument(msg)
            }
            StoreError::Unsupported(msg) => Self::unimplemented(msg),
            StoreError::EventConflict(msg) => Self::failed_precondition(msg),
            StoreError::ExecutionBusy(msg) => {
                Self::new(ConnectCode::AlreadyExists, format!("execution_busy: {msg}"))
            }
            StoreError::OperationConflict(msg) => {
                Self::new(ConnectCode::Aborted, format!("operation_conflict: {msg}"))
            }
            StoreError::StoreIncarnationMismatch(msg) => {
                Self::failed_precondition(format!("store_incarnation_mismatch: {msg}"))
            }
            StoreError::FencedRunProtected(msg) => {
                Self::failed_precondition(format!("fenced_run_protected: {msg}"))
            }
            StoreError::TerminalImmutable(msg) => {
                Self::failed_precondition(format!("terminal_immutable: {msg}"))
            }
            StoreError::GenerationExhausted(msg) => {
                Self::failed_precondition(format!("generation_exhausted: {msg}"))
            }
            StoreError::RunRetired(msg) => Self::failed_precondition(format!("run_retired: {msg}")),
            StoreError::ExecutionFence(msg) => {
                Self::failed_precondition(format!("execution_fence: {msg}"))
            }
            StoreError::CorruptRecord(msg) => Self::data_loss(msg),
            StoreError::Remote { code, message } => Self::new(parse_connect_code(&code), message),
            other => Self::internal(other.to_string()),
        }
    }

    fn into_http_response(self) -> Response {
        let status = self
            .http_status_override
            .unwrap_or_else(|| self.code.to_http_status());
        let envelope = WireErrorEnvelope {
            code: Some(self.code.as_str().to_string()),
            message: Some(self.message),
            details: self.details,
        };
        let body = serde_json::to_vec(&envelope).unwrap_or_else(|_| {
            b"{\"code\":\"internal\",\"message\":\"failed to serialize connect error\"}".to_vec()
        });
        let mut resp = (status, body).into_response();
        let headers = resp.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        apply_security_headers(headers);
        resp
    }
}

fn parse_connect_code(code: &str) -> ConnectCode {
    match code {
        "canceled" => ConnectCode::Canceled,
        "invalid_argument" => ConnectCode::InvalidArgument,
        "deadline_exceeded" => ConnectCode::DeadlineExceeded,
        "not_found" => ConnectCode::NotFound,
        "already_exists" => ConnectCode::AlreadyExists,
        "permission_denied" => ConnectCode::PermissionDenied,
        "resource_exhausted" => ConnectCode::ResourceExhausted,
        "failed_precondition" => ConnectCode::FailedPrecondition,
        "aborted" => ConnectCode::Aborted,
        "out_of_range" => ConnectCode::OutOfRange,
        "unimplemented" => ConnectCode::Unimplemented,
        "internal" => ConnectCode::Internal,
        "unavailable" => ConnectCode::Unavailable,
        "data_loss" => ConnectCode::DataLoss,
        "unauthenticated" => ConnectCode::Unauthenticated,
        _ => ConnectCode::Unknown,
    }
}

fn apply_security_headers(headers: &mut HeaderMap) {
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireCodec {
    Proto,
    Json,
}

impl WireCodec {
    fn from_headers(headers: &HeaderMap) -> Result<Self, ConnectError> {
        if let Some(version) = headers.get(CONNECT_PROTOCOL_VERSION_HEADER) {
            let version_str = version.to_str().unwrap_or("");
            if version_str != "1" {
                return Err(ConnectError::invalid_argument(format!(
                    "connect-protocol-version must be '1': got {version_str:?}"
                )));
            }
        }
        let media_type = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|ct| ct.split(';').next())
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        match media_type.as_str() {
            "application/proto" | "application/protobuf" | "application/x-protobuf" => {
                Ok(Self::Proto)
            }
            "application/json" => Ok(Self::Json),
            _ => Err(ConnectError::invalid_argument(
                "expected application/proto or application/json",
            )
            .with_http_status(StatusCode::UNSUPPORTED_MEDIA_TYPE)),
        }
    }

    fn decode<M: Message + Name + Default>(self, body: &[u8]) -> Result<M, ConnectError> {
        match self {
            Self::Proto => M::decode(body)
                .map_err(|err| ConnectError::invalid_argument(format!("decode proto: {err}"))),
            Self::Json => {
                let full_name = M::full_name();
                let desc = DESCRIPTOR_POOL
                    .get_message_by_name(&full_name)
                    .ok_or_else(|| {
                        ConnectError::internal(format!("missing descriptor for {full_name}"))
                    })?;
                let mut de = serde_json::Deserializer::from_slice(body);
                let dyn_msg = DynamicMessage::deserialize(desc, &mut de)
                    .map_err(|err| ConnectError::invalid_argument(format!("decode json: {err}")))?;
                de.end().map_err(|err| {
                    ConnectError::invalid_argument(format!("trailing json: {err}"))
                })?;
                M::decode(dyn_msg.encode_to_vec().as_slice())
                    .map_err(|err| ConnectError::invalid_argument(format!("decode proto: {err}")))
            }
        }
    }

    fn encode_response<M: Message + Name>(self, msg: &M) -> Response {
        let (content_type, body) = match self {
            Self::Proto => ("application/proto", msg.encode_to_vec()),
            Self::Json => {
                let full_name = M::full_name();
                let Some(desc) = DESCRIPTOR_POOL.get_message_by_name(&full_name) else {
                    return ConnectError::internal(format!("missing descriptor for {full_name}"))
                        .into_http_response();
                };
                let encoded = msg.encode_to_vec();
                let dyn_msg = match DynamicMessage::decode(desc, encoded.as_slice()) {
                    Ok(m) => m,
                    Err(err) => {
                        return ConnectError::internal(format!("encode json: {err}"))
                            .into_http_response();
                    }
                };
                let mut out = Vec::new();
                let mut ser = serde_json::Serializer::new(&mut out);
                let opts = SerializeOptions::new().skip_default_fields(true);
                if let Err(err) = dyn_msg.serialize_with_options(&mut ser, &opts) {
                    return ConnectError::internal(format!("serialize json: {err}"))
                        .into_http_response();
                }
                ("application/json", out)
            }
        };
        let mut resp = (StatusCode::OK, body).into_response();
        let headers = resp.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        apply_security_headers(headers);
        resp
    }
}

// ---------------------------------------------------------------------------
// Auth helpers (RFC 9110 §11.4 + RFC 6750 §3)
// ---------------------------------------------------------------------------

/// Match `Authorization: Bearer <token>` case-insensitively on the auth scheme
/// (RFC 9110 §11.4) and compare tokens in constant time.
pub fn authorize_bearer(header_value: Option<&str>, expected_token: &str) -> bool {
    if expected_token.is_empty() {
        return false;
    }
    let Some(raw) = header_value else {
        return false;
    };
    let mut parts = raw.splitn(2, ' ');
    let Some(scheme) = parts.next() else {
        return false;
    };
    let Some(presented) = parts.next() else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let presented = presented.trim().as_bytes();
    let expected = expected_token.as_bytes();
    presented.len() == expected.len() && bool::from(presented.ct_eq(expected))
}

/// Axum middleware enforcing constant-time Bearer token authentication with
/// RFC 6750 §3 `WWW-Authenticate` challenges.
pub async fn bearer_auth_middleware(
    State(expected_token): State<Arc<String>>,
    req: Request,
    next: Next,
) -> Response {
    let header_value = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if !authorize_bearer(header_value, &expected_token) {
        let mut resp = ConnectError::new(ConnectCode::Unauthenticated, "bearer token required")
            .into_http_response();
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Bearer realm=\"temporaless\""),
        );
        return resp;
    }
    next.run(req).await
}

/// Wrap an Axum [`Router`] with constant-time Bearer token authentication.
pub fn with_bearer_auth(router: Router, expected_token: impl Into<String>) -> Router {
    let token = Arc::new(expected_token.into());
    router.layer(middleware::from_fn_with_state(
        token,
        bearer_auth_middleware,
    ))
}

// ---------------------------------------------------------------------------
// RecordStoreService & RecordQueryService handlers
// ---------------------------------------------------------------------------

fn validate_found_payload(kind: &str, found: bool, present: bool) -> Result<(), StoreError> {
    if found != present {
        return Err(StoreError::CorruptRecord(format!(
            "{kind} response has found={found} with payload present={present}"
        )));
    }
    Ok(())
}

fn require_workflow_key(key: Option<&v1::WorkflowKey>) -> Result<WorkflowKey, ConnectError> {
    let proto = key.ok_or_else(|| ConnectError::invalid_argument("key is required"))?;
    let key = workflow_key_from_proto(proto);
    key.validate()
        .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
    Ok(key)
}

fn require_activity_key(key: Option<&v1::ActivityKey>) -> Result<ActivityKey, ConnectError> {
    let proto = key.ok_or_else(|| ConnectError::invalid_argument("key is required"))?;
    let key = activity_key_from_proto(proto);
    key.validate()
        .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
    Ok(key)
}

fn require_timer_key(key: Option<&v1::TimerKey>) -> Result<TimerKey, ConnectError> {
    let proto = key.ok_or_else(|| ConnectError::invalid_argument("key is required"))?;
    let key = timer_key_from_proto(proto);
    key.validate()
        .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
    Ok(key)
}

fn require_event_key(key: Option<&v1::EventKey>) -> Result<EventKey, ConnectError> {
    let proto = key.ok_or_else(|| ConnectError::invalid_argument("key is required"))?;
    let key = event_key_from_proto(proto);
    key.validate()
        .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
    Ok(key)
}

fn require_claim_key(key: Option<&v1::ClaimKey>) -> Result<ClaimKey, ConnectError> {
    let proto = key.ok_or_else(|| ConnectError::invalid_argument("key is required"))?;
    let key = claim_key_from_proto(proto);
    key.validate()
        .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
    Ok(key)
}

fn require_timestamp(
    ts: Option<&prost_types::Timestamp>,
    field: &str,
) -> Result<SystemTime, ConnectError> {
    let ts = ts.ok_or_else(|| ConnectError::invalid_argument(format!("{field} is required")))?;
    system_time_from_proto(field, ts).map_err(|err| ConnectError::invalid_argument(err.to_string()))
}

fn same_run(expected: &WorkflowKey, ns: &str, wf_id: &str, run_id: &str) -> bool {
    normalized_namespace(&expected.namespace) == normalized_namespace(ns)
        && expected.workflow_id == wf_id
        && expected.run_id == run_id
}

fn normalize_claim_capability(raw: i32) -> Result<v1::ClaimCapability, ConnectError> {
    match v1::ClaimCapability::try_from(raw) {
        Ok(v1::ClaimCapability::Unspecified | v1::ClaimCapability::NoClaims) => {
            Ok(v1::ClaimCapability::NoClaims)
        }
        Ok(v1::ClaimCapability::CreateOnlyClaims) => Ok(v1::ClaimCapability::CreateOnlyClaims),
        _ => Err(ConnectError::failed_precondition(format!(
            "claim capability {raw} is unsupported by the current create-only claim interface"
        ))),
    }
}

fn normalize_event_delivery_capability(
    raw: i32,
) -> Result<v1::EventDeliveryCapability, ConnectError> {
    match v1::EventDeliveryCapability::try_from(raw) {
        Ok(
            v1::EventDeliveryCapability::Unspecified | v1::EventDeliveryCapability::NoAtomicCreate,
        ) => Ok(v1::EventDeliveryCapability::NoAtomicCreate),
        Ok(v1::EventDeliveryCapability::CreateOnly) => Ok(v1::EventDeliveryCapability::CreateOnly),
        _ => Err(ConnectError::internal(format!(
            "event delivery store returned invalid capability {raw}"
        ))),
    }
}

fn event_delivery_precondition(
    reason: v1::EventDeliveryFailureReason,
    key: &EventKey,
    message: impl Into<String>,
) -> ConnectError {
    let detail = v1::EventDeliveryErrorDetail {
        reason: reason as i32,
        key: Some(key.to_proto()),
    };
    ConnectError::failed_precondition(message).with_detail(&detail)
}

/// Service handler implementing `temporaless.v1.RecordStoreService` over any
/// [`Store`].
#[derive(Clone)]
pub struct RecordStoreService {
    store: Arc<dyn Store>,
}

impl RecordStoreService {
    pub fn new(store: Arc<dyn Store>) -> Self {
        Self { store }
    }

    pub async fn get_store_capabilities(
        &self,
        _req: v1::GetStoreCapabilitiesRequest,
    ) -> Result<v1::GetStoreCapabilitiesResponse, ConnectError> {
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let claim_cap = normalize_claim_capability(caps.claim_capability)?;
        let event_cap = normalize_event_delivery_capability(caps.event_delivery_capability)?;
        let (fenced_cap, fenced_inc) = validate_fenced_execution_capabilities(&caps)
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::GetStoreCapabilitiesResponse {
            claim_capability: claim_cap as i32,
            event_delivery_capability: event_cap as i32,
            fenced_execution_capability: fenced_cap as i32,
            fenced_execution_store_incarnation: fenced_inc,
        })
    }

    async fn require_fenced_capable(&self) -> Result<(), ConnectError> {
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let (fenced_cap, _) = validate_fenced_execution_capabilities(&caps)
            .map_err(ConnectError::from_store_error)?;
        if fenced_cap != v1::FencedExecutionCapability::AtomicRunMutations {
            return Err(ConnectError::unimplemented(
                "fenced execution is not implemented",
            ));
        }
        Ok(())
    }

    pub async fn acquire_execution(
        &self,
        req: v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, ConnectError> {
        self.require_fenced_capable().await?;
        validate_acquire_request(&req).map_err(ConnectError::from_store_error)?;
        let resp = self
            .store
            .acquire_execution(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        validate_acquire_response(&req, &resp).map_err(ConnectError::from_store_error)?;
        Ok(resp)
    }

    pub async fn renew_execution(
        &self,
        req: v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, ConnectError> {
        self.require_fenced_capable().await?;
        validate_renew_request(&req).map_err(ConnectError::from_store_error)?;
        let resp = self
            .store
            .renew_execution(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        validate_renew_response(&req, &resp).map_err(ConnectError::from_store_error)?;
        Ok(resp)
    }

    pub async fn release_execution(
        &self,
        req: v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, ConnectError> {
        self.require_fenced_capable().await?;
        validate_release_request(&req).map_err(ConnectError::from_store_error)?;
        let resp = self
            .store
            .release_execution(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        validate_release_response(&req, &resp).map_err(ConnectError::from_store_error)?;
        Ok(resp)
    }

    pub async fn apply_execution_mutations(
        &self,
        req: v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, ConnectError> {
        self.require_fenced_capable().await?;
        validate_apply_mutations_request(&req, DEFAULT_MAX_EXECUTION_BATCH_BYTES)
            .map_err(ConnectError::from_store_error)?;
        let resp = self
            .store
            .apply_execution_mutations(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        validate_apply_mutations_response(&req, &resp).map_err(ConnectError::from_store_error)?;
        Ok(resp)
    }

    pub async fn get_execution_operation(
        &self,
        req: v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, ConnectError> {
        self.require_fenced_capable().await?;
        validate_get_operation_request(&req).map_err(ConnectError::from_store_error)?;
        let resp = self
            .store
            .get_execution_operation(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        validate_get_operation_response(&req, &resp).map_err(ConnectError::from_store_error)?;
        Ok(resp)
    }

    pub async fn get_workflow(
        &self,
        req: v1::GetWorkflowRequest,
    ) -> Result<v1::GetWorkflowResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let record = self
            .store
            .get_workflow(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        if let Some(ref r) = record {
            validate_workflow_record(r, Some(&key))
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        }
        Ok(v1::GetWorkflowResponse {
            found: record.is_some(),
            record,
        })
    }

    pub async fn put_workflow(
        &self,
        req: v1::PutWorkflowRequest,
    ) -> Result<v1::PutWorkflowResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        validate_workflow_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        self.store
            .put_workflow(record)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::PutWorkflowResponse {})
    }

    pub async fn get_latest_workflow_run(
        &self,
        req: v1::GetLatestWorkflowRunRequest,
    ) -> Result<v1::GetLatestWorkflowRunResponse, ConnectError> {
        if req.workflow_id.is_empty() {
            return Err(ConnectError::invalid_argument("workflow_id is required"));
        }
        let probe = WorkflowKey {
            namespace: normalized_namespace(&req.namespace).to_string(),
            workflow_id: req.workflow_id.clone(),
            run_id: "validation".into(),
        };
        probe
            .validate()
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        let Some(pointer) = self
            .store
            .get_latest_workflow_run(&req.namespace, &req.workflow_id)
            .await
            .map_err(ConnectError::from_store_error)?
        else {
            return Ok(v1::GetLatestWorkflowRunResponse {
                found: false,
                pointer: None,
            });
        };
        let pointer_key = validate_latest_pointer(&pointer, &req.namespace, &req.workflow_id)
            .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        let workflow = self
            .store
            .get_workflow(&pointer_key)
            .await
            .map_err(ConnectError::from_store_error)?;
        let valid_ref = validate_latest_pointer_reference(&pointer, workflow.as_ref())
            .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        if !valid_ref {
            return Ok(v1::GetLatestWorkflowRunResponse {
                found: false,
                pointer: None,
            });
        }
        Ok(v1::GetLatestWorkflowRunResponse {
            found: true,
            pointer: Some(pointer),
        })
    }

    pub async fn delete_workflow(
        &self,
        req: v1::DeleteWorkflowRequest,
    ) -> Result<v1::DeleteWorkflowResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let deleted = self
            .store
            .delete_workflow(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteWorkflowResponse { deleted })
    }

    pub async fn delete_run(
        &self,
        req: v1::DeleteRunRequest,
    ) -> Result<v1::DeleteRunResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let deleted = self
            .store
            .delete_run(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteRunResponse { deleted })
    }

    pub async fn get_activity(
        &self,
        req: v1::GetActivityRequest,
    ) -> Result<v1::GetActivityResponse, ConnectError> {
        let key = require_activity_key(req.key.as_ref())?;
        let record = self
            .store
            .get_activity(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        if let Some(ref r) = record {
            validate_activity_record(r, Some(&key))
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        }
        Ok(v1::GetActivityResponse {
            found: record.is_some(),
            record,
        })
    }

    pub async fn put_activity(
        &self,
        req: v1::PutActivityRequest,
    ) -> Result<v1::PutActivityResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        validate_activity_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        self.store
            .put_activity(record)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::PutActivityResponse {})
    }

    pub async fn list_activities(
        &self,
        req: v1::ListActivitiesRequest,
    ) -> Result<v1::ListActivitiesResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let records = self
            .store
            .list_activities(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &records {
            let ak = validate_activity_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !same_run(&key, &ak.namespace, &ak.workflow_id, &ak.run_id) {
                return Err(ConnectError::data_loss(
                    "activity list payload crosses the requested workflow run",
                ));
            }
        }
        Ok(v1::ListActivitiesResponse { records })
    }

    pub async fn delete_activity(
        &self,
        req: v1::DeleteActivityRequest,
    ) -> Result<v1::DeleteActivityResponse, ConnectError> {
        let key = require_activity_key(req.key.as_ref())?;
        let deleted = self
            .store
            .delete_activity(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteActivityResponse { deleted })
    }

    pub async fn get_timer(
        &self,
        req: v1::GetTimerRequest,
    ) -> Result<v1::GetTimerResponse, ConnectError> {
        let key = require_timer_key(req.key.as_ref())?;
        let record = self
            .store
            .get_timer(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        if let Some(ref r) = record {
            validate_timer_record(r, Some(&key))
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        }
        Ok(v1::GetTimerResponse {
            found: record.is_some(),
            record,
        })
    }

    pub async fn put_timer(
        &self,
        req: v1::PutTimerRequest,
    ) -> Result<v1::PutTimerResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        validate_timer_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        self.store
            .put_timer(record)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::PutTimerResponse {})
    }

    pub async fn list_timers(
        &self,
        req: v1::ListTimersRequest,
    ) -> Result<v1::ListTimersResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let status = v1::TimerStatus::try_from(req.status).map_err(|_| {
            ConnectError::invalid_argument(format!("unknown timer status {}", req.status))
        })?;
        let records = self
            .store
            .list_timers(&key, status)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &records {
            let tk = validate_timer_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !same_run(&key, &tk.namespace, &tk.workflow_id, &tk.run_id) {
                return Err(ConnectError::data_loss(
                    "timer list payload crosses the requested workflow run",
                ));
            }
            if status != v1::TimerStatus::Unspecified && record.status != status as i32 {
                return Err(ConnectError::data_loss(
                    "timer list payload does not match requested status",
                ));
            }
        }
        Ok(v1::ListTimersResponse { records })
    }

    pub async fn delete_timer(
        &self,
        req: v1::DeleteTimerRequest,
    ) -> Result<v1::DeleteTimerResponse, ConnectError> {
        let key = require_timer_key(req.key.as_ref())?;
        let deleted = self
            .store
            .delete_timer(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteTimerResponse { deleted })
    }

    pub async fn due_timers(
        &self,
        req: v1::DueTimersRequest,
    ) -> Result<v1::DueTimersResponse, ConnectError> {
        if !req.namespace.is_empty() {
            validate_component("namespace", &req.namespace, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        let now = require_timestamp(req.now.as_ref(), "now")?;
        let items = self
            .store
            .due_timers(&req.namespace, now)
            .await
            .map_err(ConnectError::from_store_error)?;
        let mut due = Vec::with_capacity(items.len());
        for item in items {
            validate_due_timer(&item, &req.namespace, now)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            due.push(v1::DueTimer {
                key: Some(item.key.to_proto()),
                record: Some(item.record),
                workflow: Some(item.workflow),
            });
        }
        Ok(v1::DueTimersResponse { due })
    }

    pub async fn get_event(
        &self,
        req: v1::GetEventRequest,
    ) -> Result<v1::GetEventResponse, ConnectError> {
        let key = require_event_key(req.key.as_ref())?;
        let record = self
            .store
            .get_event(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        if let Some(ref r) = record {
            validate_event_record(r, Some(&key))
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        }
        Ok(v1::GetEventResponse {
            found: record.is_some(),
            record,
        })
    }

    pub async fn put_event(
        &self,
        req: v1::PutEventRequest,
    ) -> Result<v1::PutEventResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        validate_event_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        self.store
            .put_event(record)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::PutEventResponse {})
    }

    pub async fn deliver_event(
        &self,
        req: v1::DeliverEventRequest,
    ) -> Result<v1::DeliverEventResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        let key = validate_event_delivery_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let event_cap = normalize_event_delivery_capability(caps.event_delivery_capability)?;
        if event_cap != v1::EventDeliveryCapability::CreateOnly {
            return Err(event_delivery_precondition(
                v1::EventDeliveryFailureReason::Unsupported,
                &key,
                "configured store does not support atomic event creation",
            ));
        }
        let disposition = match self.store.deliver_event(record).await {
            Ok(d) => d,
            Err(StoreError::Unsupported(msg)) => {
                return Err(event_delivery_precondition(
                    v1::EventDeliveryFailureReason::Unsupported,
                    &key,
                    msg,
                ));
            }
            Err(StoreError::EventConflict(msg)) => {
                return Err(event_delivery_precondition(
                    v1::EventDeliveryFailureReason::Conflict,
                    &key,
                    msg,
                ));
            }
            Err(other) => return Err(ConnectError::from_store_error(other)),
        };
        if !matches!(
            disposition,
            v1::EventDeliveryDisposition::Created | v1::EventDeliveryDisposition::Idempotent
        ) {
            return Err(ConnectError::internal(
                "event delivery store returned invalid disposition",
            ));
        }
        Ok(v1::DeliverEventResponse {
            disposition: disposition as i32,
        })
    }

    pub async fn list_events(
        &self,
        req: v1::ListEventsRequest,
    ) -> Result<v1::ListEventsResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let records = self
            .store
            .list_events(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &records {
            let ek = validate_event_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !same_run(&key, &ek.namespace, &ek.workflow_id, &ek.run_id) {
                return Err(ConnectError::data_loss(
                    "event list payload crosses the requested workflow run",
                ));
            }
        }
        Ok(v1::ListEventsResponse { records })
    }

    pub async fn delete_event(
        &self,
        req: v1::DeleteEventRequest,
    ) -> Result<v1::DeleteEventResponse, ConnectError> {
        let key = require_event_key(req.key.as_ref())?;
        let deleted = self
            .store
            .delete_event(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteEventResponse { deleted })
    }

    pub async fn get_claim(
        &self,
        req: v1::GetClaimRequest,
    ) -> Result<v1::GetClaimResponse, ConnectError> {
        let key = require_claim_key(req.key.as_ref())?;
        let record = self
            .store
            .get_claim(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        if let Some(ref r) = record {
            validate_claim_record(r, Some(&key))
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
        }
        Ok(v1::GetClaimResponse {
            found: record.is_some(),
            record,
        })
    }

    pub async fn try_create_claim(
        &self,
        req: v1::TryCreateClaimRequest,
    ) -> Result<v1::TryCreateClaimResponse, ConnectError> {
        let record = req
            .record
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("record is required"))?;
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let claim_cap = normalize_claim_capability(caps.claim_capability)?;
        if claim_cap != v1::ClaimCapability::CreateOnlyClaims {
            return Err(ConnectError::failed_precondition(
                "configured claim store does not support atomic claim creation",
            ));
        }
        validate_claim_record(record, None)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        let created = self
            .store
            .try_create_claim(record)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::TryCreateClaimResponse { created })
    }

    pub async fn list_claims(
        &self,
        req: v1::ListClaimsRequest,
    ) -> Result<v1::ListClaimsResponse, ConnectError> {
        let key = require_workflow_key(req.key.as_ref())?;
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let claim_cap = normalize_claim_capability(caps.claim_capability)?;
        if claim_cap != v1::ClaimCapability::CreateOnlyClaims {
            return Ok(v1::ListClaimsResponse {
                records: Vec::new(),
            });
        }
        let records = self
            .store
            .list_claims(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &records {
            let ck = validate_claim_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !same_run(&key, &ck.namespace, &ck.workflow_id, &ck.run_id) {
                return Err(ConnectError::data_loss(
                    "claim list payload crosses the requested workflow run",
                ));
            }
        }
        Ok(v1::ListClaimsResponse { records })
    }

    pub async fn delete_claim(
        &self,
        req: v1::DeleteClaimRequest,
    ) -> Result<v1::DeleteClaimResponse, ConnectError> {
        let key = require_claim_key(req.key.as_ref())?;
        let caps = self
            .store
            .get_store_capabilities()
            .await
            .map_err(ConnectError::from_store_error)?;
        let claim_cap = normalize_claim_capability(caps.claim_capability)?;
        if claim_cap != v1::ClaimCapability::CreateOnlyClaims {
            return Err(ConnectError::failed_precondition(
                "configured claim store does not support claim release",
            ));
        }
        let deleted = self
            .store
            .delete_claim(&key)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::DeleteClaimResponse { deleted })
    }
}

/// Service handler implementing `temporaless.v1.RecordQueryService` over any
/// [`QueryStore`].
#[derive(Clone)]
pub struct RecordQueryService {
    query: Arc<dyn QueryStore>,
}

impl RecordQueryService {
    pub fn new(query: Arc<dyn QueryStore>) -> Self {
        Self { query }
    }

    pub async fn list_workflows(
        &self,
        req: v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, ConnectError> {
        if !req.namespace.is_empty() {
            validate_component("namespace", &req.namespace, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        if !req.workflow_id.is_empty() {
            validate_component("workflow_id", &req.workflow_id, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        let resp = self
            .query
            .query_workflows(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &resp.records {
            let key = validate_workflow_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !req.namespace.is_empty() && normalized_namespace(&key.namespace) != req.namespace {
                return Err(ConnectError::data_loss(
                    "workflow query record crosses requested namespace",
                ));
            }
            if !req.workflow_id.is_empty() && key.workflow_id != req.workflow_id {
                return Err(ConnectError::data_loss(
                    "workflow query record crosses requested workflow_id",
                ));
            }
            if req.status != v1::WorkflowStatus::Unspecified as i32 && record.status != req.status {
                return Err(ConnectError::data_loss(
                    "workflow query record does not match requested status",
                ));
            }
        }
        Ok(resp)
    }

    pub async fn list_activities(
        &self,
        req: v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, ConnectError> {
        if !req.namespace.is_empty() {
            validate_component("namespace", &req.namespace, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        if !req.workflow_id.is_empty() {
            validate_component("workflow_id", &req.workflow_id, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        if !req.run_id.is_empty() {
            validate_component("run_id", &req.run_id, false)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        let resp = self
            .query
            .query_activities(&req)
            .await
            .map_err(ConnectError::from_store_error)?;
        for record in &resp.records {
            let key = validate_activity_record(record, None)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            if !req.namespace.is_empty() && normalized_namespace(&key.namespace) != req.namespace {
                return Err(ConnectError::data_loss(
                    "activity query record crosses requested namespace",
                ));
            }
            if !req.workflow_id.is_empty() && key.workflow_id != req.workflow_id {
                return Err(ConnectError::data_loss(
                    "activity query record crosses requested workflow_id",
                ));
            }
            if !req.run_id.is_empty() && key.run_id != req.run_id {
                return Err(ConnectError::data_loss(
                    "activity query record crosses requested run_id",
                ));
            }
            if req.status != v1::ActivityStatus::Unspecified as i32 && record.status != req.status {
                return Err(ConnectError::data_loss(
                    "activity query record does not match requested status",
                ));
            }
        }
        Ok(resp)
    }

    pub async fn sweep(&self, req: v1::SweepRequest) -> Result<v1::SweepResponse, ConnectError> {
        if !req.namespace.is_empty() {
            validate_component("namespace", &req.namespace, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        let now = require_timestamp(req.now.as_ref(), "now")?;
        let max_age_proto = req
            .max_age
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("max_age is required"))?;
        let max_age = duration_from_proto("max_age", max_age_proto)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        if max_age.is_zero() {
            return Err(ConnectError::invalid_argument("max_age must be > 0"));
        }
        let deleted = self
            .query
            .query_sweep(&req.namespace, now, max_age)
            .await
            .map_err(ConnectError::from_store_error)?;
        Ok(v1::SweepResponse { deleted })
    }

    pub async fn due_timers(
        &self,
        req: v1::RecordQueryServiceDueTimersRequest,
    ) -> Result<v1::RecordQueryServiceDueTimersResponse, ConnectError> {
        if !req.namespace.is_empty() {
            validate_component("namespace", &req.namespace, true)
                .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;
        }
        let now = require_timestamp(req.now.as_ref(), "now")?;
        let items = self
            .query
            .query_due_timers(&req.namespace, now)
            .await
            .map_err(ConnectError::from_store_error)?;
        let mut due = Vec::with_capacity(items.len());
        for item in items {
            validate_due_timer(&item, &req.namespace, now)
                .map_err(|err| ConnectError::data_loss(err.to_string()))?;
            due.push(v1::DueTimer {
                key: Some(item.key.to_proto()),
                record: Some(item.record),
                workflow: Some(item.workflow),
            });
        }
        Ok(v1::RecordQueryServiceDueTimersResponse { due })
    }
}

// ---------------------------------------------------------------------------
// Reusable Axum routers
// ---------------------------------------------------------------------------

/// Options for mounting [`RecordStoreService`] and [`RecordQueryService`] Axum
/// routers.
#[derive(Debug, Clone, Copy)]
pub struct RouterOptions {
    pub max_message_bytes: usize,
}

impl Default for RouterOptions {
    fn default() -> Self {
        Self {
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
        }
    }
}

async fn handle_unary<S, Req, Resp, F, Fut>(
    state: S,
    headers: HeaderMap,
    body: Bytes,
    f: F,
) -> Response
where
    Req: Message + Name + Default,
    Resp: Message + Name,
    F: FnOnce(S, Req) -> Fut,
    Fut: std::future::Future<Output = Result<Resp, ConnectError>>,
{
    let codec = match WireCodec::from_headers(&headers) {
        Ok(c) => c,
        Err(err) => return err.into_http_response(),
    };
    let req = match codec.decode::<Req>(&body) {
        Ok(r) => r,
        Err(err) => return err.into_http_response(),
    };
    match f(state, req).await {
        Ok(resp) => codec.encode_response(&resp),
        Err(err) => err.into_http_response(),
    }
}

/// Mount `temporaless.v1.RecordStoreService` as a reusable Axum [`Router`].
pub fn record_store_router(store: Arc<dyn Store>) -> Router {
    record_store_router_with_options(store, RouterOptions::default())
}

/// Mount `temporaless.v1.RecordStoreService` with explicit [`RouterOptions`].
pub fn record_store_router_with_options(store: Arc<dyn Store>, options: RouterOptions) -> Router {
    let svc = RecordStoreService::new(store);
    Router::new()
        .route(
            "/temporaless.v1.RecordStoreService/GetStoreCapabilities",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(
                    s,
                    h,
                    b,
                    |s, r| async move { s.get_store_capabilities(r).await },
                )
                .await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/AcquireExecution",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.acquire_execution(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/RenewExecution",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.renew_execution(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ReleaseExecution",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.release_execution(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ApplyExecutionMutations",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move {
                    s.apply_execution_mutations(r).await
                })
                .await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetExecutionOperation",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(
                    s,
                    h,
                    b,
                    |s, r| async move { s.get_execution_operation(r).await },
                )
                .await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetWorkflow",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.get_workflow(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/PutWorkflow",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.put_workflow(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetLatestWorkflowRun",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(
                    s,
                    h,
                    b,
                    |s, r| async move { s.get_latest_workflow_run(r).await },
                )
                .await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteWorkflow",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_workflow(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteRun",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_run(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetActivity",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.get_activity(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/PutActivity",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.put_activity(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ListActivities",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_activities(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteActivity",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_activity(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetTimer",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.get_timer(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/PutTimer",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.put_timer(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ListTimers",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_timers(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteTimer",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_timer(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DueTimers",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.due_timers(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetEvent",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.get_event(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/PutEvent",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.put_event(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeliverEvent",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.deliver_event(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ListEvents",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_events(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteEvent",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_event(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetClaim",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.get_claim(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/TryCreateClaim",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.try_create_claim(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/ListClaims",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_claims(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/DeleteClaim",
            post(|State(s): State<RecordStoreService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.delete_claim(r).await }).await
            }),
        )
        .layer(DefaultBodyLimit::max(options.max_message_bytes))
        .with_state(svc)
}

/// Mount `temporaless.v1.RecordQueryService` as a reusable Axum [`Router`].
pub fn record_query_router(query: Arc<dyn QueryStore>) -> Router {
    record_query_router_with_options(query, RouterOptions::default())
}

/// Mount `temporaless.v1.RecordQueryService` with explicit [`RouterOptions`].
pub fn record_query_router_with_options(
    query: Arc<dyn QueryStore>,
    options: RouterOptions,
) -> Router {
    let svc = RecordQueryService::new(query);
    Router::new()
        .route(
            "/temporaless.v1.RecordQueryService/ListWorkflows",
            post(|State(s): State<RecordQueryService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_workflows(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordQueryService/ListActivities",
            post(|State(s): State<RecordQueryService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.list_activities(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordQueryService/Sweep",
            post(|State(s): State<RecordQueryService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.sweep(r).await }).await
            }),
        )
        .route(
            "/temporaless.v1.RecordQueryService/DueTimers",
            post(|State(s): State<RecordQueryService>, h, b| async move {
                handle_unary(s, h, b, |s, r| async move { s.due_timers(r).await }).await
            }),
        )
        .layer(DefaultBodyLimit::max(options.max_message_bytes))
        .with_state(svc)
}

/// Mount `RecordStoreService` and optionally `RecordQueryService` in one Axum
/// [`Router`].
pub fn combined_router(
    store: Arc<dyn Store>,
    query: Option<Arc<dyn QueryStore>>,
    options: RouterOptions,
) -> Router {
    let router = record_store_router_with_options(store, options);
    match query {
        Some(q) => router.merge(record_query_router_with_options(q, options)),
        None => router,
    }
}

// ---------------------------------------------------------------------------
// ConnectStore HTTP/ConnectRPC client
// ---------------------------------------------------------------------------

/// Configuration for [`ConnectStore`].
#[derive(Clone)]
pub struct ConnectStoreOptions {
    pub base_url: String,
    pub bearer_token: Option<String>,
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub max_response_bytes: usize,
    pub extra_headers: Vec<(String, String)>,
    /// Optional pre-configured `reqwest::Client` (e.g. custom rustls root CAs
    /// or transport policy). When unset, a default rustls client is built.
    pub client: Option<reqwest::Client>,
}

impl ConnectStoreOptions {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            bearer_token: None,
            timeout: DEFAULT_CLIENT_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            extra_headers: Vec::new(),
            client: None,
        }
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_response_bytes = max_bytes;
        self
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((name.into(), value.into()));
        self
    }

    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = Some(client);
        self
    }
}

impl fmt::Debug for ConnectStoreOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectStoreOptions")
            .field("base_url", &self.base_url)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("extra_headers_len", &self.extra_headers.len())
            .field("has_custom_client", &self.client.is_some())
            .finish()
    }
}

/// HTTP/ConnectRPC client implementing both [`Store`] (`RecordStoreService`)
/// and [`QueryStore`] (`RecordQueryService`).
#[derive(Clone)]
pub struct ConnectStore {
    client: reqwest::Client,
    base_url: String,
    authorization: Option<HeaderValue>,
    timeout: Duration,
    max_response_bytes: usize,
    extra_headers: Vec<(HeaderName, HeaderValue)>,
}

impl ConnectStore {
    pub fn from_address(base_url: impl Into<String>) -> Result<Self, StoreError> {
        Self::new(ConnectStoreOptions::new(base_url))
    }

    pub fn new(options: ConnectStoreOptions) -> Result<Self, StoreError> {
        let base_url = options.base_url.trim().trim_end_matches('/').to_string();
        if !(base_url.starts_with("http://") || base_url.starts_with("https://"))
            || base_url.len() <= "https://".len()
        {
            return Err(StoreError::InvalidConfig(format!(
                "ConnectStore base_url must be an http:// or https:// URL, got {base_url:?}"
            )));
        }
        if options.max_response_bytes == 0 {
            return Err(StoreError::InvalidConfig(
                "ConnectStore max_response_bytes must be > 0".into(),
            ));
        }

        let authorization = match options.bearer_token.as_deref().map(str::trim) {
            Some("") | None => None,
            Some(token) => Some(HeaderValue::from_str(&format!("Bearer {token}")).map_err(
                |err| StoreError::InvalidConfig(format!("invalid bearer token header: {err}")),
            )?),
        };

        let mut extra_headers = Vec::with_capacity(options.extra_headers.len());
        for (name, value) in &options.extra_headers {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                StoreError::InvalidConfig(format!("invalid header name {name:?}: {err}"))
            })?;
            let header_value = HeaderValue::from_str(value).map_err(|err| {
                StoreError::InvalidConfig(format!("invalid header value for {name:?}: {err}"))
            })?;
            extra_headers.push((header_name, header_value));
        }

        let client = match options.client {
            Some(c) => c,
            None => reqwest::Client::builder()
                .timeout(options.timeout)
                .connect_timeout(options.connect_timeout)
                .build()
                .map_err(|err| StoreError::InvalidConfig(format!("build reqwest client: {err}")))?,
        };

        Ok(Self {
            client,
            base_url,
            authorization,
            timeout: options.timeout,
            max_response_bytes: options.max_response_bytes,
            extra_headers,
        })
    }

    async fn call_unary<Req, Resp>(
        &self,
        service: &str,
        method: &str,
        request: &Req,
        expected_event_key: Option<&EventKey>,
    ) -> Result<Resp, StoreError>
    where
        Req: Message,
        Resp: Message + Default,
    {
        let url = format!("{}/{service}/{method}", self.base_url);
        let mut req_builder = self
            .client
            .post(&url)
            .header(CONTENT_TYPE, "application/proto")
            .header(CONNECT_PROTOCOL_VERSION_HEADER, "1")
            .body(request.encode_to_vec());

        if !self.timeout.is_zero() {
            let timeout_ms = self.timeout.as_millis().min(9_999_999_999);
            req_builder = req_builder.header(CONNECT_TIMEOUT_MS_HEADER, timeout_ms.to_string());
        }
        if let Some(ref auth) = self.authorization {
            req_builder = req_builder.header(header::AUTHORIZATION, auth.clone());
        }
        for (name, value) in &self.extra_headers {
            req_builder = req_builder.header(name.clone(), value.clone());
        }

        let mut resp = req_builder
            .send()
            .await
            .map_err(|err| StoreError::Transport(format!("{service}/{method}: {err}")))?;
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|ct| ct.split(';').next())
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();

        if let Some(len) = resp.content_length()
            && len as usize > self.max_response_bytes
        {
            return Err(StoreError::Transport(format!(
                "{service}/{method} response exceeds max_response_bytes ({len} > {})",
                self.max_response_bytes
            )));
        }

        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|err| StoreError::Transport(format!("{service}/{method} body: {err}")))?
        {
            if buf.len().saturating_add(chunk.len()) > self.max_response_bytes {
                return Err(StoreError::Transport(format!(
                    "{service}/{method} response exceeds max_response_bytes ({})",
                    self.max_response_bytes
                )));
            }
            buf.extend_from_slice(&chunk);
        }

        if status != StatusCode::OK {
            return Err(decode_remote_error(
                status,
                &content_type,
                &buf,
                expected_event_key,
            ));
        }

        if !matches!(
            content_type.as_str(),
            "application/proto" | "application/protobuf" | "application/x-protobuf"
        ) {
            return Err(StoreError::Transport(format!(
                "{service}/{method} unexpected Content-Type {content_type:?}"
            )));
        }

        Resp::decode(buf.as_slice())
            .map_err(|err| StoreError::CorruptRecord(format!("decode {service}/{method}: {err}")))
    }
}

fn decode_base64_lenient(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    let stripped = raw.trim().trim_end_matches('=');
    base64::engine::general_purpose::STANDARD_NO_PAD.decode(stripped)
}

fn decode_remote_error(
    status: StatusCode,
    content_type: &str,
    body: &[u8],
    expected_event_key: Option<&EventKey>,
) -> StoreError {
    if content_type == "application/json"
        && let Ok(env) = serde_json::from_slice::<WireErrorEnvelope>(body)
    {
        let code = env
            .code
            .unwrap_or_else(|| ConnectCode::from_http_status(status).as_str().to_string());
        let message = env.message.unwrap_or_default();

        if code == ConnectCode::DataLoss.as_str() {
            return StoreError::CorruptRecord(format!(
                "remote record service reported corrupt storage data: {message}"
            ));
        }

        if code == ConnectCode::FailedPrecondition.as_str() {
            for detail in &env.details {
                let type_name = detail
                    .detail_type
                    .strip_prefix("type.googleapis.com/")
                    .unwrap_or(&detail.detail_type);
                if type_name != EVENT_DELIVERY_ERROR_DETAIL_TYPE {
                    continue;
                }
                let raw_bytes = match decode_base64_lenient(&detail.value) {
                    Ok(b) => b,
                    Err(err) => {
                        return StoreError::CorruptRecord(format!(
                            "event delivery error detail base64 decode failed: {err}"
                        ));
                    }
                };
                let parsed = match v1::EventDeliveryErrorDetail::decode(raw_bytes.as_slice()) {
                    Ok(d) => d,
                    Err(err) => {
                        return StoreError::CorruptRecord(format!(
                            "event delivery error detail proto decode failed: {err}"
                        ));
                    }
                };
                let Some(ref key_proto) = parsed.key else {
                    return StoreError::CorruptRecord(
                        "event delivery error detail is missing key".into(),
                    );
                };
                let detail_key = event_key_from_proto(key_proto);
                if let Err(err) = detail_key.validate() {
                    return StoreError::CorruptRecord(format!(
                        "event delivery error detail has invalid key: {err}"
                    ));
                }
                if let Some(expected) = expected_event_key {
                    let expected_norm = EventKey {
                        namespace: normalized_namespace(&expected.namespace).to_string(),
                        workflow_id: expected.workflow_id.clone(),
                        run_id: expected.run_id.clone(),
                        event_id: expected.event_id.clone(),
                    };
                    if detail_key != expected_norm {
                        return StoreError::CorruptRecord(
                            "event delivery error detail key does not match request".into(),
                        );
                    }
                }
                return match v1::EventDeliveryFailureReason::try_from(parsed.reason) {
                    Ok(v1::EventDeliveryFailureReason::Unsupported) => {
                        StoreError::Unsupported(message)
                    }
                    Ok(v1::EventDeliveryFailureReason::Conflict) => {
                        StoreError::EventConflict(message)
                    }
                    _ => StoreError::CorruptRecord(format!(
                        "event delivery error detail has invalid reason {}",
                        parsed.reason
                    )),
                };
            }
        }

        if code == ConnectCode::Unimplemented.as_str() {
            return StoreError::Unsupported(message);
        }
        if code == ConnectCode::AlreadyExists.as_str()
            && let Some(rest) = message.strip_prefix("execution_busy:")
        {
            return StoreError::ExecutionBusy(rest.trim().to_string());
        }
        if code == ConnectCode::Aborted.as_str()
            && let Some(rest) = message.strip_prefix("operation_conflict:")
        {
            return StoreError::OperationConflict(rest.trim().to_string());
        }
        if code == ConnectCode::FailedPrecondition.as_str()
            && let Some(mapped) = map_fenced_precondition_message(&message)
        {
            return mapped;
        }
        return StoreError::Remote { code, message };
    }

    let fallback_code = ConnectCode::from_http_status(status).as_str().to_string();
    let fallback_msg = String::from_utf8_lossy(body).trim().to_string();
    let message = if fallback_msg.is_empty() {
        status.to_string()
    } else {
        fallback_msg
    };
    StoreError::Remote {
        code: fallback_code,
        message,
    }
}

fn map_fenced_precondition_message(message: &str) -> Option<StoreError> {
    if let Some(rest) = message.strip_prefix("store_incarnation_mismatch:") {
        return Some(StoreError::StoreIncarnationMismatch(
            rest.trim().to_string(),
        ));
    }
    if let Some(rest) = message.strip_prefix("fenced_run_protected:") {
        return Some(StoreError::FencedRunProtected(rest.trim().to_string()));
    }
    if let Some(rest) = message.strip_prefix("terminal_immutable:") {
        return Some(StoreError::TerminalImmutable(rest.trim().to_string()));
    }
    if let Some(rest) = message.strip_prefix("generation_exhausted:") {
        return Some(StoreError::GenerationExhausted(rest.trim().to_string()));
    }
    if let Some(rest) = message.strip_prefix("run_retired:") {
        return Some(StoreError::RunRetired(rest.trim().to_string()));
    }
    if let Some(rest) = message.strip_prefix("execution_fence:") {
        return Some(StoreError::ExecutionFence(rest.trim().to_string()));
    }
    None
}

fn normalize_fenced_remote_error(err: StoreError) -> StoreError {
    match err {
        StoreError::Remote { code, message } => {
            if code == ConnectCode::AlreadyExists.as_str() {
                StoreError::ExecutionBusy(message)
            } else if code == ConnectCode::Aborted.as_str() {
                StoreError::OperationConflict(message)
            } else if code == ConnectCode::FailedPrecondition.as_str() {
                map_fenced_precondition_message(&message)
                    .unwrap_or_else(|| StoreError::ExecutionFence(message))
            } else if code == ConnectCode::InvalidArgument.as_str() {
                StoreError::InvalidKey(message)
            } else {
                StoreError::Remote { code, message }
            }
        }
        other => other,
    }
}

#[async_trait]
impl Store for ConnectStore {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        let resp: v1::GetStoreCapabilitiesResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetStoreCapabilities",
                &v1::GetStoreCapabilitiesRequest {},
                None,
            )
            .await?;
        let claim_cap = match v1::ClaimCapability::try_from(resp.claim_capability) {
            Ok(v1::ClaimCapability::Unspecified | v1::ClaimCapability::NoClaims) => {
                v1::ClaimCapability::NoClaims
            }
            Ok(v1::ClaimCapability::CreateOnlyClaims) => v1::ClaimCapability::CreateOnlyClaims,
            _ => {
                return Err(StoreError::Unsupported(format!(
                    "remote store returned unsupported claim capability {}",
                    resp.claim_capability
                )));
            }
        };
        let event_cap = match v1::EventDeliveryCapability::try_from(resp.event_delivery_capability)
        {
            Ok(
                v1::EventDeliveryCapability::Unspecified
                | v1::EventDeliveryCapability::NoAtomicCreate,
            ) => v1::EventDeliveryCapability::NoAtomicCreate,
            Ok(v1::EventDeliveryCapability::CreateOnly) => v1::EventDeliveryCapability::CreateOnly,
            _ => {
                return Err(StoreError::CorruptRecord(format!(
                    "remote store returned invalid event delivery capability {}",
                    resp.event_delivery_capability
                )));
            }
        };
        let (fenced_cap, fenced_inc) = validate_fenced_execution_capabilities(&resp)?;
        Ok(v1::GetStoreCapabilitiesResponse {
            claim_capability: claim_cap as i32,
            event_delivery_capability: event_cap as i32,
            fenced_execution_capability: fenced_cap as i32,
            fenced_execution_store_incarnation: fenced_inc,
        })
    }

    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        key.validate()?;
        let resp: v1::GetWorkflowResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetWorkflow",
                &v1::GetWorkflowRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        validate_found_payload("workflow", resp.found, resp.record.is_some())?;
        if let Some(ref record) = resp.record {
            validate_workflow_record(record, Some(key))?;
        }
        Ok(resp.record)
    }

    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        validate_workflow_record(record, None)?;
        let _: v1::PutWorkflowResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "PutWorkflow",
                &v1::PutWorkflowRequest {
                    record: Some(record.clone()),
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        let resp: v1::GetLatestWorkflowRunResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetLatestWorkflowRun",
                &v1::GetLatestWorkflowRunRequest {
                    namespace: namespace.to_string(),
                    workflow_id: workflow_id.to_string(),
                },
                None,
            )
            .await?;
        validate_found_payload(
            "latest workflow run pointer",
            resp.found,
            resp.pointer.is_some(),
        )?;
        let Some(pointer) = resp.pointer else {
            return Ok(None);
        };
        let pointer_key = validate_latest_pointer(&pointer, namespace, workflow_id)?;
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
        let resp = self
            .query_workflows(&v1::ListWorkflowsRequest {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                status: status as i32,
                order_by: String::new(),
                page_size: 0,
                page_token: String::new(),
            })
            .await?;
        Ok(resp.records)
    }

    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        key.validate()?;
        let resp: v1::DeleteWorkflowResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteWorkflow",
                &v1::DeleteWorkflowRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        key.validate()?;
        let resp: v1::DeleteRunResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteRun",
                &v1::DeleteRunRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        key.validate()?;
        let resp: v1::GetActivityResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetActivity",
                &v1::GetActivityRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        validate_found_payload("activity", resp.found, resp.record.is_some())?;
        if let Some(ref record) = resp.record {
            validate_activity_record(record, Some(key))?;
        }
        Ok(resp.record)
    }

    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        validate_activity_record(record, None)?;
        let _: v1::PutActivityResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "PutActivity",
                &v1::PutActivityRequest {
                    record: Some(record.clone()),
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        key.validate()?;
        let resp: v1::ListActivitiesResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "ListActivities",
                &v1::ListActivitiesRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        for record in &resp.records {
            let ak = validate_activity_record(record, None)?;
            if !same_run(key, &ak.namespace, &ak.workflow_id, &ak.run_id) {
                return Err(StoreError::CorruptRecord(
                    "activity list payload crosses the requested workflow run".into(),
                ));
            }
        }
        Ok(resp.records)
    }

    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        key.validate()?;
        let resp: v1::DeleteActivityResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteActivity",
                &v1::DeleteActivityRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        key.validate()?;
        let resp: v1::GetTimerResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetTimer",
                &v1::GetTimerRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        validate_found_payload("timer", resp.found, resp.record.is_some())?;
        if let Some(ref record) = resp.record {
            validate_timer_record(record, Some(key))?;
        }
        Ok(resp.record)
    }

    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        validate_timer_record(record, None)?;
        let _: v1::PutTimerResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "PutTimer",
                &v1::PutTimerRequest {
                    record: Some(record.clone()),
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        key.validate()?;
        let resp: v1::ListTimersResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "ListTimers",
                &v1::ListTimersRequest {
                    key: Some(key.to_proto()),
                    status: status as i32,
                },
                None,
            )
            .await?;
        for record in &resp.records {
            let tk = validate_timer_record(record, None)?;
            if !same_run(key, &tk.namespace, &tk.workflow_id, &tk.run_id) {
                return Err(StoreError::CorruptRecord(
                    "timer list payload crosses the requested workflow run".into(),
                ));
            }
            if status != v1::TimerStatus::Unspecified && record.status != status as i32 {
                return Err(StoreError::CorruptRecord(
                    "timer list payload does not match requested status".into(),
                ));
            }
        }
        Ok(resp.records)
    }

    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        key.validate()?;
        let resp: v1::DeleteTimerResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteTimer",
                &v1::DeleteTimerRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        key.validate()?;
        let resp: v1::GetEventResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetEvent",
                &v1::GetEventRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        validate_found_payload("event", resp.found, resp.record.is_some())?;
        if let Some(ref record) = resp.record {
            validate_event_record(record, Some(key))?;
        }
        Ok(resp.record)
    }

    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        validate_event_record(record, None)?;
        let _: v1::PutEventResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "PutEvent",
                &v1::PutEventRequest {
                    record: Some(record.clone()),
                },
                None,
            )
            .await?;
        Ok(())
    }

    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        let key = validate_event_delivery_record(record, None)?;
        let resp: v1::DeliverEventResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeliverEvent",
                &v1::DeliverEventRequest {
                    record: Some(record.clone()),
                },
                Some(&key),
            )
            .await?;
        match v1::EventDeliveryDisposition::try_from(resp.disposition) {
            Ok(
                d @ (v1::EventDeliveryDisposition::Created
                | v1::EventDeliveryDisposition::Idempotent),
            ) => Ok(d),
            _ => Err(StoreError::CorruptRecord(format!(
                "event delivery response has invalid disposition {}",
                resp.disposition
            ))),
        }
    }

    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        key.validate()?;
        let resp: v1::ListEventsResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "ListEvents",
                &v1::ListEventsRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        for record in &resp.records {
            let ek = validate_event_record(record, None)?;
            if !same_run(key, &ek.namespace, &ek.workflow_id, &ek.run_id) {
                return Err(StoreError::CorruptRecord(
                    "event list payload crosses the requested workflow run".into(),
                ));
            }
        }
        Ok(resp.records)
    }

    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        key.validate()?;
        let resp: v1::DeleteEventResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteEvent",
                &v1::DeleteEventRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        key.validate()?;
        let resp: v1::GetClaimResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "GetClaim",
                &v1::GetClaimRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        validate_found_payload("claim", resp.found, resp.record.is_some())?;
        if let Some(ref record) = resp.record {
            validate_claim_record(record, Some(key))?;
        }
        Ok(resp.record)
    }

    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        validate_claim_record(record, None)?;
        let resp: v1::TryCreateClaimResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "TryCreateClaim",
                &v1::TryCreateClaimRequest {
                    record: Some(record.clone()),
                },
                None,
            )
            .await?;
        Ok(resp.created)
    }

    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        key.validate()?;
        let resp: v1::ListClaimsResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "ListClaims",
                &v1::ListClaimsRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        for record in &resp.records {
            let ck = validate_claim_record(record, None)?;
            if !same_run(key, &ck.namespace, &ck.workflow_id, &ck.run_id) {
                return Err(StoreError::CorruptRecord(
                    "claim list payload crosses the requested workflow run".into(),
                ));
            }
        }
        Ok(resp.records)
    }

    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError> {
        key.validate()?;
        let resp: v1::DeleteClaimResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DeleteClaim",
                &v1::DeleteClaimRequest {
                    key: Some(key.to_proto()),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        self.query_sweep(namespace, now, max_age).await
    }

    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let resp: v1::DueTimersResponse = self
            .call_unary(
                RECORD_STORE_SERVICE,
                "DueTimers",
                &v1::DueTimersRequest {
                    namespace: namespace.to_string(),
                    now: Some(proto_timestamp(now)),
                },
                None,
            )
            .await?;
        decode_and_validate_due_timers(resp.due, namespace, now)
    }

    async fn acquire_execution(
        &self,
        req: &v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, StoreError> {
        validate_acquire_request(req)?;
        let resp: v1::AcquireExecutionResponse = self
            .call_unary(RECORD_STORE_SERVICE, "AcquireExecution", req, None)
            .await
            .map_err(normalize_fenced_remote_error)?;
        validate_acquire_response(req, &resp)?;
        Ok(resp)
    }

    async fn renew_execution(
        &self,
        req: &v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, StoreError> {
        validate_renew_request(req)?;
        let resp: v1::RenewExecutionResponse = self
            .call_unary(RECORD_STORE_SERVICE, "RenewExecution", req, None)
            .await
            .map_err(normalize_fenced_remote_error)?;
        validate_renew_response(req, &resp)?;
        Ok(resp)
    }

    async fn release_execution(
        &self,
        req: &v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, StoreError> {
        validate_release_request(req)?;
        let resp: v1::ReleaseExecutionResponse = self
            .call_unary(RECORD_STORE_SERVICE, "ReleaseExecution", req, None)
            .await
            .map_err(normalize_fenced_remote_error)?;
        validate_release_response(req, &resp)?;
        Ok(resp)
    }

    async fn apply_execution_mutations(
        &self,
        req: &v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, StoreError> {
        validate_apply_mutations_request(req, DEFAULT_MAX_EXECUTION_BATCH_BYTES)?;
        let resp: v1::ApplyExecutionMutationsResponse = self
            .call_unary(RECORD_STORE_SERVICE, "ApplyExecutionMutations", req, None)
            .await
            .map_err(normalize_fenced_remote_error)?;
        validate_apply_mutations_response(req, &resp)?;
        Ok(resp)
    }

    async fn get_execution_operation(
        &self,
        req: &v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, StoreError> {
        validate_get_operation_request(req)?;
        let resp: v1::GetExecutionOperationResponse = self
            .call_unary(RECORD_STORE_SERVICE, "GetExecutionOperation", req, None)
            .await
            .map_err(normalize_fenced_remote_error)?;
        validate_get_operation_response(req, &resp)?;
        Ok(resp)
    }
}

fn decode_and_validate_due_timers(
    entries: Vec<v1::DueTimer>,
    namespace: &str,
    now: SystemTime,
) -> Result<Vec<DueTimer>, StoreError> {
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let key_proto = entry
            .key
            .as_ref()
            .ok_or_else(|| StoreError::CorruptRecord("due timer entry missing key".into()))?;
        let record = entry
            .record
            .ok_or_else(|| StoreError::CorruptRecord("due timer entry missing record".into()))?;
        let workflow = entry
            .workflow
            .ok_or_else(|| StoreError::CorruptRecord("due timer entry missing workflow".into()))?;
        let item = DueTimer {
            key: timer_key_from_proto(key_proto),
            record,
            workflow,
        };
        validate_due_timer(&item, namespace, now)?;
        out.push(item);
    }
    Ok(out)
}

#[async_trait]
impl QueryStore for ConnectStore {
    async fn query_workflows(
        &self,
        request: &v1::ListWorkflowsRequest,
    ) -> Result<v1::ListWorkflowsResponse, StoreError> {
        let resp: v1::ListWorkflowsResponse = self
            .call_unary(RECORD_QUERY_SERVICE, "ListWorkflows", request, None)
            .await?;
        for record in &resp.records {
            let key = validate_workflow_record(record, None)?;
            if !request.namespace.is_empty()
                && normalized_namespace(&key.namespace) != request.namespace
            {
                return Err(StoreError::CorruptRecord(
                    "workflow query payload crosses the requested namespace".into(),
                ));
            }
            if !request.workflow_id.is_empty() && key.workflow_id != request.workflow_id {
                return Err(StoreError::CorruptRecord(
                    "workflow query payload crosses the requested workflow_id".into(),
                ));
            }
            if request.status != v1::WorkflowStatus::Unspecified as i32
                && record.status != request.status
            {
                return Err(StoreError::CorruptRecord(
                    "workflow query payload does not match the requested status".into(),
                ));
            }
        }
        Ok(resp)
    }

    async fn query_activities(
        &self,
        request: &v1::RecordQueryServiceListActivitiesRequest,
    ) -> Result<v1::RecordQueryServiceListActivitiesResponse, StoreError> {
        let resp: v1::RecordQueryServiceListActivitiesResponse = self
            .call_unary(RECORD_QUERY_SERVICE, "ListActivities", request, None)
            .await?;
        for record in &resp.records {
            let key = validate_activity_record(record, None)?;
            if !request.namespace.is_empty()
                && normalized_namespace(&key.namespace) != request.namespace
            {
                return Err(StoreError::CorruptRecord(
                    "activity query payload crosses the requested namespace".into(),
                ));
            }
            if !request.workflow_id.is_empty() && key.workflow_id != request.workflow_id {
                return Err(StoreError::CorruptRecord(
                    "activity query payload crosses the requested workflow_id".into(),
                ));
            }
            if !request.run_id.is_empty() && key.run_id != request.run_id {
                return Err(StoreError::CorruptRecord(
                    "activity query payload crosses the requested run_id".into(),
                ));
            }
            if request.status != v1::ActivityStatus::Unspecified as i32
                && record.status != request.status
            {
                return Err(StoreError::CorruptRecord(
                    "activity query payload does not match the requested status".into(),
                ));
            }
        }
        Ok(resp)
    }

    async fn query_sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        let resp: v1::SweepResponse = self
            .call_unary(
                RECORD_QUERY_SERVICE,
                "Sweep",
                &v1::SweepRequest {
                    namespace: namespace.to_string(),
                    now: Some(proto_timestamp(now)),
                    max_age: Some(proto_duration(max_age)),
                },
                None,
            )
            .await?;
        Ok(resp.deleted)
    }

    async fn query_due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        let resp: v1::RecordQueryServiceDueTimersResponse = self
            .call_unary(
                RECORD_QUERY_SERVICE,
                "DueTimers",
                &v1::RecordQueryServiceDueTimersRequest {
                    namespace: namespace.to_string(),
                    now: Some(proto_timestamp(now)),
                },
                None,
            )
            .await?;
        decode_and_validate_due_timers(resp.due, namespace, now)
    }
}
