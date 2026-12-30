//! Offline mocked HTTP S3 integration tests for OpenDAL `services-s3` +
//! `http-transport-reqwest`, `probe_conditional_write`, atomic `If-None-Match: *`
//! fencing, `_latest` pointers, `_due` timer ledger, and durable workflows.

#![cfg(feature = "s3")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use prost::{Message, Name};
use temporaless::storage::{
    ActivityKey, ClaimKey, DEFAULT_NAMESPACE, EventKey, OpenDALStore, QueryStore, S3Config, Store,
    StoreError, TimerKey, WorkflowKey, probe_conditional_write, proto_timestamp,
};
use temporaless::v1;
use temporaless::workflow::{
    ActivityError, ActivityOptions, RunError, WorkflowOptions, execute_activity, run, send_event,
    sleep, wait_event,
};
use tokio::net::TcpListener;

#[derive(Clone)]
struct MockS3State {
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    enforce_if_not_exists: bool,
}

impl MockS3State {
    fn new(enforce_if_not_exists: bool) -> Self {
        Self {
            objects: Arc::new(Mutex::new(BTreeMap::new())),
            enforce_if_not_exists,
        }
    }
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_param(uri: &Uri, name: &str) -> String {
    uri.query()
        .unwrap_or("")
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| percent_decode(v))
        .unwrap_or_default()
}

fn xml_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

async fn s3_list_bucket(
    State(state): State<MockS3State>,
    Path(bucket): Path<String>,
    uri: Uri,
) -> Response {
    let prefix = query_param(&uri, "prefix");
    let delimiter = query_param(&uri, "delimiter");
    let guard = state.objects.lock().unwrap();

    let mut contents_xml = String::new();
    let mut common_prefixes: BTreeSet<String> = BTreeSet::new();

    for (full_key, data) in guard.iter() {
        let Some(key) = full_key.strip_prefix(&format!("{bucket}/")) else {
            continue;
        };
        if !key.starts_with(&prefix) {
            continue;
        }
        let rest = &key[prefix.len()..];
        if !delimiter.is_empty()
            && let Some(pos) = rest.find(&delimiter)
        {
            common_prefixes.insert(format!("{prefix}{}{delimiter}", &rest[..pos]));
            continue;
        }
        contents_xml.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>2026-05-04T09:30:00.000Z</LastModified><Size>{}</Size><ETag>\"{}\"</ETag></Contents>",
            xml_escape(key),
            data.len(),
            data.len()
        ));
    }

    let mut prefixes_xml = String::new();
    for cp in common_prefixes {
        prefixes_xml.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_escape(&cp)
        ));
    }

    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>{}</Name><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>{}{}</ListBucketResult>",
        xml_escape(&bucket),
        xml_escape(&prefix),
        contents_xml,
        prefixes_xml
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

async fn s3_get_object(
    State(state): State<MockS3State>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    let full = format!("{bucket}/{key}");
    let guard = state.objects.lock().unwrap();
    match guard.get(&full) {
        Some(data) => {
            let mut resp = (StatusCode::OK, data.clone()).into_response();
            resp.headers_mut().insert(
                header::ETAG,
                HeaderValue::from_str(&format!("\"{}\"", data.len())).unwrap(),
            );
            resp
        }
        None => (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/xml")],
            "<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>",
        )
            .into_response(),
    }
}

async fn s3_head_object(
    State(state): State<MockS3State>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    let full = format!("{bucket}/{key}");
    let guard = state.objects.lock().unwrap();
    match guard.get(&full) {
        Some(data) => {
            let mut resp = StatusCode::OK.into_response();
            resp.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&data.len().to_string()).unwrap(),
            );
            resp.headers_mut().insert(
                header::ETAG,
                HeaderValue::from_str(&format!("\"{}\"", data.len())).unwrap(),
            );
            resp
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_put_object(
    State(state): State<MockS3State>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let full = format!("{bucket}/{key}");
    let if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == "*");
    let mut guard = state.objects.lock().unwrap();
    if if_none_match && state.enforce_if_not_exists && guard.contains_key(&full) {
        return (
            StatusCode::PRECONDITION_FAILED,
            [(header::CONTENT_TYPE, "application/xml")],
            "<Error><Code>PreconditionFailed</Code><Message>Object already exists</Message></Error>",
        )
            .into_response();
    }
    let len = body.len();
    guard.insert(full, body.to_vec());
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut().insert(
        header::ETAG,
        HeaderValue::from_str(&format!("\"{len}\"")).unwrap(),
    );
    resp
}

async fn s3_delete_object(
    State(state): State<MockS3State>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    let full = format!("{bucket}/{key}");
    state.objects.lock().unwrap().remove(&full);
    StatusCode::NO_CONTENT.into_response()
}

async fn spawn_mock_s3(
    enforce_if_not_exists: bool,
) -> (String, MockS3State, tokio::task::JoinHandle<()>) {
    let state = MockS3State::new(enforce_if_not_exists);
    let app = Router::new()
        .route("/{bucket}", get(s3_list_bucket))
        .route("/{bucket}/", get(s3_list_bucket))
        .route(
            "/{bucket}/{*key}",
            get(s3_get_object)
                .head(s3_head_object)
                .put(s3_put_object)
                .delete(s3_delete_object),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state, handle)
}

#[derive(Clone, PartialEq, Message)]
struct StringValue {
    #[prost(string, tag = "1")]
    value: String,
}

impl Name for StringValue {
    const NAME: &'static str = "StringValue";
    const PACKAGE: &'static str = "google.protobuf";
}

fn sv(v: &str) -> StringValue {
    StringValue { value: v.into() }
}

#[tokio::test]
async fn s3_probe_detects_enforced_if_not_exists_and_runs_full_lifecycle() {
    let (endpoint, state, handle) = spawn_mock_s3(true).await;
    let config = S3Config::new("durable-records", "us-east-1")
        .with_endpoint(&endpoint)
        .with_root("/tenant-a")
        .with_credentials("test-ak", "test-sk");

    let raw = OpenDALStore::from_s3(&config).unwrap();
    let store = Arc::new(
        OpenDALStore::new_probed(raw.operator().clone(), "startup")
            .await
            .unwrap(),
    );
    assert_eq!(
        store.claim_capability(),
        v1::ClaimCapability::CreateOnlyClaims
    );
    assert_eq!(
        store.event_delivery_capability(),
        v1::EventDeliveryCapability::CreateOnly
    );
    // Probe object must be cleaned up.
    assert!(
        !state
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|k| k.contains("_capability_probe"))
    );

    // Concurrent claim race over mocked S3: exactly one winner.
    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf-s3", "r1", "workflow:execution").to_proto()),
        owner_id: "worker-1".into(),
        resource_type: v1::ClaimResourceType::Workflow as i32,
        resource_id: "wf-s3".into(),
        created_at: Some(proto_timestamp(SystemTime::now())),
        ..Default::default()
    };
    let (r1, r2) = tokio::join!(
        store.try_create_claim(&claim),
        store.try_create_claim(&claim)
    );
    let wins = usize::from(r1.unwrap()) + usize::from(r2.unwrap());
    assert_eq!(wins, 1, "exactly one conditional create must win on S3");
    assert!(
        store
            .delete_claim(&ClaimKey::new("wf-s3", "r1", "workflow:execution"))
            .await
            .unwrap()
    );

    // Atomic DeliverEvent over S3 (Created -> Idempotent -> EventConflict).
    let ev_key = EventKey::new("wf-s3", "r1", "approval");
    assert_eq!(
        send_event(store.as_ref(), &ev_key, &sv("yes"))
            .await
            .unwrap(),
        v1::EventDeliveryDisposition::Created
    );
    assert_eq!(
        send_event(store.as_ref(), &ev_key, &sv("yes"))
            .await
            .unwrap(),
        v1::EventDeliveryDisposition::Idempotent
    );
    assert!(matches!(
        send_event(store.as_ref(), &ev_key, &sv("no")).await,
        Err(StoreError::EventConflict(_))
    ));
    assert!(store.delete_event(&ev_key).await.unwrap());

    // End-to-end durable workflow with claim_owner_id, concurrency_key, activity, sleep, and event over S3.
    let wf_opts = WorkflowOptions::new("wf-s3", "r1")
        .with_claim_owner("worker-s3")
        .with_concurrency("vendor:s3", 2);

    let first = run::<StringValue, StringValue, _, _>(
        store.clone(),
        wf_opts.clone(),
        sv("payload"),
        |_w, input| async move {
            let fetched: StringValue =
                execute_activity(ActivityOptions::new("step1"), input, |req| async move {
                    Ok::<StringValue, ActivityError>(sv(&format!("fetched:{}", req.value)))
                })
                .await?;
            sleep("wait1", Duration::from_millis(20)).await?;
            let sig: StringValue = wait_event("approval").await?;
            Ok(sv(&format!("{}:{}", fetched.value, sig.value)))
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(first, RunError::TimerPending { ref timer_id, .. } if timer_id == "wait1"));

    // Simulate interrupted canonical timer write by deleting canonical point in S3;
    // due_timers repairs it on scan 1 and dispatches on scan 2.
    tokio::time::sleep(Duration::from_millis(30)).await;
    state
        .objects
        .lock()
        .unwrap()
        .retain(|k, _| !k.ends_with("/timer/wait1.binpb"));
    let first_scan = store.due_timers("", SystemTime::now()).await.unwrap();
    assert!(first_scan.is_empty());
    let second_scan = store.due_timers("", SystemTime::now()).await.unwrap();
    assert_eq!(second_scan.len(), 1);
    assert_eq!(second_scan[0].key.timer_id, "wait1");

    // Resume after sleep -> pauses at EventPending.
    let second = run::<StringValue, StringValue, _, _>(
        store.clone(),
        wf_opts.clone(),
        sv("payload"),
        |_w, input| async move {
            let fetched: StringValue =
                execute_activity(ActivityOptions::new("step1"), input, |_req| async move {
                    panic!("completed activity must replay without executing")
                })
                .await?;
            sleep("wait1", Duration::from_millis(20)).await?;
            let sig: StringValue = wait_event("approval").await?;
            Ok(sv(&format!("{}:{}", fetched.value, sig.value)))
        },
    )
    .await
    .unwrap_err();
    assert!(
        matches!(second, RunError::EventPending { ref event_id, .. } if event_id == "approval")
    );

    // Deliver event and complete.
    send_event(store.as_ref(), &ev_key, &sv("approved"))
        .await
        .unwrap();
    let done = run::<StringValue, StringValue, _, _>(
        store.clone(),
        wf_opts,
        sv("payload"),
        |_w, input| async move {
            let fetched: StringValue =
                execute_activity(ActivityOptions::new("step1"), input, |_req| async move {
                    panic!("completed activity must replay")
                })
                .await?;
            sleep("wait1", Duration::from_millis(20)).await?;
            let sig: StringValue = wait_event("approval").await?;
            Ok(sv(&format!("{}:{}", fetched.value, sig.value)))
        },
    )
    .await
    .unwrap();
    assert_eq!(done.value, "fetched:payload:approved");

    // Verify _latest pointer and QueryStore over S3.
    let latest = store
        .get_latest_workflow_run(DEFAULT_NAMESPACE, "wf-s3")
        .await
        .unwrap()
        .expect("latest pointer");
    assert_eq!(latest.key.unwrap().run_id, "r1");
    assert_eq!(latest.status, v1::WorkflowStatus::Completed as i32);

    let wf_query = store
        .query_workflows(&v1::ListWorkflowsRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: "wf-s3".into(),
            status: v1::WorkflowStatus::Completed as i32,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(wf_query.records.len(), 1);

    let act_query = store
        .query_activities(&v1::RecordQueryServiceListActivitiesRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: "wf-s3".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(act_query.records.len(), 1);
    assert_eq!(
        act_query.records[0].key.as_ref().unwrap().activity_id,
        "step1"
    );

    // Delete run cleans up workflow, activity, timer, and event records.
    let deleted = store
        .delete_run(&WorkflowKey::new("wf-s3", "r1"))
        .await
        .unwrap();
    assert!(deleted >= 4);
    assert!(
        store
            .get_activity(&ActivityKey::new("wf-s3", "r1", "step1"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_timer(&TimerKey::new("wf-s3", "r1", "wait1"))
            .await
            .unwrap()
            .is_none()
    );

    handle.abort();
}

#[tokio::test]
async fn s3_probe_degrades_honestly_when_backend_ignores_if_none_match() {
    let (endpoint, _state, handle) = spawn_mock_s3(false).await;
    let config = S3Config::new("lenient-s3", "us-east-1")
        .with_endpoint(&endpoint)
        .with_credentials("ak", "sk");

    let raw = OpenDALStore::from_s3(&config).unwrap();
    let proven = probe_conditional_write(raw.operator(), "check")
        .await
        .unwrap();
    assert!(
        !proven,
        "probe must return false when backend overwrites despite If-None-Match: *"
    );

    let store = Arc::new(
        OpenDALStore::new_probed(raw.operator().clone(), "startup")
            .await
            .unwrap(),
    );
    assert_eq!(store.claim_capability(), v1::ClaimCapability::NoClaims);
    assert_eq!(
        store.event_delivery_capability(),
        v1::EventDeliveryCapability::NoAtomicCreate
    );

    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf", "r1", "workflow:execution").to_proto()),
        ..Default::default()
    };
    assert!(matches!(
        store.try_create_claim(&claim).await,
        Err(StoreError::Unsupported(_))
    ));
    assert!(matches!(
        send_event(store.as_ref(), &EventKey::new("wf", "r1", "ev"), &sv("hi")).await,
        Err(StoreError::Unsupported(_))
    ));

    // Workflow requiring claims fails closed before touching storage or body.
    let err = run::<StringValue, StringValue, _, _>(
        store,
        WorkflowOptions::new("wf", "r1").with_claim_owner("worker-1"),
        sv("x"),
        |_w, _input| async { panic!("must not run when backend lacks claims") },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        RunError::ClaimCapabilityUnsupported {
            capability: v1::ClaimCapability::NoClaims,
            ..
        }
    ));

    handle.abort();
}

#[tokio::test]
async fn s3_from_scheme_and_debug_redaction() {
    let (endpoint, _state, handle) = spawn_mock_s3(true).await;
    let mut opts = BTreeMap::new();
    opts.insert("bucket".into(), "scheme-bucket".into());
    opts.insert("endpoint".into(), endpoint.clone());
    opts.insert("region".into(), "us-west-2".into());
    opts.insert("access_key_id".into(), "super-secret-ak".into());
    opts.insert("secret_access_key".into(), "super-secret-sk".into());

    let store = OpenDALStore::from_scheme("s3", &opts).unwrap();
    assert!(
        probe_conditional_write(store.operator(), "scheme")
            .await
            .unwrap()
    );

    assert!(matches!(
        OpenDALStore::from_scheme("memory", &BTreeMap::new()),
        Err(StoreError::InvalidConfig(_))
    ));
    assert!(matches!(
        OpenDALStore::from_scheme("s3", &BTreeMap::new()),
        Err(StoreError::InvalidConfig(_))
    ));

    let cfg = S3Config::new("b", "us-east-1")
        .with_credentials("my-ak-leak", "my-sk-leak")
        .with_session_token("my-tok-leak");
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("my-ak-leak"));
    assert!(!dbg.contains("my-sk-leak"));
    assert!(!dbg.contains("my-tok-leak"));

    handle.abort();
}
