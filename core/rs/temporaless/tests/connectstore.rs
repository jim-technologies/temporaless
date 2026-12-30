//! Offline integration tests for `ConnectStore` HTTP client and reusable Axum
//! `RecordStoreService` / `RecordQueryService` handlers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use axum::routing::post;
use prost::{Message, Name};
use tempfile::TempDir;
use temporaless::connectstore::{
    ConnectStore, ConnectStoreOptions, RouterOptions, combined_router, record_query_router,
    record_store_router, with_bearer_auth,
};
use temporaless::storage::{
    ActivityKey, ClaimKey, DEFAULT_NAMESPACE, EventKey, OpenDALStore, QueryStore, Store,
    StoreError, TimerKey, WorkflowKey, proto_timestamp,
};
use temporaless::v1;
use temporaless::workflow::{
    ActivityError, ActivityOptions, PollOptions, RetryPolicy, RunError, WorkflowOptions,
    execute_activity, run, send_event, sleep, wait_event_with_poll,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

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

async fn spawn_connect_server(
    store: Arc<OpenDALStore>,
    token: Option<&str>,
) -> (String, tokio::task::JoinHandle<()>) {
    let mut app = combined_router(store.clone(), Some(store), RouterOptions::default());
    if let Some(tok) = token {
        app = with_bearer_auth(app, tok);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn connectstore_full_record_store_and_query_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let backend = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());
    let (base_url, handle) = spawn_connect_server(backend, Some("tok-123")).await;

    let client = ConnectStore::new(
        ConnectStoreOptions::new(&base_url)
            .with_bearer_token("tok-123")
            .with_timeout(Duration::from_secs(10))
            .with_header("request-id", "req-test-1"),
    )
    .unwrap();

    // Capabilities
    let caps = client.get_store_capabilities().await.unwrap();
    assert_eq!(
        caps.claim_capability,
        v1::ClaimCapability::CreateOnlyClaims as i32
    );
    assert_eq!(
        caps.event_delivery_capability,
        v1::EventDeliveryCapability::CreateOnly as i32
    );
    assert_eq!(
        caps.fenced_execution_capability,
        v1::FencedExecutionCapability::Unsupported as i32
    );

    // Workflows + _latest pointer
    let t1 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let t2 = t1 + Duration::from_secs(60);
    let wf1 = v1::WorkflowRecord {
        schema_version: v1::RecordSchemaVersion::Workflow as i32,
        key: Some(WorkflowKey::new("wf-rpc", "r1").to_proto()),
        workflow_type: "workflow:a->b".into(),
        status: v1::WorkflowStatus::Completed as i32,
        created_at: Some(proto_timestamp(t1)),
        completed_at: Some(proto_timestamp(t1)),
        run_order_time: Some(proto_timestamp(t1)),
        ..Default::default()
    };
    let wf2 = v1::WorkflowRecord {
        schema_version: v1::RecordSchemaVersion::Workflow as i32,
        key: Some(WorkflowKey::new("wf-rpc", "r2").to_proto()),
        workflow_type: "workflow:a->b".into(),
        status: v1::WorkflowStatus::InProgress as i32,
        created_at: Some(proto_timestamp(t2)),
        run_order_time: Some(proto_timestamp(t2)),
        ..Default::default()
    };
    client.put_workflow(&wf1).await.unwrap();
    client.put_workflow(&wf2).await.unwrap();

    let got_wf1 = client
        .get_workflow(&WorkflowKey::new("wf-rpc", "r1"))
        .await
        .unwrap()
        .expect("wf1 present");
    assert_eq!(got_wf1.status, v1::WorkflowStatus::Completed as i32);
    assert!(
        client
            .get_workflow(&WorkflowKey::new("wf-rpc", "missing"))
            .await
            .unwrap()
            .is_none()
    );

    let latest = client
        .get_latest_workflow_run(DEFAULT_NAMESPACE, "wf-rpc")
        .await
        .unwrap()
        .expect("latest pointer");
    assert_eq!(latest.key.unwrap().run_id, "r2");

    // Activities
    for i in 0..3 {
        let act = v1::ActivityRecord {
            schema_version: v1::RecordSchemaVersion::Activity as i32,
            key: Some(ActivityKey::new("wf-rpc", "r2", format!("a{i}")).to_proto()),
            activity_type: "activity:a->b".into(),
            status: v1::ActivityStatus::Completed as i32,
            created_at: Some(proto_timestamp(t2 + Duration::from_secs(i))),
            completed_at: Some(proto_timestamp(t2 + Duration::from_secs(i))),
            ..Default::default()
        };
        client.put_activity(&act).await.unwrap();
    }
    assert_eq!(
        client
            .list_activities(&WorkflowKey::new("wf-rpc", "r2"))
            .await
            .unwrap()
            .len(),
        3
    );
    assert!(
        client
            .delete_activity(&ActivityKey::new("wf-rpc", "r2", "a2"))
            .await
            .unwrap()
    );
    assert!(
        client
            .get_activity(&ActivityKey::new("wf-rpc", "r2", "a2"))
            .await
            .unwrap()
            .is_none()
    );

    // Timers + DueTimers
    let past = proto_timestamp(SystemTime::now() - Duration::from_secs(10));
    let timer = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(TimerKey::new("wf-rpc", "r2", "wake").to_proto()),
        timer_kind: v1::TimerKind::Sleep as i32,
        duration: Some(prost_types::Duration {
            seconds: 5,
            nanos: 0,
        }),
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(past),
        created_at: Some(past),
        ..Default::default()
    };
    client.put_timer(&timer).await.unwrap();
    assert_eq!(
        client
            .list_timers(
                &WorkflowKey::new("wf-rpc", "r2"),
                v1::TimerStatus::Scheduled
            )
            .await
            .unwrap()
            .len(),
        1
    );
    let due = client
        .due_timers(DEFAULT_NAMESPACE, SystemTime::now())
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].key.timer_id, "wake");

    // Events + atomic DeliverEvent (Created -> Idempotent -> EventConflict across HTTP)
    let ev_key = EventKey::new("wf-rpc", "r2", "sig");
    assert_eq!(
        send_event(&client, &ev_key, &sv("v1")).await.unwrap(),
        v1::EventDeliveryDisposition::Created
    );
    assert_eq!(
        send_event(&client, &ev_key, &sv("v1")).await.unwrap(),
        v1::EventDeliveryDisposition::Idempotent
    );
    assert!(matches!(
        send_event(&client, &ev_key, &sv("v2")).await,
        Err(StoreError::EventConflict(_))
    ));
    assert_eq!(
        client
            .list_events(&WorkflowKey::new("wf-rpc", "r2"))
            .await
            .unwrap()
            .len(),
        1
    );

    // Claims
    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf-rpc", "r2", "workflow:execution").to_proto()),
        owner_id: "worker-rpc".into(),
        resource_type: v1::ClaimResourceType::Workflow as i32,
        resource_id: "wf-rpc".into(),
        created_at: Some(proto_timestamp(SystemTime::now())),
        ..Default::default()
    };
    assert!(client.try_create_claim(&claim).await.unwrap());
    assert!(!client.try_create_claim(&claim).await.unwrap());
    assert_eq!(
        client
            .list_claims(&WorkflowKey::new("wf-rpc", "r2"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        client
            .delete_claim(&ClaimKey::new("wf-rpc", "r2", "workflow:execution"))
            .await
            .unwrap()
    );

    // RecordQueryService: ordering + pagination + activities + due timers + sweep
    let page1 = client
        .query_workflows(&v1::ListWorkflowsRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: "wf-rpc".into(),
            order_by: "created_at desc".into(),
            page_size: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page1.records.len(), 1);
    assert_eq!(page1.records[0].key.as_ref().unwrap().run_id, "r2");
    assert!(!page1.next_page_token.is_empty());

    let page2 = client
        .query_workflows(&v1::ListWorkflowsRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: "wf-rpc".into(),
            order_by: "created_at desc".into(),
            page_size: 1,
            page_token: page1.next_page_token,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page2.records.len(), 1);
    assert_eq!(page2.records[0].key.as_ref().unwrap().run_id, "r1");
    assert!(page2.next_page_token.is_empty());

    let act_page = client
        .query_activities(&v1::RecordQueryServiceListActivitiesRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            workflow_id: "wf-rpc".into(),
            order_by: "created_at asc".into(),
            page_size: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(act_page.records.len(), 1);
    assert_eq!(act_page.records[0].key.as_ref().unwrap().activity_id, "a0");
    assert!(!act_page.next_page_token.is_empty());

    let q_due = client
        .query_due_timers(DEFAULT_NAMESPACE, SystemTime::now())
        .await
        .unwrap();
    assert_eq!(q_due.len(), 1);

    let swept = client
        .query_sweep(
            DEFAULT_NAMESPACE,
            SystemTime::now(),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
    assert_eq!(swept, 1, "r1 is old COMPLETED and should be swept");

    let deleted = client
        .delete_run(&WorkflowKey::new("wf-rpc", "r2"))
        .await
        .unwrap();
    assert!(deleted >= 4);

    handle.abort();
}

#[tokio::test]
async fn connectstore_runs_full_durable_workflow_with_claims_retries_sleep_and_poll() {
    let tmp = TempDir::new().unwrap();
    let backend = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());
    let (base_url, handle) = spawn_connect_server(backend, Some("wf-token")).await;

    let store = Arc::new(
        ConnectStore::new(ConnectStoreOptions::new(&base_url).with_bearer_token("wf-token"))
            .unwrap(),
    );

    let opts = WorkflowOptions::new("remote-wf", "run-1")
        .with_claim_owner("remote-worker")
        .with_concurrency("remote:pool", 2);
    let attempts = Arc::new(AtomicUsize::new(0));

    // Invocation 1: activity fails once -> durable retry timer pending.
    let retry_policy = RetryPolicy {
        maximum_attempts: 2,
        initial_interval: Duration::from_millis(25),
        backoff_coefficient: 1.0,
        maximum_interval: Duration::from_millis(25),
        non_retryable_error_codes: Vec::new(),
        durable_backoff_threshold: Duration::from_millis(20),
    };
    let e1 = run::<StringValue, StringValue, _, _>(store.clone(), opts.clone(), sv("in"), {
        let attempts = attempts.clone();
        let retry_policy = retry_policy.clone();
        move |_w, input| async move {
            let step: StringValue = execute_activity(
                ActivityOptions::new("fetch")
                    .with_retry_policy(retry_policy)
                    .with_retry_timer_id("retry:fetch"),
                input,
                |req| {
                    let attempts = attempts.clone();
                    async move {
                        if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                            Err(ActivityError::new("rate_limited", "429"))
                        } else {
                            Ok(sv(&format!("ok:{}", req.value)))
                        }
                    }
                },
            )
            .await?;
            sleep("nap", Duration::from_millis(20)).await?;
            let ev: StringValue = wait_event_with_poll(
                "done",
                PollOptions::new("poll:done", Duration::from_millis(20)),
            )
            .await?;
            Ok(sv(&format!("{}:{}", step.value, ev.value)))
        }
    })
    .await
    .unwrap_err();
    assert!(matches!(e1, RunError::TimerPending { ref timer_id, .. } if timer_id == "retry:fetch"));

    // Invocation 2 (after retry timer fires): activity succeeds -> pauses at sleep("nap").
    tokio::time::sleep(Duration::from_millis(35)).await;
    let e2 = run::<StringValue, StringValue, _, _>(store.clone(), opts.clone(), sv("in"), {
        let attempts = attempts.clone();
        let retry_policy = retry_policy.clone();
        move |_w, input| async move {
            let step: StringValue = execute_activity(
                ActivityOptions::new("fetch")
                    .with_retry_policy(retry_policy)
                    .with_retry_timer_id("retry:fetch"),
                input,
                |req| {
                    let attempts = attempts.clone();
                    async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        Ok::<StringValue, ActivityError>(sv(&format!("ok:{}", req.value)))
                    }
                },
            )
            .await?;
            sleep("nap", Duration::from_millis(20)).await?;
            let ev: StringValue = wait_event_with_poll(
                "done",
                PollOptions::new("poll:done", Duration::from_millis(20)),
            )
            .await?;
            Ok(sv(&format!("{}:{}", step.value, ev.value)))
        }
    })
    .await
    .unwrap_err();
    assert!(matches!(e2, RunError::TimerPending { ref timer_id, .. } if timer_id == "nap"));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    // Invocation 3 (after sleep): pauses at polled event.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let e3 = run::<StringValue, StringValue, _, _>(store.clone(), opts.clone(), sv("in"), {
        let retry_policy = retry_policy.clone();
        move |_w, input| async move {
            let step: StringValue = execute_activity(
                ActivityOptions::new("fetch")
                    .with_retry_policy(retry_policy)
                    .with_retry_timer_id("retry:fetch"),
                input,
                |_req| async move { panic!("must replay completed activity") },
            )
            .await?;
            sleep("nap", Duration::from_millis(20)).await?;
            let ev: StringValue = wait_event_with_poll(
                "done",
                PollOptions::new("poll:done", Duration::from_millis(20)),
            )
            .await?;
            Ok(sv(&format!("{}:{}", step.value, ev.value)))
        }
    })
    .await
    .unwrap_err();
    assert!(matches!(
        e3,
        RunError::EventPending { ref event_id, wake_at: Some(_) } if event_id == "done"
    ));

    // Deliver event and complete.
    send_event(
        store.as_ref(),
        &EventKey::new("remote-wf", "run-1", "done"),
        &sv("yes"),
    )
    .await
    .unwrap();
    let final_resp = run::<StringValue, StringValue, _, _>(store.clone(), opts, sv("in"), {
        move |_w, input| async move {
            let step: StringValue = execute_activity(
                ActivityOptions::new("fetch")
                    .with_retry_policy(retry_policy)
                    .with_retry_timer_id("retry:fetch"),
                input,
                |_req| async move { panic!("must replay") },
            )
            .await?;
            sleep("nap", Duration::from_millis(20)).await?;
            let ev: StringValue = wait_event_with_poll(
                "done",
                PollOptions::new("poll:done", Duration::from_millis(20)),
            )
            .await?;
            Ok(sv(&format!("{}:{}", step.value, ev.value)))
        }
    })
    .await
    .unwrap();
    assert_eq!(final_resp.value, "ok:in:yes");

    // All three timers (retry, sleep, poll) must be FIRED.
    for timer_id in ["retry:fetch", "nap", "poll:done"] {
        let t = store
            .get_timer(&TimerKey::new("remote-wf", "run-1", timer_id))
            .await
            .unwrap()
            .expect("timer exists");
        assert_eq!(
            t.status,
            v1::TimerStatus::Fired as i32,
            "timer {timer_id} should be FIRED"
        );
    }

    handle.abort();
}

#[tokio::test]
async fn connectstore_enforces_auth_fencing_unimplemented_and_no_claims_capability() {
    let tmp = TempDir::new().unwrap();
    let op = OpenDALStore::from_fs(tmp.path())
        .unwrap()
        .operator()
        .clone();
    let no_claims = Arc::new(OpenDALStore::with_conditional_writes(op, false));
    let (base_url, handle) = spawn_connect_server(no_claims, Some("real-secret")).await;

    // Missing auth fails closed.
    let unauth = ConnectStore::from_address(&base_url).unwrap();
    assert!(matches!(
        unauth.get_store_capabilities().await,
        Err(StoreError::Remote { ref code, .. }) if code == "unauthenticated"
    ));

    // Valid auth against NoClaims store: DeliverEvent returns Unsupported via EventDeliveryErrorDetail.
    let authed =
        ConnectStore::new(ConnectStoreOptions::new(&base_url).with_bearer_token("real-secret"))
            .unwrap();
    let caps = authed.get_store_capabilities().await.unwrap();
    assert_eq!(caps.claim_capability, v1::ClaimCapability::NoClaims as i32);
    assert_eq!(
        caps.event_delivery_capability,
        v1::EventDeliveryCapability::NoAtomicCreate as i32
    );
    assert!(matches!(
        send_event(&authed, &EventKey::new("wf", "r1", "ev"), &sv("a")).await,
        Err(StoreError::Unsupported(_))
    ));
    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf", "r1", "workflow:execution").to_proto()),
        ..Default::default()
    };
    assert!(matches!(
        authed.try_create_claim(&claim).await,
        Err(StoreError::Remote { ref code, .. }) if code == "failed_precondition"
    ));

    // Reserved fenced execution RPCs return 501 / unimplemented.
    let http = reqwest::Client::new();
    for method in [
        "AcquireExecution",
        "RenewExecution",
        "ReleaseExecution",
        "ApplyExecutionMutations",
        "GetExecutionOperation",
    ] {
        let resp = http
            .post(format!(
                "{base_url}/temporaless.v1.RecordStoreService/{method}"
            ))
            .header(header::AUTHORIZATION, "Bearer real-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED, "{method}");
    }

    handle.abort();
}

#[tokio::test]
async fn axum_routers_compose_cleanly_and_support_proto_json_codecs() {
    let tmp = TempDir::new().unwrap();
    let store = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());

    // Simulate embedding both routers into a larger Axum application.
    let app = Router::new()
        .merge(record_store_router(store.clone()))
        .merge(record_query_router(store));

    // PutWorkflow via canonical ProtoJSON.
    let put_body = serde_json::json!({
        "record": {
            "schemaVersion": "RECORD_SCHEMA_VERSION_WORKFLOW",
            "key": { "namespace": "default", "workflowId": "wf-json", "runId": "r1" },
            "workflowType": "workflow:a->b",
            "status": "WORKFLOW_STATUS_COMPLETED",
            "createdAt": "2026-05-04T09:30:00Z",
            "completedAt": "2026-05-04T09:31:00Z"
        }
    })
    .to_string();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/temporaless.v1.RecordStoreService/PutWorkflow")
                .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                .header("connect-protocol-version", "1")
                .body(Body::from(put_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
    assert_eq!(
        resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );

    // ListWorkflows via ProtoJSON on RecordQueryService.
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/temporaless.v1.RecordQueryService/ListWorkflows")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"namespace":"default","workflowId":"wf-json"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(list_resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json["records"].as_array().unwrap().len(), 1);
    assert_eq!(json["records"][0]["key"]["runId"], "r1");

    // Unsupported media type returns 415.
    let bad_ct = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/temporaless.v1.RecordStoreService/GetStoreCapabilities")
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Wrong connect-protocol-version returns 400.
    let bad_ver = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/temporaless.v1.RecordStoreService/GetStoreCapabilities")
                .header(header::CONTENT_TYPE, "application/json")
                .header("connect-protocol-version", "2")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_ver.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn connectstore_rejects_corrupt_responses_and_oversized_bodies() {
    let bad_app = Router::new()
        .route(
            "/temporaless.v1.RecordStoreService/GetWorkflow",
            post(|| async {
                // Corrupt: found=true with no record payload!
                let body = v1::GetWorkflowResponse {
                    found: true,
                    record: None,
                }
                .encode_to_vec();
                ([(header::CONTENT_TYPE, "application/proto")], body)
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetActivity",
            post(|| async {
                // Oversized payload.
                let body = vec![0u8; 4096];
                ([(header::CONTENT_TYPE, "application/proto")], body)
            }),
        )
        .route(
            "/temporaless.v1.RecordStoreService/GetEvent",
            post(|| async {
                // DataLoss remote error maps to StoreError::CorruptRecord.
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"code":"data_loss","message":"corrupt object"}"#,
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, bad_app).await;
    });

    let client = ConnectStore::new(
        ConnectStoreOptions::new(format!("http://{addr}")).with_max_response_bytes(512),
    )
    .unwrap();

    assert!(matches!(
        client.get_workflow(&WorkflowKey::new("wf", "r1")).await,
        Err(StoreError::CorruptRecord(_))
    ));
    assert!(matches!(
        client
            .get_activity(&ActivityKey::new("wf", "r1", "a1"))
            .await,
        Err(StoreError::Transport(_))
    ));
    assert!(matches!(
        client.get_event(&EventKey::new("wf", "r1", "e1")).await,
        Err(StoreError::CorruptRecord(_))
    ));

    handle.abort();
}
