//! Qualification test suite for `FENCED_EXECUTION_CAPABILITY_ATOMIC_RUN_MUTATIONS`
//! covering single-transaction store invariants, automatic stale-lease takeover,
//! split-brain exclusion, background heartbeat renewal, legacy-mutation refusal,
//! idempotent operation receipts, OpenDAL fail-closed behavior, and Connect HTTP
//! end-to-end roundtrips.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use prost::{Message, Name};
use tempfile::TempDir;
use temporaless::connectstore::{
    ConnectStore, ConnectStoreOptions, RouterOptions, combined_router, with_bearer_auth,
};
use temporaless::fenced::{
    MAX_EXECUTION_GENERATION, TransactionalStore, validate_fenced_execution_capabilities,
};
use temporaless::storage::{
    ActivityKey, ClaimKey, DueTimer, EventKey, OpenDALStore, QueryStore, Store, StoreError,
    TimerKey, WorkflowKey, proto_duration, proto_timestamp,
};
use temporaless::v1;
use temporaless::workflow::{
    ActivityError, ActivityOptions, PollOptions, RetryPolicy, RunError, WorkflowOptions, annotate,
    execute_activity, run, send_event, sleep, wait_event_with_poll,
};
use tokio::net::TcpListener;
use tokio::sync::Notify;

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

#[derive(Clone)]
struct FakeClock {
    now: Arc<Mutex<SystemTime>>,
}

impl FakeClock {
    fn new(start: SystemTime) -> Self {
        Self {
            now: Arc::new(Mutex::new(start)),
        }
    }

    fn get(&self) -> SystemTime {
        *self.now.lock().unwrap()
    }

    fn advance(&self, delta: Duration) {
        let mut guard = self.now.lock().unwrap();
        *guard += delta;
    }

    fn as_fn(&self) -> Arc<dyn Fn() -> SystemTime + Send + Sync> {
        let now = self.now.clone();
        Arc::new(move || *now.lock().unwrap())
    }
}

fn fenced_opts(
    owner_id: &str,
    acquisition_id: &str,
    lease: Duration,
) -> v1::FencedExecutionOptions {
    v1::FencedExecutionOptions {
        owner_id: owner_id.into(),
        acquisition_id: acquisition_id.into(),
        lease_duration: Some(proto_duration(lease)),
    }
}

fn acquire_req(
    key: &WorkflowKey,
    incarnation: &str,
    owner: &str,
    acq: &str,
    lease: Duration,
    op_id: &str,
) -> v1::AcquireExecutionRequest {
    v1::AcquireExecutionRequest {
        key: Some(key.to_proto()),
        options: Some(fenced_opts(owner, acq, lease)),
        operation_id: op_id.into(),
        store_incarnation: incarnation.into(),
    }
}

fn extract_acquired_token(resp: &v1::AcquireExecutionResponse) -> v1::ExecutionToken {
    let receipt = resp.receipt.as_ref().expect("acquire receipt");
    let Some(v1::execution_operation_receipt::Result::Acquired(ref lease)) = receipt.result else {
        panic!("expected acquired lease receipt");
    };
    lease.token.clone().expect("lease token")
}

fn sample_workflow_record(
    key: &WorkflowKey,
    status: v1::WorkflowStatus,
    t: SystemTime,
) -> v1::WorkflowRecord {
    v1::WorkflowRecord {
        schema_version: v1::RecordSchemaVersion::Workflow as i32,
        key: Some(key.to_proto()),
        workflow_type: "wf:test".into(),
        status: status as i32,
        created_at: Some(proto_timestamp(t)),
        completed_at: if status == v1::WorkflowStatus::Completed {
            Some(proto_timestamp(t))
        } else {
            None
        },
        run_order_time: Some(proto_timestamp(t)),
        ..Default::default()
    }
}

fn sample_activity_record(
    run_key: &WorkflowKey,
    activity_id: &str,
    status: v1::ActivityStatus,
    t: SystemTime,
) -> v1::ActivityRecord {
    let ak = ActivityKey {
        namespace: run_key.namespace.clone(),
        workflow_id: run_key.workflow_id.clone(),
        run_id: run_key.run_id.clone(),
        activity_id: activity_id.into(),
    };
    v1::ActivityRecord {
        schema_version: v1::RecordSchemaVersion::Activity as i32,
        key: Some(ak.to_proto()),
        activity_type: "act:test".into(),
        status: status as i32,
        created_at: Some(proto_timestamp(t)),
        completed_at: if status == v1::ActivityStatus::Completed {
            Some(proto_timestamp(t))
        } else {
            None
        },
        attempts: vec![],
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// 1. TransactionalStore contract & invariant qualification
// ---------------------------------------------------------------------------

#[tokio::test]
async fn transactional_store_capabilities_and_incarnation_binding() {
    let store = TransactionalStore::new().with_store_incarnation("inc-alpha-1");
    let caps = store.get_store_capabilities().await.unwrap();
    let (cap, inc) = validate_fenced_execution_capabilities(&caps).unwrap();
    assert_eq!(cap, v1::FencedExecutionCapability::AtomicRunMutations);
    assert_eq!(inc, "inc-alpha-1");
    assert_eq!(
        caps.event_delivery_capability,
        v1::EventDeliveryCapability::CreateOnly as i32
    );

    let key = WorkflowKey::new("wf-inc", "run-1");
    // Wrong incarnation must fail closed on acquire & get_execution_operation.
    let err = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-wrong",
            "worker-a",
            "acq-1",
            Duration::from_secs(30),
            "op-acq-wrong",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StoreIncarnationMismatch(_)));

    let err = store
        .get_execution_operation(&v1::GetExecutionOperationRequest {
            key: Some(key.to_proto()),
            store_incarnation: "inc-wrong".into(),
            operation_id: "op-acq-wrong".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StoreIncarnationMismatch(_)));

    // Acquire with valid incarnation, then tamper token incarnation on renew/release/apply.
    let acquired = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-alpha-1",
            "worker-a",
            "acq-1",
            Duration::from_secs(30),
            "op-acq-1",
        ))
        .await
        .unwrap();
    let mut bad_token = extract_acquired_token(&acquired);
    bad_token.store_incarnation = "inc-recreated".into();

    let err = store
        .renew_execution(&v1::RenewExecutionRequest {
            token: Some(bad_token.clone()),
            lease_duration: Some(proto_duration(Duration::from_secs(30))),
            operation_id: "op-ren-bad".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StoreIncarnationMismatch(_)));

    let err = store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(bad_token.clone()),
            operation_id: "op-apply-bad".into(),
            mutations: vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    sample_workflow_record(
                        &key,
                        v1::WorkflowStatus::InProgress,
                        UNIX_EPOCH + Duration::from_secs(1_700_000_000),
                    ),
                )),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StoreIncarnationMismatch(_)));

    let err = store
        .release_execution(&v1::ReleaseExecutionRequest {
            token: Some(bad_token),
            operation_id: "op-rel-bad".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::StoreIncarnationMismatch(_)));
}

#[tokio::test]
async fn transactional_store_live_busy_expired_takeover_and_stale_exclusion() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock = FakeClock::new(t0);
    let store = TransactionalStore::new()
        .with_store_incarnation("inc-takeover")
        .with_clock(clock.as_fn());
    let key = WorkflowKey::new("wf-takeover", "run-1");

    // 1. Worker A acquires gen 1.
    let acq_a = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-takeover",
            "worker-a",
            "acq-a1",
            Duration::from_secs(10),
            "op-acq-a1",
        ))
        .await
        .unwrap();
    let tok_a = extract_acquired_token(&acq_a);
    assert_eq!(tok_a.generation, 1);

    // 2. Concurrent challenger (different owner AND same owner with new acquisition_id) is busy.
    let err = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-takeover",
            "worker-b",
            "acq-b1",
            Duration::from_secs(10),
            "op-acq-b-busy",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionBusy(_)));

    let err = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-takeover",
            "worker-a",
            "acq-a-reentry",
            Duration::from_secs(10),
            "op-acq-a-reentry",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionBusy(_)));

    // 3. Advance past expiry -> Worker B automatically takes over with gen 2.
    clock.advance(Duration::from_secs(11));
    let acq_b = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-takeover",
            "worker-b",
            "acq-b2",
            Duration::from_secs(20),
            "op-acq-b2",
        ))
        .await
        .unwrap();
    let tok_b = extract_acquired_token(&acq_b);
    assert_eq!(tok_b.generation, 2);
    assert_eq!(tok_b.owner_id, "worker-b");

    // 4. Stale Worker A resumes: renew, apply, and release MUST ALL fail with ExecutionFence.
    let err = store
        .renew_execution(&v1::RenewExecutionRequest {
            token: Some(tok_a.clone()),
            lease_duration: Some(proto_duration(Duration::from_secs(10))),
            operation_id: "op-a-stale-renew".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionFence(_)));

    let err = store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(tok_a.clone()),
            operation_id: "op-a-stale-apply".into(),
            mutations: vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    sample_workflow_record(&key, v1::WorkflowStatus::Failed, clock.get()),
                )),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionFence(_)));

    let err = store
        .release_execution(&v1::ReleaseExecutionRequest {
            token: Some(tok_a.clone()),
            operation_id: "op-a-stale-release".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionFence(_)));

    // Verify B's lease is STILL intact and B can apply mutations + release cleanly.
    store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(tok_b.clone()),
            operation_id: "op-b-apply".into(),
            mutations: vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    sample_workflow_record(&key, v1::WorkflowStatus::Completed, clock.get()),
                )),
            }],
        })
        .await
        .unwrap();

    let stored = store.get_workflow(&key).await.unwrap().expect("workflow");
    assert_eq!(stored.status, v1::WorkflowStatus::Completed as i32);

    store
        .release_execution(&v1::ReleaseExecutionRequest {
            token: Some(tok_b),
            operation_id: "op-b-release".into(),
        })
        .await
        .unwrap();

    // Subsequent acquire after orderly release gets strictly higher gen 3.
    let acq_c = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-takeover",
            "worker-c",
            "acq-c1",
            Duration::from_secs(10),
            "op-acq-c1",
        ))
        .await
        .unwrap();
    assert_eq!(extract_acquired_token(&acq_c).generation, 3);
}

#[tokio::test]
async fn transactional_store_idempotency_conflicts_and_readonly_receipt_lookup() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock = FakeClock::new(t0);
    let store = TransactionalStore::new()
        .with_store_incarnation("inc-idem")
        .with_clock(clock.as_fn());
    let key = WorkflowKey::new("wf-idem", "run-1");

    // Unknown operation -> found = false.
    let lookup_missing = store
        .get_execution_operation(&v1::GetExecutionOperationRequest {
            key: Some(key.to_proto()),
            store_incarnation: "inc-idem".into(),
            operation_id: "op-acq".into(),
        })
        .await
        .unwrap();
    assert!(!lookup_missing.found);
    assert!(lookup_missing.receipt.is_none());

    // Acquire + idempotent replay (even after lease advances).
    let req_acq = acquire_req(
        &key,
        "inc-idem",
        "owner-1",
        "acq-1",
        Duration::from_secs(15),
        "op-acq",
    );
    let resp1 = store.acquire_execution(&req_acq).await.unwrap();
    clock.advance(Duration::from_secs(3));
    let resp2 = store.acquire_execution(&req_acq).await.unwrap();
    assert_eq!(resp1, resp2);
    let tok = extract_acquired_token(&resp1);

    // Same operation_id with different acquire payload -> OperationConflict.
    let req_acq_diff = acquire_req(
        &key,
        "inc-idem",
        "owner-1",
        "acq-DIFFERENT",
        Duration::from_secs(15),
        "op-acq",
    );
    let err = store.acquire_execution(&req_acq_diff).await.unwrap_err();
    assert!(matches!(err, StoreError::OperationConflict(_)));

    // Same operation_id across different RPC (renew reusing acquire op_id) -> OperationConflict.
    let err = store
        .renew_execution(&v1::RenewExecutionRequest {
            token: Some(tok.clone()),
            lease_duration: Some(proto_duration(Duration::from_secs(15))),
            operation_id: "op-acq".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::OperationConflict(_)));

    // Apply mutations + replay + conflict on different payload.
    let req_apply = v1::ApplyExecutionMutationsRequest {
        token: Some(tok.clone()),
        operation_id: "op-mut-1".into(),
        mutations: vec![v1::ExecutionMutation {
            mutation: Some(v1::execution_mutation::Mutation::PutActivity(
                sample_activity_record(&key, "step-1", v1::ActivityStatus::Completed, t0),
            )),
        }],
    };
    let apply1 = store.apply_execution_mutations(&req_apply).await.unwrap();
    let apply2 = store.apply_execution_mutations(&req_apply).await.unwrap();
    assert_eq!(apply1, apply2);

    let req_apply_diff = v1::ApplyExecutionMutationsRequest {
        token: Some(tok.clone()),
        operation_id: "op-mut-1".into(),
        mutations: vec![v1::ExecutionMutation {
            mutation: Some(v1::execution_mutation::Mutation::PutActivity(
                sample_activity_record(&key, "step-2", v1::ActivityStatus::Completed, t0),
            )),
        }],
    };
    let err = store
        .apply_execution_mutations(&req_apply_diff)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::OperationConflict(_)));

    // Expire lease, verify GetExecutionOperation still returns old acquire receipt read-only
    // WITHOUT restoring authority.
    clock.advance(Duration::from_secs(30));
    let looked_up = store
        .get_execution_operation(&v1::GetExecutionOperationRequest {
            key: Some(key.to_proto()),
            store_incarnation: "inc-idem".into(),
            operation_id: "op-acq".into(),
        })
        .await
        .unwrap();
    assert!(looked_up.found);
    assert_eq!(looked_up.receipt, resp1.receipt);

    // Calling renew with expired token still fails with ExecutionFence.
    let err = store
        .renew_execution(&v1::RenewExecutionRequest {
            token: Some(tok),
            lease_duration: Some(proto_duration(Duration::from_secs(15))),
            operation_id: "op-ren-expired".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ExecutionFence(_)));
}

#[tokio::test]
async fn transactional_store_atomic_rollback_legacy_exclusion_exhaustion_and_retirement() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock = FakeClock::new(t0);
    let store = TransactionalStore::new()
        .with_store_incarnation("inc-atomic")
        .with_clock(clock.as_fn());
    let key = WorkflowKey::new("wf-atomic", "run-1");

    let acq = store
        .acquire_execution(&acquire_req(
            &key,
            "inc-atomic",
            "owner-1",
            "acq-1",
            Duration::from_secs(30),
            "op-acq",
        ))
        .await
        .unwrap();
    let tok = extract_acquired_token(&acq);

    // Commit terminal workflow.
    store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(tok.clone()),
            operation_id: "op-complete".into(),
            mutations: vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    sample_workflow_record(&key, v1::WorkflowStatus::Completed, t0),
                )),
            }],
        })
        .await
        .unwrap();

    // Atomic batch rollback: mutation[0] puts activity "ghost", mutation[1] tries to overwrite
    // terminal workflow -> fails TerminalImmutable and "ghost" MUST NOT be persisted!
    let err = store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(tok.clone()),
            operation_id: "op-rollback".into(),
            mutations: vec![
                v1::ExecutionMutation {
                    mutation: Some(v1::execution_mutation::Mutation::PutActivity(
                        sample_activity_record(&key, "ghost", v1::ActivityStatus::Completed, t0),
                    )),
                },
                v1::ExecutionMutation {
                    mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                        sample_workflow_record(&key, v1::WorkflowStatus::Failed, t0),
                    )),
                },
            ],
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::TerminalImmutable(_)));
    let ghost = store
        .get_activity(&ActivityKey {
            namespace: key.namespace.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            activity_id: "ghost".into(),
        })
        .await
        .unwrap();
    assert!(ghost.is_none(), "rolled-back activity must not persist");

    // Cross-run mutation is rejected before commit.
    let other_run = WorkflowKey::new("wf-atomic", "run-OTHER");
    let err = store
        .apply_execution_mutations(&v1::ApplyExecutionMutationsRequest {
            token: Some(tok.clone()),
            operation_id: "op-cross-run".into(),
            mutations: vec![v1::ExecutionMutation {
                mutation: Some(v1::execution_mutation::Mutation::PutWorkflow(
                    sample_workflow_record(&other_run, v1::WorkflowStatus::InProgress, t0),
                )),
            }],
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::InvalidKey(_)));

    // Legacy tokenless mutations MUST be rejected on fenced-protected runs.
    let wf_rec = sample_workflow_record(&key, v1::WorkflowStatus::InProgress, t0);
    let act_rec = sample_activity_record(&key, "legacy-act", v1::ActivityStatus::Completed, t0);
    let timer_rec = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(
            TimerKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                timer_id: "legacy-timer".into(),
            }
            .to_proto(),
        ),
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(proto_timestamp(t0 + Duration::from_secs(60))),
        created_at: Some(proto_timestamp(t0)),
        ..Default::default()
    };
    let ev_rec = v1::EventRecord {
        schema_version: v1::RecordSchemaVersion::Event as i32,
        key: Some(
            EventKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                event_id: "ext-ev".into(),
            }
            .to_proto(),
        ),
        payload: Some(prost_types::Any {
            type_url: "type.googleapis.com/google.protobuf.StringValue".into(),
            value: sv("hello").encode_to_vec(),
        }),
        received_at: Some(proto_timestamp(t0)),
    };
    let claim_rec = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(
            ClaimKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                claim_id: "workflow:execution".into(),
            }
            .to_proto(),
        ),
        owner_id: "legacy".into(),
        resource_type: v1::ClaimResourceType::Workflow as i32,
        resource_id: key.run_id.clone(),
        created_at: Some(proto_timestamp(t0)),
        heartbeat_at: Some(proto_timestamp(t0)),
        lease_expires_at: Some(proto_timestamp(t0 + Duration::from_secs(30))),
    };

    assert!(matches!(
        store.put_workflow(&wf_rec).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.delete_workflow(&key).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.put_activity(&act_rec).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store
            .delete_activity(&ActivityKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                activity_id: "legacy-act".into(),
            })
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.put_timer(&timer_rec).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store
            .delete_timer(&TimerKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                timer_id: "legacy-timer".into(),
            })
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.put_event(&ev_rec).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store
            .delete_event(&EventKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                event_id: "ext-ev".into(),
            })
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.delete_run(&key).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store.try_create_claim(&claim_rec).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        store
            .sweep(
                &key.namespace,
                t0 + Duration::from_secs(7200),
                Duration::from_secs(60)
            )
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));

    // External DeliverEvent STILL succeeds on fenced-protected runs (Created, Idempotent, Conflict).
    assert_eq!(
        store.deliver_event(&ev_rec).await.unwrap(),
        v1::EventDeliveryDisposition::Created
    );
    assert_eq!(
        store.deliver_event(&ev_rec).await.unwrap(),
        v1::EventDeliveryDisposition::Idempotent
    );
    let mut conflict_ev = ev_rec.clone();
    conflict_ev.payload = Some(prost_types::Any {
        type_url: "type.googleapis.com/google.protobuf.StringValue".into(),
        value: sv("DIFFERENT").encode_to_vec(),
    });
    assert!(matches!(
        store.deliver_event(&conflict_ev).await,
        Err(StoreError::EventConflict(_))
    ));

    // Retire while leased fails with ExecutionBusy; after release it succeeds and blocks acquire/deliver.
    assert!(matches!(
        store.retire_run(&key),
        Err(StoreError::ExecutionBusy(_))
    ));
    store
        .release_execution(&v1::ReleaseExecutionRequest {
            token: Some(tok),
            operation_id: "op-rel-1".into(),
        })
        .await
        .unwrap();
    store.retire_run(&key).unwrap();
    assert!(matches!(
        store
            .acquire_execution(&acquire_req(
                &key,
                "inc-atomic",
                "owner-2",
                "acq-2",
                Duration::from_secs(10),
                "op-acq-retired",
            ))
            .await,
        Err(StoreError::RunRetired(_))
    ));
    let ev_after_retire = v1::EventRecord {
        key: Some(
            EventKey {
                namespace: key.namespace.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                event_id: "ext-ev-2".into(),
            }
            .to_proto(),
        ),
        ..ev_rec
    };
    assert!(matches!(
        store.deliver_event(&ev_after_retire).await,
        Err(StoreError::RunRetired(_))
    ));

    // Generation exhaustion fails closed.
    let exhausted_key = WorkflowKey::new("wf-exhausted", "run-1");
    store
        .set_generation_for_testing(&exhausted_key, MAX_EXECUTION_GENERATION)
        .unwrap();
    assert!(matches!(
        store
            .acquire_execution(&acquire_req(
                &exhausted_key,
                "inc-atomic",
                "owner-1",
                "acq-1",
                Duration::from_secs(10),
                "op-exhausted",
            ))
            .await,
        Err(StoreError::GenerationExhausted(_))
    ));
}

// ---------------------------------------------------------------------------
// 2. Runtime Execution Sessions: Split-Brain Exclusion & Heartbeat Renewal
// ---------------------------------------------------------------------------

/// Test wrapper that can pause renewal calls for a specific owner to simulate
/// a process freeze / GC stop-the-world pause without killing the process.
struct PausableRenewStore {
    inner: Arc<TransactionalStore>,
    pause_owner: String,
    paused: Arc<AtomicBool>,
    unpause: Arc<Notify>,
}

#[async_trait]
impl Store for PausableRenewStore {
    async fn get_store_capabilities(&self) -> Result<v1::GetStoreCapabilitiesResponse, StoreError> {
        self.inner.get_store_capabilities().await
    }
    async fn get_workflow(
        &self,
        key: &WorkflowKey,
    ) -> Result<Option<v1::WorkflowRecord>, StoreError> {
        self.inner.get_workflow(key).await
    }
    async fn put_workflow(&self, record: &v1::WorkflowRecord) -> Result<(), StoreError> {
        self.inner.put_workflow(record).await
    }
    async fn get_latest_workflow_run(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<v1::LatestWorkflowRunPointer>, StoreError> {
        self.inner
            .get_latest_workflow_run(namespace, workflow_id)
            .await
    }
    async fn list_workflows(
        &self,
        namespace: &str,
        workflow_id: &str,
        status: v1::WorkflowStatus,
    ) -> Result<Vec<v1::WorkflowRecord>, StoreError> {
        self.inner
            .list_workflows(namespace, workflow_id, status)
            .await
    }
    async fn delete_workflow(&self, key: &WorkflowKey) -> Result<bool, StoreError> {
        self.inner.delete_workflow(key).await
    }
    async fn delete_run(&self, key: &WorkflowKey) -> Result<u32, StoreError> {
        self.inner.delete_run(key).await
    }
    async fn get_activity(
        &self,
        key: &ActivityKey,
    ) -> Result<Option<v1::ActivityRecord>, StoreError> {
        self.inner.get_activity(key).await
    }
    async fn put_activity(&self, record: &v1::ActivityRecord) -> Result<(), StoreError> {
        self.inner.put_activity(record).await
    }
    async fn list_activities(
        &self,
        key: &WorkflowKey,
    ) -> Result<Vec<v1::ActivityRecord>, StoreError> {
        self.inner.list_activities(key).await
    }
    async fn delete_activity(&self, key: &ActivityKey) -> Result<bool, StoreError> {
        self.inner.delete_activity(key).await
    }
    async fn get_timer(&self, key: &TimerKey) -> Result<Option<v1::TimerRecord>, StoreError> {
        self.inner.get_timer(key).await
    }
    async fn put_timer(&self, record: &v1::TimerRecord) -> Result<(), StoreError> {
        self.inner.put_timer(record).await
    }
    async fn list_timers(
        &self,
        key: &WorkflowKey,
        status: v1::TimerStatus,
    ) -> Result<Vec<v1::TimerRecord>, StoreError> {
        self.inner.list_timers(key, status).await
    }
    async fn delete_timer(&self, key: &TimerKey) -> Result<bool, StoreError> {
        self.inner.delete_timer(key).await
    }
    async fn get_event(&self, key: &EventKey) -> Result<Option<v1::EventRecord>, StoreError> {
        self.inner.get_event(key).await
    }
    async fn put_event(&self, record: &v1::EventRecord) -> Result<(), StoreError> {
        self.inner.put_event(record).await
    }
    async fn deliver_event(
        &self,
        record: &v1::EventRecord,
    ) -> Result<v1::EventDeliveryDisposition, StoreError> {
        self.inner.deliver_event(record).await
    }
    async fn list_events(&self, key: &WorkflowKey) -> Result<Vec<v1::EventRecord>, StoreError> {
        self.inner.list_events(key).await
    }
    async fn delete_event(&self, key: &EventKey) -> Result<bool, StoreError> {
        self.inner.delete_event(key).await
    }
    async fn get_claim(&self, key: &ClaimKey) -> Result<Option<v1::ClaimRecord>, StoreError> {
        self.inner.get_claim(key).await
    }
    async fn try_create_claim(&self, record: &v1::ClaimRecord) -> Result<bool, StoreError> {
        self.inner.try_create_claim(record).await
    }
    async fn list_claims(&self, key: &WorkflowKey) -> Result<Vec<v1::ClaimRecord>, StoreError> {
        self.inner.list_claims(key).await
    }
    async fn delete_claim(&self, key: &ClaimKey) -> Result<bool, StoreError> {
        self.inner.delete_claim(key).await
    }
    async fn sweep(
        &self,
        namespace: &str,
        now: SystemTime,
        max_age: Duration,
    ) -> Result<u32, StoreError> {
        self.inner.sweep(namespace, now, max_age).await
    }
    async fn due_timers(
        &self,
        namespace: &str,
        now: SystemTime,
    ) -> Result<Vec<DueTimer>, StoreError> {
        self.inner.due_timers(namespace, now).await
    }
    async fn acquire_execution(
        &self,
        req: &v1::AcquireExecutionRequest,
    ) -> Result<v1::AcquireExecutionResponse, StoreError> {
        self.inner.acquire_execution(req).await
    }
    async fn renew_execution(
        &self,
        req: &v1::RenewExecutionRequest,
    ) -> Result<v1::RenewExecutionResponse, StoreError> {
        if self.paused.load(Ordering::SeqCst)
            && req
                .token
                .as_ref()
                .is_some_and(|t| t.owner_id == self.pause_owner)
        {
            self.unpause.notified().await;
        }
        self.inner.renew_execution(req).await
    }
    async fn release_execution(
        &self,
        req: &v1::ReleaseExecutionRequest,
    ) -> Result<v1::ReleaseExecutionResponse, StoreError> {
        self.inner.release_execution(req).await
    }
    async fn apply_execution_mutations(
        &self,
        req: &v1::ApplyExecutionMutationsRequest,
    ) -> Result<v1::ApplyExecutionMutationsResponse, StoreError> {
        self.inner.apply_execution_mutations(req).await
    }
    async fn get_execution_operation(
        &self,
        req: &v1::GetExecutionOperationRequest,
    ) -> Result<v1::GetExecutionOperationResponse, StoreError> {
        self.inner.get_execution_operation(req).await
    }
}

#[tokio::test]
async fn runtime_automatic_fenced_takeover_and_split_brain_exclusion() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock = FakeClock::new(t0);
    let base_store = Arc::new(
        TransactionalStore::new()
            .with_store_incarnation("inc-rt-split")
            .with_clock(clock.as_fn()),
    );
    let paused = Arc::new(AtomicBool::new(true));
    let unpause = Arc::new(Notify::new());
    let store_a = Arc::new(PausableRenewStore {
        inner: base_store.clone(),
        pause_owner: "worker-a".into(),
        paused: paused.clone(),
        unpause: unpause.clone(),
    });

    let a_entered = Arc::new(Notify::new());
    let a_resume = Arc::new(Notify::new());
    let b_entered = Arc::new(Notify::new());
    let b_resume = Arc::new(Notify::new());

    // Start Holder A; it acquires gen 1 and pauses inside its activity.
    let a_entered_c = a_entered.clone();
    let a_resume_c = a_resume.clone();
    let store_a_c = store_a.clone();
    let handle_a = tokio::spawn(async move {
        let mut opts = WorkflowOptions::new("wf-split", "run-1");
        opts.fenced_execution = Some(fenced_opts("worker-a", "acq-a", Duration::from_secs(60)));
        run(store_a_c, opts, sv("in"), move |_wf, _inp| {
            let a_entered_c = a_entered_c.clone();
            let a_resume_c = a_resume_c.clone();
            async move {
                let res = execute_activity(ActivityOptions::new("step-1"), sv("arg"), move |_| {
                    let a_entered_c = a_entered_c.clone();
                    let a_resume_c = a_resume_c.clone();
                    async move {
                        a_entered_c.notify_one();
                        a_resume_c.notified().await;
                        Ok::<_, ActivityError>(sv("from-stale-a"))
                    }
                })
                .await?;
                Ok(res)
            }
        })
        .await
    });

    a_entered.notified().await;

    // While A's lease is live, concurrent challenger sees ExecutionBusy.
    let mut busy_opts = WorkflowOptions::new("wf-split", "run-1");
    busy_opts.fenced_execution = Some(fenced_opts(
        "worker-busy",
        "acq-busy",
        Duration::from_secs(60),
    ));
    let busy_err = run(base_store.clone(), busy_opts, sv("in"), |_, _| async {
        Ok(sv("never"))
    })
    .await
    .unwrap_err();
    assert!(matches!(busy_err, RunError::ExecutionBusy { .. }));

    // Advance fake clock past A's 60s lease -> Holder B automatically takes over with gen 2!
    clock.advance(Duration::from_secs(65));

    let b_entered_c = b_entered.clone();
    let b_resume_c = b_resume.clone();
    let base_store_b = base_store.clone();
    let handle_b = tokio::spawn(async move {
        let mut opts = WorkflowOptions::new("wf-split", "run-1");
        opts.fenced_execution = Some(fenced_opts("worker-b", "acq-b", Duration::from_secs(60)));
        run(base_store_b, opts, sv("in"), move |_wf, _inp| {
            let b_entered_c = b_entered_c.clone();
            let b_resume_c = b_resume_c.clone();
            async move {
                let res = execute_activity(ActivityOptions::new("step-1"), sv("arg"), move |_| {
                    let b_entered_c = b_entered_c.clone();
                    let b_resume_c = b_resume_c.clone();
                    async move {
                        b_entered_c.notify_one();
                        b_resume_c.notified().await;
                        Ok::<_, ActivityError>(sv("from-successor-b"))
                    }
                })
                .await?;
                annotate("winner", "worker-b");
                Ok(res)
            }
        })
        .await
    });

    b_entered.notified().await;

    // Now resume paused stale Holder A while B is STILL IN_PROGRESS!
    paused.store(false, Ordering::SeqCst);
    unpause.notify_waiters();
    a_resume.notify_one();

    let res_a = handle_a.await.unwrap();
    let err_a = res_a.expect_err("stale holder A must be fenced out");
    assert!(
        matches!(err_a, RunError::ExecutionFence(_)),
        "expected ExecutionFence, got {err_a:?}"
    );

    // Crucial split-brain checks BEFORE B completes:
    // 1. Workflow record MUST still be IN_PROGRESS (A did NOT mark it FAILED!).
    let wf_mid = base_store
        .get_workflow(&WorkflowKey::new("wf-split", "run-1"))
        .await
        .unwrap()
        .expect("workflow exists");
    assert_eq!(wf_mid.status, v1::WorkflowStatus::InProgress as i32);
    // 2. A's stale activity output was NOT persisted.
    let act_mid = base_store
        .get_activity(&ActivityKey::new("wf-split", "run-1", "step-1"))
        .await
        .unwrap();
    assert!(act_mid.is_none());
    // 3. A did NOT release B's lease (a challenger C still gets ExecutionBusy!).
    let mut c_opts = WorkflowOptions::new("wf-split", "run-1");
    c_opts.fenced_execution = Some(fenced_opts("worker-c", "acq-c", Duration::from_secs(60)));
    assert!(matches!(
        run(base_store.clone(), c_opts, sv("in"), |_, _| async {
            Ok(sv("never"))
        })
        .await,
        Err(RunError::ExecutionBusy { .. })
    ));

    // Now allow B to finish and verify B's authoritative output + annotation!
    b_resume.notify_one();
    let res_b = handle_b.await.unwrap().expect("successor B completes");
    assert_eq!(res_b.value, "from-successor-b");

    let wf_done = base_store
        .get_workflow(&WorkflowKey::new("wf-split", "run-1"))
        .await
        .unwrap()
        .expect("completed workflow");
    assert_eq!(wf_done.status, v1::WorkflowStatus::Completed as i32);
    assert_eq!(
        wf_done.annotations.get("winner").map(String::as_str),
        Some("worker-b")
    );

    // Replay of completed workflow succeeds immediately without running body again.
    let body_calls = Arc::new(AtomicUsize::new(0));
    let body_calls_c = body_calls.clone();
    let mut replay_opts = WorkflowOptions::new("wf-split", "run-1");
    replay_opts.fenced_execution = Some(fenced_opts(
        "worker-replay",
        "acq-replay",
        Duration::from_secs(30),
    ));
    let replayed: StringValue = run(base_store, replay_opts, sv("in"), move |_, _| {
        let body_calls_c = body_calls_c.clone();
        async move {
            body_calls_c.fetch_add(1, Ordering::SeqCst);
            Ok(sv("should-not-run"))
        }
    })
    .await
    .unwrap();
    assert_eq!(replayed.value, "from-successor-b");
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn runtime_background_heartbeat_keeps_lease_alive_past_initial_duration() {
    // Real wall-clock store: lease = 120ms, activity takes 320ms (> 2.5x lease).
    let store = Arc::new(TransactionalStore::new().with_store_incarnation("inc-hb"));
    let entered = Arc::new(Notify::new());
    let entered_c = entered.clone();
    let store_c = store.clone();

    let handle = tokio::spawn(async move {
        let mut opts = WorkflowOptions::new("wf-hb", "run-1");
        opts.fenced_execution = Some(fenced_opts(
            "worker-hb",
            "acq-hb",
            Duration::from_millis(120),
        ));
        run(store_c, opts, sv("in"), move |_wf, _inp| {
            let entered_c = entered_c.clone();
            async move {
                execute_activity(ActivityOptions::new("long-step"), sv("arg"), move |_| {
                    let entered_c = entered_c.clone();
                    async move {
                        entered_c.notify_one();
                        tokio::time::sleep(Duration::from_millis(320)).await;
                        Ok::<_, ActivityError>(sv("survived-heartbeat"))
                    }
                })
                .await
            }
        })
        .await
    });

    entered.notified().await;
    // Wait past initial 120ms lease — background heartbeat MUST have renewed the lease!
    tokio::time::sleep(Duration::from_millis(180)).await;
    let mut challenger_opts = WorkflowOptions::new("wf-hb", "run-1");
    challenger_opts.fenced_execution = Some(fenced_opts(
        "challenger",
        "acq-ch",
        Duration::from_millis(120),
    ));
    let challenger = run(store.clone(), challenger_opts, sv("in"), |_, _| async {
        Ok(sv("never"))
    })
    .await;
    assert!(
        matches!(challenger, Err(RunError::ExecutionBusy { .. })),
        "heartbeat must keep lease live past initial duration; got {challenger:?}"
    );

    let out = handle.await.unwrap().expect("heartbeat workflow succeeds");
    assert_eq!(out.value, "survived-heartbeat");
}

#[tokio::test]
async fn runtime_fenced_sleep_event_and_durable_retry() {
    let store = Arc::new(TransactionalStore::new().with_store_incarnation("inc-features"));

    // 1. Sleep creates waiting timer via fenced mutations; immediate return is Pending.
    let mut sleep_opts = WorkflowOptions::new("wf-sleep", "run-1");
    sleep_opts.fenced_execution = Some(fenced_opts("w1", "a1", Duration::from_secs(30)));
    let res: Result<StringValue, RunError> =
        run(store.clone(), sleep_opts, sv("in"), |_, _| async {
            sleep("nap-1", Duration::from_secs(60)).await?;
            Ok(sv("awake"))
        })
        .await;
    assert!(matches!(res, Err(RunError::TimerPending { .. })));

    let timer = store
        .get_timer(&TimerKey::new("wf-sleep", "run-1", "nap-1"))
        .await
        .unwrap()
        .expect("fenced timer persisted");
    assert_eq!(timer.status, v1::TimerStatus::Scheduled as i32);

    // 2. External send_event + wait_event_with_poll on fenced-protected run.
    let mut ev_opts1 = WorkflowOptions::new("wf-ev", "run-1");
    ev_opts1.fenced_execution = Some(fenced_opts("w1", "a-ev-1", Duration::from_secs(30)));
    let pending: Result<StringValue, RunError> =
        run(store.clone(), ev_opts1, sv("in"), |_, _| async {
            let v: StringValue = wait_event_with_poll(
                "approval",
                PollOptions::new("poll-approval", Duration::from_secs(30)),
            )
            .await?;
            Ok(v)
        })
        .await;
    assert!(matches!(pending, Err(RunError::EventPending { .. })));

    // Producer delivers event externally (without execution token!).
    let disp = send_event(
        store.as_ref(),
        &EventKey::new("wf-ev", "run-1", "approval"),
        &sv("approved-yes"),
    )
    .await
    .unwrap();
    assert_eq!(disp, v1::EventDeliveryDisposition::Created);

    // Replay consumes event and cancels poll timer via fenced mutations.
    let mut ev_opts2 = WorkflowOptions::new("wf-ev", "run-1");
    ev_opts2.fenced_execution = Some(fenced_opts("w1", "a-ev-2", Duration::from_secs(30)));
    let approved: StringValue = run(store.clone(), ev_opts2, sv("in"), |_, _| async {
        let v: StringValue = wait_event_with_poll(
            "approval",
            PollOptions::new("poll-approval", Duration::from_secs(30)),
        )
        .await?;
        Ok(v)
    })
    .await
    .unwrap();
    assert_eq!(approved.value, "approved-yes");

    // 3. Durable activity retry commits (PutTimer, PutActivity) atomically in one fenced batch.
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_c = attempts.clone();
    let mut retry_opts1 = WorkflowOptions::new("wf-retry", "run-1");
    retry_opts1.fenced_execution = Some(fenced_opts("w1", "a-ret-1", Duration::from_secs(30)));
    let retry_pending: Result<StringValue, RunError> =
        run(store.clone(), retry_opts1, sv("in"), move |_, _| {
            let attempts_c = attempts_c.clone();
            async move {
                let mut ao = ActivityOptions::new("flaky");
                ao.retry_timer_id = Some("retry-flaky".into());
                ao.retry_policy = Some(RetryPolicy {
                    maximum_attempts: 3,
                    initial_interval: Duration::from_secs(120),
                    backoff_coefficient: 1.0,
                    maximum_interval: Duration::from_secs(120),
                    non_retryable_error_codes: vec![],
                    durable_backoff_threshold: Duration::from_secs(1),
                });
                execute_activity(ao, sv("arg"), move |_| {
                    let attempts_c = attempts_c.clone();
                    async move {
                        let n = attempts_c.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            Err(ActivityError::new("TRANSIENT", "transient"))
                        } else {
                            Ok(sv("recovered"))
                        }
                    }
                })
                .await
            }
        })
        .await;
    assert!(
        matches!(retry_pending, Err(RunError::TimerPending { .. })),
        "expected TimerPending, got {retry_pending:?}"
    );
    let act = store
        .get_activity(&ActivityKey::new("wf-retry", "run-1", "flaky"))
        .await
        .unwrap()
        .expect("retrying activity persisted");
    assert_eq!(act.status, v1::ActivityStatus::Retrying as i32);
    let timers = store
        .list_timers(
            &WorkflowKey::new("wf-retry", "run-1"),
            v1::TimerStatus::Scheduled,
        )
        .await
        .unwrap();
    assert_eq!(timers.len(), 1);
}

#[tokio::test]
async fn runtime_rejects_fencing_on_opendal_and_incompatible_claim_options() {
    let tmp = TempDir::new().unwrap();
    let fs_store = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());
    let mut opts = WorkflowOptions::new("wf-fs", "run-1");
    opts.fenced_execution = Some(fenced_opts("w1", "a1", Duration::from_secs(30)));
    let err = run(fs_store, opts, sv("in"), |_, _| async { Ok(sv("nope")) })
        .await
        .unwrap_err();
    assert!(matches!(err, RunError::FencedExecutionUnsupported));

    // Combining fenced_execution with legacy claim_owner_id fails closed even on TransactionalStore.
    let tx_store = Arc::new(TransactionalStore::new());
    let mut bad_opts = WorkflowOptions::new("wf-combo", "run-1");
    bad_opts.claim_owner_id = Some("legacy-owner".into());
    bad_opts.fenced_execution = Some(fenced_opts("w1", "a1", Duration::from_secs(30)));
    let err = run(tx_store, bad_opts, sv("in"), |_, _| async {
        Ok(sv("nope"))
    })
    .await
    .unwrap_err();
    assert!(matches!(err, RunError::InvalidOptions(_)));
}

// ---------------------------------------------------------------------------
// 3. End-to-End Connect HTTP Qualification
// ---------------------------------------------------------------------------

async fn spawn_server(
    store: Arc<dyn Store>,
    query: Option<Arc<dyn QueryStore>>,
    token: &str,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = with_bearer_auth(
        combined_router(store, query, RouterOptions::default()),
        token,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn connect_http_fenced_takeover_receipt_and_legacy_protection_end_to_end() {
    let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock = FakeClock::new(t0);
    let backend = Arc::new(
        TransactionalStore::new()
            .with_store_incarnation("inc-http-e2e")
            .with_clock(clock.as_fn()),
    );
    let (base_url, handle) =
        spawn_server(backend.clone(), Some(backend.clone()), "secret-tok").await;

    let client = Arc::new(
        ConnectStore::new(
            ConnectStoreOptions::new(&base_url)
                .with_bearer_token("secret-tok")
                .with_timeout(Duration::from_secs(10)),
        )
        .unwrap(),
    );

    // 1. Capabilities over HTTP report ATOMIC_RUN_MUTATIONS + exact store_incarnation.
    let caps = client.get_store_capabilities().await.unwrap();
    let (cap, inc) = validate_fenced_execution_capabilities(&caps).unwrap();
    assert_eq!(cap, v1::FencedExecutionCapability::AtomicRunMutations);
    assert_eq!(inc, "inc-http-e2e");

    // 2. Direct fenced RPCs over HTTP: acquire -> busy -> expire -> takeover -> stale reject -> receipt.
    let key = WorkflowKey::new("wf-http", "run-1");
    let acq_a = client
        .acquire_execution(&acquire_req(
            &key,
            "inc-http-e2e",
            "http-a",
            "acq-a1",
            Duration::from_secs(10),
            "op-http-acq-a1",
        ))
        .await
        .unwrap();
    let tok_a = extract_acquired_token(&acq_a);
    assert_eq!(tok_a.generation, 1);

    assert!(matches!(
        client
            .acquire_execution(&acquire_req(
                &key,
                "inc-http-e2e",
                "http-b",
                "acq-b-busy",
                Duration::from_secs(10),
                "op-http-busy",
            ))
            .await,
        Err(StoreError::ExecutionBusy(_))
    ));

    // Expire and take over via runtime workflow::run over ConnectStore!
    clock.advance(Duration::from_secs(15));
    let mut run_opts = WorkflowOptions::new("wf-http", "run-1");
    run_opts.fenced_execution = Some(fenced_opts("http-b", "acq-b2", Duration::from_secs(30)));
    let out: StringValue = run(client.clone(), run_opts, sv("req"), |_, inp| async move {
        let step = execute_activity(ActivityOptions::new("step-1"), inp, |x| async move {
            Ok::<_, ActivityError>(sv(&format!("done:{}", x.value)))
        })
        .await?;
        annotate("via", "connect-http");
        Ok(step)
    })
    .await
    .unwrap();
    assert_eq!(out.value, "done:req");

    // Stale A trying to renew / mutate / release over HTTP fails with ExecutionFence.
    assert!(matches!(
        client
            .renew_execution(&v1::RenewExecutionRequest {
                token: Some(tok_a.clone()),
                lease_duration: Some(proto_duration(Duration::from_secs(10))),
                operation_id: "op-http-a-stale-renew".into(),
            })
            .await,
        Err(StoreError::ExecutionFence(_))
    ));
    assert!(matches!(
        client
            .release_execution(&v1::ReleaseExecutionRequest {
                token: Some(tok_a),
                operation_id: "op-http-a-stale-rel".into(),
            })
            .await,
        Err(StoreError::ExecutionFence(_))
    ));

    // GetExecutionOperation over HTTP replays A's original acquire receipt read-only.
    let receipt_resp = client
        .get_execution_operation(&v1::GetExecutionOperationRequest {
            key: Some(key.to_proto()),
            store_incarnation: "inc-http-e2e".into(),
            operation_id: "op-http-acq-a1".into(),
        })
        .await
        .unwrap();
    assert!(receipt_resp.found);
    assert_eq!(receipt_resp.receipt, acq_a.receipt);

    // Wrong store incarnation over HTTP maps to StoreIncarnationMismatch.
    assert!(matches!(
        client
            .acquire_execution(&acquire_req(
                &key,
                "inc-wrong",
                "http-c",
                "acq-c1",
                Duration::from_secs(10),
                "op-http-wrong-inc",
            ))
            .await,
        Err(StoreError::StoreIncarnationMismatch(_))
    ));

    // Tokenless legacy mutations and Sweep over HTTP fail with FencedRunProtected.
    assert!(matches!(
        client
            .put_workflow(&sample_workflow_record(
                &key,
                v1::WorkflowStatus::Failed,
                clock.get()
            ))
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        client.delete_run(&key).await,
        Err(StoreError::FencedRunProtected(_))
    ));
    assert!(matches!(
        client
            .sweep(
                &key.namespace,
                SystemTime::now() + Duration::from_secs(7200),
                Duration::from_secs(60)
            )
            .await,
        Err(StoreError::FencedRunProtected(_))
    ));

    // External DeliverEvent over HTTP still succeeds on fenced-protected run!
    let disp = send_event(
        client.as_ref(),
        &EventKey::new("wf-http", "run-1", "http-ext-ev"),
        &sv("delivered"),
    )
    .await
    .unwrap();
    assert_eq!(disp, v1::EventDeliveryDisposition::Created);

    handle.abort();
}

#[tokio::test]
async fn connect_http_over_opendal_still_fails_closed() {
    let tmp = TempDir::new().unwrap();
    let backend = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());
    let (base_url, handle) = spawn_server(backend.clone(), Some(backend), "tok-fs").await;

    let client = Arc::new(
        ConnectStore::new(ConnectStoreOptions::new(&base_url).with_bearer_token("tok-fs")).unwrap(),
    );

    let caps = client.get_store_capabilities().await.unwrap();
    assert_eq!(
        caps.fenced_execution_capability,
        v1::FencedExecutionCapability::Unsupported as i32
    );

    let mut opts = WorkflowOptions::new("wf-http-fs", "run-1");
    opts.fenced_execution = Some(fenced_opts("w1", "a1", Duration::from_secs(30)));
    let err = run(client.clone(), opts, sv("in"), |_, _| async {
        Ok(sv("nope"))
    })
    .await
    .unwrap_err();
    assert!(matches!(err, RunError::FencedExecutionUnsupported));

    let err = client
        .acquire_execution(&acquire_req(
            &WorkflowKey::new("wf-http-fs", "run-1"),
            "inc-fake",
            "w1",
            "a1",
            Duration::from_secs(30),
            "op-1",
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Unsupported(_)));

    handle.abort();
}
