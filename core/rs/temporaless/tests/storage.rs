//! Storage tests — same shape as the Go (`core/go/storage/opendal_test.go`)
//! and Python (`core/py/tests/test_workflow.py` storage paths) test suites,
//! so we can confirm the Rust SDK reads/writes the same wire format.

use std::time::{Duration, SystemTime};

use opendal::{Operator, services::Fs};
use prost::Message;
use tempfile::TempDir;
use temporaless::storage::{
    ActivityKey, ClaimKey, EventKey, OpenDALStore, Store, StoreError, TimerKey, WorkflowKey,
    proto_timestamp,
};
use temporaless::v1;

fn new_store() -> (TempDir, OpenDALStore) {
    let tmp = TempDir::new().unwrap();
    let builder = Fs::default().root(tmp.path().to_str().unwrap());
    let op = Operator::new(builder).unwrap();
    (tmp, OpenDALStore::new(op))
}

fn now_ts() -> prost_types::Timestamp {
    proto_timestamp(SystemTime::now())
}

fn mk_workflow_record(
    workflow_id: &str,
    run_id: &str,
    status: v1::WorkflowStatus,
) -> v1::WorkflowRecord {
    let key = WorkflowKey::new(workflow_id, run_id).to_proto();
    v1::WorkflowRecord {
        schema_version: v1::RecordSchemaVersion::Workflow as i32,
        key: Some(key),
        workflow_type: "workflow:google.protobuf.StringValue->google.protobuf.StringValue".into(),
        input: None,
        status: status as i32,
        result: None,
        failure: None,
        created_at: Some(now_ts()),
        completed_at: if matches!(
            status,
            v1::WorkflowStatus::Completed | v1::WorkflowStatus::Failed
        ) {
            Some(now_ts())
        } else {
            None
        },
        annotations: Default::default(),
        ..Default::default()
    }
}

#[tokio::test]
async fn workflow_roundtrip() {
    let (_tmp, store) = new_store();
    let key = WorkflowKey::new("wf-a", "run-1");
    let record = mk_workflow_record("wf-a", "run-1", v1::WorkflowStatus::Completed);
    store.put_workflow(&record).await.unwrap();

    let got = store.get_workflow(&key).await.unwrap().expect("present");
    assert_eq!(got.workflow_type, record.workflow_type);
    assert_eq!(got.status, v1::WorkflowStatus::Completed as i32);
}

#[tokio::test]
async fn every_record_kind_uses_the_canonical_v2_path() {
    let (tmp, store) = new_store();
    let activity = v1::ActivityRecord {
        schema_version: v1::RecordSchemaVersion::Activity as i32,
        key: Some(ActivityKey::new("wf", "run", "activity:1").to_proto()),
        ..Default::default()
    };
    let timer = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(TimerKey::new("wf", "run", "timer:1").to_proto()),
        ..Default::default()
    };
    let event = v1::EventRecord {
        schema_version: v1::RecordSchemaVersion::Event as i32,
        key: Some(EventKey::new("wf", "run", "event:1").to_proto()),
        ..Default::default()
    };
    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf", "run", "claim:1").to_proto()),
        ..Default::default()
    };

    store
        .put_workflow(&mk_workflow_record(
            "wf",
            "run",
            v1::WorkflowStatus::InProgress,
        ))
        .await
        .unwrap();
    store.put_activity(&activity).await.unwrap();
    store.put_timer(&timer).await.unwrap();
    store.put_event(&event).await.unwrap();
    assert!(store.try_create_claim(&claim).await.unwrap());

    for relative_path in [
        "temporaless/v2/default/wf/run/workflow.binpb",
        "temporaless/v2/default/wf/run/activity/activity:1.binpb",
        "temporaless/v2/default/wf/run/timer/timer:1.binpb",
        "temporaless/v2/default/wf/run/event/event:1.binpb",
        "temporaless/v2/default/wf/run/claim/claim:1.binpb",
    ] {
        assert!(
            tmp.path().join(relative_path).exists(),
            "missing canonical object {relative_path}"
        );
    }
}

#[tokio::test]
async fn storage_rejects_unsafe_or_reserved_keys() {
    let (_tmp, store) = new_store();
    let cases = [
        (
            "reserved namespace",
            WorkflowKey {
                namespace: "_due".into(),
                workflow_id: "wf".into(),
                run_id: "run".into(),
            },
        ),
        ("reserved workflow", WorkflowKey::new("_latest", "run")),
        ("slash", WorkflowKey::new("wf/escape", "run")),
        ("dot path", WorkflowKey::new("wf", "..")),
        ("non-ASCII", WorkflowKey::new("café", "run")),
    ];

    for (name, key) in cases {
        let error = store.get_workflow(&key).await.unwrap_err();
        assert!(
            matches!(error, StoreError::InvalidKey(_)),
            "{name}: {error}"
        );
    }

    let framework_claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(
            ClaimKey::new(
                temporaless::reserved_names::CONCURRENCY_WORKFLOW_ID,
                "_vendor-limit",
                "_slot:0",
            )
            .to_proto(),
        ),
        ..Default::default()
    };
    assert!(store.try_create_claim(&framework_claim).await.unwrap());
    assert!(
        store
            .get_activity(&ActivityKey::new("wf", "_run", "_activity"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_timer(&TimerKey::new("wf", "_run", "_timer"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_event(&EventKey::new("wf", "_run", "_event"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn point_reads_reject_wrong_schema() {
    let (tmp, store) = new_store();
    let mut record = mk_workflow_record("wf", "run", v1::WorkflowStatus::Completed);
    record.schema_version = v1::RecordSchemaVersion::Activity as i32;
    let path = tmp
        .path()
        .join("temporaless/v2/default/wf/run/workflow.binpb");
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&path, record.encode_to_vec())
        .await
        .unwrap();

    let error = store
        .get_workflow(&WorkflowKey::new("wf", "run"))
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::CorruptRecord(_)));
}

#[tokio::test]
async fn run_listing_validates_payload_identity_instead_of_parsing_the_path() {
    let (tmp, store) = new_store();
    let record = v1::ActivityRecord {
        schema_version: v1::RecordSchemaVersion::Activity as i32,
        key: Some(ActivityKey::new("wf", "run", "embedded-id").to_proto()),
        ..Default::default()
    };
    let misplaced_path = tmp
        .path()
        .join("temporaless/v2/default/wf/run/activity/object-name.binpb");
    tokio::fs::create_dir_all(misplaced_path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&misplaced_path, record.encode_to_vec())
        .await
        .unwrap();

    let error = store
        .list_activities(&WorkflowKey::new("wf", "run"))
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::CorruptRecord(_)));
}

#[tokio::test]
async fn get_workflow_returns_none_when_absent() {
    let (_tmp, store) = new_store();
    let got = store
        .get_workflow(&WorkflowKey::new("missing", "x"))
        .await
        .unwrap();
    assert!(got.is_none());
}

#[tokio::test]
async fn delete_workflow_idempotent() {
    let (_tmp, store) = new_store();
    let key = WorkflowKey::new("wf", "r");
    let record = mk_workflow_record("wf", "r", v1::WorkflowStatus::Completed);
    store.put_workflow(&record).await.unwrap();
    assert!(store.delete_workflow(&key).await.unwrap());
    assert!(!store.delete_workflow(&key).await.unwrap());
    assert!(store.get_workflow(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn list_workflows_filters_by_status() {
    let (_tmp, store) = new_store();
    store
        .put_workflow(&mk_workflow_record(
            "wf-a",
            "r1",
            v1::WorkflowStatus::Completed,
        ))
        .await
        .unwrap();
    // A valid child ID may equal the workflow record filename. It must not be
    // mistaken for a workflow object during a recursive cross-run scan.
    store
        .put_activity(&v1::ActivityRecord {
            schema_version: v1::RecordSchemaVersion::Activity as i32,
            key: Some(ActivityKey::new("wf-a", "r1", "workflow").to_proto()),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .put_workflow(&mk_workflow_record(
            "wf-b",
            "r2",
            v1::WorkflowStatus::Failed,
        ))
        .await
        .unwrap();

    let all = store
        .list_workflows("", "", v1::WorkflowStatus::Unspecified)
        .await
        .unwrap();
    assert_eq!(all.len(), 2);

    let failed = store
        .list_workflows("", "", v1::WorkflowStatus::Failed)
        .await
        .unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].status, v1::WorkflowStatus::Failed as i32);
}

#[tokio::test]
async fn activity_roundtrip() {
    let (_tmp, store) = new_store();
    let record = v1::ActivityRecord {
        schema_version: v1::RecordSchemaVersion::Activity as i32,
        key: Some(ActivityKey::new("wf-a", "r1", "act:1").to_proto()),
        activity_type: "activity:google.protobuf.StringValue->google.protobuf.StringValue".into(),
        input: None,
        status: v1::ActivityStatus::Completed as i32,
        result: None,
        failure: None,
        created_at: Some(now_ts()),
        completed_at: Some(now_ts()),
        attempts: vec![],
        annotations: Default::default(),
        next_attempt_at: None,
        ..Default::default()
    };
    store.put_activity(&record).await.unwrap();

    let got = store
        .get_activity(&ActivityKey::new("wf-a", "r1", "act:1"))
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got.activity_type, record.activity_type);
    assert_eq!(got.status, v1::ActivityStatus::Completed as i32);
}

#[tokio::test]
async fn list_activities_returns_all_under_run() {
    let (_tmp, store) = new_store();
    for i in 0..5 {
        store
            .put_activity(&v1::ActivityRecord {
                schema_version: v1::RecordSchemaVersion::Activity as i32,
                key: Some(ActivityKey::new("wf-a", "r1", format!("act:{i}")).to_proto()),
                activity_type: "activity:google.protobuf.StringValue->google.protobuf.StringValue"
                    .into(),
                input: None,
                status: v1::ActivityStatus::Completed as i32,
                result: None,
                failure: None,
                created_at: Some(now_ts()),
                completed_at: Some(now_ts()),
                attempts: vec![],
                annotations: Default::default(),
                next_attempt_at: None,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let activities = store
        .list_activities(&WorkflowKey::new("wf-a", "r1"))
        .await
        .unwrap();
    assert_eq!(activities.len(), 5);
}

#[tokio::test]
async fn sweep_removes_old_completed_runs() {
    let (_tmp, store) = new_store();
    // Two completed: one old, one new.
    let mut old = mk_workflow_record("wf-old", "r1", v1::WorkflowStatus::Completed);
    let past = SystemTime::now() - Duration::from_secs(2 * 3600);
    old.completed_at = Some(proto_timestamp(past));
    store.put_workflow(&old).await.unwrap();
    let old_claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf-old", "r1", "claim:old").to_proto()),
        ..Default::default()
    };
    assert!(store.try_create_claim(&old_claim).await.unwrap());

    store
        .put_workflow(&mk_workflow_record(
            "wf-new",
            "r2",
            v1::WorkflowStatus::Completed,
        ))
        .await
        .unwrap();

    let deleted = store
        .sweep("", SystemTime::now(), Duration::from_secs(3600))
        .await
        .unwrap();
    assert_eq!(deleted, 1);

    assert!(
        store
            .get_workflow(&WorkflowKey::new("wf-old", "r1"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_claim(&ClaimKey::new("wf-old", "r1", "claim:old"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_workflow(&WorkflowKey::new("wf-new", "r2"))
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn due_timers_returns_only_scheduled_under_in_progress() {
    let (_tmp, store) = new_store();
    // IN_PROGRESS workflow with a due (past fire_at) SCHEDULED timer.
    store
        .put_workflow(&mk_workflow_record(
            "wf-a",
            "r1",
            v1::WorkflowStatus::InProgress,
        ))
        .await
        .unwrap();

    let past = proto_timestamp(SystemTime::now() - Duration::from_secs(60));
    store
        .put_timer(&v1::TimerRecord {
            schema_version: v1::RecordSchemaVersion::Timer as i32,
            key: Some(TimerKey::new("wf-a", "r1", "t1").to_proto()),
            timer_kind: v1::TimerKind::Sleep as i32,
            duration: None,
            status: v1::TimerStatus::Scheduled as i32,
            fire_at: Some(past),
            created_at: Some(now_ts()),
            fired_at: None,
            ..Default::default()
        })
        .await
        .unwrap();

    let due = store.due_timers("", SystemTime::now()).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].key.timer_id, "t1");
}

#[tokio::test]
async fn claim_create_only_semantics() {
    let (_tmp, store) = new_store();
    let claim = v1::ClaimRecord {
        schema_version: v1::RecordSchemaVersion::Claim as i32,
        key: Some(ClaimKey::new("wf", "r", "claim:1").to_proto()),
        owner_id: "worker-a".into(),
        resource_type: v1::ClaimResourceType::Activity as i32,
        resource_id: "act:1".into(),
        lease_expires_at: Some(proto_timestamp(SystemTime::now() + Duration::from_secs(60))),
        created_at: Some(now_ts()),
        heartbeat_at: Some(now_ts()),
    };
    assert!(store.try_create_claim(&claim).await.unwrap());
    assert!(!store.try_create_claim(&claim).await.unwrap()); // already exists
    assert!(
        store
            .delete_claim(&ClaimKey::new("wf", "r", "claim:1"))
            .await
            .unwrap()
    );
    assert!(store.try_create_claim(&claim).await.unwrap()); // can re-create after delete
}

#[test]
fn proto_timestamp_preserves_pre_epoch_times() {
    let epoch = SystemTime::UNIX_EPOCH;
    for (instant, seconds, nanos) in [
        (epoch - Duration::from_secs(2), -2, 0),
        (epoch - Duration::from_millis(500), -1, 500_000_000),
        (epoch, 0, 0),
        (epoch + Duration::from_millis(500), 0, 500_000_000),
    ] {
        assert_eq!(
            proto_timestamp(instant),
            prost_types::Timestamp { seconds, nanos }
        );
    }
}

#[tokio::test]
async fn sweep_respects_fractional_pre_epoch_cutoff_and_keeps_corrupt_runs() {
    let (_tmp, store) = new_store();
    let key = WorkflowKey::new("test_sweep", "r1");
    let mut run = mk_workflow_record("test_sweep", "r1", v1::WorkflowStatus::Completed);
    let epoch = SystemTime::UNIX_EPOCH;
    run.completed_at = Some(prost_types::Timestamp {
        seconds: -1,
        nanos: 500_000_000,
    });
    store.put_workflow(&run).await.unwrap();
    assert_eq!(
        store
            .sweep("", epoch, Duration::from_millis(750))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .sweep("", epoch, Duration::from_millis(500))
            .await
            .unwrap(),
        1
    );
    for (seconds, nanos) in [(i64::MIN, 0), (-62_135_596_801, 0), (-1, -1)] {
        run.completed_at = Some(prost_types::Timestamp { seconds, nanos });
        store.put_workflow(&run).await.unwrap();
        assert!(matches!(
            store.sweep("", epoch, Duration::from_secs(1)).await,
            Err(StoreError::CorruptRecord(_))
        ));
        assert_eq!(store.get_workflow(&key).await.unwrap(), Some(run.clone()));
    }
}

#[tokio::test]
async fn due_timers_respects_fractional_pre_epoch_wake_and_rejects_corrupt_times() {
    let (_tmp, store) = new_store();
    store
        .put_workflow(&mk_workflow_record(
            "test_timer",
            "r1",
            v1::WorkflowStatus::InProgress,
        ))
        .await
        .unwrap();
    let mut timer = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(TimerKey::new("test_timer", "r1", "t1").to_proto()),
        timer_kind: v1::TimerKind::Sleep as i32,
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(prost_types::Timestamp {
            seconds: -1,
            nanos: 500_000_000,
        }),
        ..Default::default()
    };
    store.put_timer(&timer).await.unwrap();
    let epoch = SystemTime::UNIX_EPOCH;
    assert!(
        store
            .due_timers("", epoch - Duration::from_millis(750))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .due_timers("", epoch - Duration::from_millis(500))
            .await
            .unwrap()
            .len(),
        1
    );
    for (seconds, nanos) in [(253_402_300_800, 0), (0, 1_000_000_000)] {
        timer.fire_at = Some(prost_types::Timestamp { seconds, nanos });
        store.put_timer(&timer).await.unwrap();
        assert!(matches!(
            store.due_timers("", epoch).await,
            Err(StoreError::CorruptRecord(_))
        ));
    }
}

#[tokio::test]
async fn latest_pointer_tracks_monotonic_run_order_and_dangling_refs() {
    let (_tmp, store) = new_store();
    let t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let t2 = SystemTime::UNIX_EPOCH + Duration::from_secs(200);
    let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(50);

    let mut r1 = mk_workflow_record("wf-latest", "r1", v1::WorkflowStatus::Completed);
    r1.run_order_time = Some(proto_timestamp(t1));
    r1.completed_at = Some(proto_timestamp(t1));
    store.put_workflow(&r1).await.unwrap();

    let mut r2 = mk_workflow_record("wf-latest", "r2", v1::WorkflowStatus::Completed);
    r2.run_order_time = Some(proto_timestamp(t2));
    r2.completed_at = Some(proto_timestamp(t2));
    store.put_workflow(&r2).await.unwrap();

    // Older run_order_time backfill must not overwrite newer latest pointer.
    let mut r0 = mk_workflow_record("wf-latest", "r0", v1::WorkflowStatus::Completed);
    r0.run_order_time = Some(proto_timestamp(t0));
    r0.completed_at = Some(proto_timestamp(t2 + Duration::from_secs(10)));
    store.put_workflow(&r0).await.unwrap();

    let pointer = store
        .get_latest_workflow_run("", "wf-latest")
        .await
        .unwrap()
        .expect("latest pointer");
    assert_eq!(pointer.key.unwrap().run_id, "r2");

    // Deleting the referenced run turns the pointer into absent (None).
    assert!(
        store
            .delete_workflow(&WorkflowKey::new("wf-latest", "r2"))
            .await
            .unwrap()
    );
    assert!(
        store
            .get_latest_workflow_run("", "wf-latest")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn due_ledger_repairs_missing_canonical_timer_and_tombstones_deletes() {
    let (tmp, store) = new_store();
    store
        .put_workflow(&mk_workflow_record(
            "wf-due",
            "r1",
            v1::WorkflowStatus::InProgress,
        ))
        .await
        .unwrap();

    let past = proto_timestamp(SystemTime::now() - Duration::from_secs(30));
    let timer = v1::TimerRecord {
        schema_version: v1::RecordSchemaVersion::Timer as i32,
        key: Some(TimerKey::new("wf-due", "r1", "t-shadow").to_proto()),
        timer_kind: v1::TimerKind::Sleep as i32,
        duration: Some(prost_types::Duration {
            seconds: 10,
            nanos: 0,
        }),
        status: v1::TimerStatus::Scheduled as i32,
        fire_at: Some(past),
        created_at: Some(now_ts()),
        fired_at: None,
        retry_activity_id: String::new(),
    };
    store.put_timer(&timer).await.unwrap();

    // Remove the canonical point to simulate a crash right after _due write.
    let canonical_path = tmp
        .path()
        .join("temporaless/v2/default/wf-due/r1/timer/t-shadow.binpb");
    assert!(canonical_path.exists());
    std::fs::remove_file(&canonical_path).unwrap();

    // First scan repairs the canonical point and defers dispatch.
    let first = store.due_timers("", SystemTime::now()).await.unwrap();
    assert!(first.is_empty());
    assert!(canonical_path.exists());

    // Second scan observes the repaired pair and dispatches.
    let second = store.due_timers("", SystemTime::now()).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].key.timer_id, "t-shadow");

    // Deletion writes a tombstone and excludes it from due_timers/get_timer.
    assert!(
        store
            .delete_timer(&TimerKey::new("wf-due", "r1", "t-shadow"))
            .await
            .unwrap()
    );
    assert!(
        store
            .get_timer(&TimerKey::new("wf-due", "r1", "t-shadow"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .due_timers("", SystemTime::now())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn deliver_event_enforces_create_once_and_idempotency() {
    let (_tmp, store) = new_store();
    assert_eq!(
        store.claim_capability(),
        v1::ClaimCapability::CreateOnlyClaims
    );
    assert_eq!(
        store.event_delivery_capability(),
        v1::EventDeliveryCapability::CreateOnly
    );

    let key = EventKey::new("wf-ev", "r1", "ev-1");
    let event = v1::EventRecord {
        schema_version: v1::RecordSchemaVersion::Event as i32,
        key: Some(key.to_proto()),
        payload: Some(prost_types::Any {
            type_url: "type.googleapis.com/google.protobuf.StringValue".into(),
            value: b"payload-a".to_vec(),
        }),
        received_at: Some(now_ts()),
    };
    assert_eq!(
        store.deliver_event(&event).await.unwrap(),
        v1::EventDeliveryDisposition::Created
    );
    assert_eq!(
        store.deliver_event(&event).await.unwrap(),
        v1::EventDeliveryDisposition::Idempotent
    );

    let conflicting = v1::EventRecord {
        payload: Some(prost_types::Any {
            type_url: "type.googleapis.com/google.protobuf.StringValue".into(),
            value: b"payload-b".to_vec(),
        }),
        ..event
    };
    assert!(matches!(
        store.deliver_event(&conflicting).await,
        Err(StoreError::EventConflict(_))
    ));
}
