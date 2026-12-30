//! Rust workflow runtime tests — mirror the Go (`core/go/workflow/
//! workflow_test.go`) and Python (`core/py/tests/test_workflow.py`) suites
//! so we can confirm parity on the branches that ship in Rust today.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use opendal::{Operator, services::Fs};
use prost::{Message, Name};
use tempfile::TempDir;
use temporaless::runtime_defaults;
use temporaless::storage::{ActivityKey, OpenDALStore, Store, WorkflowKey};
use temporaless::workflow::{
    ActivityError, ActivityOptions, RetryPolicy, RunError, Workflow, WorkflowOptions, annotate,
    current, execute_activity, run,
};

fn new_store() -> (TempDir, Arc<OpenDALStore>) {
    let tmp = TempDir::new().unwrap();
    let builder = Fs::default().root(tmp.path().to_str().unwrap());
    let op = Operator::new(builder).unwrap();
    (tmp, Arc::new(OpenDALStore::new(op)))
}

// A trivial workflow body: identity over a wrapper StringValue-equivalent.
// Hand-rolled to mirror `google.protobuf.StringValue` byte-for-byte (same
// field number, same type) so the records this test produces are wire-
// compatible with what Go and Python write — and `Name::full_name()`
// returns the same `google.protobuf.StringValue` string those SDKs do.
#[derive(Clone, PartialEq, Message)]
struct StringValue {
    #[prost(string, tag = "1")]
    value: String,
}

impl Name for StringValue {
    const NAME: &'static str = "StringValue";
    const PACKAGE: &'static str = "google.protobuf";
}

fn s(value: &str) -> StringValue {
    StringValue {
        value: value.into(),
    }
}

#[tokio::test]
async fn run_completes_a_fresh_workflow() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-1");
    let executions = Arc::new(AtomicUsize::new(0));
    let executions2 = executions.clone();
    let result: StringValue = run(store, options, s("AAPL"), |_w: Workflow, input| {
        let executions = executions2.clone();
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok::<StringValue, RunError>(s(&format!("ok:{}", input.value)))
        }
    })
    .await
    .unwrap();
    assert_eq!(result.value, "ok:AAPL");
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn run_replays_completed_workflow_without_re_executing_body() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-1");
    let executions = Arc::new(AtomicUsize::new(0));

    let body = |_w: Workflow, input: StringValue| {
        let executions = executions.clone();
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok::<StringValue, RunError>(s(&format!("ok:{}", input.value)))
        }
    };
    let r1: StringValue = run(store.clone(), options.clone(), s("x"), body)
        .await
        .unwrap();
    assert_eq!(r1.value, "ok:x");

    let body2 = |_w: Workflow, input: StringValue| {
        let executions = executions.clone();
        async move {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok::<StringValue, RunError>(s(&format!("ok:{}", input.value)))
        }
    };
    let r2: StringValue = run(store, options, s("x"), body2).await.unwrap();
    assert_eq!(r2.value, "ok:x");
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "replay should not re-execute the body"
    );
}

#[tokio::test]
async fn run_replays_stored_result_even_when_input_bytes_differ() {
    // User-supplied workflow_id + run_id is the de-duplication contract.
    // Replaying the same key with a different input must NOT re-execute and
    // must NOT error — the stored result wins. Callers wanting a distinct
    // execution choose a distinct run_id.
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-1");
    let executions = Arc::new(AtomicUsize::new(0));
    {
        let executions = executions.clone();
        let body = move |_w: Workflow, input: StringValue| {
            let executions = executions.clone();
            async move {
                executions.fetch_add(1, Ordering::SeqCst);
                Ok::<StringValue, RunError>(s(&format!("ok:{}", input.value)))
            }
        };
        let r1: StringValue = run(store.clone(), options.clone(), s("AAPL"), body)
            .await
            .unwrap();
        assert_eq!(r1.value, "ok:AAPL");
    }

    let body2 = {
        let executions = executions.clone();
        move |_w: Workflow, input: StringValue| {
            let executions = executions.clone();
            async move {
                executions.fetch_add(1, Ordering::SeqCst);
                Ok::<StringValue, RunError>(s(&format!("ok:{}", input.value)))
            }
        }
    };
    let r2: StringValue = run(store, options, s("MSFT"), body2).await.unwrap();
    assert_eq!(r2.value, "ok:AAPL", "stored result must be replayed");
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "second invocation must not re-execute the body"
    );
}

#[tokio::test]
async fn execute_activity_runs_and_replays() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-1");
    let executions = Arc::new(AtomicUsize::new(0));

    let result: StringValue = run(store.clone(), options.clone(), s("AAPL"), {
        let executions = executions.clone();
        move |_w, input| {
            let executions = executions.clone();
            async move {
                let resp: StringValue =
                    execute_activity(ActivityOptions::new("fetch"), input, |req: StringValue| {
                        let executions = executions.clone();
                        async move {
                            executions.fetch_add(1, Ordering::SeqCst);
                            Ok::<StringValue, ActivityError>(s(&format!("activity:{}", req.value)))
                        }
                    })
                    .await?;
                Ok::<StringValue, RunError>(resp)
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(result.value, "activity:AAPL");
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    // Force re-run by re-storing IN_PROGRESS — for now just check that
    // running with same inputs replays via the workflow record.
    let result2: StringValue = run(store, options, s("AAPL"), {
        let executions = executions.clone();
        move |_w, input| {
            let executions = executions.clone();
            async move {
                let resp: StringValue =
                    execute_activity(ActivityOptions::new("fetch"), input, |req: StringValue| {
                        let executions = executions.clone();
                        async move {
                            executions.fetch_add(1, Ordering::SeqCst);
                            Ok::<StringValue, ActivityError>(s(&format!("activity:{}", req.value)))
                        }
                    })
                    .await?;
                Ok::<StringValue, RunError>(resp)
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(result2.value, "activity:AAPL");
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "replay short-circuits on the workflow record, not even hitting execute_activity"
    );
}

#[tokio::test]
async fn in_progress_run_resumes_changed_handler_and_replays_completed_activity() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "resume-handler-change");
    let first_activity_executions = Arc::new(AtomicUsize::new(0));

    let first_error =
        run::<StringValue, StringValue, _, _>(store.clone(), options.clone(), s("x"), {
            let executions = first_activity_executions.clone();
            move |_workflow, input| {
                let executions = executions.clone();
                async move {
                    let _: StringValue = execute_activity(
                        ActivityOptions::new("completed-boundary"),
                        input,
                        |req: StringValue| {
                            let executions = executions.clone();
                            async move {
                                executions.fetch_add(1, Ordering::SeqCst);
                                Ok::<StringValue, ActivityError>(s(&format!("old:{}", req.value)))
                            }
                        },
                    )
                    .await?;
                    Err(RunError::Activity(ActivityError::new(
                        "interrupted",
                        "simulate an invocation ending after the activity committed",
                    )))
                }
            }
        })
        .await
        .unwrap_err();
    assert!(matches!(first_error, RunError::Activity(_)));
    assert_eq!(first_activity_executions.load(Ordering::SeqCst), 1);

    // The first invocation deliberately used a terminal error to make the
    // test deterministic. Restore the workflow lifecycle to the state a
    // process interruption leaves behind while retaining the completed
    // activity boundary.
    let key = WorkflowKey::new("wf", "resume-handler-change");
    let mut record = store
        .get_workflow(&key)
        .await
        .unwrap()
        .expect("failed workflow record");
    record.status = temporaless::v1::WorkflowStatus::InProgress as i32;
    record.result = None;
    record.failure = None;
    record.completed_at = None;
    store.put_workflow(&record).await.unwrap();

    let changed_activity_executions = Arc::new(AtomicUsize::new(0));
    let result: StringValue = run(store, options, s("changed-input"), {
        let executions = changed_activity_executions.clone();
        move |_workflow, input| {
            let executions = executions.clone();
            async move {
                let replayed: StringValue = execute_activity(
                    ActivityOptions::new("completed-boundary"),
                    input,
                    |req: StringValue| {
                        let executions = executions.clone();
                        async move {
                            executions.fetch_add(1, Ordering::SeqCst);
                            Ok::<StringValue, ActivityError>(s(&format!("new:{}", req.value)))
                        }
                    },
                )
                .await?;
                Ok::<StringValue, RunError>(s(&format!("handler-v2:{}", replayed.value)))
            }
        }
    })
    .await
    .unwrap();

    assert_eq!(result.value, "handler-v2:old:x");
    assert_eq!(
        changed_activity_executions.load(Ordering::SeqCst),
        0,
        "the changed activity implementation must not rerun a completed boundary",
    );
}

#[tokio::test]
async fn execute_activity_retries_and_succeeds() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-1");
    let attempts = Arc::new(AtomicUsize::new(0));

    let result: StringValue = run(store, options, s("x"), {
        let attempts = attempts.clone();
        move |_w, input| {
            let attempts = attempts.clone();
            async move {
                let policy = RetryPolicy {
                    maximum_attempts: 3,
                    initial_interval: Duration::from_millis(1),
                    backoff_coefficient: 1.0,
                    maximum_interval: Duration::from_millis(1),
                    non_retryable_error_codes: Vec::new(),
                    ..Default::default()
                };
                let resp: StringValue = execute_activity(
                    ActivityOptions::new("flaky").with_retry_policy(policy),
                    input,
                    |req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                            if n < 3 {
                                Err(ActivityError::new("transient", "retry"))
                            } else {
                                Ok(s(&format!("ok:{}", req.value)))
                            }
                        }
                    },
                )
                .await?;
                Ok(resp)
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(result.value, "ok:x");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn retry_policy_accepts_proto_maximum_attempts_bound() {
    let (_tmp, store) = new_store();
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(
        store,
        WorkflowOptions::new("wf", "retry-bound"),
        s("x"),
        {
            let attempts = attempts.clone();
            move |_w, input| {
                let attempts = attempts.clone();
                async move {
                    execute_activity(
                        ActivityOptions::new("bounded").with_retry_policy(RetryPolicy {
                            maximum_attempts: runtime_defaults::MAXIMUM_RETRY_ATTEMPTS,
                            initial_interval: Duration::from_millis(1),
                            backoff_coefficient: 1.0,
                            maximum_interval: Duration::from_millis(1),
                            non_retryable_error_codes: vec!["stop".into()],
                            ..Default::default()
                        }),
                        input,
                        |_req: StringValue| {
                            let attempts = attempts.clone();
                            async move {
                                attempts.fetch_add(1, Ordering::SeqCst);
                                Err::<StringValue, _>(ActivityError::new("stop", "done"))
                            }
                        },
                    )
                    .await
                }
            }
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, RunError::Activity(_)));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retry_policy_rejects_above_proto_maximum_before_execution() {
    let (_tmp, store) = new_store();
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(
        store,
        WorkflowOptions::new("wf", "retry-above-bound"),
        s("x"),
        {
            let attempts = attempts.clone();
            move |_w, input| {
                let attempts = attempts.clone();
                async move {
                    execute_activity(
                        ActivityOptions::new("unbounded").with_retry_policy(RetryPolicy {
                            maximum_attempts: runtime_defaults::MAXIMUM_RETRY_ATTEMPTS + 1,
                            initial_interval: Duration::from_millis(1),
                            backoff_coefficient: 1.0,
                            maximum_interval: Duration::from_millis(1),
                            non_retryable_error_codes: Vec::new(),
                            ..Default::default()
                        }),
                        input,
                        |_req: StringValue| {
                            let attempts = attempts.clone();
                            async move {
                                attempts.fetch_add(1, Ordering::SeqCst);
                                Ok::<StringValue, ActivityError>(s("unexpected"))
                            }
                        },
                    )
                    .await
                }
            }
        },
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&err, RunError::ActivityConflict(message) if message.contains(&format!(
            "must be <= {}", runtime_defaults::MAXIMUM_RETRY_ATTEMPTS
        ))),
        "unexpected error: {err}",
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn retry_policy_rejects_late_schedule_overflow_before_execution() {
    let (_tmp, store) = new_store();
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf", "retry-overflow"),
        s("x"),
        {
            let attempts = attempts.clone();
            move |_w, input| {
                let attempts = attempts.clone();
                async move {
                    execute_activity(
                        ActivityOptions::new("overflow").with_retry_policy(RetryPolicy {
                            maximum_attempts: 3,
                            initial_interval: Duration::from_secs(1),
                            backoff_coefficient: f64::MAX,
                            maximum_interval: Duration::ZERO,
                            non_retryable_error_codes: Vec::new(),
                            ..Default::default()
                        }),
                        input,
                        |_req: StringValue| {
                            let attempts = attempts.clone();
                            async move {
                                attempts.fetch_add(1, Ordering::SeqCst);
                                Err::<StringValue, _>(ActivityError::new("retry", "unexpected"))
                            }
                        },
                    )
                    .await
                }
            }
        },
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&err, RunError::ActivityConflict(message) if message.contains(
            "out-of-range backoff interval"
        )),
        "unexpected error: {err}",
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert!(
        store
            .get_activity(&ActivityKey::new("wf", "retry-overflow", "overflow"))
            .await
            .unwrap()
            .is_none(),
        "an invalid retry schedule must not persist activity state",
    );
}

#[tokio::test]
async fn execute_activity_single_attempt_failure_is_terminal() {
    let (_tmp, store) = new_store();
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf", "single-failure"),
        s("x"),
        {
            let attempts = attempts.clone();
            move |_w, input| {
                let attempts = attempts.clone();
                async move {
                    execute_activity(
                        ActivityOptions::new("fails-once"),
                        input,
                        |_req: StringValue| {
                            let attempts = attempts.clone();
                            async move {
                                attempts.fetch_add(1, Ordering::SeqCst);
                                Err::<StringValue, _>(ActivityError::new("nope", "terminal"))
                            }
                        },
                    )
                    .await
                }
            }
        },
    )
    .await
    .unwrap_err();

    assert!(matches!(err, RunError::Activity(_)));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    let record = store
        .get_activity(&ActivityKey::new("wf", "single-failure", "fails-once"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record.status,
        temporaless::v1::ActivityStatus::Failed as i32
    );
    assert_eq!(record.attempts.len(), 1);
}

#[tokio::test]
async fn execute_activity_terminal_failure_after_exhausted_retries() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-failed");
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(store, options, s("x"), {
        let attempts = attempts.clone();
        move |_w, input| {
            let attempts = attempts.clone();
            async move {
                let policy = RetryPolicy {
                    maximum_attempts: 2,
                    initial_interval: Duration::from_millis(1),
                    backoff_coefficient: 1.0,
                    maximum_interval: Duration::from_millis(1),
                    non_retryable_error_codes: Vec::new(),
                    ..Default::default()
                };
                execute_activity(
                    ActivityOptions::new("always_fail").with_retry_policy(policy),
                    input,
                    |_req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Err::<StringValue, _>(ActivityError::new("nope", "fail"))
                        }
                    },
                )
                .await
            }
        }
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(err, RunError::Activity(_)));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn retry_after_overrides_short_interval() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-ra");
    let attempts = Arc::new(AtomicUsize::new(0));
    let started = std::time::Instant::now();

    let result: StringValue = run(store, options, s("x"), {
        let attempts = attempts.clone();
        move |_w, input| {
            let attempts = attempts.clone();
            async move {
                let policy = RetryPolicy {
                    maximum_attempts: 2,
                    initial_interval: Duration::from_millis(1),
                    backoff_coefficient: 1.0,
                    maximum_interval: Duration::from_millis(1),
                    non_retryable_error_codes: Vec::new(),
                    ..Default::default()
                };
                let resp: StringValue = execute_activity(
                    ActivityOptions::new("with_retry_after").with_retry_policy(policy),
                    input,
                    |req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                            if n == 1 {
                                Err(ActivityError::new("rate_limited", "429")
                                    .with_retry_after(Duration::from_millis(100)))
                            } else {
                                Ok(s(&format!("ok:{}", req.value)))
                            }
                        }
                    },
                )
                .await?;
                Ok(resp)
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(result.value, "ok:x");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(90),
        "Retry-After should have made the runtime wait ~100ms; only slept {elapsed:?}",
    );
}

#[tokio::test]
async fn non_retryable_error_codes_skip_remaining_retries() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-nrc");
    let attempts = Arc::new(AtomicUsize::new(0));

    let err = run::<StringValue, StringValue, _, _>(store, options, s("x"), {
        let attempts = attempts.clone();
        move |_w, input| {
            let attempts = attempts.clone();
            async move {
                let policy = RetryPolicy {
                    maximum_attempts: 5,
                    initial_interval: Duration::from_millis(1),
                    backoff_coefficient: 1.0,
                    maximum_interval: Duration::from_millis(1),
                    non_retryable_error_codes: vec!["invalid_argument".into()],
                    ..Default::default()
                };
                execute_activity(
                    ActivityOptions::new("invalid").with_retry_policy(policy),
                    input,
                    |_req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Err::<StringValue, _>(ActivityError::new(
                                "invalid_argument",
                                "bad input",
                            ))
                        }
                    },
                )
                .await
            }
        }
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(err, RunError::Activity(_)));
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "non-retryable codes must short-circuit after the first attempt"
    );
}

#[tokio::test]
async fn annotate_persists_on_activity_record() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf", "r-ann");
    let _: StringValue = run(store.clone(), options, s("x"), |_w, input| async move {
        let resp: StringValue = execute_activity(
            ActivityOptions::new("annotated"),
            input,
            |req: StringValue| async move {
                annotate("model", "claude-opus");
                annotate("tokens", "42");
                Ok::<StringValue, ActivityError>(s(&format!("ok:{}", req.value)))
            },
        )
        .await?;
        Ok(resp)
    })
    .await
    .unwrap();

    // Read the stored activity record back and verify annotations survived.
    use temporaless::storage::{ActivityKey, Store as _};
    let record = store
        .get_activity(&ActivityKey::new("wf", "r-ann", "annotated"))
        .await
        .unwrap()
        .expect("present");
    assert_eq!(
        record.annotations.get("model").map(String::as_str),
        Some("claude-opus")
    );
    assert_eq!(
        record.annotations.get("tokens").map(String::as_str),
        Some("42")
    );
}

#[tokio::test]
async fn current_workflow_accessor_works_from_activity_body() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf-cur", "r-1");
    let _: StringValue = run(store, options, s("x"), |_w, input| async move {
        let resp: StringValue = execute_activity(
            ActivityOptions::new("uses_current"),
            input,
            |req: StringValue| async move {
                let w = current();
                assert_eq!(w.workflow_id(), "wf-cur");
                assert_eq!(w.run_id(), "r-1");
                Ok::<StringValue, ActivityError>(s(&format!(
                    "seen:{}:{}",
                    w.workflow_id(),
                    req.value
                )))
            },
        )
        .await?;
        Ok(resp)
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn run_refuses_fencing_before_read_or_body() {
    let (tmp, store) = new_store();
    let mut options = WorkflowOptions::new("wf", "run");
    options.fenced_execution = Some(temporaless::v1::FencedExecutionOptions {
        owner_id: "worker".into(),
        acquisition_id: "invocation".into(),
        lease_duration: Some(prost_types::Duration {
            seconds: 30,
            nanos: 0,
        }),
    });
    // A corrupt record makes any accidental read fail before the body. The
    // typed unsupported result must take precedence and leave it untouched.
    let record = tmp
        .path()
        .join("temporaless/v2/default/wf/run/workflow.binpb");
    std::fs::create_dir_all(record.parent().unwrap()).unwrap();
    std::fs::write(&record, [0xff]).unwrap();
    let result = run(store, options, s("input"), |_w: Workflow, _input| async {
        panic!("unsupported fencing entered workflow body");
        #[allow(unreachable_code)]
        Ok::<StringValue, RunError>(s("unreachable"))
    })
    .await;
    assert!(matches!(result, Err(RunError::FencedExecutionUnsupported)));
    assert_eq!(std::fs::read(record).unwrap(), [0xff]);
}

#[tokio::test]
async fn sleep_pauses_in_progress_then_resumes_and_fires_on_completion() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf-sleep", "r-1");

    let first = run::<StringValue, StringValue, _, _>(
        store.clone(),
        options.clone(),
        s("x"),
        |_w, input| async move {
            temporaless::workflow::sleep("nap", Duration::from_millis(25)).await?;
            Ok(s(&format!("awake:{}", input.value)))
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(first, RunError::TimerPending { ref timer_id, .. } if timer_id == "nap"));

    // Workflow remains IN_PROGRESS and timer is SCHEDULED.
    let wf = store
        .get_workflow(&WorkflowKey::new("wf-sleep", "r-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        wf.status,
        temporaless::v1::WorkflowStatus::InProgress as i32
    );

    tokio::time::sleep(Duration::from_millis(35)).await;
    let done = run::<StringValue, StringValue, _, _>(
        store.clone(),
        options,
        s("x"),
        |_w, input| async move {
            temporaless::workflow::sleep("nap", Duration::from_millis(25)).await?;
            Ok(s(&format!("awake:{}", input.value)))
        },
    )
    .await
    .unwrap();
    assert_eq!(done.value, "awake:x");

    let timer = store
        .get_timer(&temporaless::storage::TimerKey::new(
            "wf-sleep", "r-1", "nap",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(timer.status, temporaless::v1::TimerStatus::Fired as i32);
    assert!(timer.fired_at.is_some());
}

#[tokio::test]
async fn wait_event_pauses_until_delivered_then_resumes() {
    let (_tmp, store) = new_store();
    let options = WorkflowOptions::new("wf-wait", "r-1");

    let first = run::<StringValue, StringValue, _, _>(
        store.clone(),
        options.clone(),
        s("x"),
        |_w, _input| async move {
            let ev: StringValue = temporaless::workflow::wait_event("approval").await?;
            Ok(s(&format!("approved:{}", ev.value)))
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        first,
        RunError::EventPending { ref event_id, wake_at: None } if event_id == "approval"
    ));

    let event = temporaless::v1::EventRecord {
        schema_version: temporaless::v1::RecordSchemaVersion::Event as i32,
        key: Some(temporaless::storage::EventKey::new("wf-wait", "r-1", "approval").to_proto()),
        payload: Some(prost_types::Any {
            type_url: format!("type.googleapis.com/{}", StringValue::full_name()),
            value: s("yes").encode_to_vec(),
        }),
        received_at: Some(temporaless::storage::proto_timestamp(
            std::time::SystemTime::now(),
        )),
    };
    store.deliver_event(&event).await.unwrap();

    let done =
        run::<StringValue, StringValue, _, _>(store, options, s("x"), |_w, _input| async move {
            let ev: StringValue = temporaless::workflow::wait_event("approval").await?;
            Ok(s(&format!("approved:{}", ev.value)))
        })
        .await
        .unwrap();
    assert_eq!(done.value, "approved:yes");
}

#[tokio::test]
async fn run_claim_owner_enforces_single_flight_and_releases_on_exit() {
    let (_tmp, store) = new_store();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let store1 = store.clone();
    let entered1 = entered.clone();
    let release1 = release.clone();
    let first = tokio::spawn(async move {
        run::<StringValue, StringValue, _, _>(
            store1,
            WorkflowOptions::new("wf-claim", "r-1").with_claim_owner("worker-same"),
            s("v"),
            |_w, input| async move {
                entered1.notify_one();
                release1.notified().await;
                Ok(s(&format!("done:{}", input.value)))
            },
        )
        .await
    });

    entered.notified().await;

    // Second invocation with the SAME owner_id is still rejected as ClaimBusy.
    let second_err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-claim", "r-1").with_claim_owner("worker-same"),
        s("v"),
        |_w, _input| async move { panic!("competing invocation must not enter body") },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        second_err,
        RunError::ClaimBusy { ref claim_id, owner_id: Some(ref owner), .. }
            if claim_id == temporaless::reserved_names::WORKFLOW_EXECUTION_CLAIM_ID
                && owner == "worker-same"
    ));

    release.notify_one();
    let r1 = first.await.unwrap().unwrap();
    assert_eq!(r1.value, "done:v");

    // Claim must be released after completion.
    assert!(
        store
            .get_claim(&temporaless::storage::ClaimKey::new(
                "wf-claim",
                "r-1",
                temporaless::reserved_names::WORKFLOW_EXECUTION_CLAIM_ID,
            ))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn run_claim_owner_fails_closed_when_store_lacks_claims() {
    let tmp = TempDir::new().unwrap();
    let op = Operator::new(Fs::default().root(tmp.path().to_str().unwrap())).unwrap();
    let store = Arc::new(OpenDALStore::with_conditional_writes(op, false));

    let err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-noclaim", "r-1").with_claim_owner("worker-1"),
        s("v"),
        |_w, _input| async { panic!("must not enter body when store lacks claims") },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        RunError::ClaimCapabilityUnsupported {
            capability: temporaless::v1::ClaimCapability::NoClaims,
            ..
        }
    ));
    assert!(
        store
            .get_workflow(&WorkflowKey::new("wf-noclaim", "r-1"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn run_concurrency_key_caps_inflight_invocations_and_releases_slots() {
    let (_tmp, store) = new_store();
    let entered1 = Arc::new(tokio::sync::Notify::new());
    let entered2 = Arc::new(tokio::sync::Notify::new());
    let release1 = Arc::new(tokio::sync::Notify::new());
    let release2 = Arc::new(tokio::sync::Notify::new());

    let h1 = {
        let store = store.clone();
        let entered = entered1.clone();
        let release = release1.clone();
        tokio::spawn(async move {
            run::<StringValue, StringValue, _, _>(
                store,
                WorkflowOptions::new("wf-cap", "r-1")
                    .with_claim_owner("w1")
                    .with_concurrency("vendor:rate", 2),
                s("1"),
                |_w, input| async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(input)
                },
            )
            .await
        })
    };
    let h2 = {
        let store = store.clone();
        let entered = entered2.clone();
        let release = release2.clone();
        tokio::spawn(async move {
            run::<StringValue, StringValue, _, _>(
                store,
                WorkflowOptions::new("wf-cap", "r-2")
                    .with_claim_owner("w2")
                    .with_concurrency("vendor:rate", 2),
                s("2"),
                |_w, input| async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(input)
                },
            )
            .await
        })
    };

    entered1.notified().await;
    entered2.notified().await;

    // Third concurrent invocation hits the concurrency cap without writing IN_PROGRESS.
    let busy = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-cap", "r-3")
            .with_claim_owner("w3")
            .with_concurrency("vendor:rate", 2),
        s("3"),
        |_w, _input| async { panic!("must not enter body when concurrency slots are full") },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        busy,
        RunError::ConcurrencyBusy { ref key, limit: 2 } if key == "vendor:rate"
    ));
    assert!(
        store
            .get_workflow(&WorkflowKey::new("wf-cap", "r-3"))
            .await
            .unwrap()
            .is_none()
    );

    release1.notify_one();
    assert_eq!(h1.await.unwrap().unwrap().value, "1");

    // Freed slot allows r-3 to run.
    let r3 = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-cap", "r-3")
            .with_claim_owner("w3")
            .with_concurrency("vendor:rate", 2),
        s("3"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap();
    assert_eq!(r3.value, "3");

    release2.notify_one();
    assert_eq!(h2.await.unwrap().unwrap().value, "2");
}

#[tokio::test]
async fn run_rejects_invalid_concurrency_options_before_storage() {
    let (_tmp, store) = new_store();
    // concurrency_key without claim_owner_id
    let err1 = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-bad", "r-1").with_concurrency("vendor:x", 2),
        s("x"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap_err();
    assert!(matches!(err1, RunError::InvalidOptions(_)));

    // concurrency_limit > MAXIMUM_CONCURRENCY_SLOTS
    let err2 = run::<StringValue, StringValue, _, _>(
        store,
        WorkflowOptions::new("wf-bad", "r-2")
            .with_claim_owner("w")
            .with_concurrency("vendor:x", runtime_defaults::MAXIMUM_CONCURRENCY_SLOTS + 1),
        s("x"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap_err();
    assert!(matches!(err2, RunError::InvalidOptions(_)));
}

#[tokio::test]
async fn run_persists_and_verifies_run_order_time() {
    let (_tmp, store) = new_store();
    let t1 = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_100);
    let t2 = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_200);

    let r2: StringValue = run(
        store.clone(),
        WorkflowOptions::new("wf-order", "r-2").with_run_order_time(t2),
        s("new"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap();
    assert_eq!(r2.value, "new");

    // Older backfill run_order_time does not overwrite _latest.
    let r1: StringValue = run(
        store.clone(),
        WorkflowOptions::new("wf-order", "r-1").with_run_order_time(t1),
        s("old"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap();
    assert_eq!(r1.value, "old");

    let latest = store
        .get_latest_workflow_run("", "wf-order")
        .await
        .unwrap()
        .expect("latest pointer");
    assert_eq!(latest.key.unwrap().run_id, "r-2");

    // Changing run_order_time on replay fails with WorkflowConflict.
    let err = run::<StringValue, StringValue, _, _>(
        store,
        WorkflowOptions::new("wf-order", "r-2").with_run_order_time(t1),
        s("new"),
        |_w, input| async move { Ok(input) },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, RunError::WorkflowConflict(_)));
}

#[tokio::test]
async fn durable_retry_backoff_persists_timer_resumes_and_rejects_policy_drift() {
    let (_tmp, store) = new_store();
    let attempts = Arc::new(AtomicUsize::new(0));
    let policy = RetryPolicy {
        maximum_attempts: 3,
        initial_interval: Duration::from_millis(30),
        backoff_coefficient: 1.0,
        maximum_interval: Duration::from_millis(30),
        non_retryable_error_codes: Vec::new(),
        durable_backoff_threshold: Duration::from_millis(20),
    };

    // Missing retry_timer_id when durable_backoff_threshold > 0 fails closed before executing.
    let missing_timer_err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-dretry", "r-bad"),
        s("x"),
        {
            let policy = policy.clone();
            move |_w, input| async move {
                execute_activity(
                    ActivityOptions::new("fetch").with_retry_policy(policy),
                    input,
                    |_req: StringValue| async move { panic!("must not execute without timer id") },
                )
                .await
            }
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(missing_timer_err, RunError::InvalidOptions(_)));

    // Invocation 1: attempt 1 fails -> persists TIMER_KIND_ACTIVITY_RETRY + RETRYING record.
    let e1 = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-dretry", "r-1").with_claim_owner("w1"),
        s("x"),
        {
            let attempts = attempts.clone();
            let policy = policy.clone();
            move |_w, input| async move {
                execute_activity(
                    ActivityOptions::new("fetch")
                        .with_retry_policy(policy)
                        .with_retry_timer_id("retry:fetch"),
                    input,
                    |req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                            if n == 1 {
                                Err(ActivityError::new("rate_limited", "429"))
                            } else {
                                Ok(s(&format!("attempt-{n}:{}", req.value)))
                            }
                        }
                    },
                )
                .await
            }
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(e1, RunError::TimerPending { ref timer_id, .. } if timer_id == "retry:fetch"));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    let act_rec = store
        .get_activity(&ActivityKey::new("wf-dretry", "r-1", "fetch"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        act_rec.status,
        temporaless::v1::ActivityStatus::Retrying as i32
    );
    assert!(act_rec.next_attempt_at.is_some());
    assert_eq!(act_rec.retry_timer_id, "retry:fetch");

    let retry_timer = store
        .get_timer(&temporaless::storage::TimerKey::new(
            "wf-dretry",
            "r-1",
            "retry:fetch",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retry_timer.timer_kind,
        temporaless::v1::TimerKind::ActivityRetry as i32
    );
    assert_eq!(retry_timer.retry_activity_id, "fetch");

    // Changing retry policy while RETRYING is rejected with ActivityConflict.
    let mut drifted = policy.clone();
    drifted.maximum_attempts = 5;
    let drift_err = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-dretry", "r-1").with_claim_owner("w1"),
        s("x"),
        move |_w, input| async move {
            execute_activity(
                ActivityOptions::new("fetch")
                    .with_retry_policy(drifted)
                    .with_retry_timer_id("retry:fetch"),
                input,
                |_req: StringValue| async move { panic!("must reject drifted retry policy") },
            )
            .await
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(drift_err, RunError::ActivityConflict(_)));
    // Restore IN_PROGRESS after the terminal ActivityConflict test so we can verify resume.
    let mut wf_rec = store
        .get_workflow(&WorkflowKey::new("wf-dretry", "r-1"))
        .await
        .unwrap()
        .unwrap();
    wf_rec.status = temporaless::v1::WorkflowStatus::InProgress as i32;
    wf_rec.failure = None;
    wf_rec.completed_at = None;
    store.put_workflow(&wf_rec).await.unwrap();

    // Wait for durable backoff deadline, then resume -> attempt 2 succeeds and fires retry timer.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let done = run::<StringValue, StringValue, _, _>(
        store.clone(),
        WorkflowOptions::new("wf-dretry", "r-1").with_claim_owner("w1"),
        s("x"),
        {
            let attempts = attempts.clone();
            move |_w, input| async move {
                execute_activity(
                    ActivityOptions::new("fetch")
                        .with_retry_policy(policy)
                        .with_retry_timer_id("retry:fetch"),
                    input,
                    |req: StringValue| {
                        let attempts = attempts.clone();
                        async move {
                            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                            Ok::<StringValue, ActivityError>(s(&format!(
                                "attempt-{n}:{}",
                                req.value
                            )))
                        }
                    },
                )
                .await
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(done.value, "attempt-2:x");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    let fired_timer = store
        .get_timer(&temporaless::storage::TimerKey::new(
            "wf-dretry",
            "r-1",
            "retry:fetch",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fired_timer.status,
        temporaless::v1::TimerStatus::Fired as i32
    );
}

#[tokio::test]
async fn wait_event_with_poll_arms_rearms_and_fires_on_delivery() {
    let (_tmp, store) = new_store();
    let opts = WorkflowOptions::new("wf-poll", "r-1");
    let poll = temporaless::workflow::PollOptions::new("poll:sig", Duration::from_millis(25));

    // 1st run: arms TIMER_KIND_POLL.
    let e1 = run::<StringValue, StringValue, _, _>(store.clone(), opts.clone(), s("x"), {
        let poll = poll.clone();
        move |_w, _input| async move {
            let ev: StringValue = temporaless::workflow::wait_event_with_poll("sig", poll).await?;
            Ok(ev)
        }
    })
    .await
    .unwrap_err();
    let wake1 = e1.wake_at().expect("poll wake_at present");

    let t1 = store
        .get_timer(&temporaless::storage::TimerKey::new(
            "wf-poll", "r-1", "poll:sig",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t1.timer_kind, temporaless::v1::TimerKind::Poll as i32);
    assert_eq!(t1.status, temporaless::v1::TimerStatus::Scheduled as i32);

    // After poll expires with still no event, re-invocation rearms fire_at forward.
    tokio::time::sleep(Duration::from_millis(35)).await;
    let e2 = run::<StringValue, StringValue, _, _>(store.clone(), opts.clone(), s("x"), {
        let poll = poll.clone();
        move |_w, _input| async move {
            let ev: StringValue = temporaless::workflow::wait_event_with_poll("sig", poll).await?;
            Ok(ev)
        }
    })
    .await
    .unwrap_err();
    let wake2 = e2.wake_at().expect("rearmed wake_at");
    assert!(wake2 > wake1, "expired poll timer must rearm forward");

    // Deliver event and resume -> completes and marks poll timer FIRED.
    temporaless::workflow::send_event(
        store.as_ref(),
        &temporaless::storage::EventKey::new("wf-poll", "r-1", "sig"),
        &s("go"),
    )
    .await
    .unwrap();
    let done = run::<StringValue, StringValue, _, _>(
        store.clone(),
        opts,
        s("x"),
        move |_w, _in| async move {
            let ev: StringValue = temporaless::workflow::wait_event_with_poll("sig", poll).await?;
            Ok(ev)
        },
    )
    .await
    .unwrap();
    assert_eq!(done.value, "go");

    let t_done = store
        .get_timer(&temporaless::storage::TimerKey::new(
            "wf-poll", "r-1", "poll:sig",
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t_done.status, temporaless::v1::TimerStatus::Fired as i32);
}
