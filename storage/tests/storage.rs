use std::collections::BTreeMap;

use orbit_core::{AttemptId, Event, JobId, JobState, ResultDigest, State, TaskId, TaskState};
use orbit_storage::{EVENT_FORMAT_VERSION, EventStore, StorageError};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tempfile::tempdir;

fn digest(b: u8) -> ResultDigest {
    ResultDigest([b; 32])
}

async fn run_happy_job(store: &EventStore, job_id: JobId, byte: u8) -> State {
    let mut handle = store.create_job(job_id).await.unwrap();
    let t1 = TaskId(1);
    let t2 = TaskId(2);
    let a1 = AttemptId(1);
    let a2 = AttemptId(2);

    handle
        .apply(Event::AddTask {
            task_id: t1,
            deps: vec![],
        })
        .await
        .unwrap();
    handle
        .apply(Event::AddTask {
            task_id: t2,
            deps: vec![t1],
        })
        .await
        .unwrap();
    handle.apply(Event::JobReady).await.unwrap();
    handle.apply(Event::JobStart).await.unwrap();
    handle
        .apply(Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a1,
        })
        .await
        .unwrap();
    handle
        .apply(Event::StartAttempt { attempt_id: a1 })
        .await
        .unwrap();
    handle
        .apply(Event::UploadAttempt { attempt_id: a1 })
        .await
        .unwrap();
    handle
        .apply(Event::StartVerifyingAttempt { attempt_id: a1 })
        .await
        .unwrap();
    handle
        .apply(Event::CommitAttempt {
            attempt_id: a1,
            digest: digest(byte),
        })
        .await
        .unwrap();
    handle
        .apply(Event::LeaseAttempt {
            task_id: t2,
            attempt_id: a2,
        })
        .await
        .unwrap();
    handle
        .apply(Event::StartAttempt { attempt_id: a2 })
        .await
        .unwrap();
    handle
        .apply(Event::UploadAttempt { attempt_id: a2 })
        .await
        .unwrap();
    handle
        .apply(Event::StartVerifyingAttempt { attempt_id: a2 })
        .await
        .unwrap();
    handle
        .apply(Event::CommitAttempt {
            attempt_id: a2,
            digest: digest(byte.wrapping_add(1)),
        })
        .await
        .unwrap();
    handle.apply(Event::JobBeginAssembling).await.unwrap();
    handle.apply(Event::JobSucceed).await.unwrap();
    handle.state().clone()
}

#[tokio::test]
async fn close_and_reopen_multiple_jobs_in_one_file() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orbit.db");

    let store = EventStore::open(&db_path).await.unwrap();
    let j1 = JobId(1);
    let j2 = JobId(2);
    let j3 = JobId(3);

    // Job 1: full succeeded job with dependency.
    let s1 = run_happy_job(&store, j1, 0x10).await;

    // Job 2: cancelled job with an abandoned attempt.
    let mut h2 = store.create_job(j2).await.unwrap();
    h2.apply(Event::AddTask {
        task_id: TaskId(10),
        deps: vec![],
    })
    .await
    .unwrap();
    h2.apply(Event::JobReady).await.unwrap();
    h2.apply(Event::JobStart).await.unwrap();
    h2.apply(Event::LeaseAttempt {
        task_id: TaskId(10),
        attempt_id: AttemptId(100),
    })
    .await
    .unwrap();
    h2.apply(Event::JobCancel).await.unwrap();
    h2.apply(Event::JobFinishCancel).await.unwrap();
    let s2 = h2.state().clone();

    // Job 3: freshly created DRAFT job with 0 events.
    let h3 = store.create_job(j3).await.unwrap();
    let s3 = h3.state().clone();

    drop(h2);
    drop(h3);
    store.close().await;

    let reopened = EventStore::open(&db_path).await.unwrap();
    assert_eq!(reopened.load(j1).await.unwrap(), s1);
    assert_eq!(reopened.load(j2).await.unwrap(), s2);
    assert_eq!(reopened.load(j3).await.unwrap(), s3);

    // Unknown job returns NotFound.
    assert!(matches!(
        reopened.load(JobId(999)).await,
        Err(StorageError::NotFound { job_id }) if job_id == JobId(999)
    ));
    // Creating an already-existing job returns Conflict.
    assert!(matches!(
        reopened.create_job(j1).await,
        Err(StorageError::Conflict { job_id, version: 0 }) if job_id == j1
    ));

    reopened.close().await;
}

#[tokio::test]
async fn rejected_events_and_out_of_range_ids_add_no_rows() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orbit.db");

    let store = EventStore::open(&db_path).await.unwrap();
    let too_big = i64::MAX as u64 + 1;

    // Out-of-range job_id rejected without wrapping.
    assert!(matches!(
        store.create_job(JobId(too_big)).await,
        Err(StorageError::IdOutOfRange { kind: "job_id", value }) if value == too_big
    ));
    assert!(matches!(
        store.load(JobId(too_big)).await,
        Err(StorageError::IdOutOfRange { kind: "job_id", value }) if value == too_big
    ));

    let mut handle = store.create_job(JobId(1)).await.unwrap();

    // Invalid state transition rejected.
    assert!(matches!(
        handle.apply(Event::JobReady).await,
        Err(StorageError::Core(orbit_core::Error::NoTasks))
    ));
    // Out-of-range task_id rejected.
    assert!(matches!(
        handle
            .apply(Event::AddTask {
                task_id: TaskId(too_big),
                deps: vec![],
            })
            .await,
        Err(StorageError::IdOutOfRange { kind: "task_id", value }) if value == too_big
    ));

    // Add valid task 1.
    handle
        .apply(Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        })
        .await
        .unwrap();

    // Out-of-range dep_id rejected.
    assert!(matches!(
        handle
            .apply(Event::AddTask {
                task_id: TaskId(2),
                deps: vec![TaskId(too_big)],
            })
            .await,
        Err(StorageError::IdOutOfRange { kind: "dep_id", value }) if value == too_big
    ));

    handle.apply(Event::JobReady).await.unwrap();
    handle.apply(Event::JobStart).await.unwrap();

    // Out-of-range attempt_id rejected.
    assert!(matches!(
        handle
            .apply(Event::LeaseAttempt {
                task_id: TaskId(1),
                attempt_id: AttemptId(u64::MAX),
            })
            .await,
        Err(StorageError::IdOutOfRange { kind: "attempt_id", value }) if value == u64::MAX
    ));

    // Memory unchanged and DB has exactly 3 rows (AddTask, JobReady, JobStart).
    assert_eq!(handle.state().version(), 3);
    assert_eq!(handle.state().job(), JobState::Running);

    drop(handle);
    store.close().await;

    let raw = SqlitePoolOptions::new()
        .connect_with(SqliteConnectOptions::new().filename(&db_path))
        .await
        .unwrap();
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM events WHERE job_id = 1")
        .fetch_one(&raw)
        .await
        .unwrap();
    assert_eq!(count.0, 3);
    let head: (i64,) = sqlx::query_as("SELECT head_version FROM jobs WHERE job_id = 1")
        .fetch_one(&raw)
        .await
        .unwrap();
    assert_eq!(head.0, 3);
    raw.close().await;
}

#[tokio::test]
async fn two_handles_conflict_and_reload() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orbit.db");

    let store_a = EventStore::open(&db_path).await.unwrap();
    let store_b = EventStore::open(&db_path).await.unwrap();

    let mut handle_a = store_a.create_job(JobId(7)).await.unwrap();
    handle_a
        .apply(Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        })
        .await
        .unwrap();

    let mut handle_b = store_b.open_job(JobId(7)).await.unwrap();
    assert_eq!(handle_a.state(), handle_b.state());

    // Handle A advances to version 2.
    handle_a.apply(Event::JobReady).await.unwrap();
    assert_eq!(handle_a.state().version(), 2);

    // Handle B is stale at version 1 and must receive Conflict.
    let before_b = handle_b.state().clone();
    assert!(matches!(
        handle_b.apply(Event::JobCancel).await,
        Err(StorageError::Conflict {
            job_id,
            version: 2,
        }) if job_id == JobId(7)
    ));
    assert_eq!(handle_b.state(), &before_b);
    assert!(!handle_b.needs_reload());

    // Reload brings B up to A's committed state cleanly.
    handle_b.reload().await.unwrap();
    assert_eq!(handle_b.state(), handle_a.state());
    assert_eq!(handle_b.state().job(), JobState::Ready);

    // Now B can continue advancing.
    handle_b.apply(Event::JobStart).await.unwrap();
    assert_eq!(handle_b.state().version(), 3);
    assert_eq!(store_a.load(JobId(7)).await.unwrap(), *handle_b.state());

    drop(handle_a);
    drop(handle_b);
    store_a.close().await;
    store_b.close().await;
}

#[tokio::test]
async fn damaged_data_refuses_to_load() {
    let cases = [
        "deleted_middle",
        "deleted_first",
        "deleted_tail",
        "unknown_format",
        "bad_json",
        "replay_error",
    ];

    for case in cases {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join(format!("{case}.db"));
        let store = EventStore::open(&db_path).await.unwrap();
        let mut handle = store.create_job(JobId(1)).await.unwrap();
        handle
            .apply(Event::AddTask {
                task_id: TaskId(1),
                deps: vec![],
            })
            .await
            .unwrap();
        handle.apply(Event::JobReady).await.unwrap();
        handle.apply(Event::JobStart).await.unwrap();
        drop(handle);
        store.close().await;

        let raw = SqlitePoolOptions::new()
            .connect_with(SqliteConnectOptions::new().filename(&db_path))
            .await
            .unwrap();

        match case {
            "deleted_middle" => {
                sqlx::query("DELETE FROM events WHERE job_id = 1 AND version = 2")
                    .execute(&raw)
                    .await
                    .unwrap();
            }
            "deleted_first" => {
                sqlx::query("DELETE FROM events WHERE job_id = 1 AND version = 1")
                    .execute(&raw)
                    .await
                    .unwrap();
            }
            "deleted_tail" => {
                sqlx::query("DELETE FROM events WHERE job_id = 1 AND version = 3")
                    .execute(&raw)
                    .await
                    .unwrap();
            }
            "unknown_format" => {
                sqlx::query("UPDATE events SET format = ?1 WHERE job_id = 1 AND version = 2")
                    .bind(EVENT_FORMAT_VERSION + 1)
                    .execute(&raw)
                    .await
                    .unwrap();
            }
            "bad_json" => {
                sqlx::query(
                    "UPDATE events SET event = '{not json' WHERE job_id = 1 AND version = 2",
                )
                .execute(&raw)
                .await
                .unwrap();
            }
            "replay_error" => {
                let illegal = serde_json::to_string(&Event::JobSucceed).unwrap();
                sqlx::query("UPDATE events SET event = ?1 WHERE job_id = 1 AND version = 2")
                    .bind(illegal)
                    .execute(&raw)
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        raw.close().await;

        let reopened = EventStore::open(&db_path).await.unwrap();
        let err = reopened
            .load(JobId(1))
            .await
            .expect_err("damaged DB must fail to load");
        match case {
            "deleted_middle" => assert!(matches!(
                err,
                StorageError::MissingVersion {
                    expected: 2,
                    actual: 3,
                    ..
                }
            )),
            "deleted_first" => assert!(matches!(
                err,
                StorageError::MissingVersion {
                    expected: 1,
                    actual: 2,
                    ..
                }
            )),
            "deleted_tail" => assert!(matches!(
                err,
                StorageError::HeadVersionMismatch {
                    expected: 3,
                    actual: 2,
                    ..
                }
            )),
            "unknown_format" => assert!(matches!(
                err,
                StorageError::UnsupportedFormat {
                    version: 2,
                    format: 2,
                    ..
                }
            )),
            "bad_json" => assert!(matches!(err, StorageError::BadJson { version: 2, .. })),
            "replay_error" => assert!(matches!(err, StorageError::Replay { version: 2, .. })),
            _ => unreachable!(),
        }
        reopened.close().await;
    }
}

fn valid_events_for_storage(
    state: &State,
    next_task: u64,
    next_attempt: u64,
    digest_byte: u8,
) -> Vec<Event> {
    let mut events = Vec::new();
    match state.job() {
        JobState::Draft => {
            if state.tasks().len() < 4 {
                if let Some(&first_dep) = state.tasks().keys().next() {
                    events.push(Event::AddTask {
                        task_id: TaskId(next_task),
                        deps: vec![first_dep],
                    });
                }
                events.push(Event::AddTask {
                    task_id: TaskId(next_task),
                    deps: vec![],
                });
            }
            if !state.tasks().is_empty() {
                events.push(Event::JobReady);
            }
        }
        JobState::Ready => {
            events.push(Event::JobStart);
            events.push(Event::JobSuspend);
            events.push(Event::JobCancel);
            events.push(Event::JobFail);
        }
        JobState::Running => {
            if state.all_tasks_committed() {
                events.push(Event::JobBeginAssembling);
            }
            if (digest_byte & 0x07) == 0 {
                events.push(Event::JobSuspend);
            }
            if (digest_byte & 0x0f) == 0 {
                events.push(Event::JobCancel);
            }
        }
        JobState::Suspended => {
            events.push(Event::JobResume);
            events.push(Event::JobCancel);
        }
        JobState::Assembling => {
            events.push(Event::JobSucceed);
            events.push(Event::JobCancel);
        }
        JobState::Cancelling => {
            events.push(Event::JobFinishCancel);
        }
        JobState::Succeeded | JobState::Cancelled | JobState::Failed => {}
    }

    for (&task_id, task) in state.tasks() {
        if state.job() == JobState::Running
            && matches!(task.state(), TaskState::Pending | TaskState::Active)
            && task.failure_count() < orbit_core::MAX_ATTEMPTS_PER_TASK
        {
            events.push(Event::LeaseAttempt {
                task_id,
                attempt_id: AttemptId(next_attempt),
            });
        }
    }

    for (&attempt_id, attempt) in state.attempts() {
        match attempt.state() {
            orbit_core::AttemptState::Leased => {
                events.push(Event::StartAttempt { attempt_id });
                events.push(Event::ExpireAttempt { attempt_id });
                events.push(Event::AbandonAttempt { attempt_id });
            }
            orbit_core::AttemptState::Running => {
                events.push(Event::UploadAttempt { attempt_id });
                events.push(Event::ExpireAttempt { attempt_id });
            }
            orbit_core::AttemptState::Uploaded => {
                events.push(Event::StartVerifyingAttempt { attempt_id });
            }
            orbit_core::AttemptState::Verifying => {
                if state.job() == JobState::Running {
                    events.push(Event::CommitAttempt {
                        attempt_id,
                        digest: digest(digest_byte),
                    });
                }
                events.push(Event::RejectAttempt { attempt_id });
            }
            orbit_core::AttemptState::Expired => {
                events.push(Event::UploadAttempt { attempt_id });
            }
            _ => {}
        }
    }
    events
}

#[test]
fn proptest_random_sequences_reload_identically() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let mut runner = TestRunner::new(Config {
        cases: 200,
        failure_persistence: None,
        ..Config::default()
    });

    runner
        .run(
            &prop::collection::vec((any::<u16>(), any::<u8>()), 5..30),
            |steps| {
                rt.block_on(async {
                    let dir = tempdir().unwrap();
                    let db_path = dir.path().join("prop.db");
                    let store = EventStore::open(&db_path).await.unwrap();
                    let mut handle = store.create_job(JobId(42)).await.unwrap();
                    let mut next_task = 1u64;
                    let mut next_attempt = 1u64;
                    let mut expected_events = BTreeMap::new();

                    for (selector, digest_byte) in steps {
                        let candidates = valid_events_for_storage(
                            handle.state(),
                            next_task,
                            next_attempt,
                            digest_byte,
                        );
                        if candidates.is_empty() {
                            break;
                        }
                        let event = candidates[usize::from(selector) % candidates.len()].clone();
                        match &event {
                            Event::AddTask { .. } => next_task += 1,
                            Event::LeaseAttempt { .. } => next_attempt += 1,
                            _ => {}
                        }
                        handle.apply(event.clone()).await.unwrap();
                        expected_events.insert(handle.state().version(), event);
                    }

                    let expected_state = handle.state().clone();
                    drop(handle);
                    store.close().await;

                    let reopened = EventStore::open(&db_path).await.unwrap();
                    let loaded = reopened.load(JobId(42)).await.unwrap();
                    assert_eq!(loaded, expected_state);
                    assert_eq!(loaded.version(), expected_events.len() as u64);
                    reopened.close().await;
                });
                Ok(())
            },
        )
        .unwrap();
}
