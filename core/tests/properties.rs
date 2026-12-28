use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use orbit_core::{
    AttemptId, AttemptState, CommittedResult, Error, Event, JobId, JobState, MAX_ATTEMPTS_PER_TASK,
    ResultDigest, State, TaskId, TaskState, apply,
};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestRunner};

#[derive(Default)]
struct Coverage {
    commits: AtomicUsize,
    late_uploads: AtomicUsize,
    late_commits: AtomicUsize,
    cancels: AtomicUsize,
    task_failures: AtomicUsize,
    job_succeeded: AtomicUsize,
    active_to_pending: AtomicUsize,
    invalid_rejected: AtomicUsize,
}

#[derive(Debug, Clone, Copy)]
struct StepChoice {
    selector: u16,
    digest_byte: u8,
    prefer_invalid: bool,
}

fn scenario_strategy() -> impl Strategy<Value = (bool, Vec<StepChoice>)> {
    (
        prop::bool::weighted(0.15),
        prop::collection::vec(
            (any::<u16>(), any::<u8>(), prop::bool::weighted(0.12)).prop_map(
                |(selector, digest_byte, prefer_invalid)| StepChoice {
                    selector,
                    digest_byte,
                    prefer_invalid,
                },
            ),
            12..80,
        ),
    )
}

fn valid_events(
    state: &State,
    next_task: u64,
    next_attempt: u64,
    digest_byte: u8,
    high_retry_mode: bool,
) -> Vec<Event> {
    let mut events = Vec::new();
    let job = state.job();

    if job == JobState::Draft {
        if state.tasks().len() < 4 {
            // Bias toward adding tasks with and without dependencies while in DRAFT.
            let mut root = Event::AddTask {
                task_id: TaskId(next_task),
                deps: vec![],
            };
            if !state.tasks().is_empty() {
                let first_dep = *state.tasks().keys().next().unwrap();
                events.push(Event::AddTask {
                    task_id: TaskId(next_task),
                    deps: vec![first_dep],
                });
            }
            events.push(root);
            // Make adding at least 1 task likely before moving READY.
            if state.tasks().is_empty() {
                root = Event::AddTask {
                    task_id: TaskId(next_task),
                    deps: vec![],
                };
                events.push(root);
            }
        }
        if !state.tasks().is_empty() {
            events.push(Event::JobReady);
        }
        if state.tasks().len() >= 2 {
            events.push(Event::JobCancel);
        }
    }

    if job == JobState::Ready {
        events.push(Event::JobStart);
        events.push(Event::JobStart);
        events.push(Event::JobStart);
        events.push(Event::JobSuspend);
        if (digest_byte & 0x03) == 0 {
            events.push(Event::JobCancel);
            events.push(Event::JobFail);
        }
    }

    if job == JobState::Running {
        if state.all_tasks_committed() {
            events.push(Event::JobBeginAssembling);
            events.push(Event::JobBeginAssembling);
            events.push(Event::JobBeginAssembling);
        }
        if !high_retry_mode {
            if (digest_byte & 0x03) == 0 {
                events.push(Event::JobSuspend);
            }
            if (digest_byte & 0x07) == 0 {
                events.push(Event::JobCancel);
                events.push(Event::JobFail);
            }
        }
    }

    if job == JobState::Suspended {
        events.push(Event::JobResume);
        events.push(Event::JobResume);
        events.push(Event::JobResume);
        if (digest_byte & 0x03) == 0 {
            events.push(Event::JobCancel);
        }
    }

    if job == JobState::Assembling {
        events.push(Event::JobSucceed);
        events.push(Event::JobSucceed);
        events.push(Event::JobSucceed);
        if (digest_byte & 0x03) == 0 {
            events.push(Event::JobSuspend);
            events.push(Event::JobCancel);
            events.push(Event::JobFail);
        }
    }

    if job == JobState::Cancelling {
        events.push(Event::JobFinishCancel);
        events.push(Event::JobFinishCancel);
    }

    for (&task_id, task) in state.tasks() {
        if job == JobState::Running
            && matches!(task.state(), TaskState::Pending | TaskState::Active)
        {
            if task.failure_count() < MAX_ATTEMPTS_PER_TASK {
                events.push(Event::LeaseAttempt {
                    task_id,
                    attempt_id: AttemptId(next_attempt),
                });
                if high_retry_mode {
                    // Only lease aggressively when no live attempt is active so we hit 10 failures cleanly.
                    if !state.has_live_attempt(task_id) {
                        for _ in 0..3 {
                            events.push(Event::LeaseAttempt {
                                task_id,
                                attempt_id: AttemptId(next_attempt),
                            });
                        }
                    }
                } else if !(task.state() == TaskState::Pending && state.has_open_attempt(task_id)) {
                    // Avoid always re-leasing immediately over a pending late upload.
                    events.push(Event::LeaseAttempt {
                        task_id,
                        attempt_id: AttemptId(next_attempt),
                    });
                }
            } else if !state.has_live_attempt(task_id) {
                for _ in 0..5 {
                    events.push(Event::FailTask { task_id });
                }
            }
        }
    }

    for (&attempt_id, attempt) in state.attempts() {
        match attempt.state() {
            AttemptState::Leased => {
                if high_retry_mode {
                    events.push(Event::ExpireAttempt { attempt_id });
                    events.push(Event::ExpireAttempt { attempt_id });
                    events.push(Event::AbandonAttempt { attempt_id });
                } else {
                    events.push(Event::StartAttempt { attempt_id });
                    events.push(Event::ExpireAttempt { attempt_id });
                    events.push(Event::ExpireAttempt { attempt_id });
                    events.push(Event::AbandonAttempt { attempt_id });
                }
            }
            AttemptState::Running => {
                events.push(Event::UploadAttempt { attempt_id });
                events.push(Event::ExpireAttempt { attempt_id });
                events.push(Event::ExpireAttempt { attempt_id });
                events.push(Event::AbandonAttempt { attempt_id });
            }
            AttemptState::Uploaded => {
                events.push(Event::StartVerifyingAttempt { attempt_id });
                events.push(Event::StartVerifyingAttempt { attempt_id });
                events.push(Event::StartVerifyingAttempt { attempt_id });
                events.push(Event::AbandonAttempt { attempt_id });
            }
            AttemptState::Verifying => {
                if job == JobState::Running && !high_retry_mode {
                    for _ in 0..4 {
                        events.push(Event::CommitAttempt {
                            attempt_id,
                            digest: ResultDigest([digest_byte; 32]),
                        });
                    }
                }
                events.push(Event::RejectAttempt { attempt_id });
                events.push(Event::AbandonAttempt { attempt_id });
            }
            AttemptState::Expired => {
                if !high_retry_mode {
                    // Strongly weight late uploads so late results definitely happen.
                    for _ in 0..4 {
                        events.push(Event::UploadAttempt { attempt_id });
                    }
                    events.push(Event::AbandonAttempt { attempt_id });
                }
            }
            AttemptState::Accepted
            | AttemptState::Rejected
            | AttemptState::Superseded
            | AttemptState::Abandoned => {}
        }
    }

    events
}

fn adversarial_events(
    state: &State,
    next_task: u64,
    next_attempt: u64,
    digest_byte: u8,
) -> Vec<Event> {
    let mut events = vec![
        Event::AddTask {
            task_id: TaskId(next_task),
            deps: vec![TaskId(999)],
        },
        Event::JobReady,
        Event::JobBeginAssembling,
        Event::JobSucceed,
        Event::JobStart,
        Event::JobResume,
        Event::JobFinishCancel,
        Event::FailTask { task_id: TaskId(1) },
        Event::LeaseAttempt {
            task_id: TaskId(1),
            attempt_id: AttemptId(next_attempt),
        },
    ];

    for &attempt_id in state.attempts().keys() {
        events.push(Event::CommitAttempt {
            attempt_id,
            digest: ResultDigest([digest_byte; 32]),
        });
        events.push(Event::UploadAttempt { attempt_id });
        events.push(Event::RejectAttempt { attempt_id });
    }

    events
}

#[derive(Default)]
struct History {
    committed_results: BTreeMap<TaskId, CommittedResult>,
    terminal_job: Option<JobState>,
    terminal_tasks: BTreeMap<TaskId, TaskState>,
    terminal_attempts: BTreeMap<AttemptId, AttemptState>,
    rejected_attempts: BTreeSet<AttemptId>,
    abandoned_attempts: BTreeSet<AttemptId>,
    attempts_at_failure_limit: BTreeMap<TaskId, u32>,
    saw_cancel: bool,
    commits_at_cancel: Option<usize>,
}

fn check_invariants(state: &State, history: &mut History) {
    // 1. Job end states never change.
    if let Some(prev) = history.terminal_job {
        assert_eq!(state.job(), prev, "terminal job state changed");
    } else if state.job().is_terminal() {
        history.terminal_job = Some(state.job());
    }

    // Track cancel.
    if matches!(state.job(), JobState::Cancelling | JobState::Cancelled) {
        history.saw_cancel = true;
        if history.commits_at_cancel.is_none() {
            history.commits_at_cancel = Some(history.committed_results.len());
        }
    }

    // 2. Check all tasks.
    let mut current_commits = 0usize;
    for (&task_id, task) in state.tasks() {
        if let Some(&prev) = history.terminal_tasks.get(&task_id) {
            assert_eq!(task.state(), prev, "terminal task state changed");
        } else if task.state().is_terminal() {
            history.terminal_tasks.insert(task_id, task.state());
        }

        // Committed result never changes.
        if let Some(&expected) = history.committed_results.get(&task_id) {
            assert_eq!(task.state(), TaskState::Committed);
            assert_eq!(
                task.committed().copied(),
                Some(expected),
                "committed result mutated for task {}",
                task_id.0
            );
        } else if let Some(&result) = task.committed() {
            assert_eq!(task.state(), TaskState::Committed);
            history.committed_results.insert(task_id, result);
        }

        if task.state() == TaskState::Committed {
            current_commits += 1;
            let result = task.committed().expect("committed task must have result");
            let accepted_ids: Vec<AttemptId> = state
                .attempts()
                .iter()
                .filter(|(_, a)| a.task_id() == task_id && a.state() == AttemptState::Accepted)
                .map(|(&id, _)| id)
                .collect();
            assert_eq!(
                accepted_ids,
                vec![result.attempt_id()],
                "task {} must have exactly one ACCEPTED attempt matching its committed result",
                task_id.0
            );
        } else {
            let accepted_count = state
                .attempts()
                .values()
                .filter(|a| a.task_id() == task_id && a.state() == AttemptState::Accepted)
                .count();
            assert_eq!(
                accepted_count, 0,
                "uncommitted task {} must have no ACCEPTED attempt",
                task_id.0
            );
        }

        // Every ACTIVE task must have at least one live attempt.
        if task.state() == TaskState::Active {
            assert!(
                state.has_live_attempt(task_id),
                "ACTIVE task {} has no live attempt",
                task_id.0
            );
        }
    }

    // 3. Nothing commits after a cancel.
    if history.saw_cancel {
        assert_eq!(
            Some(current_commits),
            history.commits_at_cancel,
            "a task committed after cancel"
        );
    }

    // 4. Attempt end states never change, and REJECTED/ABANDONED never commit.
    for (&attempt_id, attempt) in state.attempts() {
        if let Some(&prev) = history.terminal_attempts.get(&attempt_id) {
            assert_eq!(attempt.state(), prev, "terminal attempt state changed");
        } else if attempt.state().is_terminal() {
            history
                .terminal_attempts
                .insert(attempt_id, attempt.state());
        }

        if attempt.state() == AttemptState::Rejected {
            history.rejected_attempts.insert(attempt_id);
        }
        if attempt.state() == AttemptState::Abandoned {
            history.abandoned_attempts.insert(attempt_id);
        }

        if attempt.state() == AttemptState::Accepted {
            assert!(
                !history.rejected_attempts.contains(&attempt_id),
                "REJECTED attempt {} later committed",
                attempt_id.0
            );
            assert!(
                !history.abandoned_attempts.contains(&attempt_id),
                "ABANDONED attempt {} later committed",
                attempt_id.0
            );
        }
    }

    // 5. A SUCCEEDED job has all tasks COMMITTED.
    if state.job() == JobState::Succeeded {
        assert!(
            state.all_tasks_committed(),
            "SUCCEEDED job has uncommitted tasks"
        );
    }

    // 6. A finished job has no open attempts.
    if state.job().is_terminal() {
        assert!(
            state.attempts().values().all(|a| !a.state().is_open()),
            "finished job {} has open attempts",
            state.job()
        );
    }

    // 7. A RUNNING job never has a CANCELLED or FAILED task.
    if state.job() == JobState::Running {
        for (&task_id, task) in state.tasks() {
            assert!(
                !matches!(task.state(), TaskState::Cancelled | TaskState::Failed),
                "RUNNING job has task {} in state {}",
                task_id.0,
                task.state()
            );
        }
    }

    // 8. Every BLOCKED task still has at least one uncommitted dependency
    //    (commit unblocks ready dependents in the same change).
    for (&task_id, task) in state.tasks() {
        if task.state() == TaskState::Blocked {
            assert!(
                task.deps().iter().any(|dep_id| {
                    state
                        .task(*dep_id)
                        .is_none_or(|dep| dep.state() != TaskState::Committed)
                }),
                "BLOCKED task {} has all dependencies COMMITTED",
                task_id.0
            );
        }
    }

    // 9. Failure counts match distinct attempts counted once for REJECTED/EXPIRED.
    //    Once a task reaches MAX_ATTEMPTS_PER_TASK failures, no new attempt is ever
    //    leased on it (already-leased live attempts may still expire or be rejected).
    for (&task_id, task) in state.tasks() {
        let distinct_failures = state
            .attempts()
            .values()
            .filter(|a| a.task_id() == task_id && a.counted_as_failure())
            .count() as u32;
        assert_eq!(
            task.failure_count(),
            distinct_failures,
            "task {} failure_count mismatch",
            task_id.0
        );
        if let Some(&leased_at_limit) = history.attempts_at_failure_limit.get(&task_id) {
            assert_eq!(
                task.attempt_count(),
                leased_at_limit,
                "task {} leased a new attempt after reaching {MAX_ATTEMPTS_PER_TASK} failures",
                task_id.0
            );
        } else if task.failure_count() >= MAX_ATTEMPTS_PER_TASK {
            history
                .attempts_at_failure_limit
                .insert(task_id, task.attempt_count());
        }
    }
    for (&attempt_id, attempt) in state.attempts() {
        if matches!(
            attempt.state(),
            AttemptState::Expired | AttemptState::Rejected
        ) {
            assert!(
                attempt.counted_as_failure(),
                "attempt {} in {} must be counted as a failure",
                attempt_id.0,
                attempt.state()
            );
        }
    }
}

#[test]
fn proptest_state_invariants_and_reachability() {
    let coverage = Coverage::default();
    let mut runner = TestRunner::new(Config {
        cases: 10_000,
        failure_persistence: None,
        ..Config::default()
    });

    runner
        .run(&scenario_strategy(), |(high_retry_mode, steps)| {
            let mut state = State::new(JobId(1));
            let mut next_task = 1u64;
            let mut next_attempt = 1u64;

            let mut history = History::default();

            for choice in steps {
                let candidates = if choice.prefer_invalid {
                    adversarial_events(&state, next_task, next_attempt, choice.digest_byte)
                } else {
                    let valid = valid_events(
                        &state,
                        next_task,
                        next_attempt,
                        choice.digest_byte,
                        high_retry_mode,
                    );
                    if valid.is_empty() {
                        adversarial_events(&state, next_task, next_attempt, choice.digest_byte)
                    } else {
                        valid
                    }
                };

                let event = candidates[usize::from(choice.selector) % candidates.len()].clone();
                let before = state.clone();

                let is_late_upload = matches!(event, Event::UploadAttempt { attempt_id } if before.attempt(attempt_id).is_some_and(|a| a.state() == AttemptState::Expired));
                let is_late_commit = matches!(event, Event::CommitAttempt { attempt_id, .. } if before.attempt(attempt_id).and_then(|a| before.task(a.task_id())).is_some_and(|t| t.state() == TaskState::Pending));

                match apply(&state, event.clone()) {
                    Ok(changes) => {
                        match event {
                            Event::AddTask { .. } => next_task += 1,
                            Event::LeaseAttempt { .. } => next_attempt += 1,
                            Event::CommitAttempt { .. } => {
                                coverage.commits.fetch_add(1, Ordering::Relaxed);
                                if is_late_commit {
                                    coverage.late_commits.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Event::JobCancel => {
                                coverage.cancels.fetch_add(1, Ordering::Relaxed);
                            }
                            Event::FailTask { .. } => {
                                coverage.task_failures.fetch_add(1, Ordering::Relaxed);
                            }
                            Event::JobSucceed => {
                                coverage.job_succeeded.fetch_add(1, Ordering::Relaxed);
                            }
                            _ => {}
                        }
                        if is_late_upload {
                            coverage.late_uploads.fetch_add(1, Ordering::Relaxed);
                        }
                        if changes.entries().iter().any(|change| {
                            matches!(
                                change,
                                orbit_core::Change::TaskTransition {
                                    from: TaskState::Active,
                                    to: TaskState::Pending,
                                    ..
                                }
                            )
                        }) {
                            coverage.active_to_pending.fetch_add(1, Ordering::Relaxed);
                        }

                        let expected_version = before.version();
                        changes.apply_to(&mut state).expect("valid changes must apply");
                        assert_eq!(state.version(), expected_version + 1);

                        // Repeated apply must fail without changing state.
                        let after = state.clone();
                        assert_eq!(
                            changes.apply_to(&mut state),
                            Err(Error::VersionMismatch {
                                expected: expected_version,
                                actual: expected_version + 1,
                            })
                        );
                        assert_eq!(state, after);
                    }
                    Err(_) => {
                        coverage.invalid_rejected.fetch_add(1, Ordering::Relaxed);
                        assert_eq!(state, before, "failed apply must not change state");
                    }
                }

                check_invariants(&state, &mut history);
            }

            Ok(())
        })
        .expect("proptest failed");

    let commits = coverage.commits.load(Ordering::Relaxed);
    let late_uploads = coverage.late_uploads.load(Ordering::Relaxed);
    let late_commits = coverage.late_commits.load(Ordering::Relaxed);
    let cancels = coverage.cancels.load(Ordering::Relaxed);
    let task_failures = coverage.task_failures.load(Ordering::Relaxed);
    let job_succeeded = coverage.job_succeeded.load(Ordering::Relaxed);
    let active_to_pending = coverage.active_to_pending.load(Ordering::Relaxed);
    let invalid_rejected = coverage.invalid_rejected.load(Ordering::Relaxed);

    println!(
        "proptest coverage: commits={commits}, late_uploads={late_uploads}, late_commits={late_commits}, cancels={cancels}, task_failures={task_failures}, job_succeeded={job_succeeded}, active_to_pending={active_to_pending}, invalid_rejected={invalid_rejected}"
    );

    assert!(commits > 0, "expected proptest to execute commits");
    assert!(
        late_uploads > 0,
        "expected proptest to execute late uploads (EXPIRED -> UPLOADED)"
    );
    assert!(
        late_commits > 0,
        "expected proptest to execute late commits (PENDING -> COMMITTED)"
    );
    assert!(cancels > 0, "expected proptest to execute cancels");
    assert!(
        task_failures >= 100,
        "expected proptest to execute at least 100 task failures, got {task_failures}"
    );
    assert!(
        active_to_pending > 0,
        "expected proptest to execute ACTIVE -> PENDING"
    );
    assert!(
        invalid_rejected > 0,
        "expected proptest to reject invalid events"
    );
}
