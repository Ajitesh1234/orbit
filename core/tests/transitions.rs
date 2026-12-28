use orbit_core::{
    AttemptId, AttemptState, Change, Error, Event, JobId, JobState, MAX_ATTEMPTS_PER_TASK,
    ResultDigest, State, TaskId, TaskState, apply,
};

fn step(state: &mut State, event: Event) -> Vec<Change> {
    let before = state.clone();
    let changes = apply(state, event).expect("event should succeed");
    assert_eq!(changes.expected_version(), before.version());
    assert_eq!(changes.next_version(), before.version() + 1);
    changes.apply_to(state).expect("apply_to should succeed");
    assert_eq!(state.version(), before.version() + 1);
    changes.entries().to_vec()
}

fn expect_err(state: &State, event: Event) -> Error {
    let snapshot = state.clone();
    let err = apply(state, event).expect_err("event should fail");
    assert_eq!(*state, snapshot, "failed event must not change state");
    err
}

fn digest(byte: u8) -> ResultDigest {
    ResultDigest([byte; 32])
}

#[test]
fn job_state_transition_matrix() {
    use JobState::*;
    let expected_allowed = |from, to| {
        matches!(
            (from, to),
            (Draft, Ready | Cancelling)
                | (Ready, Running | Cancelling | Suspended | Failed)
                | (Running, Assembling | Cancelling | Suspended | Failed)
                | (Assembling, Succeeded | Cancelling | Suspended | Failed)
                | (Suspended, Running | Cancelling)
                | (Cancelling, Cancelled)
        )
    };

    for from in JobState::ALL {
        for to in JobState::ALL {
            assert_eq!(
                from.can_transition_to(to),
                expected_allowed(from, to),
                "JobState {from} -> {to}"
            );
            if from.is_terminal() {
                assert!(
                    !from.can_transition_to(to),
                    "terminal job state {from} must not transition to {to}"
                );
            }
        }
    }
}

#[test]
fn task_state_transition_matrix() {
    use TaskState::*;
    let expected_allowed = |from, to| {
        matches!(
            (from, to),
            (Blocked, Pending | Cancelled)
                | (Pending, Active | Committed | Cancelled | Failed)
                | (Active, Committed | Pending | Cancelled | Failed)
        )
    };

    for from in TaskState::ALL {
        for to in TaskState::ALL {
            assert_eq!(
                from.can_transition_to(to),
                expected_allowed(from, to),
                "TaskState {from} -> {to}"
            );
            if from.is_terminal() {
                assert!(
                    !from.can_transition_to(to),
                    "terminal task state {from} must not transition to {to}"
                );
            }
        }
    }
}

#[test]
fn attempt_state_transition_matrix() {
    use AttemptState::*;
    let expected_allowed = |from, to| {
        matches!(
            (from, to),
            (Leased, Running | Expired | Superseded | Abandoned)
                | (Running, Uploaded | Expired | Superseded | Abandoned)
                | (Uploaded, Verifying | Superseded | Abandoned)
                | (Verifying, Accepted | Rejected | Superseded | Abandoned)
                | (Expired, Uploaded | Superseded | Abandoned)
        )
    };

    for from in AttemptState::ALL {
        for to in AttemptState::ALL {
            assert_eq!(
                from.can_transition_to(to),
                expected_allowed(from, to),
                "AttemptState {from} -> {to}"
            );
            if from.is_terminal() {
                assert!(
                    !from.can_transition_to(to),
                    "terminal attempt state {from} must not transition to {to}"
                );
            }
        }
    }
}

#[test]
fn happy_path_with_dependencies_and_assembly() {
    let mut state = State::new(JobId(1));
    let t1 = TaskId(1);
    let t2 = TaskId(2);
    let t3 = TaskId(3);
    let a1 = AttemptId(1);
    let a2 = AttemptId(2);
    let a3 = AttemptId(3);

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    step(
        &mut state,
        Event::AddTask {
            task_id: t2,
            deps: vec![t1, t1], // duplicate dep is deduplicated
        },
    );
    step(
        &mut state,
        Event::AddTask {
            task_id: t3,
            deps: vec![t1, t2],
        },
    );
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Pending);
    assert_eq!(state.task(t2).unwrap().state(), TaskState::Blocked);
    assert_eq!(state.task(t3).unwrap().state(), TaskState::Blocked);
    assert_eq!(state.task(t2).unwrap().deps().len(), 1);
    assert_eq!(state.task(t3).unwrap().deps().len(), 2);

    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);

    // Cannot assemble while tasks are uncommitted.
    assert_eq!(
        expect_err(&state, Event::JobBeginAssembling),
        Error::TasksNotCommitted
    );

    // Cannot lease a BLOCKED task.
    assert!(matches!(
        expect_err(
            &state,
            Event::LeaseAttempt {
                task_id: t2,
                attempt_id: a2
            }
        ),
        Error::TaskCannotAcceptAttempt {
            task_id,
            actual: TaskState::Blocked
        } if task_id == t2
    ));

    // Complete t1: unblocks t2 in the same change, while t3 stays BLOCKED on t2.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a1,
        },
    );
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Active);
    step(&mut state, Event::StartAttempt { attempt_id: a1 });
    step(&mut state, Event::UploadAttempt { attempt_id: a1 });
    step(&mut state, Event::StartVerifyingAttempt { attempt_id: a1 });
    let commit_t1 = step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: a1,
            digest: digest(0x11),
        },
    );
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Committed);
    assert_eq!(
        state.task(t1).unwrap().committed().unwrap().digest(),
        digest(0x11)
    );
    assert!(commit_t1.contains(&Change::TaskTransition {
        task_id: t2,
        from: TaskState::Blocked,
        to: TaskState::Pending,
    }));
    assert_eq!(state.task(t2).unwrap().state(), TaskState::Pending);
    assert_eq!(state.task(t3).unwrap().state(), TaskState::Blocked);

    // Still cannot assemble until t2 and t3 are also COMMITTED.
    assert_eq!(
        expect_err(&state, Event::JobBeginAssembling),
        Error::TasksNotCommitted
    );

    // Commit t2: unblocks t3 in the same change.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t2,
            attempt_id: a2,
        },
    );
    step(&mut state, Event::StartAttempt { attempt_id: a2 });
    step(&mut state, Event::UploadAttempt { attempt_id: a2 });
    step(&mut state, Event::StartVerifyingAttempt { attempt_id: a2 });
    let commit_t2 = step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: a2,
            digest: digest(0x22),
        },
    );
    assert!(commit_t2.contains(&Change::TaskTransition {
        task_id: t3,
        from: TaskState::Blocked,
        to: TaskState::Pending,
    }));
    assert_eq!(state.task(t3).unwrap().state(), TaskState::Pending);

    // Commit t3.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t3,
            attempt_id: a3,
        },
    );
    step(&mut state, Event::StartAttempt { attempt_id: a3 });
    step(&mut state, Event::UploadAttempt { attempt_id: a3 });
    step(&mut state, Event::StartVerifyingAttempt { attempt_id: a3 });
    step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: a3,
            digest: digest(0x33),
        },
    );

    step(&mut state, Event::JobBeginAssembling);
    step(&mut state, Event::JobSucceed);
    assert_eq!(state.job(), JobState::Succeeded);
    assert!(state.all_tasks_committed());

    // End state rejects every further job event.
    for ev in [
        Event::JobReady,
        Event::JobStart,
        Event::JobBeginAssembling,
        Event::JobSucceed,
        Event::JobSuspend,
        Event::JobResume,
        Event::JobCancel,
        Event::JobFinishCancel,
        Event::JobFail,
    ] {
        assert!(matches!(
            expect_err(&state, ev),
            Error::InvalidJobTransition {
                from: JobState::Succeeded,
                ..
            }
        ));
    }
}

#[test]
fn add_task_only_in_draft_and_validates_deps() {
    let mut state = State::new(JobId(2));
    let t1 = TaskId(1);
    let t2 = TaskId(2);

    // Missing self-dependency.
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t1,
                deps: vec![t1],
            }
        ),
        Error::DependencyNotFound {
            task_id: t1,
            dep_id: t1
        }
    );

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    // Duplicate task ID.
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t1,
                deps: vec![],
            }
        ),
        Error::TaskAlreadyExists { task_id: t1 }
    );
    // Unknown dependency.
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![TaskId(99)],
            }
        ),
        Error::DependencyNotFound {
            task_id: t2,
            dep_id: TaskId(99)
        }
    );

    // Not allowed in READY, RUNNING, SUSPENDED, ASSEMBLING, CANCELLING, CANCELLED.
    step(&mut state, Event::JobReady);
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![],
            }
        ),
        Error::JobNotDraft {
            actual: JobState::Ready
        }
    );
    step(&mut state, Event::JobStart);
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![],
            }
        ),
        Error::JobNotDraft {
            actual: JobState::Running
        }
    );
    step(&mut state, Event::JobSuspend);
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![],
            }
        ),
        Error::JobNotDraft {
            actual: JobState::Suspended
        }
    );
    step(&mut state, Event::JobCancel);
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![],
            }
        ),
        Error::JobNotDraft {
            actual: JobState::Cancelling
        }
    );
    step(&mut state, Event::JobFinishCancel);
    assert_eq!(
        expect_err(
            &state,
            Event::AddTask {
                task_id: t2,
                deps: vec![],
            }
        ),
        Error::JobNotDraft {
            actual: JobState::Cancelled
        }
    );
}

#[test]
fn job_start_only_from_ready_and_job_resume_only_from_suspended() {
    let mut state = State::new(JobId(30));

    // In DRAFT, neither JobStart nor JobResume is allowed.
    assert_eq!(
        expect_err(&state, Event::JobStart),
        Error::InvalidJobTransition {
            from: JobState::Draft,
            to: JobState::Running,
        }
    );
    assert_eq!(
        expect_err(&state, Event::JobResume),
        Error::InvalidJobTransition {
            from: JobState::Draft,
            to: JobState::Running,
        }
    );

    step(
        &mut state,
        Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        },
    );
    step(&mut state, Event::JobReady);

    // In READY, JobResume must fail; only JobStart succeeds.
    assert_eq!(
        expect_err(&state, Event::JobResume),
        Error::InvalidJobTransition {
            from: JobState::Ready,
            to: JobState::Running,
        }
    );
    step(&mut state, Event::JobStart);
    assert_eq!(state.job(), JobState::Running);

    // In RUNNING, neither JobStart nor JobResume is allowed.
    assert_eq!(
        expect_err(&state, Event::JobStart),
        Error::InvalidJobTransition {
            from: JobState::Running,
            to: JobState::Running,
        }
    );
    assert_eq!(
        expect_err(&state, Event::JobResume),
        Error::InvalidJobTransition {
            from: JobState::Running,
            to: JobState::Running,
        }
    );

    // In SUSPENDED, JobStart must fail; only JobResume succeeds.
    step(&mut state, Event::JobSuspend);
    assert_eq!(
        expect_err(&state, Event::JobStart),
        Error::InvalidJobTransition {
            from: JobState::Suspended,
            to: JobState::Running,
        }
    );
    step(&mut state, Event::JobResume);
    assert_eq!(state.job(), JobState::Running);
}

#[test]
fn lease_only_while_job_running() {
    let mut state = State::new(JobId(3));
    let t1 = TaskId(1);
    let a1 = AttemptId(1);

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    assert_eq!(
        expect_err(
            &state,
            Event::LeaseAttempt {
                task_id: t1,
                attempt_id: a1
            }
        ),
        Error::JobNotRunning {
            actual: JobState::Draft
        }
    );
    step(&mut state, Event::JobReady);
    assert_eq!(
        expect_err(
            &state,
            Event::LeaseAttempt {
                task_id: t1,
                attempt_id: a1
            }
        ),
        Error::JobNotRunning {
            actual: JobState::Ready
        }
    );
    step(&mut state, Event::JobSuspend);
    assert_eq!(
        expect_err(
            &state,
            Event::LeaseAttempt {
                task_id: t1,
                attempt_id: a1
            }
        ),
        Error::JobNotRunning {
            actual: JobState::Suspended
        }
    );
    step(&mut state, Event::JobResume);
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a1,
        },
    );
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Active);
    assert_eq!(state.attempt(a1).unwrap().state(), AttemptState::Leased);
}

#[test]
fn last_live_attempt_moves_active_to_pending_and_late_result_commits() {
    let mut state = State::new(JobId(4));
    let t1 = TaskId(1);
    let a1 = AttemptId(1);
    let a2 = AttemptId(2);
    let a3 = AttemptId(3);

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);

    // Lease a1 and a2; expiring a1 keeps task ACTIVE because a2 is still live.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a1,
        },
    );
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a2,
        },
    );
    let changes = step(&mut state, Event::ExpireAttempt { attempt_id: a1 });
    assert_eq!(changes.len(), 1);
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Active);

    // Abandoning a2 (the last live attempt) moves ACTIVE -> PENDING in the same change.
    let changes = step(&mut state, Event::AbandonAttempt { attempt_id: a2 });
    assert!(changes.contains(&Change::TaskTransition {
        task_id: t1,
        from: TaskState::Active,
        to: TaskState::Pending,
    }));
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Pending);

    // Also verify RejectAttempt triggers ACTIVE -> PENDING.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a3,
        },
    );
    step(&mut state, Event::StartAttempt { attempt_id: a3 });
    step(&mut state, Event::UploadAttempt { attempt_id: a3 });
    step(&mut state, Event::StartVerifyingAttempt { attempt_id: a3 });
    let changes = step(&mut state, Event::RejectAttempt { attempt_id: a3 });
    assert!(changes.contains(&Change::TaskTransition {
        task_id: t1,
        from: TaskState::Active,
        to: TaskState::Pending,
    }));

    // Expired attempt a1 uploads late and commits while task is PENDING.
    step(&mut state, Event::UploadAttempt { attempt_id: a1 });
    step(&mut state, Event::StartVerifyingAttempt { attempt_id: a1 });
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Pending);
    let changes = step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: a1,
            digest: digest(0xAB),
        },
    );
    assert!(changes.contains(&Change::TaskCommitted {
        task_id: t1,
        from: TaskState::Pending,
        attempt_id: a1,
        digest: digest(0xAB),
    }));
    assert_eq!(state.attempt(a1).unwrap().state(), AttemptState::Accepted);
    assert_eq!(state.attempt(a2).unwrap().state(), AttemptState::Abandoned);
    assert_eq!(state.attempt(a3).unwrap().state(), AttemptState::Rejected);
}

#[test]
fn commit_supersedes_all_other_open_attempts_and_prevents_recommit() {
    let mut state = State::new(JobId(5));
    let t1 = TaskId(1);

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);

    let winner = AttemptId(1);
    let leased = AttemptId(2);
    let running = AttemptId(3);
    let uploaded = AttemptId(4);
    let verifying = AttemptId(5);
    let expired = AttemptId(6);
    let rejected = AttemptId(7);
    let abandoned = AttemptId(8);

    for id in [
        winner, leased, running, uploaded, verifying, expired, rejected, abandoned,
    ] {
        step(
            &mut state,
            Event::LeaseAttempt {
                task_id: t1,
                attempt_id: id,
            },
        );
    }

    // Move each attempt to its target state.
    step(&mut state, Event::StartAttempt { attempt_id: winner });
    step(&mut state, Event::UploadAttempt { attempt_id: winner });
    step(
        &mut state,
        Event::StartVerifyingAttempt { attempt_id: winner },
    );

    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: running,
        },
    );

    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: uploaded,
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: uploaded,
        },
    );

    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: verifying,
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: verifying,
        },
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt {
            attempt_id: verifying,
        },
    );

    step(
        &mut state,
        Event::ExpireAttempt {
            attempt_id: expired,
        },
    );

    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: rejected,
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: rejected,
        },
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt {
            attempt_id: rejected,
        },
    );
    step(
        &mut state,
        Event::RejectAttempt {
            attempt_id: rejected,
        },
    );

    step(
        &mut state,
        Event::AbandonAttempt {
            attempt_id: abandoned,
        },
    );

    // Non-verifying, rejected, and abandoned attempts cannot commit.
    for id in [leased, running, uploaded, expired, rejected, abandoned] {
        assert!(matches!(
            expect_err(
                &state,
                Event::CommitAttempt {
                    attempt_id: id,
                    digest: digest(0x99)
                }
            ),
            Error::AttemptNotVerifying { attempt_id, .. } if attempt_id == id
        ));
    }

    // Commit requires job RUNNING.
    step(&mut state, Event::JobSuspend);
    assert_eq!(
        expect_err(
            &state,
            Event::CommitAttempt {
                attempt_id: winner,
                digest: digest(0x01)
            }
        ),
        Error::JobNotRunning {
            actual: JobState::Suspended
        }
    );
    step(&mut state, Event::JobResume);

    step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: winner,
            digest: digest(0x77),
        },
    );

    assert_eq!(
        state.attempt(winner).unwrap().state(),
        AttemptState::Accepted
    );
    for id in [leased, running, uploaded, verifying, expired] {
        assert_eq!(
            state.attempt(id).unwrap().state(),
            AttemptState::Superseded,
            "open attempt {} must be superseded on commit",
            id.0
        );
    }
    assert_eq!(
        state.attempt(rejected).unwrap().state(),
        AttemptState::Rejected
    );
    assert_eq!(
        state.attempt(abandoned).unwrap().state(),
        AttemptState::Abandoned
    );

    // Recommit with any attempt fails and keeps original digest.
    for id in [winner, verifying, rejected, abandoned] {
        assert_eq!(
            expect_err(
                &state,
                Event::CommitAttempt {
                    attempt_id: id,
                    digest: digest(0xEE)
                }
            ),
            Error::TaskAlreadyCommitted { task_id: t1 }
        );
    }
    assert_eq!(
        state.task(t1).unwrap().committed().unwrap().digest(),
        digest(0x77)
    );
}

#[test]
fn task_fail_requires_running_ten_attempts_none_live_and_cascades_job_fail() {
    let mut state = State::new(JobId(6));
    let done = TaskId(1);
    let failing = TaskId(2);
    let pending = TaskId(3);
    let blocked = TaskId(4);

    for (id, deps) in [
        (done, vec![]),
        (failing, vec![]),
        (pending, vec![]),
        (blocked, vec![pending]),
    ] {
        step(&mut state, Event::AddTask { task_id: id, deps });
    }
    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);

    // Commit `done`.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: done,
            attempt_id: AttemptId(100),
        },
    );
    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: AttemptId(100),
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: AttemptId(100),
        },
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt {
            attempt_id: AttemptId(100),
        },
    );
    step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: AttemptId(100),
            digest: digest(0xAA),
        },
    );

    // Lease an open attempt on `pending`.
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: pending,
            attempt_id: AttemptId(200),
        },
    );

    // Abandoned attempts do NOT count toward the 10-failure limit.
    for aid in [AttemptId(301), AttemptId(302)] {
        step(
            &mut state,
            Event::LeaseAttempt {
                task_id: failing,
                attempt_id: aid,
            },
        );
        step(&mut state, Event::AbandonAttempt { attempt_id: aid });
        assert!(!state.attempt(aid).unwrap().counted_as_failure());
    }
    assert_eq!(state.task(failing).unwrap().attempt_count(), 2);
    assert_eq!(state.task(failing).unwrap().failure_count(), 0);

    // Run 9 failed attempts on `failing`.
    // Attempt 1 goes EXPIRED -> UPLOADED -> VERIFYING -> REJECTED and must count only ONCE.
    let first = AttemptId(1);
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: failing,
            attempt_id: first,
        },
    );
    step(&mut state, Event::ExpireAttempt { attempt_id: first });
    assert_eq!(state.task(failing).unwrap().failure_count(), 1);
    assert!(state.attempt(first).unwrap().counted_as_failure());
    step(&mut state, Event::UploadAttempt { attempt_id: first });
    step(
        &mut state,
        Event::StartVerifyingAttempt { attempt_id: first },
    );
    step(&mut state, Event::RejectAttempt { attempt_id: first });
    assert_eq!(
        state.task(failing).unwrap().failure_count(),
        1,
        "expired then rejected attempt must count only once"
    );

    for i in 2..MAX_ATTEMPTS_PER_TASK {
        let aid = AttemptId(u64::from(i));
        step(
            &mut state,
            Event::LeaseAttempt {
                task_id: failing,
                attempt_id: aid,
            },
        );
        step(&mut state, Event::ExpireAttempt { attempt_id: aid });
    }
    assert_eq!(state.task(failing).unwrap().failure_count(), 9);
    assert_eq!(
        expect_err(&state, Event::FailTask { task_id: failing }),
        Error::AttemptLimitNotReached {
            task_id: failing,
            failures: 9,
            required: 10,
        }
    );

    // Lease the 10th attempt and expire it: failure_count is now 10, so leasing stops.
    let tenth = AttemptId(10);
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: failing,
            attempt_id: tenth,
        },
    );
    // Still only 9 failures while the 10th attempt is live.
    assert_eq!(
        expect_err(&state, Event::FailTask { task_id: failing }),
        Error::AttemptLimitNotReached {
            task_id: failing,
            failures: 9,
            required: 10,
        }
    );

    step(&mut state, Event::ExpireAttempt { attempt_id: tenth });
    assert_eq!(state.task(failing).unwrap().failure_count(), 10);
    assert_eq!(state.task(failing).unwrap().attempt_count(), 12);
    assert_eq!(
        expect_err(
            &state,
            Event::LeaseAttempt {
                task_id: failing,
                attempt_id: AttemptId(11),
            }
        ),
        Error::AttemptLimitReached {
            task_id: failing,
            limit: 10,
        }
    );

    // Late upload makes attempt 10 live again while failure_count is already 10:
    // FailTask must wait until no live attempt remains.
    step(&mut state, Event::UploadAttempt { attempt_id: tenth });
    assert_eq!(
        expect_err(&state, Event::FailTask { task_id: failing }),
        Error::TaskHasLiveAttempts { task_id: failing }
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt { attempt_id: tenth },
    );
    step(&mut state, Event::RejectAttempt { attempt_id: tenth });
    assert_eq!(
        state.task(failing).unwrap().failure_count(),
        10,
        "expired then rejected 10th attempt must still count only once"
    );

    // FailTask still fails while job is SUSPENDED.
    step(&mut state, Event::JobSuspend);
    assert_eq!(
        expect_err(&state, Event::FailTask { task_id: failing }),
        Error::JobNotRunning {
            actual: JobState::Suspended
        }
    );
    step(&mut state, Event::JobResume);

    // FailTask succeeds and cascades: job FAILED, unfinished tasks CANCELLED, open attempts ABANDONED.
    step(&mut state, Event::FailTask { task_id: failing });
    assert_eq!(state.job(), JobState::Failed);
    assert_eq!(state.task(done).unwrap().state(), TaskState::Committed);
    assert_eq!(state.task(failing).unwrap().state(), TaskState::Failed);
    assert_eq!(state.task(pending).unwrap().state(), TaskState::Cancelled);
    assert_eq!(state.task(blocked).unwrap().state(), TaskState::Cancelled);
    assert_eq!(
        state.attempt(AttemptId(100)).unwrap().state(),
        AttemptState::Accepted
    );
    assert_eq!(
        state.attempt(AttemptId(200)).unwrap().state(),
        AttemptState::Abandoned
    );
    assert_eq!(
        state.attempt(AttemptId(1)).unwrap().state(),
        AttemptState::Rejected
    );
    assert_eq!(
        state.attempt(AttemptId(10)).unwrap().state(),
        AttemptState::Rejected
    );
    for i in 2..=9 {
        assert_eq!(
            state.attempt(AttemptId(i)).unwrap().state(),
            AttemptState::Abandoned
        );
    }
    assert!(
        state
            .attempts()
            .values()
            .all(|attempt| !attempt.state().is_open())
    );
}

#[test]
fn job_cancel_and_fail_cancel_unfinished_tasks_and_abandon_open_attempts() {
    let mut state = State::new(JobId(7));
    let done = TaskId(1);
    let active = TaskId(2);
    let blocked = TaskId(3);
    step(
        &mut state,
        Event::AddTask {
            task_id: done,
            deps: vec![],
        },
    );
    step(
        &mut state,
        Event::AddTask {
            task_id: active,
            deps: vec![],
        },
    );
    step(
        &mut state,
        Event::AddTask {
            task_id: blocked,
            deps: vec![active],
        },
    );
    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);

    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: done,
            attempt_id: AttemptId(1),
        },
    );
    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: AttemptId(1),
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: AttemptId(1),
        },
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt {
            attempt_id: AttemptId(1),
        },
    );
    step(
        &mut state,
        Event::CommitAttempt {
            attempt_id: AttemptId(1),
            digest: digest(0x42),
        },
    );

    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: active,
            attempt_id: AttemptId(2),
        },
    );
    step(
        &mut state,
        Event::StartAttempt {
            attempt_id: AttemptId(2),
        },
    );
    step(
        &mut state,
        Event::UploadAttempt {
            attempt_id: AttemptId(2),
        },
    );
    step(
        &mut state,
        Event::StartVerifyingAttempt {
            attempt_id: AttemptId(2),
        },
    );
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: active,
            attempt_id: AttemptId(3),
        },
    );
    step(
        &mut state,
        Event::ExpireAttempt {
            attempt_id: AttemptId(3),
        },
    );

    // Clone to test JobFail independently from JobCancel.
    let mut fail_state = state.clone();

    step(&mut state, Event::JobCancel);
    assert_eq!(state.job(), JobState::Cancelling);
    assert_eq!(state.task(done).unwrap().state(), TaskState::Committed);
    assert_eq!(state.task(active).unwrap().state(), TaskState::Cancelled);
    assert_eq!(state.task(blocked).unwrap().state(), TaskState::Cancelled);
    assert_eq!(
        state.attempt(AttemptId(1)).unwrap().state(),
        AttemptState::Accepted
    );
    assert_eq!(
        state.attempt(AttemptId(2)).unwrap().state(),
        AttemptState::Abandoned
    );
    assert_eq!(
        state.attempt(AttemptId(3)).unwrap().state(),
        AttemptState::Abandoned
    );
    assert_eq!(
        expect_err(
            &state,
            Event::CommitAttempt {
                attempt_id: AttemptId(2),
                digest: digest(0x99),
            }
        ),
        Error::JobNotRunning {
            actual: JobState::Cancelling
        }
    );
    step(&mut state, Event::JobFinishCancel);
    assert_eq!(state.job(), JobState::Cancelled);
    assert!(
        state
            .attempts()
            .values()
            .all(|attempt| !attempt.state().is_open())
    );

    step(&mut fail_state, Event::JobFail);
    assert_eq!(fail_state.job(), JobState::Failed);
    assert_eq!(fail_state.task(done).unwrap().state(), TaskState::Committed);
    assert_eq!(
        fail_state.task(active).unwrap().state(),
        TaskState::Cancelled
    );
    assert_eq!(
        fail_state.task(blocked).unwrap().state(),
        TaskState::Cancelled
    );
    assert_eq!(
        fail_state.attempt(AttemptId(2)).unwrap().state(),
        AttemptState::Abandoned
    );
    assert_eq!(
        fail_state.attempt(AttemptId(3)).unwrap().state(),
        AttemptState::Abandoned
    );
}

#[test]
fn job_ready_requires_at_least_one_task() {
    let mut state = State::new(JobId(12));
    assert_eq!(expect_err(&state, Event::JobReady), Error::NoTasks);
    assert_eq!(state.job(), JobState::Draft);
    assert_eq!(state.version(), 0);

    step(
        &mut state,
        Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        },
    );
    step(&mut state, Event::JobReady);
    assert_eq!(state.job(), JobState::Ready);
}

#[test]
fn tasks_are_cancelled_only_when_job_cancels_or_fails() {
    let mut state = State::new(JobId(8));
    let t1 = TaskId(1);
    let t2 = TaskId(2);
    let a1 = AttemptId(1);
    let a2 = AttemptId(2);

    step(
        &mut state,
        Event::AddTask {
            task_id: t1,
            deps: vec![],
        },
    );
    step(
        &mut state,
        Event::AddTask {
            task_id: t2,
            deps: vec![t1],
        },
    );
    step(&mut state, Event::JobReady);
    step(&mut state, Event::JobStart);
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a1,
        },
    );
    step(
        &mut state,
        Event::LeaseAttempt {
            task_id: t1,
            attempt_id: a2,
        },
    );
    step(&mut state, Event::ExpireAttempt { attempt_id: a2 });
    step(&mut state, Event::AbandonAttempt { attempt_id: a1 });

    // No single-task cancel event exists: while the job stays RUNNING,
    // t1 returns to PENDING and t2 stays BLOCKED.
    assert_eq!(state.job(), JobState::Running);
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Pending);
    assert_eq!(state.task(t2).unwrap().state(), TaskState::Blocked);
    assert!(
        state
            .tasks()
            .values()
            .all(|task| task.state() != TaskState::Cancelled)
    );

    // Cancelling the job cancels all unfinished tasks and abandons open attempts.
    step(&mut state, Event::JobCancel);
    assert_eq!(state.job(), JobState::Cancelling);
    assert_eq!(state.task(t1).unwrap().state(), TaskState::Cancelled);
    assert_eq!(state.task(t2).unwrap().state(), TaskState::Cancelled);
    assert_eq!(state.attempt(a1).unwrap().state(), AttemptState::Abandoned);
    assert_eq!(state.attempt(a2).unwrap().state(), AttemptState::Abandoned);
}

#[test]
fn changes_reject_stale_repeated_and_wrong_job() {
    let mut state = State::new(JobId(10));
    step(
        &mut state,
        Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        },
    );
    let version_before = state.version();
    let first = apply(&state, Event::JobReady).unwrap();
    let stale_cancel = apply(&state, Event::JobCancel).unwrap();

    first.apply_to(&mut state).unwrap();
    assert_eq!(state.job(), JobState::Ready);
    assert_eq!(state.version(), version_before + 1);

    // Repeated apply of the same batch is rejected and leaves state untouched.
    let snapshot = state.clone();
    assert_eq!(
        first.apply_to(&mut state),
        Err(Error::VersionMismatch {
            expected: version_before,
            actual: version_before + 1
        })
    );
    assert_eq!(state, snapshot);

    // Stale batch built at the previous version is rejected.
    assert_eq!(
        stale_cancel.apply_to(&mut state),
        Err(Error::VersionMismatch {
            expected: version_before,
            actual: version_before + 1
        })
    );
    assert_eq!(state, snapshot);

    // Changes from a different job are rejected even at the same version.
    let mut other = State::new(JobId(11));
    step(
        &mut other,
        Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        },
    );
    assert_eq!(other.version(), version_before);
    assert_eq!(
        first.apply_to(&mut other),
        Err(Error::JobIdMismatch {
            expected: JobId(10),
            actual: JobId(11)
        })
    );
    assert_eq!(other.job(), JobState::Draft);
    assert_eq!(other.version(), version_before);
}
