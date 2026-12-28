use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::states::{AttemptState, JobState, TaskState};

/// Maximum number of failed attempts (`REJECTED` or `EXPIRED`, each attempt
/// counted at most once) allowed for a single task.
pub const MAX_ATTEMPTS_PER_TASK: u32 = 10;

/// Identifier of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobId(pub u64);

/// Identifier of a task within a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TaskId(pub u64);

/// Identifier of an attempt within a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AttemptId(pub u64);

/// Hash digest of a verified task output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResultDigest(pub [u8; 32]);

/// Immutable record of a task's committed result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CommittedResult {
    attempt_id: AttemptId,
    digest: ResultDigest,
}

impl CommittedResult {
    pub const fn attempt_id(&self) -> AttemptId {
        self.attempt_id
    }

    pub const fn digest(&self) -> ResultDigest {
        self.digest
    }
}

/// Read-only view of a task inside [`State`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRecord {
    state: TaskState,
    deps: BTreeSet<TaskId>,
    attempt_count: u32,
    failure_count: u32,
    committed: Option<CommittedResult>,
}

impl TaskRecord {
    pub const fn state(&self) -> TaskState {
        self.state
    }

    pub fn deps(&self) -> &BTreeSet<TaskId> {
        &self.deps
    }

    pub const fn attempt_count(&self) -> u32 {
        self.attempt_count
    }

    /// Number of distinct attempts for this task that have reached `REJECTED` or `EXPIRED`.
    /// Each attempt is counted at most once; `ABANDONED` attempts do not count.
    pub const fn failure_count(&self) -> u32 {
        self.failure_count
    }

    pub const fn committed(&self) -> Option<&CommittedResult> {
        self.committed.as_ref()
    }
}

/// Read-only view of an attempt inside [`State`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRecord {
    task_id: TaskId,
    state: AttemptState,
    failed_once: bool,
}

impl AttemptRecord {
    pub const fn task_id(&self) -> TaskId {
        self.task_id
    }

    pub const fn state(&self) -> AttemptState {
        self.state
    }

    /// Returns `true` if this attempt has already been counted once as `REJECTED` or `EXPIRED`.
    pub const fn counted_as_failure(&self) -> bool {
        self.failed_once
    }
}

/// Pure, encapsulated state for a single job, its tasks, and their attempts.
///
/// All fields are private so mutations can only happen by applying validated
/// [`Changes`] produced by [`apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct State {
    job_id: JobId,
    job: JobState,
    version: u64,
    tasks: BTreeMap<TaskId, TaskRecord>,
    attempts: BTreeMap<AttemptId, AttemptRecord>,
}

impl State {
    /// Creates a new job state in `DRAFT` at version `0`.
    pub fn new(job_id: JobId) -> Self {
        Self {
            job_id,
            job: JobState::Draft,
            version: 0,
            tasks: BTreeMap::new(),
            attempts: BTreeMap::new(),
        }
    }

    pub const fn job_id(&self) -> JobId {
        self.job_id
    }

    pub const fn job(&self) -> JobState {
        self.job
    }

    pub const fn version(&self) -> u64 {
        self.version
    }

    pub fn task(&self, task_id: TaskId) -> Option<&TaskRecord> {
        self.tasks.get(&task_id)
    }

    pub fn tasks(&self) -> &BTreeMap<TaskId, TaskRecord> {
        &self.tasks
    }

    pub fn attempt(&self, attempt_id: AttemptId) -> Option<&AttemptRecord> {
        self.attempts.get(&attempt_id)
    }

    pub fn attempts(&self) -> &BTreeMap<AttemptId, AttemptRecord> {
        &self.attempts
    }

    /// Returns `true` if `task_id` currently has at least one live attempt.
    pub fn has_live_attempt(&self, task_id: TaskId) -> bool {
        self.attempts
            .values()
            .any(|attempt| attempt.task_id == task_id && attempt.state.is_live())
    }

    /// Returns `true` if `task_id` currently has at least one open (non-terminal) attempt.
    pub fn has_open_attempt(&self, task_id: TaskId) -> bool {
        self.attempts
            .values()
            .any(|attempt| attempt.task_id == task_id && attempt.state.is_open())
    }

    /// Returns `true` if every task in the job is in `COMMITTED`.
    pub fn all_tasks_committed(&self) -> bool {
        self.tasks
            .values()
            .all(|task| task.state == TaskState::Committed)
    }

    fn has_other_live_attempt(&self, task_id: TaskId, excluding: AttemptId) -> bool {
        self.attempts.iter().any(|(&id, attempt)| {
            id != excluding && attempt.task_id == task_id && attempt.state.is_live()
        })
    }

    fn task_has_accepted_attempt(&self, task_id: TaskId) -> bool {
        self.attempts
            .values()
            .any(|attempt| attempt.task_id == task_id && attempt.state == AttemptState::Accepted)
    }

    fn ready_to_unblock_after_commit(&self, committed_task_id: TaskId) -> Vec<TaskId> {
        self.tasks
            .iter()
            .filter_map(|(&task_id, task)| {
                if task.state != TaskState::Blocked || !task.deps.contains(&committed_task_id) {
                    return None;
                }
                let all_committed = task.deps.iter().all(|&dep_id| {
                    dep_id == committed_task_id
                        || self
                            .tasks
                            .get(&dep_id)
                            .is_some_and(|dep| dep.state == TaskState::Committed)
                });
                all_committed.then_some(task_id)
            })
            .collect()
    }
}

/// Input event evaluated by [`apply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    JobReady,
    JobStart,
    JobBeginAssembling,
    JobSucceed,
    JobSuspend,
    JobResume,
    JobCancel,
    JobFinishCancel,
    JobFail,
    AddTask {
        task_id: TaskId,
        deps: Vec<TaskId>,
    },
    FailTask {
        task_id: TaskId,
    },
    LeaseAttempt {
        task_id: TaskId,
        attempt_id: AttemptId,
    },
    StartAttempt {
        attempt_id: AttemptId,
    },
    UploadAttempt {
        attempt_id: AttemptId,
    },
    ExpireAttempt {
        attempt_id: AttemptId,
    },
    StartVerifyingAttempt {
        attempt_id: AttemptId,
    },
    RejectAttempt {
        attempt_id: AttemptId,
    },
    AbandonAttempt {
        attempt_id: AttemptId,
    },
    CommitAttempt {
        attempt_id: AttemptId,
        digest: ResultDigest,
    },
}

/// Single atomic state change emitted by [`apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    JobTransition {
        from: JobState,
        to: JobState,
    },
    TaskAdded {
        task_id: TaskId,
        initial_state: TaskState,
        deps: BTreeSet<TaskId>,
    },
    TaskTransition {
        task_id: TaskId,
        from: TaskState,
        to: TaskState,
    },
    TaskCommitted {
        task_id: TaskId,
        from: TaskState,
        attempt_id: AttemptId,
        digest: ResultDigest,
    },
    AttemptLeased {
        attempt_id: AttemptId,
        task_id: TaskId,
    },
    AttemptTransition {
        attempt_id: AttemptId,
        from: AttemptState,
        to: AttemptState,
    },
}

/// A version-stamped batch of validated state changes produced by [`apply`].
///
/// Applying stale or repeated `Changes` to a [`State`] fails with
/// [`Error::VersionMismatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Changes {
    job_id: JobId,
    expected_version: u64,
    next_version: u64,
    entries: Vec<Change>,
}

impl Changes {
    pub const fn job_id(&self) -> JobId {
        self.job_id
    }

    pub const fn expected_version(&self) -> u64 {
        self.expected_version
    }

    pub const fn next_version(&self) -> u64 {
        self.next_version
    }

    pub fn entries(&self) -> &[Change] {
        &self.entries
    }

    /// Applies this validated batch to `state` if the job ID and version match.
    pub fn apply_to(&self, state: &mut State) -> Result<(), Error> {
        if state.job_id != self.job_id {
            return Err(Error::JobIdMismatch {
                expected: self.job_id,
                actual: state.job_id,
            });
        }
        if state.version != self.expected_version {
            return Err(Error::VersionMismatch {
                expected: self.expected_version,
                actual: state.version,
            });
        }

        for change in &self.entries {
            match change {
                Change::JobTransition { to, .. } => {
                    state.job = *to;
                }
                Change::TaskAdded {
                    task_id,
                    initial_state,
                    deps,
                } => {
                    state.tasks.insert(
                        *task_id,
                        TaskRecord {
                            state: *initial_state,
                            deps: deps.clone(),
                            attempt_count: 0,
                            failure_count: 0,
                            committed: None,
                        },
                    );
                }
                Change::TaskTransition { task_id, to, .. } => {
                    if let Some(task) = state.tasks.get_mut(task_id) {
                        task.state = *to;
                    }
                }
                Change::TaskCommitted {
                    task_id,
                    attempt_id,
                    digest,
                    ..
                } => {
                    if let Some(task) = state.tasks.get_mut(task_id) {
                        task.state = TaskState::Committed;
                        task.committed = Some(CommittedResult {
                            attempt_id: *attempt_id,
                            digest: *digest,
                        });
                    }
                }
                Change::AttemptLeased {
                    attempt_id,
                    task_id,
                } => {
                    state.attempts.insert(
                        *attempt_id,
                        AttemptRecord {
                            task_id: *task_id,
                            state: AttemptState::Leased,
                            failed_once: false,
                        },
                    );
                    if let Some(task) = state.tasks.get_mut(task_id) {
                        task.attempt_count += 1;
                    }
                }
                Change::AttemptTransition { attempt_id, to, .. } => {
                    if let Some(attempt) = state.attempts.get_mut(attempt_id) {
                        attempt.state = *to;
                        if matches!(to, AttemptState::Expired | AttemptState::Rejected)
                            && !attempt.failed_once
                        {
                            attempt.failed_once = true;
                            if let Some(task) = state.tasks.get_mut(&attempt.task_id) {
                                task.failure_count += 1;
                            }
                        }
                    }
                }
            }
        }

        state.version = self.next_version;
        Ok(())
    }
}

/// Errors returned when an event or change batch violates Orbit's state rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidJobTransition {
        from: JobState,
        to: JobState,
    },
    InvalidTaskTransition {
        task_id: TaskId,
        from: TaskState,
        to: TaskState,
    },
    InvalidAttemptTransition {
        attempt_id: AttemptId,
        from: AttemptState,
        to: AttemptState,
    },
    JobNotDraft {
        actual: JobState,
    },
    JobNotRunning {
        actual: JobState,
    },
    TaskAlreadyExists {
        task_id: TaskId,
    },
    TaskNotFound {
        task_id: TaskId,
    },
    DependencyNotFound {
        task_id: TaskId,
        dep_id: TaskId,
    },
    NoTasks,
    TasksNotCommitted,
    TaskAlreadyCommitted {
        task_id: TaskId,
    },
    TaskCannotAcceptAttempt {
        task_id: TaskId,
        actual: TaskState,
    },
    AttemptAlreadyExists {
        attempt_id: AttemptId,
    },
    AttemptNotFound {
        attempt_id: AttemptId,
    },
    AttemptLimitReached {
        task_id: TaskId,
        limit: u32,
    },
    AttemptLimitNotReached {
        task_id: TaskId,
        failures: u32,
        required: u32,
    },
    TaskHasLiveAttempts {
        task_id: TaskId,
    },
    AttemptNotVerifying {
        attempt_id: AttemptId,
        actual: AttemptState,
    },
    JobIdMismatch {
        expected: JobId,
        actual: JobId,
    },
    VersionMismatch {
        expected: u64,
        actual: u64,
    },
    VersionOverflow,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJobTransition { from, to } => {
                write!(f, "invalid job transition: {from} -> {to}")
            }
            Self::InvalidTaskTransition { task_id, from, to } => {
                write!(f, "invalid task {} transition: {from} -> {to}", task_id.0)
            }
            Self::InvalidAttemptTransition {
                attempt_id,
                from,
                to,
            } => {
                write!(
                    f,
                    "invalid attempt {} transition: {from} -> {to}",
                    attempt_id.0
                )
            }
            Self::JobNotDraft { actual } => {
                write!(f, "job must be DRAFT for this event, found {actual}")
            }
            Self::JobNotRunning { actual } => {
                write!(f, "job must be RUNNING for this event, found {actual}")
            }
            Self::TaskAlreadyExists { task_id } => {
                write!(f, "task {} already exists", task_id.0)
            }
            Self::TaskNotFound { task_id } => {
                write!(f, "task {} not found", task_id.0)
            }
            Self::DependencyNotFound { task_id, dep_id } => {
                write!(
                    f,
                    "dependency task {} for task {} does not exist",
                    dep_id.0, task_id.0
                )
            }
            Self::NoTasks => f.write_str("cannot mark job READY: job must have at least one task"),
            Self::TasksNotCommitted => {
                write!(f, "cannot assemble job: not all tasks are COMMITTED")
            }
            Self::TaskAlreadyCommitted { task_id } => {
                write!(f, "task {} is already committed", task_id.0)
            }
            Self::TaskCannotAcceptAttempt { task_id, actual } => {
                write!(
                    f,
                    "task {} in state {actual} cannot accept attempts",
                    task_id.0
                )
            }
            Self::AttemptAlreadyExists { attempt_id } => {
                write!(f, "attempt {} already exists", attempt_id.0)
            }
            Self::AttemptNotFound { attempt_id } => {
                write!(f, "attempt {} not found", attempt_id.0)
            }
            Self::AttemptLimitReached { task_id, limit } => {
                write!(
                    f,
                    "task {} has reached the failed attempt limit ({limit})",
                    task_id.0
                )
            }
            Self::AttemptLimitNotReached {
                task_id,
                failures,
                required,
            } => {
                write!(
                    f,
                    "task {} has only {failures} failed attempts; {required} required to fail",
                    task_id.0
                )
            }
            Self::TaskHasLiveAttempts { task_id } => {
                write!(f, "task {} still has live attempts", task_id.0)
            }
            Self::AttemptNotVerifying { attempt_id, actual } => {
                write!(
                    f,
                    "attempt {} must be VERIFYING to commit, found {actual}",
                    attempt_id.0
                )
            }
            Self::JobIdMismatch { expected, actual } => {
                write!(
                    f,
                    "changes belong to job {}, cannot apply to job {}",
                    expected.0, actual.0
                )
            }
            Self::VersionMismatch { expected, actual } => {
                write!(f, "changes expect state version {expected}, found {actual}")
            }
            Self::VersionOverflow => f.write_str("state version overflow"),
        }
    }
}

impl std::error::Error for Error {}

/// Purely evaluates `event` against `state` without modifying `state`.
///
/// On success, returns a version-stamped [`Changes`] batch that can be applied
/// once via [`Changes::apply_to`]. On failure, returns an [`Error`] and nothing
/// changes.
pub fn apply(state: &State, event: Event) -> Result<Changes, Error> {
    let next_version = state.version.checked_add(1).ok_or(Error::VersionOverflow)?;
    let entries = match event {
        Event::JobReady => {
            ensure_job_transition(state.job, JobState::Ready)?;
            if state.tasks.is_empty() {
                return Err(Error::NoTasks);
            }
            vec![Change::JobTransition {
                from: state.job,
                to: JobState::Ready,
            }]
        }
        Event::JobStart => {
            if state.job != JobState::Ready {
                return Err(Error::InvalidJobTransition {
                    from: state.job,
                    to: JobState::Running,
                });
            }
            vec![Change::JobTransition {
                from: JobState::Ready,
                to: JobState::Running,
            }]
        }
        Event::JobBeginAssembling => {
            ensure_job_transition(state.job, JobState::Assembling)?;
            if !state.all_tasks_committed() {
                return Err(Error::TasksNotCommitted);
            }
            vec![Change::JobTransition {
                from: state.job,
                to: JobState::Assembling,
            }]
        }
        Event::JobSucceed => simple_job_transition(state, JobState::Succeeded)?,
        Event::JobSuspend => simple_job_transition(state, JobState::Suspended)?,
        Event::JobResume => {
            if state.job != JobState::Suspended {
                return Err(Error::InvalidJobTransition {
                    from: state.job,
                    to: JobState::Running,
                });
            }
            vec![Change::JobTransition {
                from: JobState::Suspended,
                to: JobState::Running,
            }]
        }
        Event::JobCancel => {
            ensure_job_transition(state.job, JobState::Cancelling)?;
            let mut entries = vec![Change::JobTransition {
                from: state.job,
                to: JobState::Cancelling,
            }];
            append_cancel_unfinished_and_abandon_open(state, None, &mut entries);
            entries
        }
        Event::JobFinishCancel => simple_job_transition(state, JobState::Cancelled)?,
        Event::JobFail => {
            ensure_job_transition(state.job, JobState::Failed)?;
            let mut entries = vec![Change::JobTransition {
                from: state.job,
                to: JobState::Failed,
            }];
            append_cancel_unfinished_and_abandon_open(state, None, &mut entries);
            entries
        }
        Event::AddTask { task_id, deps } => apply_add_task(state, task_id, deps)?,
        Event::FailTask { task_id } => apply_fail_task(state, task_id)?,
        Event::LeaseAttempt {
            task_id,
            attempt_id,
        } => apply_lease_attempt(state, task_id, attempt_id)?,
        Event::StartAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Running)?
        }
        Event::UploadAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Uploaded)?
        }
        Event::ExpireAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Expired)?
        }
        Event::StartVerifyingAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Verifying)?
        }
        Event::RejectAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Rejected)?
        }
        Event::AbandonAttempt { attempt_id } => {
            apply_attempt_transition(state, attempt_id, AttemptState::Abandoned)?
        }
        Event::CommitAttempt { attempt_id, digest } => {
            apply_commit_attempt(state, attempt_id, digest)?
        }
    };

    Ok(Changes {
        job_id: state.job_id,
        expected_version: state.version,
        next_version,
        entries,
    })
}

fn ensure_job_transition(from: JobState, to: JobState) -> Result<(), Error> {
    if from.can_transition_to(to) {
        Ok(())
    } else {
        Err(Error::InvalidJobTransition { from, to })
    }
}

fn simple_job_transition(state: &State, to: JobState) -> Result<Vec<Change>, Error> {
    ensure_job_transition(state.job, to)?;
    Ok(vec![Change::JobTransition {
        from: state.job,
        to,
    }])
}

fn append_cancel_unfinished_and_abandon_open(
    state: &State,
    skip_task: Option<TaskId>,
    entries: &mut Vec<Change>,
) {
    for (&task_id, task) in &state.tasks {
        if skip_task == Some(task_id) {
            continue;
        }
        if !task.state.is_terminal() {
            entries.push(Change::TaskTransition {
                task_id,
                from: task.state,
                to: TaskState::Cancelled,
            });
        }
    }
    for (&attempt_id, attempt) in &state.attempts {
        if attempt.state.is_open() {
            entries.push(Change::AttemptTransition {
                attempt_id,
                from: attempt.state,
                to: AttemptState::Abandoned,
            });
        }
    }
}

fn apply_add_task(state: &State, task_id: TaskId, deps: Vec<TaskId>) -> Result<Vec<Change>, Error> {
    if state.job != JobState::Draft {
        return Err(Error::JobNotDraft { actual: state.job });
    }
    if state.tasks.contains_key(&task_id) {
        return Err(Error::TaskAlreadyExists { task_id });
    }

    let mut dep_set = BTreeSet::new();
    for dep_id in deps {
        if !state.tasks.contains_key(&dep_id) {
            return Err(Error::DependencyNotFound { task_id, dep_id });
        }
        dep_set.insert(dep_id);
    }

    let initial_state = if dep_set.is_empty() {
        TaskState::Pending
    } else {
        TaskState::Blocked
    };

    Ok(vec![Change::TaskAdded {
        task_id,
        initial_state,
        deps: dep_set,
    }])
}

fn apply_fail_task(state: &State, task_id: TaskId) -> Result<Vec<Change>, Error> {
    if state.job != JobState::Running {
        return Err(Error::JobNotRunning { actual: state.job });
    }
    let task = state
        .tasks
        .get(&task_id)
        .ok_or(Error::TaskNotFound { task_id })?;
    if !task.state.can_transition_to(TaskState::Failed) {
        return Err(Error::InvalidTaskTransition {
            task_id,
            from: task.state,
            to: TaskState::Failed,
        });
    }
    if task.failure_count < MAX_ATTEMPTS_PER_TASK {
        return Err(Error::AttemptLimitNotReached {
            task_id,
            failures: task.failure_count,
            required: MAX_ATTEMPTS_PER_TASK,
        });
    }
    if state.has_live_attempt(task_id) {
        return Err(Error::TaskHasLiveAttempts { task_id });
    }

    let mut entries = vec![
        Change::TaskTransition {
            task_id,
            from: task.state,
            to: TaskState::Failed,
        },
        Change::JobTransition {
            from: state.job,
            to: JobState::Failed,
        },
    ];
    append_cancel_unfinished_and_abandon_open(state, Some(task_id), &mut entries);
    Ok(entries)
}

fn apply_lease_attempt(
    state: &State,
    task_id: TaskId,
    attempt_id: AttemptId,
) -> Result<Vec<Change>, Error> {
    if state.job != JobState::Running {
        return Err(Error::JobNotRunning { actual: state.job });
    }
    if state.attempts.contains_key(&attempt_id) {
        return Err(Error::AttemptAlreadyExists { attempt_id });
    }
    let task = state
        .tasks
        .get(&task_id)
        .ok_or(Error::TaskNotFound { task_id })?;
    if !matches!(task.state, TaskState::Pending | TaskState::Active) {
        return Err(Error::TaskCannotAcceptAttempt {
            task_id,
            actual: task.state,
        });
    }
    if task.failure_count >= MAX_ATTEMPTS_PER_TASK {
        return Err(Error::AttemptLimitReached {
            task_id,
            limit: MAX_ATTEMPTS_PER_TASK,
        });
    }

    let mut entries = Vec::with_capacity(2);
    if task.state == TaskState::Pending {
        entries.push(Change::TaskTransition {
            task_id,
            from: TaskState::Pending,
            to: TaskState::Active,
        });
    }
    entries.push(Change::AttemptLeased {
        attempt_id,
        task_id,
    });
    Ok(entries)
}

fn apply_attempt_transition(
    state: &State,
    attempt_id: AttemptId,
    to: AttemptState,
) -> Result<Vec<Change>, Error> {
    let attempt = state
        .attempts
        .get(&attempt_id)
        .ok_or(Error::AttemptNotFound { attempt_id })?;
    if !attempt.state.can_transition_to(to) {
        return Err(Error::InvalidAttemptTransition {
            attempt_id,
            from: attempt.state,
            to,
        });
    }

    let mut entries = vec![Change::AttemptTransition {
        attempt_id,
        from: attempt.state,
        to,
    }];

    if attempt.state.is_live() && !to.is_live() {
        let task_id = attempt.task_id;
        if let Some(task) = state.tasks.get(&task_id)
            && task.state == TaskState::Active
            && !state.has_other_live_attempt(task_id, attempt_id)
        {
            entries.push(Change::TaskTransition {
                task_id,
                from: TaskState::Active,
                to: TaskState::Pending,
            });
        }
    }

    Ok(entries)
}

fn apply_commit_attempt(
    state: &State,
    attempt_id: AttemptId,
    digest: ResultDigest,
) -> Result<Vec<Change>, Error> {
    if state.job != JobState::Running {
        return Err(Error::JobNotRunning { actual: state.job });
    }
    let attempt = state
        .attempts
        .get(&attempt_id)
        .ok_or(Error::AttemptNotFound { attempt_id })?;
    let task_id = attempt.task_id;
    let task = state
        .tasks
        .get(&task_id)
        .ok_or(Error::TaskNotFound { task_id })?;

    if task.committed.is_some()
        || task.state == TaskState::Committed
        || state.task_has_accepted_attempt(task_id)
    {
        return Err(Error::TaskAlreadyCommitted { task_id });
    }
    if attempt.state != AttemptState::Verifying {
        return Err(Error::AttemptNotVerifying {
            attempt_id,
            actual: attempt.state,
        });
    }
    if !task.state.can_transition_to(TaskState::Committed) {
        return Err(Error::InvalidTaskTransition {
            task_id,
            from: task.state,
            to: TaskState::Committed,
        });
    }

    let mut entries = vec![
        Change::AttemptTransition {
            attempt_id,
            from: AttemptState::Verifying,
            to: AttemptState::Accepted,
        },
        Change::TaskCommitted {
            task_id,
            from: task.state,
            attempt_id,
            digest,
        },
    ];

    for (&other_id, other) in &state.attempts {
        if other_id != attempt_id && other.task_id == task_id && other.state.is_open() {
            entries.push(Change::AttemptTransition {
                attempt_id: other_id,
                from: other.state,
                to: AttemptState::Superseded,
            });
        }
    }

    for unblocked_id in state.ready_to_unblock_after_commit(task_id) {
        entries.push(Change::TaskTransition {
            task_id: unblocked_id,
            from: TaskState::Blocked,
            to: TaskState::Pending,
        });
    }

    Ok(entries)
}
