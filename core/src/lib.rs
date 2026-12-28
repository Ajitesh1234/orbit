//! Pure state machine rules for Orbit jobs, tasks, and attempts.

mod engine;
mod states;

pub use engine::{
    AttemptId, AttemptRecord, Change, Changes, CommittedResult, Error, Event, JobId,
    MAX_ATTEMPTS_PER_TASK, ResultDigest, State, TaskId, TaskRecord, apply,
};
pub use states::{AttemptState, JobState, TaskState};
