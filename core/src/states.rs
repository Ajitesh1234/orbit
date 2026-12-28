use core::fmt;

/// Lifecycle state of an Orbit job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobState {
    Draft,
    Ready,
    Running,
    Assembling,
    Succeeded,
    Cancelling,
    Cancelled,
    Suspended,
    Failed,
}

impl JobState {
    /// All job states, useful for exhaustive testing.
    pub const ALL: [JobState; 9] = [
        Self::Draft,
        Self::Ready,
        Self::Running,
        Self::Assembling,
        Self::Succeeded,
        Self::Cancelling,
        Self::Cancelled,
        Self::Suspended,
        Self::Failed,
    ];

    /// Returns `true` if this state is a final end state.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Cancelled | Self::Failed)
    }

    /// Returns `true` if the transition `self -> next` is allowed by the state table.
    pub const fn can_transition_to(self, next: Self) -> bool {
        use JobState::*;
        matches!(
            (self, next),
            (Draft, Ready | Cancelling)
                | (Ready, Running | Cancelling | Suspended | Failed)
                | (Running, Assembling | Cancelling | Suspended | Failed)
                | (Assembling, Succeeded | Cancelling | Suspended | Failed)
                | (Suspended, Running | Cancelling)
                | (Cancelling, Cancelled)
        )
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Draft => "DRAFT",
            Self::Ready => "READY",
            Self::Running => "RUNNING",
            Self::Assembling => "ASSEMBLING",
            Self::Succeeded => "SUCCEEDED",
            Self::Cancelling => "CANCELLING",
            Self::Cancelled => "CANCELLED",
            Self::Suspended => "SUSPENDED",
            Self::Failed => "FAILED",
        };
        f.write_str(name)
    }
}

/// Lifecycle state of a task within a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskState {
    Blocked,
    Pending,
    Active,
    Committed,
    Failed,
    Cancelled,
}

impl TaskState {
    /// All task states, useful for exhaustive testing.
    pub const ALL: [TaskState; 6] = [
        Self::Blocked,
        Self::Pending,
        Self::Active,
        Self::Committed,
        Self::Failed,
        Self::Cancelled,
    ];

    /// Returns `true` if this state is a final end state.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Failed | Self::Cancelled)
    }

    /// Returns `true` if the transition `self -> next` is allowed by the state table.
    pub const fn can_transition_to(self, next: Self) -> bool {
        use TaskState::*;
        matches!(
            (self, next),
            (Blocked, Pending | Cancelled)
                | (Pending, Active | Committed | Cancelled | Failed)
                | (Active, Committed | Pending | Cancelled | Failed)
        )
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Blocked => "BLOCKED",
            Self::Pending => "PENDING",
            Self::Active => "ACTIVE",
            Self::Committed => "COMMITTED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        };
        f.write_str(name)
    }
}

/// Lifecycle state of a single worker attempt for a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptState {
    Leased,
    Running,
    Uploaded,
    Verifying,
    Accepted,
    Expired,
    Rejected,
    Abandoned,
    Superseded,
}

impl AttemptState {
    /// All attempt states, useful for exhaustive testing.
    pub const ALL: [AttemptState; 9] = [
        Self::Leased,
        Self::Running,
        Self::Uploaded,
        Self::Verifying,
        Self::Accepted,
        Self::Expired,
        Self::Rejected,
        Self::Abandoned,
        Self::Superseded,
    ];

    /// Returns `true` if this state is a final end state.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Accepted | Self::Rejected | Self::Superseded | Self::Abandoned
        )
    }

    /// Returns `true` if this attempt is actively live (blocks `ACTIVE -> PENDING`
    /// and blocks `TaskFail`).
    pub const fn is_live(self) -> bool {
        matches!(
            self,
            Self::Leased | Self::Running | Self::Uploaded | Self::Verifying
        )
    }

    /// Returns `true` if this attempt is not yet in a terminal state.
    /// Open attempts are live attempts plus `EXPIRED` (which may still upload late).
    pub const fn is_open(self) -> bool {
        matches!(
            self,
            Self::Leased | Self::Running | Self::Uploaded | Self::Verifying | Self::Expired
        )
    }

    /// Returns `true` if the transition `self -> next` is allowed by the state table.
    pub const fn can_transition_to(self, next: Self) -> bool {
        use AttemptState::*;
        matches!(
            (self, next),
            (Leased, Running | Expired | Superseded | Abandoned)
                | (Running, Uploaded | Expired | Superseded | Abandoned)
                | (Uploaded, Verifying | Superseded | Abandoned)
                | (Verifying, Accepted | Rejected | Superseded | Abandoned)
                | (Expired, Uploaded | Superseded | Abandoned)
        )
    }
}

impl fmt::Display for AttemptState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Leased => "LEASED",
            Self::Running => "RUNNING",
            Self::Uploaded => "UPLOADED",
            Self::Verifying => "VERIFYING",
            Self::Accepted => "ACCEPTED",
            Self::Expired => "EXPIRED",
            Self::Rejected => "REJECTED",
            Self::Abandoned => "ABANDONED",
            Self::Superseded => "SUPERSEDED",
        };
        f.write_str(name)
    }
}
