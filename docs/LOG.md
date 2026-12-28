# Orbit Development Log

## 2026-12-25 — Task 01: `orbit-core` state rules
- **Change:** Created Cargo workspace (`resolver = "3"`, Edition 2024) with single member `core` (`orbit-core`), zero runtime dependencies, and exact-pinned `proptest = "=1.6.0"` dev-dependency. Updated `docs/TASK-01.md` with the 8 refined rules. Implemented `JobState`, `TaskState`, `AttemptState` transition tables and the pure version-stamped state engine (`State`, `Event`, `Change`, `Changes`, `Error`, `apply`) plus exhaustive unit tests (`core/tests/transitions.rs`) and state-aware property tests (`core/tests/properties.rs`). Generated `Cargo.lock`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed.
  - Unit tests: 12 passed, 0 failed (`transitions.rs`).
  - Property test: 500 cases passed, 0 failed (`properties.rs`), with coverage: `commits=194, late_uploads=488, late_commits=69, cancels=262, task_failures=2, job_succeeded=77, active_to_pending=503, invalid_rejected=12177`.
- **Decisions:**
  - `State` and `Changes` fields are kept private; `Changes` carries `(job_id, expected_version, next_version)` so `apply_to` rejects stale, repeated, or cross-job batches.
  - Tasks are added only in `DRAFT` with pre-existing dependencies (guaranteeing a DAG with no cycles). Tasks with no dependencies start `PENDING`; tasks with dependencies start `BLOCKED` and move `BLOCKED -> PENDING` only when all dependencies are `COMMITTED`.
  - Live attempts are `LEASED | RUNNING | UPLOADED | VERIFYING`; open attempts are live attempts plus `EXPIRED`.
  - Ending a task's last live attempt moves `ACTIVE -> PENDING` in the same `Changes` batch, while `EXPIRED -> UPLOADED` keeps the task `PENDING` so late results follow `PENDING -> COMMITTED`.
  - `TaskFail` requires `job == RUNNING`, `attempt_count >= 10`, and no live attempts; it fails the task and job in the same change.
  - Job cancel (`-> CANCELLING`) and job fail (`-> FAILED`) cancel all unfinished tasks and abandon all open attempts in the same change (single-task cancel also abandons its open attempts).
  - Running `cargo` commands on Windows required loading VS 2022 Build Tools (`vcvars64.bat`) for `link.exe`.

## 2026-12-28 — Task 01 review fixes
- **Change:** Removed `Event::CancelTask` and `apply_cancel_task` so tasks can only be cancelled when their job cancels or fails. Required at least one task for `DRAFT -> READY` (`Error::NoTasks`). Increased `proptest` to 10,000 sequences with a high-retry mode (15% of sequences) and asserted `task_failures >= 100`. Added the invariant that a `RUNNING` job never has a `CANCELLED` or `FAILED` task. Updated `docs/TASK-01.md` and `core/tests/transitions.rs` (added `job_ready_requires_at_least_one_task`, replaced `cancel_single_task_abandons_its_open_attempts` with `tasks_are_cancelled_only_when_job_cancels_or_fails`, and added a task before `JobReady` in `changes_reject_stale_repeated_and_wrong_job`).
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed.
  - Unit tests: 13 passed, 0 failed (`transitions.rs`).
  - Property test: 10,000 cases passed, 0 failed (`properties.rs`), with coverage: `commits=3725, late_uploads=9765, late_commits=1404, cancels=4774, task_failures=630, job_succeeded=1584, active_to_pending=17412, invalid_rejected=300589`.
- **Decisions:**
  - Enforced no single-task cancellation by removing `Event::CancelTask` from the enum rather than returning a runtime error, so it cannot be constructed at all.
  - Kept `TaskState::can_transition_to(TaskState::Cancelled)` because `JobCancel`, `JobFail`, and `FailTask` still perform that move atomically inside the engine.

## 2026-12-28 — Task 01 second review fixes
- **Change:** Enforced `JobStart` only from `READY` and `JobResume` only from `SUSPENDED`. Changed the 10-attempt limit to count only distinct `REJECTED` or `EXPIRED` attempts (`failure_count` on `TaskRecord`, `failed_once` on `AttemptRecord`, counted once per attempt; `ABANDONED` excluded); leasing stops once `failure_count >= 10`. Removed `Event::SupersedeAttempt` (only commits supersede). Removed `Event::UnblockTask` and `Error::DependenciesNotCommitted`; committing a task now unblocks ready `BLOCKED` dependent tasks in the same `Changes` batch. Updated `docs/TASK-01.md`, `core/tests/transitions.rs`, and `core/tests/properties.rs`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed.
  - Unit tests: 14 passed, 0 failed (`transitions.rs`).
  - Property test: 10,000 cases passed, 0 failed (`properties.rs`), with coverage: `commits=3855, late_uploads=10031, late_commits=1509, cancels=4715, task_failures=392, job_succeeded=1695, active_to_pending=19365, invalid_rejected=293801`.
- **Decisions:**
  - `proptest` caught that `failure_count` can legally exceed 10 when multiple attempts were already leased at `failure_count == 9` and later expire or are rejected. Replaced the inaccurate `failure_count <= 10` test assertion with the exact invariant: once `failure_count >= 10`, `attempt_count` never increases (no new attempt is ever leased).
  - Kept `AttemptState::can_transition_to(AttemptState::Superseded)` and `TaskState::can_transition_to(TaskState::Pending)` because commits still perform those transitions internally.
  - Updated `task_fail_requires_running_ten_attempts_none_live_and_cascades_job_fail` after failure: tested `AttemptLimitNotReached` at 9 failures while the 10th attempt is live, then expired the 10th attempt (`failure_count == 10`), uploaded it late so it became live again, and tested `TaskHasLiveAttempts` before rejecting it (still `failure_count == 10`).
