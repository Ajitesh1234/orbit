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

## 2026-12-28 — Task 02: `orbit-storage` SQLite event log
- **Change:** Added workspace member `storage` (`orbit-storage`) with exact-pinned `sqlx = "=0.8.6"` (`runtime-tokio`, `sqlite`), `serde_json = "=1.0.140"`, and dev-dependencies `proptest = "=1.6.0"`, `tempfile = "=3.27.0"`, `tokio = "=1.45.1"`. Added exact-pinned `serde = { version = "=1.0.219", features = ["derive"] }` to `orbit-core` with `Serialize, Deserialize` derives on `JobId`, `TaskId`, `AttemptId`, `ResultDigest`, and `Event` (no rule changes). Implemented `EventStore` and `JobHandle` over `jobs (job_id, head_version)` and `events (job_id, version, format, event)` with `journal_mode=WAL`, `synchronous=FULL`, `foreign_keys=ON`, and `busy_timeout=5s`. Updated `docs/TASK-02.md` and `Cargo.lock`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed on the first run with zero warnings.
  - `orbit-core`: 14 unit tests passed, `proptest` (10,000 sequences) passed (`commits=3776, late_uploads=10130, late_commits=1427, cancels=4732, task_failures=421, job_succeeded=1627, active_to_pending=19863, invalid_rejected=290523`).
  - `orbit-storage` unit tests: 2 passed (`sqlite_pragmas_are_configured`, `commit_error_requires_reload_before_next_event`).
  - `orbit-storage` integration tests (`storage.rs`): 5 passed (multi-job close/reopen, rejected events + out-of-range IDs, two-handle `Conflict` + `reload`, 6 damaged-data cases, 200-case `proptest` reload equality).
  - `orbit-storage` crash test (`crash.rs`): passed (`runs=50, attempts=50, total_reported=798, total_saved=828, extra_unreported=30`).
- **Decisions & limits:**
  - `jobs.head_version` is updated in the same transaction as `INSERT INTO events`; loading returns `NotFound` for unknown `job_id` and `HeadVersionMismatch` if replayed events do not end exactly at `head_version` (catching tail deletion too).
  - When `tx.commit()` returns an error, the handle sets `needs_reload = true` and rejects further `apply()` calls with `ReloadRequired` until `reload()` succeeds (tested using a real SQLite `DEFERRABLE INITIALLY DEFERRED` foreign-key trigger).
  - Out-of-range `u64` IDs (`> i64::MAX`) are checked with `i64::try_from` before mutating or querying, never wrapped.
  - **Important limitation:** killing a process (`child.kill()`) proves crash safety against abrupt process termination, **not** safety against power loss (where disk/OS write-back caching and filesystem metadata durability matter).
