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

## 2026-12-30 — Task 04 Step 1: `orbit-coordinator` HTTP/JSON coordinator
- **Change:** Added workspace member `coordinator` (`orbit-coordinator`) with `axum = "=0.8.4"` (keeping all existing version pins unchanged, including `serde = "=1.0.228"`). Extended `orbit-storage` with `job_settings (job_id, seed, blocks, wasm_sha256)`, `results (job_id, attempt_id, sha256, bytes)`, `create_job_with_settings`, `load_job_settings`, `save_result`, `load_result`, and `list_jobs`. Implemented single-writer `Coordinator` (`tick(now)`, configurable lease 30 s and heartbeat 5 s, post-change fail/assemble/succeed checks, reload on `Conflict`/`ReloadRequired`/`CommitUncertain`), bearer-token auth middleware (`ORBIT_TOKEN`), CLI (`--db`, `--wasm`, `--listen`), and all 8 routes (`POST /jobs`, `GET /jobs/{id}`, `POST /jobs/{id}/cancel`, `POST /work/lease`, `POST /work/{job}/{attempt}/heartbeat`, `POST /work/{job}/{attempt}/result`, `POST /work/{job}/{attempt}/abandon`, `GET /wasm/{sha256}`). Updated `docs/TASK-04.md` and `Cargo.lock`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed across all 5 workspace crates with zero warnings.
  - `orbit-coordinator`: 9 passed, 0 failed (`coordinator.rs`).
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3816, late_uploads=9981, late_commits=1449, cancels=4827, task_failures=379, job_succeeded=1604, active_to_pending=19071, invalid_rejected=291434`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 3 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=724, total_saved=749, extra_unreported=25`).
- **Decisions & limits:**
  - Workers use HTTP/JSON for now; the spec's gRPC transport comes later.
  - **Security limits:** a lying worker is not yet detected (no audits/canaries yet), and traffic is not encrypted (trusted LAN only; TLS comes later).
  - Leasing selects only `PENDING` tasks ordered by lowest `job_id` then lowest `task_id` so two workers never receive the same block.
  - Result bytes are saved idempotently before any state transition; repeated uploads with identical bytes resume from the attempt's current state (or return `200 duplicate` if already accepted), while a different value returns `409 Conflict`.
  - `tick(now)` expires `LEASED`/`RUNNING` attempts and abandons `UPLOADED`/`VERIFYING` attempts past their deadline so a failed write cannot leave a task stuck.
  - `POST /work/{job}/{attempt}/abandon` frees the block immediately for the owner's Stop button without counting as a failure.
  - Fixed a test-helper issue after the first test run: removed `stream.shutdown().await` before reading in `coordinator/tests/coordinator.rs` because half-closing caused empty responses on Windows loopback.
  - **Unfinished (Step 2):** restart recovery (`DRAFT`/`READY` cancelled, `LEASED`/`RUNNING` fresh deadlines, `UPLOADED`/`VERIFYING` abandoned) and the stop/restart mid-job test are intentionally deferred until Step 1 is approved.

## 2026-12-30 — Task 04 Step 2: restart recovery and write-failure hardening
- **Change:** Implemented restart recovery in `Coordinator::open` (`DRAFT`/`READY` jobs cancelled, `CANCELLING` finished, `UPLOADED`/`VERIFYING` attempts abandoned without counting as failures, `LEASED`/`RUNNING` attempts given fresh deadlines, post-change checks run on all jobs). Hardened `tick(now)` to remove a deadline only after its state change saves, continue processing other jobs when one job errors, and run fail/assemble/succeed checks for every unfinished job so failed final writes are retried. Updated `create_job` to advance `next_job_id` before writing to SQLite. Added exact-pinned `sqlx = "=0.8.6"` to `coordinator`'s `[dev-dependencies]` (already locked) and added 4 new tests in `coordinator/tests/coordinator.rs` using real SQLite `DEFERRABLE INITIALLY DEFERRED` foreign-key triggers. Updated `docs/TASK-04.md`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed on the first run with zero warnings.
  - `orbit-coordinator`: 13 passed, 0 failed (`coordinator.rs`), including `tick_keeps_deadline_on_write_error_and_continues_other_jobs`, `tick_retries_failed_final_write_on_unfinished_job`, `create_job_advances_next_job_id_before_write`, and `restart_recovery_mid_job_and_draft_ready_cancelled`.
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3812, late_uploads=10122, late_commits=1516, cancels=4787, task_failures=396, job_succeeded=1634, active_to_pending=19433, invalid_rejected=294118`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 3 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=696, total_saved=731, extra_unreported=35`).
- **Decisions & limits:**
  - Task 04 is now complete. As noted in Step 1, workers use HTTP/JSON for now (gRPC comes later), a lying worker is not yet detected, and traffic is not encrypted (trusted LAN only).
  - Restart recovery intentionally abandons `UPLOADED` and `VERIFYING` attempts rather than guessing whether their bytes were fully verified; they free their blocks without counting as failures.

## 2026-12-31 — Task 05: `orbit-worker`, Review 1 kill test, and LAN README
- **Change:** Added workspace member `worker` (`orbit-worker`) reusing locked pins (`hex`, `serde`, `serde_json`, `sha2`, `tokio`, plus dev-deps `axum`, `tempfile`, and workspace path deps). Added minimal HTTP/1.1 client (`worker/src/http.rs`), worker loop (`worker/src/lib.rs`: one block at a time, wasm download once per hash + SHA-256 verification, background heartbeat at server interval, `spawn_blocking` sandbox execution with fixed local limits `500M` fuel / `16 MiB` memory / `1 KiB` output, retry backoff up to `10 s` preserving the same hits value, bounded best-effort abandon on Ctrl+C/sandbox failure), and CLI (`worker/src/main.rs`: `--server`, `--name`, optional `--pause-ms`, `ORBIT_TOKEN`). Fixed `lease_work` in `coordinator/src/lib.rs` to skip jobs whose saved `wasm_sha256` differs from the loaded file. Added `job_with_mismatched_wasm_hash_is_never_leased` (`coordinator/tests/coordinator.rs`), `three_workers_finish_job_matching_run_block`, and `three_worker_processes_survive_killed_worker_mid_block` (`worker/tests/worker.rs`). Added LAN run commands for one coordinator and three workers (PowerShell and Bash) to `README.md`. Updated `docs/PROGRESS.md`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed across all 6 crates with zero warnings.
  - `orbit-worker`: 2 passed, 0 failed (`three_workers_finish_job_matching_run_block`, `three_worker_processes_survive_killed_worker_mid_block`).
  - `orbit-coordinator`: 14 passed, 0 failed (including `job_with_mismatched_wasm_hash_is_never_leased`).
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3791, late_uploads=10088, late_commits=1467, cancels=4777, task_failures=415, job_succeeded=1565, active_to_pending=19178, invalid_rejected=291495`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 3 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=497, total_saved=519, extra_unreported=22`).
- **Decisions & limits:**
  - The Review 1 test spawns three real `orbit-worker` child processes, pauses the victim for 15 s, proves the victim holds a live attempt (`AttemptId(1)`) in SQLite before calling `kill()`, ticks the coordinator (2 s lease), and verifies the surviving two workers finish the 5-block job with the exact `run_block` sum and that `AttemptId(1)` ended `SUPERSEDED`.
  - Fixed local sandbox limits cannot be raised remotely by the coordinator.
  - **Unfinished tests from Task 05 (deferred by request):** dedicated automated tests for (1) wrong wasm hash refused by the worker, (2) Stop/Ctrl+C abandoning the current attempt and exiting within 2 s even when the server is unreachable, (3) worker surviving a coordinator restart mid-job, and (4) sandbox failure abandoning and waiting before leasing again.

## 2026-12-31 — Task 06 Part A: worker messages, `GET /jobs`, and embedded web page
- **Change:** Added one-line UTC timestamped lifecycle logs to `orbit-worker` (`worker/src/lib.rs`: starts, gets block, finishes, drops/abandons, loses server, reconnects, stops; never prints token; zero new crates). Added `GET /jobs` (latest 20 jobs, newest first, sharing `build_job_status` with `GET /jobs/{id}`) and public `GET /` embedding `coordinator/src/index.html` via `include_str!` (inline CSS/JS, memory-only token, seed/blocks form, job list with status/progress bar/`pi`/Cancel button, 2 s refresh, clear `401` and unreachable-server messages, `textContent` only). Added `index_is_public_and_get_jobs_requires_token_newest_first` and included `GET /jobs` in `auth_required_on_every_route_and_binary_refuses_without_token` (`coordinator/tests/coordinator.rs`), plus `utc_timestamp_formatting` unit test (`worker/src/lib.rs`).
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed on the first run across all 6 crates with zero warnings.
  - `orbit-coordinator`: 15 passed, 0 failed.
  - `orbit-worker`: 1 unit test + 2 integration tests passed.
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3698, late_uploads=9944, late_commits=1425, cancels=4809, task_failures=410, job_succeeded=1582, active_to_pending=19568, invalid_rejected=294865`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 3 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=367, total_saved=402, extra_unreported=35`).
- **Decisions & limits:**
  - Only `GET /` is mounted outside the bearer-token middleware; all other routes (including `GET /jobs`) remain protected.
  - Token is stored solely in a JavaScript variable (`currentToken`), never in `localStorage`, `sessionStorage`, or cookies, and cleared on `beforeunload`.
  - **Unfinished (Part B — only if asked):** `GET /workers` and the live workers table on the page. Also, the deferred Task 05 tests remain unimplemented.

## 2026-12-31 — Task 06 Part B: `GET /workers` and workers table
- **Change:** Added in-memory worker tracking (`workers` and `attempt_workers` maps in `CoordinatorInner`) returning `WorkerStatusResponse { name, last_seen_secs, current_job, current_block }` on protected `GET /workers`. Updated worker state on lease, heartbeat, result submission, abandon, job cancel, and `tick`. Added a minimal Workers table to `coordinator/src/index.html` rendered strictly with `textContent` and refreshed with `/jobs` every 2 s. Added `GET /workers` to `auth_required_on_every_route_and_binary_refuses_without_token` and added `workers_endpoint_tracks_seen_job_and_block` in `coordinator/tests/coordinator.rs`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed on the first run across all 6 crates with zero warnings.
  - `orbit-coordinator`: 16 passed, 0 failed (including `workers_endpoint_tracks_seen_job_and_block`).
  - `orbit-worker`: 1 unit test + 2 integration tests passed.
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3713, late_uploads=9696, late_commits=1399, cancels=4780, task_failures=395, job_succeeded=1597, active_to_pending=19486, invalid_rejected=291452`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 3 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=414, total_saved=444, extra_unreported=30`).
- **Decisions & limits:**
  - Worker presence is kept strictly in memory (cleared on coordinator restart), as specified.
  - `GET /workers` is protected by `ORBIT_TOKEN`; only `GET /` stays public.
  - Deferred Task 05 tests remain unimplemented.

## 2026-12-31: result spot checks
- Added `--audit-percent` (default 10), worker blocking, demo `--cheat` flag.
- Limits: below 100% a false result can slip through, including ones accepted before the liar is caught; blocking is by name, in memory only.
- Tests: `coordinator/tests/audit.rs`.

## 2026-12-31: owner limits
- Added `--max-cpu`, `--pause-when-busy` and a Paused status.
- Limits: the cap works by resting between blocks, so it is an average, not a hard limit. A block already started is finished. Battery is not checked. Not yet tried on Windows by the author.

## 2027-01-01: speed
- Sandbox compiles each program once instead of once per block; 300 blocks on a one-core Linux machine went from 10.2 s to 1.07 s, same hits.
- Added `--threads`. Limit: each thread counts as its own worker name, so a cheating laptop is blocked one thread at a time. Thread speed-up not yet measured.

## 2027-01-01 — Task 10 Part A: `orbit-sdk`, `orbit.input_len`, and example tasks
- **Change:** Added host import `orbit.input_len() -> u32` to `orbit-sandbox` (`sandbox/src/lib.rs`) with no other new powers. Added workspace crates `sdk` (`orbit-sdk`, zero external crates, `orbit_sdk::task!(f)` macro), `examples/grayscale` (PPM `P6` maxval 255 → PGM `P5` grayscale using integer math), `examples/primes` (count primes in inclusive `[start, end]`, `end < start` → `0`, overflow-safe `u64` math), and `examples/wordcount` (UTF-8 whitespace word count). Updated `Cargo.lock` for local crates only (no new external crates). Added `input_len_returns_exact_length` in `sandbox/tests/sandbox.rs`, `sdk/tests/examples.rs` (native vs sandbox byte-for-byte equality and bad-input rejection for broken PPM headers, overflowing sizes, wrong-length primes input, and non-UTF-8 text), and documented the example `.wasm` build command in `README.md`.
- **Test result:** Built all three `.wasm` examples (`wasm32-unknown-unknown --release`), then ran `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` — all passed across all 10 workspace crates with zero warnings.
  - `orbit-sandbox`: 4 passed (`sandbox.rs`, including `input_len_returns_exact_length`) + 1 passed (`cache.rs`).
  - `orbit-sdk`: 3 passed (`examples.rs`: `grayscale_matches_native_and_rejects_bad_input`, `primes_matches_native_and_handles_edge_cases`, `wordcount_matches_native_and_rejects_non_utf8`).
  - `orbit-coordinator`: 16 passed (`coordinator.rs`) + 2 passed (`audit.rs`).
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3902, late_uploads=10242, late_commits=1502, cancels=4645, task_failures=367, job_succeeded=1612, active_to_pending=19726, invalid_rejected=286589`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-storage`: 2 unit tests + 5 integration tests + 50-run crash test passed (`runs=50, attempts=50, total_reported=363, total_saved=395, extra_unreported=32`).
  - `orbit-worker`: 3 unit tests + 1 (`limits.rs`) + 2 (`worker.rs`) passed.
- **Decisions & limits:**
  - Switched `pixels.chunks_exact(3)` to `pixels.as_chunks::<3>()` in `examples/grayscale/src/lib.rs` to satisfy Rust 1.101 `clippy::chunks_exact_to_as_chunks`, and rebuilt `orbit_example_grayscale.wasm` before running tests.
  - Each example exposes `run_checked(&[u8]) -> Result<Vec<u8>, &'static str>` and `task(&[u8]) -> Vec<u8>` (panics on invalid input, trapping cleanly in Wasm).
  - **Unfinished:** Task 10 Part B (`POST /modules`, generic `POST /jobs`, worker arbitrary-task support, `GET /jobs/{id}/results/{task}`, exact-byte spot checks, HTTP body limits) and Part C (`orbit-cli` and image-tile demo script).

## 2027-01-01 — Task 10 Part B: generic WebAssembly jobs, coordinator & worker support
- **Change:** Implemented bring-your-own-task execution across `orbit-sandbox`, `orbit-storage`, `orbit-coordinator`, and `orbit-worker` with zero new external crates (reusing already-locked `base64 = "=0.22.1"` and `wat = "=1.264.0"`).
  - `sandbox/src/lib.rs`: added `validate_module(wasm: &[u8])` requiring compilation, only `orbit.{input_len, read_input, write_output}` imports with exact signatures, and exported `memory` and `run: () -> ()`.
  - `storage/src/lib.rs`: added backwards-compatible tables `modules`, `generic_job_settings`, `task_inputs`, `task_failures`, and `attempt_leases` (`CREATE TABLE IF NOT EXISTS`) plus helpers. Existing Monte Carlo tables remain untouched.
  - `coordinator/src/lib.rs`: added `POST /modules` (5 MiB limit), `GET /modules/{sha256}`, generic `POST /jobs` (1..=1000 base64 inputs, 1 MiB each, 50 MiB total, 70 MiB HTTP body limit, server max caps on `fuel`, `output_bytes`, `memory_bytes`), `GET /jobs/{id}/inputs/{task}`, `GET /jobs/{id}/results/{task}`, `POST /work/{job}/{attempt}/output` (16 MiB body limit), and `POST /work/{job}/{attempt}/fail` (64 KiB body limit). Added explicit `DefaultBodyLimit` on all write routes, shared `device` tracking & blocking across `--threads`, `max_memory_bytes` lease skipping (never a failure), exact-byte spot checks (trap/OOF/error rejects and blocks the device, never `500`), device ownership checks on `/output` & `/fail` (`403`), idempotent `/fail`, `3 distinct devices` or `10 total failures` threshold checked in both `/fail`, `tick()`, and startup recovery.
  - `worker/src/{http,lib,main}.rs`: added `X-Orbit-Device` header & raw-byte POST helpers, shared `device = args.name` across `--threads`, `max_memory_bytes` lease reporting & local limit clamping (`min(job_limit, local_limit)`), generic module/input fetch & SHA-256 checks, `/output` submission with retry, `/fail` on sandbox trap/fuel/output failures, and `/abandon` retained for Ctrl+C/pause.
  - Tests: added `coordinator/tests/custom_tasks.rs` (7 tests) and `worker/tests/custom_tasks.rs` (3 tests). Updated `docs/TASK-10.md` and `docs/PROGRESS.md`.
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all passed across all 10 workspace crates with zero warnings.
  - `orbit-coordinator`: 2 (`audit.rs`) + 16 (`coordinator.rs`) + 7 (`custom_tasks.rs`) passed.
  - `orbit-worker`: 3 unit tests + 3 (`custom_tasks.rs`) + 1 (`limits.rs`) + 2 (`worker.rs`) passed.
  - `orbit-core`: 14 unit tests + 10,000-case `proptest` passed (`commits=3705, late_uploads=9825, late_commits=1423, cancels=4747, task_failures=405, job_succeeded=1613, active_to_pending=19249, invalid_rejected=291848`).
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 1 (`cache.rs`) + 4 (`sandbox.rs`) passed.
  - `orbit-sdk`: 3 (`examples.rs`) passed.
  - `orbit-storage`: 2 unit tests + 5 (`storage.rs`) + 50-run `crash.rs` passed (`runs=50, attempts=50, total_reported=453, total_saved=480, extra_unreported=27`).
- **Decisions & limits:**
  - `attempt_leases` persists `(job_id, attempt_id, worker, device)` so ownership checks and device blocking work across coordinator restarts.
  - `task_failures` uses `PRIMARY KEY (job_id, attempt_id)` so repeated `/fail` calls are idempotent and count once. Recording happens before `Event::JobFail`, and `run_post_change_checks_for_job` runs in `/fail`, `tick()`, and startup recovery.
  - Monte Carlo API, JSON shape (for `MonteCarlo` leases), and legacy SQLite databases remain compatible (verified by `legacy_montecarlo_database_keeps_working`).
  - **Note on prior work:** spot-checking and credibility-based checking date to Sarmenta (2001).
  - **Unfinished:** Task 10 Part C (`orbit-cli` and image-tile demo script).

## 2027-01-01: Task 10 Part C and fixes
- Fixed: worker clamped custom tasks to 1 KB output and 500M fuel; `/result` accepted custom-task answers; a failed write during lease left a block without a timer.
- Added `orbit-cli`, `image-demo.ps1`, `--max-memory-mb` (default 128).
- The timer fix has no fault-injection test yet. `image-demo.ps1` not yet run on Windows.

## 2027-01-01 — Task 11 Part A: `orbit-sim` load simulator and baseline measurements
- **Change:** Added measurement-only instrumentation to `orbit-coordinator` (`coordinator/src/lib.rs`: lock-free `CoordinatorMetrics`, `TimedLockGuard`, `timed_disk`, `MetricsSnapshot`, protected `GET /metrics` — zero changes to locking scope, transactions, `synchronous=FULL`, or state rules). Added workspace member `sim` (`orbit-sim`, zero new external crates) talking to a real release-built `orbit-coordinator` over HTTP using `orbit_worker::http::HttpClient`, distinct device names, precomputed `orbit_montecarlo::run_block` hits, 3 jobs x 1,000 blocks created before timing (creation time measured separately), 3 runs/scenario reporting median, `audit=10%` and `0%` (1, 10, 50, 200 workers), plus `200 workers x 1 s with real heartbeats`. Added `metrics_route_requires_token_and_records_timing` in `coordinator/tests/coordinator.rs`. Saved full benchmark results and laptop specs to `docs/BENCH.md`.
- **Benchmark summary (medians, 27/27 runs `SUCCEEDED`, 0 errors, exact matching `hits`):**
  - `audit10-w1-fast`: `38.11 tasks/s`, `create=7,414 ms`, `p95=31.3 ms`, `lock_held=58.9%`, `disk_in_lock=58.4%`, `audit=2.00 s (301)`
  - `audit10-w10-fast`: `57.23 tasks/s`, `create=8,113 ms`, `p95=168.4 ms`, `lock_held=93.5%`, `disk_in_lock=93.0%`, `audit=2.23 s (301)`
  - `audit10-w50-fast`: `61.15 tasks/s`, `create=6,636 ms`, `p95=626.3 ms`, `lock_held=94.8%`, `disk_in_lock=94.2%`, `audit=1.93 s (271)`
  - `audit10-w200-fast`: `70.01 tasks/s`, `create=6,517 ms`, `p95=2,348.4 ms`, `lock_held=95.0%`, `disk_in_lock=94.3%`, `audit=1.76 s (292)`
  - `audit0-w1-fast`: `38.96 tasks/s`, `create=6,225 ms`, `p95=32.4 ms`, `lock_held=58.8%`, `disk_in_lock=58.5%`
  - `audit0-w10-fast`: `60.17 tasks/s`, `create=6,780 ms`, `p95=132.5 ms`, `lock_held=94.8%`, `disk_in_lock=94.2%`
  - `audit0-w50-fast`: `61.08 tasks/s`, `create=6,775 ms`, `p95=662.7 ms`, `lock_held=94.7%`, `disk_in_lock=94.1%`
  - `audit0-w200-fast`: `67.89 tasks/s`, `create=6,333 ms`, `p95=2,494.2 ms`, `lock_held=95.1%`, `disk_in_lock=94.4%`
  - `audit10-w200-1000ms-hb`: `59.47 tasks/s`, `create=6,320 ms`, `run=50.45 s`, `p95=1,687.7 ms` (`hb=1,055.4 ms`), `lock_held=92.2%`, `disk_in_lock=91.4%`, `audit=2.29 s (325)`
- **Test result:** `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` all passed across all workspace crates with zero warnings.
  - `orbit-coordinator`: 2 (`audit.rs`) + 17 (`coordinator.rs`, including `metrics_route_requires_token_and_records_timing`) + 7 (`custom_tasks.rs`) passed.
  - `orbit-core`: 14 unit tests + `properties.rs` passed.
  - `orbit-montecarlo`: 1 passed.
  - `orbit-sandbox`: 1 (`cache.rs`) + 4 (`sandbox.rs`) passed.
  - `orbit-sdk`: 3 (`examples.rs`) passed.
  - `orbit-storage`: 2 unit tests + 2 (`crash.rs`) + 5 (`storage.rs`) passed.
  - `orbit-worker`: 3 unit tests + 3 (`custom_tasks.rs`) + 1 (`large_output.rs`) + 1 (`limits.rs`) + 2 (`worker.rs`) passed.
- **Decisions & findings:**
  - Every 3,000-block run executes exactly `21,006` separate SQLite write transactions (`synchronous=FULL`) while holding `CoordinatorInner`'s mutex (`2` per lease + `5` per completion + `6` to finish 3 jobs). Disk time inside the lock consumes `91.4–94.4%` of total wall-clock run time at 10–200 workers (~99.2% of lock hold time), capping throughput at `~60–70 tasks/s` and driving linear p95 growth.
  - Spot checks run outside the lock and total only `1.76–2.29 s` (`~6.0–7.4 ms` avg); `audit=10%` vs `0%` shows no meaningful throughput difference.
  - Job creation (`3 x 1,000` blocks) takes `~6.2–8.1 s` because each `AddTask` event commits in its own transaction.
  - **Unfinished:** Task 11 Part B (optimizations) intentionally not started.
