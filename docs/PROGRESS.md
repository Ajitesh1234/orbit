# Task 10 Progress (Part B Complete)

## Done
- Part A complete (SDK, `orbit.input_len`, grayscale/primes/wordcount examples, tests, README, LOG).
- Part B complete:
  - `docs/TASK-10.md`: updated with all approved Part B rules.
  - `sandbox/src/lib.rs`: added `validate_module(wasm: &[u8])` (only `orbit.{input_len, read_input, write_output}` imports, exact signatures, exports `memory` & `run: () -> ()`).
  - `storage/src/lib.rs`: added backwards-compatible `modules`, `generic_job_settings`, `task_inputs`, `task_failures`, and `attempt_leases` tables & helpers.
  - `coordinator/Cargo.toml` & `coordinator/src/lib.rs`: `POST /modules`, `GET /modules/{sha256}`, generic `POST /jobs`, `GET /jobs/{id}/inputs/{task}`, `GET /jobs/{id}/results/{task}`, `POST /work/{job}/{attempt}/output`, `POST /work/{job}/{attempt}/fail`, explicit `DefaultBodyLimit`s, shared `device` failure counting & blocking, `max_memory_bytes` lease filter, exact-byte spot checks (trap -> reject/block, never 500), device ownership checks (`403`), idempotent `/fail`, `tick()` & restart failure retry.
  - `worker/src/http.rs`, `worker/src/lib.rs`, `worker/src/main.rs`: generic task execution, shared `device` across `--threads`, `max_memory_bytes`, local limit clamping, `/output`, `/fail` on sandbox errors, `/abandon` on Stop/pause.
  - `coordinator/tests/custom_tasks.rs`: 7 integration tests all passing.
  - `worker/tests/custom_tasks.rs`: 3 end-to-end tests all passing.
  - `docs/LOG.md`: added Task 10 Part B entry with full test results.
  - Verified `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all exit `0` across all 10 workspace crates (zero new external crates).

## Next
- Task 10 Part C (not started): `orbit-cli` (`submit`, `status`, `results`) and image-tile demo script.

## Failing
- None. All checks pass.
