# Task 05 Progress

## Done
- `coordinator/src/lib.rs`: skip jobs whose saved `wasm_sha256` differs from the loaded wasm file during `lease_work`.
- `coordinator/tests/coordinator.rs`: added `job_with_mismatched_wasm_hash_is_never_leased`.
- `Cargo.toml`: `"worker"` workspace member added.
- `worker/Cargo.toml`: package `orbit-worker` reusing locked pins (workspace path dev-deps `orbit-core`, `orbit-storage`, `orbit-coordinator`, `orbit-montecarlo`, plus locked `axum = "=0.8.4"` and `tempfile = "=3.27.0"`).
- `worker/src/http.rs`: minimal HTTP/1.1 client with bearer auth, timeouts, `Content-Length`, and chunked decoding.
- `worker/src/lib.rs`: worker loop (lease, wasm download + SHA-256 check, heartbeat, blocking sandbox run with fixed limits, submit result with retries, abandon on failure/shutdown).
- `worker/src/main.rs`: CLI (`--server`, `--name`, optional `--pause-ms`, `ORBIT_TOKEN`, Ctrl+C shutdown signal).
- `worker/tests/worker.rs`: `three_workers_finish_job_matching_run_block` and `three_worker_processes_survive_killed_worker_mid_block` both pass.
- `README.md`: exact LAN commands for one coordinator and three workers (PowerShell and Bash).
- `docs/LOG.md`: added Task 05 entry with full test results and unfinished items.
- Verified `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all exit `0` across all 6 crates.

## Next (unfinished Task 05 tests — not requested in this turn)
- Wrong wasm hash refused by the worker test.
- Stop (Ctrl+C / shutdown) abandons the current attempt and exits within 2 s even if server is unreachable test.
- Server restart mid-job survived by worker test.
- Sandbox failure abandons attempt and waits before leasing again test.

## Failing
- None. All checks pass.
