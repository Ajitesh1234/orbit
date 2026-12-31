# Task 05 Progress (Part A)

## Done
- `coordinator/src/lib.rs`: skip jobs whose saved `wasm_sha256` differs from the loaded wasm file during `lease_work`.
- `coordinator/tests/coordinator.rs`: added `job_with_mismatched_wasm_hash_is_never_leased`.
- `Cargo.toml`: `"worker"` workspace member added.
- `worker/Cargo.toml`: package `orbit-worker` reusing locked pins (added locked `axum = "=0.8.4"` to `[dev-dependencies]`).
- `worker/src/http.rs`: minimal HTTP/1.1 client with bearer auth, timeouts, `Content-Length`, and chunked decoding (fixed `clippy::let_and_return`).
- `worker/src/lib.rs`: basic worker loop (lease, wasm download + SHA-256 check, heartbeat, blocking sandbox run with fixed limits, submit result with retries, abandon on failure/shutdown).
- `worker/src/main.rs`: CLI (`--server`, `--name`, optional `--pause-ms`, `ORBIT_TOKEN`, Ctrl+C shutdown signal).
- `worker/tests/worker.rs`: `three_workers_finish_job_matching_run_block` integration test.
- Verified `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all exit `0` across all 6 crates.

## Next (Part B — not started)
- Review 1 scenario test: three worker processes, one killed while holding a block; job still succeeds with the correct result.
- Wrong wasm hash refused test.
- Stop (Ctrl+C / shutdown) abandons the current attempt and exits within 2 s even if server is unreachable test.
- Server restart mid-job survived by worker test.
- Sandbox failure abandons attempt and waits before leasing again test (if not bundled).
- Update `docs/LOG.md`.
- Add LAN run commands for one coordinator and three workers to `README.md`.

## Failing
- None. All checks pass.
