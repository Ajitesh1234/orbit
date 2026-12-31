# Task 06 Progress (Part A)

## Done
- `coordinator/src/index.html`: self-contained HTML page with inline CSS/JS (memory-only token, seed/blocks form, job list with status/progress bar/`pi`/Cancel, 2 s refresh, clear `401` and unreachable-server messages, `textContent` only — no `innerHTML` or browser storage).
- `coordinator/src/lib.rs`: added `GET /jobs` (latest 20 jobs, newest first, sharing `build_job_status` with `GET /jobs/{id}`) and public `GET /` via `include_str!("index.html")`; all other routes remain behind bearer-token auth.
- `worker/src/lib.rs`: added one-line UTC timestamped lifecycle logging (starts, gets block, finishes, drops/abandons, loses server, reconnects, stops; never prints token) plus `utc_timestamp_formatting` unit test.
- `coordinator/tests/coordinator.rs`: added `GET /jobs` to auth check and added `index_is_public_and_get_jobs_requires_token_newest_first`.
- `docs/LOG.md`: added Task 06 Part A entry with full test results.
- Verified `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all exit `0` across all 6 crates.

## Next
- Task 06 Part B (only if asked): `GET /workers` (name, seconds since last seen, current job and block; kept in memory) and workers table on the page.
- Deferred Task 05 tests: wrong wasm hash refused, Stop abandons + exits within 2 s when server unreachable, server restart mid-job survived by worker, sandbox failure abandons + waits.

## Failing
- None. All checks pass.
