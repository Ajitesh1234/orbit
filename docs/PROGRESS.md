# Task 10 Progress (Part A Complete)

## Done
- `sandbox/src/lib.rs`: added host import `orbit.input_len() -> u32` (no other new powers).
- `sandbox/tests/sandbox.rs`: added `input_len_returns_exact_length` (0, 5, and 257 bytes).
- `Cargo.toml`: added `sdk`, `examples/grayscale`, `examples/primes`, `examples/wordcount`.
- `sdk/Cargo.toml` and `sdk/src/lib.rs`: created `orbit-sdk` with zero external deps and `orbit_sdk::task!(f)`.
- `examples/grayscale`: PPM `P6` (maxval 255) to `P5` grayscale example with checked math (`as_chunks::<3>()`) and strict header/length validation.
- `examples/primes`: prime count in inclusive `[start, end]` example (`end < start` -> 0, exact 16-byte input validation, overflow-safe `u64` math).
- `examples/wordcount`: UTF-8 word count example (rejects non-UTF-8 input).
- `sdk/tests/examples.rs`: byte-for-byte native vs sandbox tests and bad-input failure tests for all three examples (missing-wasm message includes exact build command).
- `README.md`: added exact command to build the three example `.wasm` modules before `cargo test`.
- `docs/LOG.md`: added Task 10 Part A entry with full test results.
- Verified `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test -- --nocapture` all exit `0` across all 10 workspace crates (zero new external crates).

## Next
- Task 10 Part B (not started): `POST /modules`, generic `POST /jobs`, worker arbitrary-task support, `GET /jobs/{id}/results/{task}`, exact-byte spot checks, HTTP body limits.
- Task 10 Part C (not started): `orbit-cli` and image-tile demo script.

## Failing
- None. All checks pass.
