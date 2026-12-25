# Orbit: rules for the coding agent

Orbit shares idle computers safely: one Rust coordinator, workers that connect outward, tasks as deterministic WebAssembly, checked results, earned credits. Full details: `docs/SPEC.md`.

## How to work
- Do only the task file you are given. Do not add features, crates or folders it does not need.
- Read only the parts of `docs/SPEC.md` the task needs (saves quota).
- Show a short plan and wait for approval before writing code.
- Never run `git commit` or `git push`. The owner does all GitHub work.
- Done means `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` all pass. Show the output.
- No stubs, fake data or hard-coded results presented as working. Say what is unfinished.
- Never weaken or delete a test to make it pass.
- Pin dependency versions. Commit `Cargo.lock`.
- After the task, explain the code in plain words so the owner can defend it to judges.
- Add to `docs/LOG.md`: date, change, test result, decision (needed later for the paper).

## Rules the system must never break
1. Only the coordinator changes job state.
2. A task has at most one committed result, and it never changes.
3. Nothing is committed before the coordinator hashes and checks the exact bytes it publishes.
4. The owner's limits and stop button are enforced locally and cannot be raised remotely.
5. No ID or session from before a database restore is accepted.
6. Work is made of fixed blocks with fixed seeds, so task size never changes the result.
7. Credits are whole numbers (milli-credits), double-entry, never negative.

## Layout
`proto/ core/ coordinator/ worker/ sandbox/ storage/ templates/ sim/ dashboard/`
