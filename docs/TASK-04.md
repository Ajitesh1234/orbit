# Task 04: the coordinator

Add workspace member `coordinator` (package `orbit-coordinator`): one `axum` server over `orbit-storage`. Keep all existing version pins. No worker program, TLS, credits, audits or UI. Workers use HTTP/JSON for now (the spec's gRPC comes later; note this in LOG).

## Start-up
`--db`, `--wasm` (the Monte Carlo file), `--listen` (default `127.0.0.1:7000`). Token from env `ORBIT_TOKEN`; refuse to start without it. Every route needs it.

## Routes
- `POST /jobs {seed, blocks}` (1 to 1000 blocks): one task per block. Returns the job id only after the job is RUNNING.
- `GET /jobs/{id}`: status, committed and total tasks, and when SUCCEEDED: hits, samples, pi.
- `POST /jobs/{id}/cancel`
- `POST /work/lease {worker}`: job, task, attempt, seed, block, wasm SHA-256, lease seconds; or 204.
- `POST /work/{job}/{attempt}/heartbeat`: first one starts the attempt, later ones extend it. 410 means stop.
- `POST /work/{job}/{attempt}/result {hits}`
- `POST /work/{job}/{attempt}/abandon` (owner's Stop button: frees the block at once and does not count as a failure)
- `GET /wasm/{sha256}`

## Rules
- All job changes go through one writer and `JobHandle::apply`. On `Conflict` or `ReloadRequired`, reload.
- Lease only `PENDING` tasks, lowest job ID and task ID first, so two workers are not given the same block.
- Lease 30 s, heartbeat 5 s, both configurable. Coordinator clock only. Expiry runs in a `tick(now)` function that tests call directly. `tick(now)` expires `LEASED`/`RUNNING` attempts and abandons `UPLOADED`/`VERIFYING` attempts past their deadline so a failed write cannot leave a task stuck.
- Result: reject hits above 1,000,000. Hash the 8 little-endian bytes (SHA-256), save the bytes **before** any state change, then commit that hash. A repeated upload resumes from the attempt's current state. The total uses only accepted attempts.
- Late result from an EXPIRED attempt counts if the task is uncommitted. Repeating an upload with the same value returns success and changes nothing; a repeated upload with a different value gets 409. A superseded or cancelled attempt gets 409.
- After every change and at start-up: fail a task with 10 failures and no live attempt; when all tasks are committed, assemble and succeed.
- Restart: LEASED and RUNNING attempts get a fresh deadline; UPLOADED and VERIFYING are abandoned. Jobs still DRAFT or READY are cancelled.
- `tick(now)`: remove a deadline only after its change is saved; one job's error must not skip the others. Run the fail/assemble/succeed checks for every unfinished job so a failed final write is retried.
- `create_job`: advance `next_job_id` before writing the new job.
- `orbit-storage` may gain: job settings (seed, blocks, wasm hash), saved result bytes, and listing jobs.

## Do it in two steps, each passing all checks
1. Routes, scheduling, expiry. Tests: a full job with fake workers matches the direct sum of `run_block`; a silent worker's block is redone; duplicate upload counted once; cancel; 10 failures fails the job; missing or wrong token gets 401.
2. Restart recovery. Test: stop the server mid-job, start it on the same database, finish, same answer.

Record in `docs/LOG.md`: a lying worker is not yet detected, and traffic is not encrypted (trusted LAN only).
