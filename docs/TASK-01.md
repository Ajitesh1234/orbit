# Task 01: the `core` crate (state rules)

Create a Cargo workspace with one member, `core` (name the package `orbit-core`, because `core` clashes with Rust's built-in library). Use `resolver = "3"` (matches Edition 2024). Pure logic only: no network, database, async or clock reading.

## Allowed moves (anything else returns an error)

Job: DRAFT→READY→RUNNING→ASSEMBLING→SUCCEEDED
- DRAFT → READY requires at least one task
- JobStart allowed only from READY; JobResume allowed only from SUSPENDED
- RUNNING → ASSEMBLING only when every task is COMMITTED
- DRAFT, READY, RUNNING, ASSEMBLING, SUSPENDED → CANCELLING → CANCELLED
- READY, RUNNING, ASSEMBLING → SUSPENDED or FAILED
- SUSPENDED → RUNNING
- End states: SUCCEEDED, CANCELLED, FAILED

Task: BLOCKED→PENDING→ACTIVE→COMMITTED
- Added only in DRAFT, with a list of dependency tasks (must already exist, so no cycles)
- BLOCKED → PENDING happens automatically in the same change when its last dependency is COMMITTED (no manual UnblockTask event)
- Attempt leasing allowed only while the job is RUNNING (moves PENDING → ACTIVE) and stops once the task has 10 failed attempts
- ACTIVE → PENDING when the task's last live attempt ends (in the same change)
- PENDING → COMMITTED (late result)
- BLOCKED, PENDING, ACTIVE → CANCELLED
- PENDING, ACTIVE → FAILED only while the job is RUNNING, after 10 failed attempts (REJECTED or EXPIRED, each attempt counted at most once; ABANDONED does not count) AND with none live; also fails the job
- End states: COMMITTED, FAILED, CANCELLED

Attempt: LEASED→RUNNING→UPLOADED→VERIFYING→ACCEPTED
- LEASED, RUNNING → EXPIRED
- EXPIRED → UPLOADED (late result)
- VERIFYING → REJECTED
- LEASED, RUNNING, UPLOADED, VERIFYING, EXPIRED → SUPERSEDED or ABANDONED
- End states: ACCEPTED, REJECTED, SUPERSEDED, ABANDONED

Live attempts are LEASED, RUNNING, UPLOADED, VERIFYING. Open (unfinished) attempts are live attempts plus EXPIRED.

## Engine
One `apply(state, event) -> Result<Changes, Error>` function. Keep `State` fields private. `Changes` carries the state version, and `apply_to` rejects stale or repeated `Changes`. A failed event changes nothing.

- Commit succeeds only if the job is RUNNING, the target attempt is VERIFYING, and the task has no accepted attempt; in the same step it accepts the attempt, commits the task, marks the task's other open attempts SUPERSEDED (the only way attempts become SUPERSEDED), and unblocks any BLOCKED dependent tasks whose dependencies are all now COMMITTED.
- When a task's last live attempt ends (expired, rejected, or abandoned), move the task ACTIVE → PENDING in the same change.
- When a task fails (10 REJECTED/EXPIRED attempts counted once each, ABANDONED excluded, no live attempts, job RUNNING), fail the job in the same change.
- When a job is cancelled (`→ CANCELLING`) or fails (`→ FAILED`), the same change cancels unfinished tasks and marks their open attempts ABANDONED. Tasks are cancelled only when the job is cancelled or fails (never individually while the job continues).

## Tests
Unit tests for every allowed and forbidden move and every rule above (including stale/repeated `Changes`). `proptest` with random event sequences generating mostly valid events, proving that commits, cancels, and late results actually happen, and checking after every event:
- at most one ACCEPTED attempt per task, and a committed result never changes
- end states never change
- nothing commits after a cancel
- a REJECTED or ABANDONED attempt never commits
- a SUCCEEDED job has all tasks COMMITTED
- every ACTIVE task has a live attempt
- a finished job has no open attempts
- a RUNNING job never has a CANCELLED or FAILED task

Out of scope: audits (two matching results), credits, leases timing, database.
