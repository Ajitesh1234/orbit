# Task 01: the `core` crate (state rules)

Create a Cargo workspace with one member, `core` (name the package `orbit-core`, because `core` clashes with Rust's built-in library). Pure logic only: no network, database, async or clock reading.

## Allowed moves (anything else returns an error)

Job: DRAFT→READY→RUNNING→ASSEMBLING→SUCCEEDED
- DRAFT, READY, RUNNING, ASSEMBLING, SUSPENDED → CANCELLING → CANCELLED
- READY, RUNNING, ASSEMBLING → SUSPENDED or FAILED
- SUSPENDED → RUNNING
- End states: SUCCEEDED, CANCELLED, FAILED

Task: BLOCKED→PENDING→ACTIVE→COMMITTED
- ACTIVE → PENDING (no live attempt left)
- PENDING → COMMITTED (late result)
- BLOCKED, PENDING, ACTIVE → CANCELLED
- PENDING, ACTIVE → FAILED (attempt limit 10)
- End states: COMMITTED, FAILED, CANCELLED

Attempt: LEASED→RUNNING→UPLOADED→VERIFYING→ACCEPTED
- LEASED, RUNNING → EXPIRED
- EXPIRED → UPLOADED (late result)
- VERIFYING → REJECTED
- LEASED, RUNNING, UPLOADED, VERIFYING, EXPIRED → SUPERSEDED or ABANDONED
- End states: ACCEPTED, REJECTED, SUPERSEDED, ABANDONED

## Engine
One `apply(state, event) -> Result<changes, Error>` function. A failed event changes nothing. Commit succeeds only if the job is RUNNING and the task has no accepted attempt; it also marks the other attempts SUPERSEDED in the same step.

## Tests
Unit tests for every allowed and forbidden move. `proptest` with random event sequences, checking after every event:
- at most one ACCEPTED attempt per task, and a committed result never changes
- end states never change
- nothing commits after a cancel
- a REJECTED or ABANDONED attempt never commits

Out of scope: audits (two matching results), credits, leases timing, database.
