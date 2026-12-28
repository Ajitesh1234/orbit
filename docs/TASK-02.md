# Task 02: the `storage` crate (survive a restart)

Add workspace member `storage` (package `orbit-storage`): SQLite through `sqlx`, pinned exactly. No web server, worker, credits or result files yet.

## Design: an event log
- Do not store the state itself. Store every accepted event, one row each: `job_id`, `version`, `format` (start at 1), `event` (JSON). Primary key `(job_id, version)`.
- Maintain a `jobs` table (`job_id`, `head_version`), updated in the same transaction as the event insert.
- Creating a job is explicit; loading an unknown `job_id` returns `NotFound`.
- Load a job by replaying its rows in order through `orbit_core::apply`. Loading fails if the events do not end exactly at `head_version`.
- `orbit-core` may gain `serde` derives. It gets no other new dependency and no rule changes.

## Rules
- Settings: `journal_mode=WAL`, `synchronous=FULL`, a busy timeout.
- Order: `apply` in memory, write the row, commit the transaction, only then `apply_to` the cached state and return success.
- A rejected event or a failed write changes neither the database nor memory.
- If `COMMIT` returns an error, the result is unknown: the handle must reload before it accepts another event.
- A second writer with old state gets a `Conflict` error from the primary key, and can reload.
- A missing version, unknown `format`, bad JSON or a replay error makes loading fail loudly. Never skip a row.
- IDs that do not fit SQLite's signed 64-bit integer are rejected, not wrapped.

## Tests
- Close and reopen: the loaded state equals the old one, for several jobs in one file.
- Random event sequences (a few hundred): after reload, state is equal.
- Rejected events add no rows.
- Two handles on one file: the stale one gets `Conflict` and nothing is corrupted.
- Damaged data (deleted middle row, bad JSON) refuses to load.
- Crash test: a child process writes events and reports each success; the parent kills it at random moments; after reopening, every reported event is present and replay works. Repeat at least 50 times. The test must prove the child was still writing when killed and that the counted runs saved at least some events (a run where nothing was written does not count).

Note in `docs/LOG.md`: killing a process does not prove safety against power loss.
