# Orbit roadmap

**Promise:** safely run almost any split-up job on computers that people are still using, with results you can check.

## Scoreboard (measure; never claim without numbers)
Set-up time for a new laptop, owner slowdown, false results accepted, recovery time after a disconnect, tasks per second at 1/10/50/200 workers. Compare with BOINC and Ray on the same machines and workloads.

## Order
1. TASK-10: bring your own task
2. TASK-11: scale to many computers
3. TASK-12: identity and encryption (required before any internet use)
4. TASK-13: trust and receipts
5. Later: credits and owner report, desktop app, DAG jobs, backup and restore, CI

## Rules for every task
- All rules in AGENTS.md apply. One part at a time; update PROGRESS.md after each file; stop at the end of the part.
- Keep every existing test and `demo-test.ps1`, `limits-test.ps1`, `speed-test.ps1` working.
- New ideas go in `docs/IDEAS.md` with: problem, how to measure it, known prior work with a link. Do not build them without approval.
- Do not call anything new or unique. Spot-checking, backtracking, blacklisting and credibility-based checking date to Sarmenta (2001); cite it.
