# Task 11: many computers

Known problem: on a 12-core laptop, 1000 blocks took 21.8 s with 1 thread and 12.7 s with 12. The server is the likely limit: prove it before changing it.

## Part A: measure
Crate `sim`: 1, 10, 50 and 200 fake workers against a real coordinator. Report tasks per second, slowest 5% request time, and where time goes. Save to `docs/BENCH.md`.

## Part B: fix
Fix the measured bottleneck (likely: one lock and one disk sync per event). Consider grouping events into one transaction and leasing several tasks at once. Keep `synchronous=FULL`, every state rule and the crash test. Report before and after in `docs/BENCH.md`.
