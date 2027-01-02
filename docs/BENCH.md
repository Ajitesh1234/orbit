# Orbit Benchmark Results (Task 11, Part A — Baseline Measurement)

Measured **before** any batching, multi-lease, or locking optimizations.
All runs keep `SQLite WAL` with `synchronous=FULL`, every state rule, and one coordinator process serving real HTTP/1.1 requests.

## Machine & Toolchain

- **CPU:** 12th Gen Intel(R) Core(TM) i5-1235U (10 cores / 12 logical processors, ~2.5 GHz nominal)
- **RAM:** 7.68 GiB usable (8 GB installed)
- **Storage:** Kioxia 512 GB NVMe SSD (`NVMe KBG50ZNV512G KIOAN00`)
- **OS:** Windows Build `26300.10251` (`DisplayVersion 26H2`)
- **Rust:** `rustc 1.101.0 (4fe83d837 2026-12-22)`, `cargo 1.101.0 (6b5fa4792 2026-12-16)`

## Build & Run Commands

```powershell
cargo build --release -p orbit-coordinator -p orbit-sim
.\target\release\orbit-sim.exe --out bench-part-a.json
```

(The raw JSON was written to the session scratch directory to avoid leaving extra files in the repo.)

## Methodology

- **Workload:** 3 Monte Carlo jobs × 1,000 blocks each (`seeds = [101, 202, 303]`, 3,000 tasks total per run).
- **Pre-timing setup:** Each run spawns a fresh release-built `orbit-coordinator.exe` with a fresh temporary SQLite database on `127.0.0.1` (random free port). The 3 jobs are created **before** timing starts; total creation time for all 3 jobs (`POST /jobs` × 3) is reported separately (`create_ms`).
- **Workers:** Simulated workers use `orbit_worker::http::HttpClient` (HTTP/1.1, `Connection: close`, 30 s timeout), each with its own worker name (`sim-worker-N`) and distinct device name (`sim-dev-N`).
- **Correct results:** Expected `hits` for every `(seed, block)` are precomputed via `orbit_montecarlo::run_block` before runs begin, so simulated worker CPU time does not pollute coordinator timing and spot checks never block a device.
- **Scenarios:**
  - `audit=10%`: 1, 10, 50, 200 workers, 0 ms fake work, no heartbeats.
  - `audit=0%`: 1, 10, 50, 200 workers, 0 ms fake work, no heartbeats.
  - `audit=10%`, 200 workers, **1 s work per block with real heartbeats** (first heartbeat sent immediately after lease at `t = 0`, matching `orbit-worker`; `heartbeat_secs = 5`, so 1 heartbeat per block).
- **Repeats & pass/fail rule:** Every scenario runs **3 times**. Tables report the **middle (median)** run sorted by `tasks/s`. Any run where any job does not reach `SUCCEEDED` (with exact expected `hits`) is marked `FAILED` with no speed. All 27 of 27 runs reached `SUCCEEDED` with exact matching `hits` and `0` HTTP/network errors.
- **Metrics definitions (collected lock-free via `GET /metrics` before/after timed window):**
  - `wait_s` (`wait_n`, `wait_avg_ms`): Sum of time workers spent waiting on the single coordinator mutex (`self.inner.lock().await`). **Not shown as a % of run time** because summed across concurrent workers it exceeds wall time.
  - `held_s (%)`: Sum of time the coordinator held the mutex, and its share of wall-clock `run_s`.
  - `disk_lock_s (%)`: Sum of time spent inside SQLite calls while holding the mutex, and its share of wall-clock `run_s`.
  - `disk_tot_s (n)`: Sum and count of all SQLite calls (inside and outside the mutex).
  - `audit_s (n, avg_ms)`: Sum, count, and mean duration of `spawn_blocking(|| orbit_sandbox::run(...))` spot checks (executed **outside** the mutex).
  - `p95_ms`: Nearest-rank 95th percentile request latency across all worker requests (and separately for `lease`, `heartbeat`, `result`).

## Median Results (3 runs per scenario)

| Scenario | Median run | Tasks/s | Create (ms) | Run (s) | Overall p95 (ms) | Lease p95 (ms) | HB p95 (ms) | Result p95 (ms) | Errors | Lock wait sum (s) | Lock wait avg (ms) | Lock held (s, % of run) | Disk in lock (s, % of run) | Disk total (s, ops) | Audit (s, n, avg ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `audit10-w1-fast` | 1 | 38.11 | 7,414 | 78.71 | 31.3 | 25.5 | — | 35.7 | 0 | 0.38 | 0.04 | 46.33 (58.9%) | 46.00 (58.4%) | 46.00 (21,006) | 2.00 (301, 6.65 ms) |
| `audit10-w10-fast` | 2 | 57.23 | 8,113 | 52.42 | 168.4 | 99.9 | — | 188.4 | 0 | 445.87 | 47.61 | 49.02 (93.5%) | 48.73 (93.0%) | 48.73 (21,006) | 2.23 (301, 7.40 ms) |
| `audit10-w50-fast` | 2 | 61.15 | 6,636 | 49.06 | 626.3 | 342.9 | — | 780.4 | 0 | 2,373.15 | 252.22 | 46.51 (94.8%) | 46.20 (94.2%) | 46.20 (21,006) | 1.93 (271, 7.13 ms) |
| `audit10-w200-fast` | 1 | 70.01 | 6,517 | 42.85 | 2,348.4 | 1,275.5 | — | 2,727.8 | 0 | 8,488.65 | 857.35 | 40.69 (95.0%) | 40.41 (94.3%) | 40.41 (21,006) | 1.76 (292, 6.02 ms) |
| `audit0-w1-fast` | 2 | 38.96 | 6,225 | 77.01 | 32.4 | 27.1 | — | 36.4 | 0 | 0.19 | 0.02 | 45.30 (58.8%) | 45.02 (58.5%) | 45.02 (21,006) | 0.00 (0, —) |
| `audit0-w10-fast` | 3 | 60.17 | 6,780 | 49.86 | 132.5 | 94.1 | — | 138.7 | 0 | 412.44 | 45.51 | 47.29 (94.8%) | 46.99 (94.2%) | 46.99 (21,006) | 0.00 (0, —) |
| `audit0-w50-fast` | 1 | 61.08 | 6,775 | 49.11 | 662.7 | 476.7 | — | 697.3 | 0 | 2,379.45 | 260.73 | 46.51 (94.7%) | 46.20 (94.1%) | 46.20 (21,006) | 0.00 (0, —) |
| `audit0-w200-fast` | 2 | 67.89 | 6,333 | 44.19 | 2,494.2 | 1,492.7 | — | 2,609.3 | 0 | 8,763.83 | 931.23 | 42.01 (95.1%) | 41.73 (94.4%) | 41.73 (21,006) | 0.00 (0, —) |
| `audit10-w200-1000ms-hb` | 2 | 59.47 | 6,320 | 50.45 | 1,687.7 | 1,031.3 | 1,055.4 | 2,317.0 | 0 | 9,090.84 | 701.35 | 46.50 (92.2%) | 46.12 (91.4%) | 46.12 (21,006) | 2.29 (325, 7.03 ms) |

Request counts for median runs (`lease / heartbeat / result`):
- `audit10-w1-fast`: `3,000 / 0 / 3,000`
- `audit10-w10-fast`: `3,012 / 0 / 3,000`
- `audit10-w50-fast`: `3,089 / 0 / 3,000`
- `audit10-w200-fast`: `3,566 / 0 / 3,000`
- `audit0-w1-fast`: `3,000 / 0 / 3,000`
- `audit0-w10-fast`: `3,012 / 0 / 3,000`
- `audit0-w50-fast`: `3,077 / 0 / 3,000`
- `audit0-w200-fast`: `3,366 / 0 / 3,000`
- `audit10-w200-1000ms-hb`: `3,586 / 3,000 / 3,000`

*(Extra `lease` requests above 3,000 are `204 No Content` polls near the end of the run while the last tasks are still in flight.)*

## All Individual Runs (27 / 27 `SUCCEEDED`, 0 errors)

| Scenario | Run | Tasks/s | Create (ms) | Run (s) | p95 (ms) | Lock wait sum (s) | Lock held (s, %) | Disk in lock (s, %) | Audit (s, n) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `audit10-w1-fast` | 1 | 38.11 | 7,414 | 78.71 | 31.3 | 0.38 | 46.33 (58.9%) | 46.00 (58.4%) | 2.00 (301) |
| `audit10-w1-fast` | 2 | 39.05 | 7,973 | 76.82 | 28.2 | 0.83 | 48.14 (62.7%) | 47.75 (62.2%) | 2.42 (309) |
| `audit10-w1-fast` | 3 | 37.70 | 6,402 | 79.58 | 31.8 | 0.46 | 46.55 (58.5%) | 46.21 (58.1%) | 2.01 (292) |
| `audit10-w10-fast` | 1 | 52.15 | 5,815 | 57.53 | 189.3 | 484.99 | 54.74 (95.1%) | 54.45 (94.7%) | 1.93 (301) |
| `audit10-w10-fast` | 2 | 57.23 | 8,113 | 52.42 | 168.4 | 445.87 | 49.02 (93.5%) | 48.73 (93.0%) | 2.23 (301) |
| `audit10-w10-fast` | 3 | 61.69 | 6,082 | 48.63 | 137.0 | 399.74 | 46.14 (94.9%) | 45.86 (94.3%) | 2.20 (295) |
| `audit10-w50-fast` | 1 | 61.10 | 6,758 | 49.10 | 673.3 | 2,373.26 | 46.54 (94.8%) | 46.23 (94.2%) | 2.60 (306) |
| `audit10-w50-fast` | 2 | 61.15 | 6,636 | 49.06 | 626.3 | 2,373.15 | 46.51 (94.8%) | 46.20 (94.2%) | 1.93 (271) |
| `audit10-w50-fast` | 3 | 61.67 | 6,588 | 48.64 | 658.4 | 2,361.35 | 46.07 (94.7%) | 45.77 (94.1%) | 2.23 (315) |
| `audit10-w200-fast` | 1 | 70.01 | 6,517 | 42.85 | 2,348.4 | 8,488.65 | 40.69 (95.0%) | 40.41 (94.3%) | 1.76 (292) |
| `audit10-w200-fast` | 2 | 70.43 | 6,038 | 42.59 | 2,309.2 | 8,431.28 | 40.43 (94.9%) | 40.15 (94.3%) | 1.58 (299) |
| `audit10-w200-fast` | 3 | 64.54 | 6,411 | 46.48 | 2,773.5 | 9,208.64 | 44.24 (95.2%) | 43.95 (94.6%) | 1.59 (296) |
| `audit0-w1-fast` | 1 | 40.24 | 6,019 | 74.55 | 32.7 | 0.15 | 44.16 (59.2%) | 43.89 (58.9%) | 0.00 (0) |
| `audit0-w1-fast` | 2 | 38.96 | 6,225 | 77.01 | 32.4 | 0.19 | 45.30 (58.8%) | 45.02 (58.5%) | 0.00 (0) |
| `audit0-w1-fast` | 3 | 38.21 | 6,746 | 78.52 | 33.5 | 0.23 | 47.20 (60.1%) | 46.91 (59.7%) | 0.00 (0) |
| `audit0-w10-fast` | 1 | 61.08 | 6,758 | 49.12 | 132.5 | 410.58 | 46.59 (94.9%) | 46.30 (94.3%) | 0.00 (0) |
| `audit0-w10-fast` | 2 | 57.90 | 6,714 | 51.81 | 140.1 | 438.07 | 49.19 (94.9%) | 48.89 (94.4%) | 0.00 (0) |
| `audit0-w10-fast` | 3 | 60.17 | 6,780 | 49.86 | 132.5 | 412.44 | 47.29 (94.8%) | 46.99 (94.2%) | 0.00 (0) |
| `audit0-w50-fast` | 1 | 61.08 | 6,775 | 49.11 | 662.7 | 2,379.45 | 46.51 (94.7%) | 46.20 (94.1%) | 0.00 (0) |
| `audit0-w50-fast` | 2 | 59.74 | 6,664 | 50.22 | 727.8 | 2,438.18 | 47.57 (94.7%) | 47.25 (94.1%) | 0.00 (0) |
| `audit0-w50-fast` | 3 | 65.54 | 6,751 | 45.77 | 620.6 | 2,221.68 | 43.49 (95.0%) | 43.22 (94.4%) | 0.00 (0) |
| `audit0-w200-fast` | 1 | 65.87 | 5,697 | 45.54 | 2,532.0 | 9,027.65 | 43.33 (95.1%) | 43.04 (94.5%) | 0.00 (0) |
| `audit0-w200-fast` | 2 | 67.89 | 6,333 | 44.19 | 2,494.2 | 8,763.83 | 42.01 (95.1%) | 41.73 (94.4%) | 0.00 (0) |
| `audit0-w200-fast` | 3 | 69.94 | 6,054 | 42.89 | 2,361.9 | 8,494.08 | 40.75 (95.0%) | 40.46 (94.3%) | 0.00 (0) |
| `audit10-w200-1000ms-hb` | 1 | 67.33 | 6,171 | 44.56 | 1,384.4 | 7,549.01 | 41.49 (93.1%) | 41.19 (92.4%) | 1.49 (290) |
| `audit10-w200-1000ms-hb` | 2 | 59.47 | 6,320 | 50.45 | 1,687.7 | 9,090.84 | 46.50 (92.2%) | 46.12 (91.4%) | 2.29 (325) |
| `audit10-w200-1000ms-hb` | 3 | 57.57 | 6,739 | 52.11 | 1,701.2 | 9,487.99 | 48.01 (92.1%) | 47.61 (91.4%) | 2.22 (288) |

## Where Time Actually Goes

1. **Disk syncs while holding the single coordinator lock are the bottleneck.**
   - Every 3,000-block run executes **exactly 21,006 SQLite write transactions** (`synchronous=FULL`) while holding `CoordinatorInner`'s mutex (`disk_total_n == disk_in_lock_n == 21,006`):
     - 2 writes per lease (`LeaseAttempt` + `save_attempt_lease`) = 6,000
     - 5 writes per task completion (`save_result` + `StartAttempt` + `UploadAttempt` + `StartVerifyingAttempt` + `CommitAttempt`, whether `StartAttempt` runs on heartbeat or result) = 15,000
     - 2 writes per job finish (`JobBeginAssembling` + `JobSucceed`) = 6
   - At ~2.0–2.3 ms per `synchronous=FULL` fsync on this NVMe SSD, those 21,006 serialized writes take **40.4–48.7 s**, which is **91.4–94.4% of total wall-clock run time** at 10–200 workers.
   - `lock_held` is **92.2–95.1% of run time**, and **~99.2% of `lock_held` is `disk_in_lock`** (only ~0.28–0.38 s across the entire run is non-disk CPU work inside the lock).
2. **Even with real 1 s work and heartbeats, the server saturates at ~60 tasks/s.**
   - With 200 workers doing 1 s per block, 3,000 blocks should take ~15 s (plus startup/tail). Instead, it took **50.45 s median (59.47 tasks/s)** with `disk_in_lock = 91.4%` and `heartbeat p95 = 1,055.4 ms`.
3. **Spot checking is NOT the bottleneck.**
   - Spot checks run outside the mutex and total only **1.76–2.29 s** (~6.0–7.4 ms avg per check, ~300 checks at 10%).
   - Comparing `audit=10%` vs `audit=0%` yields essentially the same throughput (e.g., `61.15` vs `61.08 tasks/s` at 50 workers; `70.01` vs `67.89 tasks/s` at 200 workers — within run-to-run NVMe fsync variance).
4. **Tail latency grows linearly with worker count (mutex queueing).**
   - At 1 worker, `p95` is `31.3–32.4 ms` (`lock_held = 58.8–58.9%`; the rest is sequential HTTP/loopback overhead with `Connection: close`).
   - Once ≥10 workers keep the lock saturated, `p95` climbs from `132.5–168.4 ms` (10 workers) → `626.3–662.7 ms` (50 workers) → `2,348.4–2,494.2 ms` (200 workers).
5. **Job creation is also sync-bound.**
   - Creating 3 jobs × 1,000 blocks takes **~6.2–8.1 s** because each `AddTask` event is committed in its own `synchronous=FULL` transaction (3,009 separate transactions before timing starts).
