# Orbit specification

Items marked "not yet confirmed" or "Proposed" must not be built until the owner says yes. Nothing here is proven by code yet.


### Dates
| Milestone | Date |
|---|---|
| Today at handoff | 25 December 2026 |
| Review 1 | 5 February 2027 |
| Review 2 | March 2027 (exact day unknown) |
| Final | End of April 2027 |

Honest constraint: the earlier estimate for the full design was about 26 weeks; about 18 are available. Cut scope as listed below, and use AI coding help. Both developers must be able to explain every part to judges.

### Architecture
- **Coordinator (Rust):** axum (web API), tonic (gRPC), SQLite via sqlx with WAL and `synchronous=FULL`, single-writer state engine, scheduler, verifier, ledger.
- **Worker (Rust service):** pulls work, journal, owner limits (cgroups v2 on Linux, Job Objects on Windows), tasks in a child process with Wasmtime.
- **UI:** React + TypeScript + Vite + Tailwind dashboard; Tauri tray app with stop button and slowdown slider.
- **Libraries:** tokio, wasmtime (pin one long-term-support release), blake3, ed25519-dalek, object_store, proptest, turmoil, fail, Stateright; Python for analysis.
- **Storage:** coordinator local disk first; Google Cloud Storage optional.
- **States:** Job: DRAFT, READY, RUNNING, ASSEMBLING, SUCCEEDED, CANCELLING, CANCELLED, SUSPENDED, FAILED. Task: BLOCKED, PENDING, ACTIVE, COMMITTED, FAILED, CANCELLED. Attempt: LEASED, RUNNING, UPLOADED, VERIFYING, ACCEPTED, EXPIRED, REJECTED, ABANDONED, SUPERSEDED.
- **Tables:** jobs, tasks, task_deps, attempts, devices, events, accounts, ledger_entries, holds, stakes.
- **Leases:** heartbeat 5 s, lease 30 s; coordinator clock decides; worker uses a clock that includes sleep.
- **Commit:** upload to per-attempt staging → verifier downloads once and hashes its own copy → publishes that copy → one transaction commits only if uncommitted and job RUNNING, and pays in the same transaction.
- **Late result:** accepted if task uncommitted and device, session, incarnation valid. Cancel wins if first.
- **Restore:** new incarnation, drop sessions and live attempts, replay an external log of revokes, cancels and ledger entries, jobs stay SUSPENDED.
- **Determinism:** same `.wasm` bytes and Wasmtime version, only `read_input` and `write_output` host functions, NaN canonicalisation on, threads and relaxed SIMD off, fixed memory, seeds from job and block IDs, fuel (instruction budget) for limits and billing.
- **Security:** single-use enrolment codes, device keys, signed modules, 10-minute upload links, no network or files in the sandbox.
- **Audits:** hidden 10% of tasks run on two different owners; compare before commit.

### Reliability, accuracy and uniqueness upgrades (suggested by Claude, not yet confirmed)
**Add to the core (cheap, high value):**
- **Invariant monitor:** the coordinator keeps checking the core rules (one commit per task, ledger balances) and shows green or red on the dashboard. A red result stops new payments.
- **Canary tasks:** hidden tasks whose answer the coordinator already computed, with fresh seeds so they look normal. Catches cheaters without running a task twice on workers.
- **Verifiable receipt:** a Merkle tree (a tree of fingerprints) over all block outputs, signed by the coordinator. Anyone can re-run one block and check it belongs to the result. A known technique, not a novelty claim.
- **Replayable failure testing:** turmoil with a fixed random seed, so any failed run can be repeated exactly.
- **CI on GitHub Actions:** Windows and Linux builds and tests, plus golden output hashes, on every change.
- **Offline lab mode:** coordinator on a local laptop, workers find it on the network (mDNS) or by typed address. Protects the live review if college internet fails.
- **Command line:** `orbit run job.toml` and `orbit doctor` (checks why a worker cannot connect).

**Stretch, only after Review 2:** Litestream continuous database backup; Prometheus-style metrics; cargo-fuzz on message and file parsers; cargo-audit and cargo-deny for unsafe dependencies.

**Schedule fit:** offline mode, CI and replayable tests go in before 5 February. Canaries, monitor, receipt and command line go in before Review 2. To make room, move Google Cloud Storage and the Tauri tray app to stretch.

**Extra live test for judges:** a judge picks any block of a finished job, re-runs it, and the receipt confirms the match.

### Limits (starting values)
Task memory 512 MiB; output 64 MiB; job input 2 GiB; 10,000 tasks; worker CPU 25% of cores; 1 running task; wall time 10 min; 10 attempts per task; 3 active jobs per user.

### Credit economy
- Price = fuel × memory class rate + data moved × data rate. Maximum is held up front; unused part returns.
- Verified task: provider 90%, pool 10%. Lost or rejected attempt: no charge, no pay.
- Committed mode: 1–4 h window, stake 50% of expected earnings, bonus +20% from the pool.
- Exits: 5-minute notice = lose bonus; emergency stop = bonus + 10% of stake; gone over 15 minutes = bonus + 25% of stake; first 2 incidents per 30 days forgiven; coordinator or mass outage waived.
- Balance never negative. Whole-number milli-credits, double-entry ledger, no transfers or cash-out.

### How to beat competitors (targets to measure, not results)
| Against | Their gap | Our offer | Target |
|---|---|---|---|
| Ray | Its [security docs](https://docs.ray.io/en/latest/ray-security/index.html) say to run only trusted code; no isolation between jobs | Sandboxed tasks on other people's laptops | Hostile module tests all blocked |
| Ray | Windows multi-node support has been described as experimental (check current docs) | Windows and Linux equally | Same tests pass on both |
| BOINC | Built for project-run volunteer science | Any member submits a job from a browser; spendable credits | New laptop joins in under 3 minutes |
| Vast.ai, io.net | Cash or token marketplaces, mainly GPU | Private group, no money, results checked before pay | Cheating worker caught in audit tests |
| All | — | Owner sets a slowdown budget | Measured slowdown stays within budget |

Also offer: quote before running, break-even advice, recovery timeline, signed job receipt, instant release on shutdown, private groups.

**Proposed upgrade (not yet confirmed):** "bring your own module". Users compile their own Rust or C function to Wasm with a small Orbit kit. The sandbox and limits make this reasonably safe, and it removes the "only three templates" weakness. Replaces "project-signed templates only": user modules are hash-pinned and labelled unsigned-by-project.

Reliability scores and stake penalties already exist elsewhere; do not claim them as new.

### Build schedule
| Dates | Build | Paper |
|---|---|---|
| 28 Dec – 3 Jan | Repo, Rust workspace, protocol, state engine with tests; trials for CPU/memory limits and determinism | Start notebook |
| 4–10 Jan | Coordinator API and database; worker runs Monte Carlo Wasm | Reading list |
| 11–17 Jan | Two computers end to end; verification and assembly | Related-work table |
| 18–24 Jan | Heartbeats, leases, reassignment, reconnection | Probe pilot |
| 25–31 Jan | Dashboard, login, live task view, stop button, simple installer | Problem statement |
| 1–4 Feb | Freeze; test on 3+ laptops; slides | — |
| **5 Feb** | **Review 1: submit job, 3 laptops, kill one, correct result** | Question and literature |
| 8 Feb – 5 Mar | Ledger, quotes, holds; audits and cheat detection; fixed owner limits; image template; own-module upload; recovery timeline | Simulator, algorithm v1 |
| **March** | **Review 2: credits settle, cheater caught, owner limits hold** | Early results |
| 8–21 Mar | Committed mode, reliability score, restore and cancel tests | Algorithm trials |
| 22 Mar – 4 Apr | Pilot with 10+ users; BOINC and Ray comparisons | Collect data |
| 5–11 Apr | Fix pilot problems | Final experiments |
| 12 Apr | Code freeze | Draft paper |
| **End April** | **Final review** | Draft to guide |

**Cut order if late:** Google Cloud Storage, CSV template, peer transfer, Tauri tray (keep stop button in dashboard), Committed mode. Never cut recovery, verification, the ledger or owner stop.

**Review 1 must not depend on research features.**

### Final live test for judges
1. A judge submits a job from a phone and sees the price first.
2. 4–5 Windows and Linux laptops work on it.
3. The judge unplugs one; the job finishes correctly.
4. A cheating laptop on an audited task is caught and not paid. (Force the audit for this test and say so.)
5. A heavy app starts on a worker and Orbit backs off.
6. Credits settle and the job receipt is re-checked on another machine.

