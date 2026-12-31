# Task 05: the worker program

Add workspace member `worker` (package `orbit-worker`), a command-line program using `orbit-sandbox`. Keep all existing pins. HTTP only, no UI, TLS or credits.

## Run
`orbit-worker --server http://IP:7000 --name NAME`, token from `ORBIT_TOKEN`. Optional `--pause-ms` waits before computing each block (demo only, so a laptop can be stopped mid-block).

## Loop
1. Lease. If there is no work, wait 2 s.
2. Download the wasm once per hash, check its SHA-256, and refuse a mismatch.
3. Heartbeat at the interval the server gives, also while computing or pausing. Run the sandbox off the async threads, with fixed fuel, memory and output limits.
4. Submit the hits. On 409 or 410, drop the block.

## Rules
- Ctrl+C is the Stop button: abandon the current attempt, then exit within 2 s, even if the server is unreachable.
- Server unreachable: retry with a growing wait (up to 10 s). Retry an unsent result with the same value.
- A sandbox failure abandons the attempt and waits before leasing again.
- One block at a time.

## Coordinator fix
A job whose saved wasm hash differs from the loaded file is never leased. Add a test.

## Tests
- A real coordinator and three workers finish a job; the result equals the direct sum of `run_block`.
- Review 1 scenario: three worker processes, one killed while holding a block; the job still succeeds with the correct result.
- Wrong wasm hash is refused; Stop abandons the attempt; a server restart mid-job is survived.

Update `docs/LOG.md`. Add to `README.md` the exact commands to run one coordinator and three workers on a LAN.
