# Task 10: bring your own task

Any program compiled to WebAssembly, with a list of inputs, becomes a job. The Monte Carlo API and its tests stay as they are.

## Part A: SDK and examples
- Crate `sdk` (`orbit-sdk`): `orbit_sdk::task!(f)` where `f: fn(&[u8]) -> Vec<u8>`.
- Sandbox: add import `orbit.input_len() -> u32`. No other new powers (no files, network, clock or randomness).
- Example tasks: image tile to grayscale (PPM), count primes in a range, word count.
- Tests: each example gives the same bytes natively and in the sandbox.

## Part B: coordinator and worker
- `POST /modules`: at most 5 MB; must compile and import only `orbit.*`. Returns its SHA-256.
- `POST /jobs`: module hash, 1 to 1000 inputs (each at most 1 MB, 50 MB total), fuel and output limit per task, with server maximums.
- Workers fetch the module and input, check both hashes, submit output bytes. Owner memory and CPU limits still apply.
- `GET /jobs/{id}/results/{task}`. Spot checks compare exact bytes. Set HTTP body limits explicitly.
- A task that traps or exceeds the job's fuel or output limit is reported as `FAILED` (`POST /work/{job}/{attempt}/fail`, not abandoned) and counts towards a limit. After 3 such failures from different devices, or 10 in total, the job fails with the reason. With one worker, it must still end.
- With `--threads`, workers share a `device` name across all threads (`NAME-1`, `NAME-2`, ...). Failures and cheater blocking are tracked by `device`.
- A laptop whose own memory limit is too small is not given that task, and this never counts as a failure.
- The owner's Stop or pause still never counts as a failure.
- If a worker submits output but the spot check traps or runs out of fuel, treat the output as false and reject it. Never return a server error that makes the worker retry forever.
- `/fail` and `/output` are accepted only from the device holding that attempt. A repeated `/fail` counts once.
- A restart between recording a failure and failing the job must still end in a failed job; check this in `tick()`.
- Existing databases and the Monte Carlo API keep working; test this.
- Tests: full job; endless loop and memory hog fail the job without harming the worker; oversized and hostile modules refused; restart mid-job; wrong output caught; plus tests for all rules above.

## Part C: command line and demo
- `orbit-cli submit --module x.wasm --inputs DIR`, `status`, `results --out DIR`.
- Demo script: split an image into tiles, run on 3 workers, kill one, join the output, compare with a local run byte for byte.
