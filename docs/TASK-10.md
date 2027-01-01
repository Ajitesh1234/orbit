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
- Tests: full job; endless loop and memory hog fail the job without harming the worker; oversized and hostile modules refused; restart mid-job; wrong output caught.

## Part C: command line and demo
- `orbit-cli submit --module x.wasm --inputs DIR`, `status`, `results --out DIR`.
- Demo script: split an image into tiles, run on 3 workers, kill one, join the output, compare with a local run byte for byte.
