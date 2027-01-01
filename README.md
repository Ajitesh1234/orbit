# Orbit

Orbit shares idle computers safely: one Rust coordinator, workers that connect outward, tasks as deterministic WebAssembly, verified results, and an event-sourced SQLite log.

> **Current transport & security limits:** Coordinator and workers currently use plain HTTP/JSON with a shared bearer token (`ORBIT_TOKEN`). Traffic is **not** encrypted (use on a trusted LAN only), and lying workers are not yet detected (audits/canaries come in a later task).

## Build

Build the Monte Carlo WebAssembly module, coordinator, and worker:

```sh
cargo build --release -p orbit-montecarlo --target wasm32-unknown-unknown
cargo build --release -p orbit-coordinator -p orbit-worker
```

Build the example task `.wasm` modules before running `cargo test`:

```sh
cargo build --release --target wasm32-unknown-unknown -p orbit-example-grayscale -p orbit-example-primes -p orbit-example-wordcount
```

## Run One Coordinator and Three Workers on a LAN

Pick one shared secret token and replace `192.168.1.10` with the coordinator laptop's LAN IP address.

### PowerShell (Windows)

**Coordinator laptop:**

```powershell
$env:ORBIT_TOKEN = "change-me-shared-token"
.\target\release\orbit-coordinator.exe --db orbit.db --wasm .\target\wasm32-unknown-unknown\release\orbit_montecarlo.wasm --listen 0.0.0.0:7000
```

**Worker 1:**

```powershell
$env:ORBIT_TOKEN = "change-me-shared-token"
.\target\release\orbit-worker.exe --server http://192.168.1.10:7000 --name laptop-1
```

**Worker 2:**

```powershell
$env:ORBIT_TOKEN = "change-me-shared-token"
.\target\release\orbit-worker.exe --server http://192.168.1.10:7000 --name laptop-2
```

**Worker 3 (optional `--pause-ms` to slow down a block for the kill demo):**

```powershell
$env:ORBIT_TOKEN = "change-me-shared-token"
.\target\release\orbit-worker.exe --server http://192.168.1.10:7000 --name laptop-3 --pause-ms 5000
```

**Submit and check a job (from PowerShell):**

```powershell
$headers = @{ Authorization = "Bearer $env:ORBIT_TOKEN" }
Invoke-RestMethod -Method Post -Uri http://192.168.1.10:7000/jobs -Headers $headers -ContentType "application/json" -Body '{"seed":42,"blocks":10}'
Invoke-RestMethod -Method Get -Uri http://192.168.1.10:7000/jobs/1 -Headers $headers
```

### Bash (Linux / macOS)

**Coordinator laptop:**

```bash
export ORBIT_TOKEN="change-me-shared-token"
./target/release/orbit-coordinator --db orbit.db --wasm ./target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm --listen 0.0.0.0:7000
```

**Worker 1:**

```bash
export ORBIT_TOKEN="change-me-shared-token"
./target/release/orbit-worker --server http://192.168.1.10:7000 --name laptop-1
```

**Worker 2:**

```bash
export ORBIT_TOKEN="change-me-shared-token"
./target/release/orbit-worker --server http://192.168.1.10:7000 --name laptop-2
```

**Worker 3 (optional `--pause-ms` for the kill demo):**

```bash
export ORBIT_TOKEN="change-me-shared-token"
./target/release/orbit-worker --server http://192.168.1.10:7000 --name laptop-3 --pause-ms 5000
```

**Submit and check a job (with `curl`):**

```bash
curl -X POST http://192.168.1.10:7000/jobs \
  -H "Authorization: Bearer $ORBIT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"seed":42,"blocks":10}'

curl http://192.168.1.10:7000/jobs/1 \
  -H "Authorization: Bearer $ORBIT_TOKEN"
```

## Notes

- Allow TCP port `7000` through the coordinator laptop's firewall on the local network.
- Press `Ctrl+C` on a worker to abandon its current block immediately and exit.
- Stop and restart the coordinator on the same `--db` file to test crash recovery.

## Catching a false result
The coordinator recomputes 10% of results itself (`--audit-percent 0..100`). A worker caught lying is rejected and blocked until restart. Demo: run a coordinator with `--audit-percent 100` and one worker with `--cheat`.

## Owner limits
- `--max-cpu 30`: the worker rests between blocks to average about 30% of one CPU core.
- `--pause-when-busy 50`: takes no work while other programs use over 50% of the laptop.

## Speed
- `--threads N` runs N blocks at once (default 1). `--max-cpu` then applies to each thread.
- `speed-test.ps1` compares thread counts.

## Your own tasks
`orbit-cli` submits any task built with `orbit-sdk` and collects results. Run `orbit-cli` for the commands, or `image-demo.ps1` for a full demo.
