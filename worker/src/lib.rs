//! Orbit worker loop: leases blocks from the coordinator, verifies the `.wasm`
//! hash, runs `orbit-sandbox` off async threads while heartbeating, and submits results.

pub mod http;

pub mod limits;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::{HttpClient, HttpError};
use orbit_sandbox::Limits;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, watch};

/// Default idle poll interval when no work is available.
pub const DEFAULT_IDLE_WAIT: Duration = Duration::from_secs(2);
/// Default HTTP request timeout.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Default cap for retry backoff when the server is unreachable.
pub const DEFAULT_MAX_BACKOFF: Duration = Duration::from_secs(10);
/// Default wait after a sandbox failure before leasing another block.
pub const DEFAULT_FAILURE_WAIT: Duration = Duration::from_secs(2);

/// Fixed local sandbox limits enforced by the worker (cannot be raised remotely).
const MAX_TASK_FUEL: u64 = 5_000_000_000;
const MAX_TASK_OUTPUT: u64 = 16 << 20;

pub const DEFAULT_SANDBOX_LIMITS: Limits = Limits {
    fuel: 500_000_000,
    memory_bytes: 128 << 20,
    output_bytes: 1 << 10,
};

/// Configuration for [`run_worker`].
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub server: String,
    pub name: String,
    /// Device name shared across all `--threads` lanes on one laptop.
    pub device: String,
    pub token: String,
    pub pause: Duration,
    pub idle_wait: Duration,
    pub request_timeout: Duration,
    pub max_backoff: Duration,
    pub failure_wait: Duration,
    pub limits: Limits,
    /// Demo only: send a false result so the check can be shown.
    pub cheat: bool,
    /// Average share of one CPU core the worker may use (1 to 100).
    pub max_cpu: u8,
    /// Pause while other programs use more than this share of the machine.
    pub pause_when_busy: Option<u8>,
    pub sample_every: Duration,
    /// Replaces the real CPU reading in tests.
    pub cpu_probe: Option<fn() -> f32>,
}

impl WorkerConfig {
    pub fn new(server: String, name: String, token: String) -> Self {
        Self {
            device: name.clone(),
            server,
            name,
            token,
            pause: Duration::ZERO,
            idle_wait: DEFAULT_IDLE_WAIT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_backoff: DEFAULT_MAX_BACKOFF,
            failure_wait: DEFAULT_FAILURE_WAIT,
            limits: DEFAULT_SANDBOX_LIMITS,
            cheat: false,
            max_cpu: 100,
            pause_when_busy: None,
            sample_every: Duration::from_secs(1),
            cpu_probe: None,
        }
    }
}

/// Errors that prevent a worker from starting or continuing.
#[derive(Debug)]
pub enum WorkerError {
    InvalidConfig(String),
    Http(HttpError),
}

impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid worker config: {msg}"),
            Self::Http(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<HttpError> for WorkerError {
    fn from(err: HttpError) -> Self {
        Self::Http(err)
    }
}

#[derive(Debug, Serialize)]
struct LeaseRequest<'a> {
    worker: &'a str,
    device: &'a str,
    paused: bool,
    max_memory_bytes: u64,
}

#[derive(Debug, Clone, Deserialize)]
struct LeaseResponse {
    job_id: u64,
    task_id: u64,
    attempt_id: u64,
    #[serde(default)]
    kind: Option<String>,
    seed: u64,
    block: u64,
    wasm_sha256: String,
    #[serde(default)]
    input_sha256: Option<String>,
    #[serde(default)]
    fuel: Option<u64>,
    #[serde(default)]
    output_bytes: Option<u64>,
    #[serde(default)]
    memory_bytes: Option<u64>,
    #[allow(dead_code)]
    lease_secs: u64,
    heartbeat_secs: u64,
}

#[derive(Debug, Serialize)]
struct ResultRequest {
    hits: u64,
}

#[derive(Debug, Serialize)]
struct FailRequest<'a> {
    reason: &'a str,
    device: &'a str,
}

enum HeartbeatOutcome {
    Stopped,
    Gone,
}

enum ComputeOutcome {
    Bytes(Vec<u8>),
    Failed(String),
    Dropped,
    Shutdown,
}

/// Runs the worker loop until `shutdown` transitions to `true`.
///
/// Handles one block at a time. On Ctrl+C / shutdown, it makes a best-effort
/// attempt to abandon the current lease within a short bounded time and exits.
pub async fn run_worker(
    config: WorkerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), WorkerError> {
    if config.name.trim().is_empty() {
        return Err(WorkerError::InvalidConfig(
            "worker name must not be empty".to_owned(),
        ));
    }
    if config.token.trim().is_empty() {
        return Err(WorkerError::InvalidConfig(
            "ORBIT_TOKEN must be set and non-empty".to_owned(),
        ));
    }

    let client = HttpClient::new(&config.server, config.token.clone(), config.request_timeout)?;
    let mut wasm_cache: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut backoff = Duration::from_secs(1);
    let mut server_lost = false;

    log_line(&config.name, format!("started (server {})", config.server));

    let monitor = BusyMonitor::start(&config);
    let mut was_paused = false;
    let mut rest = Duration::ZERO;

    loop {
        if *shutdown.borrow() {
            log_line(&config.name, "stopped");
            return Ok(());
        }

        // Rest after the last block, to stay within the CPU cap.
        if !rest.is_zero() && sleep_or_shutdown(std::mem::take(&mut rest), &mut shutdown).await {
            continue;
        }
        let paused = monitor.paused();
        if paused != was_paused {
            was_paused = paused;
            let message = if paused {
                "paused: waiting until the laptop is calm"
            } else {
                "resumed"
            };
            log_line(&config.name, message);
        }
        if paused {
            // Tell the server, so the page can show it. No work is taken.
            let _ = lease_once(
                &client,
                &config.name,
                &config.device,
                true,
                config.limits.memory_bytes as u64,
            )
            .await;
            sleep_or_shutdown(config.idle_wait, &mut shutdown).await;
            continue;
        }

        // 1. Lease one block.
        let lease = match lease_once(
            &client,
            &config.name,
            &config.device,
            false,
            config.limits.memory_bytes as u64,
        )
        .await
        {
            Ok(Some(lease)) => {
                if server_lost {
                    server_lost = false;
                    log_line(&config.name, "reconnected to server");
                }
                backoff = Duration::from_secs(1);
                log_line(
                    &config.name,
                    format!(
                        "got block {} (job {} task {} attempt {})",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
                lease
            }
            Ok(None) => {
                if server_lost {
                    server_lost = false;
                    log_line(&config.name, "reconnected to server");
                }
                backoff = Duration::from_secs(1);
                if sleep_or_shutdown(config.idle_wait, &mut shutdown).await {
                    log_line(&config.name, "stopped");
                    return Ok(());
                }
                continue;
            }
            Err(err) => {
                if !server_lost {
                    server_lost = true;
                    log_line(
                        &config.name,
                        format!("lost server ({err}); retrying in {backoff:?}"),
                    );
                }
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    log_line(&config.name, "stopped");
                    return Ok(());
                }
                backoff = next_backoff(backoff, config.max_backoff);
                continue;
            }
        };

        let is_generic = lease.kind.as_deref() == Some("generic");
        let local_mem = config.limits.memory_bytes as u64;

        // Owner memory limit cannot be raised remotely; refuse if exceeded without failing task.
        if is_generic && lease.memory_bytes.is_some_and(|req| req > local_mem) {
            log_line(
                &config.name,
                format!(
                    "abandoned block {} (job {} task {} attempt {}): requires more memory than local limit",
                    lease.block, lease.job_id, lease.task_id, lease.attempt_id
                ),
            );
            abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
            if sleep_or_shutdown(config.failure_wait, &mut shutdown).await {
                log_line(&config.name, "stopped");
                return Ok(());
            }
            continue;
        }

        // 2. Download wasm once per hash and verify SHA-256 (and input for generic jobs).
        let wasm_path = if is_generic {
            format!("/modules/{}", lease.wasm_sha256)
        } else {
            format!("/wasm/{}", lease.wasm_sha256)
        };
        let wasm = match ensure_wasm(&client, &mut wasm_cache, &wasm_path, &lease.wasm_sha256).await
        {
            Ok(bytes) => bytes,
            Err(msg) => {
                log_line(
                    &config.name,
                    format!(
                        "abandoned block {} (job {} task {} attempt {}): {msg}",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
                abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                if sleep_or_shutdown(config.failure_wait, &mut shutdown).await {
                    log_line(&config.name, "stopped");
                    return Ok(());
                }
                continue;
            }
        };

        let task_input = if is_generic {
            let expected_hash = lease.input_sha256.as_deref().unwrap_or("");
            match fetch_input(&client, lease.job_id, lease.task_id, expected_hash).await {
                Ok(bytes) => bytes,
                Err(msg) => {
                    log_line(
                        &config.name,
                        format!(
                            "abandoned block {} (job {} task {} attempt {}): {msg}",
                            lease.block, lease.job_id, lease.task_id, lease.attempt_id
                        ),
                    );
                    abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                    if sleep_or_shutdown(config.failure_wait, &mut shutdown).await {
                        log_line(&config.name, "stopped");
                        return Ok(());
                    }
                    continue;
                }
            }
        } else {
            let mut input = [0u8; 16];
            input[..8].copy_from_slice(&lease.seed.to_le_bytes());
            input[8..].copy_from_slice(&lease.block.to_le_bytes());
            input.to_vec()
        };

        // Enforce local caps (server can only ask for tighter limits, never raise them).
        let effective_limits = if is_generic {
            // Fuel and output size belong to the job, up to the server maximums.
            // The owner's limits are memory and CPU.
            let job_fuel = lease.fuel.unwrap_or(config.limits.fuel);
            let job_out = lease
                .output_bytes
                .unwrap_or(config.limits.output_bytes as u64);
            let job_mem = lease.memory_bytes.unwrap_or(local_mem);
            Limits {
                fuel: job_fuel.min(MAX_TASK_FUEL),
                memory_bytes: job_mem.min(local_mem) as usize,
                output_bytes: job_out.min(MAX_TASK_OUTPUT) as usize,
            }
        } else {
            config.limits
        };

        // 3. Start heartbeat task while pausing and computing.
        let interval_secs = lease.heartbeat_secs.max(1);
        let (hb_stop_tx, hb_stop_rx) = oneshot::channel::<()>();
        let (gone_tx, gone_rx) = watch::channel(false);
        let hb_client = client.clone();
        let hb_job = lease.job_id;
        let hb_attempt = lease.attempt_id;
        let hb_name = config.name.clone();
        let hb_task = tokio::spawn(async move {
            heartbeat_loop(
                hb_client,
                hb_name,
                hb_job,
                hb_attempt,
                Duration::from_secs(interval_secs),
                hb_stop_rx,
                gone_tx,
            )
            .await
        });

        let started = std::time::Instant::now();
        let compute_outcome = run_pause_and_sandbox(
            &config,
            wasm,
            task_input,
            effective_limits,
            gone_rx.clone(),
            &mut shutdown,
        )
        .await;

        rest = limits::duty_sleep(
            started.elapsed().saturating_sub(config.pause),
            config.max_cpu,
        );

        let mut output_bytes = match compute_outcome {
            ComputeOutcome::Bytes(bytes) => bytes,
            ComputeOutcome::Failed(msg) => {
                let _ = hb_stop_tx.send(());
                let _ = hb_task.await;
                if is_generic {
                    log_line(
                        &config.name,
                        format!(
                            "failed block {} (job {} task {} attempt {}): {msg}",
                            lease.block, lease.job_id, lease.task_id, lease.attempt_id
                        ),
                    );
                    report_fail_best_effort(
                        &client,
                        lease.job_id,
                        lease.attempt_id,
                        &config.device,
                        &msg,
                    )
                    .await;
                } else {
                    log_line(
                        &config.name,
                        format!(
                            "abandoned block {} (job {} task {} attempt {}): sandbox failed ({msg})",
                            lease.block, lease.job_id, lease.task_id, lease.attempt_id
                        ),
                    );
                    abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                }
                if sleep_or_shutdown(config.failure_wait, &mut shutdown).await {
                    log_line(&config.name, "stopped");
                    return Ok(());
                }
                continue;
            }
            ComputeOutcome::Dropped => {
                log_line(
                    &config.name,
                    format!(
                        "dropped block {} (job {} task {} attempt {}): server returned 410",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
                let _ = hb_stop_tx.send(());
                let _ = hb_task.await;
                continue;
            }
            ComputeOutcome::Shutdown => {
                let _ = hb_stop_tx.send(());
                let _ = hb_task.await;
                log_line(
                    &config.name,
                    format!(
                        "abandoned block {} (job {} task {} attempt {}): stop requested",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
                abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                log_line(&config.name, "stopped");
                return Ok(());
            }
        };

        // 4. Submit result bytes (keep retrying the same value if server is unreachable).
        let (submit_result, log_detail) = if is_generic {
            if config.cheat {
                if let Some(last) = output_bytes.last_mut() {
                    *last ^= 1;
                } else {
                    output_bytes.push(1);
                }
            }
            let detail = format!("{} bytes", output_bytes.len());
            let res = submit_output_with_retry(
                &client,
                &config.name,
                &config.device,
                lease.job_id,
                lease.attempt_id,
                lease.block,
                &output_bytes,
                config.max_backoff,
                &mut server_lost,
                gone_rx,
                &mut shutdown,
            )
            .await;
            (res, detail)
        } else {
            let Ok(raw) = <[u8; 8]>::try_from(output_bytes.as_slice()) else {
                let _ = hb_stop_tx.send(());
                let _ = hb_task.await;
                log_line(
                    &config.name,
                    format!(
                        "abandoned block {} (job {} task {} attempt {}): expected 8 output bytes, got {}",
                        lease.block,
                        lease.job_id,
                        lease.task_id,
                        lease.attempt_id,
                        output_bytes.len()
                    ),
                );
                abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                if sleep_or_shutdown(config.failure_wait, &mut shutdown).await {
                    log_line(&config.name, "stopped");
                    return Ok(());
                }
                continue;
            };
            let mut hits = u64::from_le_bytes(raw);
            if config.cheat {
                hits ^= 1;
            }
            let detail = format!("hits {hits}");
            let res = submit_with_retry(
                &client,
                &config.name,
                lease.job_id,
                lease.attempt_id,
                lease.block,
                hits,
                config.max_backoff,
                &mut server_lost,
                gone_rx,
                &mut shutdown,
            )
            .await;
            (res, detail)
        };

        let _ = hb_stop_tx.send(());
        let _ = hb_task.await;

        match submit_result {
            SubmitOutcome::Accepted => {
                log_line(
                    &config.name,
                    format!(
                        "finished block {} (job {} task {} attempt {} {log_detail})",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
            }
            SubmitOutcome::Dropped => {}
            SubmitOutcome::Shutdown => {
                log_line(
                    &config.name,
                    format!(
                        "abandoned block {} (job {} task {} attempt {}): stop requested",
                        lease.block, lease.job_id, lease.task_id, lease.attempt_id
                    ),
                );
                abandon_best_effort(&client, lease.job_id, lease.attempt_id).await;
                log_line(&config.name, "stopped");
                return Ok(());
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SubmitOutcome {
    Accepted,
    Dropped,
    Shutdown,
}

/// Watches the machine in the background and stops the watcher when dropped.
struct BusyMonitor {
    paused: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl BusyMonitor {
    fn start(config: &WorkerConfig) -> Self {
        let paused = Arc::new(AtomicBool::new(config.pause_when_busy.is_some()));
        let task = config.pause_when_busy.map(|threshold| {
            let (flag, probe, every) = (paused.clone(), config.cpu_probe, config.sample_every);
            tokio::spawn(async move {
                let mut gate = limits::BusyGate::new(threshold);
                let mut machine = limits::OtherCpu::new();
                machine.read();
                loop {
                    tokio::time::sleep(every).await;
                    let load = probe.map_or_else(|| machine.read(), |fake| fake());
                    flag.store(gate.paused(load), Ordering::Relaxed);
                }
            })
        });
        Self { paused, task }
    }

    fn paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }
}

impl Drop for BusyMonitor {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn lease_once(
    client: &HttpClient,
    worker: &str,
    device: &str,
    paused: bool,
    max_memory_bytes: u64,
) -> Result<Option<LeaseResponse>, String> {
    let resp = client
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker,
                device,
                paused,
                max_memory_bytes,
            },
        )
        .await
        .map_err(|err| err.to_string())?;
    match resp.status {
        200 => {
            let lease: LeaseResponse = serde_json::from_slice(&resp.body)
                .map_err(|err| format!("bad lease JSON: {err}"))?;
            Ok(Some(lease))
        }
        204 => Ok(None),
        status => Err(format!(
            "unexpected status {status}: {}",
            String::from_utf8_lossy(&resp.body)
        )),
    }
}

async fn ensure_wasm(
    client: &HttpClient,
    cache: &mut BTreeMap<String, Vec<u8>>,
    path: &str,
    expected_sha256: &str,
) -> Result<Vec<u8>, String> {
    if let Some(bytes) = cache.get(expected_sha256) {
        return Ok(bytes.clone());
    }

    let resp = client.get(path).await.map_err(|err| err.to_string())?;
    if resp.status != 200 {
        return Err(format!("wasm download returned status {}", resp.status));
    }

    let actual = sha256_hex(&resp.body);
    if actual != expected_sha256 {
        return Err(format!(
            "wasm SHA-256 mismatch: expected {expected_sha256}, got {actual}"
        ));
    }

    cache.insert(expected_sha256.to_owned(), resp.body.clone());
    Ok(resp.body)
}

async fn fetch_input(
    client: &HttpClient,
    job_id: u64,
    task_id: u64,
    expected_sha256: &str,
) -> Result<Vec<u8>, String> {
    let path = format!("/jobs/{job_id}/inputs/{task_id}");
    let resp = client.get(&path).await.map_err(|err| err.to_string())?;
    if resp.status != 200 {
        return Err(format!("input download returned status {}", resp.status));
    }
    let actual = sha256_hex(&resp.body);
    if actual != expected_sha256 {
        return Err(format!(
            "input SHA-256 mismatch: expected {expected_sha256}, got {actual}"
        ));
    }
    Ok(resp.body)
}

async fn heartbeat_loop(
    client: HttpClient,
    name: String,
    job_id: u64,
    attempt_id: u64,
    interval: Duration,
    mut stop: oneshot::Receiver<()>,
    gone_tx: watch::Sender<bool>,
) -> HeartbeatOutcome {
    let path = format!("/work/{job_id}/{attempt_id}/heartbeat");
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = &mut stop => return HeartbeatOutcome::Stopped,
            _ = ticker.tick() => {
                match client.post_empty(&path).await {
                    Ok(resp) if resp.status == 410 => {
                        let _ = gone_tx.send(true);
                        return HeartbeatOutcome::Gone;
                    }
                    Ok(resp) if resp.status == 200 => {}
                    Ok(resp) => {
                        log_line(
                            &name,
                            format!(
                                "heartbeat job {job_id} attempt {attempt_id} returned status {}",
                                resp.status
                            ),
                        );
                    }
                    Err(err) => {
                        log_line(
                            &name,
                            format!(
                                "heartbeat error job {job_id} attempt {attempt_id}: {err}"
                            ),
                        );
                    }
                }
            }
        }
    }
}

async fn run_pause_and_sandbox(
    config: &WorkerConfig,
    wasm: Vec<u8>,
    input: Vec<u8>,
    limits: Limits,
    mut gone_rx: watch::Receiver<bool>,
    shutdown: &mut watch::Receiver<bool>,
) -> ComputeOutcome {
    if !config.pause.is_zero() {
        tokio::select! {
            _ = tokio::time::sleep(config.pause) => {}
            _ = wait_true(&mut gone_rx) => return ComputeOutcome::Dropped,
            _ = wait_true(shutdown) => return ComputeOutcome::Shutdown,
        }
    }

    if *gone_rx.borrow() {
        return ComputeOutcome::Dropped;
    }
    if *shutdown.borrow() {
        return ComputeOutcome::Shutdown;
    }

    let handle = tokio::task::spawn_blocking(move || orbit_sandbox::run(&wasm, &input, limits));
    let join_res = tokio::select! {
        res = handle => res,
        _ = wait_true(&mut gone_rx) => return ComputeOutcome::Dropped,
        _ = wait_true(shutdown) => return ComputeOutcome::Shutdown,
    };

    match join_res {
        Ok(Ok(output)) => ComputeOutcome::Bytes(output.bytes),
        Ok(Err(err)) => ComputeOutcome::Failed(format!("{err:?}")),
        Err(err) => ComputeOutcome::Failed(format!("sandbox task panicked: {err}")),
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_output_with_retry(
    client: &HttpClient,
    name: &str,
    device: &str,
    job_id: u64,
    attempt_id: u64,
    block: u64,
    bytes: &[u8],
    max_backoff: Duration,
    server_lost: &mut bool,
    mut gone_rx: watch::Receiver<bool>,
    shutdown: &mut watch::Receiver<bool>,
) -> SubmitOutcome {
    let path = format!("/work/{job_id}/{attempt_id}/output");
    let mut backoff = Duration::from_secs(1);

    loop {
        if *shutdown.borrow() {
            return SubmitOutcome::Shutdown;
        }
        if *gone_rx.borrow() {
            log_line(
                name,
                format!(
                    "dropped block {block} (job {job_id} attempt {attempt_id}): server returned 410"
                ),
            );
            return SubmitOutcome::Dropped;
        }

        match client.post_bytes_with_device(&path, bytes, device).await {
            Ok(resp) if resp.status == 200 => {
                if *server_lost {
                    *server_lost = false;
                    log_line(name, "reconnected to server");
                }
                return SubmitOutcome::Accepted;
            }
            Ok(resp) if matches!(resp.status, 403 | 409 | 410) => {
                if *server_lost {
                    *server_lost = false;
                    log_line(name, "reconnected to server");
                }
                log_line(
                    name,
                    format!(
                        "dropped block {block} (job {job_id} attempt {attempt_id}): server returned {}",
                        resp.status
                    ),
                );
                return SubmitOutcome::Dropped;
            }
            Ok(resp) => {
                if !*server_lost {
                    *server_lost = true;
                    log_line(
                        name,
                        format!(
                            "lost server (output status {}); retrying block {block} in {backoff:?}",
                            resp.status
                        ),
                    );
                }
            }
            Err(err) => {
                if !*server_lost {
                    *server_lost = true;
                    log_line(
                        name,
                        format!("lost server ({err}); retrying block {block} in {backoff:?}"),
                    );
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = wait_true(&mut gone_rx) => {
                log_line(
                    name,
                    format!(
                        "dropped block {block} (job {job_id} attempt {attempt_id}): server returned 410"
                    ),
                );
                return SubmitOutcome::Dropped;
            }
            _ = wait_true(shutdown) => return SubmitOutcome::Shutdown,
        }
        backoff = next_backoff(backoff, max_backoff);
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_with_retry(
    client: &HttpClient,
    name: &str,
    job_id: u64,
    attempt_id: u64,
    block: u64,
    hits: u64,
    max_backoff: Duration,
    server_lost: &mut bool,
    mut gone_rx: watch::Receiver<bool>,
    shutdown: &mut watch::Receiver<bool>,
) -> SubmitOutcome {
    let path = format!("/work/{job_id}/{attempt_id}/result");
    let body = ResultRequest { hits };
    let mut backoff = Duration::from_secs(1);

    loop {
        if *shutdown.borrow() {
            return SubmitOutcome::Shutdown;
        }
        if *gone_rx.borrow() {
            log_line(
                name,
                format!(
                    "dropped block {block} (job {job_id} attempt {attempt_id}): server returned 410"
                ),
            );
            return SubmitOutcome::Dropped;
        }

        match client.post_json(&path, &body).await {
            Ok(resp) if resp.status == 200 => {
                if *server_lost {
                    *server_lost = false;
                    log_line(name, "reconnected to server");
                }
                return SubmitOutcome::Accepted;
            }
            Ok(resp) if resp.status == 409 || resp.status == 410 => {
                if *server_lost {
                    *server_lost = false;
                    log_line(name, "reconnected to server");
                }
                log_line(
                    name,
                    format!(
                        "dropped block {block} (job {job_id} attempt {attempt_id}): server returned {}",
                        resp.status
                    ),
                );
                return SubmitOutcome::Dropped;
            }
            Ok(resp) => {
                if !*server_lost {
                    *server_lost = true;
                    log_line(
                        name,
                        format!(
                            "lost server (submit status {}); retrying block {block} in {backoff:?}",
                            resp.status
                        ),
                    );
                }
            }
            Err(err) => {
                if !*server_lost {
                    *server_lost = true;
                    log_line(
                        name,
                        format!("lost server ({err}); retrying block {block} in {backoff:?}"),
                    );
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = wait_true(&mut gone_rx) => {
                log_line(
                    name,
                    format!(
                        "dropped block {block} (job {job_id} attempt {attempt_id}): server returned 410"
                    ),
                );
                return SubmitOutcome::Dropped;
            }
            _ = wait_true(shutdown) => return SubmitOutcome::Shutdown,
        }
        backoff = next_backoff(backoff, max_backoff);
    }
}

async fn abandon_best_effort(client: &HttpClient, job_id: u64, attempt_id: u64) {
    let path = format!("/work/{job_id}/{attempt_id}/abandon");
    let _ = tokio::time::timeout(Duration::from_millis(1200), client.post_empty(&path)).await;
}

async fn report_fail_best_effort(
    client: &HttpClient,
    job_id: u64,
    attempt_id: u64,
    device: &str,
    reason: &str,
) {
    let path = format!("/work/{job_id}/{attempt_id}/fail");
    let body = FailRequest { reason, device };
    let _ = tokio::time::timeout(
        Duration::from_millis(1200),
        client.post_json_with_device(&path, &body, device),
    )
    .await;
}

async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(duration) => *shutdown.borrow(),
        _ = wait_true(shutdown) => true,
    }
}

async fn wait_true(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn format_utc_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format_utc_secs(secs)
}

fn format_utc_secs(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    let hour = sod / 3_600;
    let min = (sod % 3_600) / 60;
    let sec = sod % 60;

    // Howard Hinnant's civil-from-days algorithm (UTC).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    if month <= 2 {
        year += 1;
    }

    format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}Z")
}

fn log_line(name: &str, message: impl AsRef<str>) {
    let ts = format_utc_now();
    println!("{ts} [{name}] {}", message.as_ref());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_timestamp_formatting() {
        assert_eq!(format_utc_secs(0), "1970-01-01 00:00:00Z");
        assert_eq!(format_utc_secs(1_798_761_600), "2027-01-01 00:00:00Z");
    }
}
