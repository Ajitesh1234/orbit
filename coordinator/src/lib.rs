//! HTTP/JSON coordinator over `orbit-storage` and `orbit-core`.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State as AxumState};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use orbit_core::{
    AttemptId, AttemptState, Event, JobId, JobState, MAX_ATTEMPTS_PER_TASK, ResultDigest, TaskId,
    TaskState,
};
use orbit_sandbox::Limits;
use orbit_storage::{
    EventStore, GenericJobSettings, JobHandle, JobSettings, StorageError, TaskFailure,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, MutexGuard};

/// Fixed sample count per Monte Carlo block.
pub const SAMPLES_PER_BLOCK: u64 = 1_000_000;
/// Minimum allowed blocks per job.
pub const MIN_BLOCKS_PER_JOB: u64 = 1;
/// Maximum allowed blocks per job.
pub const MAX_BLOCKS_PER_JOB: u64 = 1_000;
/// Maximum allowed WebAssembly module size (5 MiB).
pub const MAX_MODULE_BYTES: usize = 5 * 1024 * 1024;
/// Maximum allowed single input size for generic jobs (1 MiB).
pub const MAX_INPUT_BYTES: usize = 1024 * 1024;
/// Maximum allowed total input size across a generic job (50 MiB).
pub const MAX_TOTAL_INPUT_BYTES: usize = 50 * 1024 * 1024;
/// Explicit HTTP body limit for `POST /jobs` (fits 50 MiB base64 JSON).
pub const MAX_JOBS_BODY_BYTES: usize = 70 * 1024 * 1024;
/// Explicit HTTP body limit for small JSON control endpoints.
pub const CONTROL_BODY_LIMIT: usize = 64 * 1024;
/// Server maximum fuel budget per generic task.
pub const MAX_FUEL_PER_TASK: u64 = 5_000_000_000;
/// Default memory limit per generic task (16 MiB).
pub const DEFAULT_MEMORY_BYTES: u64 = 16 * 1024 * 1024;
/// Server maximum memory limit per generic task (512 MiB).
pub const MAX_MEMORY_BYTES: u64 = 512 * 1024 * 1024;
/// Server maximum output size per generic task (16 MiB).
pub const MAX_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;
/// Fail a generic job after this many distinct devices fail a task.
pub const DISTINCT_DEVICE_FAILURE_LIMIT: usize = 3;
/// Fail a generic job after this many total attempt failures on a task.
pub const TOTAL_TASK_FAILURE_LIMIT: usize = 10;
/// HTTP header carrying the shared device name for a worker's threads.
pub const DEVICE_HEADER: &str = "x-orbit-device";
/// Default attempt lease duration.
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(30);
/// Maximum number of jobs returned by `GET /jobs`.
pub const MAX_LIST_JOBS: usize = 20;

const INDEX_HTML: &str = include_str!("index.html");
/// Default recommended worker heartbeat interval.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

/// Configurable coordinator timing settings.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub lease_duration: Duration,
    pub heartbeat_interval: Duration,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            lease_duration: DEFAULT_LEASE_DURATION,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
        }
    }
}

/// Shared coordinator handle passed to the `axum` router and tests.
#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<Mutex<CoordinatorInner>>,
    store: EventStore,
    token: Arc<str>,
    wasm_bytes: Arc<[u8]>,
    wasm_sha256: Arc<str>,
    config: CoordinatorConfig,
    audit_percent: u8,
    /// Random per run, so workers cannot predict which blocks are checked.
    audit_picker: RandomState,
    metrics: Arc<CoordinatorMetrics>,
}

/// Cumulative timing counters exposed by `GET /metrics` (lock-free).
#[derive(Default)]
struct CoordinatorMetrics {
    lock_wait_ns: AtomicU64,
    lock_wait_count: AtomicU64,
    lock_held_ns: AtomicU64,
    lock_held_count: AtomicU64,
    disk_in_lock_ns: AtomicU64,
    disk_in_lock_count: AtomicU64,
    disk_total_ns: AtomicU64,
    disk_total_count: AtomicU64,
    audit_ns: AtomicU64,
    audit_count: AtomicU64,
}

impl CoordinatorMetrics {
    fn record_lock_wait(&self, elapsed: Duration) {
        self.lock_wait_ns
            .fetch_add(duration_ns_u64(elapsed), Ordering::Relaxed);
        self.lock_wait_count.fetch_add(1, Ordering::Relaxed);
    }

    fn record_lock_held(&self, elapsed: Duration) {
        self.lock_held_ns
            .fetch_add(duration_ns_u64(elapsed), Ordering::Relaxed);
        self.lock_held_count.fetch_add(1, Ordering::Relaxed);
    }

    fn record_disk(&self, elapsed: Duration, in_lock: bool) {
        let ns = duration_ns_u64(elapsed);
        self.disk_total_ns.fetch_add(ns, Ordering::Relaxed);
        self.disk_total_count.fetch_add(1, Ordering::Relaxed);
        if in_lock {
            self.disk_in_lock_ns.fetch_add(ns, Ordering::Relaxed);
            self.disk_in_lock_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_audit(&self, elapsed: Duration) {
        self.audit_ns
            .fetch_add(duration_ns_u64(elapsed), Ordering::Relaxed);
        self.audit_count.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            lock_wait_ns: self.lock_wait_ns.load(Ordering::Relaxed),
            lock_wait_count: self.lock_wait_count.load(Ordering::Relaxed),
            lock_held_ns: self.lock_held_ns.load(Ordering::Relaxed),
            lock_held_count: self.lock_held_count.load(Ordering::Relaxed),
            disk_in_lock_ns: self.disk_in_lock_ns.load(Ordering::Relaxed),
            disk_in_lock_count: self.disk_in_lock_count.load(Ordering::Relaxed),
            disk_total_ns: self.disk_total_ns.load(Ordering::Relaxed),
            disk_total_count: self.disk_total_count.load(Ordering::Relaxed),
            audit_ns: self.audit_ns.load(Ordering::Relaxed),
            audit_count: self.audit_count.load(Ordering::Relaxed),
        }
    }
}

fn duration_ns_u64(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

async fn timed_disk<T, F>(metrics: &CoordinatorMetrics, in_lock: bool, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let start = Instant::now();
    let out = fut.await;
    metrics.record_disk(start.elapsed(), in_lock);
    out
}

struct TimedLockGuard<'a> {
    guard: MutexGuard<'a, CoordinatorInner>,
    metrics: &'a CoordinatorMetrics,
    acquired_at: Instant,
}

impl Deref for TimedLockGuard<'_> {
    type Target = CoordinatorInner;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl DerefMut for TimedLockGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for TimedLockGuard<'_> {
    fn drop(&mut self) {
        self.metrics.record_lock_held(self.acquired_at.elapsed());
    }
}

/// Snapshot of cumulative coordinator timing counters returned by `GET /metrics`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub lock_wait_ns: u64,
    pub lock_wait_count: u64,
    pub lock_held_ns: u64,
    pub lock_held_count: u64,
    pub disk_in_lock_ns: u64,
    pub disk_in_lock_count: u64,
    pub disk_total_ns: u64,
    pub disk_total_count: u64,
    pub audit_ns: u64,
    pub audit_count: u64,
}

enum JobKind {
    MonteCarlo(JobSettings),
    Generic(GenericJobSettings),
}

impl JobKind {
    fn required_memory_bytes(&self) -> u64 {
        match self {
            Self::MonteCarlo(_) => DEFAULT_MEMORY_BYTES,
            Self::Generic(s) => s.memory_bytes,
        }
    }
}

struct JobEntry {
    handle: JobHandle,
    kind: JobKind,
    next_attempt_id: u64,
}

struct WorkerEntry {
    device: String,
    last_seen: Instant,
    current_job: Option<u64>,
    current_block: Option<u64>,
    paused: bool,
}

struct CoordinatorInner {
    jobs: BTreeMap<JobId, JobEntry>,
    deadlines: BTreeMap<(JobId, AttemptId), Instant>,
    workers: BTreeMap<String, WorkerEntry>,
    attempt_workers: BTreeMap<(JobId, AttemptId), String>,
    attempt_devices: BTreeMap<(JobId, AttemptId), String>,
    task_failures: BTreeMap<JobId, Vec<TaskFailure>>,
    next_job_id: u64,
    /// Devices caught sending a false result (kept in memory only).
    blocked_devices: BTreeSet<String>,
}

/// Request body for `POST /jobs` (Monte Carlo).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateJobRequest {
    pub seed: u64,
    pub blocks: u64,
}

/// Request body for `POST /jobs` (generic WebAssembly job).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateGenericJobRequest {
    pub module: String,
    pub inputs: Vec<String>,
    pub fuel: u64,
    pub output_bytes: u64,
    #[serde(default)]
    pub memory_bytes: Option<u64>,
}

/// Body accepted by `POST /jobs` (Monte Carlo or generic WebAssembly).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CreateJobBody {
    MonteCarlo(CreateJobRequest),
    Generic(CreateGenericJobRequest),
}

/// Response body for `POST /modules`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadModuleResponse {
    pub sha256: String,
}

/// Response body for `POST /jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateJobResponse {
    pub job_id: u64,
}

/// Response body for `GET /jobs/{id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStatusResponse {
    pub job_id: u64,
    pub status: String,
    pub committed_tasks: usize,
    pub total_tasks: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub samples: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pi: Option<f64>,
}

/// Response body item for `GET /workers`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerStatusResponse {
    pub name: String,
    pub device: String,
    pub last_seen_secs: u64,
    pub current_job: Option<u64>,
    pub current_block: Option<u64>,
    pub blocked: bool,
    pub paused: bool,
}

/// Request body for `POST /work/lease`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseRequest {
    pub worker: String,
}

/// What a worker actually sends: the request, plus device/pause/memory limits.
#[derive(Deserialize)]
struct LeaseBody {
    #[serde(flatten)]
    request: LeaseRequest,
    /// Shared device identifier across `--threads` on one laptop.
    #[serde(default)]
    device: Option<String>,
    /// Set when the owner's limits are holding the worker back.
    #[serde(default)]
    paused: bool,
    /// Local memory cap enforced by the worker (cannot be raised remotely).
    #[serde(default)]
    max_memory_bytes: Option<u64>,
}

/// Response body for `POST /work/lease`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseResponse {
    pub job_id: u64,
    pub task_id: u64,
    pub attempt_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub seed: u64,
    pub block: u64,
    pub wasm_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuel: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    pub lease_secs: u64,
    pub heartbeat_secs: u64,
}

/// Request body for `POST /work/{job}/{attempt}/fail`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailRequest {
    pub reason: String,
    #[serde(default)]
    pub device: Option<String>,
}

/// Response body for `POST /work/{job}/{attempt}/fail`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailResponse {
    pub status: String,
}

/// Response body for `POST /work/{job}/{attempt}/heartbeat`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub lease_secs: u64,
    pub heartbeat_secs: u64,
}

/// Request body for `POST /work/{job}/{attempt}/result`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultRequest {
    pub hits: u64,
}

/// Response body for `POST /work/{job}/{attempt}/result`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultResponse {
    pub status: String,
    pub sha256: String,
}

/// Response body for `POST /work/{job}/{attempt}/abandon`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbandonResponse {
    pub status: String,
}

/// JSON error payload returned by HTTP routes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
}

/// Errors produced when starting or operating the coordinator.
#[derive(Debug)]
pub enum CoordinatorError {
    MissingToken,
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    Conflict(String),
    Gone(String),
    PayloadTooLarge(String),
    Storage(StorageError),
    Io(std::io::Error),
}

impl std::fmt::Display for CoordinatorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingToken => {
                f.write_str("ORBIT_TOKEN environment variable must be set and non-empty")
            }
            Self::BadRequest(msg) => write!(f, "bad request: {msg}"),
            Self::Forbidden(msg) => write!(f, "forbidden: {msg}"),
            Self::NotFound(msg) => write!(f, "not found: {msg}"),
            Self::Conflict(msg) => write!(f, "conflict: {msg}"),
            Self::Gone(msg) => write!(f, "gone: {msg}"),
            Self::PayloadTooLarge(msg) => write!(f, "payload too large: {msg}"),
            Self::Storage(err) => write!(f, "storage error: {err}"),
            Self::Io(err) => write!(f, "io error: {err}"),
        }
    }
}

impl std::error::Error for CoordinatorError {}

impl From<StorageError> for CoordinatorError {
    fn from(err: StorageError) -> Self {
        Self::Storage(err)
    }
}

impl From<std::io::Error> for CoordinatorError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl IntoResponse for CoordinatorError {
    fn into_response(self) -> Response {
        let status = match self {
            Self::MissingToken => StatusCode::INTERNAL_SERVER_ERROR,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Gone(_) => StatusCode::GONE,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Storage(_) | Self::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = ErrorBody {
            error: self.to_string(),
        };
        (status, Json(body)).into_response()
    }
}

impl Coordinator {
    /// Opens the SQLite event store, loads the `.wasm` module, recovers existing jobs
    /// (cancelling `DRAFT`/`READY` jobs, abandoning `UPLOADED`/`VERIFYING` attempts,
    /// giving `LEASED`/`RUNNING` attempts fresh deadlines), and runs post-change checks.
    pub async fn open(
        db_path: impl AsRef<Path>,
        wasm_bytes: Vec<u8>,
        token: String,
        config: CoordinatorConfig,
    ) -> Result<Self, CoordinatorError> {
        if token.is_empty() {
            return Err(CoordinatorError::MissingToken);
        }

        let store = EventStore::open(db_path).await?;
        let wasm_sha256 = sha256_hex(&wasm_bytes);
        let now = Instant::now();

        let job_ids = store.list_jobs().await?;
        let mut jobs = BTreeMap::new();
        let mut deadlines = BTreeMap::new();
        let mut attempt_workers = BTreeMap::new();
        let mut attempt_devices = BTreeMap::new();
        let mut task_failures = BTreeMap::new();
        let mut next_job_id = 1u64;

        let metrics = Arc::new(CoordinatorMetrics::default());

        for job_id in job_ids {
            let mut handle = store.open_job(job_id).await?;
            let kind = match store.load_generic_job_settings(job_id).await? {
                Some(settings) => JobKind::Generic(settings),
                None => JobKind::MonteCarlo(store.load_job_settings(job_id).await?),
            };

            let failures = store.load_task_failures(job_id).await?;
            if !failures.is_empty() {
                task_failures.insert(job_id, failures);
            }
            for (attempt_id, worker, device) in store.load_attempt_leases(job_id).await? {
                attempt_workers.insert((job_id, attempt_id), worker);
                attempt_devices.insert((job_id, attempt_id), device);
            }

            match handle.state().job() {
                JobState::Draft | JobState::Ready => {
                    apply_event_or_reload(&mut handle, Event::JobCancel, &metrics).await?;
                    apply_event_or_reload(&mut handle, Event::JobFinishCancel, &metrics).await?;
                }
                JobState::Cancelling => {
                    apply_event_or_reload(&mut handle, Event::JobFinishCancel, &metrics).await?;
                }
                JobState::Running | JobState::Suspended => {
                    let to_abandon: Vec<AttemptId> = handle
                        .state()
                        .attempts()
                        .iter()
                        .filter_map(|(&aid, attempt)| {
                            matches!(
                                attempt.state(),
                                AttemptState::Uploaded | AttemptState::Verifying
                            )
                            .then_some(aid)
                        })
                        .collect();

                    for attempt_id in to_abandon {
                        apply_event_or_reload(
                            &mut handle,
                            Event::AbandonAttempt { attempt_id },
                            &metrics,
                        )
                        .await?;
                    }

                    let fresh_deadline = now + config.lease_duration;
                    for (&attempt_id, attempt) in handle.state().attempts() {
                        if matches!(
                            attempt.state(),
                            AttemptState::Leased | AttemptState::Running
                        ) {
                            deadlines.insert((job_id, attempt_id), fresh_deadline);
                        }
                    }
                }
                JobState::Assembling
                | JobState::Succeeded
                | JobState::Cancelled
                | JobState::Failed => {}
            }

            let next_attempt_id = handle
                .state()
                .attempts()
                .keys()
                .last()
                .map_or(1, |id| id.0.saturating_add(1));
            next_job_id = next_job_id.max(job_id.0.saturating_add(1));
            jobs.insert(
                job_id,
                JobEntry {
                    handle,
                    kind,
                    next_attempt_id,
                },
            );
        }

        let coordinator = Self {
            inner: Arc::new(Mutex::new(CoordinatorInner {
                jobs,
                deadlines,
                workers: BTreeMap::new(),
                attempt_workers,
                attempt_devices,
                task_failures,
                next_job_id,
                blocked_devices: BTreeSet::new(),
            })),
            store,
            token: Arc::from(token),
            wasm_bytes: Arc::from(wasm_bytes),
            wasm_sha256: Arc::from(wasm_sha256),
            config,
            audit_percent: 0,
            audit_picker: RandomState::new(),
            metrics,
        };

        coordinator.run_post_change_checks_all().await?;
        Ok(coordinator)
    }

    async fn lock_inner(&self) -> TimedLockGuard<'_> {
        let start = Instant::now();
        let guard = self.inner.lock().await;
        let acquired_at = Instant::now();
        self.metrics
            .record_lock_wait(acquired_at.saturating_duration_since(start));
        TimedLockGuard {
            guard,
            metrics: &self.metrics,
            acquired_at,
        }
    }

    /// Returns a lock-free snapshot of cumulative coordinator timing counters.
    pub fn metrics_snapshot(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Percentage of results the coordinator recomputes itself (0 = off).
    pub fn with_audit_percent(mut self, percent: u8) -> Self {
        self.audit_percent = percent.min(100);
        self
    }

    /// Recomputes a result if picked for spot checking.
    /// Returns `AuditOutcome::Failed` if the sandbox traps, runs out of fuel, or produces no output.
    async fn audit_bytes(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
    ) -> Result<AuditOutcome, CoordinatorError> {
        let roll = self.audit_picker.hash_one((job_id.0, attempt_id.0)) % 100;
        if roll >= u64::from(self.audit_percent) {
            return Ok(AuditOutcome::Skip);
        }

        enum AuditWork {
            MonteCarlo {
                input: Vec<u8>,
            },
            Generic {
                module_sha256: String,
                task_id: TaskId,
                limits: Limits,
            },
        }

        let work = {
            let inner = self.lock_inner().await;
            let Some(entry) = inner.jobs.get(&job_id) else {
                return Ok(AuditOutcome::Skip);
            };
            let Some(attempt) = entry.handle.state().attempt(attempt_id) else {
                return Ok(AuditOutcome::Skip);
            };
            if !attempt.state().is_open() {
                return Ok(AuditOutcome::Skip);
            }
            match &entry.kind {
                JobKind::MonteCarlo(settings) => {
                    if settings.wasm_sha256.as_str() != &*self.wasm_sha256 {
                        return Err(CoordinatorError::Conflict(
                            "job uses a different computing file".to_owned(),
                        ));
                    }
                    let block = attempt.task_id().0 - 1;
                    AuditWork::MonteCarlo {
                        input: [settings.seed.to_le_bytes(), block.to_le_bytes()].concat(),
                    }
                }
                JobKind::Generic(settings) => AuditWork::Generic {
                    module_sha256: settings.module_sha256.clone(),
                    task_id: attempt.task_id(),
                    limits: Limits {
                        fuel: settings.fuel,
                        memory_bytes: settings.memory_bytes as usize,
                        output_bytes: settings.output_bytes as usize,
                    },
                },
            }
        };

        let (wasm, input, limits) = match work {
            AuditWork::MonteCarlo { input } => (
                self.wasm_bytes.to_vec(),
                input,
                Limits {
                    fuel: 500_000_000,
                    memory_bytes: 16 << 20,
                    output_bytes: 1 << 10,
                },
            ),
            AuditWork::Generic {
                module_sha256,
                task_id,
                limits,
            } => {
                let Some(wasm) =
                    timed_disk(&self.metrics, false, self.store.load_module(&module_sha256))
                        .await?
                else {
                    return Ok(AuditOutcome::Failed(format!(
                        "missing module {module_sha256}"
                    )));
                };
                let Some(input) = timed_disk(
                    &self.metrics,
                    false,
                    self.store.load_task_input(job_id, task_id),
                )
                .await?
                else {
                    return Ok(AuditOutcome::Failed(format!(
                        "missing input for task {}",
                        task_id.0
                    )));
                };
                (wasm, input.bytes, limits)
            }
        };

        // Recompute outside the lock so heartbeats are not held up.
        let audit_start = Instant::now();
        let result = tokio::task::spawn_blocking(move || orbit_sandbox::run(&wasm, &input, limits))
            .await
            .map_err(|err| std::io::Error::other(err.to_string()));
        self.metrics.record_audit(audit_start.elapsed());
        let result = result?;

        match result {
            Ok(output) => Ok(AuditOutcome::Expected(output.bytes)),
            Err(err) => Ok(AuditOutcome::Failed(format!("spot check failed: {err:?}"))),
        }
    }

    pub fn wasm_sha256(&self) -> &str {
        &self.wasm_sha256
    }

    /// Returns the configured timing parameters.
    pub fn config(&self) -> &CoordinatorConfig {
        &self.config
    }

    /// Builds the `axum` router. Only `GET /` is public; every other route
    /// requires the bearer token. Explicit body limits protect every write route.
    pub fn router(&self) -> Router {
        let protected = Router::new()
            .route(
                "/modules",
                post(handle_upload_module).layer(DefaultBodyLimit::max(MAX_MODULE_BYTES)),
            )
            .route("/modules/{sha256}", get(handle_get_module))
            .route(
                "/jobs",
                post(handle_create_job)
                    .layer(DefaultBodyLimit::max(MAX_JOBS_BODY_BYTES))
                    .get(handle_list_jobs),
            )
            .route("/jobs/{id}", get(handle_get_job))
            .route(
                "/jobs/{id}/cancel",
                post(handle_cancel_job).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route("/jobs/{id}/inputs/{task}", get(handle_get_task_input))
            .route("/jobs/{id}/results/{task}", get(handle_get_task_result))
            .route("/workers", get(handle_list_workers))
            .route("/metrics", get(handle_get_metrics))
            .route(
                "/work/lease",
                post(handle_lease_work).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route(
                "/work/{job}/{attempt}/heartbeat",
                post(handle_heartbeat).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route(
                "/work/{job}/{attempt}/result",
                post(handle_submit_result).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route(
                "/work/{job}/{attempt}/output",
                post(handle_submit_output).layer(DefaultBodyLimit::max(MAX_OUTPUT_BYTES as usize)),
            )
            .route(
                "/work/{job}/{attempt}/fail",
                post(handle_fail_attempt).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route(
                "/work/{job}/{attempt}/abandon",
                post(handle_abandon_attempt).layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT)),
            )
            .route("/wasm/{sha256}", get(handle_get_wasm))
            .layer(middleware::from_fn_with_state(
                self.clone(),
                require_token_middleware,
            ));

        Router::new()
            .route("/", get(handle_index))
            .merge(protected)
            .with_state(self.clone())
    }

    /// Reloads a single job from SQLite into the coordinator's cache.
    pub async fn reload_job(&self, job_id: JobId) -> Result<(), CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
        timed_disk(&self.metrics, true, entry.handle.reload()).await?;
        entry.next_attempt_id = entry
            .handle
            .state()
            .attempts()
            .keys()
            .last()
            .map_or(1, |id| id.0.saturating_add(1));
        Ok(())
    }

    /// Closes the underlying SQLite pool.
    pub async fn close(self) {
        self.store.close().await;
    }

    /// Expires `LEASED`/`RUNNING` attempts and abandons `UPLOADED`/`VERIFYING`
    /// attempts whose deadline is at or before `now`, then runs fail/assemble/succeed
    /// checks for every unfinished job.
    ///
    /// A deadline is removed only after its state change is saved; one job's error
    /// never prevents other jobs from being processed.
    pub async fn tick(&self, now: Instant) -> Result<(), CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let expired_keys: Vec<(JobId, AttemptId)> = inner
            .deadlines
            .iter()
            .filter_map(|(&key, &deadline)| (deadline <= now).then_some(key))
            .collect();

        let mut first_err: Option<CoordinatorError> = None;

        for (job_id, attempt_id) in expired_keys {
            let Some(entry) = inner.jobs.get_mut(&job_id) else {
                inner.deadlines.remove(&(job_id, attempt_id));
                continue;
            };
            let Some(attempt) = entry.handle.state().attempt(attempt_id) else {
                inner.deadlines.remove(&(job_id, attempt_id));
                continue;
            };
            let event = match attempt.state() {
                AttemptState::Leased | AttemptState::Running => {
                    Some(Event::ExpireAttempt { attempt_id })
                }
                AttemptState::Uploaded | AttemptState::Verifying => {
                    Some(Event::AbandonAttempt { attempt_id })
                }
                AttemptState::Expired
                | AttemptState::Accepted
                | AttemptState::Rejected
                | AttemptState::Abandoned
                | AttemptState::Superseded => None,
            };

            match event {
                Some(event) => {
                    match apply_event_or_reload(&mut entry.handle, event, &self.metrics).await {
                        Ok(()) => {
                            inner.deadlines.remove(&(job_id, attempt_id));
                            clear_attempt_worker(&mut inner, job_id, attempt_id);
                        }
                        Err(err) => {
                            if first_err.is_none() {
                                first_err = Some(err);
                            }
                        }
                    }
                }
                None => {
                    inner.deadlines.remove(&(job_id, attempt_id));
                    clear_attempt_worker(&mut inner, job_id, attempt_id);
                }
            }
        }

        // Run fail/assemble/succeed checks for every unfinished job so a failed
        // final write is retried on subsequent ticks.
        let unfinished_jobs: Vec<JobId> = inner
            .jobs
            .iter()
            .filter_map(|(&job_id, entry)| {
                (!entry.handle.state().job().is_terminal()).then_some(job_id)
            })
            .collect();

        for job_id in unfinished_jobs {
            if let Err(err) =
                run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Validates and stores a WebAssembly module (max 5 MiB, only `orbit.*` imports).
    pub async fn upload_module(
        &self,
        bytes: &[u8],
    ) -> Result<UploadModuleResponse, CoordinatorError> {
        if bytes.len() > MAX_MODULE_BYTES {
            return Err(CoordinatorError::PayloadTooLarge(format!(
                "module size {} exceeds limit ({MAX_MODULE_BYTES})",
                bytes.len()
            )));
        }
        let owned = bytes.to_vec();
        tokio::task::spawn_blocking(move || orbit_sandbox::validate_module(&owned))
            .await
            .map_err(|err| std::io::Error::other(err.to_string()))?
            .map_err(|err| CoordinatorError::BadRequest(format!("invalid module: {err:?}")))?;

        let sha256 = sha256_hex(bytes);
        timed_disk(&self.metrics, false, self.store.save_module(&sha256, bytes)).await?;
        Ok(UploadModuleResponse { sha256 })
    }

    /// Loads a stored WebAssembly module by SHA-256.
    pub async fn get_module(&self, sha256: &str) -> Result<Option<Vec<u8>>, CoordinatorError> {
        Ok(timed_disk(&self.metrics, false, self.store.load_module(sha256)).await?)
    }

    /// Loads stored input bytes for a task of a generic job.
    pub async fn get_task_input(
        &self,
        job_id: JobId,
        task_id: TaskId,
    ) -> Result<Option<Vec<u8>>, CoordinatorError> {
        Ok(timed_disk(
            &self.metrics,
            false,
            self.store.load_task_input(job_id, task_id),
        )
        .await?
        .map(|input| input.bytes))
    }

    /// Loads committed result bytes for a task, verifying the digest matches.
    pub async fn get_task_result(
        &self,
        job_id: JobId,
        task_id: TaskId,
    ) -> Result<Option<Vec<u8>>, CoordinatorError> {
        let committed = {
            let inner = self.lock_inner().await;
            let Some(entry) = inner.jobs.get(&job_id) else {
                return Ok(None);
            };
            let Some(task) = entry.handle.state().task(task_id) else {
                return Ok(None);
            };
            let Some(committed) = task.committed() else {
                return Ok(None);
            };
            *committed
        };

        let Some(stored) = timed_disk(
            &self.metrics,
            false,
            self.store.load_result(job_id, committed.attempt_id()),
        )
        .await?
        else {
            return Err(CoordinatorError::NotFound(format!(
                "missing saved result for job {} task {}",
                job_id.0, task_id.0
            )));
        };
        if sha256_bytes(&stored.bytes) != committed.digest().0 {
            return Err(CoordinatorError::Conflict(format!(
                "result hash mismatch for job {} task {}",
                job_id.0, task_id.0
            )));
        }
        Ok(Some(stored.bytes))
    }

    /// Creates a Monte Carlo job with one task per block and advances it to `RUNNING`.
    pub async fn create_job(&self, req: CreateJobRequest) -> Result<JobId, CoordinatorError> {
        if !(MIN_BLOCKS_PER_JOB..=MAX_BLOCKS_PER_JOB).contains(&req.blocks) {
            return Err(CoordinatorError::BadRequest(format!(
                "blocks must be between {MIN_BLOCKS_PER_JOB} and {MAX_BLOCKS_PER_JOB}"
            )));
        }

        let mut inner = self.lock_inner().await;
        let job_id = JobId(inner.next_job_id);
        inner.next_job_id = inner.next_job_id.saturating_add(1);
        let settings = JobSettings {
            seed: req.seed,
            blocks: req.blocks,
            wasm_sha256: self.wasm_sha256.to_string(),
        };

        let mut handle = timed_disk(
            &self.metrics,
            true,
            self.store.create_job_with_settings(job_id, &settings),
        )
        .await?;

        for task_num in 1..=req.blocks {
            apply_event_or_reload(
                &mut handle,
                Event::AddTask {
                    task_id: TaskId(task_num),
                    deps: vec![],
                },
                &self.metrics,
            )
            .await?;
        }
        apply_event_or_reload(&mut handle, Event::JobReady, &self.metrics).await?;
        apply_event_or_reload(&mut handle, Event::JobStart, &self.metrics).await?;

        debug_assert_eq!(handle.state().job(), JobState::Running);
        inner.jobs.insert(
            job_id,
            JobEntry {
                handle,
                kind: JobKind::MonteCarlo(settings),
                next_attempt_id: 1,
            },
        );
        Ok(job_id)
    }

    /// Creates a generic WebAssembly job with 1..=1000 inputs and advances it to `RUNNING`.
    pub async fn create_generic_job(
        &self,
        req: CreateGenericJobRequest,
    ) -> Result<JobId, CoordinatorError> {
        if !(MIN_BLOCKS_PER_JOB..=MAX_BLOCKS_PER_JOB).contains(&(req.inputs.len() as u64)) {
            return Err(CoordinatorError::BadRequest(format!(
                "inputs must contain between {MIN_BLOCKS_PER_JOB} and {MAX_BLOCKS_PER_JOB} items"
            )));
        }
        if req.fuel == 0 || req.fuel > MAX_FUEL_PER_TASK {
            return Err(CoordinatorError::BadRequest(format!(
                "fuel must be between 1 and {MAX_FUEL_PER_TASK}"
            )));
        }
        if req.output_bytes > MAX_OUTPUT_BYTES {
            return Err(CoordinatorError::BadRequest(format!(
                "output_bytes must be at most {MAX_OUTPUT_BYTES}"
            )));
        }
        let memory_bytes = req.memory_bytes.unwrap_or(DEFAULT_MEMORY_BYTES);
        if memory_bytes == 0 || memory_bytes > MAX_MEMORY_BYTES {
            return Err(CoordinatorError::BadRequest(format!(
                "memory_bytes must be between 1 and {MAX_MEMORY_BYTES}"
            )));
        }

        if timed_disk(&self.metrics, false, self.store.load_module(&req.module))
            .await?
            .is_none()
        {
            return Err(CoordinatorError::NotFound(format!(
                "module {} not found",
                req.module
            )));
        }

        let mut decoded_inputs = Vec::with_capacity(req.inputs.len());
        let mut total_bytes = 0usize;
        for (idx, encoded) in req.inputs.iter().enumerate() {
            let bytes = BASE64.decode(encoded).map_err(|err| {
                CoordinatorError::BadRequest(format!("input {} invalid base64: {err}", idx + 1))
            })?;
            if bytes.len() > MAX_INPUT_BYTES {
                return Err(CoordinatorError::PayloadTooLarge(format!(
                    "input {} size {} exceeds limit ({MAX_INPUT_BYTES})",
                    idx + 1,
                    bytes.len()
                )));
            }
            total_bytes = total_bytes.checked_add(bytes.len()).ok_or_else(|| {
                CoordinatorError::PayloadTooLarge("total inputs overflow".to_owned())
            })?;
            if total_bytes > MAX_TOTAL_INPUT_BYTES {
                return Err(CoordinatorError::PayloadTooLarge(format!(
                    "total input size {total_bytes} exceeds limit ({MAX_TOTAL_INPUT_BYTES})"
                )));
            }
            let sha256 = sha256_hex(&bytes);
            decoded_inputs.push((sha256, bytes));
        }

        let mut inner = self.lock_inner().await;
        let job_id = JobId(inner.next_job_id);
        inner.next_job_id = inner.next_job_id.saturating_add(1);

        let settings = GenericJobSettings {
            module_sha256: req.module,
            task_count: decoded_inputs.len() as u64,
            fuel: req.fuel,
            output_bytes: req.output_bytes,
            memory_bytes,
            failure_reason: None,
        };

        let mut handle = timed_disk(
            &self.metrics,
            true,
            self.store
                .create_generic_job(job_id, &settings, &decoded_inputs),
        )
        .await?;

        for task_num in 1..=settings.task_count {
            apply_event_or_reload(
                &mut handle,
                Event::AddTask {
                    task_id: TaskId(task_num),
                    deps: vec![],
                },
                &self.metrics,
            )
            .await?;
        }
        apply_event_or_reload(&mut handle, Event::JobReady, &self.metrics).await?;
        apply_event_or_reload(&mut handle, Event::JobStart, &self.metrics).await?;

        debug_assert_eq!(handle.state().job(), JobState::Running);
        inner.jobs.insert(
            job_id,
            JobEntry {
                handle,
                kind: JobKind::Generic(settings),
                next_attempt_id: 1,
            },
        );
        Ok(job_id)
    }

    /// Returns job status, progress, and (when `SUCCEEDED`) summed `hits`, `samples`, `pi`.
    pub async fn get_job(&self, job_id: JobId) -> Result<JobStatusResponse, CoordinatorError> {
        let inner = self.lock_inner().await;
        let entry = inner
            .jobs
            .get(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
        self.build_job_status(job_id, entry).await
    }

    /// Returns known workers seen since start-up (kept in memory only).
    pub async fn list_workers(&self, now: Instant) -> Vec<WorkerStatusResponse> {
        let inner = self.lock_inner().await;
        inner
            .workers
            .iter()
            .map(|(name, entry)| WorkerStatusResponse {
                name: name.clone(),
                device: entry.device.clone(),
                last_seen_secs: now.saturating_duration_since(entry.last_seen).as_secs(),
                current_job: entry.current_job,
                current_block: entry.current_block,
                blocked: inner.blocked_devices.contains(&entry.device),
                paused: entry.paused,
            })
            .collect()
    }

    /// Returns the latest 20 jobs, newest first, with the same fields as `get_job`.
    pub async fn list_jobs(&self) -> Result<Vec<JobStatusResponse>, CoordinatorError> {
        let inner = self.lock_inner().await;
        let mut out = Vec::with_capacity(inner.jobs.len().min(MAX_LIST_JOBS));
        for (&job_id, entry) in inner.jobs.iter().rev().take(MAX_LIST_JOBS) {
            out.push(self.build_job_status(job_id, entry).await?);
        }
        Ok(out)
    }

    async fn build_job_status(
        &self,
        job_id: JobId,
        entry: &JobEntry,
    ) -> Result<JobStatusResponse, CoordinatorError> {
        let state = entry.handle.state();
        let total_tasks = state.tasks().len();
        let committed_tasks = state
            .tasks()
            .values()
            .filter(|task| task.state() == TaskState::Committed)
            .count();

        let (kind, failure_reason, hits, samples, pi) = match &entry.kind {
            JobKind::MonteCarlo(settings) => {
                let (hits, samples, pi) = if state.job() == JobState::Succeeded {
                    let mut total_hits = 0u64;
                    for task in state.tasks().values() {
                        let committed = task.committed().ok_or_else(|| {
                            CoordinatorError::Conflict(
                                "succeeded job has uncommitted task".to_owned(),
                            )
                        })?;
                        let stored = timed_disk(
                            &self.metrics,
                            true,
                            self.store.load_result(job_id, committed.attempt_id()),
                        )
                        .await?
                        .ok_or_else(|| {
                            CoordinatorError::NotFound(format!(
                                "missing saved result for job {} attempt {}",
                                job_id.0,
                                committed.attempt_id().0
                            ))
                        })?;
                        let actual_digest = sha256_bytes(&stored.bytes);
                        if actual_digest != committed.digest().0 {
                            return Err(CoordinatorError::Conflict(format!(
                                "result hash mismatch for job {} attempt {}",
                                job_id.0,
                                committed.attempt_id().0
                            )));
                        }
                        let bytes: [u8; 8] = stored.bytes.try_into().map_err(|_| {
                            CoordinatorError::Conflict(format!(
                                "result bytes length invalid for job {} attempt {}",
                                job_id.0,
                                committed.attempt_id().0
                            ))
                        })?;
                        total_hits = total_hits
                            .checked_add(u64::from_le_bytes(bytes))
                            .ok_or_else(|| {
                                CoordinatorError::Conflict("hit sum overflow".to_owned())
                            })?;
                    }
                    let total_samples = settings.blocks * SAMPLES_PER_BLOCK;
                    let pi = 4.0 * total_hits as f64 / total_samples as f64;
                    (Some(total_hits), Some(total_samples), Some(pi))
                } else {
                    (None, None, None)
                };
                (Some("montecarlo".to_owned()), None, hits, samples, pi)
            }
            JobKind::Generic(settings) => (
                Some("generic".to_owned()),
                settings.failure_reason.clone(),
                None,
                None,
                None,
            ),
        };

        Ok(JobStatusResponse {
            job_id: job_id.0,
            status: state.job().to_string(),
            committed_tasks,
            total_tasks,
            kind,
            failure_reason,
            hits,
            samples,
            pi,
        })
    }

    /// Cancels a job and clears deadlines for its attempts.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<JobStatusResponse, CoordinatorError> {
        {
            let mut inner = self.lock_inner().await;
            let entry = inner
                .jobs
                .get_mut(&job_id)
                .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;

            match entry.handle.state().job() {
                JobState::Succeeded | JobState::Cancelled | JobState::Failed => {
                    return Err(CoordinatorError::Conflict(format!(
                        "job {} is already {}",
                        job_id.0,
                        entry.handle.state().job()
                    )));
                }
                JobState::Cancelling => {
                    apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel, &self.metrics)
                        .await?;
                }
                _ => {
                    apply_event_or_reload(&mut entry.handle, Event::JobCancel, &self.metrics)
                        .await?;
                    apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel, &self.metrics)
                        .await?;
                }
            }

            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            clear_job_workers(&mut inner, job_id);
        }
        self.get_job(job_id).await
    }

    /// Records a worker that is alive but taking no work.
    pub async fn mark_paused(
        &self,
        worker: &str,
        device: Option<&str>,
        now: Instant,
    ) -> Result<(), CoordinatorError> {
        if worker.trim().is_empty() {
            return Err(CoordinatorError::BadRequest(
                "worker name must not be empty".to_owned(),
            ));
        }
        let device = device.filter(|d| !d.trim().is_empty()).unwrap_or(worker);
        let mut inner = self.lock_inner().await;
        inner.workers.insert(
            worker.to_owned(),
            WorkerEntry {
                device: device.to_owned(),
                last_seen: now,
                current_job: None,
                current_block: None,
                paused: true,
            },
        );
        Ok(())
    }

    /// Leases the lowest-ID `PENDING` task from the lowest-ID `RUNNING` job
    /// using the worker name as its device and no memory cap filter.
    pub async fn lease_work(
        &self,
        worker: &str,
        now: Instant,
    ) -> Result<Option<LeaseResponse>, CoordinatorError> {
        self.lease_work_with_limits(worker, worker, None, now).await
    }

    /// Leases the lowest-ID `PENDING` task from the lowest-ID `RUNNING` job
    /// that fits within the worker's local `max_memory_bytes` cap and whose
    /// `device` is not blocked.
    pub async fn lease_work_with_limits(
        &self,
        worker: &str,
        device: &str,
        max_memory_bytes: Option<u64>,
        now: Instant,
    ) -> Result<Option<LeaseResponse>, CoordinatorError> {
        if worker.trim().is_empty() {
            return Err(CoordinatorError::BadRequest(
                "worker name must not be empty".to_owned(),
            ));
        }
        let device = if device.trim().is_empty() {
            worker
        } else {
            device
        };

        let mut inner = self.lock_inner().await;
        if inner.blocked_devices.contains(device) {
            if let Some(w) = inner.workers.get_mut(worker) {
                w.last_seen = now;
                w.device = device.to_owned();
            }
            return Ok(None);
        }

        let selected = inner.jobs.iter().find_map(|(&job_id, entry)| {
            if entry.handle.state().job() != JobState::Running {
                return None;
            }
            if matches!(&entry.kind, JobKind::MonteCarlo(s) if s.wasm_sha256 != self.wasm_sha256.as_ref())
            {
                return None;
            }
            // A laptop whose own memory limit is too small is never given this task.
            if let Some(cap) = max_memory_bytes
                && entry.kind.required_memory_bytes() > cap
            {
                return None;
            }
            let task_id = entry
                .handle
                .state()
                .tasks()
                .iter()
                .find_map(|(&tid, task)| {
                    (task.state() == TaskState::Pending
                        && task.failure_count() < MAX_ATTEMPTS_PER_TASK)
                        .then_some(tid)
                })?;
            Some((job_id, task_id))
        });

        let Some((job_id, task_id)) = selected else {
            inner
                .workers
                .entry(worker.to_owned())
                .and_modify(|w| {
                    w.device = device.to_owned();
                    w.last_seen = now;
                    w.current_job = None;
                    w.current_block = None;
                    w.paused = false;
                })
                .or_insert(WorkerEntry {
                    device: device.to_owned(),
                    last_seen: now,
                    current_job: None,
                    current_block: None,
                    paused: false,
                });
            return Ok(None);
        };

        let (attempt_id, lease_info) = {
            let entry = inner.jobs.get_mut(&job_id).expect("selected job exists");
            let attempt_id = AttemptId(entry.next_attempt_id);
            let lease_info = match &entry.kind {
                JobKind::MonteCarlo(s) => (None, s.seed, s.wasm_sha256.clone(), None, None, None),
                JobKind::Generic(s) => (
                    Some("generic".to_owned()),
                    0,
                    s.module_sha256.clone(),
                    Some(s.fuel),
                    Some(s.output_bytes),
                    Some(s.memory_bytes),
                ),
            };
            apply_event_or_reload(
                &mut entry.handle,
                Event::LeaseAttempt {
                    task_id,
                    attempt_id,
                },
                &self.metrics,
            )
            .await?;
            entry.next_attempt_id = entry.next_attempt_id.saturating_add(1);
            (attempt_id, lease_info)
        };
        // Start the timer at once: if a later write fails, the block still expires.
        inner
            .deadlines
            .insert((job_id, attempt_id), now + self.config.lease_duration);

        let (kind, seed, wasm_sha256, fuel, output_bytes, memory_bytes) = lease_info;
        let input_sha256 = if kind.is_some() {
            timed_disk(
                &self.metrics,
                true,
                self.store.load_task_input(job_id, task_id),
            )
            .await?
            .map(|input| input.sha256)
        } else {
            None
        };

        timed_disk(
            &self.metrics,
            true,
            self.store
                .save_attempt_lease(job_id, attempt_id, worker, device),
        )
        .await?;

        let block = task_id.0 - 1;
        inner
            .attempt_workers
            .insert((job_id, attempt_id), worker.to_owned());
        inner
            .attempt_devices
            .insert((job_id, attempt_id), device.to_owned());
        inner.workers.insert(
            worker.to_owned(),
            WorkerEntry {
                device: device.to_owned(),
                last_seen: now,
                current_job: Some(job_id.0),
                current_block: Some(block),
                paused: false,
            },
        );

        Ok(Some(LeaseResponse {
            job_id: job_id.0,
            task_id: task_id.0,
            attempt_id: attempt_id.0,
            kind,
            seed,
            block,
            wasm_sha256,
            input_sha256,
            fuel,
            output_bytes,
            memory_bytes,
            lease_secs: self.config.lease_duration.as_secs(),
            heartbeat_secs: self.config.heartbeat_interval.as_secs(),
        }))
    }

    /// Processes a worker heartbeat. First heartbeat moves `LEASED -> RUNNING`;
    /// later ones extend the deadline. Returns `Gone` (`410`) if the worker must stop.
    pub async fn heartbeat(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        now: Instant,
    ) -> Result<HeartbeatResponse, CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;

        if entry.handle.needs_reload() {
            timed_disk(&self.metrics, true, entry.handle.reload()).await?;
        }

        let attempt_state = entry
            .handle
            .state()
            .attempt(attempt_id)
            .ok_or_else(|| {
                CoordinatorError::NotFound(format!("job {} attempt {}", job_id.0, attempt_id.0))
            })?
            .state();

        if entry.handle.state().job() != JobState::Running || !attempt_state.is_live() {
            inner.deadlines.remove(&(job_id, attempt_id));
            touch_attempt_worker(&mut inner, job_id, attempt_id, now);
            clear_attempt_worker(&mut inner, job_id, attempt_id);
            return Err(CoordinatorError::Gone(format!(
                "attempt {} is no longer live ({attempt_state})",
                attempt_id.0
            )));
        }

        if attempt_state == AttemptState::Leased {
            apply_event_or_reload(
                &mut entry.handle,
                Event::StartAttempt { attempt_id },
                &self.metrics,
            )
            .await?;
        }

        inner
            .deadlines
            .insert((job_id, attempt_id), now + self.config.lease_duration);
        touch_attempt_worker(&mut inner, job_id, attempt_id, now);

        Ok(HeartbeatResponse {
            lease_secs: self.config.lease_duration.as_secs(),
            heartbeat_secs: self.config.heartbeat_interval.as_secs(),
        })
    }

    /// Abandons an open attempt immediately for the owner's Stop button without
    /// counting it as a failure.
    pub async fn abandon_attempt(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
    ) -> Result<AbandonResponse, CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;

        if entry.handle.needs_reload() {
            timed_disk(&self.metrics, true, entry.handle.reload()).await?;
        }

        let attempt = entry.handle.state().attempt(attempt_id).ok_or_else(|| {
            CoordinatorError::NotFound(format!("job {} attempt {}", job_id.0, attempt_id.0))
        })?;

        match attempt.state() {
            AttemptState::Abandoned => {
                inner.deadlines.remove(&(job_id, attempt_id));
                clear_attempt_worker(&mut inner, job_id, attempt_id);
                return Ok(AbandonResponse {
                    status: "abandoned".to_owned(),
                });
            }
            AttemptState::Accepted | AttemptState::Rejected | AttemptState::Superseded => {
                return Err(CoordinatorError::Conflict(format!(
                    "attempt {} is already {}",
                    attempt_id.0,
                    attempt.state()
                )));
            }
            AttemptState::Leased
            | AttemptState::Running
            | AttemptState::Uploaded
            | AttemptState::Verifying
            | AttemptState::Expired => {
                apply_event_or_reload(
                    &mut entry.handle,
                    Event::AbandonAttempt { attempt_id },
                    &self.metrics,
                )
                .await?;
                inner.deadlines.remove(&(job_id, attempt_id));
                clear_attempt_worker(&mut inner, job_id, attempt_id);
            }
        }

        run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await?;
        Ok(AbandonResponse {
            status: "abandoned".to_owned(),
        })
    }

    /// Reports a deterministic execution failure (`OutOfFuel`, `Trapped`,
    /// `NoOutput`, output limit exceeded) for a leased attempt.
    ///
    /// Accepted only from the `device` holding the attempt. Repeating `/fail`
    /// for the same attempt succeeds idempotently and counts only once.
    pub async fn fail_attempt(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        device: &str,
        reason: &str,
        now: Instant,
    ) -> Result<FailResponse, CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let (task_id, attempt_state) = {
            let entry = inner
                .jobs
                .get_mut(&job_id)
                .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
            if entry.handle.needs_reload() {
                timed_disk(&self.metrics, true, entry.handle.reload()).await?;
            }
            let attempt = entry.handle.state().attempt(attempt_id).ok_or_else(|| {
                CoordinatorError::NotFound(format!("job {} attempt {}", job_id.0, attempt_id.0))
            })?;
            (attempt.task_id(), attempt.state())
        };

        ensure_attempt_device(&inner, job_id, attempt_id, device)?;

        // Idempotent repeat: if this attempt already recorded a failure, count once.
        let already_recorded = inner
            .task_failures
            .get(&job_id)
            .is_some_and(|list| list.iter().any(|f| f.attempt_id == attempt_id));
        if already_recorded {
            run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await?;
            return Ok(FailResponse {
                status: "already_failed".to_owned(),
            });
        }

        if matches!(
            attempt_state,
            AttemptState::Accepted | AttemptState::Superseded | AttemptState::Abandoned
        ) {
            return Err(CoordinatorError::Conflict(format!(
                "attempt {} is already {}",
                attempt_id.0, attempt_state
            )));
        }

        let failure = TaskFailure {
            task_id,
            attempt_id,
            device: device.to_owned(),
            reason: truncate_reason(reason),
        };

        // Record the failure before applying state changes so a restart between
        // recording and failing the job still fails the job on startup / tick().
        if timed_disk(
            &self.metrics,
            true,
            self.store.record_task_failure(job_id, &failure),
        )
        .await?
        {
            inner.task_failures.entry(job_id).or_default().push(failure);
        }

        if attempt_state != AttemptState::Rejected {
            advance_attempt_to_rejected(&mut inner, job_id, attempt_id, now, &self.metrics).await?;
        }
        inner.deadlines.remove(&(job_id, attempt_id));
        clear_attempt_worker(&mut inner, job_id, attempt_id);

        run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await?;
        Ok(FailResponse {
            status: "failed".to_owned(),
        })
    }

    /// Validates, hashes, saves bytes first, and commits a Monte Carlo block result.
    ///
    /// Repeated uploads with identical bytes resume from the attempt's current
    /// state (or return `200` if already accepted). Repeated uploads with
    /// different bytes return `409 Conflict`.
    pub async fn submit_result(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        hits: u64,
        now: Instant,
    ) -> Result<ResultResponse, CoordinatorError> {
        if hits > SAMPLES_PER_BLOCK {
            return Err(CoordinatorError::BadRequest(format!(
                "hits {hits} exceeds samples per block ({SAMPLES_PER_BLOCK})"
            )));
        }
        // This route is for pi only: custom tasks must use /output, which checks
        // the device and the size.
        let custom = self
            .lock_inner()
            .await
            .jobs
            .get(&job_id)
            .is_some_and(|e| matches!(e.kind, JobKind::Generic(_)));
        if custom {
            return Err(CoordinatorError::Conflict(
                "this job takes /output, not /result".to_owned(),
            ));
        }
        self.submit_bytes_inner(job_id, attempt_id, &hits.to_le_bytes(), None, now)
            .await
    }

    /// Validates, hashes, saves bytes first, and commits a generic task output.
    ///
    /// Accepted only from the `device` holding the attempt. Spot-check traps or
    /// fuel exhaustion reject and block the device instead of returning `500`.
    pub async fn submit_output(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        device: &str,
        bytes: &[u8],
        now: Instant,
    ) -> Result<ResultResponse, CoordinatorError> {
        let max_output = {
            let inner = self.lock_inner().await;
            let entry = inner
                .jobs
                .get(&job_id)
                .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
            ensure_attempt_device(&inner, job_id, attempt_id, device)?;
            match &entry.kind {
                JobKind::Generic(s) => s.output_bytes as usize,
                JobKind::MonteCarlo(_) => 8,
            }
        };
        if bytes.len() > max_output {
            return Err(CoordinatorError::BadRequest(format!(
                "output size {} exceeds limit ({max_output})",
                bytes.len()
            )));
        }
        self.submit_bytes_inner(job_id, attempt_id, bytes, Some(device), now)
            .await
    }

    async fn submit_bytes_inner(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        bytes: &[u8],
        device_check: Option<&str>,
        now: Instant,
    ) -> Result<ResultResponse, CoordinatorError> {
        let digest_bytes = sha256_bytes(bytes);
        let sha256 = hex::encode(digest_bytes);
        let digest = ResultDigest(digest_bytes);
        let audit = self.audit_bytes(job_id, attempt_id).await?;

        let mut inner = self.lock_inner().await;
        if let Some(device) = device_check {
            ensure_attempt_device(&inner, job_id, attempt_id, device)?;
        }

        let (job_state, attempt_state, task_id, task_state) = {
            let entry = inner
                .jobs
                .get_mut(&job_id)
                .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
            if entry.handle.needs_reload() {
                timed_disk(&self.metrics, true, entry.handle.reload()).await?;
            }
            let state = entry.handle.state();
            let attempt = state.attempt(attempt_id).ok_or_else(|| {
                CoordinatorError::NotFound(format!("job {} attempt {}", job_id.0, attempt_id.0))
            })?;
            let task = state.task(attempt.task_id()).ok_or_else(|| {
                CoordinatorError::NotFound(format!("task {}", attempt.task_id().0))
            })?;
            (
                state.job(),
                attempt.state(),
                attempt.task_id(),
                task.state(),
            )
        };

        // Already-accepted duplicate check.
        if attempt_state == AttemptState::Accepted {
            let existing = timed_disk(
                &self.metrics,
                true,
                self.store.load_result(job_id, attempt_id),
            )
            .await?;
            return match existing {
                Some(stored) if stored.sha256 == sha256 && stored.bytes == bytes => {
                    Ok(ResultResponse {
                        status: "duplicate".to_owned(),
                        sha256,
                    })
                }
                _ => Err(CoordinatorError::Conflict(format!(
                    "attempt {} already accepted with a different result",
                    attempt_id.0
                ))),
            };
        }

        // Terminal losing states always get 409 without touching saved results.
        if matches!(
            attempt_state,
            AttemptState::Superseded | AttemptState::Abandoned | AttemptState::Rejected
        ) {
            return Err(CoordinatorError::Conflict(format!(
                "attempt {} is {}",
                attempt_id.0, attempt_state
            )));
        }

        if job_state != JobState::Running {
            return Err(CoordinatorError::Conflict(format!(
                "job {} is {}",
                job_id.0, job_state
            )));
        }

        if task_state == TaskState::Committed {
            return Err(CoordinatorError::Conflict(format!(
                "task {} is already committed",
                task_id.0
            )));
        }

        let audit_failed = match audit {
            AuditOutcome::Skip => None,
            AuditOutcome::Expected(expected) if expected == bytes => None,
            AuditOutcome::Expected(_) => {
                Some("result failed the check; this device is blocked".to_owned())
            }
            AuditOutcome::Failed(reason) => Some(format!(
                "result rejected because spot check failed ({reason}); this device is blocked"
            )),
        };
        if let Some(msg) = audit_failed {
            reject_and_block(
                &self.store,
                &mut inner,
                job_id,
                attempt_id,
                now,
                &self.metrics,
            )
            .await?;
            return Err(CoordinatorError::Conflict(msg));
        }

        // Save exact result bytes BEFORE any state transition.
        if let Err(err) = timed_disk(
            &self.metrics,
            true,
            self.store.save_result(job_id, attempt_id, &sha256, bytes),
        )
        .await
        {
            return match err {
                StorageError::ResultMismatch { .. } => Err(CoordinatorError::Conflict(format!(
                    "attempt {} already has a different uploaded result",
                    attempt_id.0
                ))),
                other => Err(CoordinatorError::Storage(other)),
            };
        }

        // Resume from the attempt's current state all the way to commit.
        let mut current = attempt_state;
        let deadline = now + self.config.lease_duration;

        if current == AttemptState::Leased {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(
                &mut entry.handle,
                Event::StartAttempt { attempt_id },
                &self.metrics,
            )
            .await?;
            current = AttemptState::Running;
        }

        if matches!(current, AttemptState::Running | AttemptState::Expired) {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(
                &mut entry.handle,
                Event::UploadAttempt { attempt_id },
                &self.metrics,
            )
            .await?;
            inner.deadlines.insert((job_id, attempt_id), deadline);
            current = AttemptState::Uploaded;
        }

        if current == AttemptState::Uploaded {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(
                &mut entry.handle,
                Event::StartVerifyingAttempt { attempt_id },
                &self.metrics,
            )
            .await?;
            inner.deadlines.insert((job_id, attempt_id), deadline);
            current = AttemptState::Verifying;
        }

        if current == AttemptState::Verifying {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(
                &mut entry.handle,
                Event::CommitAttempt { attempt_id, digest },
                &self.metrics,
            )
            .await?;
        }

        // Remove deadlines for any attempt on this task that is no longer live.
        let task_attempts: Vec<(JobId, AttemptId)> = {
            let entry = inner.jobs.get(&job_id).expect("job exists");
            entry
                .handle
                .state()
                .attempts()
                .iter()
                .filter_map(|(&aid, attempt)| {
                    (attempt.task_id() == task_id && !attempt.state().is_live())
                        .then_some((job_id, aid))
                })
                .collect()
        };
        for key in task_attempts {
            inner.deadlines.remove(&key);
            clear_attempt_worker(&mut inner, key.0, key.1);
        }
        if let Some(worker_name) = inner.attempt_workers.get(&(job_id, attempt_id)).cloned()
            && let Some(worker) = inner.workers.get_mut(&worker_name)
        {
            worker.last_seen = now;
        }
        clear_attempt_worker(&mut inner, job_id, attempt_id);

        run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await?;

        Ok(ResultResponse {
            status: "accepted".to_owned(),
            sha256,
        })
    }

    async fn run_post_change_checks_all(&self) -> Result<(), CoordinatorError> {
        let mut inner = self.lock_inner().await;
        let job_ids: Vec<JobId> = inner.jobs.keys().copied().collect();
        for job_id in job_ids {
            run_post_change_checks_for_job(&self.store, &mut inner, job_id, &self.metrics).await?;
        }
        Ok(())
    }
}

enum AuditOutcome {
    Skip,
    Expected(Vec<u8>),
    Failed(String),
}

async fn advance_attempt_to_rejected(
    inner: &mut CoordinatorInner,
    job_id: JobId,
    attempt_id: AttemptId,
    now: Instant,
    metrics: &CoordinatorMetrics,
) -> Result<(), CoordinatorError> {
    // The deadline lets tick() clean up if a write fails part-way.
    inner.deadlines.insert((job_id, attempt_id), now);
    let entry = inner.jobs.get_mut(&job_id).expect("job exists");
    for event in [
        Event::StartAttempt { attempt_id },
        Event::UploadAttempt { attempt_id },
        Event::StartVerifyingAttempt { attempt_id },
        Event::RejectAttempt { attempt_id },
    ] {
        let state = entry.handle.state().attempt(attempt_id).map(|a| a.state());
        let applies = match event {
            Event::StartAttempt { .. } => state == Some(AttemptState::Leased),
            Event::UploadAttempt { .. } => {
                matches!(state, Some(AttemptState::Running | AttemptState::Expired))
            }
            Event::StartVerifyingAttempt { .. } => state == Some(AttemptState::Uploaded),
            _ => state == Some(AttemptState::Verifying),
        };
        if applies {
            apply_event_or_reload(&mut entry.handle, event, metrics).await?;
        }
    }
    inner.deadlines.remove(&(job_id, attempt_id));
    Ok(())
}

/// Rejects a false result, blocks the device, and takes back all open attempts
/// held by any thread on that device.
async fn reject_and_block(
    store: &EventStore,
    inner: &mut CoordinatorInner,
    job_id: JobId,
    attempt_id: AttemptId,
    now: Instant,
    metrics: &CoordinatorMetrics,
) -> Result<(), CoordinatorError> {
    advance_attempt_to_rejected(inner, job_id, attempt_id, now, metrics).await?;

    // Block by device name so all `--threads` lanes on that laptop stop together.
    if let Some(device) = inner.attempt_devices.get(&(job_id, attempt_id)).cloned() {
        inner.blocked_devices.insert(device.clone());
        let theirs: Vec<(JobId, AttemptId)> = inner
            .attempt_devices
            .iter()
            .filter(|&(&key, owner)| owner == &device && key != (job_id, attempt_id))
            .map(|(&key, _)| key)
            .collect();
        for (job, attempt) in theirs {
            let entry = inner.jobs.get_mut(&job).expect("job exists");
            let open = entry
                .handle
                .state()
                .attempt(attempt)
                .is_some_and(|a| a.state().is_open());
            if open {
                let event = Event::AbandonAttempt {
                    attempt_id: attempt,
                };
                apply_event_or_reload(&mut entry.handle, event, metrics).await?;
            }
            inner.deadlines.remove(&(job, attempt));
            clear_attempt_worker(inner, job, attempt);
        }
    }
    clear_attempt_worker(inner, job_id, attempt_id);
    run_post_change_checks_for_job(store, inner, job_id, metrics).await
}

async fn apply_event_or_reload(
    handle: &mut JobHandle,
    event: Event,
    metrics: &CoordinatorMetrics,
) -> Result<(), CoordinatorError> {
    if handle.needs_reload() {
        timed_disk(metrics, true, handle.reload()).await?;
    }
    match timed_disk(metrics, true, handle.apply(event)).await {
        Ok(_) => Ok(()),
        Err(
            err @ (StorageError::Conflict { .. }
            | StorageError::ReloadRequired { .. }
            | StorageError::CommitUncertain { .. }),
        ) => {
            let _ = timed_disk(metrics, true, handle.reload()).await;
            Err(CoordinatorError::Storage(err))
        }
        Err(err) => Err(CoordinatorError::Storage(err)),
    }
}

async fn run_post_change_checks_for_job(
    store: &EventStore,
    inner: &mut CoordinatorInner,
    job_id: JobId,
    metrics: &CoordinatorMetrics,
) -> Result<(), CoordinatorError> {
    let fail_reason = {
        let Some(entry) = inner.jobs.get(&job_id) else {
            return Ok(());
        };
        if entry.handle.state().job() == JobState::Running
            && matches!(entry.kind, JobKind::Generic(_))
        {
            generic_job_failure_reason(entry.handle.state(), inner.task_failures.get(&job_id))
        } else {
            None
        }
    };

    if let Some(reason) = fail_reason {
        timed_disk(metrics, true, store.set_job_failure_reason(job_id, &reason)).await?;
        let entry = inner.jobs.get_mut(&job_id).expect("job exists");
        apply_event_or_reload(&mut entry.handle, Event::JobFail, metrics).await?;
        if let JobKind::Generic(settings) = &mut entry.kind {
            settings.failure_reason = Some(reason);
        }
        inner.deadlines.retain(|&(jid, _), _| jid != job_id);
        clear_job_workers(inner, job_id);
        return Ok(());
    }

    let Some(entry) = inner.jobs.get_mut(&job_id) else {
        return Ok(());
    };

    if entry.handle.state().job() == JobState::Running {
        let fail_task_id = entry
            .handle
            .state()
            .tasks()
            .iter()
            .find_map(|(&task_id, task)| {
                (matches!(task.state(), TaskState::Pending | TaskState::Active)
                    && task.failure_count() >= MAX_ATTEMPTS_PER_TASK
                    && !entry.handle.state().has_live_attempt(task_id))
                .then_some(task_id)
            });

        if let Some(task_id) = fail_task_id {
            apply_event_or_reload(&mut entry.handle, Event::FailTask { task_id }, metrics).await?;
            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            clear_job_workers(inner, job_id);
            return Ok(());
        }

        if entry.handle.state().all_tasks_committed() {
            apply_event_or_reload(&mut entry.handle, Event::JobBeginAssembling, metrics).await?;
            apply_event_or_reload(&mut entry.handle, Event::JobSucceed, metrics).await?;
            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            clear_job_workers(inner, job_id);
            return Ok(());
        }
    }

    if entry.handle.state().job() == JobState::Assembling {
        apply_event_or_reload(&mut entry.handle, Event::JobSucceed, metrics).await?;
        inner.deadlines.retain(|&(jid, _), _| jid != job_id);
        clear_job_workers(inner, job_id);
    } else if entry.handle.state().job() == JobState::Cancelling {
        apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel, metrics).await?;
        inner.deadlines.retain(|&(jid, _), _| jid != job_id);
        clear_job_workers(inner, job_id);
    }

    Ok(())
}

fn generic_job_failure_reason(
    state: &orbit_core::State,
    failures: Option<&Vec<TaskFailure>>,
) -> Option<String> {
    let list = failures?;
    for (&task_id, task) in state.tasks() {
        if task.state().is_terminal() {
            continue;
        }
        let task_list: Vec<&TaskFailure> = list.iter().filter(|f| f.task_id == task_id).collect();
        if task_list.is_empty() {
            continue;
        }
        let distinct_devices: BTreeSet<&str> =
            task_list.iter().map(|f| f.device.as_str()).collect();
        let last_reason = &task_list[task_list.len() - 1].reason;
        if distinct_devices.len() >= DISTINCT_DEVICE_FAILURE_LIMIT {
            return Some(format!(
                "task {} failed on {} distinct devices: {}",
                task_id.0,
                distinct_devices.len(),
                last_reason
            ));
        }
        if task_list.len() >= TOTAL_TASK_FAILURE_LIMIT {
            return Some(format!(
                "task {} failed {} times: {}",
                task_id.0,
                task_list.len(),
                last_reason
            ));
        }
    }
    None
}

fn ensure_attempt_device(
    inner: &CoordinatorInner,
    job_id: JobId,
    attempt_id: AttemptId,
    device: &str,
) -> Result<(), CoordinatorError> {
    if device.trim().is_empty() {
        return Err(CoordinatorError::Forbidden(
            "missing device identity".to_owned(),
        ));
    }
    if let Some(holder) = inner.attempt_devices.get(&(job_id, attempt_id))
        && holder != device
    {
        return Err(CoordinatorError::Forbidden(format!(
            "attempt {} belongs to a different device",
            attempt_id.0
        )));
    }
    Ok(())
}

fn truncate_reason(reason: &str) -> String {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return "execution failed".to_owned();
    }
    trimmed.chars().take(512).collect()
}

async fn require_token_middleware(
    AxumState(coordinator): AxumState<Coordinator>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|provided| {
            constant_time_eq(provided.as_bytes(), coordinator.token.as_bytes())
        });

    if !authorized {
        let body = ErrorBody {
            error: "missing or invalid token".to_owned(),
        };
        return (StatusCode::UNAUTHORIZED, Json(body)).into_response();
    }

    next.run(request).await
}

async fn handle_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn handle_list_jobs(
    AxumState(coordinator): AxumState<Coordinator>,
) -> Result<Json<Vec<JobStatusResponse>>, CoordinatorError> {
    Ok(Json(coordinator.list_jobs().await?))
}

async fn handle_list_workers(
    AxumState(coordinator): AxumState<Coordinator>,
) -> Json<Vec<WorkerStatusResponse>> {
    Json(coordinator.list_workers(Instant::now()).await)
}

async fn handle_get_metrics(
    AxumState(coordinator): AxumState<Coordinator>,
) -> Json<MetricsSnapshot> {
    Json(coordinator.metrics_snapshot())
}

async fn handle_upload_module(
    AxumState(coordinator): AxumState<Coordinator>,
    body: Bytes,
) -> Result<(StatusCode, Json<UploadModuleResponse>), CoordinatorError> {
    let resp = coordinator.upload_module(&body).await?;
    Ok((StatusCode::CREATED, Json(resp)))
}

async fn handle_get_module(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath(sha256): AxumPath<String>,
) -> Result<Response, CoordinatorError> {
    let Some(bytes) = coordinator.get_module(&sha256).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/wasm"),
    );
    Ok(response)
}

async fn handle_create_job(
    AxumState(coordinator): AxumState<Coordinator>,
    Json(body): Json<CreateJobBody>,
) -> Result<(StatusCode, Json<CreateJobResponse>), CoordinatorError> {
    let job_id = match body {
        CreateJobBody::MonteCarlo(req) => coordinator.create_job(req).await?,
        CreateJobBody::Generic(req) => coordinator.create_generic_job(req).await?,
    };
    Ok((
        StatusCode::CREATED,
        Json(CreateJobResponse { job_id: job_id.0 }),
    ))
}

async fn handle_get_job(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<JobStatusResponse>, CoordinatorError> {
    Ok(Json(coordinator.get_job(JobId(id)).await?))
}

async fn handle_get_task_input(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((id, task)): AxumPath<(u64, u64)>,
) -> Result<Response, CoordinatorError> {
    let Some(bytes) = coordinator.get_task_input(JobId(id), TaskId(task)).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    Ok(response)
}

async fn handle_get_task_result(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((id, task)): AxumPath<(u64, u64)>,
) -> Result<Response, CoordinatorError> {
    let Some(bytes) = coordinator.get_task_result(JobId(id), TaskId(task)).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    Ok(response)
}

async fn handle_cancel_job(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath(id): AxumPath<u64>,
) -> Result<Json<JobStatusResponse>, CoordinatorError> {
    Ok(Json(coordinator.cancel_job(JobId(id)).await?))
}

async fn handle_lease_work(
    AxumState(coordinator): AxumState<Coordinator>,
    Json(body): Json<LeaseBody>,
) -> Result<Response, CoordinatorError> {
    let req = body.request;
    let device = body
        .device
        .as_deref()
        .filter(|d| !d.trim().is_empty())
        .unwrap_or(&req.worker);
    if body.paused {
        coordinator
            .mark_paused(&req.worker, Some(device), Instant::now())
            .await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    match coordinator
        .lease_work_with_limits(&req.worker, device, body.max_memory_bytes, Instant::now())
        .await?
    {
        Some(lease) => Ok((StatusCode::OK, Json(lease)).into_response()),
        None => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

async fn handle_heartbeat(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((job, attempt)): AxumPath<(u64, u64)>,
) -> Result<Json<HeartbeatResponse>, CoordinatorError> {
    Ok(Json(
        coordinator
            .heartbeat(JobId(job), AttemptId(attempt), Instant::now())
            .await?,
    ))
}

async fn handle_submit_result(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((job, attempt)): AxumPath<(u64, u64)>,
    Json(req): Json<ResultRequest>,
) -> Result<Json<ResultResponse>, CoordinatorError> {
    Ok(Json(
        coordinator
            .submit_result(JobId(job), AttemptId(attempt), req.hits, Instant::now())
            .await?,
    ))
}

async fn handle_submit_output(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((job, attempt)): AxumPath<(u64, u64)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ResultResponse>, CoordinatorError> {
    let device = extract_device_header(&headers)
        .ok_or_else(|| CoordinatorError::Forbidden(format!("missing {DEVICE_HEADER} header")))?;
    Ok(Json(
        coordinator
            .submit_output(
                JobId(job),
                AttemptId(attempt),
                device,
                &body,
                Instant::now(),
            )
            .await?,
    ))
}

async fn handle_fail_attempt(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((job, attempt)): AxumPath<(u64, u64)>,
    headers: HeaderMap,
    Json(req): Json<FailRequest>,
) -> Result<Json<FailResponse>, CoordinatorError> {
    let device = extract_device_header(&headers)
        .or(req.device.as_deref())
        .filter(|d| !d.trim().is_empty())
        .ok_or_else(|| CoordinatorError::Forbidden("missing device identity".to_owned()))?;
    Ok(Json(
        coordinator
            .fail_attempt(
                JobId(job),
                AttemptId(attempt),
                device,
                &req.reason,
                Instant::now(),
            )
            .await?,
    ))
}

fn extract_device_header(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(DEVICE_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

async fn handle_abandon_attempt(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath((job, attempt)): AxumPath<(u64, u64)>,
) -> Result<Json<AbandonResponse>, CoordinatorError> {
    Ok(Json(
        coordinator
            .abandon_attempt(JobId(job), AttemptId(attempt))
            .await?,
    ))
}

async fn handle_get_wasm(
    AxumState(coordinator): AxumState<Coordinator>,
    AxumPath(sha256): AxumPath<String>,
) -> Response {
    if !constant_time_eq(sha256.as_bytes(), coordinator.wasm_sha256.as_bytes()) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut response = Response::new(Body::from(coordinator.wasm_bytes.to_vec()));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/wasm"),
    );
    response
}

fn touch_attempt_worker(
    inner: &mut CoordinatorInner,
    job_id: JobId,
    attempt_id: AttemptId,
    now: Instant,
) {
    if let Some(name) = inner.attempt_workers.get(&(job_id, attempt_id)).cloned()
        && let Some(worker) = inner.workers.get_mut(&name)
    {
        worker.last_seen = now;
    }
}

fn clear_attempt_worker(inner: &mut CoordinatorInner, job_id: JobId, attempt_id: AttemptId) {
    if let Some(name) = inner.attempt_workers.remove(&(job_id, attempt_id))
        && let Some(worker) = inner.workers.get_mut(&name)
        && worker.current_job == Some(job_id.0)
    {
        worker.current_job = None;
        worker.current_block = None;
    }
}

fn clear_job_workers(inner: &mut CoordinatorInner, job_id: JobId) {
    let keys: Vec<(JobId, AttemptId)> = inner
        .attempt_workers
        .keys()
        .copied()
        .filter(|&(jid, _)| jid == job_id)
        .collect();
    for key in keys {
        clear_attempt_worker(inner, key.0, key.1);
    }
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(sha256_bytes(bytes))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
