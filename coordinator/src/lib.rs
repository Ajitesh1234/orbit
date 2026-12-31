//! HTTP/JSON coordinator over `orbit-storage` and `orbit-core`.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Request, State as AxumState};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use orbit_core::{
    AttemptId, AttemptState, Event, JobId, JobState, MAX_ATTEMPTS_PER_TASK, ResultDigest, TaskId,
    TaskState,
};
use orbit_sandbox::Limits;
use orbit_storage::{EventStore, JobHandle, JobSettings, StorageError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

/// Fixed sample count per Monte Carlo block.
pub const SAMPLES_PER_BLOCK: u64 = 1_000_000;
/// Minimum allowed blocks per job.
pub const MIN_BLOCKS_PER_JOB: u64 = 1;
/// Maximum allowed blocks per job.
pub const MAX_BLOCKS_PER_JOB: u64 = 1_000;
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
}

struct JobEntry {
    handle: JobHandle,
    settings: JobSettings,
    next_attempt_id: u64,
}

struct WorkerEntry {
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
    next_job_id: u64,
    /// Workers caught sending a false result (kept in memory only).
    blocked: BTreeSet<String>,
}

/// Request body for `POST /jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateJobRequest {
    pub seed: u64,
    pub blocks: u64,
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

/// What a worker actually sends: the request, plus its pause state.
#[derive(Deserialize)]
struct LeaseBody {
    #[serde(flatten)]
    request: LeaseRequest,
    /// Set when the owner's limits are holding the worker back.
    #[serde(default)]
    paused: bool,
}

/// Response body for `POST /work/lease`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseResponse {
    pub job_id: u64,
    pub task_id: u64,
    pub attempt_id: u64,
    pub seed: u64,
    pub block: u64,
    pub wasm_sha256: String,
    pub lease_secs: u64,
    pub heartbeat_secs: u64,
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
    NotFound(String),
    Conflict(String),
    Gone(String),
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
            Self::NotFound(msg) => write!(f, "not found: {msg}"),
            Self::Conflict(msg) => write!(f, "conflict: {msg}"),
            Self::Gone(msg) => write!(f, "gone: {msg}"),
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
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::Gone(_) => StatusCode::GONE,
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
        let mut next_job_id = 1u64;

        for job_id in job_ids {
            let mut handle = store.open_job(job_id).await?;
            let settings = store.load_job_settings(job_id).await?;

            match handle.state().job() {
                JobState::Draft | JobState::Ready => {
                    apply_event_or_reload(&mut handle, Event::JobCancel).await?;
                    apply_event_or_reload(&mut handle, Event::JobFinishCancel).await?;
                }
                JobState::Cancelling => {
                    apply_event_or_reload(&mut handle, Event::JobFinishCancel).await?;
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
                        apply_event_or_reload(&mut handle, Event::AbandonAttempt { attempt_id })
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
                    settings,
                    next_attempt_id,
                },
            );
        }

        let coordinator = Self {
            inner: Arc::new(Mutex::new(CoordinatorInner {
                jobs,
                deadlines,
                workers: BTreeMap::new(),
                attempt_workers: BTreeMap::new(),
                next_job_id,
                blocked: BTreeSet::new(),
            })),
            store,
            token: Arc::from(token),
            wasm_bytes: Arc::from(wasm_bytes),
            wasm_sha256: Arc::from(wasm_sha256),
            config,
            audit_percent: 0,
            audit_picker: RandomState::new(),
        };

        coordinator.run_post_change_checks_all().await?;
        Ok(coordinator)
    }

    /// Returns the lowercase hex SHA-256 of the loaded Monte Carlo `.wasm` file.
    /// Percentage of results the coordinator recomputes itself (0 = off).
    pub fn with_audit_percent(mut self, percent: u8) -> Self {
        self.audit_percent = percent.min(100);
        self
    }

    /// The true value of a block, if this result was picked for checking.
    async fn audit_value(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
    ) -> Result<Option<u64>, CoordinatorError> {
        let roll = self.audit_picker.hash_one((job_id.0, attempt_id.0)) % 100;
        if roll >= u64::from(self.audit_percent) {
            return Ok(None);
        }
        let input = {
            let inner = self.inner.lock().await;
            let Some(entry) = inner.jobs.get(&job_id) else {
                return Ok(None);
            };
            let Some(attempt) = entry.handle.state().attempt(attempt_id) else {
                return Ok(None);
            };
            if !attempt.state().is_open() {
                return Ok(None);
            }
            if entry.settings.wasm_sha256.as_str() != &*self.wasm_sha256 {
                return Err(CoordinatorError::Conflict(
                    "job uses a different computing file".to_owned(),
                ));
            }
            let block = attempt.task_id().0 - 1;
            [entry.settings.seed.to_le_bytes(), block.to_le_bytes()].concat()
        };
        // Recompute outside the lock so heartbeats are not held up.
        let wasm = self.wasm_bytes.clone();
        let limits = Limits {
            fuel: 500_000_000,
            memory_bytes: 16 << 20,
            output_bytes: 1 << 10,
        };
        let output = tokio::task::spawn_blocking(move || orbit_sandbox::run(&wasm, &input, limits))
            .await
            .map_err(|err| std::io::Error::other(err.to_string()))?
            .map_err(|err| std::io::Error::other(format!("check failed: {err:?}")))?;
        let bytes = output
            .bytes
            .try_into()
            .map_err(|_| std::io::Error::other("check returned the wrong size"))?;
        Ok(Some(u64::from_le_bytes(bytes)))
    }

    pub fn wasm_sha256(&self) -> &str {
        &self.wasm_sha256
    }

    /// Returns the configured timing parameters.
    pub fn config(&self) -> &CoordinatorConfig {
        &self.config
    }

    /// Builds the `axum` router. Only `GET /` is public; every other route
    /// requires the bearer token.
    pub fn router(&self) -> Router {
        let protected = Router::new()
            .route("/jobs", post(handle_create_job).get(handle_list_jobs))
            .route("/jobs/{id}", get(handle_get_job))
            .route("/jobs/{id}/cancel", post(handle_cancel_job))
            .route("/workers", get(handle_list_workers))
            .route("/work/lease", post(handle_lease_work))
            .route("/work/{job}/{attempt}/heartbeat", post(handle_heartbeat))
            .route("/work/{job}/{attempt}/result", post(handle_submit_result))
            .route(
                "/work/{job}/{attempt}/abandon",
                post(handle_abandon_attempt),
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
        let mut inner = self.inner.lock().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
        entry.handle.reload().await?;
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
        let mut inner = self.inner.lock().await;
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
                Some(event) => match apply_event_or_reload(&mut entry.handle, event).await {
                    Ok(()) => {
                        inner.deadlines.remove(&(job_id, attempt_id));
                        clear_attempt_worker(&mut inner, job_id, attempt_id);
                    }
                    Err(err) => {
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                },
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
            if let Err(err) = run_post_change_checks_for_job(&mut inner, job_id).await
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

    /// Creates a job with one task per block and advances it to `RUNNING`.
    pub async fn create_job(&self, req: CreateJobRequest) -> Result<JobId, CoordinatorError> {
        if !(MIN_BLOCKS_PER_JOB..=MAX_BLOCKS_PER_JOB).contains(&req.blocks) {
            return Err(CoordinatorError::BadRequest(format!(
                "blocks must be between {MIN_BLOCKS_PER_JOB} and {MAX_BLOCKS_PER_JOB}"
            )));
        }

        let mut inner = self.inner.lock().await;
        let job_id = JobId(inner.next_job_id);
        inner.next_job_id = inner.next_job_id.saturating_add(1);
        let settings = JobSettings {
            seed: req.seed,
            blocks: req.blocks,
            wasm_sha256: self.wasm_sha256.to_string(),
        };

        let mut handle = self
            .store
            .create_job_with_settings(job_id, &settings)
            .await?;

        for task_num in 1..=req.blocks {
            apply_event_or_reload(
                &mut handle,
                Event::AddTask {
                    task_id: TaskId(task_num),
                    deps: vec![],
                },
            )
            .await?;
        }
        apply_event_or_reload(&mut handle, Event::JobReady).await?;
        apply_event_or_reload(&mut handle, Event::JobStart).await?;

        debug_assert_eq!(handle.state().job(), JobState::Running);
        inner.jobs.insert(
            job_id,
            JobEntry {
                handle,
                settings,
                next_attempt_id: 1,
            },
        );
        Ok(job_id)
    }

    /// Returns job status, progress, and (when `SUCCEEDED`) summed `hits`, `samples`, `pi`.
    pub async fn get_job(&self, job_id: JobId) -> Result<JobStatusResponse, CoordinatorError> {
        let inner = self.inner.lock().await;
        let entry = inner
            .jobs
            .get(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
        self.build_job_status(job_id, entry).await
    }

    /// Returns known workers seen since start-up (kept in memory only).
    pub async fn list_workers(&self, now: Instant) -> Vec<WorkerStatusResponse> {
        let inner = self.inner.lock().await;
        inner
            .workers
            .iter()
            .map(|(name, entry)| WorkerStatusResponse {
                name: name.clone(),
                last_seen_secs: now.saturating_duration_since(entry.last_seen).as_secs(),
                current_job: entry.current_job,
                current_block: entry.current_block,
                blocked: inner.blocked.contains(name),
                paused: entry.paused,
            })
            .collect()
    }

    /// Returns the latest 20 jobs, newest first, with the same fields as `get_job`.
    pub async fn list_jobs(&self) -> Result<Vec<JobStatusResponse>, CoordinatorError> {
        let inner = self.inner.lock().await;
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

        let (hits, samples, pi) = if state.job() == JobState::Succeeded {
            let mut total_hits = 0u64;
            for task in state.tasks().values() {
                let committed = task.committed().ok_or_else(|| {
                    CoordinatorError::Conflict("succeeded job has uncommitted task".to_owned())
                })?;
                let stored = self
                    .store
                    .load_result(job_id, committed.attempt_id())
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
                    .ok_or_else(|| CoordinatorError::Conflict("hit sum overflow".to_owned()))?;
            }
            let total_samples = entry.settings.blocks * SAMPLES_PER_BLOCK;
            let pi = 4.0 * total_hits as f64 / total_samples as f64;
            (Some(total_hits), Some(total_samples), Some(pi))
        } else {
            (None, None, None)
        };

        Ok(JobStatusResponse {
            job_id: job_id.0,
            status: state.job().to_string(),
            committed_tasks,
            total_tasks,
            hits,
            samples,
            pi,
        })
    }

    /// Cancels a job and clears deadlines for its attempts.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<JobStatusResponse, CoordinatorError> {
        {
            let mut inner = self.inner.lock().await;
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
                    apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel).await?;
                }
                _ => {
                    apply_event_or_reload(&mut entry.handle, Event::JobCancel).await?;
                    apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel).await?;
                }
            }

            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            clear_job_workers(&mut inner, job_id);
        }
        self.get_job(job_id).await
    }

    /// Leases the lowest-ID `PENDING` task from the lowest-ID `RUNNING` job.
    /// Records a worker that is alive but taking no work.
    pub async fn mark_paused(&self, worker: &str, now: Instant) -> Result<(), CoordinatorError> {
        if worker.trim().is_empty() {
            return Err(CoordinatorError::BadRequest(
                "worker name must not be empty".to_owned(),
            ));
        }
        let mut inner = self.inner.lock().await;
        inner.workers.insert(
            worker.to_owned(),
            WorkerEntry {
                last_seen: now,
                current_job: None,
                current_block: None,
                paused: true,
            },
        );
        Ok(())
    }

    pub async fn lease_work(
        &self,
        worker: &str,
        now: Instant,
    ) -> Result<Option<LeaseResponse>, CoordinatorError> {
        if worker.trim().is_empty() {
            return Err(CoordinatorError::BadRequest(
                "worker name must not be empty".to_owned(),
            ));
        }

        let mut inner = self.inner.lock().await;
        if inner.blocked.contains(worker) {
            if let Some(w) = inner.workers.get_mut(worker) {
                w.last_seen = now;
            }
            return Ok(None);
        }
        let selected = inner.jobs.iter().find_map(|(&job_id, entry)| {
            if entry.handle.state().job() != JobState::Running {
                return None;
            }
            if entry.settings.wasm_sha256 != self.wasm_sha256.as_ref() {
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
                    w.last_seen = now;
                    w.current_job = None;
                    w.current_block = None;
                    w.paused = false;
                })
                .or_insert(WorkerEntry {
                    last_seen: now,
                    current_job: None,
                    current_block: None,
                    paused: false,
                });
            return Ok(None);
        };

        let (attempt_id, seed) = {
            let entry = inner.jobs.get_mut(&job_id).expect("selected job exists");
            let attempt_id = AttemptId(entry.next_attempt_id);
            let seed = entry.settings.seed;
            apply_event_or_reload(
                &mut entry.handle,
                Event::LeaseAttempt {
                    task_id,
                    attempt_id,
                },
            )
            .await?;
            entry.next_attempt_id = entry.next_attempt_id.saturating_add(1);
            (attempt_id, seed)
        };

        let block = task_id.0 - 1;
        inner
            .deadlines
            .insert((job_id, attempt_id), now + self.config.lease_duration);
        inner
            .attempt_workers
            .insert((job_id, attempt_id), worker.to_owned());
        inner.workers.insert(
            worker.to_owned(),
            WorkerEntry {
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
            seed,
            block,
            wasm_sha256: self.wasm_sha256.to_string(),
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
        let mut inner = self.inner.lock().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;

        if entry.handle.needs_reload() {
            entry.handle.reload().await?;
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
            apply_event_or_reload(&mut entry.handle, Event::StartAttempt { attempt_id }).await?;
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
        let mut inner = self.inner.lock().await;
        let entry = inner
            .jobs
            .get_mut(&job_id)
            .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;

        if entry.handle.needs_reload() {
            entry.handle.reload().await?;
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
                apply_event_or_reload(&mut entry.handle, Event::AbandonAttempt { attempt_id })
                    .await?;
                inner.deadlines.remove(&(job_id, attempt_id));
                clear_attempt_worker(&mut inner, job_id, attempt_id);
            }
        }

        run_post_change_checks_for_job(&mut inner, job_id).await?;
        Ok(AbandonResponse {
            status: "abandoned".to_owned(),
        })
    }

    /// Validates, hashes, saves bytes first, and commits a block result.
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

        let bytes = hits.to_le_bytes();
        let digest_bytes = sha256_bytes(&bytes);
        let sha256 = hex::encode(digest_bytes);
        let digest = ResultDigest(digest_bytes);
        let expected = self.audit_value(job_id, attempt_id).await?;

        let mut inner = self.inner.lock().await;
        let (job_state, attempt_state, task_id, task_state) = {
            let entry = inner
                .jobs
                .get_mut(&job_id)
                .ok_or_else(|| CoordinatorError::NotFound(format!("job {}", job_id.0)))?;
            if entry.handle.needs_reload() {
                entry.handle.reload().await?;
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
            let existing = self.store.load_result(job_id, attempt_id).await?;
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

        if expected.is_some_and(|value| value != hits) {
            reject_and_block(&mut inner, job_id, attempt_id, now).await?;
            return Err(CoordinatorError::Conflict(
                "result failed the check; this worker is blocked".to_owned(),
            ));
        }

        // Save exact result bytes BEFORE any state transition.
        if let Err(err) = self
            .store
            .save_result(job_id, attempt_id, &sha256, &bytes)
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
            apply_event_or_reload(&mut entry.handle, Event::StartAttempt { attempt_id }).await?;
            current = AttemptState::Running;
        }

        if matches!(current, AttemptState::Running | AttemptState::Expired) {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(&mut entry.handle, Event::UploadAttempt { attempt_id }).await?;
            inner.deadlines.insert((job_id, attempt_id), deadline);
            current = AttemptState::Uploaded;
        }

        if current == AttemptState::Uploaded {
            let entry = inner.jobs.get_mut(&job_id).expect("job exists");
            apply_event_or_reload(
                &mut entry.handle,
                Event::StartVerifyingAttempt { attempt_id },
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

        run_post_change_checks_for_job(&mut inner, job_id).await?;

        Ok(ResultResponse {
            status: "accepted".to_owned(),
            sha256,
        })
    }

    async fn run_post_change_checks_all(&self) -> Result<(), CoordinatorError> {
        let mut inner = self.inner.lock().await;
        let job_ids: Vec<JobId> = inner.jobs.keys().copied().collect();
        for job_id in job_ids {
            run_post_change_checks_for_job(&mut inner, job_id).await?;
        }
        Ok(())
    }
}

/// Rejects a false result and takes back the worker's other blocks.
async fn reject_and_block(
    inner: &mut CoordinatorInner,
    job_id: JobId,
    attempt_id: AttemptId,
    now: Instant,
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
            apply_event_or_reload(&mut entry.handle, event).await?;
        }
    }
    inner.deadlines.remove(&(job_id, attempt_id));

    // After a restart the name is unknown: the result is still rejected.
    if let Some(name) = inner.attempt_workers.get(&(job_id, attempt_id)).cloned() {
        inner.blocked.insert(name.clone());
        let theirs: Vec<(JobId, AttemptId)> = inner
            .attempt_workers
            .iter()
            .filter(|&(&key, owner)| owner == &name && key != (job_id, attempt_id))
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
                apply_event_or_reload(&mut entry.handle, event).await?;
            }
            inner.deadlines.remove(&(job, attempt));
            clear_attempt_worker(inner, job, attempt);
        }
    }
    clear_attempt_worker(inner, job_id, attempt_id);
    run_post_change_checks_for_job(inner, job_id).await
}

async fn apply_event_or_reload(
    handle: &mut JobHandle,
    event: Event,
) -> Result<(), CoordinatorError> {
    if handle.needs_reload() {
        handle.reload().await?;
    }
    match handle.apply(event).await {
        Ok(_) => Ok(()),
        Err(
            err @ (StorageError::Conflict { .. }
            | StorageError::ReloadRequired { .. }
            | StorageError::CommitUncertain { .. }),
        ) => {
            let _ = handle.reload().await;
            Err(CoordinatorError::Storage(err))
        }
        Err(err) => Err(CoordinatorError::Storage(err)),
    }
}

async fn run_post_change_checks_for_job(
    inner: &mut CoordinatorInner,
    job_id: JobId,
) -> Result<(), CoordinatorError> {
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
            apply_event_or_reload(&mut entry.handle, Event::FailTask { task_id }).await?;
            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            return Ok(());
        }

        if entry.handle.state().all_tasks_committed() {
            apply_event_or_reload(&mut entry.handle, Event::JobBeginAssembling).await?;
            apply_event_or_reload(&mut entry.handle, Event::JobSucceed).await?;
            inner.deadlines.retain(|&(jid, _), _| jid != job_id);
            return Ok(());
        }
    }

    if entry.handle.state().job() == JobState::Assembling {
        apply_event_or_reload(&mut entry.handle, Event::JobSucceed).await?;
        inner.deadlines.retain(|&(jid, _), _| jid != job_id);
    } else if entry.handle.state().job() == JobState::Cancelling {
        apply_event_or_reload(&mut entry.handle, Event::JobFinishCancel).await?;
        inner.deadlines.retain(|&(jid, _), _| jid != job_id);
    }

    Ok(())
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

async fn handle_create_job(
    AxumState(coordinator): AxumState<Coordinator>,
    Json(req): Json<CreateJobRequest>,
) -> Result<(StatusCode, Json<CreateJobResponse>), CoordinatorError> {
    let job_id = coordinator.create_job(req).await?;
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
    if body.paused {
        coordinator.mark_paused(&req.worker, Instant::now()).await?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    match coordinator.lease_work(&req.worker, Instant::now()).await? {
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
