//! SQLite event-log storage for Orbit jobs.
//!
//! Only accepted events and each job's `head_version` are stored; full job
//! state is reconstructed by replaying events through [`orbit_core::apply`].

use std::fmt;
use std::path::Path;
use std::time::Duration;

use orbit_core::{AttemptId, Changes, Event, JobId, State, TaskId};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};

/// Current JSON schema format version for rows in the `events` table.
pub const EVENT_FORMAT_VERSION: i64 = 1;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Immutable settings stored alongside a job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSettings {
    pub seed: u64,
    pub blocks: u64,
    pub wasm_sha256: String,
}

/// Verified result bytes stored for a single attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredResult {
    pub sha256: String,
    pub bytes: Vec<u8>,
}

/// Immutable settings stored alongside a generic WebAssembly job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenericJobSettings {
    pub module_sha256: String,
    pub task_count: u64,
    pub fuel: u64,
    pub output_bytes: u64,
    pub memory_bytes: u64,
    pub failure_reason: Option<String>,
}

/// Input bytes stored for a single task of a generic job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredInput {
    pub sha256: String,
    pub bytes: Vec<u8>,
}

/// Recorded execution failure for a task attempt (deduplicated by attempt).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskFailure {
    pub task_id: TaskId,
    pub attempt_id: AttemptId,
    pub device: String,
    pub reason: String,
}

/// Errors returned by [`EventStore`] and [`JobHandle`].
#[derive(Debug)]
pub enum StorageError {
    /// A `u64` ID or version does not fit SQLite's signed 64-bit integer.
    IdOutOfRange { kind: &'static str, value: u64 },
    /// No row exists in `jobs` for the requested `job_id`.
    NotFound { job_id: JobId },
    /// A concurrent or duplicate write hit a uniqueness/version conflict.
    Conflict { job_id: JobId, version: u64 },
    /// Stored result bytes already exist for this attempt with a different value or hash.
    ResultMismatch {
        job_id: JobId,
        attempt_id: AttemptId,
    },
    /// Invalid job settings stored in or passed to SQLite.
    InvalidSettings { job_id: JobId, message: String },
    /// `COMMIT` returned an error, so durability is unknown and the handle must reload.
    CommitUncertain {
        job_id: JobId,
        version: u64,
        source: sqlx::Error,
    },
    /// A previous `COMMIT` failed; caller must call [`JobHandle::reload`] before applying events.
    ReloadRequired { job_id: JobId },
    /// The event sequence has a gap, duplicate, or unexpected version number.
    MissingVersion {
        job_id: JobId,
        expected: u64,
        actual: i64,
    },
    /// Events did not end at the `head_version` recorded in `jobs` (or `head_version` is negative).
    HeadVersionMismatch {
        job_id: JobId,
        expected: i64,
        actual: u64,
    },
    /// An event row uses a `format` value this binary does not understand.
    UnsupportedFormat {
        job_id: JobId,
        version: i64,
        format: i64,
    },
    /// An event row contained invalid JSON for [`Event`].
    BadJson {
        job_id: JobId,
        version: i64,
        source: serde_json::Error,
    },
    /// Replaying a stored event failed [`orbit_core::apply`] or [`Changes::apply_to`].
    Replay {
        job_id: JobId,
        version: i64,
        source: orbit_core::Error,
    },
    /// An event was rejected by [`orbit_core::apply`] before writing to SQLite.
    Core(orbit_core::Error),
    /// Serializing an event to JSON failed.
    Serialize(serde_json::Error),
    /// Underlying SQLite error.
    Db(sqlx::Error),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdOutOfRange { kind, value } => {
                write!(
                    f,
                    "{kind} value {value} does not fit SQLite signed 64-bit integer"
                )
            }
            Self::NotFound { job_id } => write!(f, "job {} not found", job_id.0),
            Self::Conflict { job_id, version } => {
                write!(f, "conflict writing job {} at version {version}", job_id.0)
            }
            Self::ResultMismatch { job_id, attempt_id } => write!(
                f,
                "stored result mismatch for job {} attempt {}",
                job_id.0, attempt_id.0
            ),
            Self::InvalidSettings { job_id, message } => {
                write!(f, "invalid settings for job {}: {message}", job_id.0)
            }
            Self::CommitUncertain {
                job_id,
                version,
                source,
            } => write!(
                f,
                "commit outcome unknown for job {} at version {version}; reload required: {source}",
                job_id.0
            ),
            Self::ReloadRequired { job_id } => {
                write!(
                    f,
                    "handle for job {} must reload after an uncertain commit",
                    job_id.0
                )
            }
            Self::MissingVersion {
                job_id,
                expected,
                actual,
            } => write!(
                f,
                "job {} expected event version {expected}, found {actual}",
                job_id.0
            ),
            Self::HeadVersionMismatch {
                job_id,
                expected,
                actual,
            } => write!(
                f,
                "job {} events ended at version {actual}, but jobs.head_version is {expected}",
                job_id.0
            ),
            Self::UnsupportedFormat {
                job_id,
                version,
                format,
            } => write!(
                f,
                "job {} version {version} has unsupported format {format}",
                job_id.0
            ),
            Self::BadJson {
                job_id,
                version,
                source,
            } => write!(
                f,
                "job {} version {version} has invalid JSON: {source}",
                job_id.0
            ),
            Self::Replay {
                job_id,
                version,
                source,
            } => write!(
                f,
                "job {} version {version} failed replay: {source}",
                job_id.0
            ),
            Self::Core(err) => write!(f, "{err}"),
            Self::Serialize(err) => write!(f, "failed to serialize event: {err}"),
            Self::Db(err) => write!(f, "database error: {err}"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CommitUncertain { source, .. } => Some(source),
            Self::BadJson { source, .. } => Some(source),
            Self::Replay { source, .. } => Some(source),
            Self::Core(err) => Some(err),
            Self::Serialize(err) => Some(err),
            Self::Db(err) => Some(err),
            _ => None,
        }
    }
}

impl From<orbit_core::Error> for StorageError {
    fn from(err: orbit_core::Error) -> Self {
        Self::Core(err)
    }
}

impl From<serde_json::Error> for StorageError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialize(err)
    }
}

impl From<sqlx::Error> for StorageError {
    fn from(err: sqlx::Error) -> Self {
        Self::Db(err)
    }
}

/// SQLite-backed event log storing jobs and their accepted events.
#[derive(Clone)]
pub struct EventStore {
    pool: SqlitePool,
}

impl EventStore {
    /// Opens (or creates) a SQLite event log with WAL mode, `synchronous = FULL`,
    /// foreign keys enabled, and a 5-second busy timeout.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(BUSY_TIMEOUT);

        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS jobs (
                job_id INTEGER PRIMARY KEY,
                head_version INTEGER NOT NULL CHECK (head_version >= 0)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS events (
                job_id INTEGER NOT NULL,
                version INTEGER NOT NULL,
                format INTEGER NOT NULL,
                event TEXT NOT NULL,
                PRIMARY KEY (job_id, version),
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS job_settings (
                job_id INTEGER PRIMARY KEY,
                seed BLOB NOT NULL CHECK (length(seed) = 8),
                blocks INTEGER NOT NULL CHECK (blocks >= 1 AND blocks <= 1000),
                wasm_sha256 TEXT NOT NULL,
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS results (
                job_id INTEGER NOT NULL,
                attempt_id INTEGER NOT NULL,
                sha256 TEXT NOT NULL,
                bytes BLOB NOT NULL,
                PRIMARY KEY (job_id, attempt_id),
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS modules (
                sha256 TEXT PRIMARY KEY,
                bytes BLOB NOT NULL
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS generic_job_settings (
                job_id INTEGER PRIMARY KEY,
                module_sha256 TEXT NOT NULL,
                task_count INTEGER NOT NULL CHECK (task_count >= 1 AND task_count <= 1000),
                fuel INTEGER NOT NULL CHECK (fuel >= 1),
                output_bytes INTEGER NOT NULL CHECK (output_bytes >= 0),
                memory_bytes INTEGER NOT NULL CHECK (memory_bytes >= 1),
                failure_reason TEXT,
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS task_inputs (
                job_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                sha256 TEXT NOT NULL,
                bytes BLOB NOT NULL,
                PRIMARY KEY (job_id, task_id),
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS task_failures (
                job_id INTEGER NOT NULL,
                task_id INTEGER NOT NULL,
                attempt_id INTEGER NOT NULL,
                device TEXT NOT NULL,
                reason TEXT NOT NULL,
                PRIMARY KEY (job_id, attempt_id),
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS attempt_leases (
                job_id INTEGER NOT NULL,
                attempt_id INTEGER NOT NULL,
                worker TEXT NOT NULL,
                device TEXT NOT NULL,
                PRIMARY KEY (job_id, attempt_id),
                FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            )",
        )
        .execute(&pool)
        .await?;

        Ok(Self { pool })
    }

    /// Explicitly creates a new job in `DRAFT` at version `0`.
    pub async fn create_job(&self, job_id: JobId) -> Result<JobHandle, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;

        let mut tx = self.pool.begin().await?;
        if let Err(err) = sqlx::query("INSERT INTO jobs (job_id, head_version) VALUES (?1, 0)")
            .bind(job_id_sql)
            .execute(&mut *tx)
            .await
        {
            let _ = tx.rollback().await;
            if is_unique_violation(&err) {
                return Err(StorageError::Conflict { job_id, version: 0 });
            }
            return Err(StorageError::Db(err));
        }
        tx.commit().await?;

        Ok(JobHandle {
            store: self.clone(),
            state: State::new(job_id),
            needs_reload: false,
        })
    }

    /// Explicitly creates a new job together with its immutable settings in one transaction.
    pub async fn create_job_with_settings(
        &self,
        job_id: JobId,
        settings: &JobSettings,
    ) -> Result<JobHandle, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        if !(1..=1000).contains(&settings.blocks) {
            return Err(StorageError::InvalidSettings {
                job_id,
                message: format!("blocks must be in 1..=1000, got {}", settings.blocks),
            });
        }
        let blocks_sql = check_i64("blocks", settings.blocks)?;
        let seed_bytes = settings.seed.to_le_bytes();

        let mut tx = self.pool.begin().await?;
        if let Err(err) = sqlx::query("INSERT INTO jobs (job_id, head_version) VALUES (?1, 0)")
            .bind(job_id_sql)
            .execute(&mut *tx)
            .await
        {
            let _ = tx.rollback().await;
            if is_unique_violation(&err) {
                return Err(StorageError::Conflict { job_id, version: 0 });
            }
            return Err(StorageError::Db(err));
        }

        if let Err(err) = sqlx::query(
            "INSERT INTO job_settings (job_id, seed, blocks, wasm_sha256) VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(job_id_sql)
        .bind(&seed_bytes[..])
        .bind(blocks_sql)
        .bind(&settings.wasm_sha256)
        .execute(&mut *tx)
        .await
        {
            let _ = tx.rollback().await;
            return Err(StorageError::Db(err));
        }

        tx.commit().await?;

        Ok(JobHandle {
            store: self.clone(),
            state: State::new(job_id),
            needs_reload: false,
        })
    }

    /// Loads immutable settings for `job_id`.
    pub async fn load_job_settings(&self, job_id: JobId) -> Result<JobSettings, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let row =
            sqlx::query("SELECT seed, blocks, wasm_sha256 FROM job_settings WHERE job_id = ?1")
                .bind(job_id_sql)
                .fetch_optional(&self.pool)
                .await?;

        let Some(row) = row else {
            return Err(StorageError::NotFound { job_id });
        };

        let seed_blob: Vec<u8> = row.try_get("seed")?;
        let seed_bytes: [u8; 8] =
            seed_blob
                .try_into()
                .map_err(|_| StorageError::InvalidSettings {
                    job_id,
                    message: "seed blob must be 8 bytes".to_owned(),
                })?;
        let blocks_sql: i64 = row.try_get("blocks")?;
        let blocks = u64::try_from(blocks_sql).map_err(|_| StorageError::InvalidSettings {
            job_id,
            message: format!("invalid negative blocks {blocks_sql}"),
        })?;
        let wasm_sha256: String = row.try_get("wasm_sha256")?;

        Ok(JobSettings {
            seed: u64::from_le_bytes(seed_bytes),
            blocks,
            wasm_sha256,
        })
    }

    /// Persists verified result bytes for an attempt.
    ///
    /// Repeating the exact same `(sha256, bytes)` succeeds idempotently;
    /// supplying a different value returns [`StorageError::ResultMismatch`].
    pub async fn save_result(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        sha256: &str,
        bytes: &[u8],
    ) -> Result<(), StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let attempt_id_sql = check_i64("attempt_id", attempt_id.0)?;

        let mut tx = self.pool.begin().await?;
        match sqlx::query(
            "INSERT INTO results (job_id, attempt_id, sha256, bytes) VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(job_id_sql)
        .bind(attempt_id_sql)
        .bind(sha256)
        .bind(bytes)
        .execute(&mut *tx)
        .await
        {
            Ok(_) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) if is_unique_violation(&err) => {
                let row = sqlx::query(
                    "SELECT sha256, bytes FROM results WHERE job_id = ?1 AND attempt_id = ?2",
                )
                .bind(job_id_sql)
                .bind(attempt_id_sql)
                .fetch_one(&mut *tx)
                .await?;
                let existing_hash: String = row.try_get("sha256")?;
                let existing_bytes: Vec<u8> = row.try_get("bytes")?;
                tx.rollback().await?;
                if existing_hash == sha256 && existing_bytes == bytes {
                    Ok(())
                } else {
                    Err(StorageError::ResultMismatch { job_id, attempt_id })
                }
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(StorageError::Db(err))
            }
        }
    }

    /// Loads saved result bytes for an attempt, if any.
    pub async fn load_result(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
    ) -> Result<Option<StoredResult>, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let attempt_id_sql = check_i64("attempt_id", attempt_id.0)?;

        let row =
            sqlx::query("SELECT sha256, bytes FROM results WHERE job_id = ?1 AND attempt_id = ?2")
                .bind(job_id_sql)
                .bind(attempt_id_sql)
                .fetch_optional(&self.pool)
                .await?;

        match row {
            Some(row) => Ok(Some(StoredResult {
                sha256: row.try_get("sha256")?,
                bytes: row.try_get("bytes")?,
            })),
            None => Ok(None),
        }
    }

    /// Persists a validated WebAssembly module idempotently by SHA-256.
    pub async fn save_module(&self, sha256: &str, bytes: &[u8]) -> Result<(), StorageError> {
        sqlx::query("INSERT OR IGNORE INTO modules (sha256, bytes) VALUES (?1, ?2)")
            .bind(sha256)
            .bind(bytes)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Loads a stored WebAssembly module by SHA-256.
    pub async fn load_module(&self, sha256: &str) -> Result<Option<Vec<u8>>, StorageError> {
        let row = sqlx::query("SELECT bytes FROM modules WHERE sha256 = ?1")
            .bind(sha256)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            Some(row) => Ok(Some(row.try_get("bytes")?)),
            None => Ok(None),
        }
    }

    /// Creates a generic WebAssembly job together with its settings and all task inputs
    /// in a single transaction.
    pub async fn create_generic_job(
        &self,
        job_id: JobId,
        settings: &GenericJobSettings,
        inputs: &[(String, Vec<u8>)],
    ) -> Result<JobHandle, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        if !(1..=1000).contains(&settings.task_count) || inputs.len() as u64 != settings.task_count
        {
            return Err(StorageError::InvalidSettings {
                job_id,
                message: format!(
                    "task_count must be 1..=1000 and match inputs length (task_count={}, inputs={})",
                    settings.task_count,
                    inputs.len()
                ),
            });
        }
        let task_count_sql = check_i64("task_count", settings.task_count)?;
        let fuel_sql = check_i64("fuel", settings.fuel)?;
        let output_sql = check_i64("output_bytes", settings.output_bytes)?;
        let memory_sql = check_i64("memory_bytes", settings.memory_bytes)?;

        let mut tx = self.pool.begin().await?;
        if let Err(err) = sqlx::query("INSERT INTO jobs (job_id, head_version) VALUES (?1, 0)")
            .bind(job_id_sql)
            .execute(&mut *tx)
            .await
        {
            let _ = tx.rollback().await;
            if is_unique_violation(&err) {
                return Err(StorageError::Conflict { job_id, version: 0 });
            }
            return Err(StorageError::Db(err));
        }

        if let Err(err) = sqlx::query(
            "INSERT INTO generic_job_settings (job_id, module_sha256, task_count, fuel, output_bytes, memory_bytes, failure_reason)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(job_id_sql)
        .bind(&settings.module_sha256)
        .bind(task_count_sql)
        .bind(fuel_sql)
        .bind(output_sql)
        .bind(memory_sql)
        .bind(&settings.failure_reason)
        .execute(&mut *tx)
        .await
        {
            let _ = tx.rollback().await;
            return Err(StorageError::Db(err));
        }

        for (idx, (sha256, bytes)) in inputs.iter().enumerate() {
            let task_id_sql = check_i64("task_id", idx as u64 + 1)?;
            if let Err(err) = sqlx::query(
                "INSERT INTO task_inputs (job_id, task_id, sha256, bytes) VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(job_id_sql)
            .bind(task_id_sql)
            .bind(sha256)
            .bind(bytes)
            .execute(&mut *tx)
            .await
            {
                let _ = tx.rollback().await;
                return Err(StorageError::Db(err));
            }
        }

        tx.commit().await?;
        Ok(JobHandle {
            store: self.clone(),
            state: State::new(job_id),
            needs_reload: false,
        })
    }

    /// Loads immutable settings for a generic job, returning `None` for Monte Carlo jobs.
    pub async fn load_generic_job_settings(
        &self,
        job_id: JobId,
    ) -> Result<Option<GenericJobSettings>, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let row = sqlx::query(
            "SELECT module_sha256, task_count, fuel, output_bytes, memory_bytes, failure_reason
             FROM generic_job_settings WHERE job_id = ?1",
        )
        .bind(job_id_sql)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let to_u64 = |field: &'static str, v: i64| {
            u64::try_from(v).map_err(|_| StorageError::InvalidSettings {
                job_id,
                message: format!("invalid negative {field} {v}"),
            })
        };

        Ok(Some(GenericJobSettings {
            module_sha256: row.try_get("module_sha256")?,
            task_count: to_u64("task_count", row.try_get::<i64, _>("task_count")?)?,
            fuel: to_u64("fuel", row.try_get::<i64, _>("fuel")?)?,
            output_bytes: to_u64("output_bytes", row.try_get::<i64, _>("output_bytes")?)?,
            memory_bytes: to_u64("memory_bytes", row.try_get::<i64, _>("memory_bytes")?)?,
            failure_reason: row.try_get("failure_reason")?,
        }))
    }

    /// Stores the failure reason for a generic job.
    pub async fn set_job_failure_reason(
        &self,
        job_id: JobId,
        reason: &str,
    ) -> Result<(), StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        sqlx::query("UPDATE generic_job_settings SET failure_reason = ?1 WHERE job_id = ?2")
            .bind(reason)
            .bind(job_id_sql)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Loads input bytes and hash for a task of a generic job.
    pub async fn load_task_input(
        &self,
        job_id: JobId,
        task_id: TaskId,
    ) -> Result<Option<StoredInput>, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let task_id_sql = check_i64("task_id", task_id.0)?;
        let row =
            sqlx::query("SELECT sha256, bytes FROM task_inputs WHERE job_id = ?1 AND task_id = ?2")
                .bind(job_id_sql)
                .bind(task_id_sql)
                .fetch_optional(&self.pool)
                .await?;
        match row {
            Some(row) => Ok(Some(StoredInput {
                sha256: row.try_get("sha256")?,
                bytes: row.try_get("bytes")?,
            })),
            None => Ok(None),
        }
    }

    /// Records a task attempt failure deduplicated by `(job_id, attempt_id)`.
    /// Returns `true` if newly recorded, `false` if already present.
    pub async fn record_task_failure(
        &self,
        job_id: JobId,
        failure: &TaskFailure,
    ) -> Result<bool, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let task_id_sql = check_i64("task_id", failure.task_id.0)?;
        let attempt_id_sql = check_i64("attempt_id", failure.attempt_id.0)?;
        let res = sqlx::query(
            "INSERT OR IGNORE INTO task_failures (job_id, task_id, attempt_id, device, reason)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(job_id_sql)
        .bind(task_id_sql)
        .bind(attempt_id_sql)
        .bind(&failure.device)
        .bind(&failure.reason)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Loads all recorded task attempt failures for a job.
    pub async fn load_task_failures(
        &self,
        job_id: JobId,
    ) -> Result<Vec<TaskFailure>, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let rows = sqlx::query(
            "SELECT task_id, attempt_id, device, reason FROM task_failures WHERE job_id = ?1 ORDER BY attempt_id ASC",
        )
        .bind(job_id_sql)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let task_id_sql: i64 = row.try_get("task_id")?;
            let attempt_id_sql: i64 = row.try_get("attempt_id")?;
            let task_id =
                TaskId(
                    u64::try_from(task_id_sql).map_err(|_| StorageError::IdOutOfRange {
                        kind: "task_id",
                        value: task_id_sql as u64,
                    })?,
                );
            let attempt_id = AttemptId(u64::try_from(attempt_id_sql).map_err(|_| {
                StorageError::IdOutOfRange {
                    kind: "attempt_id",
                    value: attempt_id_sql as u64,
                }
            })?);
            out.push(TaskFailure {
                task_id,
                attempt_id,
                device: row.try_get("device")?,
                reason: row.try_get("reason")?,
            });
        }
        Ok(out)
    }

    /// Records which worker and device hold a leased attempt.
    pub async fn save_attempt_lease(
        &self,
        job_id: JobId,
        attempt_id: AttemptId,
        worker: &str,
        device: &str,
    ) -> Result<(), StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let attempt_id_sql = check_i64("attempt_id", attempt_id.0)?;
        sqlx::query(
            "INSERT OR REPLACE INTO attempt_leases (job_id, attempt_id, worker, device)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(job_id_sql)
        .bind(attempt_id_sql)
        .bind(worker)
        .bind(device)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Loads recorded `(attempt_id, worker, device)` owners for a job.
    pub async fn load_attempt_leases(
        &self,
        job_id: JobId,
    ) -> Result<Vec<(AttemptId, String, String)>, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let rows = sqlx::query(
            "SELECT attempt_id, worker, device FROM attempt_leases WHERE job_id = ?1 ORDER BY attempt_id ASC",
        )
        .bind(job_id_sql)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let attempt_id_sql: i64 = row.try_get("attempt_id")?;
            let attempt_id = AttemptId(u64::try_from(attempt_id_sql).map_err(|_| {
                StorageError::IdOutOfRange {
                    kind: "attempt_id",
                    value: attempt_id_sql as u64,
                }
            })?);
            out.push((attempt_id, row.try_get("worker")?, row.try_get("device")?));
        }
        Ok(out)
    }

    /// Lists all known job IDs in ascending order.
    pub async fn list_jobs(&self) -> Result<Vec<JobId>, StorageError> {
        let rows = sqlx::query("SELECT job_id FROM jobs ORDER BY job_id ASC")
            .fetch_all(&self.pool)
            .await?;

        let mut jobs = Vec::with_capacity(rows.len());
        for row in rows {
            let job_id_sql: i64 = row.try_get("job_id")?;
            let job_id = u64::try_from(job_id_sql).map_err(|_| StorageError::IdOutOfRange {
                kind: "job_id",
                value: job_id_sql as u64,
            })?;
            jobs.push(JobId(job_id));
        }
        Ok(jobs)
    }

    /// Replays all stored events for `job_id` and verifies they end at `jobs.head_version`.
    pub async fn load(&self, job_id: JobId) -> Result<State, StorageError> {
        let job_id_sql = check_i64("job_id", job_id.0)?;
        let mut tx = self.pool.begin().await?;
        let job_row = sqlx::query("SELECT head_version FROM jobs WHERE job_id = ?1")
            .bind(job_id_sql)
            .fetch_optional(&mut *tx)
            .await?;

        let Some(job_row) = job_row else {
            return Err(StorageError::NotFound { job_id });
        };

        let head_version: i64 = job_row.try_get("head_version")?;
        if head_version < 0 {
            return Err(StorageError::HeadVersionMismatch {
                job_id,
                expected: head_version,
                actual: 0,
            });
        }

        let rows = sqlx::query(
            "SELECT version, format, event FROM events WHERE job_id = ?1 ORDER BY version ASC",
        )
        .bind(job_id_sql)
        .fetch_all(&mut *tx)
        .await?;

        let mut state = State::new(job_id);
        for row in rows {
            let version: i64 = row.try_get("version")?;
            let format: i64 = row.try_get("format")?;
            let event_json: String = row.try_get("event")?;

            let expected = state.version().checked_add(1).ok_or(StorageError::Replay {
                job_id,
                version,
                source: orbit_core::Error::VersionOverflow,
            })?;

            if version < 0 || u64::try_from(version).ok() != Some(expected) {
                return Err(StorageError::MissingVersion {
                    job_id,
                    expected,
                    actual: version,
                });
            }

            if format != EVENT_FORMAT_VERSION {
                return Err(StorageError::UnsupportedFormat {
                    job_id,
                    version,
                    format,
                });
            }

            let event: Event =
                serde_json::from_str(&event_json).map_err(|source| StorageError::BadJson {
                    job_id,
                    version,
                    source,
                })?;

            let changes =
                orbit_core::apply(&state, event).map_err(|source| StorageError::Replay {
                    job_id,
                    version,
                    source,
                })?;
            changes
                .apply_to(&mut state)
                .map_err(|source| StorageError::Replay {
                    job_id,
                    version,
                    source,
                })?;
        }

        if u64::try_from(head_version).ok() != Some(state.version()) {
            return Err(StorageError::HeadVersionMismatch {
                job_id,
                expected: head_version,
                actual: state.version(),
            });
        }

        Ok(state)
    }

    /// Loads an existing job and returns a writable handle backed by this store.
    pub async fn open_job(&self, job_id: JobId) -> Result<JobHandle, StorageError> {
        let state = self.load(job_id).await?;
        Ok(JobHandle {
            store: self.clone(),
            state,
            needs_reload: false,
        })
    }

    /// Closes the underlying SQLite connection pool.
    pub async fn close(self) {
        self.pool.close().await;
    }

    /// Exposes a reference to the underlying pool for crate-local tests.
    #[cfg(test)]
    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

/// Handle to a single job with its cached in-memory [`State`].
pub struct JobHandle {
    store: EventStore,
    state: State,
    needs_reload: bool,
}

impl JobHandle {
    /// Returns the cached state last confirmed committed in SQLite.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Returns `true` if a previous `COMMIT` failed and [`Self::reload`] must run
    /// before applying another event.
    pub const fn needs_reload(&self) -> bool {
        self.needs_reload
    }

    /// Validates, persists, and commits `event`, updating the cached state only after
    /// SQLite confirms `COMMIT`.
    pub async fn apply(&mut self, event: Event) -> Result<Changes, StorageError> {
        let job_id = self.state.job_id();
        if self.needs_reload {
            return Err(StorageError::ReloadRequired { job_id });
        }

        let job_id_sql = check_i64("job_id", job_id.0)?;
        validate_event_ids(&event)?;

        let changes = orbit_core::apply(&self.state, event.clone())?;
        let expected_version_sql = check_i64("version", changes.expected_version())?;
        let next_version_sql = check_i64("version", changes.next_version())?;
        let event_json = serde_json::to_string(&event)?;

        let mut tx = self.store.pool.begin().await?;
        if let Err(err) = sqlx::query(
            "INSERT INTO events (job_id, version, format, event) VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(job_id_sql)
        .bind(next_version_sql)
        .bind(EVENT_FORMAT_VERSION)
        .bind(&event_json)
        .execute(&mut *tx)
        .await
        {
            let _ = tx.rollback().await;
            if is_unique_violation(&err) {
                return Err(StorageError::Conflict {
                    job_id,
                    version: changes.next_version(),
                });
            }
            return Err(StorageError::Db(err));
        }

        let update = match sqlx::query(
            "UPDATE jobs SET head_version = ?1 WHERE job_id = ?2 AND head_version = ?3",
        )
        .bind(next_version_sql)
        .bind(job_id_sql)
        .bind(expected_version_sql)
        .execute(&mut *tx)
        .await
        {
            Ok(result) => result,
            Err(err) => {
                let _ = tx.rollback().await;
                return Err(StorageError::Db(err));
            }
        };

        if update.rows_affected() != 1 {
            let _ = tx.rollback().await;
            return Err(StorageError::Conflict {
                job_id,
                version: changes.next_version(),
            });
        }

        if let Err(err) = tx.commit().await {
            self.needs_reload = true;
            return Err(StorageError::CommitUncertain {
                job_id,
                version: changes.next_version(),
                source: err,
            });
        }

        if let Err(err) = changes.apply_to(&mut self.state) {
            self.needs_reload = true;
            return Err(StorageError::Core(err));
        }
        Ok(changes)
    }

    /// Reloads the job from SQLite and clears any `needs_reload` flag.
    pub async fn reload(&mut self) -> Result<(), StorageError> {
        let state = self.store.load(self.state.job_id()).await?;
        self.state = state;
        self.needs_reload = false;
        Ok(())
    }
}

fn check_i64(kind: &'static str, value: u64) -> Result<i64, StorageError> {
    i64::try_from(value).map_err(|_| StorageError::IdOutOfRange { kind, value })
}

fn validate_event_ids(event: &Event) -> Result<(), StorageError> {
    match event {
        Event::AddTask { task_id, deps } => {
            check_i64("task_id", task_id.0)?;
            for dep in deps {
                check_i64("dep_id", dep.0)?;
            }
        }
        Event::FailTask { task_id } => {
            check_i64("task_id", task_id.0)?;
        }
        Event::LeaseAttempt {
            task_id,
            attempt_id,
        } => {
            check_i64("task_id", task_id.0)?;
            check_i64("attempt_id", attempt_id.0)?;
        }
        Event::StartAttempt { attempt_id }
        | Event::UploadAttempt { attempt_id }
        | Event::ExpireAttempt { attempt_id }
        | Event::StartVerifyingAttempt { attempt_id }
        | Event::RejectAttempt { attempt_id }
        | Event::AbandonAttempt { attempt_id }
        | Event::CommitAttempt { attempt_id, .. } => {
            check_i64("attempt_id", attempt_id.0)?;
        }
        Event::JobReady
        | Event::JobStart
        | Event::JobBeginAssembling
        | Event::JobSucceed
        | Event::JobSuspend
        | Event::JobResume
        | Event::JobCancel
        | Event::JobFinishCancel
        | Event::JobFail => {}
    }
    Ok(())
}

fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::Database(db_err) if db_err.is_unique_violation())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orbit_core::TaskId;
    use tempfile::tempdir;

    #[tokio::test]
    async fn sqlite_pragmas_are_configured() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("pragmas.db");
        let store = EventStore::open(&db_path).await.unwrap();

        let journal_mode: (String,) = sqlx::query_as("PRAGMA journal_mode;")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(journal_mode.0.to_lowercase(), "wal");

        let synchronous: (i64,) = sqlx::query_as("PRAGMA synchronous;")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(synchronous.0, 2, "synchronous must be FULL (2)");

        let busy_timeout: (i64,) = sqlx::query_as("PRAGMA busy_timeout;")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(busy_timeout.0, 5000);

        let foreign_keys: (i64,) = sqlx::query_as("PRAGMA foreign_keys;")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(foreign_keys.0, 1);

        store.close().await;
    }

    #[tokio::test]
    async fn commit_error_requires_reload_before_next_event() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("commit_fail.db");
        let store = EventStore::open(&db_path).await.unwrap();
        let mut handle = store.create_job(JobId(1)).await.unwrap();

        // Install a real deferred foreign-key violation triggered on event insert
        // so INSERT and UPDATE succeed and failure happens specifically at COMMIT.
        sqlx::query("CREATE TABLE guard_parent (id INTEGER PRIMARY KEY)")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE guard_child (
                id INTEGER PRIMARY KEY,
                parent_id INTEGER NOT NULL REFERENCES guard_parent(id) DEFERRABLE INITIALLY DEFERRED
            )",
        )
        .execute(store.pool())
        .await
        .unwrap();
        sqlx::query(
            "CREATE TRIGGER fail_commit AFTER INSERT ON events
            BEGIN
                INSERT INTO guard_child (parent_id) VALUES (999);
            END",
        )
        .execute(store.pool())
        .await
        .unwrap();

        let err = handle
            .apply(Event::AddTask {
                task_id: TaskId(1),
                deps: vec![],
            })
            .await
            .expect_err("COMMIT must fail on deferred FK violation");
        assert!(matches!(
            err,
            StorageError::CommitUncertain {
                job_id,
                version: 1,
                ..
            } if job_id == JobId(1)
        ));
        assert!(handle.needs_reload());
        assert_eq!(handle.state().version(), 0);

        // Even after the fault is removed, the handle must refuse writes until reloaded.
        sqlx::query("DROP TRIGGER fail_commit")
            .execute(store.pool())
            .await
            .unwrap();
        assert!(matches!(
            handle
                .apply(Event::AddTask {
                    task_id: TaskId(1),
                    deps: vec![],
                })
                .await,
            Err(StorageError::ReloadRequired { job_id }) if job_id == JobId(1)
        ));
        assert!(handle.needs_reload());
        assert_eq!(handle.state().version(), 0);

        // Reload clears the flag and subsequent writes succeed.
        handle.reload().await.unwrap();
        assert!(!handle.needs_reload());
        assert_eq!(handle.state().version(), 0);

        handle
            .apply(Event::AddTask {
                task_id: TaskId(1),
                deps: vec![],
            })
            .await
            .unwrap();
        assert_eq!(handle.state().version(), 1);
        assert_eq!(store.load(JobId(1)).await.unwrap(), *handle.state());

        drop(handle);
        store.close().await;
    }
}
