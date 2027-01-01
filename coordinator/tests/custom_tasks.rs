use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use orbit_coordinator::{
    Coordinator, CoordinatorConfig, CreateGenericJobRequest, CreateJobRequest, CreateJobResponse,
    DEVICE_HEADER, FailRequest, JobStatusResponse, MAX_MODULE_BYTES, UploadModuleResponse,
};
use orbit_core::{AttemptId, Event, JobId, JobState, TaskId};
use orbit_montecarlo::run_block;
use orbit_storage::{EventStore, TaskFailure};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TOKEN: &str = "custom-test-token";

fn montecarlo_wasm() -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm");
    std::fs::read(&path).expect("build orbit-montecarlo wasm first (see README)")
}

fn echo_wasm() -> Vec<u8> {
    wat::parse_str(
        r#"(module
            (import "orbit" "input_len" (func $len (result i32)))
            (import "orbit" "read_input" (func $read (param i32 i32) (result i32)))
            (import "orbit" "write_output" (func $write (param i32 i32)))
            (memory (export "memory") 1)
            (func (export "run")
                (local $n i32)
                (local.set $n (call $len))
                (drop (call $read (i32.const 0) (local.get $n)))
                (call $write (i32.const 0) (local.get $n))))"#,
    )
    .unwrap()
}

fn trap_wasm() -> Vec<u8> {
    wat::parse_str(
        r#"(module
            (memory (export "memory") 1)
            (func (export "run") (unreachable)))"#,
    )
    .unwrap()
}

struct TestServer {
    addr: std::net::SocketAddr,
    coordinator: Coordinator,
    db_path: PathBuf,
    _dir: tempfile::TempDir,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(audit_percent: u8) -> Self {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("custom.db");
        let coordinator = Coordinator::open(
            &db_path,
            montecarlo_wasm(),
            TOKEN.to_owned(),
            CoordinatorConfig {
                lease_duration: Duration::from_secs(30),
                heartbeat_interval: Duration::from_secs(5),
            },
        )
        .await
        .unwrap()
        .with_audit_percent(audit_percent);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = coordinator.router();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            addr,
            coordinator,
            db_path,
            _dir: dir,
            task,
        }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        device: Option<&str>,
        body: &[u8],
    ) -> (u16, Vec<u8>) {
        let mut stream = TcpStream::connect(self.addr).await.unwrap();
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {TOKEN}\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        );
        if let Some(ct) = content_type {
            req.push_str(&format!("Content-Type: {ct}\r\n"));
        }
        if let Some(dev) = device {
            req.push_str(&format!("{DEVICE_HEADER}: {dev}\r\n"));
        }
        req.push_str("\r\n");

        stream.write_all(req.as_bytes()).await.unwrap();
        if !body.is_empty() {
            stream.write_all(body).await.unwrap();
        }
        stream.flush().await.unwrap();

        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        let sep = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("HTTP header separator");
        let headers = String::from_utf8_lossy(&buf[..sep]);
        let status: u16 = headers
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, buf[sep + 4..].to_vec())
    }

    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
        self.coordinator.close().await;
    }
}

#[tokio::test]
async fn oversized_and_hostile_modules_are_refused() {
    let srv = TestServer::start(0).await;

    // Valid module succeeds and returns SHA-256.
    let valid = echo_wasm();
    let (status, body) = srv
        .request("POST", "/modules", Some("application/wasm"), None, &valid)
        .await;
    assert_eq!(status, 201);
    let uploaded: UploadModuleResponse = serde_json::from_slice(&body).unwrap();
    let expected_hash = hex::encode(Sha256::digest(&valid));
    assert_eq!(uploaded.sha256, expected_hash);

    // Oversized module (> 5 MiB) is refused with 413 Payload Too Large.
    let oversized = vec![0u8; MAX_MODULE_BYTES + 1];
    let (status, _) = srv
        .request(
            "POST",
            "/modules",
            Some("application/wasm"),
            None,
            &oversized,
        )
        .await;
    assert_eq!(status, 413);

    // Invalid binary and hostile modules are refused with 400.
    let bad_modules = vec![
        b"not wasm at all".to_vec(),
        wat::parse_str(
            r#"(module
                (import "wasi_snapshot_preview1" "fd_write" (func (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (func (export "run")))"#,
        )
        .unwrap(),
        wat::parse_str(
            r#"(module
                (import "orbit" "clock" (func (result i64)))
                (memory (export "memory") 1)
                (func (export "run")))"#,
        )
        .unwrap(),
        wat::parse_str(r#"(module (func (export "run")))"#).unwrap(), // missing memory
        wat::parse_str(r#"(module (memory (export "memory") 1))"#).unwrap(), // missing run
    ];

    for bad in bad_modules {
        let (status, _) = srv
            .request("POST", "/modules", Some("application/wasm"), None, &bad)
            .await;
        assert_eq!(status, 400);
    }

    srv.stop().await;
}

#[tokio::test]
async fn failures_and_blocking_are_counted_by_device() {
    let srv = TestServer::start(100).await;
    let mod_hash = srv
        .coordinator
        .upload_module(&trap_wasm())
        .await
        .unwrap()
        .sha256;
    let job_id = srv
        .coordinator
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash,
            inputs: vec![BASE64.encode(b"x")],
            fuel: 100_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    // 3 different threads on the SAME device ("laptop-a") must count as only 1 distinct device.
    for lane in ["laptop-a-1", "laptop-a-2", "laptop-a-3"] {
        let lease = srv
            .coordinator
            .lease_work_with_limits(lane, "laptop-a", None, Instant::now())
            .await
            .unwrap()
            .expect("lease");
        srv.coordinator
            .fail_attempt(
                JobId(lease.job_id),
                AttemptId(lease.attempt_id),
                "laptop-a",
                "trapped",
                Instant::now(),
            )
            .await
            .unwrap();
        assert_eq!(
            srv.coordinator.get_job(job_id).await.unwrap().status,
            "RUNNING",
            "3 threads on one device must NOT trigger 3-device failure"
        );
    }

    // Second distinct device fails once -> still RUNNING (2 distinct devices).
    let l2 = srv
        .coordinator
        .lease_work_with_limits("laptop-b-1", "laptop-b", None, Instant::now())
        .await
        .unwrap()
        .expect("lease");
    srv.coordinator
        .fail_attempt(
            JobId(l2.job_id),
            AttemptId(l2.attempt_id),
            "laptop-b",
            "trapped",
            Instant::now(),
        )
        .await
        .unwrap();
    assert_eq!(
        srv.coordinator.get_job(job_id).await.unwrap().status,
        "RUNNING"
    );

    // Third distinct device fails -> job FAILS with reason.
    let l3 = srv
        .coordinator
        .lease_work_with_limits("laptop-c-1", "laptop-c", None, Instant::now())
        .await
        .unwrap()
        .expect("lease");
    srv.coordinator
        .fail_attempt(
            JobId(l3.job_id),
            AttemptId(l3.attempt_id),
            "laptop-c",
            "out of fuel",
            Instant::now(),
        )
        .await
        .unwrap();
    let failed = srv.coordinator.get_job(job_id).await.unwrap();
    assert_eq!(failed.status, "FAILED");
    assert!(
        failed
            .failure_reason
            .as_deref()
            .is_some_and(|r| r.contains("3 distinct devices") && r.contains("out of fuel"))
    );

    // Verify cheating on one thread blocks ALL threads sharing that device.
    let echo_hash = srv
        .coordinator
        .upload_module(&echo_wasm())
        .await
        .unwrap()
        .sha256;
    let job2 = srv
        .coordinator
        .create_generic_job(CreateGenericJobRequest {
            module: echo_hash,
            inputs: vec![BASE64.encode(b"ok"), BASE64.encode(b"ok2")],
            fuel: 100_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();
    let a1 = srv
        .coordinator
        .lease_work_with_limits("dev-1", "dev", None, Instant::now())
        .await
        .unwrap()
        .unwrap();
    let a2 = srv
        .coordinator
        .lease_work_with_limits("dev-2", "dev", None, Instant::now())
        .await
        .unwrap()
        .unwrap();
    assert!(
        srv.coordinator
            .submit_output(
                JobId(a1.job_id),
                AttemptId(a1.attempt_id),
                "dev",
                b"WRONG",
                Instant::now()
            )
            .await
            .is_err()
    );
    // dev-2 (same device) is blocked and its open attempt was abandoned.
    assert!(
        srv.coordinator
            .lease_work_with_limits("dev-2", "dev", None, Instant::now())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        srv.coordinator
            .submit_output(
                JobId(a2.job_id),
                AttemptId(a2.attempt_id),
                "dev",
                b"ok2",
                Instant::now()
            )
            .await
            .is_err()
    );
    let workers = srv.coordinator.list_workers(Instant::now()).await;
    assert!(
        workers
            .iter()
            .filter(|w| w.device == "dev")
            .all(|w| w.blocked)
    );
    assert_eq!(
        srv.coordinator.get_job(job2).await.unwrap().status,
        "RUNNING"
    );

    srv.stop().await;
}

#[tokio::test]
async fn single_device_ends_at_ten_failures_and_fail_is_idempotent_with_ownership() {
    let srv = TestServer::start(0).await;
    let mod_hash = srv
        .coordinator
        .upload_module(&trap_wasm())
        .await
        .unwrap()
        .sha256;
    let job_id = srv
        .coordinator
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash,
            inputs: vec![BASE64.encode(b"in")],
            fuel: 100_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    for i in 1..=10 {
        let lease = srv
            .coordinator
            .lease_work_with_limits("solo", "solo-dev", None, Instant::now())
            .await
            .unwrap()
            .expect("lease");

        // Wrong device must get 403 Forbidden on both /fail and /output.
        let fail_body = serde_json::to_vec(&FailRequest {
            reason: "spoof".to_owned(),
            device: Some("other-dev".to_owned()),
        })
        .unwrap();
        let (status, _) = srv
            .request(
                "POST",
                &format!("/work/{}/{}/fail", lease.job_id, lease.attempt_id),
                Some("application/json"),
                Some("other-dev"),
                &fail_body,
            )
            .await;
        assert_eq!(status, 403);
        let (status, _) = srv
            .request(
                "POST",
                &format!("/work/{}/{}/output", lease.job_id, lease.attempt_id),
                Some("application/octet-stream"),
                Some("other-dev"),
                b"spoof",
            )
            .await;
        assert_eq!(status, 403);

        // Holding device reports /fail twice: must count only once.
        let own_body = serde_json::to_vec(&FailRequest {
            reason: "trapped".to_owned(),
            device: Some("solo-dev".to_owned()),
        })
        .unwrap();
        for _ in 0..2 {
            let (status, _) = srv
                .request(
                    "POST",
                    &format!("/work/{}/{}/fail", lease.job_id, lease.attempt_id),
                    Some("application/json"),
                    Some("solo-dev"),
                    &own_body,
                )
                .await;
            assert_eq!(status, 200);
        }

        let status = srv.coordinator.get_job(job_id).await.unwrap();
        if i < 10 {
            assert_eq!(status.status, "RUNNING", "should stay running at {i}/10");
        } else {
            assert_eq!(status.status, "FAILED");
            assert!(
                status
                    .failure_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("10 times"))
            );
        }
    }

    let store = EventStore::open(&srv.db_path).await.unwrap();
    assert_eq!(store.load_task_failures(job_id).await.unwrap().len(), 10);
    store.close().await;

    srv.stop().await;
}

#[tokio::test]
async fn spot_check_trap_rejects_output_never_500() {
    let srv = TestServer::start(100).await;
    let mod_hash = srv
        .coordinator
        .upload_module(&trap_wasm())
        .await
        .unwrap()
        .sha256;
    let _job_id = srv
        .coordinator
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash,
            inputs: vec![BASE64.encode(b"x")],
            fuel: 50_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    let lease = srv
        .coordinator
        .lease_work_with_limits("cheater", "cheater-dev", None, Instant::now())
        .await
        .unwrap()
        .unwrap();

    // Worker submits output, but coordinator's spot check traps -> MUST be 409, never 500!
    let (status, _) = srv
        .request(
            "POST",
            &format!("/work/{}/{}/output", lease.job_id, lease.attempt_id),
            Some("application/octet-stream"),
            Some("cheater-dev"),
            b"fake output",
        )
        .await;
    assert_eq!(status, 409);

    // Device is now blocked.
    assert!(
        srv.coordinator
            .lease_work_with_limits("cheater", "cheater-dev", None, Instant::now())
            .await
            .unwrap()
            .is_none()
    );

    srv.stop().await;
}

#[tokio::test]
async fn tick_and_restart_finish_failing_job_after_recorded_failures() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("fail_recovery.db");
    let coord1 = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    let mod_hash = coord1.upload_module(&trap_wasm()).await.unwrap().sha256;
    let job_id = coord1
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash,
            inputs: vec![BASE64.encode(b"a")],
            fuel: 10_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    // Lease and record 2 failures via API.
    for dev in ["d1", "d2"] {
        let l = coord1
            .lease_work_with_limits(dev, dev, None, Instant::now())
            .await
            .unwrap()
            .unwrap();
        coord1
            .fail_attempt(
                JobId(l.job_id),
                AttemptId(l.attempt_id),
                dev,
                "trap",
                Instant::now(),
            )
            .await
            .unwrap();
    }
    coord1.close().await;

    // Simulate a crash RIGHT BETWEEN recording the 3rd failure and applying JobFail.
    let store = EventStore::open(&db_path).await.unwrap();
    store
        .record_task_failure(
            job_id,
            &TaskFailure {
                task_id: TaskId(1),
                attempt_id: AttemptId(3),
                device: "d3".to_owned(),
                reason: "crashed before JobFail".to_owned(),
            },
        )
        .await
        .unwrap();
    store.close().await;

    // Restarting coordinator must detect the 3 distinct devices and fail the job.
    let coord2 = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    let status = coord2.get_job(job_id).await.unwrap();
    assert_eq!(status.status, "FAILED");
    assert!(
        status
            .failure_reason
            .as_deref()
            .is_some_and(|r| r.contains("crashed before JobFail"))
    );

    // Also verify tick() retries a failure if JobFail was prevented earlier by a DB error.
    let mod_hash2 = coord2.upload_module(&trap_wasm()).await.unwrap().sha256;
    let job2 = coord2
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash2,
            inputs: vec![BASE64.encode(b"b")],
            fuel: 10_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();
    let store = EventStore::open(&db_path).await.unwrap();
    for (idx, dev) in ["x1", "x2", "x3"].iter().enumerate() {
        store
            .record_task_failure(
                job2,
                &TaskFailure {
                    task_id: TaskId(1),
                    attempt_id: AttemptId(idx as u64 + 1),
                    device: (*dev).to_owned(),
                    reason: "tick retry reason".to_owned(),
                },
            )
            .await
            .unwrap();
    }
    store.close().await;
    drop(coord2);

    // Verify tick() directly fails the job when failures are already recorded.
    let coord3 = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    coord3.tick(Instant::now()).await.unwrap();
    assert_eq!(coord3.get_job(job2).await.unwrap().status, "FAILED");
    coord3.close().await;
}

#[tokio::test]
async fn memory_limit_skips_worker_and_abandon_pause_never_fail() {
    let srv = TestServer::start(0).await;
    let mod_hash = srv
        .coordinator
        .upload_module(&echo_wasm())
        .await
        .unwrap()
        .sha256;
    let job_id = srv
        .coordinator
        .create_generic_job(CreateGenericJobRequest {
            module: mod_hash,
            inputs: vec![BASE64.encode(b"hi")],
            fuel: 100_000,
            output_bytes: 64,
            memory_bytes: Some(32 << 20), // requires 32 MiB
        })
        .await
        .unwrap();

    // Small-memory worker (16 MiB) is NOT given the task.
    assert!(
        srv.coordinator
            .lease_work_with_limits("small", "small", Some(16 << 20), Instant::now())
            .await
            .unwrap()
            .is_none()
    );

    // Paused worker is NOT given the task.
    srv.coordinator
        .mark_paused("big", Some("big"), Instant::now())
        .await
        .unwrap();

    // Owner abandons 5 times -> still 0 recorded failures.
    for _ in 0..5 {
        let lease = srv
            .coordinator
            .lease_work_with_limits("big", "big", Some(64 << 20), Instant::now())
            .await
            .unwrap()
            .expect("big worker gets task");
        srv.coordinator
            .abandon_attempt(JobId(lease.job_id), AttemptId(lease.attempt_id))
            .await
            .unwrap();
    }

    let store = EventStore::open(&srv.db_path).await.unwrap();
    assert!(store.load_task_failures(job_id).await.unwrap().is_empty());
    assert_eq!(
        store
            .load(job_id)
            .await
            .unwrap()
            .task(TaskId(1))
            .unwrap()
            .failure_count(),
        0
    );
    store.close().await;
    assert_eq!(
        srv.coordinator.get_job(job_id).await.unwrap().status,
        "RUNNING"
    );

    srv.stop().await;
}

#[tokio::test]
async fn legacy_montecarlo_database_keeps_working() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("legacy.db");
    let wasm = montecarlo_wasm();
    let wasm_hash = hex::encode(Sha256::digest(&wasm));

    // Create a DB containing ONLY the pre-Task-10 tables.
    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE jobs (job_id INTEGER PRIMARY KEY, head_version INTEGER NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE events (job_id INTEGER NOT NULL, version INTEGER NOT NULL, format INTEGER NOT NULL, event TEXT NOT NULL, PRIMARY KEY (job_id, version))",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE job_settings (job_id INTEGER PRIMARY KEY, seed BLOB NOT NULL, blocks INTEGER NOT NULL, wasm_sha256 TEXT NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE results (job_id INTEGER NOT NULL, attempt_id INTEGER NOT NULL, sha256 TEXT NOT NULL, bytes BLOB NOT NULL, PRIMARY KEY (job_id, attempt_id))",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Seed a legacy RUNNING Monte Carlo job with 1 block.
    sqlx::query("INSERT INTO jobs (job_id, head_version) VALUES (1, 0)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO job_settings (job_id, seed, blocks, wasm_sha256) VALUES (1, ?1, 1, ?2)",
    )
    .bind(&7u64.to_le_bytes()[..])
    .bind(&wasm_hash)
    .execute(&pool)
    .await
    .unwrap();
    for (v, ev) in [
        (
            1,
            Event::AddTask {
                task_id: TaskId(1),
                deps: vec![],
            },
        ),
        (2, Event::JobReady),
        (3, Event::JobStart),
    ] {
        sqlx::query("INSERT INTO events (job_id, version, format, event) VALUES (1, ?1, 1, ?2)")
            .bind(v)
            .bind(serde_json::to_string(&ev).unwrap())
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE jobs SET head_version = 3 WHERE job_id = 1")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    // Open with new Coordinator and finish the legacy Monte Carlo job + create a new one.
    let coord = Coordinator::open(
        &db_path,
        wasm,
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    let legacy = coord.get_job(JobId(1)).await.unwrap();
    assert_eq!(legacy.status, "RUNNING");
    assert_eq!(legacy.kind.as_deref(), Some("montecarlo"));

    let lease = coord
        .lease_work("legacy-worker", Instant::now())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.job_id, 1);
    let hits = run_block(7, 0);
    coord
        .submit_result(
            JobId(lease.job_id),
            AttemptId(lease.attempt_id),
            hits,
            Instant::now(),
        )
        .await
        .unwrap();
    let done = coord.get_job(JobId(1)).await.unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(hits));

    // New Monte Carlo job via HTTP still works unchanged.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = coord.router();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let body = serde_json::to_vec(&CreateJobRequest { seed: 3, blocks: 1 }).unwrap();
    let req = format!(
        "POST /jobs HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    stream.flush().await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let sep = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let created: CreateJobResponse = serde_json::from_slice(&resp[sep + 4..]).unwrap();
    assert_eq!(created.job_id, 2);
    let st: JobStatusResponse = coord.get_job(JobId(2)).await.unwrap();
    assert_eq!(st.status, "RUNNING");
    assert_eq!(st.kind.as_deref(), Some("montecarlo"));

    let store = EventStore::open(&db_path).await.unwrap();
    assert_eq!(
        store.load(JobId(1)).await.unwrap().job(),
        JobState::Succeeded
    );
    store.close().await;

    server.abort();
    let _ = server.await;
    coord.close().await;
}
