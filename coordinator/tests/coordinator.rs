use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use orbit_coordinator::{
    Coordinator, CoordinatorConfig, CreateJobRequest, CreateJobResponse, HeartbeatResponse,
    JobStatusResponse, LeaseRequest, LeaseResponse, MetricsSnapshot, ResultRequest, ResultResponse,
    WorkerStatusResponse,
};
use orbit_core::{AttemptId, AttemptState, Event, JobId, JobState, TaskId};
use orbit_montecarlo::{SAMPLES_PER_BLOCK, run_block};
use orbit_storage::{EventStore, JobSettings};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TOKEN: &str = "super-secret-orbit-token";

fn wasm_bytes() -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm");
    std::fs::read(&path).unwrap_or_else(|err| {
        panic!("expected built wasm at {}: {err}", path.display());
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

struct TestServer {
    addr: std::net::SocketAddr,
    coordinator: Coordinator,
    db_path: PathBuf,
    _dir: tempfile::TempDir,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start() -> Self {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("coord.db");
        let coordinator = Coordinator::open(
            &db_path,
            wasm_bytes(),
            TOKEN.to_owned(),
            CoordinatorConfig {
                lease_duration: Duration::from_secs(30),
                heartbeat_interval: Duration::from_secs(5),
            },
        )
        .await
        .unwrap();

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
        token: Option<&str>,
        body: Option<&[u8]>,
    ) -> (u16, Vec<u8>) {
        let mut stream = TcpStream::connect(self.addr).await.unwrap();
        let payload = body.unwrap_or(&[]);
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: {}\r\n",
            payload.len()
        );
        if body.is_some() {
            req.push_str("Content-Type: application/json\r\n");
        }
        if let Some(tok) = token {
            req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
        }
        req.push_str("\r\n");

        stream.write_all(req.as_bytes()).await.unwrap();
        if !payload.is_empty() {
            stream.write_all(payload).await.unwrap();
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
            .expect("status line")
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status");
        (status, buf[sep + 4..].to_vec())
    }

    async fn post_json<T: serde::Serialize>(&self, path: &str, value: &T) -> (u16, Vec<u8>) {
        let body = serde_json::to_vec(value).unwrap();
        self.request("POST", path, Some(TOKEN), Some(&body)).await
    }

    async fn get(&self, path: &str) -> (u16, Vec<u8>) {
        self.request("GET", path, Some(TOKEN), None).await
    }

    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
        self.coordinator.close().await;
    }
}

#[tokio::test]
async fn full_job_matches_direct_sum_of_run_block() {
    let srv = TestServer::start().await;
    let seed = 42u64;
    let blocks = 5u64;
    let wasm = wasm_bytes();
    let expected_wasm_hash = sha256_hex(&wasm);

    // Reject blocks outside 1..=1000.
    let (status, _) = srv
        .post_json("/jobs", &CreateJobRequest { seed, blocks: 0 })
        .await;
    assert_eq!(status, 400);
    let (status, _) = srv
        .post_json("/jobs", &CreateJobRequest { seed, blocks: 1001 })
        .await;
    assert_eq!(status, 400);

    // Create job: returns only after job is RUNNING.
    let (status, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed, blocks })
        .await;
    assert_eq!(status, 201);
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();
    let (status, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    assert_eq!(status, 200);
    let initial: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(initial.status, "RUNNING");
    assert_eq!(initial.committed_tasks, 0);
    assert_eq!(initial.total_tasks, 5);
    assert!(initial.hits.is_none());

    // Fetch wasm by hash and confirm mismatch returns 404.
    let (status, body) = srv.get(&format!("/wasm/{expected_wasm_hash}")).await;
    assert_eq!(status, 200);
    assert_eq!(body, wasm);
    let (status, _) = srv.get("/wasm/0000").await;
    assert_eq!(status, 404);

    // Lease and complete all 5 blocks using two fake workers.
    let mut expected_hits = 0u64;
    for i in 0..blocks {
        let worker = if i % 2 == 0 { "worker-a" } else { "worker-b" };
        let (status, body) = srv
            .post_json(
                "/work/lease",
                &LeaseRequest {
                    worker: worker.to_owned(),
                },
            )
            .await;
        assert_eq!(status, 200);
        let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(lease.job_id, created.job_id);
        assert_eq!(lease.task_id, i + 1);
        assert_eq!(lease.block, i);
        assert_eq!(lease.seed, seed);
        assert_eq!(lease.wasm_sha256, expected_wasm_hash);
        assert_eq!(lease.lease_secs, 30);
        assert_eq!(lease.heartbeat_secs, 5);

        // First heartbeat starts attempt; second extends deadline.
        for _ in 0..2 {
            let (status, body) = srv
                .request(
                    "POST",
                    &format!("/work/{}/{}/heartbeat", lease.job_id, lease.attempt_id),
                    Some(TOKEN),
                    None,
                )
                .await;
            assert_eq!(status, 200);
            let hb: HeartbeatResponse = serde_json::from_slice(&body).unwrap();
            assert_eq!(hb.lease_secs, 30);
            assert_eq!(hb.heartbeat_secs, 5);
        }

        let hits = run_block(lease.seed, lease.block);
        expected_hits += hits;
        let (status, body) = srv
            .post_json(
                &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
                &ResultRequest { hits },
            )
            .await;
        assert_eq!(status, 200);
        let res: ResultResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(res.status, "accepted");
        assert_eq!(res.sha256, sha256_hex(&hits.to_le_bytes()));
    }

    // No more pending work.
    let (status, _) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "worker-c".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 204);

    // Job is SUCCEEDED and matches direct sum of run_block.
    let (status, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    assert_eq!(status, 200);
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    let expected_samples = blocks * SAMPLES_PER_BLOCK;
    let expected_pi = 4.0 * expected_hits as f64 / expected_samples as f64;
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.committed_tasks, 5);
    assert_eq!(done.total_tasks, 5);
    assert_eq!(done.hits, Some(expected_hits));
    assert_eq!(done.samples, Some(expected_samples));
    assert_eq!(done.pi, Some(expected_pi));

    srv.stop().await;
}

#[tokio::test]
async fn lease_only_pending_lowest_job_and_task_first() {
    let srv = TestServer::start().await;
    let (_, b1) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 1, blocks: 2 })
        .await;
    let (_, b2) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 2, blocks: 2 })
        .await;
    let j1: CreateJobResponse = serde_json::from_slice(&b1).unwrap();
    let j2: CreateJobResponse = serde_json::from_slice(&b2).unwrap();

    let mut got = Vec::new();
    for i in 0..4 {
        let (status, body) = srv
            .post_json(
                "/work/lease",
                &LeaseRequest {
                    worker: format!("w{i}"),
                },
            )
            .await;
        assert_eq!(status, 200);
        let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();
        got.push((lease.job_id, lease.task_id, lease.block));
    }
    assert_eq!(
        got,
        vec![
            (j1.job_id, 1, 0),
            (j1.job_id, 2, 1),
            (j2.job_id, 1, 0),
            (j2.job_id, 2, 1),
        ]
    );

    // Every task is now ACTIVE, so no fifth worker can receive any block.
    let (status, _) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w5".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 204);

    srv.stop().await;
}

#[tokio::test]
async fn silent_worker_redone_and_late_result_rules() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 7, blocks: 1 })
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    // Worker 1 leases and goes silent.
    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "silent".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease1: LeaseResponse = serde_json::from_slice(&body).unwrap();

    // Expire worker 1 via tick().
    srv.coordinator
        .tick(Instant::now() + Duration::from_secs(31))
        .await
        .unwrap();

    // Worker 1's heartbeat now gets 410 Gone.
    let (status, _) = srv
        .request(
            "POST",
            &format!("/work/{}/{}/heartbeat", lease1.job_id, lease1.attempt_id),
            Some(TOKEN),
            None,
        )
        .await;
    assert_eq!(status, 410);

    // Worker 2 leases the redone block.
    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "backup".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease2: LeaseResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(lease2.task_id, lease1.task_id);
    assert_ne!(lease2.attempt_id, lease1.attempt_id);

    // Worker 1 sends a late result while task is still uncommitted -> accepted!
    let late_hits = run_block(7, 0);
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: late_hits },
        )
        .await;
    assert_eq!(status, 200);

    // Worker 2 is now superseded: heartbeat gets 410, result gets 409.
    let (status, _) = srv
        .request(
            "POST",
            &format!("/work/{}/{}/heartbeat", lease2.job_id, lease2.attempt_id),
            Some(TOKEN),
            None,
        )
        .await;
    assert_eq!(status, 410);
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease2.job_id, lease2.attempt_id),
            &ResultRequest { hits: 5 },
        )
        .await;
    assert_eq!(status, 409);

    let (status, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    assert_eq!(status, 200);
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(late_hits));

    srv.stop().await;
}

#[tokio::test]
async fn duplicate_upload_counted_once_and_different_value_gets_409() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 9, blocks: 2 })
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    let (_, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w1".to_owned(),
            },
        )
        .await;
    let lease1: LeaseResponse = serde_json::from_slice(&body).unwrap();

    // Reject hits > 1_000_000.
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest {
                hits: SAMPLES_PER_BLOCK + 1,
            },
        )
        .await;
    assert_eq!(status, 400);

    // First valid upload succeeds.
    let (status, body) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: 123_456 },
        )
        .await;
    assert_eq!(status, 200);
    let first: ResultResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(first.status, "accepted");

    // Duplicate upload with identical value returns 200 and changes nothing.
    let (status, body) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: 123_456 },
        )
        .await;
    assert_eq!(status, 200);
    let dup: ResultResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(dup.status, "duplicate");
    assert_eq!(dup.sha256, first.sha256);

    // Repeated upload with a DIFFERENT value returns 409 Conflict.
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: 123_457 },
        )
        .await;
    assert_eq!(status, 409);

    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let mid: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(mid.committed_tasks, 1);

    // Complete block 2 and confirm total counts block 1 exactly once.
    let (_, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w2".to_owned(),
            },
        )
        .await;
    let lease2: LeaseResponse = serde_json::from_slice(&body).unwrap();
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease2.job_id, lease2.attempt_id),
            &ResultRequest { hits: 654_321 },
        )
        .await;
    assert_eq!(status, 200);

    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(123_456 + 654_321));

    srv.stop().await;
}

#[tokio::test]
async fn repeated_upload_resumes_and_tick_abandons_stuck_uploaded_or_verifying() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json(
            "/jobs",
            &CreateJobRequest {
                seed: 11,
                blocks: 2,
            },
        )
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();
    let job_id = JobId(created.job_id);

    // Lease both blocks.
    let (_, b1) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w1".to_owned(),
            },
        )
        .await;
    let lease1: LeaseResponse = serde_json::from_slice(&b1).unwrap();
    let (_, b2) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w2".to_owned(),
            },
        )
        .await;
    let lease2: LeaseResponse = serde_json::from_slice(&b2).unwrap();

    // Simulate a partial failure on block 1: result bytes saved and attempt moved to UPLOADED.
    let hits1 = 444_444u64;
    let bytes1 = hits1.to_le_bytes();
    let hash1 = sha256_hex(&bytes1);
    let side_store = EventStore::open(&srv.db_path).await.unwrap();
    side_store
        .save_result(job_id, AttemptId(lease1.attempt_id), &hash1, &bytes1)
        .await
        .unwrap();
    let mut side_handle = side_store.open_job(job_id).await.unwrap();
    side_handle
        .apply(Event::StartAttempt {
            attempt_id: AttemptId(lease1.attempt_id),
        })
        .await
        .unwrap();
    side_handle
        .apply(Event::UploadAttempt {
            attempt_id: AttemptId(lease1.attempt_id),
        })
        .await
        .unwrap();

    // Also move block 2's attempt to VERIFYING (stuck before commit).
    side_handle
        .apply(Event::StartAttempt {
            attempt_id: AttemptId(lease2.attempt_id),
        })
        .await
        .unwrap();
    side_handle
        .apply(Event::UploadAttempt {
            attempt_id: AttemptId(lease2.attempt_id),
        })
        .await
        .unwrap();
    side_handle
        .apply(Event::StartVerifyingAttempt {
            attempt_id: AttemptId(lease2.attempt_id),
        })
        .await
        .unwrap();
    drop(side_handle);
    side_store.close().await;

    srv.coordinator.reload_job(job_id).await.unwrap();

    // Repeating upload on UPLOADED with a DIFFERENT value gets 409 Conflict.
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: hits1 + 1 },
        )
        .await;
    assert_eq!(status, 409);

    // Repeating upload on UPLOADED with the SAME value resumes through VERIFYING -> ACCEPTED.
    let (status, body) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease1.job_id, lease1.attempt_id),
            &ResultRequest { hits: hits1 },
        )
        .await;
    assert_eq!(status, 200);
    let res: ResultResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(res.status, "accepted");

    // tick() past deadline abandons the stuck VERIFYING attempt (not counted as a failure).
    srv.coordinator
        .tick(Instant::now() + Duration::from_secs(31))
        .await
        .unwrap();

    let check_store = EventStore::open(&srv.db_path).await.unwrap();
    let loaded = check_store.load(job_id).await.unwrap();
    assert_eq!(
        loaded
            .attempt(AttemptId(lease2.attempt_id))
            .unwrap()
            .state(),
        AttemptState::Abandoned
    );
    assert_eq!(loaded.task(TaskId(2)).unwrap().failure_count(), 0);
    check_store.close().await;

    // Task 2 is freed immediately for another worker.
    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w3".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease3: LeaseResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(lease3.task_id, 2);

    // Abandoned attempt gets 409 on result.
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease2.job_id, lease2.attempt_id),
            &ResultRequest { hits: 10 },
        )
        .await;
    assert_eq!(status, 409);

    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease3.job_id, lease3.attempt_id),
            &ResultRequest { hits: 555_555 },
        )
        .await;
    assert_eq!(status, 200);

    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(hits1 + 555_555));

    srv.stop().await;
}

#[tokio::test]
async fn abandon_route_frees_block_immediately_without_counting_failure() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 5, blocks: 1 })
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    // Abandon 12 times in a row (more than the 10-failure limit).
    for i in 0..12 {
        let (status, body) = srv
            .post_json(
                "/work/lease",
                &LeaseRequest {
                    worker: format!("owner-{i}"),
                },
            )
            .await;
        assert_eq!(status, 200);
        let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();

        let (status, _) = srv
            .request(
                "POST",
                &format!("/work/{}/{}/abandon", lease.job_id, lease.attempt_id),
                Some(TOKEN),
                None,
            )
            .await;
        assert_eq!(status, 200);

        // Idempotent repeat returns 200.
        let (status, _) = srv
            .request(
                "POST",
                &format!("/work/{}/{}/abandon", lease.job_id, lease.attempt_id),
                Some(TOKEN),
                None,
            )
            .await;
        assert_eq!(status, 200);
    }

    // Job is still RUNNING with 0 failures and immediately leases again.
    let (status, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    assert_eq!(status, 200);
    let mid: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(mid.status, "RUNNING");

    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "finisher".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
            &ResultRequest { hits: 785_398 },
        )
        .await;
    assert_eq!(status, 200);

    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(785_398));

    srv.stop().await;
}

#[tokio::test]
async fn cancel_stops_workers_and_blocks_results() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 3, blocks: 2 })
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    let (_, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w1".to_owned(),
            },
        )
        .await;
    let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();

    let (status, body) = srv
        .request(
            "POST",
            &format!("/jobs/{}/cancel", created.job_id),
            Some(TOKEN),
            None,
        )
        .await;
    assert_eq!(status, 200);
    let cancelled: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(cancelled.status, "CANCELLED");

    // Cancelling again gets 409.
    let (status, _) = srv
        .request(
            "POST",
            &format!("/jobs/{}/cancel", created.job_id),
            Some(TOKEN),
            None,
        )
        .await;
    assert_eq!(status, 409);

    // Worker gets 410 on heartbeat and 409 on result; no more work leased.
    let (status, _) = srv
        .request(
            "POST",
            &format!("/work/{}/{}/heartbeat", lease.job_id, lease.attempt_id),
            Some(TOKEN),
            None,
        )
        .await;
    assert_eq!(status, 410);
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
            &ResultRequest { hits: 10 },
        )
        .await;
    assert_eq!(status, 409);
    let (status, _) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w2".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 204);

    srv.stop().await;
}

#[tokio::test]
async fn ten_failures_fails_task_and_job() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json(
            "/jobs",
            &CreateJobRequest {
                seed: 99,
                blocks: 1,
            },
        )
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    for i in 1..=10 {
        let (status, body) = srv
            .post_json(
                "/work/lease",
                &LeaseRequest {
                    worker: format!("flaky-{i}"),
                },
            )
            .await;
        assert_eq!(status, 200);
        let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(lease.task_id, 1);

        srv.coordinator
            .tick(Instant::now() + Duration::from_secs(31))
            .await
            .unwrap();
    }

    let (status, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    assert_eq!(status, 200);
    let failed: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(failed.status, "FAILED");

    let check_store = EventStore::open(&srv.db_path).await.unwrap();
    let loaded = check_store.load(JobId(created.job_id)).await.unwrap();
    assert_eq!(loaded.job(), JobState::Failed);
    check_store.close().await;

    let (status, _) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "next".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 204);

    srv.stop().await;
}

#[tokio::test]
async fn auth_required_on_every_route_and_binary_refuses_without_token() {
    let srv = TestServer::start().await;
    let routes = [
        ("GET", "/jobs", None),
        ("GET", "/workers", None),
        (
            "POST",
            "/jobs",
            Some(br#"{"seed":1,"blocks":1}"#.as_slice()),
        ),
        ("GET", "/jobs/1", None),
        ("POST", "/jobs/1/cancel", None),
        (
            "POST",
            "/work/lease",
            Some(br#"{"worker":"w1"}"#.as_slice()),
        ),
        ("POST", "/work/1/1/heartbeat", None),
        (
            "POST",
            "/work/1/1/result",
            Some(br#"{"hits":1}"#.as_slice()),
        ),
        ("POST", "/work/1/1/abandon", None),
        ("GET", "/wasm/deadbeef", None),
    ];

    for (method, path, body) in routes {
        let (status, _) = srv.request(method, path, None, body).await;
        assert_eq!(status, 401, "missing token on {method} {path}");
        let (status, _) = srv.request(method, path, Some("wrong-token"), body).await;
        assert_eq!(status, 401, "wrong token on {method} {path}");
    }

    // Binary must refuse to start without ORBIT_TOKEN.
    let bin = env!("CARGO_BIN_EXE_orbit-coordinator");
    let dir = tempdir().unwrap();
    let output = Command::new(bin)
        .args([
            "--db",
            dir.path().join("no_token.db").to_str().unwrap(),
            "--wasm",
            dir.path().join("missing.wasm").to_str().unwrap(),
        ])
        .env_remove("ORBIT_TOKEN")
        .output()
        .expect("spawn orbit-coordinator");
    assert!(!output.status.success());

    srv.stop().await;
}

async fn install_commit_guard(db_path: &std::path::Path) -> sqlx::SqlitePool {
    let options = SqliteConnectOptions::new()
        .filename(db_path)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE IF NOT EXISTS guard_parent (id INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS guard_child (
            id INTEGER PRIMARY KEY,
            parent_id INTEGER NOT NULL REFERENCES guard_parent(id) DEFERRABLE INITIALLY DEFERRED
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool
}

#[tokio::test]
async fn tick_keeps_deadline_on_write_error_and_continues_other_jobs() {
    let srv = TestServer::start().await;
    let (_, b1) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 1, blocks: 1 })
        .await;
    let (_, b2) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 2, blocks: 1 })
        .await;
    let j1: CreateJobResponse = serde_json::from_slice(&b1).unwrap();
    let j2: CreateJobResponse = serde_json::from_slice(&b2).unwrap();

    let (_, l1) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w1".to_owned(),
            },
        )
        .await;
    let (_, l2) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w2".to_owned(),
            },
        )
        .await;
    let lease1: LeaseResponse = serde_json::from_slice(&l1).unwrap();
    let lease2: LeaseResponse = serde_json::from_slice(&l2).unwrap();
    assert_eq!(lease1.job_id, j1.job_id);
    assert_eq!(lease2.job_id, j2.job_id);

    // Force only job 1's COMMIT to fail with a deferred FK violation.
    let guard = install_commit_guard(&srv.db_path).await;
    sqlx::query(&format!(
        "CREATE TRIGGER fail_j1 AFTER INSERT ON events WHEN NEW.job_id = {}
        BEGIN
            INSERT INTO guard_child (parent_id) VALUES (999);
        END",
        j1.job_id
    ))
    .execute(&guard)
    .await
    .unwrap();

    let past = Instant::now() + Duration::from_secs(31);
    assert!(srv.coordinator.tick(past).await.is_err());

    // Job 2 must STILL have been processed despite job 1's error, while job 1 stayed LEASED.
    let check_store = EventStore::open(&srv.db_path).await.unwrap();
    let loaded1 = check_store.load(JobId(j1.job_id)).await.unwrap();
    let loaded2 = check_store.load(JobId(j2.job_id)).await.unwrap();
    assert_eq!(
        loaded1
            .attempt(AttemptId(lease1.attempt_id))
            .unwrap()
            .state(),
        AttemptState::Leased
    );
    assert_eq!(
        loaded2
            .attempt(AttemptId(lease2.attempt_id))
            .unwrap()
            .state(),
        AttemptState::Expired
    );
    check_store.close().await;

    // Remove fault and tick again: job 1's deadline was KEPT, so it now expires cleanly.
    sqlx::query("DROP TRIGGER fail_j1")
        .execute(&guard)
        .await
        .unwrap();
    srv.coordinator.tick(past).await.unwrap();

    let check_store = EventStore::open(&srv.db_path).await.unwrap();
    let loaded1 = check_store.load(JobId(j1.job_id)).await.unwrap();
    assert_eq!(
        loaded1
            .attempt(AttemptId(lease1.attempt_id))
            .unwrap()
            .state(),
        AttemptState::Expired
    );
    check_store.close().await;
    guard.close().await;
    srv.stop().await;
}

#[tokio::test]
async fn tick_retries_failed_final_write_on_unfinished_job() {
    let srv = TestServer::start().await;
    let (_, body) = srv
        .post_json(
            "/jobs",
            &CreateJobRequest {
                seed: 21,
                blocks: 1,
            },
        )
        .await;
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();
    let (_, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "w1".to_owned(),
            },
        )
        .await;
    let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();

    // Force only JobBeginAssembling to fail at COMMIT time.
    let guard = install_commit_guard(&srv.db_path).await;
    sqlx::query(
        "CREATE TRIGGER fail_assemble AFTER INSERT ON events
        WHEN NEW.event LIKE '%JobBeginAssembling%'
        BEGIN
            INSERT INTO guard_child (parent_id) VALUES (999);
        END",
    )
    .execute(&guard)
    .await
    .unwrap();

    let hits = run_block(21, 0);
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
            &ResultRequest { hits },
        )
        .await;
    assert_eq!(status, 500);

    // Task committed (1/1), but job is still RUNNING because JobBeginAssembling failed.
    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let mid: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(mid.status, "RUNNING");
    assert_eq!(mid.committed_tasks, 1);
    assert_eq!(mid.total_tasks, 1);

    // Drop the fault and call tick() with NO expired deadlines: it must retry and succeed.
    sqlx::query("DROP TRIGGER fail_assemble")
        .execute(&guard)
        .await
        .unwrap();
    srv.coordinator.tick(Instant::now()).await.unwrap();

    let (_, body) = srv.get(&format!("/jobs/{}", created.job_id)).await;
    let done: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.hits, Some(hits));
    assert_eq!(done.samples, Some(SAMPLES_PER_BLOCK));
    assert_eq!(done.pi, Some(4.0 * hits as f64 / SAMPLES_PER_BLOCK as f64));

    guard.close().await;
    srv.stop().await;
}

#[tokio::test]
async fn create_job_advances_next_job_id_before_write() {
    let srv = TestServer::start().await;
    let guard = install_commit_guard(&srv.db_path).await;
    sqlx::query(
        "CREATE TRIGGER fail_job_1 AFTER INSERT ON jobs WHEN NEW.job_id = 1
        BEGIN
            INSERT INTO guard_child (parent_id) VALUES (999);
        END",
    )
    .execute(&guard)
    .await
    .unwrap();

    // First job fails at COMMIT on job_id = 1.
    let (status, _) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 1, blocks: 1 })
        .await;
    assert_eq!(status, 500);

    // Even after dropping the trigger, next job must use job_id = 2 (not reuse 1).
    sqlx::query("DROP TRIGGER fail_job_1")
        .execute(&guard)
        .await
        .unwrap();
    let (status, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 2, blocks: 1 })
        .await;
    assert_eq!(status, 201);
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(created.job_id, 2);

    guard.close().await;
    srv.stop().await;
}

#[tokio::test]
async fn restart_recovery_mid_job_and_draft_ready_cancelled() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("restart.db");
    let wasm = wasm_bytes();
    let wasm_hash = sha256_hex(&wasm);
    let seed = 77u64;
    let blocks = 5u64;

    // Server 1: start a 5-block job with attempts in COMMITTED, LEASED, RUNNING,
    // UPLOADED, and VERIFYING states.
    let coord1 = Coordinator::open(
        &db_path,
        wasm.clone(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = listener1.local_addr().unwrap();
    let router1 = coord1.router();
    let task1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, router1).await;
    });

    let main_id = coord1
        .create_job(CreateJobRequest { seed, blocks })
        .await
        .unwrap();
    let mut leases = Vec::new();
    for i in 0..blocks {
        let lease = coord1
            .lease_work(&format!("w{i}"), Instant::now())
            .await
            .unwrap()
            .expect("lease");
        leases.push(lease);
    }

    // Block 0 (attempt 1): committed before crash.
    let hits0 = run_block(seed, 0);
    coord1
        .submit_result(
            main_id,
            AttemptId(leases[0].attempt_id),
            hits0,
            Instant::now(),
        )
        .await
        .unwrap();

    // Block 1 (attempt 2): stays LEASED.
    // Block 2 (attempt 3): heartbeat moves it to RUNNING.
    coord1
        .heartbeat(main_id, AttemptId(leases[2].attempt_id), Instant::now())
        .await
        .unwrap();

    // Stop server 1 completely.
    let _ = addr1;
    task1.abort();
    let _ = task1.await;
    coord1.close().await;

    // Put block 3 in UPLOADED, block 4 in VERIFYING, and add a DRAFT job and READY job.
    let side = EventStore::open(&db_path).await.unwrap();
    let mut main_handle = side.open_job(main_id).await.unwrap();
    main_handle
        .apply(Event::StartAttempt {
            attempt_id: AttemptId(leases[3].attempt_id),
        })
        .await
        .unwrap();
    main_handle
        .apply(Event::UploadAttempt {
            attempt_id: AttemptId(leases[3].attempt_id),
        })
        .await
        .unwrap();
    main_handle
        .apply(Event::StartAttempt {
            attempt_id: AttemptId(leases[4].attempt_id),
        })
        .await
        .unwrap();
    main_handle
        .apply(Event::UploadAttempt {
            attempt_id: AttemptId(leases[4].attempt_id),
        })
        .await
        .unwrap();
    main_handle
        .apply(Event::StartVerifyingAttempt {
            attempt_id: AttemptId(leases[4].attempt_id),
        })
        .await
        .unwrap();

    let draft_id = JobId(10);
    let _draft_handle = side
        .create_job_with_settings(
            draft_id,
            &JobSettings {
                seed: 1,
                blocks: 1,
                wasm_sha256: wasm_hash.clone(),
            },
        )
        .await
        .unwrap();

    let ready_id = JobId(11);
    let mut ready_handle = side
        .create_job_with_settings(
            ready_id,
            &JobSettings {
                seed: 2,
                blocks: 1,
                wasm_sha256: wasm_hash,
            },
        )
        .await
        .unwrap();
    ready_handle
        .apply(Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        })
        .await
        .unwrap();
    ready_handle.apply(Event::JobReady).await.unwrap();
    drop(main_handle);
    drop(_draft_handle);
    drop(ready_handle);
    side.close().await;

    // Server 2: restart on the SAME database file.
    let coord2 = Coordinator::open(
        &db_path,
        wasm,
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();

    // DRAFT and READY jobs must be CANCELLED after restart.
    assert_eq!(coord2.get_job(draft_id).await.unwrap().status, "CANCELLED");
    assert_eq!(coord2.get_job(ready_id).await.unwrap().status, "CANCELLED");

    // Main job is still RUNNING with block 0 committed.
    let after_restart = coord2.get_job(main_id).await.unwrap();
    assert_eq!(after_restart.status, "RUNNING");
    assert_eq!(after_restart.committed_tasks, 1);
    assert_eq!(after_restart.total_tasks, 5);

    // UPLOADED and VERIFYING attempts were abandoned (0 failures); LEASED and RUNNING stayed live.
    let check_store = EventStore::open(&db_path).await.unwrap();
    let loaded = check_store.load(main_id).await.unwrap();
    assert_eq!(
        loaded
            .attempt(AttemptId(leases[1].attempt_id))
            .unwrap()
            .state(),
        AttemptState::Leased
    );
    assert_eq!(
        loaded
            .attempt(AttemptId(leases[2].attempt_id))
            .unwrap()
            .state(),
        AttemptState::Running
    );
    assert_eq!(
        loaded
            .attempt(AttemptId(leases[3].attempt_id))
            .unwrap()
            .state(),
        AttemptState::Abandoned
    );
    assert_eq!(
        loaded
            .attempt(AttemptId(leases[4].attempt_id))
            .unwrap()
            .state(),
        AttemptState::Abandoned
    );
    assert_eq!(loaded.task(TaskId(4)).unwrap().failure_count(), 0);
    assert_eq!(loaded.task(TaskId(5)).unwrap().failure_count(), 0);
    check_store.close().await;

    // LEASED and RUNNING got fresh deadlines: heartbeats succeed and they finish their blocks.
    coord2
        .heartbeat(main_id, AttemptId(leases[1].attempt_id), Instant::now())
        .await
        .unwrap();
    coord2
        .heartbeat(main_id, AttemptId(leases[2].attempt_id), Instant::now())
        .await
        .unwrap();
    coord2
        .submit_result(
            main_id,
            AttemptId(leases[1].attempt_id),
            run_block(seed, 1),
            Instant::now(),
        )
        .await
        .unwrap();
    coord2
        .submit_result(
            main_id,
            AttemptId(leases[2].attempt_id),
            run_block(seed, 2),
            Instant::now(),
        )
        .await
        .unwrap();

    // Re-lease and finish the abandoned blocks 3 and 4.
    for expected_block in [3u64, 4u64] {
        let lease = coord2
            .lease_work("recovery-worker", Instant::now())
            .await
            .unwrap()
            .expect("freed block must be leasable");
        assert_eq!(lease.job_id, main_id.0);
        assert_eq!(lease.block, expected_block);
        coord2
            .submit_result(
                main_id,
                AttemptId(lease.attempt_id),
                run_block(seed, lease.block),
                Instant::now(),
            )
            .await
            .unwrap();
    }

    let expected_hits: u64 = (0..blocks).map(|b| run_block(seed, b)).sum();
    let expected_samples = blocks * SAMPLES_PER_BLOCK;
    let done = coord2.get_job(main_id).await.unwrap();
    assert_eq!(done.status, "SUCCEEDED");
    assert_eq!(done.committed_tasks, 5);
    assert_eq!(done.hits, Some(expected_hits));
    assert_eq!(done.samples, Some(expected_samples));
    assert_eq!(
        done.pi,
        Some(4.0 * expected_hits as f64 / expected_samples as f64)
    );

    coord2.close().await;
}

#[tokio::test]
async fn job_with_mismatched_wasm_hash_is_never_leased() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("mismatch_wasm.db");
    let wasm = wasm_bytes();

    // Seed a RUNNING job in SQLite with a different wasm SHA-256 than the loaded file.
    let side = EventStore::open(&db_path).await.unwrap();
    let mut handle = side
        .create_job_with_settings(
            JobId(1),
            &JobSettings {
                seed: 55,
                blocks: 1,
                wasm_sha256: "0".repeat(64),
            },
        )
        .await
        .unwrap();
    handle
        .apply(Event::AddTask {
            task_id: TaskId(1),
            deps: vec![],
        })
        .await
        .unwrap();
    handle.apply(Event::JobReady).await.unwrap();
    handle.apply(Event::JobStart).await.unwrap();
    drop(handle);
    side.close().await;

    let coord = Coordinator::open(
        &db_path,
        wasm,
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(coord.get_job(JobId(1)).await.unwrap().status, "RUNNING");

    // Job 1 must never be leased because its saved wasm hash differs from the loaded file.
    assert!(
        coord
            .lease_work("worker-1", Instant::now())
            .await
            .unwrap()
            .is_none()
    );

    // A job created with the matching wasm hash IS leased normally.
    let matching = coord
        .create_job(CreateJobRequest {
            seed: 56,
            blocks: 1,
        })
        .await
        .unwrap();
    let lease = coord
        .lease_work("worker-1", Instant::now())
        .await
        .unwrap()
        .expect("matching job should be leased");
    assert_eq!(lease.job_id, matching.0);

    coord.close().await;
}

#[tokio::test]
async fn index_is_public_and_get_jobs_requires_token_newest_first() {
    let srv = TestServer::start().await;

    // GET / must succeed without a token and must never use innerHTML or browser storage.
    let (status, body) = srv.request("GET", "/", None, None).await;
    assert_eq!(status, 200);
    let html = String::from_utf8(body).unwrap();
    assert!(html.contains("Orbit Coordinator"));
    assert!(html.contains("Workers"));
    assert!(html.contains("textContent"));
    assert!(!html.contains("innerHTML"));
    assert!(!html.contains("localStorage"));
    assert!(!html.contains("sessionStorage"));

    // GET /jobs must reject missing and wrong tokens.
    let (status, _) = srv.request("GET", "/jobs", None, None).await;
    assert_eq!(status, 401);
    let (status, _) = srv.request("GET", "/jobs", Some("wrong-token"), None).await;
    assert_eq!(status, 401);

    // Create 22 jobs; GET /jobs must return only the latest 20, newest first.
    for seed in 1..=22u64 {
        let (status, _) = srv
            .post_json("/jobs", &CreateJobRequest { seed, blocks: 1 })
            .await;
        assert_eq!(status, 201);
    }

    let (status, body) = srv.get("/jobs").await;
    assert_eq!(status, 200);
    let jobs: Vec<JobStatusResponse> = serde_json::from_slice(&body).unwrap();
    assert_eq!(jobs.len(), 20);
    let ids: Vec<u64> = jobs.iter().map(|j| j.job_id).collect();
    let expected: Vec<u64> = (3..=22).rev().collect();
    assert_eq!(ids, expected);

    // Fields match GET /jobs/{id}.
    let (status, body) = srv.get("/jobs/22").await;
    assert_eq!(status, 200);
    let single: JobStatusResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(jobs[0].job_id, single.job_id);
    assert_eq!(jobs[0].status, single.status);
    assert_eq!(jobs[0].committed_tasks, single.committed_tasks);
    assert_eq!(jobs[0].total_tasks, single.total_tasks);
    assert_eq!(jobs[0].hits, single.hits);
    assert_eq!(jobs[0].samples, single.samples);
    assert_eq!(jobs[0].pi, single.pi);

    srv.stop().await;
}

#[tokio::test]
async fn workers_endpoint_tracks_seen_job_and_block() {
    let srv = TestServer::start().await;

    let (status, _) = srv.request("GET", "/workers", None, None).await;
    assert_eq!(status, 401);

    let (status, body) = srv.get("/workers").await;
    assert_eq!(status, 200);
    let empty: Vec<WorkerStatusResponse> = serde_json::from_slice(&body).unwrap();
    assert!(empty.is_empty());

    let (status, body) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 7, blocks: 1 })
        .await;
    assert_eq!(status, 201);
    let created: CreateJobResponse = serde_json::from_slice(&body).unwrap();

    // Leasing records the worker with its current job and block.
    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "laptop-1".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();

    let (status, body) = srv.get("/workers").await;
    assert_eq!(status, 200);
    let workers: Vec<WorkerStatusResponse> = serde_json::from_slice(&body).unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].name, "laptop-1");
    assert_eq!(workers[0].current_job, Some(created.job_id));
    assert_eq!(workers[0].current_block, Some(0));

    // Heartbeat updates last_seen_secs while keeping job/block.
    let t0 = Instant::now();
    srv.coordinator
        .heartbeat(JobId(lease.job_id), AttemptId(lease.attempt_id), t0)
        .await
        .unwrap();
    let seen_later = srv
        .coordinator
        .list_workers(t0 + Duration::from_secs(3))
        .await;
    assert_eq!(seen_later[0].last_seen_secs, 3);
    assert_eq!(seen_later[0].current_job, Some(created.job_id));
    assert_eq!(seen_later[0].current_block, Some(0));

    // Submitting result clears current_job and current_block.
    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
            &ResultRequest {
                hits: run_block(7, 0),
            },
        )
        .await;
    assert_eq!(status, 200);

    let (status, body) = srv.get("/workers").await;
    assert_eq!(status, 200);
    let after: Vec<WorkerStatusResponse> = serde_json::from_slice(&body).unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].name, "laptop-1");
    assert_eq!(after[0].current_job, None);
    assert_eq!(after[0].current_block, None);

    srv.stop().await;
}

#[tokio::test]
async fn metrics_route_requires_token_and_records_timing() {
    let srv = TestServer::start().await;

    let (status, _) = srv.request("GET", "/metrics", None, None).await;
    assert_eq!(status, 401);
    let (status, _) = srv.request("GET", "/metrics", Some("wrong"), None).await;
    assert_eq!(status, 401);

    let (status, body) = srv.get("/metrics").await;
    assert_eq!(status, 200);
    let before: MetricsSnapshot = serde_json::from_slice(&body).unwrap();

    let (status, _) = srv
        .post_json("/jobs", &CreateJobRequest { seed: 7, blocks: 1 })
        .await;
    assert_eq!(status, 201);

    let (status, body) = srv
        .post_json(
            "/work/lease",
            &LeaseRequest {
                worker: "metrics-w1".to_owned(),
            },
        )
        .await;
    assert_eq!(status, 200);
    let lease: LeaseResponse = serde_json::from_slice(&body).unwrap();

    let (status, _) = srv
        .post_json(
            &format!("/work/{}/{}/result", lease.job_id, lease.attempt_id),
            &ResultRequest {
                hits: run_block(7, 0),
            },
        )
        .await;
    assert_eq!(status, 200);

    let (status, body) = srv.get("/metrics").await;
    assert_eq!(status, 200);
    let after: MetricsSnapshot = serde_json::from_slice(&body).unwrap();
    assert!(after.lock_wait_count > before.lock_wait_count);
    assert!(after.lock_held_count > before.lock_held_count);
    assert!(after.disk_in_lock_count > before.disk_in_lock_count);
    assert!(after.disk_total_count >= after.disk_in_lock_count);

    srv.stop().await;
}
