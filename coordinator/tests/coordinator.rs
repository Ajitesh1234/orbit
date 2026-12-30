use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use orbit_coordinator::{
    Coordinator, CoordinatorConfig, CreateJobRequest, CreateJobResponse, HeartbeatResponse,
    JobStatusResponse, LeaseRequest, LeaseResponse, ResultRequest, ResultResponse,
};
use orbit_core::{AttemptId, AttemptState, Event, JobId, JobState, TaskId};
use orbit_montecarlo::{SAMPLES_PER_BLOCK, run_block};
use orbit_storage::EventStore;
use sha2::{Digest, Sha256};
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
