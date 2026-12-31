use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateJobRequest};
use orbit_core::{AttemptId, AttemptState};
use orbit_montecarlo::{SAMPLES_PER_BLOCK, run_block};
use orbit_storage::EventStore;
use orbit_worker::{WorkerConfig, run_worker};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

const TOKEN: &str = "worker-test-token";

fn wasm_bytes() -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm");
    std::fs::read(&path).unwrap_or_else(|err| {
        panic!("expected built wasm at {}: {err}", path.display());
    })
}

#[tokio::test]
async fn three_workers_finish_job_matching_run_block() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("three_workers.db");
    let coordinator = Coordinator::open(
        &db_path,
        wasm_bytes(),
        TOKEN.to_owned(),
        CoordinatorConfig {
            lease_duration: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(1),
        },
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = coordinator.router();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let seed = 12345u64;
    let blocks = 6u64;
    let job_id = coordinator
        .create_job(CreateJobRequest { seed, blocks })
        .await
        .unwrap();

    let server_url = format!("http://{addr}");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut workers = Vec::new();
    for i in 1..=3 {
        let mut cfg =
            WorkerConfig::new(server_url.clone(), format!("worker-{i}"), TOKEN.to_owned());
        cfg.idle_wait = Duration::from_millis(100);
        let rx = shutdown_rx.clone();
        workers.push(tokio::spawn(async move { run_worker(cfg, rx).await }));
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let done = loop {
        coordinator.tick(Instant::now()).await.unwrap();
        let status = coordinator.get_job(job_id).await.unwrap();
        if status.status == "SUCCEEDED" {
            break status;
        }
        assert!(
            status.status == "RUNNING",
            "unexpected job status: {}",
            status.status
        );
        assert!(
            Instant::now() < deadline,
            "timed out waiting for job completion: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let _ = shutdown_tx.send(true);
    for worker in workers {
        worker.await.unwrap().unwrap();
    }

    let expected_hits: u64 = (0..blocks).map(|b| run_block(seed, b)).sum();
    let expected_samples = blocks * SAMPLES_PER_BLOCK;
    let expected_pi = 4.0 * expected_hits as f64 / expected_samples as f64;
    assert_eq!(done.committed_tasks, blocks as usize);
    assert_eq!(done.total_tasks, blocks as usize);
    assert_eq!(done.hits, Some(expected_hits));
    assert_eq!(done.samples, Some(expected_samples));
    assert_eq!(done.pi, Some(expected_pi));

    server_task.abort();
    let _ = server_task.await;
    coordinator.close().await;
}

#[tokio::test]
async fn three_worker_processes_survive_killed_worker_mid_block() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("review1.db");
    let coordinator = Coordinator::open(
        &db_path,
        wasm_bytes(),
        TOKEN.to_owned(),
        CoordinatorConfig {
            lease_duration: Duration::from_secs(2),
            heartbeat_interval: Duration::from_secs(1),
        },
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    let router = coordinator.router();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let seed = 2027u64;
    let blocks = 5u64;
    let job_id = coordinator
        .create_job(CreateJobRequest { seed, blocks })
        .await
        .unwrap();

    let bin = env!("CARGO_BIN_EXE_orbit-worker");
    let spawn_worker = |name: &str, pause_ms: &str| {
        Command::new(bin)
            .args([
                "--server",
                &server_url,
                "--name",
                name,
                "--pause-ms",
                pause_ms,
            ])
            .env("ORBIT_TOKEN", TOKEN)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn orbit-worker process")
    };

    // Start the victim first with a long pause so we can confirm it holds a block
    // and kill it mid-block before it can finish.
    let mut victim = spawn_worker("worker-victim", "15000");

    let hold_deadline = Instant::now() + Duration::from_secs(15);
    let victim_attempt = loop {
        assert!(
            victim.try_wait().unwrap().is_none(),
            "victim worker exited before holding a block"
        );
        let store = EventStore::open(&db_path).await.unwrap();
        let state = store.load(job_id).await.unwrap();
        store.close().await;
        if let Some((&attempt_id, attempt)) = state.attempts().iter().next()
            && attempt.state().is_live()
        {
            break attempt_id;
        }
        assert!(
            Instant::now() < hold_deadline,
            "timed out waiting for victim worker to lease a block"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(victim_attempt, AttemptId(1));

    // Spawn the two surviving worker processes.
    let mut survivor_1 = spawn_worker("worker-2", "0");
    let mut survivor_2 = spawn_worker("worker-3", "0");

    // Confirm the victim is still alive and holding attempt 1, then kill it abruptly.
    assert!(
        victim.try_wait().unwrap().is_none(),
        "victim worker exited before kill"
    );
    let store = EventStore::open(&db_path).await.unwrap();
    let before_kill = store.load(job_id).await.unwrap();
    store.close().await;
    assert!(
        before_kill
            .attempt(victim_attempt)
            .is_some_and(|a| a.state().is_live()),
        "victim must still hold a live attempt when killed"
    );
    victim.kill().expect("kill victim worker");
    victim.wait().expect("reap victim worker");

    // Tick the coordinator until the lease expires and the two survivors finish the job.
    let finish_deadline = Instant::now() + Duration::from_secs(60);
    let done = loop {
        coordinator.tick(Instant::now()).await.unwrap();
        let status = coordinator.get_job(job_id).await.unwrap();
        if status.status == "SUCCEEDED" {
            break status;
        }
        assert!(
            status.status == "RUNNING",
            "unexpected job status: {}",
            status.status
        );
        assert!(
            Instant::now() < finish_deadline,
            "timed out waiting for surviving workers to finish: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let _ = survivor_1.kill();
    let _ = survivor_1.wait();
    let _ = survivor_2.kill();
    let _ = survivor_2.wait();

    // Verify exact Monte Carlo answer.
    let expected_hits: u64 = (0..blocks).map(|b| run_block(seed, b)).sum();
    let expected_samples = blocks * SAMPLES_PER_BLOCK;
    let expected_pi = 4.0 * expected_hits as f64 / expected_samples as f64;
    assert_eq!(done.committed_tasks, blocks as usize);
    assert_eq!(done.total_tasks, blocks as usize);
    assert_eq!(done.hits, Some(expected_hits));
    assert_eq!(done.samples, Some(expected_samples));
    assert_eq!(done.pi, Some(expected_pi));

    // Verify the killed worker's attempt was replaced rather than accepted.
    let store = EventStore::open(&db_path).await.unwrap();
    let final_state = store.load(job_id).await.unwrap();
    store.close().await;
    assert_eq!(
        final_state.attempt(victim_attempt).unwrap().state(),
        AttemptState::Superseded,
        "killed worker's attempt must have been superseded by a surviving worker"
    );
    assert!(
        final_state.attempts().len() > blocks as usize,
        "expected a replacement attempt after killing victim"
    );

    server_task.abort();
    let _ = server_task.await;
    coordinator.close().await;
}
