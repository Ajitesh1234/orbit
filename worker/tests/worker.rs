use std::path::PathBuf;
use std::time::{Duration, Instant};

use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateJobRequest};
use orbit_montecarlo::{SAMPLES_PER_BLOCK, run_block};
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
