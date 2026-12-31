//! A worker takes no work while the laptop is busy, and resumes afterwards.
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateJobRequest};
use orbit_worker::{WorkerConfig, run_worker};

static OTHER_CPU: AtomicU32 = AtomicU32::new(90);

fn fake_cpu() -> f32 {
    OTHER_CPU.load(Ordering::SeqCst) as f32
}

#[tokio::test(flavor = "multi_thread")]
async fn pauses_while_busy_then_finishes_the_job() {
    let wasm = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm"
    ))
    .expect("build the wasm first (see README)");
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("l.db");
    let c = Coordinator::open(db, wasm, "t".into(), CoordinatorConfig::default())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = c.router();
    tokio::spawn(async move { axum::serve(listener, router).await });
    let job = c
        .create_job(CreateJobRequest { seed: 3, blocks: 3 })
        .await
        .unwrap();

    let mut cfg = WorkerConfig::new(url, "w".into(), "t".into());
    cfg.pause_when_busy = Some(50);
    cfg.cpu_probe = Some(fake_cpu);
    cfg.sample_every = Duration::from_millis(50);
    cfg.idle_wait = Duration::from_millis(50);
    let (stop, rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(run_worker(cfg, rx));

    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(c.get_job(job).await.unwrap().committed_tasks, 0);
    assert!(c.list_workers(Instant::now()).await[0].paused);

    OTHER_CPU.store(5, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(60);
    while c.get_job(job).await.unwrap().status != "SUCCEEDED" {
        assert!(Instant::now() < deadline, "job did not finish");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!c.list_workers(Instant::now()).await[0].paused);
    stop.send(true).unwrap();
    worker.await.unwrap().unwrap();
}
