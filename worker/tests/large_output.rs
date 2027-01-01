//! A default worker can run a task whose output is far larger than 1 KB.
use std::time::{Duration, Instant};

use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateGenericJobRequest};
use orbit_worker::{WorkerConfig, run_worker};

const BIG: &str = r#"(module
    (import "orbit" "write_output" (func $w (param i32 i32)))
    (memory (export "memory") 3)
    (func (export "run") (call $w (i32.const 0) (i32.const 150000))))"#;

#[tokio::test(flavor = "multi_thread")]
async fn default_worker_returns_150_kilobytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("b.db");
    let c = Coordinator::open(db, vec![], "t".into(), CoordinatorConfig::default())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = c.router();
    tokio::spawn(async move { axum::serve(listener, router).await });
    let module = c
        .upload_module(&wat::parse_str(BIG).unwrap())
        .await
        .unwrap();
    let job = c
        .create_generic_job(CreateGenericJobRequest {
            module: module.sha256,
            inputs: vec![String::new()],
            fuel: 1_000_000_000,
            output_bytes: 200_000,
            memory_bytes: None,
        })
        .await
        .unwrap();
    // The old pi route must not accept answers for a custom task.
    let lease = c
        .lease_work("intruder", Instant::now())
        .await
        .unwrap()
        .unwrap();
    let forged = c
        .submit_result(
            job,
            orbit_core::AttemptId(lease.attempt_id),
            1,
            Instant::now(),
        )
        .await;
    assert!(forged.is_err(), "pi route accepted a custom task");
    c.abandon_attempt(job, orbit_core::AttemptId(lease.attempt_id))
        .await
        .unwrap();

    let (stop, rx) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(run_worker(
        WorkerConfig::new(url, "w".into(), "t".into()),
        rx,
    ));
    let end = Instant::now() + Duration::from_secs(60);
    loop {
        let status = c.get_job(job).await.unwrap().status;
        if status == "SUCCEEDED" {
            break;
        }
        assert!(
            status == "RUNNING" && Instant::now() < end,
            "job is {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    worker.await.unwrap().unwrap();
}
