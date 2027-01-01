use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateGenericJobRequest};
use orbit_core::{JobId, TaskId};
use orbit_worker::{WorkerConfig, run_worker};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::watch;

const TOKEN: &str = "worker-custom-token";

fn montecarlo_wasm() -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm");
    std::fs::read(&path).expect("build orbit-montecarlo wasm first (see README)")
}

fn example_wasm(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|err| {
        panic!(
            "missing {} ({err}). build examples first (see README)",
            path.display()
        )
    })
}

fn endless_loop_wasm() -> Vec<u8> {
    wat::parse_str(
        r#"(module
            (memory (export "memory") 1)
            (func (export "run") (loop br 0)))"#,
    )
    .unwrap()
}

fn memory_hog_wasm() -> Vec<u8> {
    wat::parse_str(
        r#"(module
            (memory (export "memory") 1)
            (func (export "run") (drop (memory.grow (i32.const 1000)))))"#,
    )
    .unwrap()
}

#[tokio::test]
async fn full_generic_job_and_restart_mid_job() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("generic_restart.db");
    let coord1 = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();

    let wc_wasm = example_wasm("orbit_example_wordcount.wasm");
    let gray_wasm = example_wasm("orbit_example_grayscale.wasm");
    let wc_hash = coord1.upload_module(&wc_wasm).await.unwrap().sha256;
    let gray_hash = coord1.upload_module(&gray_wasm).await.unwrap().sha256;

    let texts = [
        b"one two three".to_vec(),
        b"orbit  shares\nidle\tlaptops".to_vec(),
        b"".to_vec(),
        b"alpha beta gamma delta epsilon".to_vec(),
    ];
    let wc_job = coord1
        .create_generic_job(CreateGenericJobRequest {
            module: wc_hash,
            inputs: texts.iter().map(|b| BASE64.encode(b)).collect(),
            fuel: 100_000_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    let mut tile = b"P6\n2 1\n255\n".to_vec();
    tile.extend_from_slice(&[255, 0, 0, 0, 255, 0]);
    let gray_job = coord1
        .create_generic_job(CreateGenericJobRequest {
            module: gray_hash,
            inputs: vec![BASE64.encode(&tile)],
            fuel: 100_000_000,
            output_bytes: 1024,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    // Run one server until at least 1 task commits, then restart mid-job.
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = listener1.local_addr().unwrap();
    let router1 = coord1.router();
    let server1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, router1).await;
    });

    let (stop1_tx, stop1_rx) = watch::channel(false);
    let mut w1 = WorkerConfig::new(format!("http://{addr1}"), "w1".to_owned(), TOKEN.to_owned());
    w1.idle_wait = Duration::from_millis(50);
    let w1_task = tokio::spawn(async move { run_worker(w1, stop1_rx).await });

    let mid_deadline = Instant::now() + Duration::from_secs(20);
    while coord1.get_job(wc_job).await.unwrap().committed_tasks < 1 {
        assert!(Instant::now() < mid_deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = stop1_tx.send(true);
    let _ = w1_task.await;
    server1.abort();
    let _ = server1.await;
    coord1.close().await;

    // Restart coordinator on same DB and finish both jobs with 2 workers.
    let coord2 = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let router2 = coord2.router();
    let server2 = tokio::spawn(async move {
        let _ = axum::serve(listener2, router2).await;
    });

    let (stop2_tx, stop2_rx) = watch::channel(false);
    let mut workers = Vec::new();
    for i in 1..=2 {
        let mut cfg = WorkerConfig::new(
            format!("http://{addr2}"),
            format!("w-after-{i}"),
            TOKEN.to_owned(),
        );
        cfg.idle_wait = Duration::from_millis(50);
        let rx = stop2_rx.clone();
        workers.push(tokio::spawn(async move { run_worker(cfg, rx).await }));
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        coord2.tick(Instant::now()).await.unwrap();
        let s1 = coord2.get_job(wc_job).await.unwrap();
        let s2 = coord2.get_job(gray_job).await.unwrap();
        if s1.status == "SUCCEEDED" && s2.status == "SUCCEEDED" {
            break;
        }
        assert!(Instant::now() < deadline, "timed out: {s1:?} {s2:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = stop2_tx.send(true);
    for w in workers {
        w.await.unwrap().unwrap();
    }

    for (idx, text) in texts.iter().enumerate() {
        let expected = orbit_example_wordcount::run_checked(text).unwrap();
        let actual = coord2
            .get_task_result(wc_job, TaskId(idx as u64 + 1))
            .await
            .unwrap()
            .expect("committed output");
        assert_eq!(actual, expected);
    }

    let expected_gray = orbit_example_grayscale::run_checked(&tile).unwrap();
    let actual_gray = coord2
        .get_task_result(gray_job, TaskId(1))
        .await
        .unwrap()
        .expect("committed gray output");
    assert_eq!(actual_gray, expected_gray);

    server2.abort();
    let _ = server2.await;
    coord2.close().await;
}

#[tokio::test]
async fn endless_loop_and_memory_hog_fail_without_harming_worker() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("hostile_runs.db");
    let coord = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap();

    let loop_hash = coord
        .upload_module(&endless_loop_wasm())
        .await
        .unwrap()
        .sha256;
    let hog_hash = coord
        .upload_module(&memory_hog_wasm())
        .await
        .unwrap()
        .sha256;
    let wc_hash = coord
        .upload_module(&example_wasm("orbit_example_wordcount.wasm"))
        .await
        .unwrap()
        .sha256;

    let loop_job = coord
        .create_generic_job(CreateGenericJobRequest {
            module: loop_hash,
            inputs: vec![BASE64.encode(b"")],
            fuel: 50_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();
    let hog_job = coord
        .create_generic_job(CreateGenericJobRequest {
            module: hog_hash,
            inputs: vec![BASE64.encode(b"")],
            fuel: 500_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();
    let good_job = coord
        .create_generic_job(CreateGenericJobRequest {
            module: wc_hash,
            inputs: vec![BASE64.encode(b"worker survived")],
            fuel: 100_000_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = coord.router();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // Single worker must fail both hostile jobs (10 failures each) and then succeed on good_job.
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut cfg = WorkerConfig::new(
        format!("http://{addr}"),
        "solo".to_owned(),
        TOKEN.to_owned(),
    );
    cfg.idle_wait = Duration::from_millis(20);
    cfg.failure_wait = Duration::from_millis(10);
    let worker = tokio::spawn(async move { run_worker(cfg, stop_rx).await });

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        coord.tick(Instant::now()).await.unwrap();
        let s1 = coord.get_job(loop_job).await.unwrap();
        let s2 = coord.get_job(hog_job).await.unwrap();
        let s3 = coord.get_job(good_job).await.unwrap();
        if s1.status == "FAILED" && s2.status == "FAILED" && s3.status == "SUCCEEDED" {
            break;
        }
        assert!(Instant::now() < deadline, "timed out: {s1:?} {s2:?} {s3:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = stop_tx.send(true);
    worker.await.unwrap().unwrap();

    let out = coord
        .get_task_result(good_job, TaskId(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out, 2u64.to_le_bytes());

    let _ = JobId(good_job.0);
    server.abort();
    let _ = server.await;
    coord.close().await;
}

#[tokio::test]
async fn wrong_generic_output_caught_by_spot_check() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("generic_audit.db");
    let coord = Coordinator::open(
        &db_path,
        montecarlo_wasm(),
        TOKEN.to_owned(),
        CoordinatorConfig::default(),
    )
    .await
    .unwrap()
    .with_audit_percent(100);

    let wc_hash = coord
        .upload_module(&example_wasm("orbit_example_wordcount.wasm"))
        .await
        .unwrap()
        .sha256;
    let text = b"exact byte verification test";
    let job_id = coord
        .create_generic_job(CreateGenericJobRequest {
            module: wc_hash,
            inputs: vec![BASE64.encode(text)],
            fuel: 100_000_000,
            output_bytes: 64,
            memory_bytes: Some(16 << 20),
        })
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = coord.router();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut liar = WorkerConfig::new(
        format!("http://{addr}"),
        "liar".to_owned(),
        TOKEN.to_owned(),
    );
    liar.cheat = true;
    liar.idle_wait = Duration::from_millis(50);
    let liar_task = tokio::spawn(async move { run_worker(liar, stop_rx.clone()).await });

    // Wait until liar is caught and blocked.
    let block_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if coord
            .list_workers(Instant::now())
            .await
            .iter()
            .any(|w| w.device == "liar" && w.blocked)
        {
            break;
        }
        assert!(Instant::now() < block_deadline, "liar was not blocked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Honest worker finishes with exact bytes.
    let mut honest = WorkerConfig::new(
        format!("http://{addr}"),
        "honest".to_owned(),
        TOKEN.to_owned(),
    );
    honest.idle_wait = Duration::from_millis(50);
    let honest_rx = stop_tx.subscribe();
    let honest_task = tokio::spawn(async move { run_worker(honest, honest_rx).await });

    let done_deadline = Instant::now() + Duration::from_secs(15);
    while coord.get_job(job_id).await.unwrap().status != "SUCCEEDED" {
        assert!(Instant::now() < done_deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = stop_tx.send(true);
    liar_task.await.unwrap().unwrap();
    honest_task.await.unwrap().unwrap();

    let expected = orbit_example_wordcount::run_checked(text).unwrap();
    let actual = coord
        .get_task_result(job_id, TaskId(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual, expected);

    server.abort();
    let _ = server.await;
    coord.close().await;
}
