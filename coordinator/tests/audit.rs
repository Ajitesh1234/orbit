//! A worker that sends a false result is caught, rejected and blocked.
use std::time::Instant;

use orbit_coordinator::{Coordinator, CoordinatorConfig, CreateJobRequest, LeaseResponse};
use orbit_core::{AttemptId, JobId};
use orbit_montecarlo::run_block;

async fn start(audit_percent: u8) -> (tempfile::TempDir, Coordinator, u64) {
    let wasm = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm"
    ))
    .expect("build the wasm first (see README)");
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a.db");
    let c = Coordinator::open(db, wasm, "t".into(), CoordinatorConfig::default())
        .await
        .unwrap()
        .with_audit_percent(audit_percent);
    let job = c
        .create_job(CreateJobRequest { seed: 7, blocks: 3 })
        .await
        .unwrap();
    (dir, c, job.0)
}

async fn lease(c: &Coordinator, name: &str) -> Option<LeaseResponse> {
    c.lease_work(name, Instant::now()).await.unwrap()
}

async fn send(c: &Coordinator, l: &LeaseResponse, hits: u64) -> bool {
    c.submit_result(
        JobId(l.job_id),
        AttemptId(l.attempt_id),
        hits,
        Instant::now(),
    )
    .await
    .is_ok()
}

#[tokio::test]
async fn liar_is_rejected_blocked_and_the_answer_stays_right() {
    let (_dir, c, job) = start(100).await;
    let first = lease(&c, "liar").await.unwrap();
    let second = lease(&c, "liar").await.unwrap();

    assert!(!send(&c, &first, run_block(7, first.block) + 1).await);
    assert!(
        lease(&c, "liar").await.is_none(),
        "blocked worker gets no work"
    );
    // Its other block is taken back, even if that answer would be true.
    assert!(!send(&c, &second, run_block(7, second.block)).await);
    let workers = c.list_workers(Instant::now()).await;
    assert!(workers[0].blocked);

    while let Some(l) = lease(&c, "honest").await {
        assert!(send(&c, &l, run_block(7, l.block)).await);
    }
    let status = c.get_job(JobId(job)).await.unwrap();
    assert_eq!(status.status, "SUCCEEDED");
    assert_eq!(status.hits, Some((0..3).map(|b| run_block(7, b)).sum()));
}

#[tokio::test]
async fn with_checking_off_a_false_result_gets_in() {
    let (_dir, c, _) = start(0).await;
    let l = lease(&c, "liar").await.unwrap();
    assert!(send(&c, &l, run_block(7, l.block) + 1).await);
}
