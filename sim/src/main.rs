//! Load simulator for measuring the real Orbit coordinator over HTTP.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use orbit_montecarlo::{SAMPLES_PER_BLOCK, run_block};
use orbit_worker::http::HttpClient;
use serde::{Deserialize, Serialize};
use tempfile::tempdir;
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, watch};

const SIM_TOKEN: &str = "orbit-sim-token";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const READY_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_secs(300);
const IDLE_POLL: Duration = Duration::from_millis(25);
const ERROR_BACKOFF: Duration = Duration::from_millis(25);
const DEFAULT_SEEDS: [u64; 3] = [101, 202, 303];

#[derive(Debug, Clone)]
struct CliConfig {
    jobs: usize,
    blocks: u64,
    runs: usize,
    workers: Vec<usize>,
    audits: Vec<u8>,
    include_slow: bool,
    only_slow: bool,
    slow_workers: usize,
    slow_work: Duration,
    slow_audit: u8,
    run_timeout: Duration,
    coordinator_bin: Option<PathBuf>,
    wasm_path: Option<PathBuf>,
    out_json: Option<PathBuf>,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            jobs: 3,
            blocks: 1000,
            runs: 3,
            workers: vec![1, 10, 50, 200],
            audits: vec![10, 0],
            include_slow: true,
            only_slow: false,
            slow_workers: 200,
            slow_work: Duration::from_secs(1),
            slow_audit: 10,
            run_timeout: DEFAULT_RUN_TIMEOUT,
            coordinator_bin: None,
            wasm_path: None,
            out_json: None,
        }
    }
}

#[derive(Debug, Clone)]
struct Scenario {
    name: String,
    audit_percent: u8,
    workers: usize,
    work_duration: Duration,
    with_heartbeats: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
struct MetricsSnapshot {
    lock_wait_ns: u64,
    lock_wait_count: u64,
    lock_held_ns: u64,
    lock_held_count: u64,
    disk_in_lock_ns: u64,
    disk_in_lock_count: u64,
    disk_total_ns: u64,
    disk_total_count: u64,
    audit_ns: u64,
    audit_count: u64,
}

impl MetricsSnapshot {
    fn delta(self, before: Self) -> Self {
        Self {
            lock_wait_ns: self.lock_wait_ns.saturating_sub(before.lock_wait_ns),
            lock_wait_count: self.lock_wait_count.saturating_sub(before.lock_wait_count),
            lock_held_ns: self.lock_held_ns.saturating_sub(before.lock_held_ns),
            lock_held_count: self.lock_held_count.saturating_sub(before.lock_held_count),
            disk_in_lock_ns: self.disk_in_lock_ns.saturating_sub(before.disk_in_lock_ns),
            disk_in_lock_count: self
                .disk_in_lock_count
                .saturating_sub(before.disk_in_lock_count),
            disk_total_ns: self.disk_total_ns.saturating_sub(before.disk_total_ns),
            disk_total_count: self
                .disk_total_count
                .saturating_sub(before.disk_total_count),
            audit_ns: self.audit_ns.saturating_sub(before.audit_ns),
            audit_count: self.audit_count.saturating_sub(before.audit_count),
        }
    }
}

#[derive(Debug, Serialize)]
struct CreateJobRequest {
    seed: u64,
    blocks: u64,
}

#[derive(Debug, Deserialize)]
struct CreateJobResponse {
    job_id: u64,
}

#[derive(Debug, Deserialize)]
struct JobStatusResponse {
    status: String,
    committed_tasks: usize,
    total_tasks: usize,
    #[serde(default)]
    hits: Option<u64>,
}

#[derive(Debug, Serialize)]
struct LeaseRequest<'a> {
    worker: &'a str,
    device: &'a str,
    paused: bool,
}

#[derive(Debug, Deserialize)]
struct LeaseResponse {
    job_id: u64,
    attempt_id: u64,
    seed: u64,
    block: u64,
    heartbeat_secs: u64,
}

#[derive(Debug, Serialize)]
struct ResultRequest {
    hits: u64,
}

#[derive(Debug, Deserialize)]
struct ResultResponse {
    status: String,
}

#[derive(Default)]
struct RunRecorder {
    lease_ns: Vec<u64>,
    heartbeat_ns: Vec<u64>,
    result_ns: Vec<u64>,
    lease_errors: u64,
    heartbeat_errors: u64,
    result_errors: u64,
    other_errors: u64,
    sample_error: Option<String>,
}

impl RunRecorder {
    fn total_errors(&self) -> u64 {
        self.lease_errors + self.heartbeat_errors + self.result_errors + self.other_errors
    }

    fn note_error(&mut self, msg: String) {
        if self.sample_error.is_none() {
            self.sample_error = Some(msg);
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct RunReport {
    run_index: usize,
    succeeded: bool,
    failure_reason: Option<String>,
    jobs: usize,
    blocks_per_job: u64,
    total_tasks: u64,
    job_create_ms: f64,
    run_secs: f64,
    tasks_per_sec: Option<f64>,
    overall_p95_ms: f64,
    lease_p95_ms: f64,
    heartbeat_p95_ms: Option<f64>,
    result_p95_ms: f64,
    lease_requests: usize,
    heartbeat_requests: usize,
    result_requests: usize,
    errors: u64,
    lease_errors: u64,
    heartbeat_errors: u64,
    result_errors: u64,
    other_errors: u64,
    sample_error: Option<String>,
    metrics: MetricsSnapshot,
    lock_wait_total_s: f64,
    lock_wait_avg_ms: f64,
    lock_held_total_s: f64,
    lock_held_pct_of_run: f64,
    disk_in_lock_total_s: f64,
    disk_in_lock_pct_of_run: f64,
    disk_total_s: f64,
    disk_outside_lock_s: f64,
    audit_total_s: f64,
    audit_avg_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
struct ScenarioReport {
    name: String,
    audit_percent: u8,
    workers: usize,
    work_ms: u64,
    with_heartbeats: bool,
    failed: bool,
    median_run_index: Option<usize>,
    runs: Vec<RunReport>,
    median: Option<RunReport>,
}

#[derive(Debug, Serialize)]
struct BenchmarkOutput {
    jobs: usize,
    blocks_per_job: u64,
    runs_per_scenario: usize,
    scenarios: Vec<ScenarioReport>,
}

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child }
    }

    async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

struct PrecomputedJobs {
    seeds: Vec<u64>,
    hits_by_seed: Vec<(u64, Vec<u64>, u64)>,
}

impl PrecomputedJobs {
    fn build(job_count: usize, blocks: u64) -> Self {
        let mut seeds = Vec::with_capacity(job_count);
        let mut hits_by_seed = Vec::with_capacity(job_count);
        for i in 0..job_count {
            let seed = DEFAULT_SEEDS
                .get(i)
                .copied()
                .unwrap_or(101 + (i as u64) * 101);
            let mut block_hits = Vec::with_capacity(blocks as usize);
            let mut sum = 0u64;
            for block in 0..blocks {
                let h = run_block(seed, block);
                block_hits.push(h);
                sum = sum.checked_add(h).expect("hit sum overflow");
            }
            seeds.push(seed);
            hits_by_seed.push((seed, block_hits, sum));
        }
        Self {
            seeds,
            hits_by_seed,
        }
    }

    fn hits_for(&self, seed: u64, block: u64) -> Option<u64> {
        self.hits_by_seed
            .iter()
            .find(|(s, _, _)| *s == seed)
            .and_then(|(_, list, _)| list.get(block as usize).copied())
    }

    fn expected_sum(&self, seed: u64) -> Option<u64> {
        self.hits_by_seed
            .iter()
            .find(|(s, _, _)| *s == seed)
            .map(|(_, _, sum)| *sum)
    }
}

#[tokio::main]
async fn main() {
    if let Err(err) = run_main().await {
        eprintln!("orbit-sim error: {err}");
        std::process::exit(1);
    }
}

async fn run_main() -> Result<(), String> {
    let cfg = parse_args(std::env::args().skip(1))?;
    let coord_bin = resolve_coordinator_bin(cfg.coordinator_bin.as_deref())?;
    let wasm_path = resolve_wasm_path(cfg.wasm_path.as_deref())?;

    println!(
        "orbit-sim: coordinator={} wasm={}",
        coord_bin.display(),
        wasm_path.display()
    );
    println!(
        "Precomputing {} jobs x {} blocks ({} samples/block)...",
        cfg.jobs, cfg.blocks, SAMPLES_PER_BLOCK
    );
    let precompute_start = Instant::now();
    let precomputed = Arc::new(PrecomputedJobs::build(cfg.jobs, cfg.blocks));
    println!(
        "Precompute complete in {:.2} s",
        precompute_start.elapsed().as_secs_f64()
    );

    let scenarios = build_scenarios(&cfg);
    let mut reports = Vec::with_capacity(scenarios.len());

    for scenario in scenarios {
        println!(
            "\n=== Scenario: {} (audit={}%, workers={}, work={}ms, heartbeats={}) ===",
            scenario.name,
            scenario.audit_percent,
            scenario.workers,
            scenario.work_duration.as_millis(),
            scenario.with_heartbeats
        );

        let mut runs = Vec::with_capacity(cfg.runs);
        for run_idx in 1..=cfg.runs {
            let report = run_once(
                &cfg,
                &scenario,
                &coord_bin,
                &wasm_path,
                &precomputed,
                run_idx,
            )
            .await;
            print_run_line(&report);
            runs.push(report);
        }

        let all_ok = runs.iter().all(|r| r.succeeded);
        let (median_run_index, median) = if all_ok {
            let mut order: Vec<usize> = (0..runs.len()).collect();
            order.sort_by(|&a, &b| {
                runs[a]
                    .tasks_per_sec
                    .unwrap_or(0.0)
                    .total_cmp(&runs[b].tasks_per_sec.unwrap_or(0.0))
            });
            let mid = order[order.len() / 2];
            (Some(runs[mid].run_index), Some(runs[mid].clone()))
        } else {
            (None, None)
        };

        if let Some(m) = &median {
            println!(
                "  -> MEDIAN (run {}): {:.2} tasks/s | create={:.0}ms | run={:.2}s | p95={:.1}ms | errs={} | lock_wait={:.2}s ({}) | lock_held={:.2}s ({:.1}%) | disk_in_lock={:.2}s ({:.1}%) | disk_total={:.2}s | audit={:.2}s ({})",
                m.run_index,
                m.tasks_per_sec.unwrap_or(0.0),
                m.job_create_ms,
                m.run_secs,
                m.overall_p95_ms,
                m.errors,
                m.lock_wait_total_s,
                m.metrics.lock_wait_count,
                m.lock_held_total_s,
                m.lock_held_pct_of_run,
                m.disk_in_lock_total_s,
                m.disk_in_lock_pct_of_run,
                m.disk_total_s,
                m.audit_total_s,
                m.metrics.audit_count
            );
        } else {
            println!("  -> FAILED (at least one run did not reach SUCCEEDED on all jobs)");
        }

        reports.push(ScenarioReport {
            name: scenario.name,
            audit_percent: scenario.audit_percent,
            workers: scenario.workers,
            work_ms: scenario.work_duration.as_millis() as u64,
            with_heartbeats: scenario.with_heartbeats,
            failed: !all_ok,
            median_run_index,
            runs,
            median,
        });
    }

    print_summary_table(&reports);

    if let Some(out_path) = &cfg.out_json {
        let output = BenchmarkOutput {
            jobs: cfg.jobs,
            blocks_per_job: cfg.blocks,
            runs_per_scenario: cfg.runs,
            scenarios: reports,
        };
        let bytes = serde_json::to_vec_pretty(&output).map_err(|e| e.to_string())?;
        if let Some(parent) = out_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(out_path, bytes).map_err(|e| e.to_string())?;
        println!("\nSaved JSON results to {}", out_path.display());
    }

    Ok(())
}

async fn run_once(
    cfg: &CliConfig,
    scenario: &Scenario,
    coord_bin: &Path,
    wasm_path: &Path,
    precomputed: &Arc<PrecomputedJobs>,
    run_index: usize,
) -> RunReport {
    let total_tasks = (cfg.jobs as u64) * cfg.blocks;
    let dir = match tempdir() {
        Ok(d) => d,
        Err(err) => return failed_report(cfg, run_index, total_tasks, format!("tempdir: {err}")),
    };
    let db_path = dir.path().join("coord.db");

    let (guard, server_url) =
        match spawn_coordinator(coord_bin, &db_path, wasm_path, scenario.audit_percent).await {
            Ok(v) => v,
            Err(err) => return failed_report(cfg, run_index, total_tasks, err),
        };

    let control = match HttpClient::new(&server_url, SIM_TOKEN.to_owned(), REQUEST_TIMEOUT) {
        Ok(c) => c,
        Err(err) => {
            guard.stop().await;
            return failed_report(cfg, run_index, total_tasks, err.to_string());
        }
    };

    // Create jobs before timing starts; measure creation time separately.
    let create_start = Instant::now();
    let mut created_jobs = Vec::with_capacity(precomputed.seeds.len());
    for &seed in &precomputed.seeds {
        match control
            .post_json(
                "/jobs",
                &CreateJobRequest {
                    seed,
                    blocks: cfg.blocks,
                },
            )
            .await
        {
            Ok(resp) if resp.status == 201 => {
                match serde_json::from_slice::<CreateJobResponse>(&resp.body) {
                    Ok(body) => created_jobs.push((body.job_id, seed)),
                    Err(err) => {
                        guard.stop().await;
                        return failed_report(
                            cfg,
                            run_index,
                            total_tasks,
                            format!("parse create job response: {err}"),
                        );
                    }
                }
            }
            Ok(resp) => {
                guard.stop().await;
                return failed_report(
                    cfg,
                    run_index,
                    total_tasks,
                    format!("create job failed with HTTP {}", resp.status),
                );
            }
            Err(err) => {
                guard.stop().await;
                return failed_report(cfg, run_index, total_tasks, format!("create job: {err}"));
            }
        }
    }
    let job_create_ms = create_start.elapsed().as_secs_f64() * 1000.0;

    let metrics_before = match fetch_metrics(&control).await {
        Ok(m) => m,
        Err(err) => {
            guard.stop().await;
            return failed_report(
                cfg,
                run_index,
                total_tasks,
                format!("metrics before: {err}"),
            );
        }
    };

    let recorder = Arc::new(Mutex::new(RunRecorder::default()));
    let accepted = Arc::new(AtomicU64::new(0));
    let (stop_tx, stop_rx) = watch::channel(false);

    let run_start = Instant::now();
    let mut handles = Vec::with_capacity(scenario.workers);
    for worker_idx in 1..=scenario.workers {
        let server_url = server_url.clone();
        let worker_name = format!("sim-worker-{worker_idx}");
        let device_name = format!("sim-dev-{worker_idx}");
        let precomputed = Arc::clone(precomputed);
        let recorder = Arc::clone(&recorder);
        let accepted = Arc::clone(&accepted);
        let stop_rx = stop_rx.clone();
        let stop_tx = stop_tx.clone();
        let work_duration = scenario.work_duration;
        let with_heartbeats = scenario.with_heartbeats;

        handles.push(tokio::spawn(async move {
            worker_task(
                &server_url,
                &worker_name,
                &device_name,
                precomputed,
                recorder,
                accepted,
                total_tasks,
                work_duration,
                with_heartbeats,
                stop_rx,
                stop_tx,
            )
            .await;
        }));
    }

    let deadline = tokio::time::sleep(cfg.run_timeout);
    tokio::pin!(deadline);
    let mut wait_done = stop_rx.clone();
    let timed_out = tokio::select! {
        _ = async {
            while !*wait_done.borrow() {
                if wait_done.changed().await.is_err() {
                    break;
                }
            }
        } => false,
        _ = &mut deadline => {
            let _ = stop_tx.send(true);
            true
        }
    };

    for h in handles {
        let _ = h.await;
    }
    let run_elapsed = run_start.elapsed();

    let metrics_after = match fetch_metrics(&control).await {
        Ok(m) => m,
        Err(err) => {
            guard.stop().await;
            return failed_report(cfg, run_index, total_tasks, format!("metrics after: {err}"));
        }
    };
    let metrics = metrics_after.delta(metrics_before);

    // Verify every job reached SUCCEEDED with the exact expected hit sum.
    let mut failure_reason = if timed_out {
        Some(format!(
            "timed out after {} s ({}/{total_tasks} tasks accepted)",
            cfg.run_timeout.as_secs(),
            accepted.load(Ordering::Relaxed)
        ))
    } else {
        None
    };

    if failure_reason.is_none() {
        for (job_id, seed) in &created_jobs {
            match control.get(&format!("/jobs/{job_id}")).await {
                Ok(resp) if resp.status == 200 => {
                    match serde_json::from_slice::<JobStatusResponse>(&resp.body) {
                        Ok(status) => {
                            let expected_hits = precomputed.expected_sum(*seed);
                            if status.status != "SUCCEEDED" {
                                failure_reason = Some(format!(
                                    "job {job_id} ended in {} ({}/{})",
                                    status.status, status.committed_tasks, status.total_tasks
                                ));
                                break;
                            }
                            if status.committed_tasks as u64 != cfg.blocks {
                                failure_reason = Some(format!(
                                    "job {job_id} committed {}/{}",
                                    status.committed_tasks, cfg.blocks
                                ));
                                break;
                            }
                            if status.hits != expected_hits {
                                failure_reason = Some(format!(
                                    "job {job_id} hit mismatch: got {:?}, expected {:?}",
                                    status.hits, expected_hits
                                ));
                                break;
                            }
                        }
                        Err(err) => {
                            failure_reason = Some(format!("parse job {job_id} status: {err}"));
                            break;
                        }
                    }
                }
                Ok(resp) => {
                    failure_reason =
                        Some(format!("GET /jobs/{job_id} returned HTTP {}", resp.status));
                    break;
                }
                Err(err) => {
                    failure_reason = Some(format!("GET /jobs/{job_id} error: {err}"));
                    break;
                }
            }
        }
    }

    guard.stop().await;

    let mut rec = recorder.lock().await;
    let mut overall_ns =
        Vec::with_capacity(rec.lease_ns.len() + rec.heartbeat_ns.len() + rec.result_ns.len());
    overall_ns.extend_from_slice(&rec.lease_ns);
    overall_ns.extend_from_slice(&rec.heartbeat_ns);
    overall_ns.extend_from_slice(&rec.result_ns);

    let overall_p95_ms = p95_ms(&mut overall_ns);
    let lease_p95_ms = p95_ms(&mut rec.lease_ns);
    let heartbeat_p95_ms = if rec.heartbeat_ns.is_empty() {
        None
    } else {
        Some(p95_ms(&mut rec.heartbeat_ns))
    };
    let result_p95_ms = p95_ms(&mut rec.result_ns);

    let run_secs = run_elapsed.as_secs_f64();
    let succeeded = failure_reason.is_none();
    let tasks_per_sec = succeeded.then(|| (total_tasks as f64) / run_secs.max(1e-9));

    let lock_wait_total_s = ns_to_s(metrics.lock_wait_ns);
    let lock_wait_avg_ms = avg_ms(metrics.lock_wait_ns, metrics.lock_wait_count);
    let lock_held_total_s = ns_to_s(metrics.lock_held_ns);
    let lock_held_pct_of_run = pct(lock_held_total_s, run_secs);
    let disk_in_lock_total_s = ns_to_s(metrics.disk_in_lock_ns);
    let disk_in_lock_pct_of_run = pct(disk_in_lock_total_s, run_secs);
    let disk_total_s = ns_to_s(metrics.disk_total_ns);
    let disk_outside_lock_s = (disk_total_s - disk_in_lock_total_s).max(0.0);
    let audit_total_s = ns_to_s(metrics.audit_ns);
    let audit_avg_ms = avg_ms(metrics.audit_ns, metrics.audit_count);

    RunReport {
        run_index,
        succeeded,
        failure_reason,
        jobs: cfg.jobs,
        blocks_per_job: cfg.blocks,
        total_tasks,
        job_create_ms,
        run_secs,
        tasks_per_sec,
        overall_p95_ms,
        lease_p95_ms,
        heartbeat_p95_ms,
        result_p95_ms,
        lease_requests: rec.lease_ns.len(),
        heartbeat_requests: rec.heartbeat_ns.len(),
        result_requests: rec.result_ns.len(),
        errors: rec.total_errors(),
        lease_errors: rec.lease_errors,
        heartbeat_errors: rec.heartbeat_errors,
        result_errors: rec.result_errors,
        other_errors: rec.other_errors,
        sample_error: rec.sample_error.clone(),
        metrics,
        lock_wait_total_s,
        lock_wait_avg_ms,
        lock_held_total_s,
        lock_held_pct_of_run,
        disk_in_lock_total_s,
        disk_in_lock_pct_of_run,
        disk_total_s,
        disk_outside_lock_s,
        audit_total_s,
        audit_avg_ms,
    }
}

#[allow(clippy::too_many_arguments)]
async fn worker_task(
    server_url: &str,
    worker_name: &str,
    device_name: &str,
    precomputed: Arc<PrecomputedJobs>,
    recorder: Arc<Mutex<RunRecorder>>,
    accepted: Arc<AtomicU64>,
    total_tasks: u64,
    work_duration: Duration,
    with_heartbeats: bool,
    mut stop_rx: watch::Receiver<bool>,
    stop_tx: watch::Sender<bool>,
) {
    let client = match HttpClient::new(server_url, SIM_TOKEN.to_owned(), REQUEST_TIMEOUT) {
        Ok(c) => c,
        Err(err) => {
            let mut rec = recorder.lock().await;
            rec.other_errors += 1;
            rec.note_error(format!("client init: {err}"));
            return;
        }
    };

    let lease_req = LeaseRequest {
        worker: worker_name,
        device: device_name,
        paused: false,
    };

    loop {
        if *stop_rx.borrow() {
            break;
        }

        let t0 = Instant::now();
        let lease_res = client.post_json("/work/lease", &lease_req).await;
        let lease_ns = duration_ns_u64(t0.elapsed());

        let lease = match lease_res {
            Ok(resp) if resp.status == 204 => {
                recorder.lock().await.lease_ns.push(lease_ns);
                tokio::select! {
                    _ = tokio::time::sleep(IDLE_POLL) => {}
                    _ = stop_rx.changed() => break,
                }
                continue;
            }
            Ok(resp) if resp.status == 200 => {
                recorder.lock().await.lease_ns.push(lease_ns);
                match serde_json::from_slice::<LeaseResponse>(&resp.body) {
                    Ok(lease) => lease,
                    Err(err) => {
                        let mut rec = recorder.lock().await;
                        rec.lease_errors += 1;
                        rec.note_error(format!("parse lease: {err}"));
                        continue;
                    }
                }
            }
            Ok(resp) => {
                let mut rec = recorder.lock().await;
                rec.lease_ns.push(lease_ns);
                rec.lease_errors += 1;
                rec.note_error(format!("lease HTTP {}", resp.status));
                drop(rec);
                tokio::select! {
                    _ = tokio::time::sleep(ERROR_BACKOFF) => {}
                    _ = stop_rx.changed() => break,
                }
                continue;
            }
            Err(err) => {
                let mut rec = recorder.lock().await;
                rec.lease_ns.push(lease_ns);
                rec.lease_errors += 1;
                rec.note_error(format!("lease error: {err}"));
                drop(rec);
                tokio::select! {
                    _ = tokio::time::sleep(ERROR_BACKOFF) => {}
                    _ = stop_rx.changed() => break,
                }
                continue;
            }
        };

        let Some(hits) = precomputed.hits_for(lease.seed, lease.block) else {
            let mut rec = recorder.lock().await;
            rec.other_errors += 1;
            rec.note_error(format!(
                "missing precomputed hits for seed={} block={}",
                lease.seed, lease.block
            ));
            continue;
        };

        if !work_duration.is_zero() {
            if with_heartbeats {
                let hb_path = format!("/work/{}/{}/heartbeat", lease.job_id, lease.attempt_id);
                let hb_interval = Duration::from_secs(lease.heartbeat_secs.max(1));
                let work_done = tokio::time::sleep(work_duration);
                tokio::pin!(work_done);
                let mut first = true;
                loop {
                    if !first {
                        tokio::select! {
                            _ = &mut work_done => break,
                            _ = tokio::time::sleep(hb_interval) => {}
                            _ = stop_rx.changed() => return,
                        }
                    }
                    first = false;

                    let ht0 = Instant::now();
                    let hb_res = client.post_empty(&hb_path).await;
                    let hb_ns = duration_ns_u64(ht0.elapsed());
                    match hb_res {
                        Ok(resp) if resp.status == 200 => {
                            recorder.lock().await.heartbeat_ns.push(hb_ns);
                        }
                        Ok(resp) if resp.status == 410 => {
                            recorder.lock().await.heartbeat_ns.push(hb_ns);
                            break;
                        }
                        Ok(resp) => {
                            let mut rec = recorder.lock().await;
                            rec.heartbeat_ns.push(hb_ns);
                            rec.heartbeat_errors += 1;
                            rec.note_error(format!("heartbeat HTTP {}", resp.status));
                        }
                        Err(err) => {
                            let mut rec = recorder.lock().await;
                            rec.heartbeat_ns.push(hb_ns);
                            rec.heartbeat_errors += 1;
                            rec.note_error(format!("heartbeat error: {err}"));
                        }
                    }
                }
            } else {
                tokio::select! {
                    _ = tokio::time::sleep(work_duration) => {}
                    _ = stop_rx.changed() => break,
                }
            }
        }

        let res_path = format!("/work/{}/{}/result", lease.job_id, lease.attempt_id);
        let rt0 = Instant::now();
        let res = client.post_json(&res_path, &ResultRequest { hits }).await;
        let res_ns = duration_ns_u64(rt0.elapsed());

        match res {
            Ok(resp) if resp.status == 200 => {
                recorder.lock().await.result_ns.push(res_ns);
                let is_new = serde_json::from_slice::<ResultResponse>(&resp.body)
                    .map(|r| r.status == "accepted")
                    .unwrap_or(false);
                if is_new {
                    let count = accepted.fetch_add(1, Ordering::Relaxed) + 1;
                    if count >= total_tasks {
                        let _ = stop_tx.send(true);
                        break;
                    }
                }
            }
            Ok(resp) => {
                let mut rec = recorder.lock().await;
                rec.result_ns.push(res_ns);
                rec.result_errors += 1;
                rec.note_error(format!("result HTTP {}", resp.status));
            }
            Err(err) => {
                let mut rec = recorder.lock().await;
                rec.result_ns.push(res_ns);
                rec.result_errors += 1;
                rec.note_error(format!("result error: {err}"));
            }
        }
    }
}

async fn spawn_coordinator(
    coord_bin: &Path,
    db_path: &Path,
    wasm_path: &Path,
    audit_percent: u8,
) -> Result<(ChildGuard, String), String> {
    let mut last_err = String::new();
    for _ in 0..3 {
        let addr = pick_free_addr()?;
        let server_url = format!("http://{addr}");
        let child = Command::new(coord_bin)
            .arg("--db")
            .arg(db_path)
            .arg("--wasm")
            .arg(wasm_path)
            .arg("--listen")
            .arg(addr.to_string())
            .arg("--audit-percent")
            .arg(audit_percent.to_string())
            .env("ORBIT_TOKEN", SIM_TOKEN)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("spawn coordinator {}: {e}", coord_bin.display()))?;
        let guard = ChildGuard::new(child);

        match wait_ready(&server_url).await {
            Ok(()) => return Ok((guard, server_url)),
            Err(err) => {
                last_err = err;
                guard.stop().await;
            }
        }
    }
    Err(format!("coordinator failed to start: {last_err}"))
}

fn pick_free_addr() -> Result<std::net::SocketAddr, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| format!("bind port: {e}"))?;
    listener
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))
}

async fn wait_ready(server_url: &str) -> Result<(), String> {
    let client = HttpClient::new(server_url, SIM_TOKEN.to_owned(), Duration::from_secs(2))
        .map_err(|e| e.to_string())?;
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        if let Ok(resp) = client.get("/jobs").await
            && resp.status == 200
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {server_url}/jobs"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn fetch_metrics(client: &HttpClient) -> Result<MetricsSnapshot, String> {
    let resp = client.get("/metrics").await.map_err(|e| e.to_string())?;
    if resp.status != 200 {
        return Err(format!("GET /metrics returned HTTP {}", resp.status));
    }
    serde_json::from_slice(&resp.body).map_err(|e| format!("parse /metrics: {e}"))
}

fn build_scenarios(cfg: &CliConfig) -> Vec<Scenario> {
    let mut out = Vec::new();
    if !cfg.only_slow {
        for &audit in &cfg.audits {
            for &workers in &cfg.workers {
                out.push(Scenario {
                    name: format!("audit{audit}-w{workers}-fast"),
                    audit_percent: audit,
                    workers,
                    work_duration: Duration::ZERO,
                    with_heartbeats: false,
                });
            }
        }
    }
    if cfg.include_slow || cfg.only_slow {
        out.push(Scenario {
            name: format!(
                "audit{}-w{}-{}ms-hb",
                cfg.slow_audit,
                cfg.slow_workers,
                cfg.slow_work.as_millis()
            ),
            audit_percent: cfg.slow_audit,
            workers: cfg.slow_workers,
            work_duration: cfg.slow_work,
            with_heartbeats: true,
        });
    }
    out
}

fn failed_report(cfg: &CliConfig, run_index: usize, total_tasks: u64, reason: String) -> RunReport {
    RunReport {
        run_index,
        succeeded: false,
        failure_reason: Some(reason),
        jobs: cfg.jobs,
        blocks_per_job: cfg.blocks,
        total_tasks,
        job_create_ms: 0.0,
        run_secs: 0.0,
        tasks_per_sec: None,
        overall_p95_ms: 0.0,
        lease_p95_ms: 0.0,
        heartbeat_p95_ms: None,
        result_p95_ms: 0.0,
        lease_requests: 0,
        heartbeat_requests: 0,
        result_requests: 0,
        errors: 0,
        lease_errors: 0,
        heartbeat_errors: 0,
        result_errors: 0,
        other_errors: 0,
        sample_error: None,
        metrics: MetricsSnapshot::default(),
        lock_wait_total_s: 0.0,
        lock_wait_avg_ms: 0.0,
        lock_held_total_s: 0.0,
        lock_held_pct_of_run: 0.0,
        disk_in_lock_total_s: 0.0,
        disk_in_lock_pct_of_run: 0.0,
        disk_total_s: 0.0,
        disk_outside_lock_s: 0.0,
        audit_total_s: 0.0,
        audit_avg_ms: 0.0,
    }
}

fn print_run_line(r: &RunReport) {
    if r.succeeded {
        println!(
            "  run {}: OK   | {:7.2} tasks/s | create={:6.0}ms | run={:6.2}s | p95={:6.1}ms (lease={:.1} hb={} res={:.1}) | errs={} | lock_wait={:.2}s | lock_held={:.2}s ({:.1}%) | disk_in_lock={:.2}s ({:.1}%) | disk_tot={:.2}s | audit={:.2}s ({})",
            r.run_index,
            r.tasks_per_sec.unwrap_or(0.0),
            r.job_create_ms,
            r.run_secs,
            r.overall_p95_ms,
            r.lease_p95_ms,
            r.heartbeat_p95_ms
                .map_or("-".to_owned(), |v| format!("{v:.1}")),
            r.result_p95_ms,
            r.errors,
            r.lock_wait_total_s,
            r.lock_held_total_s,
            r.lock_held_pct_of_run,
            r.disk_in_lock_total_s,
            r.disk_in_lock_pct_of_run,
            r.disk_total_s,
            r.audit_total_s,
            r.metrics.audit_count
        );
        if let Some(sample) = &r.sample_error {
            println!("    sample error: {sample}");
        }
    } else {
        println!(
            "  run {}: FAILED | reason={} | errs={}{}",
            r.run_index,
            r.failure_reason.as_deref().unwrap_or("unknown"),
            r.errors,
            r.sample_error
                .as_deref()
                .map(|s| format!(" | sample={s}"))
                .unwrap_or_default()
        );
    }
}

fn print_summary_table(reports: &[ScenarioReport]) {
    println!("\n=== MEDIAN SUMMARY ===");
    println!(
        "{:<22} {:>9} {:>8} {:>8} {:>8} {:>6} {:>10} {:>14} {:>14} {:>9} {:>9}",
        "scenario",
        "tasks/s",
        "create_ms",
        "run_s",
        "p95_ms",
        "errs",
        "wait_s",
        "held_s(%)",
        "disk_lock(%)",
        "disk_s",
        "audit_s"
    );
    for s in reports {
        match &s.median {
            Some(m) => {
                println!(
                    "{:<22} {:>9.2} {:>8.0} {:>8.2} {:>8.1} {:>6} {:>10.2} {:>7.2}({:>5.1}%) {:>7.2}({:>5.1}%) {:>9.2} {:>9.2}",
                    s.name,
                    m.tasks_per_sec.unwrap_or(0.0),
                    m.job_create_ms,
                    m.run_secs,
                    m.overall_p95_ms,
                    m.errors,
                    m.lock_wait_total_s,
                    m.lock_held_total_s,
                    m.lock_held_pct_of_run,
                    m.disk_in_lock_total_s,
                    m.disk_in_lock_pct_of_run,
                    m.disk_total_s,
                    m.audit_total_s
                );
            }
            None => {
                println!("{:<22} {:>9}", s.name, "FAILED");
            }
        }
    }
}

fn p95_ms(samples: &mut [u64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_unstable();
    let rank = (samples.len() * 95).div_ceil(100);
    let idx = rank.saturating_sub(1).min(samples.len() - 1);
    (samples[idx] as f64) / 1_000_000.0
}

fn duration_ns_u64(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

fn ns_to_s(ns: u64) -> f64 {
    (ns as f64) / 1_000_000_000.0
}

fn avg_ms(total_ns: u64, count: u64) -> f64 {
    if count == 0 {
        0.0
    } else {
        (total_ns as f64) / (count as f64) / 1_000_000.0
    }
}

fn pct(part: f64, whole: f64) -> f64 {
    if whole <= 0.0 {
        0.0
    } else {
        (part / whole) * 100.0
    }
}

fn resolve_coordinator_bin(explicit: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = explicit {
        return if p.exists() {
            Ok(p.to_path_buf())
        } else {
            Err(format!("coordinator binary not found at {}", p.display()))
        };
    }
    let exe_name = if cfg!(windows) {
        "orbit-coordinator.exe"
    } else {
        "orbit-coordinator"
    };
    if let Ok(curr) = std::env::current_exe()
        && let Some(dir) = curr.parent()
    {
        let sibling = dir.join(exe_name);
        if sibling.exists() {
            return Ok(sibling);
        }
    }
    let rel = PathBuf::from("target/release").join(exe_name);
    if rel.exists() {
        return Ok(rel);
    }
    Err(format!(
        "could not find {exe_name}; build it first with: cargo build --release -p orbit-coordinator -p orbit-sim"
    ))
}

fn resolve_wasm_path(explicit: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = explicit {
        return if p.exists() {
            Ok(p.to_path_buf())
        } else {
            Err(format!("wasm file not found at {}", p.display()))
        };
    }
    let path = PathBuf::from("target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm");
    if path.exists() {
        return Ok(path);
    }
    Err(format!("wasm file not found at {}", path.display()))
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<CliConfig, String> {
    let mut cfg = CliConfig::default();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--jobs" => {
                cfg.jobs = next_val(&mut args, "--jobs")?
                    .parse()
                    .map_err(|e| format!("invalid --jobs: {e}"))?;
            }
            "--blocks" => {
                cfg.blocks = next_val(&mut args, "--blocks")?
                    .parse()
                    .map_err(|e| format!("invalid --blocks: {e}"))?;
            }
            "--runs" => {
                cfg.runs = next_val(&mut args, "--runs")?
                    .parse()
                    .map_err(|e| format!("invalid --runs: {e}"))?;
            }
            "--workers" => {
                let raw = next_val(&mut args, "--workers")?;
                cfg.workers = raw
                    .split(',')
                    .map(|s| s.trim().parse::<usize>())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("invalid --workers: {e}"))?;
            }
            "--audits" => {
                let raw = next_val(&mut args, "--audits")?;
                cfg.audits = raw
                    .split(',')
                    .map(|s| s.trim().parse::<u8>())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| format!("invalid --audits: {e}"))?;
            }
            "--skip-slow" => cfg.include_slow = false,
            "--only-slow" => {
                cfg.only_slow = true;
                cfg.include_slow = true;
            }
            "--slow-workers" => {
                cfg.slow_workers = next_val(&mut args, "--slow-workers")?
                    .parse()
                    .map_err(|e| format!("invalid --slow-workers: {e}"))?;
            }
            "--slow-ms" => {
                let ms: u64 = next_val(&mut args, "--slow-ms")?
                    .parse()
                    .map_err(|e| format!("invalid --slow-ms: {e}"))?;
                cfg.slow_work = Duration::from_millis(ms);
            }
            "--slow-audit" => {
                cfg.slow_audit = next_val(&mut args, "--slow-audit")?
                    .parse()
                    .map_err(|e| format!("invalid --slow-audit: {e}"))?;
            }
            "--run-timeout-secs" => {
                let secs: u64 = next_val(&mut args, "--run-timeout-secs")?
                    .parse()
                    .map_err(|e| format!("invalid --run-timeout-secs: {e}"))?;
                cfg.run_timeout = Duration::from_secs(secs);
            }
            "--coordinator-bin" => {
                cfg.coordinator_bin =
                    Some(PathBuf::from(next_val(&mut args, "--coordinator-bin")?));
            }
            "--wasm" => {
                cfg.wasm_path = Some(PathBuf::from(next_val(&mut args, "--wasm")?));
            }
            "--out" => {
                cfg.out_json = Some(PathBuf::from(next_val(&mut args, "--out")?));
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if cfg.jobs == 0 || cfg.blocks == 0 || cfg.runs == 0 {
        return Err("--jobs, --blocks, and --runs must be >= 1".to_owned());
    }
    Ok(cfg)
}

fn next_val(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for {flag}"))
}
