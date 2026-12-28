use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use orbit_core::{AttemptId, Event, JobId, TaskId};
use orbit_storage::EventStore;
use tempfile::tempdir;

const REQUIRED_CRASH_RUNS: usize = 50;
const MAX_ATTEMPTS: usize = 200;
const TASKS_TO_RUN: u64 = 200;

enum ChildMsg {
    Ready,
    Committed(u64),
    Done,
    Eof,
}

#[test]
fn child_writer() {
    if std::env::var_os("ORBIT_CRASH_CHILD").is_none() {
        return;
    }

    let db_path = PathBuf::from(std::env::var_os("ORBIT_CRASH_DB").expect("ORBIT_CRASH_DB"));
    let job_id = JobId(
        std::env::var("ORBIT_CRASH_JOB_ID")
            .expect("ORBIT_CRASH_JOB_ID")
            .parse::<u64>()
            .expect("valid job_id"),
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async move {
        let store = EventStore::open(&db_path).await.expect("open db");
        let mut handle = store.create_job(job_id).await.expect("create job");
        let mut stdout = std::io::stdout().lock();

        writeln!(stdout, "READY").unwrap();
        stdout.flush().unwrap();

        let mut emit = |version: u64| {
            writeln!(stdout, "COMMITTED {version}").unwrap();
            stdout.flush().unwrap();
        };

        for task_num in 1..=TASKS_TO_RUN {
            handle
                .apply(Event::AddTask {
                    task_id: TaskId(task_num),
                    deps: vec![],
                })
                .await
                .expect("add task");
            emit(handle.state().version());
        }

        handle.apply(Event::JobReady).await.expect("ready");
        emit(handle.state().version());
        handle.apply(Event::JobStart).await.expect("start");
        emit(handle.state().version());

        for task_num in 1..=TASKS_TO_RUN {
            let task_id = TaskId(task_num);
            let attempt_id = AttemptId(task_num);
            handle
                .apply(Event::LeaseAttempt {
                    task_id,
                    attempt_id,
                })
                .await
                .expect("lease");
            emit(handle.state().version());
            handle
                .apply(Event::StartAttempt { attempt_id })
                .await
                .expect("start attempt");
            emit(handle.state().version());
            handle
                .apply(Event::UploadAttempt { attempt_id })
                .await
                .expect("upload");
            emit(handle.state().version());
            handle
                .apply(Event::StartVerifyingAttempt { attempt_id })
                .await
                .expect("verify");
            emit(handle.state().version());
            handle
                .apply(Event::CommitAttempt {
                    attempt_id,
                    digest: orbit_core::ResultDigest([(task_num & 0xff) as u8; 32]),
                })
                .await
                .expect("commit");
            emit(handle.state().version());
        }

        writeln!(stdout, "DONE").unwrap();
        stdout.flush().unwrap();
        drop(handle);
        store.close().await;
    });
}

fn next_rand(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed
}

#[test]
fn crash_recovery_fifty_runs() {
    let exe = std::env::current_exe().expect("current_exe");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let mut seed = 0x2026_1228_u64;
    let mut counted_runs = 0usize;
    let mut total_reported = 0u64;
    let mut total_saved = 0u64;
    let mut extra_unreported = 0u64;
    let mut attempts = 0usize;

    while counted_runs < REQUIRED_CRASH_RUNS {
        attempts += 1;
        assert!(
            attempts <= MAX_ATTEMPTS,
            "could not complete {REQUIRED_CRASH_RUNS} valid crash runs within {MAX_ATTEMPTS} attempts (completed {counted_runs})"
        );

        let dir = tempdir().unwrap();
        let db_path = dir.path().join("crash.db");
        let job_id = JobId(counted_runs as u64 + 1);

        let mut child = Command::new(&exe)
            .args(["--exact", "child_writer", "--nocapture"])
            .env("ORBIT_CRASH_CHILD", "1")
            .env("ORBIT_CRASH_DB", &db_path)
            .env("ORBIT_CRASH_JOB_ID", job_id.0.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child writer");

        let stdout = child.stdout.take().expect("child stdout");
        let (tx, rx) = mpsc::channel();
        let reader = thread::spawn(move || {
            let mut lines = BufReader::new(stdout).lines();
            while let Some(Ok(line)) = lines.next() {
                if line == "READY" {
                    let _ = tx.send(ChildMsg::Ready);
                } else if let Some(rest) = line.strip_prefix("COMMITTED ") {
                    if let Ok(version) = rest.parse::<u64>() {
                        let _ = tx.send(ChildMsg::Committed(version));
                    }
                } else if line == "DONE" {
                    let _ = tx.send(ChildMsg::Done);
                    break;
                }
            }
            let _ = tx.send(ChildMsg::Eof);
        });

        let mut saw_ready = false;
        let mut saw_done = false;
        let mut last_reported = 0u64;
        let start = Instant::now();

        while !saw_ready {
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "child did not report READY in time"
            );
            match rx.recv_timeout(Duration::from_millis(500)) {
                Ok(ChildMsg::Ready) => saw_ready = true,
                Ok(ChildMsg::Committed(v)) => last_reported = last_reported.max(v),
                Ok(ChildMsg::Done) => {
                    saw_done = true;
                    break;
                }
                Ok(ChildMsg::Eof) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }

        // Wait until at least one committed event is reported so we know the child
        // has actively started saving events.
        while last_reported == 0 && !saw_done && start.elapsed() < Duration::from_secs(15) {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(ChildMsg::Committed(v)) => last_reported = last_reported.max(v),
                Ok(ChildMsg::Done) => {
                    saw_done = true;
                    break;
                }
                Ok(ChildMsg::Eof) => break,
                _ => {}
            }
        }

        // Keep letting the child write for a random window (1..=35 ms).
        let delay_ms = (next_rand(&mut seed) % 35) + 1;
        let kill_at = Instant::now() + Duration::from_millis(delay_ms);
        while Instant::now() < kill_at && !saw_done {
            match rx.try_recv() {
                Ok(ChildMsg::Committed(v)) => last_reported = last_reported.max(v),
                Ok(ChildMsg::Done) => {
                    saw_done = true;
                    break;
                }
                Ok(ChildMsg::Eof) => break,
                _ => thread::sleep(Duration::from_millis(1)),
            }
        }

        // Prove the child was still alive and writing when killed.
        let still_running = child.try_wait().expect("try_wait").is_none();
        let _ = child.kill();
        let _ = child.wait();
        let _ = reader.join();

        while let Ok(msg) = rx.try_recv() {
            match msg {
                ChildMsg::Committed(v) => last_reported = last_reported.max(v),
                ChildMsg::Done => saw_done = true,
                _ => {}
            }
        }

        if !still_running || saw_done || last_reported == 0 {
            // Do not count runs where nothing was written or the child finished before kill.
            continue;
        }

        let reloaded_version = rt.block_on(async {
            let store = EventStore::open(&db_path)
                .await
                .expect("reopen after crash");
            let state = store.load(job_id).await.expect("replay after crash");
            let version = state.version();
            store.close().await;
            version
        });

        assert!(
            reloaded_version >= last_reported,
            "run {counted_runs}: reported version {last_reported}, but reloaded only {reloaded_version}"
        );
        assert!(
            reloaded_version >= 1,
            "run {counted_runs}: expected at least 1 saved event"
        );

        counted_runs += 1;
        total_reported += last_reported;
        total_saved += reloaded_version;
        extra_unreported += reloaded_version - last_reported;
    }

    assert_eq!(counted_runs, REQUIRED_CRASH_RUNS);
    assert!(total_saved >= REQUIRED_CRASH_RUNS as u64);
    println!(
        "crash recovery: runs={counted_runs}, attempts={attempts}, total_reported={total_reported}, total_saved={total_saved}, extra_unreported={extra_unreported}"
    );
}
