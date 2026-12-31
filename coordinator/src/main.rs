use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use orbit_coordinator::{Coordinator, CoordinatorConfig};

const DEFAULT_LISTEN: &str = "127.0.0.1:7000";

struct Args {
    db: PathBuf,
    wasm: PathBuf,
    listen: SocketAddr,
    audit_percent: u8,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut db = None;
    let mut wasm = None;
    let mut listen = DEFAULT_LISTEN.to_owned();
    let mut audit_percent = 10u8;

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--db" => {
                db = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "missing value for --db".to_owned())?,
                ));
            }
            "--wasm" => {
                wasm = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "missing value for --wasm".to_owned())?,
                ));
            }
            "--listen" => {
                listen = args
                    .next()
                    .ok_or_else(|| "missing value for --listen".to_owned())?;
            }
            "--audit-percent" => {
                audit_percent = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .filter(|&p| p <= 100)
                    .ok_or_else(|| "--audit-percent needs 0 to 100".to_owned())?;
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let db = db.ok_or_else(|| "missing required argument --db".to_owned())?;
    let wasm = wasm.ok_or_else(|| "missing required argument --wasm".to_owned())?;
    let listen: SocketAddr = listen
        .parse()
        .map_err(|err| format!("invalid --listen address '{listen}': {err}"))?;

    Ok(Args {
        db,
        wasm,
        listen,
        audit_percent,
    })
}

#[tokio::main]
async fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("error: {err}");
            eprintln!(
                "usage: orbit-coordinator --db <PATH> --wasm <PATH> [--listen <ADDR>] [--audit-percent N]"
            );
            std::process::exit(2);
        }
    };

    let token = match std::env::var("ORBIT_TOKEN") {
        Ok(value) if !value.trim().is_empty() => value,
        _ => {
            eprintln!("error: ORBIT_TOKEN environment variable must be set and non-empty");
            std::process::exit(2);
        }
    };

    let wasm_bytes = match std::fs::read(&args.wasm) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!(
                "error: failed to read wasm file {}: {err}",
                args.wasm.display()
            );
            std::process::exit(1);
        }
    };

    let coordinator =
        match Coordinator::open(&args.db, wasm_bytes, token, CoordinatorConfig::default()).await {
            Ok(coordinator) => coordinator.with_audit_percent(args.audit_percent),
            Err(err) => {
                eprintln!("error: failed to start coordinator: {err}");
                std::process::exit(1);
            }
        };

    let listener = match tokio::net::TcpListener::bind(args.listen).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("error: failed to bind {}: {err}", args.listen);
            std::process::exit(1);
        }
    };

    let tick_coordinator = coordinator.clone();
    let tick_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            if let Err(err) = tick_coordinator.tick(Instant::now()).await {
                eprintln!("warning: tick failed: {err}");
            }
        }
    });

    eprintln!(
        "orbit-coordinator listening on http://{} (wasm sha256: {})",
        args.listen,
        coordinator.wasm_sha256()
    );

    if let Err(err) = axum::serve(listener, coordinator.router())
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    {
        eprintln!("error: server failed: {err}");
        std::process::exit(1);
    }

    tick_task.abort();
    coordinator.close().await;
}
