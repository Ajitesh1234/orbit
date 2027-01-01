use std::time::Duration;

use orbit_worker::{WorkerConfig, run_worker};
use tokio::sync::watch;

fn percent(flag: &str, value: Option<String>) -> Result<u8, String> {
    value
        .and_then(|v| v.parse().ok())
        .filter(|p| (1..=100).contains(p))
        .ok_or_else(|| format!("{flag} needs a number from 1 to 100"))
}

struct Args {
    server: String,
    name: String,
    pause_ms: u64,
    cheat: bool,
    threads: u8,
    max_memory_mb: usize,
    max_cpu: u8,
    pause_when_busy: Option<u8>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut server = None;
    let mut name = None;
    let mut pause_ms = 0u64;
    let mut cheat = false;
    let mut max_cpu = 100;
    let mut threads = 1;
    let mut max_memory_mb = 128;
    let mut pause_when_busy = None;

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--server" => {
                server = Some(
                    args.next()
                        .ok_or_else(|| "missing value for --server".to_owned())?,
                );
            }
            "--name" => {
                name = Some(
                    args.next()
                        .ok_or_else(|| "missing value for --name".to_owned())?,
                );
            }
            "--pause-ms" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "missing value for --pause-ms".to_owned())?;
                pause_ms = raw
                    .parse::<u64>()
                    .map_err(|err| format!("invalid --pause-ms '{raw}': {err}"))?;
            }
            "--cheat" => cheat = true,
            "--max-memory-mb" => {
                max_memory_mb = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .filter(|m| (16..=512).contains(m))
                    .ok_or("--max-memory-mb needs 16 to 512")?;
            }
            "--threads" => threads = percent("--threads", args.next())?,
            "--max-cpu" => max_cpu = percent("--max-cpu", args.next())?,
            "--pause-when-busy" => {
                pause_when_busy = Some(percent("--pause-when-busy", args.next())?);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let server = server.ok_or_else(|| "missing required argument --server".to_owned())?;
    let name = name.ok_or_else(|| "missing required argument --name".to_owned())?;
    Ok(Args {
        server,
        name,
        pause_ms,
        cheat,
        threads,
        max_memory_mb,
        max_cpu,
        pause_when_busy,
    })
}

#[tokio::main]
async fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("error: {err}");
            eprintln!(
                "usage: orbit-worker --server http://IP:7000 --name NAME [--pause-ms N] [--cheat] [--max-memory-mb 16-512] [--threads 1-100] [--max-cpu 1-100] [--pause-when-busy 1-100]"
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

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = shutdown_tx.send(true);
        }
    });

    // Each thread is its own lane (NAME-1, NAME-2, ...), sharing `args.name` as device.
    let mut lanes = tokio::task::JoinSet::new();
    for lane in 1..=args.threads {
        let name = match args.threads {
            1 => args.name.clone(),
            _ => format!("{}-{lane}", args.name),
        };
        let mut config = WorkerConfig::new(args.server.clone(), name, token.clone());
        config.device = args.name.clone();
        config.pause = Duration::from_millis(args.pause_ms);
        config.cheat = args.cheat;
        config.max_cpu = args.max_cpu;
        config.limits.memory_bytes = args.max_memory_mb << 20;
        config.pause_when_busy = args.pause_when_busy;
        let shutdown = shutdown_rx.clone();
        lanes.spawn(async move {
            run_worker(config, shutdown)
                .await
                .map_err(|e| e.to_string())
        });
    }
    while let Some(done) = lanes.join_next().await {
        if let Err(err) = done.map_err(|e| e.to_string()).and_then(|r| r) {
            eprintln!("error: {err}");
            std::process::exit(1);
        }
    }
}
