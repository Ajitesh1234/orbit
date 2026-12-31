use std::time::Duration;

use orbit_worker::{WorkerConfig, run_worker};
use tokio::sync::watch;

struct Args {
    server: String,
    name: String,
    pause_ms: u64,
    cheat: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut server = None;
    let mut name = None;
    let mut pause_ms = 0u64;
    let mut cheat = false;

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
    })
}

#[tokio::main]
async fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("error: {err}");
            eprintln!(
                "usage: orbit-worker --server http://IP:7000 --name NAME [--pause-ms N] [--cheat]"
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

    let mut config = WorkerConfig::new(args.server, args.name, token);
    config.pause = Duration::from_millis(args.pause_ms);
    config.cheat = args.cheat;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = shutdown_tx.send(true);
        }
    });

    if let Err(err) = run_worker(config, shutdown_rx).await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}
