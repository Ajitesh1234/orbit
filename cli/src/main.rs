//! Submit your own tasks to Orbit and collect the results.

use std::collections::HashMap;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use orbit_worker::http::{HttpClient, HttpResponse};
use serde_json::{Value, json};

const USAGE: &str =
    "orbit-cli submit --module X.wasm --inputs DIR [--memory-mb N] [--output-bytes N] [--fuel N]
orbit-cli status --job N
orbit-cli results --job N --out DIR
orbit-cli run-local --module X.wasm --input FILE --out FILE
orbit-cli make-image --out FILE
orbit-cli split-image --input FILE --parts N --out DIR
orbit-cli join-image --inputs DIR --out FILE
Server commands also take --server URL and need ORBIT_TOKEN.";

type Res<T> = Result<T, Box<dyn Error>>;
type Options = HashMap<String, String>;

fn need<'a>(o: &'a Options, name: &str) -> Res<&'a str> {
    Ok(o.get(name).ok_or(format!("missing --{name}"))?)
}

fn number(o: &Options, name: &str, default: u64) -> Res<u64> {
    Ok(o.get(name).map_or(Ok(default), |v| v.parse())?)
}

/// Files of a folder, in name order, so task N is always the N-th file.
fn read_dir(dir: &str) -> Res<Vec<Vec<u8>>> {
    let mut paths: Vec<_> = fs::read_dir(dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<_, _>>()?;
    paths.retain(|p| p.is_file());
    paths.sort();
    paths.into_iter().map(|p| Ok(fs::read(p)?)).collect()
}

fn ok(response: HttpResponse) -> Res<Vec<u8>> {
    if (200..300).contains(&response.status) {
        return Ok(response.body);
    }
    let text = String::from_utf8_lossy(&response.body);
    Err(format!("server returned {}: {text}", response.status).into())
}

fn client(o: &Options) -> Res<HttpClient> {
    let server = o
        .get("server")
        .map_or("http://127.0.0.1:7000", String::as_str);
    let token = std::env::var("ORBIT_TOKEN").map_err(|_| "set ORBIT_TOKEN first")?;
    Ok(HttpClient::new(server, token, Duration::from_secs(300))?)
}

/// Splits a binary 8-bit PPM (P6) into width, height and pixels.
fn parse_ppm(bytes: &[u8]) -> Res<(usize, usize, &[u8])> {
    let mut lines = bytes.splitn(4, |&b| b == b'\n');
    let mut next = || -> Res<&str> { Ok(std::str::from_utf8(lines.next().ok_or("bad PPM")?)?) };
    if next()? != "P6" {
        return Err("expected a P6 image".into());
    }
    let (w, h) = next()?.split_once(' ').ok_or("bad PPM size")?;
    let (w, h): (usize, usize) = (w.parse()?, h.parse()?);
    if next()? != "255" {
        return Err("expected 8-bit colour".into());
    }
    let pixels = lines.next().ok_or("no pixels")?;
    if Some(pixels.len()) != w.checked_mul(h).and_then(|n| n.checked_mul(3)) {
        return Err("image size does not match its header".into());
    }
    Ok((w, h, pixels))
}

fn image(kind: &str, w: usize, h: usize, pixels: &[u8]) -> Vec<u8> {
    let mut out = format!("{kind}\n{w} {h}\n255\n").into_bytes();
    out.extend_from_slice(pixels);
    out
}

/// Joins grey (P5) strips of equal width, top to bottom.
fn join(strips: &[Vec<u8>]) -> Res<Vec<u8>> {
    let (mut width, mut height, mut pixels) = (0, 0, Vec::new());
    for strip in strips {
        let mut lines = strip.splitn(4, |&b| b == b'\n');
        let _kind = lines.next();
        let size = std::str::from_utf8(lines.next().ok_or("bad strip")?)?;
        let (w, h) = size.split_once(' ').ok_or("bad strip size")?;
        width = w.parse::<usize>()?;
        height += h.parse::<usize>()?;
        pixels.extend_from_slice(lines.nth(1).ok_or("strip has no pixels")?);
    }
    Ok(image("P5", width, height, &pixels))
}

async fn run(command: &str, o: &Options) -> Res<()> {
    match command {
        "submit" => {
            let client = client(o)?;
            let module = fs::read(need(o, "module")?)?;
            let body = ok(client
                .post_bytes_with_device("/modules", &module, "cli")
                .await?)?;
            let hash = serde_json::from_slice::<Value>(&body)?["sha256"].clone();
            let inputs: Vec<String> = read_dir(need(o, "inputs")?)?
                .iter()
                .map(|bytes| STANDARD.encode(bytes))
                .collect();
            let job = json!({
                "module": hash,
                "inputs": inputs,
                "fuel": number(o, "fuel", 1_000_000_000)?,
                "output_bytes": number(o, "output-bytes", 1 << 20)?,
                "memory_bytes": number(o, "memory-mb", 64)? << 20,
            });
            let body = ok(client.post_json("/jobs", &job).await?)?;
            println!("{}", String::from_utf8_lossy(&body));
        }
        "status" => {
            let path = format!("/jobs/{}", number(o, "job", 0)?);
            println!(
                "{}",
                String::from_utf8_lossy(&ok(client(o)?.get(&path).await?)?)
            );
        }
        "results" => {
            let (client, job) = (client(o)?, number(o, "job", 0)?);
            let status: Value =
                serde_json::from_slice(&ok(client.get(&format!("/jobs/{job}")).await?)?)?;
            if status["status"] != "SUCCEEDED" {
                return Err(format!("job is {}", status["status"]).into());
            }
            let out = Path::new(need(o, "out")?);
            fs::create_dir_all(out)?;
            let total = status["total_tasks"].as_u64().ok_or("no task count")?;
            for task in 1..=total {
                let path = format!("/jobs/{job}/results/{task}");
                let bytes = ok(client.get(&path).await?)?;
                fs::write(out.join(format!("task-{task:04}.out")), bytes)?;
            }
            println!("saved {total} results");
        }
        "run-local" => {
            let limits = orbit_sandbox::Limits {
                fuel: 5_000_000_000,
                memory_bytes: 256 << 20,
                output_bytes: 16 << 20,
            };
            let input = fs::read(need(o, "input")?)?;
            let output = orbit_sandbox::run(&fs::read(need(o, "module")?)?, &input, limits)
                .map_err(|e| format!("task failed: {e:?}"))?;
            fs::write(need(o, "out")?, output.bytes)?;
        }
        "make-image" => {
            let pixels: Vec<u8> = (0..1024 * 1024 * 3).map(|i| (i * 31 % 251) as u8).collect();
            fs::write(need(o, "out")?, image("P6", 1024, 1024, &pixels))?;
        }
        "split-image" => {
            let bytes = fs::read(need(o, "input")?)?;
            let (w, h, pixels) = parse_ppm(&bytes)?;
            let rows = h.div_ceil((number(o, "parts", 16)?.max(1)) as usize);
            let out = Path::new(need(o, "out")?);
            fs::create_dir_all(out)?;
            for (i, strip) in pixels.chunks(rows * w * 3).enumerate() {
                let file = out.join(format!("strip-{i:04}.ppm"));
                fs::write(file, image("P6", w, strip.len() / (w * 3), strip))?;
            }
        }
        "join-image" => fs::write(need(o, "out")?, join(&read_dir(need(o, "inputs")?)?)?)?,
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    let mut options = Options::new();
    while let Some(flag) = args.next() {
        let (Some(name), Some(value)) = (flag.strip_prefix("--"), args.next()) else {
            eprintln!("{USAGE}");
            std::process::exit(2);
        };
        options.insert(name.to_owned(), value);
    }
    if let Err(err) = run(&command, &options).await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
