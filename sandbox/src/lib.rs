//! Runs an untrusted WebAssembly task. It gets no files, network or clock:
//! only `orbit.input_len`, `orbit.read_input` and `orbit.write_output`, with fuel and memory caps.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use wasmtime::{Caller, Config, Engine, Extern, Linker, Module, Store, Trap};
use wasmtime::{StoreLimits, StoreLimitsBuilder, bail};

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Instruction budget.
    pub fuel: u64,
    pub memory_bytes: usize,
    pub output_bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Output {
    pub bytes: Vec<u8>,
    pub fuel_used: u64,
}

#[derive(Debug)]
pub enum Error {
    /// Bad module, or it asks for something the sandbox does not offer.
    Rejected(String),
    OutOfFuel,
    Trapped(String),
    NoOutput,
}

struct Host {
    input: Vec<u8>,
    output: Option<Vec<u8>>,
    output_cap: usize,
    limits: StoreLimits,
}

/// Returns the guest's memory and the host data.
fn guest<'a>(caller: &'a mut Caller<'_, Host>) -> wasmtime::Result<(&'a mut [u8], &'a mut Host)> {
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        bail!("module exports no memory");
    };
    Ok(memory.data_and_store_mut(caller))
}

fn rejected(e: wasmtime::Error) -> Error {
    Error::Rejected(format!("{e:#}"))
}

fn linker(engine: &Engine) -> wasmtime::Result<Linker<Host>> {
    let mut linker = Linker::new(engine);
    linker.func_wrap(
        "orbit",
        "input_len",
        |caller: Caller<'_, Host>| -> wasmtime::Result<u32> {
            Ok(u32::try_from(caller.data().input.len())?)
        },
    )?;
    linker.func_wrap(
        "orbit",
        "read_input",
        |mut caller: Caller<'_, Host>, ptr: u32, cap: u32| -> wasmtime::Result<u32> {
            let (memory, host) = guest(&mut caller)?;
            let len = host.input.len();
            let start = ptr as usize;
            match memory.get_mut(start..).and_then(|m| m.get_mut(..len)) {
                Some(dest) if len <= cap as usize => dest.copy_from_slice(&host.input),
                _ => bail!("input does not fit"),
            }
            Ok(u32::try_from(len)?)
        },
    )?;
    linker.func_wrap(
        "orbit",
        "write_output",
        |mut caller: Caller<'_, Host>, ptr: u32, len: u32| -> wasmtime::Result<()> {
            let (memory, host) = guest(&mut caller)?;
            let (start, len) = (ptr as usize, len as usize);
            if host.output.is_some() || len > host.output_cap {
                bail!("output written twice or too large");
            }
            let Some(src) = memory.get(start..).and_then(|m| m.get(..len)) else {
                bail!("output outside memory");
            };
            host.output = Some(src.to_vec());
            Ok(())
        },
    )?;
    Ok(linker)
}

/// Programs kept ready, oldest first.
const CACHED_PROGRAMS: usize = 8;
static ENGINE: OnceLock<Engine> = OnceLock::new();
static PROGRAMS: Mutex<Vec<(Vec<u8>, Module)>> = Mutex::new(Vec::new());
static COMPILED: AtomicU64 = AtomicU64::new(0);

/// How many times a program has been compiled by this process.
pub fn compiled_count() -> u64 {
    COMPILED.load(Ordering::Relaxed)
}

fn engine() -> Result<&'static Engine, Error> {
    if let Some(engine) = ENGINE.get() {
        return Ok(engine);
    }
    let mut config = Config::new();
    config.consume_fuel(true);
    config.cranelift_nan_canonicalization(true);
    config.wasm_relaxed_simd(false);
    // Threads are not compiled into this build of Wasmtime.
    let engine = Engine::new(&config).map_err(rejected)?;
    Ok(ENGINE.get_or_init(|| engine))
}

/// Compiles each program once. Only the compiled code is shared: every run
/// still gets its own fresh memory and fuel.
fn compiled(wasm: &[u8]) -> Result<(&'static Engine, Module), Error> {
    let engine = engine()?;
    let mut programs = PROGRAMS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, module)) = programs.iter().find(|(bytes, _)| bytes == wasm) {
        return Ok((engine, module.clone()));
    }
    let module = Module::from_binary(engine, wasm).map_err(rejected)?;
    COMPILED.fetch_add(1, Ordering::Relaxed);
    if programs.len() == CACHED_PROGRAMS {
        programs.remove(0);
    }
    programs.push((wasm.to_vec(), module.clone()));
    Ok((engine, module))
}

/// Validates that `wasm` compiles, imports only supported `orbit.*` functions
/// with exact signatures, and exports `memory` and `run: () -> ()`.
pub fn validate_module(wasm: &[u8]) -> Result<(), Error> {
    use wasmtime::{ExternType, ValType};

    let (_engine, module) = compiled(wasm)?;
    for import in module.imports() {
        if import.module() != "orbit" {
            return Err(Error::Rejected(format!(
                "forbidden import module '{}' (only 'orbit' is allowed)",
                import.module()
            )));
        }
        let ExternType::Func(ft) = import.ty() else {
            return Err(Error::Rejected(format!(
                "forbidden non-function import 'orbit.{}'",
                import.name()
            )));
        };
        let params: Vec<ValType> = ft.params().collect();
        let results: Vec<ValType> = ft.results().collect();
        let valid = match import.name() {
            "input_len" => params.is_empty() && matches!(results.as_slice(), [ValType::I32]),
            "read_input" => {
                matches!(params.as_slice(), [ValType::I32, ValType::I32])
                    && matches!(results.as_slice(), [ValType::I32])
            }
            "write_output" => {
                matches!(params.as_slice(), [ValType::I32, ValType::I32]) && results.is_empty()
            }
            other => {
                return Err(Error::Rejected(format!("unknown import 'orbit.{other}'")));
            }
        };
        if !valid {
            return Err(Error::Rejected(format!(
                "wrong signature for import 'orbit.{}'",
                import.name()
            )));
        }
    }

    let has_memory = matches!(module.get_export("memory"), Some(ExternType::Memory(_)));
    if !has_memory {
        return Err(Error::Rejected("module must export 'memory'".to_owned()));
    }
    let has_run = match module.get_export("run") {
        Some(ExternType::Func(ft)) => ft.params().next().is_none() && ft.results().next().is_none(),
        _ => false,
    };
    if !has_run {
        return Err(Error::Rejected(
            "module must export function 'run' with signature () -> ()".to_owned(),
        ));
    }
    Ok(())
}

/// Runs the exported `run` function of `wasm` once.
pub fn run(wasm: &[u8], input: &[u8], limits: Limits) -> Result<Output, Error> {
    let (engine, module) = compiled(wasm)?;

    let store_limits = StoreLimitsBuilder::new()
        .memory_size(limits.memory_bytes)
        .table_elements(10_000)
        .instances(1)
        .memories(1)
        .tables(1)
        .trap_on_grow_failure(true)
        .build();
    let host = Host {
        input: input.to_vec(),
        output: None,
        output_cap: limits.output_bytes,
        limits: store_limits,
    };
    let mut store = Store::new(engine, host);
    store.limiter(|h| &mut h.limits);
    store.set_fuel(limits.fuel).map_err(rejected)?;

    let failed = |e: wasmtime::Error| match e.downcast_ref::<Trap>() {
        Some(Trap::OutOfFuel) => Error::OutOfFuel,
        _ => Error::Trapped(format!("{e:#}")),
    };
    let instance = linker(engine)
        .map_err(rejected)?
        .instantiate(&mut store, &module)
        // Loading can run guest code, so a trap here is not a bad module.
        .map_err(|e| match e.downcast_ref::<Trap>() {
            Some(_) => failed(e),
            None => rejected(e),
        })?;
    let entry = instance
        .get_typed_func::<(), ()>(&mut store, "run")
        .map_err(rejected)?;
    entry.call(&mut store, ()).map_err(failed)?;

    let fuel_used = limits.fuel - store.get_fuel().map_err(rejected)?;
    let bytes = store.into_data().output.ok_or(Error::NoOutput)?;
    Ok(Output { bytes, fuel_used })
}
