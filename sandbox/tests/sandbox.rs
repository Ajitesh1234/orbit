use orbit_sandbox::{Error, Limits, Output, run};

const LIMITS: Limits = Limits {
    fuel: 500_000_000,
    memory_bytes: 16 << 20,
    output_bytes: 1 << 10,
};

fn montecarlo() -> Vec<u8> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../target/wasm32-unknown-unknown/release/orbit_montecarlo.wasm"
    );
    std::fs::read(path).expect(
        "first run: cargo build -p orbit-montecarlo --target wasm32-unknown-unknown --release",
    )
}

fn input(seed: u64, block: u64) -> Vec<u8> {
    [seed.to_le_bytes(), block.to_le_bytes()].concat()
}

fn run_wat(text: &str) -> Result<Output, Error> {
    run(&wat::parse_str(text).unwrap(), &[], LIMITS)
}

#[test]
fn wasm_matches_native_and_repeats_exactly() {
    let wasm = montecarlo();
    for (seed, block) in [(0, 0), (7, 3), (u64::MAX, u64::MAX)] {
        let first = run(&wasm, &input(seed, block), LIMITS).unwrap();
        let again = run(&wasm, &input(seed, block), LIMITS).unwrap();
        assert_eq!(first, again, "same bytes and same fuel");
        let native = orbit_montecarlo::run_block(seed, block).to_le_bytes();
        assert_eq!(first.bytes, native);
    }
}

#[test]
fn small_budget_and_bad_input_are_stopped() {
    let wasm = montecarlo();
    let tight = Limits {
        fuel: 1_000,
        ..LIMITS
    };
    let starved = run(&wasm, &input(1, 1), tight);
    assert!(matches!(starved, Err(Error::OutOfFuel)), "got {starved:?}");
    assert!(matches!(
        run(&wasm, &[1, 2], LIMITS),
        Err(Error::Trapped(_))
    ));
}

#[test]
fn hostile_modules_are_stopped() {
    let endless = r#"(module (func (export "run") (loop br 0)))"#;
    assert!(matches!(run_wat(endless), Err(Error::OutOfFuel)));
    // Code that runs while the module loads is limited too.
    let endless_start = r#"(module (func $s (loop br 0)) (start $s) (func (export "run")))"#;
    assert!(matches!(run_wat(endless_start), Err(Error::OutOfFuel)));
    let greedy = r#"(module (memory (export "memory") 1)
        (func (export "run") (drop (memory.grow (i32.const 1000)))))"#;
    assert!(matches!(run_wat(greedy), Err(Error::Trapped(_))));

    let wants_files = r#"(module (import "wasi_snapshot_preview1" "fd_write"
        (func (param i32 i32 i32 i32) (result i32))) (func (export "run")))"#;
    assert!(matches!(run_wat(wants_files), Err(Error::Rejected(_))));

    let out_of_bounds = r#"(module (import "orbit" "write_output" (func $w (param i32 i32)))
        (memory (export "memory") 1)
        (func (export "run") (call $w (i32.const -1) (i32.const 8))))"#;
    assert!(matches!(run_wat(out_of_bounds), Err(Error::Trapped(_))));

    let silent = r#"(module (func (export "run")))"#;
    assert!(matches!(run_wat(silent), Err(Error::NoOutput)));
}

#[test]
fn input_len_returns_exact_length() {
    let module = wat::parse_str(
        r#"(module
            (import "orbit" "input_len" (func $len (result i32)))
            (import "orbit" "write_output" (func $write (param i32 i32)))
            (memory (export "memory") 1)
            (func (export "run")
                (i32.store (i32.const 0) (call $len))
                (call $write (i32.const 0) (i32.const 4))))"#,
    )
    .unwrap();

    for payload in [&b""[..], &b"hello"[..], &[0u8; 257][..]] {
        let out = run(&module, payload, LIMITS).unwrap();
        assert_eq!(out.bytes, (payload.len() as u32).to_le_bytes());
    }
}
