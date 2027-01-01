use orbit_sandbox::{Limits, compiled_count, run};

const LIMITS: Limits = Limits {
    fuel: 1_000_000,
    memory_bytes: 1 << 20,
    output_bytes: 16,
};

#[test]
fn one_program_is_compiled_once_even_from_many_threads() {
    let wasm = wat::parse_str(r#"(module (func (export "run")))"#).unwrap();
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let wasm = wasm.clone();
            std::thread::spawn(move || {
                for _ in 0..5 {
                    // The module writes nothing; only compiling matters here.
                    let _ = run(&wasm, &[], LIMITS);
                }
            })
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    assert_eq!(compiled_count(), 1);
}
