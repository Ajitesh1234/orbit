use orbit_sandbox::{Error, Limits, run};

const BUILD_CMD: &str = "cargo build --release --target wasm32-unknown-unknown -p orbit-example-grayscale -p orbit-example-primes -p orbit-example-wordcount";

const LIMITS: Limits = Limits {
    fuel: 500_000_000,
    memory_bytes: 16 << 20,
    output_bytes: 1 << 20,
};

fn load_example_wasm(file: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-unknown-unknown/release")
        .join(file);
    std::fs::read(&path).unwrap_or_else(|err| {
        panic!(
            "missing {} ({err}). first run:\n  {BUILD_CMD}",
            path.display()
        )
    })
}

fn primes_input(start: u64, end: u64) -> Vec<u8> {
    [start.to_le_bytes(), end.to_le_bytes()].concat()
}

#[test]
fn grayscale_matches_native_and_rejects_bad_input() {
    let wasm = load_example_wasm("orbit_example_grayscale.wasm");

    let mut tile = b"P6\n# sample comment\n2 2\n255\n".to_vec();
    tile.extend_from_slice(&[
        255, 0, 0, // red -> 76
        0, 255, 0, // green -> 149
        0, 0, 255, // blue -> 29
        255, 255, 255, // white -> 255
    ]);

    let native = orbit_example_grayscale::run_checked(&tile).unwrap();
    let expected = b"P5\n2 2\n255\n\x4c\x95\x1d\xff";
    assert_eq!(native, expected);

    let sandbox_out = run(&wasm, &tile, LIMITS).unwrap();
    assert_eq!(sandbox_out.bytes, native);

    // Invalid PPM headers, lengths, and overflowing dimensions must fail.
    let bad_inputs: &[&[u8]] = &[
        b"",
        b"P3\n1 1\n255\n\x00\x00\x00",
        b"P6\n1\n",
        b"P6\n0 1\n255\n",
        b"P6\n1 1\n254\n\x00\x00\x00",
        b"P6\n1 1\n255",
        b"P6\n1 1\n255\n\x00\x00",
        b"P6\n1 1\n255\n\x00\x00\x00\x00",
        b"P6\n65536 65536\n255\n",
        b"P6\n4294967296 4294967296\n255\n",
        b"P6\n99999999999999999999999 1\n255\n",
    ];
    for bad in bad_inputs {
        assert!(
            orbit_example_grayscale::run_checked(bad).is_err(),
            "native grayscale must reject {bad:?}"
        );
        assert!(
            matches!(run(&wasm, bad, LIMITS), Err(Error::Trapped(_))),
            "sandbox grayscale must trap on {bad:?}"
        );
    }
}

#[test]
fn primes_matches_native_and_handles_edge_cases() {
    let wasm = load_example_wasm("orbit_example_primes.wasm");

    let cases = [
        (0, 30, 10u64),
        (2, 2, 1),
        (100, 200, 21),
        // end < start must return count 0.
        (100, 50, 0),
        (1, 0, 0),
    ];
    for (start, end, expected_count) in cases {
        let input = primes_input(start, end);
        let native = orbit_example_primes::run_checked(&input).unwrap();
        assert_eq!(native, expected_count.to_le_bytes());

        let sandbox_out = run(&wasm, &input, LIMITS).unwrap();
        assert_eq!(sandbox_out.bytes, native);
    }

    // Wrong-length inputs must fail both natively and in the sandbox.
    for bad in [&[][..], &[0u8; 8], &[0u8; 15], &[0u8; 17]] {
        assert!(
            orbit_example_primes::run_checked(bad).is_err(),
            "native primes must reject len {}",
            bad.len()
        );
        assert!(
            matches!(run(&wasm, bad, LIMITS), Err(Error::Trapped(_))),
            "sandbox primes must trap on len {}",
            bad.len()
        );
    }
}

#[test]
fn wordcount_matches_native_and_rejects_non_utf8() {
    let wasm = load_example_wasm("orbit_example_wordcount.wasm");

    let cases = [
        ("", 0u64),
        ("   \t\n\r  ", 0),
        ("hello orbit\n\tworld  2027", 4),
        ("caf\u{e9}   na\u{ef}ve\nOrbit", 3),
    ];
    for (text, expected_count) in cases {
        let input = text.as_bytes();
        let native = orbit_example_wordcount::run_checked(input).unwrap();
        assert_eq!(native, expected_count.to_le_bytes());

        let sandbox_out = run(&wasm, input, LIMITS).unwrap();
        assert_eq!(sandbox_out.bytes, native);
    }

    // Non-UTF-8 inputs must fail both natively and in the sandbox.
    for bad in [&[0xffu8, 0xfe][..], b"hello \x80 world"] {
        assert!(
            orbit_example_wordcount::run_checked(bad).is_err(),
            "native wordcount must reject {bad:?}"
        );
        assert!(
            matches!(run(&wasm, bad, LIMITS), Err(Error::Trapped(_))),
            "sandbox wordcount must trap on {bad:?}"
        );
    }
}
