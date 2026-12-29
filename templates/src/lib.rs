//! Estimates pi by throwing random points at a quarter circle.
//! Whole numbers only, so every machine gets bit-identical results.

/// Fixed block size: splitting a job differently can never change the answer.
pub const SAMPLES_PER_BLOCK: u64 = 1_000_000;
const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64 scrambler.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Number of points inside the circle for one block.
pub fn run_block(job_seed: u64, block: u64) -> u64 {
    let mut s = mix(mix(job_seed.wrapping_add(GAMMA)) ^ block);
    let mut hits = 0;
    for _ in 0..SAMPLES_PER_BLOCK {
        s = s.wrapping_add(GAMMA);
        let z = mix(s);
        let (x, y) = (z >> 32, z & 0xFFFF_FFFF);
        // Inside the circle of radius 2^32 when the sum still fits in 64 bits.
        hits += u64::from((x * x).checked_add(y * y).is_some());
    }
    hits
}

#[cfg(target_arch = "wasm32")]
mod guest {
    #[link(wasm_import_module = "orbit")]
    unsafe extern "C" {
        fn read_input(ptr: *mut u8, capacity: u32) -> u32;
        fn write_output(ptr: *const u8, len: u32);
    }

    /// Input: job seed then block number (8 bytes each). Output: hits (8 bytes).
    #[unsafe(no_mangle)]
    pub extern "C" fn run() {
        let mut input = [0u8; 16];
        // SAFETY: the pointer and length describe `input`.
        let len = unsafe { read_input(input.as_mut_ptr(), 16) };
        assert_eq!(len, 16, "input must be 16 bytes");
        let (seed, block) = input.split_at(8);
        let hits = super::run_block(
            u64::from_le_bytes(seed.try_into().unwrap()),
            u64::from_le_bytes(block.try_into().unwrap()),
        );
        let out = hits.to_le_bytes();
        // SAFETY: the pointer and length describe `out`.
        unsafe { write_output(out.as_ptr(), 8) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeatable_distinct_and_close_to_pi() {
        assert_eq!(run_block(7, 3), run_block(7, 3));
        assert_ne!(run_block(7, 3), run_block(7, 4));
        assert_ne!(run_block(7, 3), run_block(8, 3));
        let hits: u64 = (0..20).map(|b| run_block(1, b)).sum();
        let pi = 4.0 * hits as f64 / (20 * SAMPLES_PER_BLOCK) as f64;
        assert!((pi - std::f64::consts::PI).abs() < 0.002, "pi = {pi}");
    }
}
