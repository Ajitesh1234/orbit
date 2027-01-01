//! Example Orbit task: counts prime numbers in an inclusive `u64` range.

fn is_prime(n: u64) -> bool {
    if n < 2 {
        return false;
    }
    if n == 2 || n == 3 {
        return true;
    }
    if n.is_multiple_of(2) || n.is_multiple_of(3) {
        return false;
    }
    let mut d = 5u64;
    while d <= n / d {
        if n.is_multiple_of(d) || (d <= u64::MAX - 2 && n.is_multiple_of(d + 2)) {
            return false;
        }
        match d.checked_add(6) {
            Some(next) => d = next,
            None => break,
        }
    }
    true
}

/// Counts primes in `[start, end]` where input is two little-endian `u64`s (16 bytes).
/// Returns count `0` if `end < start`. Output is an 8-byte little-endian `u64`.
pub fn run_checked(input: &[u8]) -> Result<Vec<u8>, &'static str> {
    let bytes: [u8; 16] = input
        .try_into()
        .map_err(|_| "primes input must be exactly 16 bytes (start u64 LE, end u64 LE)")?;
    let start = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    let end = u64::from_le_bytes(bytes[8..].try_into().unwrap());

    if end < start {
        return Ok(0u64.to_le_bytes().to_vec());
    }

    let mut count = 0u64;
    let mut n = start;
    loop {
        if is_prime(n) {
            count += 1;
        }
        if n == end {
            break;
        }
        n += 1;
    }
    Ok(count.to_le_bytes().to_vec())
}

/// Entry point compatible with `orbit_sdk::task!`. Panics on invalid input.
pub fn task(input: &[u8]) -> Vec<u8> {
    run_checked(input).unwrap_or_else(|err| panic!("primes task failed: {err}"))
}

orbit_sdk::task!(task);
