//! Example Orbit task: counts whitespace-separated words in valid UTF-8 text.

/// Counts whitespace-separated words in `input` (must be valid UTF-8).
/// Output is an 8-byte little-endian `u64`.
pub fn run_checked(input: &[u8]) -> Result<Vec<u8>, &'static str> {
    let text = std::str::from_utf8(input).map_err(|_| "wordcount input must be valid UTF-8")?;
    let count = text.split_whitespace().count() as u64;
    Ok(count.to_le_bytes().to_vec())
}

/// Entry point compatible with `orbit_sdk::task!`. Panics on invalid input.
pub fn task(input: &[u8]) -> Vec<u8> {
    run_checked(input).unwrap_or_else(|err| panic!("wordcount task failed: {err}"))
}

orbit_sdk::task!(task);
