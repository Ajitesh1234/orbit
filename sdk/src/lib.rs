//! Minimal SDK for writing Orbit WebAssembly tasks.
//!
//! A task crate defines `fn my_task(input: &[u8]) -> Vec<u8>` and calls
//! `orbit_sdk::task!(my_task);`. Tasks have no access to files, network, clock,
//! or randomness — only `orbit.input_len`, `orbit.read_input`, and
//! `orbit.write_output`.

#[cfg(target_arch = "wasm32")]
#[link(wasm_import_module = "orbit")]
unsafe extern "C" {
    fn input_len() -> u32;
    fn read_input(ptr: *mut u8, capacity: u32) -> u32;
    fn write_output(ptr: *const u8, len: u32);
}

/// Reads the entire task input from the Orbit host.
#[cfg(target_arch = "wasm32")]
pub fn read_all_input() -> Vec<u8> {
    // SAFETY: `orbit.input_len` takes no pointers and returns the byte length.
    let len = unsafe { input_len() };
    if len == 0 {
        return Vec::new();
    }
    let mut buf = vec![0u8; len as usize];
    // SAFETY: `buf` is valid for writes of `len` bytes.
    let read = unsafe { read_input(buf.as_mut_ptr(), len) };
    assert_eq!(read, len, "host returned incomplete input");
    buf
}

/// Writes the entire task output to the Orbit host.
#[cfg(target_arch = "wasm32")]
pub fn write_all_output(bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("output length must fit in u32");
    let ptr = if len == 0 {
        std::ptr::null()
    } else {
        bytes.as_ptr()
    };
    // SAFETY: when `len > 0`, `bytes` is valid for reads of `len` bytes; when
    // `len == 0`, the host reads zero bytes.
    unsafe { write_output(ptr, len) };
}

/// Exports `run()` for a WebAssembly task function `fn(&[u8]) -> Vec<u8>`.
#[macro_export]
macro_rules! task {
    ($func:path) => {
        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub extern "C" fn run() {
            let f: fn(&[u8]) -> ::std::vec::Vec<u8> = $func;
            let input = $crate::read_all_input();
            let output = f(&input);
            $crate::write_all_output(&output);
        }
    };
}
