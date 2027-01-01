//! Example Orbit task: converts a binary PPM (`P6`) tile to binary PGM (`P5`) grayscale.

fn is_ppm_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n' | 0x0b | 0x0c)
}

fn read_header_token<'a>(data: &'a [u8], pos: &mut usize) -> Result<&'a [u8], &'static str> {
    loop {
        while *pos < data.len() && is_ppm_ws(data[*pos]) {
            *pos += 1;
        }
        if *pos < data.len() && data[*pos] == b'#' {
            while *pos < data.len() && data[*pos] != b'\n' {
                *pos += 1;
            }
            continue;
        }
        break;
    }

    let start = *pos;
    while *pos < data.len() && !is_ppm_ws(data[*pos]) && data[*pos] != b'#' {
        *pos += 1;
    }
    if *pos == start {
        return Err("unexpected end of PPM header");
    }
    Ok(&data[start..*pos])
}

fn parse_usize_token(token: &[u8]) -> Result<usize, &'static str> {
    if token.is_empty() || !token.iter().all(|b| b.is_ascii_digit()) {
        return Err("header number must contain only ASCII digits");
    }
    let s = std::str::from_utf8(token).map_err(|_| "invalid UTF-8 in PPM header")?;
    s.parse::<usize>().map_err(|_| "PPM dimension overflow")
}

/// Converts a `P6` (maxval 255) PPM image to `P5` grayscale using integer math.
pub fn run_checked(input: &[u8]) -> Result<Vec<u8>, &'static str> {
    let mut pos = 0usize;
    let magic = read_header_token(input, &mut pos)?;
    if magic != b"P6" {
        return Err("expected P6 PPM magic header");
    }

    let width = parse_usize_token(read_header_token(input, &mut pos)?)?;
    let height = parse_usize_token(read_header_token(input, &mut pos)?)?;
    let maxval = parse_usize_token(read_header_token(input, &mut pos)?)?;

    if width == 0 || height == 0 {
        return Err("PPM dimensions must be greater than zero");
    }
    if maxval != 255 {
        return Err("PPM maxval must be 255");
    }
    if pos >= input.len() || !is_ppm_ws(input[pos]) {
        return Err("missing whitespace separator before PPM pixel data");
    }
    // Per Netpbm P6 spec, exactly one whitespace byte separates maxval from pixels.
    pos += 1;

    let pixel_count = width
        .checked_mul(height)
        .ok_or("PPM pixel count overflows usize")?;
    let expected_rgb_bytes = pixel_count
        .checked_mul(3)
        .ok_or("PPM RGB byte length overflows usize")?;
    let pixels = &input[pos..];
    if pixels.len() != expected_rgb_bytes {
        return Err("PPM pixel data length does not match width * height * 3");
    }

    let header = format!("P5\n{width} {height}\n255\n");
    let mut out = Vec::with_capacity(header.len() + pixel_count);
    out.extend_from_slice(header.as_bytes());
    let (rgb_pixels, _) = pixels.as_chunks::<3>();
    for rgb in rgb_pixels {
        let gray =
            (299u32 * u32::from(rgb[0]) + 587u32 * u32::from(rgb[1]) + 114u32 * u32::from(rgb[2]))
                / 1000;
        out.push(gray as u8);
    }
    Ok(out)
}

/// Entry point compatible with `orbit_sdk::task!`. Panics on invalid input.
pub fn task(input: &[u8]) -> Vec<u8> {
    run_checked(input).unwrap_or_else(|err| panic!("grayscale task failed: {err}"))
}

orbit_sdk::task!(task);
