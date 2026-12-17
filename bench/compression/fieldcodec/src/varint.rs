//! Protobuf varints.

#[inline]
pub fn write(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

/// `x`'s varint bytes, and how many of them it takes.
#[inline]
pub fn to_array(mut x: u64) -> ([u8; 10], usize) {
    let mut bytes = [0u8; 10];
    let mut n = 0;
    while x >= 0x80 {
        bytes[n] = (x as u8) | 0x80;
        x >>= 7;
        n += 1;
    }
    bytes[n] = x as u8;
    (bytes, n + 1)
}

#[inline]
pub const fn len(x: u64) -> usize {
    // 1 + floor(bits / 7), with 0 taking one byte.
    let bits = 64 - (x | 1).leading_zeros() as usize;
    bits.div_ceil(7)
}

#[inline]
pub fn read(input: &mut &[u8]) -> Option<u64> {
    let mut x = 0u64;
    for (i, &b) in input.iter().enumerate().take(10) {
        x |= u64::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            *input = &input[i + 1..];
            return Some(x);
        }
    }
    None
}

/// Reads a varint, refusing encodings longer than necessary, so that writing the value back
/// reproduces the input.
#[inline]
pub fn read_canonical(input: &mut &[u8]) -> Option<u64> {
    let start = *input;
    let x = read(input)?;
    let used = start.len() - input.len();
    (used == len(x)).then_some(x)
}

#[inline]
pub const fn zigzag(x: i64) -> u64 {
    ((x << 1) ^ (x >> 63)) as u64
}

#[inline]
pub const fn unzigzag(x: u64) -> i64 {
    ((x >> 1) as i64) ^ -((x & 1) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        for x in [0, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
            let mut out = Vec::new();
            write(&mut out, x);
            assert_eq!(out.len(), len(x));
            let mut input = &out[..];
            assert_eq!(read_canonical(&mut input), Some(x));
            assert!(input.is_empty());
        }
        let mut overlong: &[u8] = &[0x80, 0x00];
        assert_eq!(read_canonical(&mut overlong), None);
        for x in [0i64, 1, -1, i64::MAX, i64::MIN] {
            assert_eq!(unzigzag(zigzag(x)), x);
        }
    }
}
