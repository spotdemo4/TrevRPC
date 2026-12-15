//! Helpers of the tests that read the generated code.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::string_slice,
    clippy::arithmetic_side_effects
)]

use prost::Message;
use prost_types::FileDescriptorSet;

/// The names of the files that the generated validator holds, in the order it holds them.
pub fn validator_files(content: &str) -> Vec<String> {
    let start = content.find("from_descriptor_set(b\"").unwrap() + "from_descriptor_set(b\"".len();
    let end = start + content[start..].find("\")").unwrap();
    FileDescriptorSet::decode(unescape(&content[start..end]).as_slice())
        .unwrap()
        .file
        .into_iter()
        .filter_map(|file| file.name)
        .collect()
}

/// Reverses the generator's byte string escaping: `\xNN`, and line breaks after a backslash.
fn unescape(literal: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut rest = literal.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        if byte != b'\\' {
            bytes.push(byte);
            continue;
        }
        match rest.split_first() {
            Some((b'x', tail)) => {
                let hex = std::str::from_utf8(&tail[..2]).unwrap();
                bytes.push(u8::from_str_radix(hex, 16).unwrap());
                rest = &tail[2..];
            }
            Some((b'\n', tail)) => {
                rest = tail.trim_ascii_start();
            }
            _ => panic!("unexpected escape"),
        }
    }
    bytes
}
