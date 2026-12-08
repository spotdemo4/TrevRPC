//! buf's b5 digests of buf Schema Registry modules, which `trevrpc.lock` pins and every download is
//! checked against, as buf checks them against `buf.lock` (see `bufmodule/digest.go` in buf).

use std::fmt::Write as _;

use sha3::Shake256;
use sha3::digest::{ExtendableOutput, Update};

/// The length of buf's shake256 digests.
const LENGTH: usize = 64;

fn shake256_hex(data: &[u8]) -> String {
    let mut hasher = Shake256::default();
    hasher.update(data);
    let mut digest = [0u8; LENGTH];
    hasher.finalize_xof_into(&mut digest);
    hex(&digest)
}

/// A short name for `data`, such as a cache directory's: the first 128 bits of its shake256.
pub fn id(data: &[u8]) -> String {
    shake256_hex(data).chars().take(32).collect()
}

/// `bytes` in lowercase hexadecimal.
pub fn hex(bytes: &[u8]) -> String {
    let mut hex = String::new();
    for byte in bytes {
        // Writing to a String can't fail.
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The digest of a module's files: the shake256 of its manifest, a `shake256:<hex>  <path>` line
/// per file in path order, as buf's `cas` package encodes it. Git dependencies are locked with it.
pub fn files_digest(files: &[(String, Vec<u8>)]) -> String {
    let mut sorted: Vec<&(String, Vec<u8>)> = files.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut manifest = String::new();
    for (path, content) in sorted {
        let _ = writeln!(manifest, "shake256:{}  {path}", shake256_hex(content));
    }
    format!("shake256:{}", shake256_hex(manifest.as_bytes()))
}

/// The b5 digest of a module of `files`, pushed with the dependencies whose b5 digests are
/// `dep_digests`: the shake256 of its files' digest followed by theirs, sorted, one per line.
pub fn b5(files: &[(String, Vec<u8>)], dep_digests: &[String]) -> String {
    let mut deps: Vec<&str> = dep_digests.iter().map(String::as_str).collect();
    deps.sort_unstable();
    let files = files_digest(files);
    let mut lines = vec![files.as_str()];
    lines.extend(deps);
    format!("b5:{}", shake256_hex(lines.join("\n").as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    // From Python's hashlib.shake_256 over the same manifest, which reproduces the BSR's digests.
    fn files() -> Vec<(String, Vec<u8>)> {
        vec![
            ("b/b.proto".to_owned(), b"syntax = \"proto3\";\n".to_vec()),
            ("LICENSE".to_owned(), b"MIT\n".to_vec()),
            ("a.proto".to_owned(), Vec::new()),
        ]
    }

    #[test]
    fn files_are_digested_as_a_manifest_in_path_order() {
        assert_eq!(
            files_digest(&files()),
            "shake256:c63fa34064a818b6290ff844db90b755cdd6de63068bad0ab32024a7debeaab23cd70f329348d9b22b10b5fd15505c405abc73cb869ac80987bf1f3394cd1265"
        );
    }

    #[test]
    fn b5_covers_the_files_and_the_sorted_dependency_digests() {
        assert_eq!(
            b5(&files(), &[]),
            "b5:e1a114cee84177c51020e1e7cb0f24b3d49dc38989f6b6337247bb4e7f9d0a7ce5ada2868ba1290c7c57dabd47e09b4534f0b738228e6cfedf20506d83b2868a"
        );
        let deps = [
            format!("b5:{}", "22".repeat(64)),
            format!("b5:{}", "11".repeat(64)),
        ];
        assert_eq!(
            b5(&files(), &deps),
            "b5:9ec053c44da4760158d71486cbbc87cddcf87fc76afe86c1b68e3255ba1af0e2a314dd34f68fb4e89d68153d9fd973f601c94270ea4774563aa0e8a56f38272f"
        );
    }
}
