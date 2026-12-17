//! trevrpc's cache, of the dependencies' files and the generators it downloads or builds.

use std::cmp::Reverse;
use std::fs;
use std::path::{Path, PathBuf};

use crate::version::Version;

/// The cache: `TREVRPC_CACHE_DIR`, or `trevrpc` in the platform's cache directory.
pub fn root() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("TREVRPC_CACHE_DIR").filter(|dir| !dir.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    let home = || {
        std::env::var_os("HOME")
            .filter(|home| !home.is_empty())
            .map(PathBuf::from)
    };
    let base = if cfg!(windows) {
        std::env::var_os("LOCALAPPDATA").map(PathBuf::from)
    } else if cfg!(target_os = "macos") {
        home().map(|home| home.join("Library").join("Caches"))
    } else {
        std::env::var_os("XDG_CACHE_HOME")
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from)
            .or_else(|| home().map(|home| home.join(".cache")))
    };
    base.map(|base| base.join("trevrpc"))
}

/// The cache, or an error that says how to have one.
pub fn required() -> Result<PathBuf, String> {
    root().ok_or_else(missing)
}

/// The error when there is no cache directory.
pub fn missing() -> String {
    "no cache directory: set TREVRPC_CACHE_DIR, or HOME or XDG_CACHE_HOME".to_owned()
}

/// The numbers of a release's version, such as `1.14.1`, which order versions, or `None` for one
/// that isn't a release's, such as a directory left by something else.
pub fn version_key(version: &str) -> Option<Vec<u64>> {
    version
        .split('.')
        .map(|part| {
            (!part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
                .then(|| part.parse().ok())
                .flatten()
        })
        .collect()
}

/// What `accept` makes of the directory of `version` in `dir`, when one is pinned, or else of the
/// newest that it accepts (see [`newest`]).
pub fn release<T>(
    dir: &Path,
    version: Option<&Version>,
    mut accept: impl FnMut(&Path, &str) -> Option<T>,
) -> Option<T> {
    match version {
        Some(version) => accept(&dir.join(version.as_str()), version.as_str()),
        None => newest(dir, accept),
    }
}

/// What `accept` makes of the newest of the releases' directories in `dir`, each named by its
/// version, that it accepts, given the directory and its version.
pub fn newest<T>(dir: &Path, mut accept: impl FnMut(&Path, &str) -> Option<T>) -> Option<T> {
    let mut versions: Vec<(Vec<u64>, String)> = fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let version = entry.file_name().into_string().ok()?;
            Some((version_key(&version)?, version))
        })
        .collect();
    versions.sort_by_key(|(key, _)| Reverse(key.clone()));
    versions
        .into_iter()
        .find_map(|(_, version)| accept(&dir.join(&version), &version))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_order_by_their_numbers() {
        assert!(version_key("1.10.0") > version_key("1.9.3"));
        assert!(version_key("2.0") > version_key("1.99.99"));
        for invalid in ["", "1..0", "1.0-rc.1", "v1.0.0", ".tmp"] {
            assert_eq!(version_key(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn the_newest_accepted_release_wins() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        assert_eq!(newest(dir, |_, _| Some(())), None);
        for version in ["1.9.0", "1.10.0", "1.11.0", ".trevrpc-partial", "latest"] {
            fs::create_dir(dir.join(version)).unwrap();
        }
        assert_eq!(
            newest(dir, |path, version| (version != "1.11.0")
                .then(|| path.to_owned())),
            Some(dir.join("1.10.0"))
        );
        assert_eq!(newest(&dir.join("missing"), |_, _| Some(())), None);
    }
}
