//! trevrpc's cache, of the dependencies' files and the generators it downloads.

use std::path::PathBuf;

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
