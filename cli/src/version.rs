//! `TrevRPC` versions. The runtimes and `TrevRPC`'s generators release together, at one version, which
//! `version` in `trevrpc.toml` pins: generators are installed and found at it, and `trevrpc
//! validate` checks the generators and runtimes against it.

use std::fmt;

/// The version of the Rust services' generator built into this binary.
pub const BUILTIN: &str = protoc_gen_trevrpc_rust::VERSION;

/// A release's version, `MAJOR.MINOR.PATCH`, as `TrevRPC`'s packages are released at.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Version(String);

impl Version {
    /// `text`, as `1.14.1` or, as Go and git tags write it, `v1.14.1`.
    pub fn parse(text: &str) -> Result<Self, String> {
        let version = text.strip_prefix('v').unwrap_or(text);
        let parts: Vec<&str> = version.split('.').collect();
        let numeric = |part: &&str| {
            !part.is_empty()
                && part.bytes().all(|byte| byte.is_ascii_digit())
                // As semver has it: no leading zeros, so that each version has one spelling.
                && (*part == "0" || !part.starts_with('0'))
        };
        if parts.len() == 3 && parts.iter().all(numeric) {
            Ok(Self(version.to_owned()))
        } else {
            Err(format!(
                "invalid version {text:?}: expected a release's version, such as 1.14.1"
            ))
        }
    }

    /// The version that this binary's built-in Rust services' generator is.
    pub fn builtin() -> Self {
        Self(BUILTIN.to_owned())
    }

    /// The numbers of the version, which order versions.
    pub fn key(&self) -> Vec<u64> {
        self.0
            .split('.')
            .map(|part| part.parse().unwrap_or(u64::MAX))
            .collect()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The version that a generator's `--version` printed: the last line of `output` that is
/// `<executable> <version>`, as a build tool, such as `gleam run`, may print before it.
pub fn from_version_output(output: &str, executable: &str) -> Option<Version> {
    output.lines().rev().find_map(|line| {
        let (name, version) = line.trim().split_once(' ')?;
        (name == executable)
            .then(|| Version::parse(version.trim()).ok())
            .flatten()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_releases() {
        assert_eq!(Version::parse("1.14.1").unwrap().as_str(), "1.14.1");
        assert_eq!(Version::parse("v1.14.1").unwrap().as_str(), "1.14.1");
        for invalid in [
            "",
            "1.14",
            "1.14.1.0",
            "1.14.x",
            "01.2.3",
            "1.2.3-rc.1",
            "latest",
            "v",
            "1..1",
        ] {
            assert!(Version::parse(invalid).is_err(), "{invalid}");
        }
        assert!(Version::parse("1.10.0").unwrap().key() > Version::parse("1.9.9").unwrap().key());
    }

    #[test]
    fn the_built_in_generator_has_a_version() {
        assert_eq!(Version::parse(BUILTIN), Ok(Version::builtin()));
    }

    #[test]
    fn the_last_version_line_of_the_generator_counts() {
        let version = |output: &str| from_version_output(output, "protoc-gen-trevrpc-gleam");
        assert_eq!(
            version("Compiling gpb\nprotoc-gen-trevrpc-gleam 1.14.1\n"),
            Some(Version("1.14.1".to_owned()))
        );
        assert_eq!(
            version("protoc-gen-trevrpc-gleam 1.0.0\nprotoc-gen-trevrpc-gleam 1.2.0"),
            Some(Version("1.2.0".to_owned()))
        );
        assert_eq!(version("protoc-gen-trevrpc-gleam (devel)\n"), None);
        assert_eq!(version("protoc-gen-trevrpc-go 1.14.1\n"), None);
        assert_eq!(version(""), None);
        // An old generator, which takes no --version, answers with a response, or nothing.
        assert_eq!(version("\u{10}\u{1}"), None);
    }
}
