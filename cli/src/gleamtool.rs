//! Generators that a Gleam project depends on, such as protoc-gen-trevrpc-gleam, which run as a
//! module of their package with `gleam run -m` in the project. Gleam projects add them with `gleam
//! add --dev`, as they add their other tools, and every checkout generates with the same versions.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use crate::project;

/// A generator that runs as a module of a Hex package.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tool {
    /// The Hex package, such as `protoc_gen_trevrpc_gleam`.
    pub package: &'static str,
    /// The module of the package whose `main` runs it, such as `protoc_gen_trevrpc_gleam/run`.
    pub module: &'static str,
}

/// The directory of the Gleam project holding `dir`: that of the nearest `gleam.toml` in `dir` or
/// above it, within its project (see [`project::dirs`]).
pub fn project(dir: &Path) -> Option<PathBuf> {
    project::nearest(dir, "gleam.toml")
}

/// Whether the `gleam.toml` in `project` depends on `package`, as a dependency or a dev dependency.
pub fn depends(project: &Path, package: &str) -> bool {
    let Ok(source) = fs::read_to_string(project.join("gleam.toml")) else {
        return false;
    };
    let Ok(manifest) = source.parse::<toml::Table>() else {
        return false;
    };
    // dev_dependencies is the older spelling of dev-dependencies, which Gleam still reads.
    ["dependencies", "dev-dependencies", "dev_dependencies"]
        .into_iter()
        .filter_map(|table| manifest.get(table).and_then(toml::Value::as_table))
        .any(|table| table.contains_key(package))
}

impl Tool {
    /// The arguments of `gleam` that run it, on the Erlang target whatever the project's is, and
    /// without Gleam's progress, which would otherwise go to stderr with the generator's warnings.
    /// The path of the file it writes its response to follows them.
    pub fn run_args(self) -> Vec<OsString> {
        [
            "run",
            "--target",
            "erlang",
            "--no-print-progress",
            "-m",
            self.module,
            "--",
        ]
        .into_iter()
        .map(OsString::from)
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dependency_or_dev_dependency_counts() {
        let temp = tempfile::tempdir().unwrap();
        let project = temp.path();
        fs::create_dir(project.join(".git")).unwrap();
        assert!(!depends(project, "x"));
        for (table, found) in [
            ("dependencies", true),
            ("dev-dependencies", true),
            ("dev_dependencies", true),
            ("other", false),
        ] {
            fs::write(
                project.join("gleam.toml"),
                format!("name = \"app\"\n\n[{table}]\nx = \">= 1.0.0 and < 2.0.0\"\n"),
            )
            .unwrap();
            assert_eq!(depends(project, "x"), found, "{table}");
        }
        let nested = project.join("src").join("gen");
        assert_eq!(super::project(&nested), Some(project.to_path_buf()));
    }
}
