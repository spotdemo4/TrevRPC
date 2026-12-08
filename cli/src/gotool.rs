//! Generators that a Go module pins as tools in its `go.mod` (the `tool` directive of Go 1.24), which
//! run with `go tool`. Go projects pin `protoc-gen-go` and `protoc-gen-trevrpc-go` as they pin their
//! other tools, with `go get -tool`, and every checkout generates with the same versions.

use std::fs;
use std::path::{Path, PathBuf};

use crate::project;

/// A tool that a `go.mod` pins.
#[derive(Debug, PartialEq, Eq)]
pub struct Tool {
    /// The package, such as `google.golang.org/protobuf/cmd/protoc-gen-go`.
    pub package: String,
    /// The directory of the `go.mod`, where `go tool` runs.
    pub module: PathBuf,
}

/// The tool named `executable`, such as `protoc-gen-go`, that the `go.mod` of the module holding
/// `dir` pins. The `go.mod` is the nearest in `dir` or above it, within its project (see
/// [`project::dirs`]); `dir` need not exist yet, as an output directory may not.
pub fn find(executable: &str, dir: &Path) -> Option<Tool> {
    let module = module(dir)?;
    let source = fs::read_to_string(module.join("go.mod")).ok()?;
    let package = tools(&source)
        .into_iter()
        .find(|package| package.rsplit('/').next() == Some(executable))?;
    Some(Tool { package, module })
}

/// The directory of the module holding `dir`: that of the nearest `go.mod` in `dir` or above it,
/// within its project (see [`project::dirs`]). `dir` need not exist yet.
pub fn module(dir: &Path) -> Option<PathBuf> {
    let dir = std::path::absolute(dir).ok()?;
    let existing = dir.ancestors().find(|ancestor| ancestor.is_dir())?;
    project::dirs(existing)
        .into_iter()
        .find(|dir| dir.join("go.mod").is_file())
        .map(Path::to_path_buf)
}

/// The version at which the `go.mod` in `module` requires the module that provides `package`: the
/// required module whose path is the longest prefix of the package's.
pub fn required(module: &Path, package: &str) -> Option<String> {
    let source = fs::read_to_string(module.join("go.mod")).ok()?;
    directives(&source, "require")
        .into_iter()
        .filter_map(|requirement| {
            let mut parts = requirement.split_whitespace();
            Some((unquote(parts.next()?), parts.next()?.to_owned()))
        })
        .filter(|(path, _)| {
            package
                .strip_prefix(path.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
        .max_by_key(|(path, _)| path.len())
        .map(|(_, version)| version)
}

/// The packages of the `tool` directives of a `go.mod`.
fn tools(go_mod: &str) -> Vec<String> {
    directives(go_mod, "tool")
        .into_iter()
        .map(unquote)
        .collect()
}

/// The arguments of each `verb` directive of a `go.mod`, without comments: those of `verb ...`
/// lines and the lines of `verb ( ... )` blocks.
fn directives<'a>(go_mod: &'a str, verb: &str) -> Vec<&'a str> {
    let mut directives = Vec::new();
    let mut in_block = false;
    for line in go_mod.lines() {
        let line = line.split("//").next().unwrap_or_default().trim();
        if in_block {
            if line == ")" {
                in_block = false;
            } else if !line.is_empty() {
                directives.push(line);
            }
            continue;
        }
        let Some(rest) = line.strip_prefix(verb) else {
            continue;
        };
        if !rest.starts_with(|c: char| c.is_whitespace() || c == '(') {
            continue;
        }
        match rest.trim() {
            "(" => in_block = true,
            "" => {}
            arguments => directives.push(arguments),
        }
    }
    directives
}

/// A module path, which `go.mod` can quote.
fn unquote(path: &str) -> String {
    path.trim_matches(|c| c == '"' || c == '`').to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_directives_are_read_as_go_writes_them() {
        let go_mod = r#"module example.com/app

go 1.24

require google.golang.org/protobuf v1.36.12

tool trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go // the services

tool (
	"google.golang.org/protobuf/cmd/protoc-gen-go"
	// golang.org/x/tools/cmd/stringer
	connectrpc.com/connect/cmd/protoc-gen-connect-go
)

toolchain go1.27.4
"#;
        assert_eq!(
            tools(go_mod),
            [
                "trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go",
                "google.golang.org/protobuf/cmd/protoc-gen-go",
                "connectrpc.com/connect/cmd/protoc-gen-connect-go",
            ]
        );
    }

    #[test]
    fn the_module_that_provides_a_package_is_required_at_its_version() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(
            temp.path().join("go.mod"),
            "module example.com/app\n\nrequire google.golang.org/protobuf v1.36.12\n\n\
             require (\n\ttrev.zip/llc/trevrpc/trevrpc-go v1.14.1\n\
             \t\"trev.zip/llc/trevrpc/trevrpc-go/cmd\" v0.1.0 // indirect\n\
             \tgoogle.golang.org/protobufx v9.9.9\n)\n",
        )
        .unwrap();
        let required = |package| required(temp.path(), package);
        assert_eq!(
            required("google.golang.org/protobuf/cmd/protoc-gen-go").as_deref(),
            Some("v1.36.12")
        );
        // The longest module path wins.
        assert_eq!(
            required("trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go").as_deref(),
            Some("v0.1.0")
        );
        assert_eq!(
            required("trev.zip/llc/trevrpc/trevrpc-go").as_deref(),
            Some("v1.14.1")
        );
        assert_eq!(required("trev.zip/llc/trevrpc/trevrpc-gox/cmd"), None);
        assert_eq!(
            required(temp.path().join("nowhere").to_str().unwrap()),
            None
        );
    }

    #[test]
    fn the_go_mod_of_the_output_directory_pins_the_tool() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let backend = repo.join("backend");
        fs::create_dir_all(repo.join(".git")).unwrap();
        fs::create_dir_all(&backend).unwrap();
        fs::write(
            backend.join("go.mod"),
            "module example.com/backend\n\ntool google.golang.org/protobuf/cmd/protoc-gen-go\n",
        )
        .unwrap();
        assert_eq!(
            find("protoc-gen-go", &backend.join("gen/not/yet")),
            Some(Tool {
                package: "google.golang.org/protobuf/cmd/protoc-gen-go".to_owned(),
                module: backend.clone(),
            })
        );
        assert_eq!(find("protoc-gen-trevrpc-go", &backend), None);
        assert_eq!(find("protoc-gen-go", &repo.join("web")), None);
    }
}
