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
    let dir = std::path::absolute(dir).ok()?;
    let existing = dir.ancestors().find(|ancestor| ancestor.is_dir())?;
    let go_mod = project::dirs(existing)
        .into_iter()
        .map(|dir| dir.join("go.mod"))
        .find(|path| path.is_file())?;
    let source = fs::read_to_string(&go_mod).ok()?;
    let package = tools(&source)
        .into_iter()
        .find(|package| package.rsplit('/').next() == Some(executable))?;
    Some(Tool {
        package,
        module: go_mod.parent()?.to_path_buf(),
    })
}

/// The packages of the `tool` directives of a `go.mod`: `tool path` lines and `tool ( ... )`
/// blocks.
fn tools(go_mod: &str) -> Vec<String> {
    let mut tools = Vec::new();
    let mut in_block = false;
    for line in go_mod.lines() {
        let line = line.split("//").next().unwrap_or_default().trim();
        if in_block {
            if line == ")" {
                in_block = false;
            } else if !line.is_empty() {
                tools.push(unquote(line));
            }
            continue;
        }
        let Some(rest) = line.strip_prefix("tool") else {
            continue;
        };
        if !rest.starts_with(|c: char| c.is_whitespace() || c == '(') {
            continue;
        }
        match rest.trim() {
            "(" => in_block = true,
            "" => {}
            package => tools.push(unquote(package)),
        }
    }
    tools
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
