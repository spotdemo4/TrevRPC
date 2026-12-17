//! Compiles the input protos with libprotoc, as protoc does, into the descriptors that generators
//! get.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use libprotoc::{Compiler, FileSet, Origin};

use crate::embedded;

/// What a compilation saw, besides the schema it compiled, whether or not it did.
#[derive(Debug, Default)]
pub struct Trace {
    /// The paths of the files read from the import roots, for `trevrpc watch` to watch.
    pub read: BTreeSet<PathBuf>,
    /// The compiler's errors and warnings, as protoc prints them.
    pub diagnostics: Vec<String>,
}

impl Trace {
    /// Prints the diagnostics to stderr.
    pub fn print(&self) {
        for diagnostic in &self.diagnostics {
            eprintln!("{diagnostic}");
        }
    }
}

/// A compiled schema: the files the inputs name, and every file they import.
pub struct Schema {
    /// Every file, each after the files it imports.
    pub files: FileSet,
    /// The files the inputs name, rather than only import.
    own: BTreeSet<String>,
}

impl Schema {
    /// Whether the inputs name the file `name`, rather than only import it.
    pub fn is_own(&self, name: &str) -> bool {
        self.own.contains(name)
    }
}

/// Compiles the protos that `inputs` name: files, and directories whose `.proto` files are all
/// generated. The directories are import roots, before `includes`, and the protos the binary
/// carries come after both. Without either, the current directory is the import root, as it is for
/// protoc. The files read and the compiler's diagnostics go to `trace`, whether or not the protos
/// compile, for the caller to print.
pub fn compile(
    inputs: &[PathBuf],
    includes: &[PathBuf],
    trace: &mut Trace,
) -> Result<Schema, String> {
    let mut roots = Vec::new();
    for input in inputs {
        if fs::metadata(input)
            .map_err(|error| format!("{}: {error}", input.display()))?
            .is_dir()
        {
            roots.push(input.clone());
        }
    }
    for include in includes {
        if !include.is_dir() {
            return Err(format!(
                "{}: the import root is not a directory",
                include.display()
            ));
        }
        roots.push(include.clone());
    }
    if roots.is_empty() {
        roots.push(PathBuf::from("."));
    }

    let mut own = BTreeMap::new();
    for input in inputs {
        if input.is_dir() {
            for (name, path) in find_protos(input)? {
                add_own(&mut own, name, path)?;
            }
        } else {
            add_own(&mut own, name_in_roots(input, &roots)?, input.clone())?;
        }
    }
    if own.is_empty() {
        return Err("the inputs have no .proto files".to_owned());
    }

    let mut compiler = Compiler::new();
    for root in &roots {
        compiler.include(root);
    }
    for (name, source) in embedded::FILES {
        compiler.source(name, source);
    }
    let names: Vec<&String> = own.keys().collect();
    let output = compiler.compile(&names)?;
    trace
        .read
        .extend(output.disk_paths().map(Path::to_path_buf));
    for diagnostic in output.diagnostics() {
        let described = output.describe(diagnostic);
        trace.diagnostics.push(if diagnostic.file.is_empty() {
            format!("trevrpc: {described}")
        } else {
            described
        });
    }

    // An earlier root can hold a file of the same name, which the compiler opens instead.
    for (name, expected) in &own {
        if let Some(Origin::Disk(opened)) = output.origin(name)
            && !same_file(expected, opened)
        {
            return Err(format!(
                "{} is shadowed by {}, which has the same import name {name:?}",
                expected.display(),
                opened.display(),
            ));
        }
    }

    let files = output.into_files().map_err(|diagnostics| {
        let errors = diagnostics
            .iter()
            .filter(|diagnostic| !diagnostic.warning)
            .count();
        format!(
            "failed to compile the protos ({errors} error{})",
            if errors == 1 { "" } else { "s" }
        )
    })?;
    Ok(Schema {
        files,
        own: own.into_keys().collect(),
    })
}

fn add_own(own: &mut BTreeMap<String, PathBuf>, name: String, path: PathBuf) -> Result<(), String> {
    match own.get(&name) {
        Some(existing) if !same_file(existing, &path) => Err(format!(
            "{} and {} have the same import name {name:?}",
            existing.display(),
            path.display()
        )),
        Some(_) => Ok(()),
        None => {
            own.insert(name, path);
            Ok(())
        }
    }
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (fs::canonicalize(a), fs::canonicalize(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

/// The import name of the file `input`, relative to the first root that holds it.
fn name_in_roots(input: &Path, roots: &[PathBuf]) -> Result<String, String> {
    let file = fs::canonicalize(input).map_err(|error| format!("{}: {error}", input.display()))?;
    for root in roots {
        let Ok(root) = fs::canonicalize(root) else {
            continue;
        };
        if let Ok(relative) = file.strip_prefix(&root) {
            return import_name(relative)
                .ok_or_else(|| format!("{}: the path is not valid UTF-8", input.display()));
        }
    }
    Err(format!(
        "{} is not under an import root: pass the directory it is imported relative to with -I, \
         or the directory itself to generate every file in it",
        input.display()
    ))
}

/// Joins the components of a relative path with `/`, as import names do.
fn import_name(relative: &Path) -> Option<String> {
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_str()?),
            Component::CurDir => {}
            _ => return None,
        }
    }
    Some(parts.join("/"))
}

/// Every `.proto` file under `dir`, by import name relative to it, in name order. Symbolic links
/// to files are followed, those to directories are not, so that a cycle can't loop.
pub fn find_protos(dir: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        let entries =
            fs::read_dir(&current).map_err(|error| format!("{}: {error}", current.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| format!("{}: {error}", current.display()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .map_err(|error| format!("{}: {error}", path.display()))?;
            if file_type.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "proto")
                && (file_type.is_file() || path.is_file())
            {
                let relative = path.strip_prefix(dir).unwrap_or(&path);
                let name = import_name(relative)
                    .ok_or_else(|| format!("{}: the path is not valid UTF-8", path.display()))?;
                found.push((name, path));
            }
        }
    }
    found.sort();
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_names_join_components_with_slashes() {
        assert_eq!(
            import_name(Path::new("a/./b/c.proto")).as_deref(),
            Some("a/b/c.proto")
        );
        assert_eq!(import_name(Path::new("../c.proto")), None);
    }

    #[test]
    fn a_schema_file_shadowed_by_an_earlier_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (first, second) = (dir.path().join("first"), dir.path().join("second"));
        for root in [&first, &second] {
            fs::create_dir_all(root).unwrap();
            fs::write(root.join("a.proto"), "syntax = \"proto3\";\n").unwrap();
        }
        let error = compile(
            &[second.join("a.proto")],
            &[first, second],
            &mut Trace::default(),
        )
        .err()
        .unwrap();
        assert!(error.contains("is shadowed by"), "{error}");
    }

    #[test]
    fn carried_protos_lose_to_a_schemas_own_copy() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("trevrpc")).unwrap();
        fs::write(
            dir.path().join("trevrpc/options.proto"),
            "syntax = \"proto3\";\npackage mine;\nmessage Mine {}\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("app.proto"),
            "syntax = \"proto3\";\nimport \"trevrpc/options.proto\";\nmessage App { mine.Mine m = 1; }\n",
        )
        .unwrap();
        let schema = compile(
            &[dir.path().join("app.proto")],
            &[dir.path().to_path_buf()],
            &mut Trace::default(),
        )
        .unwrap();
        assert!(schema.files.type_file(".mine.Mine").is_some());
    }
}
