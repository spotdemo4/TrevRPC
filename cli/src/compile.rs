//! Compiles the input protos with libprotoc, as protoc does, into the descriptors that generators
//! get.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use prost::Message;

use crate::descriptor;
use crate::embedded;
use crate::libprotoc::{self, Diagnostic, Opened};

/// A compiled schema: the files the inputs name, and every file they import.
pub struct Schema {
    /// Every file, each after the files it imports.
    files: Vec<SchemaFile>,
    /// The indexes of `files` by name.
    index: HashMap<String, usize>,
    /// The index of the file that defines each message and enum, by fully qualified name.
    types: HashMap<String, usize>,
}

/// A file of a [`Schema`].
pub struct SchemaFile {
    /// The import name, such as `example/v1/greeter.proto`.
    pub name: String,
    /// The encoded `FileDescriptorProto` with source info, JSON names and every option, as protoc
    /// gives generators the files they don't generate.
    pub retained: Vec<u8>,
    /// The same without its source-retention options, as protoc gives generators the files they
    /// generate and writes `--descriptor_set_out`.
    pub stripped: Vec<u8>,
    /// What the CLI reads of the file.
    pub descriptor: descriptor::File,
    /// Whether the inputs name the file, rather than only import it.
    pub own: bool,
}

/// A `FileDescriptorSet` whose files stay encoded.
#[derive(Clone, PartialEq, Message)]
pub struct EncodedFileSet {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub file: Vec<Vec<u8>>,
}

impl Schema {
    /// The files, each after the files it imports.
    pub fn files(&self) -> &[SchemaFile] {
        &self.files
    }

    /// The file named `name`.
    pub fn file(&self, name: &str) -> Option<&SchemaFile> {
        self.index
            .get(name)
            .and_then(|&index| self.files.get(index))
    }

    /// The file that defines the message or enum `type_name`, such as `.example.v1.Request`.
    pub fn type_file(&self, type_name: &str) -> Option<&SchemaFile> {
        self.types
            .get(type_name)
            .and_then(|&index| self.files.get(index))
    }

    /// Every file, encoded as protoc writes `--descriptor_set_out` with `--include_imports` and
    /// `--include_source_info`.
    pub fn encode(&self) -> Vec<u8> {
        EncodedFileSet {
            file: self
                .files
                .iter()
                .map(|file| file.stripped.clone())
                .collect(),
        }
        .encode_to_vec()
    }

    /// The position of `name` in [`Self::files`], which orders files by their dependencies.
    pub fn position(&self, name: &str) -> Option<usize> {
        self.index.get(name).copied()
    }

    fn new(
        retained: &[u8],
        stripped: &[u8],
        own: &BTreeMap<String, PathBuf>,
    ) -> Result<Self, String> {
        let decode = |bytes: &[u8]| {
            EncodedFileSet::decode(bytes)
                .map_err(|error| format!("failed to decode the compiled descriptors: {error}"))
        };
        let (retained, stripped) = (decode(retained)?.file, decode(stripped)?.file);
        if retained.len() != stripped.len() {
            return Err("libprotoc encoded the files differently".to_owned());
        }
        let mut files = Vec::with_capacity(retained.len());
        let mut index = HashMap::with_capacity(retained.len());
        let mut types = HashMap::new();
        for (retained, stripped) in retained.into_iter().zip(stripped) {
            let descriptor = descriptor::File::decode(retained.as_slice())
                .map_err(|error| format!("failed to decode a compiled descriptor: {error}"))?;
            let name = descriptor.name().to_owned();
            for type_name in descriptor.defined_types() {
                types.insert(type_name, files.len());
            }
            index.insert(name.clone(), files.len());
            files.push(SchemaFile {
                own: own.contains_key(&name),
                name,
                retained,
                stripped,
                descriptor,
            });
        }
        Ok(Self {
            files,
            index,
            types,
        })
    }
}

/// Where a file the compiler opened came from.
enum Origin {
    Disk(PathBuf),
    Carried,
}

/// Finds the files the compiler opens: in the import roots, in order, then among the protos the
/// binary carries.
struct Resolver<'a> {
    /// The roots, absolute, so that the start of an import name is never mistaken for a root,
    /// each with the path the user gave for it, which errors show.
    roots: &'a [(PathBuf, PathBuf)],
    opened: HashMap<String, Origin>,
}

impl Resolver<'_> {
    fn open(&mut self, name: &str) -> Opened {
        // Import names are relative paths of plain components, as protoc's source tree requires.
        if !is_import_name(name) {
            return Opened::NotFound;
        }
        for (root, _) in self.roots {
            let path = root.join(name);
            match fs::read(&path) {
                Ok(content) => {
                    self.opened.insert(name.to_owned(), Origin::Disk(path));
                    return Opened::Found(content);
                }
                Err(error) if error.kind() == ErrorKind::NotFound || path.is_dir() => {}
                Err(error) => return Opened::Unreadable(format!("{}: {error}", path.display())),
            }
        }
        match embedded::source(name) {
            Some(source) => {
                self.opened.insert(name.to_owned(), Origin::Carried);
                Opened::Found(source.as_bytes().to_vec())
            }
            None => Opened::NotFound,
        }
    }

    /// The path the user would recognize for the file `name`: where it was read from, under the
    /// root as they gave it, or the import name of a carried proto.
    fn display(&self, name: &str) -> String {
        match self.opened.get(name) {
            Some(Origin::Disk(path)) => self
                .roots
                .iter()
                .find_map(|(root, given)| path.strip_prefix(root).ok().map(|rest| given.join(rest)))
                .unwrap_or_else(|| path.clone())
                .display()
                .to_string(),
            _ => name.to_owned(),
        }
    }
}

/// Whether `name` is a relative path of plain components joined with `/`.
fn is_import_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('\\')
        && name
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

/// Compiles the protos that `inputs` name: files, and directories whose `.proto` files are all
/// generated. The directories are import roots, before `includes`. Without either, the current
/// directory is the import root, as it is for protoc. The compiler's errors and warnings are
/// printed as protoc prints them.
pub fn compile(inputs: &[PathBuf], includes: &[PathBuf]) -> Result<Schema, String> {
    let mut given = Vec::new();
    for input in inputs {
        if fs::metadata(input)
            .map_err(|error| format!("{}: {error}", input.display()))?
            .is_dir()
        {
            given.push(input.clone());
        }
    }
    for include in includes {
        if !include.is_dir() {
            return Err(format!(
                "{}: the import root is not a directory",
                include.display()
            ));
        }
        given.push(include.clone());
    }
    if given.is_empty() {
        given.push(PathBuf::from("."));
    }
    let roots = given
        .into_iter()
        .map(|root| {
            std::path::absolute(&root)
                .map(|absolute| (absolute, root.clone()))
                .map_err(|error| format!("{}: {error}", root.display()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let absolute: Vec<PathBuf> = roots.iter().map(|(root, _)| root.clone()).collect();

    let mut own = BTreeMap::new();
    for input in inputs {
        if input.is_dir() {
            for (name, path) in find_protos(input)? {
                add_own(&mut own, name, path)?;
            }
        } else {
            add_own(&mut own, name_in_roots(input, &absolute)?, input.clone())?;
        }
    }
    if own.is_empty() {
        return Err("the inputs have no .proto files".to_owned());
    }

    let mut resolver = Resolver {
        roots: &roots,
        opened: HashMap::new(),
    };
    let names: Vec<String> = own.keys().cloned().collect();
    let compilation = libprotoc::compile(&names, &mut |name| resolver.open(name))?;
    for diagnostic in &compilation.diagnostics {
        eprintln!("{}", describe(diagnostic, &resolver));
    }
    if !compilation.ok {
        let errors = compilation
            .diagnostics
            .iter()
            .filter(|diagnostic| !diagnostic.warning)
            .count();
        return Err(format!(
            "failed to compile the protos ({errors} error{})",
            if errors == 1 { "" } else { "s" }
        ));
    }

    // An earlier root can hold a file of the same name, which the compiler opens instead.
    for (name, expected) in &own {
        if let Some(Origin::Disk(opened)) = resolver.opened.get(name)
            && !same_file(expected, opened)
        {
            return Err(format!(
                "{} is shadowed by {}, which has the same import name {name:?}",
                expected.display(),
                opened.display(),
            ));
        }
    }

    Schema::new(&compilation.retained, &compilation.stripped, &own)
}

/// Formats a diagnostic as protoc prints it, with the path of its file: `file:line:column:
/// message`, with `warning: ` before the message of a warning.
fn describe(diagnostic: &Diagnostic, resolver: &Resolver<'_>) -> String {
    let file = if diagnostic.file.is_empty() {
        "trevrpc".to_owned()
    } else {
        resolver.display(&diagnostic.file)
    };
    let location = diagnostic
        .location
        .map(|(line, column)| {
            format!(
                ":{}:{}",
                u64::from(line).saturating_add(1),
                u64::from(column).saturating_add(1)
            )
        })
        .unwrap_or_default();
    let kind = if diagnostic.warning { "warning: " } else { "" };
    format!("{file}{location}: {kind}{}", diagnostic.message)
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
fn find_protos(dir: &Path) -> Result<Vec<(String, PathBuf)>, String> {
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
    fn imports_are_plain_relative_paths() {
        assert!(is_import_name("a/b.proto"));
        for name in [
            "",
            "/a.proto",
            "a//b.proto",
            "../a.proto",
            "a/./b.proto",
            "a\\b.proto",
        ] {
            assert!(!is_import_name(name), "{name:?}");
        }
    }

    #[test]
    fn a_schema_file_shadowed_by_an_earlier_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (first, second) = (dir.path().join("first"), dir.path().join("second"));
        for root in [&first, &second] {
            fs::create_dir_all(root).unwrap();
            fs::write(root.join("a.proto"), "syntax = \"proto3\";\n").unwrap();
        }
        let error = compile(&[second.join("a.proto")], &[first, second])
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
        let schema = compile(&[dir.path().join("app.proto")], &[dir.path().to_path_buf()]).unwrap();
        assert!(schema.type_file(".mine.Mine").is_some());
    }
}
