//! Compiles the input protos with protox, into the descriptors that generators get, as protoc
//! would give them.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Component, Path, PathBuf};

use prost::Message;
use prost_reflect::DescriptorPool;
use protox::Compiler;
use protox::file::{ChainFileResolver, GoogleFileResolver, IncludeFileResolver};

use crate::embedded::EmbeddedFileResolver;

/// A compiled schema: the files the inputs name, and every file they import.
pub struct Schema {
    /// Every file, each after the files it imports.
    files: Vec<SchemaFile>,
    /// The indexes of `files` by name.
    index: HashMap<String, usize>,
    /// The files' definitions.
    pool: DescriptorPool,
}

/// A file of a [`Schema`].
pub struct SchemaFile {
    /// The import name, such as `example/v1/greeter.proto`.
    pub name: String,
    /// The `FileDescriptorProto`, as protox encodes it: with extension options, such as
    /// `(trevrpc.method)`, which decoding into `prost_types` would drop, and with source info.
    pub encoded: Vec<u8>,
    /// Whether the inputs name the file, rather than only import it.
    pub own: bool,
}

/// A `FileDescriptorSet` whose files stay encoded.
#[derive(Clone, PartialEq, Message)]
pub struct EncodedFileSet {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub file: Vec<Vec<u8>>,
}

/// The name of a `FileDescriptorProto`, decoded without the rest.
#[derive(Clone, PartialEq, Message)]
struct FileName {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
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

    pub const fn pool(&self) -> &DescriptorPool {
        &self.pool
    }

    /// Every file, encoded as a `FileDescriptorSet`.
    pub fn encode(&self) -> Vec<u8> {
        EncodedFileSet {
            file: self.files.iter().map(|file| file.encoded.clone()).collect(),
        }
        .encode_to_vec()
    }

    /// The position of `name` in [`Self::files`], which orders files by their dependencies.
    pub fn position(&self, name: &str) -> Option<usize> {
        self.index.get(name).copied()
    }
}

/// Compiles the protos that `inputs` name: files, and directories whose `.proto` files are all
/// generated. The directories are import roots, before `includes`. Without either, the current
/// directory is the import root, as it is for protoc.
pub fn compile(inputs: &[PathBuf], includes: &[PathBuf]) -> Result<Schema, String> {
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
    // Absolute, so that protox never mistakes the start of an import name for a root.
    let roots = roots
        .iter()
        .map(|root| {
            std::path::absolute(root).map_err(|error| format!("{}: {error}", root.display()))
        })
        .collect::<Result<Vec<_>, _>>()?;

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

    let mut resolver = ChainFileResolver::new();
    for root in &roots {
        resolver.add(IncludeFileResolver::new(root.clone()));
    }
    resolver.add(EmbeddedFileResolver);
    resolver.add(GoogleFileResolver::new());
    let mut compiler = Compiler::with_file_resolver(resolver);
    compiler.include_imports(true).include_source_info(true);
    for name in own.keys() {
        compiler
            .open_file(name)
            .map_err(|error| describe_protox_error(&error))?;
    }

    // An earlier root can hold a file of the same name, which the compiler opens instead.
    for file in compiler.files() {
        if let (Some(expected), Some(opened)) = (own.get(file.name()), file.path())
            && !same_file(expected, opened)
        {
            return Err(format!(
                "{} is shadowed by {}, which has the same import name {:?}",
                expected.display(),
                opened.display(),
                file.name()
            ));
        }
    }

    let set = EncodedFileSet::decode(compiler.encode_file_descriptor_set().as_slice())
        .map_err(|error| format!("failed to decode the compiled descriptors: {error}"))?;
    let mut files = Vec::with_capacity(set.file.len());
    let mut index = HashMap::with_capacity(set.file.len());
    for encoded in set.file {
        let name = FileName::decode(encoded.as_slice())
            .map_err(|error| format!("failed to decode a compiled descriptor: {error}"))?
            .name
            .unwrap_or_default();
        index.insert(name.clone(), files.len());
        files.push(SchemaFile {
            own: own.contains_key(&name),
            name,
            encoded,
        });
    }
    Ok(Schema {
        files,
        index,
        pool: compiler.descriptor_pool(),
    })
}

/// Formats a protox error with its location, when it has one.
fn describe_protox_error(error: &protox::Error) -> String {
    match error.file() {
        Some(file) if !error.to_string().contains(file) => format!("{file}: {error}"),
        _ => error.to_string(),
    }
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
}
