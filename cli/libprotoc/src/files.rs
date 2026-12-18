//! The files a compilation produced, encoded as protoc encodes them.

use std::collections::{HashMap, HashSet};

use prost::Message;

use crate::descriptor;

/// A `FileDescriptorSet` whose files stay encoded, so that nothing in them is lost, such as the
/// extension options that decoding into a generated type would drop.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct EncodedFileSet {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub file: Vec<Vec<u8>>,
}

/// The files the inputs name, and every file they import, each after the files it imports.
#[derive(Debug)]
pub struct FileSet {
    files: Vec<File>,
    /// The indexes of `files` by name.
    index: HashMap<String, usize>,
    /// The index of the file that defines each message and enum, by fully qualified name.
    types: HashMap<String, usize>,
}

/// A file of a [`FileSet`].
#[derive(Debug)]
pub struct File {
    /// The import name, such as `example/v1/greeter.proto`.
    pub name: String,
    /// The encoded `FileDescriptorProto` with source info, JSON names and every option, as protoc
    /// gives generators the files they don't generate.
    pub retained: Vec<u8>,
    /// The same without its source-retention options, as protoc gives generators the files they
    /// generate and writes `--descriptor_set_out`.
    pub stripped: Vec<u8>,
    /// What [`descriptor::File`] reads of it.
    pub descriptor: descriptor::File,
}

/// Which imports [`FileSet::closure`] follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Imports {
    /// `import`s only: the files generated code depends on.
    Regular,
    /// `import`s and `import option`s, as protoc sends generators the files.
    WithOptionImports,
}

impl FileSet {
    /// The files of two encoded `FileDescriptorSet`s of the same files in the same order, with and
    /// without their source-retention options.
    pub(crate) fn decode(retained: &[u8], stripped: &[u8]) -> Result<Self, String> {
        let decode = |bytes: &[u8]| {
            EncodedFileSet::decode(bytes)
                .map(|set| set.file)
                .map_err(|error| format!("failed to decode the compiled descriptors: {error}"))
        };
        let (retained, stripped) = (decode(retained)?, decode(stripped)?);
        if retained.len() != stripped.len() {
            return Err("libprotoc encoded the files differently".to_owned());
        }
        Self::from_encoded(retained.into_iter().zip(stripped))
    }

    /// The files of each `(retained, stripped)` encoding, in order.
    fn from_encoded(
        encoded: impl ExactSizeIterator<Item = (Vec<u8>, Vec<u8>)>,
    ) -> Result<Self, String> {
        let mut files = Vec::with_capacity(encoded.len());
        let mut index = HashMap::with_capacity(encoded.len());
        let mut types = HashMap::new();
        for (retained, stripped) in encoded {
            let descriptor = descriptor::File::decode(retained.as_slice())
                .map_err(|error| format!("failed to decode a compiled descriptor: {error}"))?;
            let name = descriptor.name().to_owned();
            for type_name in descriptor.defined_types() {
                types.insert(type_name, files.len());
            }
            index.insert(name.clone(), files.len());
            files.push(File {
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

    /// A copy of the files with the encoded `FileDescriptorProto` fields that `fields` gives each
    /// merged into it, both with and without its source-retention options, as a parser merges a
    /// field that comes again: a later scalar replaces the earlier one, and a later message merges
    /// into it. Fields that set an option, such as `go_package`, give the file that option as
    /// though it declared it, for generators that should see one it doesn't declare.
    ///
    /// # Errors
    ///
    /// When a file no longer decodes, or `fields` gives two files the same name.
    pub fn merged(&self, mut fields: impl FnMut(&File) -> Vec<u8>) -> Result<Self, String> {
        let set = Self::from_encoded(self.files.iter().map(|file| {
            let more = fields(file);
            let (mut retained, mut stripped) = (file.retained.clone(), file.stripped.clone());
            retained.extend_from_slice(&more);
            stripped.extend_from_slice(&more);
            (retained, stripped)
        }))?;
        if set.index.len() != set.files.len() {
            return Err("two files have the same name".to_owned());
        }
        Ok(set)
    }

    /// The files, each after the files it imports.
    #[must_use]
    pub fn files(&self) -> &[File] {
        &self.files
    }

    /// The file named `name`.
    #[must_use]
    pub fn file(&self, name: &str) -> Option<&File> {
        self.index
            .get(name)
            .and_then(|&index| self.files.get(index))
    }

    /// The position of `name` in [`Self::files`], which orders files by their imports.
    #[must_use]
    pub fn position(&self, name: &str) -> Option<usize> {
        self.index.get(name).copied()
    }

    /// The file that defines the message or enum `type_name`, such as `.example.v1.Request`.
    #[must_use]
    pub fn type_file(&self, type_name: &str) -> Option<&File> {
        self.types
            .get(type_name)
            .and_then(|&index| self.files.get(index))
    }

    /// Every file, encoded as protoc's `--descriptor_set_out` with `--include_imports` and
    /// `--include_source_info` writes them.
    #[must_use]
    pub fn descriptor_set(&self) -> Vec<u8> {
        encode(self.files.iter().map(|file| &file.stripped))
    }

    /// Every file with every option, as protoc's `--retain_options` keeps them, such as for code
    /// that reads a file's source-retention options.
    #[must_use]
    pub fn retained_descriptor_set(&self) -> Vec<u8> {
        encode(self.files.iter().map(|file| &file.retained))
    }

    /// The files `names` and the files they import as `imports` says, in the order of protoc's
    /// `CommandLineInterface::GetTransitiveDependencies`: each file after its imports, then its
    /// option imports, in the order it lists them.
    pub fn closure<S: AsRef<str>>(&self, names: &[S], imports: Imports) -> Vec<&File> {
        let mut seen = HashSet::new();
        let mut order = Vec::new();
        for name in names {
            self.visit(name.as_ref(), imports, &mut seen, &mut order);
        }
        order
    }

    fn visit<'a>(
        &'a self,
        name: &str,
        imports: Imports,
        seen: &mut HashSet<&'a str>,
        order: &mut Vec<&'a File>,
    ) {
        let Some(file) = self.file(name) else {
            return;
        };
        if !seen.insert(&file.name) {
            return;
        }
        for dependency in &file.descriptor.dependency {
            self.visit(dependency, imports, seen, order);
        }
        if imports == Imports::WithOptionImports {
            for dependency in &file.descriptor.option_dependency {
                self.visit(dependency, imports, seen, order);
            }
        }
        order.push(file);
    }
}

/// An encoded `FileDescriptorSet` of the encoded files `files`.
pub(crate) fn encode<'a>(files: impl IntoIterator<Item = &'a Vec<u8>>) -> Vec<u8> {
    EncodedFileSet {
        file: files.into_iter().cloned().collect(),
    }
    .encode_to_vec()
}
