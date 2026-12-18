// Only the bindings to the C++ side are unsafe.
#![deny(unsafe_code)]
//! Compiles protobuf schemas in-process with libprotoc, the library protoc is built on, as protoc
//! compiles them, editions included.
//!
//! [`Compiler`] reads the files from include directories, in-memory sources, and the well-known
//! types of the protobuf the crate links, which it carries. The [`FileSet`] it produces encodes
//! the files as protoc does: [`FileSet::descriptor_set`] is protoc's `--descriptor_set_out`, and
//! [`FileSet::code_generator_request`] the request protoc sends a code generator.
//!
//! ```no_run
//! let output = libprotoc::Compiler::new()
//!     .include("proto")
//!     .compile(&["example/v1/greeter.proto"])
//!     .expect("libprotoc runs");
//! for diagnostic in output.diagnostics() {
//!     eprintln!("{}", output.describe(diagnostic));
//! }
//! let files = output.files().expect("the protos compile");
//! let request = files.code_generator_request(&["example/v1/greeter.proto"], Some("paths=source_relative"));
//! # let _ = request;
//! ```

pub mod descriptor;
#[allow(unsafe_code)]
mod ffi;
mod files;
mod generator;
pub mod well_known_types;

use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub use ffi::{Diagnostic, Opened, can_skip_edition_check, edition_name, version};
pub use files::{EncodedFileSet, File, FileSet, Imports};
pub use generator::{PROTO3_OPTIONAL, SUPPORTS_EDITIONS, Support};

/// libprotoc's version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub major: i32,
    pub minor: i32,
    pub patch: i32,
    pub suffix: String,
}

/// Where a compiled file came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    /// The path it was read from: an include directory, as given, joined with its import name.
    Disk(PathBuf),
    /// One of the [`Compiler::source`]s.
    Source,
    /// One of the carried [`well_known_types`].
    WellKnownType,
}

/// Compiles protos, finding each file in the include directories, in order, then among the
/// in-memory sources, then among the carried well-known types: a schema's own copy of a file wins.
#[derive(Debug, Clone)]
pub struct Compiler {
    includes: Vec<PathBuf>,
    sources: Vec<(String, Vec<u8>)>,
    well_known_types: bool,
}

impl Default for Compiler {
    fn default() -> Self {
        Self::new()
    }
}

impl Compiler {
    /// A compiler with no include directory or source, which carries the well-known types.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            includes: Vec::new(),
            sources: Vec::new(),
            well_known_types: true,
        }
    }

    /// Finds files in `dir`, after the include directories before it.
    pub fn include(&mut self, dir: impl Into<PathBuf>) -> &mut Self {
        self.includes.push(dir.into());
        self
    }

    /// Serves `content` as the file `name`, after the include directories.
    pub fn source(&mut self, name: impl Into<String>, content: impl Into<Vec<u8>>) -> &mut Self {
        self.sources.push((name.into(), content.into()));
        self
    }

    /// Whether to carry the well-known types, `google/protobuf/**/*.proto`, which it does unless
    /// told otherwise.
    pub const fn well_known_types(&mut self, carry: bool) -> &mut Self {
        self.well_known_types = carry;
        self
    }

    /// Compiles the files `inputs`, by import name, and every file they import, as protoc does.
    ///
    /// # Errors
    ///
    /// When libprotoc fails to run at all, such as when it runs out of memory. The protos' own
    /// errors are in the output's [`Output::diagnostics`].
    pub fn compile<S: AsRef<str>>(&self, inputs: &[S]) -> Result<Output, String> {
        let mut origins = HashMap::new();
        let mut output = compile_with(inputs, &mut |name| self.open(name, &mut origins))?;
        output.origins = origins;
        Ok(output)
    }

    fn open(&self, name: &str, origins: &mut HashMap<String, Origin>) -> Opened {
        // Import names are relative paths of plain components, as protoc's source tree requires.
        if !is_import_name(name) {
            return Opened::NotFound;
        }
        for include in &self.includes {
            let path = include.join(name);
            match fs::read(&path) {
                Ok(content) => {
                    origins.insert(name.to_owned(), Origin::Disk(path));
                    return Opened::Found(content);
                }
                Err(error) if error.kind() == ErrorKind::NotFound || path.is_dir() => {}
                Err(error) => return Opened::Unreadable(format!("{}: {error}", path.display())),
            }
        }
        if let Some((_, content)) = self.sources.iter().find(|(source, _)| source == name) {
            origins.insert(name.to_owned(), Origin::Source);
            return Opened::Found(content.clone());
        }
        if self.well_known_types
            && let Some(source) = well_known_types::source(name)
        {
            origins.insert(name.to_owned(), Origin::WellKnownType);
            return Opened::Found(source.as_bytes().to_vec());
        }
        Opened::NotFound
    }
}

/// Compiles the files `inputs`, by import name, and every file they import, as protoc does,
/// reading each file with `open`, for callers that find files their own way.
///
/// # Errors
///
/// When libprotoc fails to run at all, such as when it runs out of memory. The protos' own errors
/// are in the output's [`Output::diagnostics`].
pub fn compile_with<S: AsRef<str>>(
    inputs: &[S],
    open: &mut dyn FnMut(&str) -> Opened,
) -> Result<Output, String> {
    let names: Vec<String> = inputs.iter().map(|name| name.as_ref().to_owned()).collect();
    let compilation = ffi::compile(&names, open)?;
    let files = if compilation.ok {
        Some(FileSet::decode(
            &compilation.retained,
            &compilation.stripped,
        )?)
    } else {
        None
    };
    Ok(Output {
        diagnostics: compilation.diagnostics,
        files,
        origins: HashMap::new(),
    })
}

/// What a compilation produced.
#[derive(Debug)]
pub struct Output {
    diagnostics: Vec<Diagnostic>,
    files: Option<FileSet>,
    origins: HashMap<String, Origin>,
}

impl Output {
    /// The errors and warnings, in the order libprotoc reported them.
    #[must_use]
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }

    /// The compiled files, or `None` when the protos have errors.
    #[must_use]
    pub const fn files(&self) -> Option<&FileSet> {
        self.files.as_ref()
    }

    /// The compiled files.
    ///
    /// # Errors
    ///
    /// The errors and warnings, when the protos have errors.
    pub fn into_files(self) -> Result<FileSet, Vec<Diagnostic>> {
        self.files.ok_or(self.diagnostics)
    }

    /// Where the file `name` came from, for a [`Compiler`]'s compilation.
    #[must_use]
    pub fn origin(&self, name: &str) -> Option<&Origin> {
        self.origins.get(name)
    }

    /// The paths of the files a [`Compiler`]'s compilation read from its include directories,
    /// those of a compilation that failed included, such as for a tool that watches them.
    pub fn disk_paths(&self) -> impl Iterator<Item = &Path> {
        self.origins.values().filter_map(|origin| match origin {
            Origin::Disk(path) => Some(path.as_path()),
            Origin::Source | Origin::WellKnownType => None,
        })
    }

    /// The path of the file `name` to show: where it was read from, or else its import name.
    #[must_use]
    pub fn display_path(&self, name: &str) -> String {
        match self.origins.get(name) {
            Some(Origin::Disk(path)) => path.display().to_string(),
            _ => name.to_owned(),
        }
    }

    /// `diagnostic` as protoc prints it, which editors recognize: `file:line:column: message`,
    /// with the path the file was read from and `warning: ` before the message of a warning.
    #[must_use]
    pub fn describe(&self, diagnostic: &Diagnostic) -> String {
        let kind = if diagnostic.warning { "warning: " } else { "" };
        if diagnostic.file.is_empty() {
            return format!("{kind}{}", diagnostic.message);
        }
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
        format!(
            "{}{location}: {kind}{}",
            self.display_path(&diagnostic.file),
            diagnostic.message
        )
    }
}

/// Whether `name` is a relative path of plain components joined with `/`.
fn is_import_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('\\')
        && name
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && !Path::new(name).is_absolute()
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn files_come_from_the_includes_then_the_sources_then_the_well_known_types() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("shared.proto"),
            "syntax = \"proto3\";\npackage disk;\nmessage Shared {}\n",
        )
        .unwrap();
        let output = Compiler::new()
            .include(dir.path())
            .source(
                "shared.proto",
                "syntax = \"proto3\";\npackage memory;\nmessage Shared {}\n",
            )
            .source(
                "app.proto",
                "syntax = \"proto3\";\nimport \"shared.proto\";\nimport \"google/protobuf/timestamp.proto\";\nmessage App { disk.Shared shared = 1; google.protobuf.Timestamp at = 2; }\n",
            )
            .compile(&["app.proto"])
            .unwrap();
        let files = output.files().unwrap();
        assert!(files.type_file(".disk.Shared").is_some());
        assert_eq!(
            output.origin("shared.proto"),
            Some(&Origin::Disk(dir.path().join("shared.proto")))
        );
        assert_eq!(output.origin("app.proto"), Some(&Origin::Source));
        assert_eq!(
            output.origin("google/protobuf/timestamp.proto"),
            Some(&Origin::WellKnownType)
        );

        let without = Compiler::new()
            .well_known_types(false)
            .source(
                "app.proto",
                "syntax = \"proto3\";\nimport \"google/protobuf/timestamp.proto\";\n",
            )
            .compile(&["app.proto"])
            .unwrap();
        assert!(without.files().is_none());
    }

    #[test]
    fn diagnostics_are_described_as_protoc_prints_them() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("bad.proto"),
            "syntax = \"proto3\";\nmessage Bad { int32 a = 1 }\n",
        )
        .unwrap();
        let output = Compiler::new()
            .include(dir.path())
            .compile(&["bad.proto"])
            .unwrap();
        let described: Vec<String> = output
            .diagnostics()
            .iter()
            .map(|diagnostic| output.describe(diagnostic))
            .collect();
        assert_eq!(
            described,
            [format!(
                "{}:2:27: Expected \";\".",
                dir.path().join("bad.proto").display()
            )]
        );
        assert!(output.into_files().is_err());
    }

    #[test]
    fn a_failed_compilation_lists_the_files_it_read() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("lib.proto"),
            "syntax = \"proto3\";\nmessage Lib {}\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("app.proto"),
            "syntax = \"proto3\";\nimport \"lib.proto\";\nimport \"google/protobuf/empty.proto\";\nmessage App { Missing m = 1; }\n",
        )
        .unwrap();
        let output = Compiler::new()
            .include(dir.path())
            .compile(&["app.proto"])
            .unwrap();
        assert!(output.files().is_none());
        let mut read: Vec<&Path> = output.disk_paths().collect();
        read.sort();
        assert_eq!(
            read,
            [dir.path().join("app.proto"), dir.path().join("lib.proto")]
        );
    }

    /// Option imports go to generators, as protoc sends them, in protoc's order: each file after
    /// its imports, then its option imports.
    #[test]
    fn closures_follow_protocs_order() {
        let output = Compiler::new()
            .source(
                "opts.proto",
                "edition = \"2024\";\npackage opts;\nimport \"google/protobuf/descriptor.proto\";\nextend google.protobuf.MessageOptions { string label = 50000; }\n",
            )
            .source(
                "lib.proto",
                "edition = \"2024\";\npackage lib;\nmessage Lib {}\n",
            )
            .source(
                "app.proto",
                "edition = \"2024\";\npackage app;\nimport \"lib.proto\";\nimport option \"opts.proto\";\nmessage App { option (opts.label) = \"app\"; lib.Lib lib = 1; }\n",
            )
            .compile(&["app.proto"])
            .unwrap();
        let files = output.files().unwrap();
        let names = |imports| -> Vec<&str> {
            files
                .closure(&["app.proto"], imports)
                .into_iter()
                .map(|file| file.name.as_str())
                .collect()
        };
        assert_eq!(
            names(Imports::WithOptionImports),
            [
                "lib.proto",
                "google/protobuf/descriptor.proto",
                "opts.proto",
                "app.proto"
            ]
        );
        assert_eq!(names(Imports::Regular), ["lib.proto", "app.proto"]);
    }

    /// Merged fields set what the files don't declare, and keep everything else they encode.
    #[test]
    fn merged_fields_add_to_the_files() {
        use prost::Message as _;

        let output = Compiler::new()
            .source(
                "a.proto",
                "syntax = \"proto3\";\npackage a;\noption java_package = \"com.a\";\nmessage A {}\n",
            )
            .source(
                "b.proto",
                "syntax = \"proto3\";\npackage b;\nimport \"a.proto\";\nmessage B { a.A a = 1; }\n",
            )
            .compile(&["b.proto"])
            .unwrap();
        let files = output.files().unwrap();
        let go_package = |file: &File| {
            descriptor::File {
                options: Some(descriptor::FileOptions {
                    go_package: Some(format!("example.com/{}", file.descriptor.package())),
                    ..descriptor::FileOptions::default()
                }),
                ..descriptor::File::default()
            }
            .encode_to_vec()
        };
        let merged = files
            .merged(|file| {
                if file.name == "a.proto" {
                    go_package(file)
                } else {
                    Vec::new()
                }
            })
            .unwrap();
        let a = merged.file("a.proto").unwrap();
        let options = a.descriptor.options.clone().unwrap();
        assert_eq!(options.go_package.as_deref(), Some("example.com/a"));
        assert_eq!(options.java_package.as_deref(), Some("com.a"));
        let original = files.file("a.proto").unwrap();
        assert!(a.retained.starts_with(&original.retained));
        assert!(a.stripped.starts_with(&original.stripped));
        assert_eq!(
            merged.file("b.proto").unwrap().retained,
            files.file("b.proto").unwrap().retained
        );
        assert!(
            merged
                .type_file(".a.A")
                .is_some_and(|file| file.name == "a.proto")
        );
        assert_eq!(
            merged
                .merged(|_| descriptor::File {
                    name: Some("same.proto".to_owned()),
                    ..descriptor::File::default()
                }
                .encode_to_vec())
                .unwrap_err(),
            "two files have the same name"
        );
    }

    #[test]
    fn generators_get_what_they_support() {
        let output = Compiler::new()
            .source(
                "editions.proto",
                "edition = \"2024\";\npackage e;\nmessage E {}\n",
            )
            .source(
                "optional.proto",
                "syntax = \"proto3\";\npackage o;\nmessage O { optional int32 a = 1; }\n",
            )
            .compile(&["editions.proto", "optional.proto"])
            .unwrap();
        let files = output.files().unwrap();
        let editions = Support {
            features: PROTO3_OPTIONAL | SUPPORTS_EDITIONS,
            minimum_edition: descriptor::EDITION_PROTO2,
            maximum_edition: 1001,
        };
        assert_eq!(
            files.check_support("g", editions, &["editions.proto", "optional.proto"]),
            Ok(())
        );
        let none = Support::default();
        let error = files
            .check_support("g", none, &["optional.proto"])
            .unwrap_err();
        assert_eq!(
            error,
            "optional.proto: is a proto3 file that contains optional fields, but code generator g \
             hasn't been updated to support optional fields in proto3. Please ask the owner of \
             this code generator to support proto3 optional."
        );
        let error = files
            .check_support("g", none, &["editions.proto"])
            .unwrap_err();
        assert!(error.starts_with("editions.proto: is an editions file"));
        let to_2023 = Support {
            maximum_edition: descriptor::EDITION_2023,
            ..editions
        };
        assert!(
            files
                .check_support("g", to_2023, &["editions.proto"])
                .unwrap_err()
                .ends_with("switch back to a maximum of edition 2023.")
        );
    }

    #[test]
    fn requests_send_the_generated_files_without_source_retention_options() {
        #[derive(Message)]
        struct Request {
            #[prost(string, repeated, tag = "1")]
            file_to_generate: Vec<String>,
            #[prost(bytes = "vec", repeated, tag = "15")]
            proto_file: Vec<Vec<u8>>,
            #[prost(bytes = "vec", repeated, tag = "17")]
            source_file_descriptors: Vec<Vec<u8>>,
        }
        use prost::Message;

        let output = Compiler::new()
            .source(
                "lib.proto",
                "syntax = \"proto3\";\npackage lib;\nmessage Lib {}\n",
            )
            .source(
                "app.proto",
                "syntax = \"proto3\";\npackage app;\nimport \"lib.proto\";\nmessage App { lib.Lib lib = 1; }\n",
            )
            .compile(&["app.proto"])
            .unwrap();
        let files = output.files().unwrap();
        let request = Request::decode(
            files
                .code_generator_request(&["app.proto"], None)
                .as_slice(),
        )
        .unwrap();
        let (lib, app) = (
            files.file("lib.proto").unwrap(),
            files.file("app.proto").unwrap(),
        );
        assert_eq!(request.file_to_generate, ["app.proto"]);
        assert_eq!(
            request.proto_file,
            [lib.retained.clone(), app.stripped.clone()]
        );
        assert_eq!(
            request.source_file_descriptors,
            std::slice::from_ref(&app.retained)
        );
    }
}
