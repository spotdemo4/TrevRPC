//! File options that `trevrpc` gives the protos that don't declare them, as buf's managed mode
//! gives them: `go_package_prefix` for Go, and `java_package_prefix` and `java_multiple_files` for
//! Kotlin. They are options of their language, which `trevrpc` takes rather than passing them on:
//! the language's generators get them set in the files of their requests instead, the files of
//! deps included, so that every generator of the language agrees on the packages.
//!
//! Unlike managed mode, an option a proto declares always wins, so that a dep's published packages
//! stay where its code is: only the protos without it get it. The well-known types, whose code the
//! protobuf runtimes ship, are left alone, and `--descriptor-set-out` writes the protos as they are.

use libprotoc::descriptor::{self, EDITION_2024};
use libprotoc::{File, FileSet};
use prost::Message;

use crate::scope::is_well_known;

/// A file option that a language's options can set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileOption {
    /// `go_package_prefix=PREFIX`: a proto without a `go_package` gets `PREFIX/<its directory>`,
    /// with a package name from its proto package, as managed mode names it.
    GoPackagePrefix,
    /// `java_package_prefix=PREFIX`: a proto without a `java_package` gets `PREFIX.<its package>`.
    JavaPackagePrefix,
    /// `java_multiple_files[=true|false]`: a proto without `java_multiple_files` gets it. Edition
    /// 2024 has no such option, so its files are left alone.
    JavaMultipleFiles,
}

impl FileOption {
    /// The option's key, as the language's options take it.
    pub const fn key(self) -> &'static str {
        match self {
            Self::GoPackagePrefix => "go_package_prefix",
            Self::JavaPackagePrefix => "java_package_prefix",
            Self::JavaMultipleFiles => "java_multiple_files",
        }
    }
}

/// The file options a language's options set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Defaults {
    go_package_prefix: Option<String>,
    java_package_prefix: Option<String>,
    java_multiple_files: Option<bool>,
}

impl Defaults {
    /// The file options among `options` that the language `language` takes, `accepted`, and its
    /// other options, in order. A later value of an option replaces an earlier one.
    pub fn take(
        language: &str,
        accepted: &[FileOption],
        options: &[String],
    ) -> Result<(Self, Vec<String>), String> {
        let mut defaults = Self::default();
        let mut rest = Vec::with_capacity(options.len());
        for option in options {
            let (key, value) = option
                .split_once('=')
                .map_or((option.as_str(), None), |(key, value)| (key, Some(value)));
            let Some(file_option) = accepted.iter().find(|accepted| accepted.key() == key) else {
                rest.push(option.clone());
                continue;
            };
            let invalid = |expected: &str| {
                format!("invalid {language} option {option:?}: expected {key}={expected}")
            };
            match file_option {
                FileOption::GoPackagePrefix => {
                    let prefix = value.unwrap_or_default().trim_end_matches('/');
                    if prefix.is_empty() {
                        return Err(invalid("an import path, such as example.com/app/gen"));
                    }
                    defaults.go_package_prefix = Some(prefix.to_owned());
                }
                FileOption::JavaPackagePrefix => {
                    let prefix = value.unwrap_or_default().trim_end_matches('.');
                    if prefix.is_empty() {
                        return Err(invalid("a Java package, such as com.example"));
                    }
                    defaults.java_package_prefix = Some(prefix.to_owned());
                }
                FileOption::JavaMultipleFiles => {
                    defaults.java_multiple_files = Some(match value {
                        None | Some("true") => true,
                        Some("false") => false,
                        Some(_) => return Err(invalid("true or java_multiple_files=false")),
                    });
                }
            }
        }
        Ok((defaults, rest))
    }

    /// `files` with these options given to the files that don't declare them, or `None` when they
    /// set none.
    pub fn apply(&self, files: &FileSet) -> Result<Option<FileSet>, String> {
        if *self == Self::default() {
            return Ok(None);
        }
        files
            .merged(|file| self.fields(file))
            .map(Some)
            .map_err(|error| format!("failed to set the file options: {error}"))
    }

    /// The encoded `FileDescriptorProto` fields that give `file` the options it doesn't declare.
    fn fields(&self, file: &File) -> Vec<u8> {
        if is_well_known(&file.name) {
            return Vec::new();
        }
        let declared = file.descriptor.options.clone().unwrap_or_default();
        let package = file
            .descriptor
            .package
            .as_deref()
            .filter(|package| !package.is_empty());
        let options = descriptor::FileOptions {
            go_package: self
                .go_package_prefix
                .as_deref()
                .filter(|_| declared.go_package.is_none())
                .map(|prefix| go_package(prefix, &file.name, package)),
            java_package: self
                .java_package_prefix
                .as_deref()
                .filter(|_| declared.java_package.is_none())
                .map(|prefix| match package {
                    Some(package) => format!("{prefix}.{package}"),
                    None => prefix.to_owned(),
                }),
            java_multiple_files: self.java_multiple_files.filter(|_| {
                declared.java_multiple_files.is_none()
                    && file.descriptor.effective_edition() < EDITION_2024
            }),
        };
        if options == descriptor::FileOptions::default() {
            return Vec::new();
        }
        descriptor::File {
            options: Some(options),
            ..descriptor::File::default()
        }
        .encode_to_vec()
    }
}

/// The files of a run with the file options of its generators given, merged once for each set of
/// options, which every generator of a language shares, rather than once for each generator.
pub struct Applied {
    sets: Vec<(Defaults, FileSet)>,
}

impl Applied {
    /// `files` with each of `defaults` given.
    pub fn new<'a>(
        files: &FileSet,
        defaults: impl IntoIterator<Item = &'a Defaults>,
    ) -> Result<Self, String> {
        let mut sets: Vec<(Defaults, FileSet)> = Vec::new();
        for defaults in defaults {
            if sets.iter().any(|(applied, _)| applied == defaults) {
                continue;
            }
            if let Some(set) = defaults.apply(files)? {
                sets.push((defaults.clone(), set));
            }
        }
        Ok(Self { sets })
    }

    /// The files with `defaults` given: `files` itself when they set none.
    pub fn files<'a>(&'a self, files: &'a FileSet, defaults: &Defaults) -> &'a FileSet {
        self.sets
            .iter()
            .find(|(applied, _)| applied == defaults)
            .map_or(files, |(_, set)| set)
    }
}

/// The `go_package` managed mode gives the proto named `name`, such as `acme/v1/a.proto`, of
/// `package`, under `prefix`: its import path, `prefix/acme/v1`, and with a package, the Go
/// package's name after a `;`, as buf names it: the package's last part, or its last two, joined,
/// when the last is a version, such as `v1`.
pub fn go_package(prefix: &str, name: &str, package: Option<&str>) -> String {
    let import_path = match name.rsplit_once('/') {
        Some((dir, _)) => format!("{prefix}/{dir}"),
        None => prefix.to_owned(),
    };
    let parts: Vec<&str> = package.unwrap_or_default().split('.').collect();
    let package_name = match parts.as_slice() {
        [.., parent, last] if is_version(last) => format!("{parent}{last}"),
        [.., last] if !last.is_empty() => (*last).to_owned(),
        _ => return import_path,
    };
    format!("{import_path};{package_name}")
}

/// Whether a package's part is a version, as buf's lint has them: `v1`, `v1beta1`, `v2alpha`,
/// `v1test`.
fn is_version(part: &str) -> bool {
    let Some(rest) = part.strip_prefix('v') else {
        return false;
    };
    let digits = rest
        .len()
        .saturating_sub(rest.trim_start_matches(|c: char| c.is_ascii_digit()).len());
    let (major, stability) = rest.split_at(digits);
    if major.is_empty() || major.starts_with('0') {
        return false;
    }
    let stability = stability.trim_end_matches(|c: char| c.is_ascii_digit());
    matches!(
        stability,
        "" | "alpha" | "beta" | "test" | "p1alpha" | "p1beta"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [FileOption; 3] = [
        FileOption::GoPackagePrefix,
        FileOption::JavaPackagePrefix,
        FileOption::JavaMultipleFiles,
    ];

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    #[test]
    fn the_language_takes_its_file_options_and_passes_on_the_others() {
        let (defaults, rest) = Defaults::take(
            "go",
            &[FileOption::GoPackagePrefix],
            &strings(&[
                "go_package_prefix=example.com/old",
                "paths=import",
                "go_package_prefix=example.com/gen/",
                "java_package_prefix=com",
            ]),
        )
        .unwrap();
        assert_eq!(
            defaults,
            Defaults {
                go_package_prefix: Some("example.com/gen".to_owned()),
                ..Defaults::default()
            }
        );
        assert_eq!(rest, strings(&["paths=import", "java_package_prefix=com"]));

        let (defaults, _) = Defaults::take(
            "kotlin",
            &ALL,
            &strings(&["java_package_prefix=com.acme.", "java_multiple_files"]),
        )
        .unwrap();
        assert_eq!(defaults.java_package_prefix.as_deref(), Some("com.acme"));
        assert_eq!(defaults.java_multiple_files, Some(true));

        let error = |option: &str| Defaults::take("kotlin", &ALL, &strings(&[option])).unwrap_err();
        assert_eq!(
            error("go_package_prefix"),
            "invalid kotlin option \"go_package_prefix\": expected go_package_prefix=an import \
             path, such as example.com/app/gen"
        );
        assert!(error("java_package_prefix=.").contains("expected java_package_prefix=a Java"));
        assert!(
            error("java_multiple_files=yes")
                .contains("expected java_multiple_files=true or java_multiple_files=false")
        );
    }

    #[test]
    fn go_packages_are_named_as_managed_mode_names_them() {
        let path = "example.com/gen/a";
        let go_package =
            |package: Option<&str>| go_package("example.com/gen", "a/b.proto", package);
        assert_eq!(go_package(Some("auth.v1")), format!("{path};authv1"));
        assert_eq!(
            go_package(Some("acme.auth.v2beta1")),
            format!("{path};authv2beta1")
        );
        assert_eq!(go_package(Some("acme.auth")), format!("{path};auth"));
        assert_eq!(go_package(Some("v1")), format!("{path};v1"));
        assert_eq!(go_package(None), path);
        assert_eq!(
            super::go_package("example.com/gen", "root.proto", Some("root")),
            "example.com/gen;root"
        );
        assert!(!is_version("v01") && !is_version("version") && !is_version("v"));
    }

    /// Only the options a file doesn't declare are set, and the well-known types and edition 2024's
    /// `java_multiple_files` are left alone.
    #[test]
    fn files_get_the_options_they_dont_declare() {
        let output = libprotoc::Compiler::new()
            .source(
                "acme/v1/bare.proto",
                "syntax = \"proto3\";\npackage acme.v1;\nimport \"google/protobuf/empty.proto\";\nimport \"own.proto\";\nimport \"modern.proto\";\n",
            )
            .source(
                "own.proto",
                "syntax = \"proto3\";\npackage own;\noption go_package = \"example.com/own\";\noption java_package = \"org.own\";\noption java_multiple_files = false;\n",
            )
            .source("modern.proto", "edition = \"2024\";\n")
            .compile(&["acme/v1/bare.proto"])
            .unwrap();
        let files = output.files().unwrap();
        let (defaults, _) = Defaults::take(
            "go",
            &ALL,
            &strings(&[
                "go_package_prefix=example.com/gen",
                "java_package_prefix=com",
                "java_multiple_files",
            ]),
        )
        .unwrap();
        let applied = defaults.apply(files).unwrap().unwrap();
        let options = |name: &str| {
            applied
                .file(name)
                .unwrap()
                .descriptor
                .options
                .clone()
                .unwrap_or_default()
        };
        assert_eq!(
            options("acme/v1/bare.proto"),
            descriptor::FileOptions {
                go_package: Some("example.com/gen/acme/v1;acmev1".to_owned()),
                java_package: Some("com.acme.v1".to_owned()),
                java_multiple_files: Some(true),
            }
        );
        assert_eq!(
            options("own.proto"),
            descriptor::FileOptions {
                go_package: Some("example.com/own".to_owned()),
                java_package: Some("org.own".to_owned()),
                java_multiple_files: Some(false),
            }
        );
        assert_eq!(
            options("modern.proto"),
            descriptor::FileOptions {
                go_package: Some("example.com/gen".to_owned()),
                java_package: Some("com".to_owned()),
                java_multiple_files: None,
            }
        );
        let empty = "google/protobuf/empty.proto";
        assert_eq!(
            applied.file(empty).unwrap().retained,
            files.file(empty).unwrap().retained
        );
        assert_eq!(Defaults::default().apply(files).unwrap().map(|_| ()), None);

        // Merged once per set of options, and not at all without options.
        let none = Defaults::default();
        let all = Applied::new(files, [&defaults, &none, &defaults]).unwrap();
        assert_eq!(all.sets.len(), 1);
        assert!(std::ptr::eq(all.files(files, &none), files));
        assert_eq!(
            all.files(files, &defaults)
                .file("acme/v1/bare.proto")
                .unwrap()
                .retained,
            applied.file("acme/v1/bare.proto").unwrap().retained
        );
    }
}
