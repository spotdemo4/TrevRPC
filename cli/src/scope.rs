//! The files each generator generates, which differ between the protobuf runtimes: buf leaves them
//! to `include_imports` in every user's `buf.gen.yaml`.

use std::collections::BTreeSet;

use libprotoc::Imports;

use crate::compile::Schema;

/// The files a generator generates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// The files the inputs name.
    Own,
    /// The files the inputs name, and the imported files whose messages and enums they use,
    /// directly or through other files, but not the well-known types, which every protobuf runtime
    /// ships. Files imported only for their options, such as `trevrpc/options.proto`, are left
    /// out.
    Used,
    /// The files the inputs name, and every file they import, but not the well-known types. Files
    /// imported with `import option`, which generated code doesn't import, are left out.
    Imports,
    /// The files the inputs name, and every file they import, the well-known types included, but
    /// not those imported with `import option`.
    All,
}

impl Scope {
    /// Every scope, by the name `scope` of `[[plugin]]` and `--plugin-scope` take.
    pub const NAMES: [(&'static str, Self); 4] = [
        ("own", Self::Own),
        ("used", Self::Used),
        ("imports", Self::Imports),
        ("all", Self::All),
    ];

    /// The scope named `name`.
    pub fn parse(name: &str) -> Result<Self, String> {
        Self::NAMES
            .iter()
            .find(|(candidate, _)| *candidate == name)
            .map(|(_, scope)| *scope)
            .ok_or_else(|| {
                let names: Vec<String> = Self::NAMES
                    .iter()
                    .map(|(name, _)| format!("{name:?}"))
                    .collect();
                format!("unknown scope {name:?}: expected {}", names.join(", "))
            })
    }

    /// The scope's name.
    pub fn name(self) -> &'static str {
        Self::NAMES
            .iter()
            .find(|(_, scope)| *scope == self)
            .map_or("own", |(name, _)| name)
    }
}

/// Whether `name` is one of the well-known types, which the protobuf runtimes ship.
pub fn is_well_known(name: &str) -> bool {
    name.starts_with("google/protobuf/")
}

/// The names of the files `scope` generates, each after the files it imports.
pub fn select(schema: &Schema, scope: Scope) -> Vec<String> {
    let files = &schema.files;
    let own = files
        .files()
        .iter()
        .filter(|file| schema.is_own(&file.name))
        .map(|file| file.name.clone());
    let selected: BTreeSet<String> = match scope {
        Scope::Own => own.collect(),
        Scope::Used => used(schema, own),
        Scope::Imports | Scope::All => {
            let own: Vec<String> = own.collect();
            files
                .closure(&own, Imports::Regular)
                .into_iter()
                .filter(|file| {
                    schema.is_own(&file.name) || scope == Scope::All || !is_well_known(&file.name)
                })
                .map(|file| file.name.clone())
                .collect()
        }
    };
    let mut selected: Vec<String> = selected.into_iter().collect();
    selected.sort_by_key(|name| files.position(name));
    selected
}

/// The own files and the non-well-known files whose definitions they use, through any number of
/// files.
fn used(schema: &Schema, own: impl Iterator<Item = String>) -> BTreeSet<String> {
    let mut selected = BTreeSet::new();
    let mut pending: Vec<String> = own.collect();
    while let Some(name) = pending.pop() {
        if !selected.insert(name.clone()) {
            continue;
        }
        let Some(file) = schema.files.file(&name) else {
            continue;
        };
        pending.extend(
            file.descriptor
                .referenced_types()
                .into_iter()
                .filter_map(|type_name| schema.files.type_file(type_name))
                .map(|file| file.name.clone())
                .filter(|name| !is_well_known(name) && !selected.contains(name)),
        );
    }
    selected
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::compile::{Trace, compile};

    /// A schema whose `app.proto` uses a message of `shared.proto`, imports `unused.proto` without
    /// using it, and imports `trevrpc/options.proto` only for an option.
    fn schema() -> (tempfile::TempDir, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let app = dir.path().join("app");
        let vendor = dir.path().join("vendor");
        fs::create_dir_all(&app).unwrap();
        fs::create_dir_all(vendor.join("lib")).unwrap();
        fs::write(
            app.join("app.proto"),
            r#"syntax = "proto3";
package app;
import "lib/shared.proto";
import "lib/unused.proto";
import "trevrpc/options.proto";
import "google/protobuf/timestamp.proto";
service App {
  rpc Get(lib.Shared) returns (Reply) {
    option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE};
  }
}
message Reply {
  optional google.protobuf.Timestamp at = 1;
}
"#,
        )
        .unwrap();
        fs::write(
            vendor.join("lib/shared.proto"),
            "syntax = \"proto3\";\npackage lib;\nimport \"lib/deeper.proto\";\nmessage Shared { Deeper deeper = 1; }\n",
        )
        .unwrap();
        fs::write(
            vendor.join("lib/deeper.proto"),
            "syntax = \"proto3\";\npackage lib;\nenum Deeper { DEEPER_UNSPECIFIED = 0; }\n",
        )
        .unwrap();
        fs::write(
            vendor.join("lib/unused.proto"),
            "syntax = \"proto3\";\npackage lib;\nmessage Unused {}\n",
        )
        .unwrap();
        let schema = compile(&[app], &[vendor], &mut Trace::default()).unwrap();
        (dir, schema)
    }

    #[test]
    fn scopes_select_the_files_each_runtime_needs() {
        let (_dir, schema) = schema();
        assert_eq!(select(&schema, Scope::Own), ["app.proto"]);
        assert_eq!(
            select(&schema, Scope::Used),
            ["lib/deeper.proto", "lib/shared.proto", "app.proto"]
        );
        let imports = select(&schema, Scope::Imports);
        for name in [
            "lib/deeper.proto",
            "lib/shared.proto",
            "lib/unused.proto",
            "trevrpc/options.proto",
            "app.proto",
        ] {
            assert!(
                imports.iter().any(|file| file == name),
                "{name} in {imports:?}"
            );
        }
        assert!(!imports.iter().any(|file| is_well_known(file)));
        let all = select(&schema, Scope::All);
        assert!(
            all.iter()
                .any(|file| file == "google/protobuf/timestamp.proto")
        );
        assert!(
            all.iter()
                .any(|file| file == "google/protobuf/descriptor.proto")
        );
        assert_eq!(all.last().map(String::as_str), Some("app.proto"));
    }

    /// Files imported with `import option` go to generators, as protoc sends them, but aren't
    /// generated with the imports: generated code doesn't import them.
    #[test]
    fn option_imports_are_sent_but_not_generated() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("opts.proto"),
            r#"edition = "2024";
package opts;
import "google/protobuf/descriptor.proto";
extend google.protobuf.MessageOptions {
  string label = 50000;
}
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("app.proto"),
            r#"edition = "2024";
package app;
import option "opts.proto";
message App {
  option (opts.label) = "app";
}
"#,
        )
        .unwrap();
        let schema = compile(
            &[dir.path().join("app.proto")],
            &[dir.path().to_path_buf()],
            &mut Trace::default(),
        )
        .unwrap();
        let sent: Vec<&str> = schema
            .files
            .closure(&["app.proto"], Imports::WithOptionImports)
            .into_iter()
            .map(|file| file.name.as_str())
            .collect();
        assert_eq!(
            sent,
            [
                "google/protobuf/descriptor.proto",
                "opts.proto",
                "app.proto"
            ]
        );
        assert_eq!(select(&schema, Scope::Imports), ["app.proto"]);
        assert_eq!(select(&schema, Scope::All), ["app.proto"]);
    }

    #[test]
    fn generators_must_support_the_proto3_optional_fields_they_get() {
        let (_dir, schema) = schema();
        let none = libprotoc::Support::default();
        assert!(
            schema
                .files
                .check_support("g", none, &["app.proto"])
                .is_err()
        );
        assert!(
            schema
                .files
                .check_support("g", none, &["lib/shared.proto"])
                .is_ok()
        );
    }
}
