//! The files each generator generates, which differ between the protobuf runtimes: buf leaves them
//! to `include_imports` in every user's `buf.gen.yaml`.

use std::collections::{BTreeSet, HashSet};

use crate::compile::{Schema, SchemaFile};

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

/// Which imports a closure follows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Follow {
    /// `import`s only: those generated code depends on.
    Imports,
    /// `import`s and `import option`s, as protoc sends generators the files.
    AllImports,
}

/// Whether `name` is one of the well-known types, which the protobuf runtimes ship.
fn is_well_known(name: &str) -> bool {
    name.starts_with("google/protobuf/")
}

/// The names of the files `scope` generates, each after the files it imports.
pub fn select(schema: &Schema, scope: Scope) -> Vec<String> {
    let own = schema
        .files()
        .iter()
        .filter(|file| file.own)
        .map(|file| file.name.clone());
    let selected: BTreeSet<String> = match scope {
        Scope::Own => own.collect(),
        Scope::Used => used(schema, own),
        Scope::Imports | Scope::All => {
            let own: Vec<String> = own.collect();
            follow(schema, &own, Follow::Imports)
                .into_iter()
                .filter(|file| file.own || scope == Scope::All || !is_well_known(&file.name))
                .map(|file| file.name.clone())
                .collect()
        }
    };
    let mut selected: Vec<String> = selected.into_iter().collect();
    selected.sort_by_key(|name| schema.position(name));
    selected
}

/// The files `names` and every file they import, for options too, each after the files it
/// imports: the files protoc sends a generator, in its order.
pub fn closure<'a>(schema: &'a Schema, names: &[String]) -> Vec<&'a SchemaFile> {
    follow(schema, names, Follow::AllImports)
}

/// The files `names` and the files they import as `follow` says, in the order of protoc's
/// `CommandLineInterface::GetTransitiveDependencies`: each file after its imports, then its
/// option imports, in the order it lists them.
fn follow<'a>(schema: &'a Schema, names: &[String], follow: Follow) -> Vec<&'a SchemaFile> {
    fn visit<'a>(
        schema: &'a Schema,
        name: &str,
        follow: Follow,
        seen: &mut HashSet<String>,
        order: &mut Vec<&'a SchemaFile>,
    ) {
        let Some(file) = schema.file(name) else {
            return;
        };
        if !seen.insert(file.name.clone()) {
            return;
        }
        for dependency in &file.descriptor.dependency {
            visit(schema, dependency, follow, seen, order);
        }
        if follow == Follow::AllImports {
            for dependency in &file.descriptor.option_dependency {
                visit(schema, dependency, follow, seen, order);
            }
        }
        order.push(file);
    }

    let mut seen = HashSet::new();
    let mut order = Vec::new();
    for name in names {
        visit(schema, name, follow, &mut seen, &mut order);
    }
    order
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
        let Some(file) = schema.file(&name) else {
            continue;
        };
        pending.extend(
            file.descriptor
                .referenced_types()
                .into_iter()
                .filter_map(|type_name| schema.type_file(type_name))
                .map(|file| file.name.clone())
                .filter(|name| !is_well_known(name) && !selected.contains(name)),
        );
    }
    selected
}

/// Whether any of the files `names` has a proto3 `optional` field, which a generator must declare
/// support for, as protoc requires.
pub fn uses_proto3_optional(schema: &Schema, names: &[String]) -> bool {
    names
        .iter()
        .filter_map(|name| schema.file(name))
        .any(|file| file.descriptor.has_proto3_optional())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::compile::compile;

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
        let schema = compile(&[app], &[vendor]).unwrap();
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
        let schema = compile(&[dir.path().join("app.proto")], &[dir.path().to_path_buf()]).unwrap();
        let sent: Vec<&str> = closure(&schema, &["app.proto".to_owned()])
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
    fn detects_proto3_optional_fields() {
        let (_dir, schema) = schema();
        assert!(uses_proto3_optional(&schema, &["app.proto".to_owned()]));
        assert!(!uses_proto3_optional(
            &schema,
            &["lib/shared.proto".to_owned()]
        ));
    }
}
