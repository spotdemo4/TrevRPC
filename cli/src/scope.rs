//! The files each generator generates, which differ between the protobuf runtimes: buf leaves them
//! to `include_imports` in every user's `buf.gen.yaml`.

use std::collections::BTreeSet;

use prost_reflect::{ExtensionDescriptor, FileDescriptor, Kind, MessageDescriptor};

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
    /// The files the inputs name, and every file they import, but not the well-known types.
    Imports,
    /// The files the inputs name, and every file they import, the well-known types included.
    All,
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
            closure(schema, &own)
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

/// The files `names` and every file they import, each after the files it imports.
pub fn closure<'a>(schema: &'a Schema, names: &[String]) -> Vec<&'a SchemaFile> {
    let mut seen = BTreeSet::new();
    let mut pending: Vec<FileDescriptor> = names
        .iter()
        .filter_map(|name| schema.pool().get_file_by_name(name))
        .collect();
    while let Some(file) = pending.pop() {
        if seen.insert(file.name().to_owned()) {
            pending.extend(file.dependencies());
        }
    }
    schema
        .files()
        .iter()
        .filter(|file| seen.contains(&file.name))
        .collect()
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
        let Some(file) = schema.pool().get_file_by_name(&name) else {
            continue;
        };
        let mut referenced = BTreeSet::new();
        file_references(&file, &mut referenced);
        pending.extend(
            referenced
                .into_iter()
                .filter(|name| !is_well_known(name) && !selected.contains(name)),
        );
    }
    selected
}

/// Adds the files of the messages and enums that `file`'s definitions refer to.
fn file_references(file: &FileDescriptor, referenced: &mut BTreeSet<String>) {
    for message in file.messages() {
        message_references(&message, referenced);
    }
    for extension in file.extensions() {
        extension_references(&extension, referenced);
    }
    for service in file.services() {
        for method in service.methods() {
            referenced.insert(method.input().parent_file().name().to_owned());
            referenced.insert(method.output().parent_file().name().to_owned());
        }
    }
}

fn message_references(message: &MessageDescriptor, referenced: &mut BTreeSet<String>) {
    for field in message.fields() {
        kind_reference(&field.kind(), referenced);
    }
    for extension in message.child_extensions() {
        extension_references(&extension, referenced);
    }
    for nested in message.child_messages() {
        message_references(&nested, referenced);
    }
}

fn extension_references(extension: &ExtensionDescriptor, referenced: &mut BTreeSet<String>) {
    kind_reference(&extension.kind(), referenced);
    referenced.insert(
        extension
            .containing_message()
            .parent_file()
            .name()
            .to_owned(),
    );
}

fn kind_reference(kind: &Kind, referenced: &mut BTreeSet<String>) {
    match kind {
        Kind::Message(message) => {
            referenced.insert(message.parent_file().name().to_owned());
        }
        Kind::Enum(enumeration) => {
            referenced.insert(enumeration.parent_file().name().to_owned());
        }
        _ => {}
    }
}

/// Whether any of the files `names` has a proto3 `optional` field, which a generator must declare
/// support for, as protoc requires.
pub fn uses_proto3_optional(schema: &Schema, names: &[String]) -> bool {
    fn message_uses(message: &MessageDescriptor) -> bool {
        message
            .fields()
            .any(|field| field.field_descriptor_proto().proto3_optional())
            || message.child_messages().any(|nested| message_uses(&nested))
    }
    names
        .iter()
        .filter_map(|name| schema.pool().get_file_by_name(name))
        .any(|file| file.messages().any(|message| message_uses(&message)))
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
