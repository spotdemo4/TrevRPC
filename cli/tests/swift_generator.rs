//! `protoc-gen-trevrpc-swift`, as `trevrpc` runs it, on every proto of `tests/swift` with each set
//! of options, against the files and errors of `tests/swift/expected`: a change to the plugin's
//! output must change them too.
//!
//! `TREVRPC_SWIFT_PLUGIN` names the plugin's executable; the Nix checks build it from
//! `trevrpc-swift`, and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-swift)/bin/protoc-gen-trevrpc-swift
//! TREVRPC_SWIFT_PLUGIN=$plugin cargo test -p trevrpc-cli --test swift_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const SWIFT: Generator = Generator {
    name: "trevrpc-swift",
    corpus: "swift",
    variable: "TREVRPC_SWIFT_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    Case {
        name: "shapes",
        dir: "shapes",
        options: &[],
        error: None,
    },
    Case {
        name: "shapes-public",
        dir: "shapes",
        options: &["Visibility=Public"],
        error: None,
    },
    Case {
        name: "shapes-package",
        dir: "shapes",
        options: &["Visibility=package"],
        error: None,
    },
    Case {
        name: "shapes-internal",
        dir: "shapes",
        options: &["Visibility=INTERNAL"],
        error: None,
    },
    // Lower-cased as Swift lower-cases: the Kelvin sign is a k.
    Case {
        name: "shapes-kelvin",
        dir: "shapes",
        options: &["Visibility=pac\u{212a}age"],
        error: None,
    },
    // Parameters are trimmed of whitespace, and the last of a key wins; the header quotes the
    // parameter as it came.
    Case {
        name: "shapes-trimmed",
        dir: "shapes",
        options: &[" Visibility = public\u{3000}", "Visibility=package\t"],
        error: None,
    },
    Case {
        name: "options",
        dir: "options",
        options: &[],
        error: None,
    },
    // Edition 2023, proto2 groups and proto3 optional fields.
    Case {
        name: "editions",
        dir: "editions",
        options: &[],
        error: None,
    },
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // carry the descriptors of the file and every file it imports; one that imports neither
    // doesn't.
    Case {
        name: "validated",
        dir: "validated",
        options: &[],
        error: None,
    },
    Case {
        name: "mappings",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=ok.txt"],
        error: None,
    },
    Case {
        name: "mappings-public",
        dir: "mappings",
        options: &["Visibility=public", "ProtoPathModuleMappings=ok.txt"],
        error: None,
    },
    Case {
        name: "mappings-sorting",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=sorting.txt"],
        error: None,
    },
    Case {
        name: "mappings-none",
        dir: "mappings",
        options: &[],
        error: None,
    },
    Case {
        name: "mappings-wkt",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=wkt.txt"],
        error: None,
    },
    Case {
        name: "mappings-empty",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=empty.txt"],
        error: None,
    },
    Case {
        name: "mappings-blank",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=blank.txt"],
        error: None,
    },
    Case {
        name: "mappings-bom",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=bom.txt"],
        error: None,
    },
    // The last mappings win.
    Case {
        name: "mappings-twice",
        dir: "mappings",
        options: &[
            "ProtoPathModuleMappings=ok.txt",
            "ProtoPathModuleMappings=bom.txt",
        ],
        error: None,
    },
    // Named as protoc-gen-swift names its files. plain/, local/ and dep/pub*.proto have no services,
    // and get files only with EmptyFiles.
    Case {
        name: "mappings-underscores",
        dir: "mappings",
        options: &["FileNaming=PathToUnderscores"],
        error: None,
    },
    Case {
        name: "mappings-underscores-empty",
        dir: "mappings",
        options: &["FileNaming=path_to_underscores", "EmptyFiles=true"],
        error: None,
    },
    Case {
        name: "mappings-drop-path",
        dir: "mappings",
        options: &["FileNaming=DropPath", "EmptyFiles=false"],
        error: None,
    },
    Case {
        name: "mappings-full-path-empty",
        dir: "mappings",
        options: &["FileNaming=fullpath", "EmptyFiles=TRUE"],
        error: None,
    },
    Case {
        name: "error-unknown-parameter",
        dir: "shapes",
        options: &["UseAccessLevelOnImports=true"],
        error: Some("unknown parameter UseAccessLevelOnImports"),
    },
    Case {
        name: "error-file-naming",
        dir: "shapes",
        options: &["FileNaming=Flat"],
        error: Some("unknown FileNaming Flat"),
    },
    Case {
        name: "error-empty-files",
        dir: "shapes",
        options: &["EmptyFiles=yes"],
        error: Some("unknown EmptyFiles yes"),
    },
    Case {
        name: "error-parameter-case",
        dir: "shapes",
        options: &["visibility=public"],
        error: Some("unknown parameter visibility"),
    },
    Case {
        name: "error-key-only",
        dir: "shapes",
        options: &["Visibility=public", "Public"],
        error: Some("unknown parameter Public"),
    },
    Case {
        name: "error-visibility",
        dir: "shapes",
        options: &["Visibility=open"],
        error: Some("unknown Visibility open"),
    },
    Case {
        name: "error-visibility-empty",
        dir: "shapes",
        options: &["Visibility"],
        error: Some("unknown Visibility "),
    },
    // Parameters are read in order: the first bad one fails.
    Case {
        name: "error-visibility-first",
        dir: "mappings",
        options: &[
            "Visibility=fileprivate",
            "ProtoPathModuleMappings=missing.txt",
        ],
        error: Some("unknown Visibility fileprivate"),
    },
    Case {
        name: "error-mappings-missing",
        dir: "mappings",
        options: &[
            "ProtoPathModuleMappings=it's \"missing\"\\.txt",
            "Visibility=fileprivate",
        ],
        error: Some("failToOpen(path: \"it\\'s \\\"missing\\\"\\\\.txt\")"),
    },
    Case {
        name: "error-mappings-empty-path",
        dir: "mappings",
        options: &["ProtoPathModuleMappings="],
        error: Some("failToOpen(path: \"\")"),
    },
    Case {
        name: "error-mappings-directory",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=dep"],
        error: Some("failToOpen(path: \"dep\")"),
    },
    Case {
        name: "error-mappings-bad-utf8",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=bad-utf8.txt"],
        error: Some("failToOpen(path: \"bad-utf8.txt\")"),
    },
    Case {
        name: "error-mappings-no-module",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=no-module.txt"],
        error: Some("entryMissingModuleName(mappingIndex: 1)"),
    },
    Case {
        name: "error-mappings-no-paths",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=no-paths.txt"],
        error: Some("entryHasNoProtoPaths(mappingIndex: 0)"),
    },
    Case {
        name: "error-mappings-duplicate",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=duplicate.txt"],
        error: Some("duplicateProtoPathMapping(path: \"dep/dep.proto\""),
    },
    Case {
        name: "error-mappings-wkt",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=wkt-remap.txt"],
        error: Some("firstModule: \"SwiftProtobuf\", secondModule: \"Mine\""),
    },
    Case {
        name: "error-mappings-unknown-field",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=unknown-field.txt"],
        error: Some("unknownField"),
    },
    Case {
        name: "error-mappings-unknown-number",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=unknown-number.txt"],
        error: Some("unknownField"),
    },
    Case {
        name: "error-mappings-extension",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=extension.txt"],
        error: Some("unknownField"),
    },
    Case {
        name: "error-mappings-escape",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-escape.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-unterminated",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-unterminated.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-colon",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-colon.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-zero",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-zero.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-long-number",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-long.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-utf8-escape",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-utf8-escape.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-unclosed",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=malformed-unclosed.txt"],
        error: Some("malformedText"),
    },
    Case {
        name: "error-mappings-duplicate-module-name",
        dir: "mappings",
        options: &["ProtoPathModuleMappings=duplicate-module-name.txt"],
        error: Some("A singular field occurred more than once in the same message."),
    },
    Case {
        name: "error-request-delivery",
        dir: "errors/request_delivery",
        options: &[],
        error: Some(
            "errs.S.Bad: request_delivery requires a client-streaming or bidirectional method",
        ),
    },
    Case {
        name: "error-response-delivery",
        dir: "errors/response_delivery",
        options: &[],
        error: Some(
            "errs.S.Bad: response_delivery requires a server-streaming or bidirectional method",
        ),
    },
    Case {
        name: "error-urgency",
        dir: "errors/urgency",
        options: &[],
        error: Some("errs.S.Bad: priority urgency 8 is above 7"),
    },
    Case {
        name: "error-order",
        dir: "errors/order",
        options: &[],
        error: Some("errs.Second.Delivery: response_delivery requires"),
    },
    Case {
        name: "error-files",
        dir: "errors/files",
        options: &[],
        error: Some("errs.a.A.Urgency: priority urgency 10 is above 7"),
    },
];

#[test]
#[ignore = "needs TREVRPC_SWIFT_PLUGIN, the protoc-gen-trevrpc-swift to test"]
fn protoc_gen_trevrpc_swift_writes_the_expected_files_and_errors() {
    SWIFT.check_expected();
}
