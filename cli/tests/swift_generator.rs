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
    Case::ok("shapes", "shapes", &[]),
    Case::ok("shapes-public", "shapes", &["Visibility=Public"]),
    Case::ok("shapes-package", "shapes", &["Visibility=package"]),
    Case::ok("shapes-internal", "shapes", &["Visibility=INTERNAL"]),
    // Lower-cased as Swift lower-cases: the Kelvin sign is a k.
    Case::ok("shapes-kelvin", "shapes", &["Visibility=pac\u{212a}age"]),
    // Parameters are trimmed of whitespace, and the last of a key wins; the header quotes the
    // parameter as it came.
    Case::ok(
        "shapes-trimmed",
        "shapes",
        &[" Visibility = public\u{3000}", "Visibility=package\t"],
    ),
    Case::ok("options", "options", &[]),
    // Edition 2023, proto2 groups and proto3 optional fields.
    Case::ok("editions", "editions", &[]),
    // Services whose file imports buf/validate/validate.proto, directly or through another file,
    // carry the descriptors of the file and every file it imports; one that imports neither
    // doesn't.
    Case::ok("validated", "validated", &[]),
    Case::ok("mappings", "mappings", &["ProtoPathModuleMappings=ok.txt"]),
    Case::ok(
        "mappings-public",
        "mappings",
        &["Visibility=public", "ProtoPathModuleMappings=ok.txt"],
    ),
    Case::ok(
        "mappings-sorting",
        "mappings",
        &["ProtoPathModuleMappings=sorting.txt"],
    ),
    Case::ok("mappings-none", "mappings", &[]),
    Case::ok(
        "mappings-wkt",
        "mappings",
        &["ProtoPathModuleMappings=wkt.txt"],
    ),
    Case::ok(
        "mappings-empty",
        "mappings",
        &["ProtoPathModuleMappings=empty.txt"],
    ),
    Case::ok(
        "mappings-blank",
        "mappings",
        &["ProtoPathModuleMappings=blank.txt"],
    ),
    Case::ok(
        "mappings-bom",
        "mappings",
        &["ProtoPathModuleMappings=bom.txt"],
    ),
    // The last mappings win.
    Case::ok(
        "mappings-twice",
        "mappings",
        &[
            "ProtoPathModuleMappings=ok.txt",
            "ProtoPathModuleMappings=bom.txt",
        ],
    ),
    // Named as protoc-gen-swift names its files. plain/, local/ and dep/pub*.proto have no services,
    // and get files only with EmptyFiles.
    Case::ok(
        "mappings-underscores",
        "mappings",
        &["FileNaming=PathToUnderscores"],
    ),
    Case::ok(
        "mappings-underscores-empty",
        "mappings",
        &["FileNaming=path_to_underscores", "EmptyFiles=true"],
    ),
    Case::ok(
        "mappings-drop-path",
        "mappings",
        &["FileNaming=DropPath", "EmptyFiles=false"],
    ),
    Case::ok(
        "mappings-full-path-empty",
        "mappings",
        &["FileNaming=fullpath", "EmptyFiles=TRUE"],
    ),
    Case::fails(
        "error-unknown-parameter",
        "shapes",
        &["UseAccessLevelOnImports=true"],
        "unknown parameter UseAccessLevelOnImports",
    ),
    Case::fails(
        "error-file-naming",
        "shapes",
        &["FileNaming=Flat"],
        "unknown FileNaming Flat",
    ),
    Case::fails(
        "error-empty-files",
        "shapes",
        &["EmptyFiles=yes"],
        "unknown EmptyFiles yes",
    ),
    Case::fails(
        "error-parameter-case",
        "shapes",
        &["visibility=public"],
        "unknown parameter visibility",
    ),
    Case::fails(
        "error-key-only",
        "shapes",
        &["Visibility=public", "Public"],
        "unknown parameter Public",
    ),
    Case::fails(
        "error-visibility",
        "shapes",
        &["Visibility=open"],
        "unknown Visibility open",
    ),
    Case::fails(
        "error-visibility-empty",
        "shapes",
        &["Visibility"],
        "unknown Visibility ",
    ),
    // Parameters are read in order: the first bad one fails.
    Case::fails(
        "error-visibility-first",
        "mappings",
        &[
            "Visibility=fileprivate",
            "ProtoPathModuleMappings=missing.txt",
        ],
        "unknown Visibility fileprivate",
    ),
    Case::fails(
        "error-mappings-missing",
        "mappings",
        &[
            "ProtoPathModuleMappings=it's \"missing\"\\.txt",
            "Visibility=fileprivate",
        ],
        "failToOpen(path: \"it\\'s \\\"missing\\\"\\\\.txt\")",
    ),
    Case::fails(
        "error-mappings-empty-path",
        "mappings",
        &["ProtoPathModuleMappings="],
        "failToOpen(path: \"\")",
    ),
    Case::fails(
        "error-mappings-directory",
        "mappings",
        &["ProtoPathModuleMappings=dep"],
        "failToOpen(path: \"dep\")",
    ),
    Case::fails(
        "error-mappings-bad-utf8",
        "mappings",
        &["ProtoPathModuleMappings=bad-utf8.txt"],
        "failToOpen(path: \"bad-utf8.txt\")",
    ),
    Case::fails(
        "error-mappings-no-module",
        "mappings",
        &["ProtoPathModuleMappings=no-module.txt"],
        "entryMissingModuleName(mappingIndex: 1)",
    ),
    Case::fails(
        "error-mappings-no-paths",
        "mappings",
        &["ProtoPathModuleMappings=no-paths.txt"],
        "entryHasNoProtoPaths(mappingIndex: 0)",
    ),
    Case::fails(
        "error-mappings-duplicate",
        "mappings",
        &["ProtoPathModuleMappings=duplicate.txt"],
        "duplicateProtoPathMapping(path: \"dep/dep.proto\"",
    ),
    Case::fails(
        "error-mappings-wkt",
        "mappings",
        &["ProtoPathModuleMappings=wkt-remap.txt"],
        "firstModule: \"SwiftProtobuf\", secondModule: \"Mine\"",
    ),
    Case::fails(
        "error-mappings-unknown-field",
        "mappings",
        &["ProtoPathModuleMappings=unknown-field.txt"],
        "unknownField",
    ),
    Case::fails(
        "error-mappings-unknown-number",
        "mappings",
        &["ProtoPathModuleMappings=unknown-number.txt"],
        "unknownField",
    ),
    Case::fails(
        "error-mappings-extension",
        "mappings",
        &["ProtoPathModuleMappings=extension.txt"],
        "unknownField",
    ),
    Case::fails(
        "error-mappings-escape",
        "mappings",
        &["ProtoPathModuleMappings=malformed-escape.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-unterminated",
        "mappings",
        &["ProtoPathModuleMappings=malformed-unterminated.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-colon",
        "mappings",
        &["ProtoPathModuleMappings=malformed-colon.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-zero",
        "mappings",
        &["ProtoPathModuleMappings=malformed-zero.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-long-number",
        "mappings",
        &["ProtoPathModuleMappings=malformed-long.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-utf8-escape",
        "mappings",
        &["ProtoPathModuleMappings=malformed-utf8-escape.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-unclosed",
        "mappings",
        &["ProtoPathModuleMappings=malformed-unclosed.txt"],
        "malformedText",
    ),
    Case::fails(
        "error-mappings-duplicate-module-name",
        "mappings",
        &["ProtoPathModuleMappings=duplicate-module-name.txt"],
        "A singular field occurred more than once in the same message.",
    ),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "errs.S.Bad: request_delivery requires a client-streaming or bidirectional method",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "errs.S.Bad: response_delivery requires a server-streaming or bidirectional method",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "errs.S.Bad: priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "errs.S.Upload: early_data requires a unary or server-streaming method",
    ),
    Case::fails(
        "error-order",
        "errors/order",
        &[],
        "errs.Second.Delivery: response_delivery requires",
    ),
    Case::fails(
        "error-files",
        "errors/files",
        &[],
        "errs.a.A.Urgency: priority urgency 10 is above 7",
    ),
];

#[test]
#[ignore = "needs TREVRPC_SWIFT_PLUGIN, the protoc-gen-trevrpc-swift to test"]
fn protoc_gen_trevrpc_swift_writes_the_expected_files_and_errors() {
    SWIFT.check_expected();
}
