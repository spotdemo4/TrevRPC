//! The protos the binary carries besides the well-known types, which libprotoc carries: schemas
//! import them without an include path for them. They come after the import roots, so a schema's
//! own copy of one of them wins.

/// The carried protos by import name: `TrevRPC`'s schema options, and protovalidate's rules, which
/// the request validation of every runtime reads.
pub const FILES: [(&str, &str); 2] = [
    (
        "trevrpc/options.proto",
        include_str!("../../proto/trevrpc/options.proto"),
    ),
    (
        "buf/validate/validate.proto",
        include_str!("../../interop/proto/buf/validate/validate.proto"),
    ),
];

/// The buf Schema Registry modules whose files are the carried ones, which a schema needn't depend
/// on.
pub const MODULES: [&str; 2] = [
    "buf.build/trevrpc/trevrpc",
    "buf.build/bufbuild/protovalidate",
];
