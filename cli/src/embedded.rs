//! The protos the binary carries, which schemas import without an include path for them. They
//! come after the import roots, so a schema's own copy of one of them wins.

// The well-known types (`google/protobuf/**/*.proto`) of the protobuf whose libprotoc compiles
// the protos, which build.rs lists, so that they always match the compiler.
include!(concat!(env!("OUT_DIR"), "/well_known_types.rs"));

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

/// The source of the carried proto `name`.
pub fn source(name: &str) -> Option<&'static str> {
    FILES
        .iter()
        .chain(WELL_KNOWN_TYPES)
        .find(|(file, _)| *file == name)
        .map(|(_, source)| *source)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carries_the_well_known_types_and_trevrpc_options() {
        for name in [
            "google/protobuf/descriptor.proto",
            "google/protobuf/timestamp.proto",
            "google/protobuf/compiler/plugin.proto",
            "trevrpc/options.proto",
            "buf/validate/validate.proto",
        ] {
            assert!(source(name).is_some(), "{name}");
        }
        assert!(source("google/protobuf/nonexistent.proto").is_none());
    }
}
