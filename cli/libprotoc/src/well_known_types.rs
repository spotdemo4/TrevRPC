//! The well-known types (`google/protobuf/**/*.proto`) of the protobuf whose libprotoc the crate
//! links, which build.rs lists, so that they always match the compiler.

include!(concat!(env!("OUT_DIR"), "/well_known_types.rs"));

/// The source of the well-known type `name`, such as `google/protobuf/timestamp.proto`.
#[must_use]
pub fn source(name: &str) -> Option<&'static str> {
    WELL_KNOWN_TYPES
        .iter()
        .find(|(file, _)| *file == name)
        .map(|(_, source)| *source)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carries_every_well_known_type() {
        for name in [
            "google/protobuf/descriptor.proto",
            "google/protobuf/timestamp.proto",
            "google/protobuf/compiler/plugin.proto",
        ] {
            assert!(source(name).is_some(), "{name}");
        }
        assert!(source("google/protobuf/nonexistent.proto").is_none());
        assert!(
            WELL_KNOWN_TYPES
                .windows(2)
                .all(|pair| matches!(pair, [a, b] if a.0 < b.0))
        );
    }
}
