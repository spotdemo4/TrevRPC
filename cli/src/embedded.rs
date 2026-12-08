//! The protos the binary carries, which schemas import without an include path for them.

use protox::Error;
use protox::file::{DescriptorSetFileResolver, File, FileResolver};

/// The well-known types (`google/protobuf/*.proto`), as protoc compiles them, with their comments:
/// protox can't parse current protobuf releases' `descriptor.proto`, and its own copies are older
/// and have none. `cli/wkt.nix` builds it, and `nix run .#sync-wkt` updates it.
const WELL_KNOWN_TYPES: &[u8] = include_bytes!("../proto/wkt.binpb");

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

/// Resolves the imports of [`FILES`]. It comes after the include paths, so a schema's own copy of
/// one of them wins.
#[derive(Debug, Default)]
pub struct EmbeddedFileResolver;

impl FileResolver for EmbeddedFileResolver {
    fn open_file(&self, name: &str) -> Result<File, Error> {
        match FILES.iter().find(|(file, _)| *file == name) {
            Some((file, source)) => File::from_source(file, source),
            None => Err(Error::file_not_found(name)),
        }
    }
}

/// Resolves the well-known types from [`WELL_KNOWN_TYPES`], after the include paths.
pub fn well_known_types() -> Result<DescriptorSetFileResolver, String> {
    DescriptorSetFileResolver::decode(WELL_KNOWN_TYPES)
        .map_err(|error| format!("failed to decode the built-in well-known types: {error}"))
}
