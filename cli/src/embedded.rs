//! The protos the binary carries, which schemas import without an include path for them.

use protox::Error;
use protox::file::{File, FileResolver};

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
