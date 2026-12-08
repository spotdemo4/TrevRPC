//! Generators of the service code of each language, ported from their plugins into this binary.
//! Each takes an encoded `CodeGeneratorRequest` and returns an encoded `CodeGeneratorResponse`,
//! with the output of the plugin it replaces.

pub mod go;
mod schema;
