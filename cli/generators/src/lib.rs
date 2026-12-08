#![forbid(unsafe_code)]
//! The service and client generators of the `TrevRPC` languages that the `trevrpc` code generator
//! carries, ported from their plugins. Each takes an encoded `CodeGeneratorRequest` and returns an encoded
//! `CodeGeneratorResponse`, as the plugin it replaces does.
//!
//! Each generator is a feature of its own. The crate builds for `wasm32-unknown-unknown` too:
//! `protoc-gen-trevrpc-go` runs the Go generator, the `go` feature alone, as WebAssembly (see
//! `wasm/`), so that a Go module that pins it runs this code. So the crate reads no files itself: a
//! generator that needs one, as the Swift generator's `ProtoPathModuleMappings` does, takes a
//! function that reads it.

#[cfg(feature = "elixir")]
pub mod elixir;
#[cfg(feature = "erlang")]
pub mod erlang;
#[cfg(feature = "gleam")]
pub mod gleam;
#[cfg(feature = "go")]
pub mod go;
#[cfg(feature = "js")]
pub mod js;
#[cfg(feature = "kotlin")]
pub mod kotlin;
#[cfg(feature = "py")]
pub mod py;
#[cfg(any(
    feature = "erlang",
    feature = "go",
    feature = "kotlin",
    feature = "py",
    feature = "swift"
))]
mod schema;
#[cfg(feature = "swift")]
pub mod swift;

use prost::Message;
use prost_types::compiler::code_generator_response;

/// `CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL`.
pub const FEATURE_PROTO3_OPTIONAL: u64 = 1;
/// `CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS`.
pub const FEATURE_SUPPORTS_EDITIONS: u64 = 2;
/// `Edition.EDITION_PROTO2`.
pub const EDITION_PROTO2: i32 = 998;
/// `Edition.EDITION_2023`.
pub const EDITION_2023: i32 = 1000;
/// `Edition.EDITION_2024`.
pub const EDITION_2024: i32 = 1001;
/// `Edition.EDITION_2026`.
pub const EDITION_2026: i32 = 1002;

/// A `CodeGeneratorResponse`, with the editions it supports, which `prost_types` lacks.
#[derive(Clone, PartialEq, Message)]
pub struct Response {
    #[prost(string, optional, tag = "1")]
    pub error: Option<String>,
    #[prost(uint64, optional, tag = "2")]
    pub supported_features: Option<u64>,
    #[prost(int32, optional, tag = "3")]
    pub minimum_edition: Option<i32>,
    #[prost(int32, optional, tag = "4")]
    pub maximum_edition: Option<i32>,
    #[prost(message, repeated, tag = "15")]
    pub file: Vec<code_generator_response::File>,
}
