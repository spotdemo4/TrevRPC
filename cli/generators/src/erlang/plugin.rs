//! The plugin protocol the Erlang family of generators shares, as `trevrpc_gen_plugin` has it: a
//! `CodeGeneratorRequest` in, and the `CodeGeneratorResponse` with the files a generator makes of
//! it, or its error.

use prost::Message;
use prost_types::compiler::code_generator_response;

use super::descriptor::Request;
use crate::{FEATURE_PROTO3_OPTIONAL, Response};

/// The features the responses declare: proto3 optional fields. Editions are not supported, so
/// protoc, and `trevrpc`, refuse editions files.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL;

/// A generated file: its name and content.
pub type File = (String, String);

/// The encoded `CodeGeneratorResponse` to an encoded `CodeGeneratorRequest`: the files of
/// `generator`, or its error, or the request's when it can't be decoded.
#[must_use]
pub fn generate(
    request: &[u8],
    generator: impl FnOnce(&Request) -> Result<Vec<File>, String>,
) -> Vec<u8> {
    let response = match Request::decode(request).and_then(|request| generator(&request)) {
        Ok(files) => Response {
            supported_features: Some(FEATURES),
            file: files
                .into_iter()
                .map(|(name, content)| code_generator_response::File {
                    name: Some(name),
                    content: Some(content),
                    ..code_generator_response::File::default()
                })
                .collect(),
            ..Response::default()
        },
        Err(error) => Response {
            error: Some(error),
            ..Response::default()
        },
    };
    response.encode_to_vec()
}

/// The value of the option `messages_only`, which writes gpb's message modules only, as the
/// plugins of the family read it: `true` without a value.
///
/// # Errors
///
/// A value other than `true` or `false`.
pub fn messages_only(value: Option<&str>) -> Result<bool, String> {
    match value {
        None | Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(value) => Err(format!(
            "invalid messages_only \"{value}\": expected true or false"
        )),
    }
}

/// The options of a plugin parameter, `name=value` pairs separated by commas: `defaults` with
/// each pair given to `option`, in order, which sets the pair's value or says why it is invalid.
/// `option` gets the name, and the value after the first `=`, or `None` for a pair without one.
///
/// # Errors
///
/// The first error of `option`.
pub fn options<T>(
    parameter: &str,
    defaults: T,
    mut option: impl FnMut(&mut T, &str, Option<&str>) -> Result<(), String>,
) -> Result<T, String> {
    let mut options = defaults;
    for pair in parameter.split(',').filter(|pair| !pair.is_empty()) {
        match pair.split_once('=') {
            Some((name, value)) => option(&mut options, name, Some(value))?,
            None => option(&mut options, pair, None)?,
        }
    }
    Ok(options)
}
