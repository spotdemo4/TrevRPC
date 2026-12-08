//! What protoc does around a code generator: the request it sends, and its checks of what the
//! generator declares it supports.

use prost::Message;

use crate::descriptor::{EDITION_2023, EDITION_PROTO3};
use crate::files::{FileSet, Imports};
use crate::{Version, can_skip_edition_check, edition_name, version};

/// `CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL`.
pub const PROTO3_OPTIONAL: u64 = 1;
/// `CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS`.
pub const SUPPORTS_EDITIONS: u64 = 2;

/// What a generator declares in its `CodeGeneratorResponse`: `supported_features`, and the
/// editions it supports when it supports any.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Support {
    pub features: u64,
    pub minimum_edition: i32,
    pub maximum_edition: i32,
}

/// A `CodeGeneratorRequest` whose files stay encoded.
#[derive(Clone, PartialEq, Message)]
struct EncodedRequest {
    #[prost(string, repeated, tag = "1")]
    file_to_generate: Vec<String>,
    #[prost(string, optional, tag = "2")]
    parameter: Option<String>,
    #[prost(message, optional, tag = "3")]
    compiler_version: Option<EncodedVersion>,
    #[prost(bytes = "vec", repeated, tag = "15")]
    proto_file: Vec<Vec<u8>>,
    #[prost(bytes = "vec", repeated, tag = "17")]
    source_file_descriptors: Vec<Vec<u8>>,
}

/// A `google.protobuf.compiler.Version`.
#[derive(Clone, PartialEq, Message)]
struct EncodedVersion {
    #[prost(int32, optional, tag = "1")]
    major: Option<i32>,
    #[prost(int32, optional, tag = "2")]
    minor: Option<i32>,
    #[prost(int32, optional, tag = "3")]
    patch: Option<i32>,
    #[prost(string, optional, tag = "4")]
    suffix: Option<String>,
}

impl From<Version> for EncodedVersion {
    fn from(version: Version) -> Self {
        Self {
            major: Some(version.major),
            minor: Some(version.minor),
            patch: Some(version.patch),
            suffix: Some(version.suffix),
        }
    }
}

impl FileSet {
    /// The encoded `CodeGeneratorRequest` that protoc sends a generator to generate `files`, as
    /// its `CommandLineInterface::CreateCodeGeneratorRequest` builds it: the files to generate and
    /// every file they import, for options too, each after its imports; the files to generate
    /// without their source-retention options, which `source_file_descriptors` keeps; JSON names,
    /// source info, and libprotoc's version.
    pub fn code_generator_request<S: AsRef<str>>(
        &self,
        files: &[S],
        parameter: Option<&str>,
    ) -> Vec<u8> {
        let generated = |name: &str| files.iter().any(|file| file.as_ref() == name);
        let closure = self.closure(files, Imports::WithOptionImports);
        EncodedRequest {
            file_to_generate: files.iter().map(|file| file.as_ref().to_owned()).collect(),
            parameter: parameter.map(str::to_owned),
            compiler_version: Some(version().into()),
            proto_file: closure
                .iter()
                .map(|file| {
                    if generated(&file.name) {
                        file.stripped.clone()
                    } else {
                        file.retained.clone()
                    }
                })
                .collect(),
            source_file_descriptors: closure
                .iter()
                .filter(|file| generated(&file.name))
                .map(|file| file.retained.clone())
                .collect(),
        }
        .encode_to_vec()
    }

    /// Fails as protoc fails a generator, named `generator` in the error, whose response declares
    /// `support`, when one of `files` needs more: proto3 optional fields, or an edition outside its
    /// range (protoc's `EnforceProto3OptionalSupport` and `EnforceEditionsSupport`).
    ///
    /// # Errors
    ///
    /// protoc's message for the first file the generator doesn't support.
    pub fn check_support<S: AsRef<str>>(
        &self,
        generator: &str,
        support: Support,
        files: &[S],
    ) -> Result<(), String> {
        for file in files.iter().filter_map(|file| self.file(file.as_ref())) {
            let name = &file.name;
            let edition = file.descriptor.effective_edition();
            if support.features & PROTO3_OPTIONAL == 0
                && edition == EDITION_PROTO3
                && file.descriptor.has_proto3_optional()
            {
                return Err(format!(
                    "{name}: is a proto3 file that contains optional fields, but code generator \
                     {generator} hasn't been updated to support optional fields in proto3. Please \
                     ask the owner of this code generator to support proto3 optional."
                ));
            }
            if edition < EDITION_2023 || can_skip_edition_check(name) {
                continue;
            }
            if support.features & SUPPORTS_EDITIONS == 0 {
                return Err(format!(
                    "{name}: is an editions file, but code generator {generator} hasn't been \
                     updated to support editions yet. Please ask the owner of this code generator \
                     to add support or switch back to proto2/proto3."
                ));
            }
            if edition < support.minimum_edition {
                return Err(format!(
                    "{name}: is a file using edition {}, which isn't supported by code generator \
                     {generator}. Please upgrade your file to at least edition {}.",
                    edition_name(edition),
                    edition_name(support.minimum_edition)
                ));
            }
            if edition > support.maximum_edition {
                return Err(format!(
                    "{name}: is a file using edition {}, which isn't supported by code generator \
                     {generator}. Please ask the owner of this code generator to add support or \
                     switch back to a maximum of edition {}.",
                    edition_name(edition),
                    edition_name(support.maximum_edition)
                ));
            }
        }
        Ok(())
    }
}
