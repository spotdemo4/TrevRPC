//! The message codecs of JavaScript and TypeScript code, next to protoc-gen-es's. Ported from
//! `protoc-gen-trevrpc-js`'s Node implementation on `@bufbuild/protoplugin`, with what it took from
//! protoplugin and protobuf-es: its options, errors, file names and content are that
//! implementation's, byte for byte, which `tests/js/expected` in the code generator holds. The
//! plugin (`trevrpc-js/protoc-gen-trevrpc-js`) now runs this generator as WebAssembly (see
//! `wasm/`), and the `trevrpc-cli-test` check compares the two.

mod codecs;
mod descriptor;
mod file;
mod paths;
mod registry;
mod text;

use std::collections::HashSet;

use prost::Message;
use prost_types::compiler::code_generator_response;

use crate::{
    EDITION_2026, EDITION_PROTO2, FEATURE_PROTO3_OPTIONAL, FEATURE_SUPPORTS_EDITIONS, Response,
};
use codecs::FileGenerator;
use descriptor::Request;
use file::{GeneratedFile, ImportStyle, edition_to_string};
use paths::{ImportExtension, MapImport, Pattern, RewriteImport};
use registry::Registry;

/// The features the generator's responses declare, as every protoplugin plugin's do.
pub const FEATURES: u64 = FEATURE_PROTO3_OPTIONAL | FEATURE_SUPPORTS_EDITIONS;
/// The oldest edition it supports, protobuf-es's `minimumEdition`.
pub const MINIMUM_EDITION: i32 = EDITION_PROTO2;
/// The latest edition it supports, protobuf-es's `maximumEdition`.
pub const MAXIMUM_EDITION: i32 = EDITION_2026;

/// The plugin's name, which the preamble and its errors carry.
const PLUGIN_NAME: &str = "protoc-gen-trevrpc-js";
/// The plugin's `package.json`, whose version the preamble carries. The release raises it with
/// the other runtimes'.
const PACKAGE_JSON: &str =
    include_str!("../../../../trevrpc-js/protoc-gen-trevrpc-js/package.json");

/// The plugin's version, `v` and the version of its `package.json`.
fn version() -> Result<String, String> {
    PACKAGE_JSON
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix("\"version\": \"")?
                .strip_suffix("\",")
        })
        .map(|version| format!("v{version}"))
        .ok_or_else(|| "no version in protoc-gen-trevrpc-js's package.json".to_owned())
}

/// Generates the codecs of the requested files: takes an encoded `CodeGeneratorRequest` and
/// returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// A request that can't be decoded, and the errors the plugin fails with, such as a bad option.
/// The plugin exits with them rather than putting them in its response, as protoplugin's
/// `runNodeJs` did, and so does `trevrpc` run as `protoc-gen-trevrpc-js`.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    let request = Request::decode(request).map_err(|error| error.to_string())?;
    let file = run(&request)?;
    Ok(Response {
        supported_features: Some(FEATURES),
        minimum_edition: Some(MINIMUM_EDITION),
        maximum_edition: Some(MAXIMUM_EDITION),
        file,
        ..Response::default()
    }
    .encode_to_vec())
}

/// What the generator generates for: JavaScript, TypeScript, or TypeScript declarations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Js,
    Ts,
    Dts,
}

/// protoplugin's options, which the plugin takes all of and no others: `parseParameter`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "protoplugin's options, a field each"
)]
pub struct Options {
    targets: Vec<Target>,
    ts_nocheck: bool,
    elide_plugin_version: bool,
    bootstrap_wkt: bool,
    rewrite_imports: Vec<RewriteImport>,
    map_imports: Vec<MapImport>,
    import_extension: ImportExtension,
    js_import_style: ImportStyle,
    keep_empty_files: bool,
    /// The parameter as the preamble shows it, without `rewrite_imports`.
    sanitized: String,
}

impl Options {
    fn parse(parameter: &str) -> Result<Self, String> {
        let mut options = Self {
            targets: vec![Target::Js, Target::Dts],
            ts_nocheck: false,
            elide_plugin_version: false,
            bootstrap_wkt: false,
            rewrite_imports: Vec::new(),
            map_imports: Vec::new(),
            import_extension: ImportExtension::None,
            js_import_style: ImportStyle::Module,
            keep_empty_files: false,
            sanitized: String::new(),
        };
        let mut raw_parameters = Vec::new();
        let raws: Vec<&str> = if parameter.is_empty() {
            Vec::new()
        } else {
            parameter.split(',').collect()
        };
        for raw in raws {
            let (key, value) = raw.split_once('=').unwrap_or((raw, ""));
            let invalid = || format!("invalid option \"{raw}\"");
            let flag = || match value {
                "true" | "1" => Ok(true),
                "false" | "0" => Ok(false),
                _ => Err(invalid()),
            };
            // Whether the option is left out of the preamble.
            let mut sanitize = false;
            match key {
                "target" => {
                    options.targets.clear();
                    for target in value.split('+') {
                        let target = match target {
                            "js" => Target::Js,
                            "ts" => Target::Ts,
                            "dts" => Target::Dts,
                            _ => return Err(invalid()),
                        };
                        if !options.targets.contains(&target) {
                            options.targets.push(target);
                        }
                    }
                }
                "ts_nocheck" => options.ts_nocheck = flag()?,
                "elide_plugin_version" => options.elide_plugin_version = flag()?,
                "bootstrap_wkt" => options.bootstrap_wkt = flag()?,
                "rewrite_imports" => {
                    let (pattern, target) = value.split_once(':').ok_or_else(|| {
                        format!("{}: must be in the form of <pattern>:<target>", invalid())
                    })?;
                    options.rewrite_imports.push(RewriteImport {
                        pattern: Pattern::star(pattern),
                        target: target.to_owned(),
                    });
                    // rewrite_imports can be noisy, and protoplugin keeps it out of the preamble.
                    sanitize = true;
                }
                "map_imports" => {
                    let (pattern, target) = value
                        .split_once(':')
                        .filter(|(pattern, target)| !pattern.is_empty() && !target.is_empty())
                        .ok_or_else(|| {
                            format!("{}: must be in the form of <pattern>:<target>", invalid())
                        })?;
                    options.map_imports.push(MapImport {
                        pattern: Pattern::glob(pattern),
                        target: target.strip_suffix('/').unwrap_or(target).to_owned(),
                    });
                }
                "import_extension" => {
                    options.import_extension = match value {
                        "none" | "" => ImportExtension::None,
                        "js" | ".js" => ImportExtension::Js,
                        "ts" | ".ts" => ImportExtension::Ts,
                        _ => return Err(invalid()),
                    };
                }
                "js_import_style" => {
                    options.js_import_style = match value {
                        "module" => ImportStyle::Module,
                        "legacy_commonjs" => ImportStyle::LegacyCommonJs,
                        _ => return Err(invalid()),
                    };
                }
                "keep_empty_files" => options.keep_empty_files = flag()?,
                // The plugin takes no options of its own.
                _ => return Err(invalid()),
            }
            if !sanitize {
                raw_parameters.push(raw);
            }
        }
        options.sanitized = raw_parameters.join(",");
        Ok(options)
    }
}

/// Fails on files to generate that the request lacks, or whose edition protobuf-es doesn't
/// support: the checks of protoplugin's `getFilesToGenerate`.
fn check_files_to_generate(request: &Request) -> Result<(), String> {
    let missing: Vec<&str> = request
        .file_to_generate
        .iter()
        .filter(|name| {
            !request
                .proto_file
                .iter()
                .any(|file| file.name() == name.as_str())
        })
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "files_to_generate missing in the request: {}",
            missing.join(", ")
        ));
    }
    let to_generate = |name: &str| request.file_to_generate.iter().any(|file| file == name);
    for file in request
        .proto_file
        .iter()
        .filter(|file| to_generate(file.name()))
    {
        let edition = registry::declared_edition(file);
        if registry::is_unstable(edition) {
            continue;
        }
        if edition < MINIMUM_EDITION {
            return Err(format!(
                "{}: unsupported edition {} - the earliest supported edition is {}",
                file.name(),
                edition_to_string(edition),
                edition_to_string(MINIMUM_EDITION)
            ));
        }
        if edition > MAXIMUM_EDITION {
            return Err(format!(
                "{}: unsupported edition {} - the latest supported edition is {}",
                file.name(),
                edition_to_string(edition),
                edition_to_string(MAXIMUM_EDITION)
            ));
        }
    }
    Ok(())
}

/// The files generated for the requested files: the plugin's `run`, as protoplugin's
/// `createEcmaScriptPlugin` makes it.
fn run(request: &Request) -> Result<Vec<code_generator_response::File>, String> {
    let options = Options::parse(request.parameter())?;
    let version = if options.elide_plugin_version {
        None
    } else {
        Some(version()?)
    };
    check_files_to_generate(request)?;
    let to_generate = |name: &str| request.file_to_generate.iter().any(|file| file == name);
    // The files to generate as they were written, with their source-retention options.
    let files = request
        .proto_file
        .iter()
        .map(|file| {
            request
                .source_file_descriptors
                .iter()
                .find(|source| source.name() == file.name())
                .unwrap_or(file)
                .clone()
        })
        .collect();
    let registry = Registry::new(files)?;
    for file in &request.proto_file {
        registry::assert_valid_names(file)?;
    }
    let generated: Vec<usize> = (0..registry.files.len())
        .filter(|&file| to_generate(&registry.file(file).proto_name))
        .collect();
    let generated_set: HashSet<usize> = generated.iter().copied().collect();

    let mut out = Vec::new();
    for target in [Target::Ts, Target::Js, Target::Dts] {
        if !options.targets.contains(&target) {
            continue;
        }
        for &file in &generated {
            let messages = registry.file_messages(file);
            let desc = registry.file(file);
            if messages.is_empty() && desc.services.is_empty() {
                continue;
            }
            let extension = match target {
                Target::Js => "js",
                Target::Ts => "ts",
                Target::Dts => "d.ts",
            };
            // ts and dts always use import and export; only js may use CommonJS.
            let style = if target == Target::Js {
                options.js_import_style
            } else {
                ImportStyle::Module
            };
            let mut f = GeneratedFile::new(format!("{}_trevrpc.{extension}", desc.name), style);
            f.preamble(desc, &options, version.as_deref());
            let mut generator = FileGenerator {
                f,
                registry: &registry,
                file,
                target,
                generated: &generated_set,
                options: &options,
            };
            generator.generate(&messages)?;
            out.push(generator.f);
        }
    }
    Ok(out
        .into_iter()
        .filter_map(|f| {
            let content = f.content(&options);
            (options.keep_empty_files || !content.is_empty()).then(|| {
                code_generator_response::File {
                    name: Some(f.name),
                    content: Some(content),
                    ..code_generator_response::File::default()
                }
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_version_comes_from_the_plugins_package_json() {
        let version = version().unwrap_or_default();
        assert!(version.starts_with('v') && version.len() > 1, "{version:?}");
    }

    #[test]
    fn options_are_parsed_as_protoplugin_parses_them() {
        let parse = |parameter| Options::parse(parameter).map(|options| options.sanitized);
        assert_eq!(
            parse("target=ts,rewrite_imports=./*:@x/,import_extension=js"),
            Ok("target=ts,import_extension=js".to_owned())
        );
        assert_eq!(
            parse("json_types=true"),
            Err("invalid option \"json_types=true\"".to_owned())
        );
        assert_eq!(
            parse("target=js+jsx"),
            Err("invalid option \"target=js+jsx\"".to_owned())
        );
        assert_eq!(
            parse("map_imports=a:"),
            Err(
                "invalid option \"map_imports=a:\": must be in the form of <pattern>:<target>"
                    .to_owned()
            )
        );
        assert!(parse("map_imports=a:b:").is_ok());
        assert!(
            Options::parse("target=dts+js+dts")
                .is_ok_and(|options| options.targets == [Target::Dts, Target::Js])
        );
    }
}
