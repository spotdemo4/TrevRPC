//! The services of Erlang code: for every service, a module with its behaviour, routes and client
//! functions, and the descriptors of its file's `buf.validate` rules when it has any. It was ported
//! from `protoc-gen-trevrpc-erlang` (`trevrpc-erlang/protoc-gen-trevrpc-erlang`), whose options,
//! checks, errors, file names and content it keeps byte for byte: `tests/erlang/expected` in the
//! code generator holds the plugin's output.
//!
//! The plugin also writes gpb's message modules, `<file>_pb.erl` (and `.hrl` for records), which
//! this generator leaves to it: `trevrpc` runs the plugin with `messages_only` beside this
//! generator. Both take the same options and run the same checks, in the same order, so either
//! half fails alike; `messages_only` here writes nothing.
//!
//! The modules are shared with the Gleam and Elixir generators, as the plugin's modules are with
//! `protoc-gen-trevrpc-gleam` and `protoc-gen-trevrpc-elixir`: [`descriptor`] reads the request,
//! [`plugin`] answers it and parses options, [`names`] names modules and atoms, [`errors`] checks
//! that names are distinct, and [`service`] checks and writes services. [`gpb`] computes gpb's
//! definitions of messages and enums from the descriptors, for the Gleam generator's types.

pub mod descriptor;
pub mod errors;
pub mod gpb;
pub mod names;
pub mod plugin;
pub mod service;

use descriptor::{File, Request};
use names::Modules;
use service::{Context, Format};

/// The features the generator's responses declare, as the plugin's do: proto3 optional fields, and
/// no editions.
pub const FEATURES: u64 = plugin::FEATURES;

/// The plugin's options.
#[derive(Clone, Debug, Default)]
pub struct Options {
    pub format: Format,
    pub modules: Modules,
    /// Write gpb's message modules only, which this generator leaves to the plugin: so nothing.
    pub messages_only: bool,
}

impl Options {
    /// The options of a plugin parameter: `msg_format`, `module_prefix`, `pb_suffix`,
    /// `service_suffix` and `messages_only`.
    ///
    /// # Errors
    ///
    /// The first unknown option, or option with an invalid value.
    pub fn parse(parameter: &str) -> Result<Self, String> {
        let defaults = Self {
            modules: Modules {
                pb_suffix: "_pb".to_owned(),
                ..Modules::default()
            },
            ..Self::default()
        };
        plugin::options(parameter, defaults, Self::set)
    }

    fn set(&mut self, name: &str, value: Option<&str>) -> Result<(), String> {
        match (name, value) {
            ("msg_format", Some("maps")) => self.format = Format::Maps,
            ("msg_format", Some("records")) => self.format = Format::Records,
            ("msg_format", Some(value)) => {
                return Err(format!(
                    "invalid msg_format \"{value}\": expected maps or records"
                ));
            }
            ("module_prefix", Some(value)) => {
                names::check_part(name, value)?;
                value.clone_into(&mut self.modules.prefix);
            }
            ("pb_suffix", Some(value)) => {
                names::check_part(name, value)?;
                value.clone_into(&mut self.modules.pb_suffix);
            }
            ("service_suffix", Some(value)) => {
                names::check_part(name, value)?;
                value.clone_into(&mut self.modules.service_suffix);
            }
            ("messages_only", value) => self.messages_only = plugin::messages_only(value)?,
            // As the plugin has it, an option without a value is unknown, even one it knows.
            _ => return Err(format!("unknown trevrpc-erlang option \"{name}\"")),
        }
        Ok(())
    }
}

/// Generates the service modules of the requested files: takes an encoded
/// `CodeGeneratorRequest` and returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// None: errors in the request, such as a bad option, go in the response, as they do from the
/// plugin.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    Ok(plugin::generate(request, files))
}

fn files(request: &Request) -> Result<Vec<plugin::File>, String> {
    let options = Options::parse(&request.parameter)?;
    let generate = request.to_generate()?;
    service::check_files(&generate)?;
    check_modules(&generate, &options.modules)?;
    // The plugin writes gpb's message modules here.
    if options.messages_only {
        return Ok(Vec::new());
    }
    Ok(service_files(request, &generate, &options))
}

/// Checks that every generated module, those of gpb's messages included, has a name no other one
/// has.
///
/// # Errors
///
/// The first two things that need the same module.
pub fn check_modules(files: &[&File], modules: &Modules) -> Result<(), String> {
    let mut names = Vec::new();
    for file in files {
        names.push((
            names::message_module(&file.name, modules),
            format!("the messages of {}", file.name),
        ));
        for service in &file.services {
            names.push((
                names::service_module(&file.package, &service.name, modules),
                format!("service {}", names::qualified(&file.package, &service.name)),
            ));
        }
    }
    errors::distinct(&names, "module")
}

fn service_files(request: &Request, files: &[&File], options: &Options) -> Vec<plugin::File> {
    let mut generated = Vec::new();
    for file in files {
        let messages_module = names::message_module(&file.name, &options.modules);
        let descriptor_set = request.descriptor_set(&file.name);
        for service in &file.services {
            let module = names::service_module(&file.package, &service.name, &options.modules);
            let context = Context {
                file,
                service,
                module: &module,
                messages_module: &messages_module,
                format: options.format,
                marks: &request.marks,
                descriptor_set: descriptor_set.as_deref(),
            };
            generated.push((
                format!("{module}.erl"),
                service::generate(&file.name, &context),
            ));
        }
    }
    generated
}
