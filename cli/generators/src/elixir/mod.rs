//! The services of Elixir code, over the Erlang runtime: for every service, an Elixir module with
//! its behaviour, routes and client functions, and the descriptors of its file's `buf.validate`
//! rules when it has any. It was ported from `protoc-gen-trevrpc-elixir`
//! (`trevrpc-erlang/protoc-gen-trevrpc-elixir`), whose options, checks, errors, file names and
//! content it keeps byte for byte: `tests/elixir/expected` in the code generator holds the plugin's
//! output.
//!
//! The plugin also writes gpb's message modules, `<file>_pb.erl` with `msg_format=maps`, which
//! this generator leaves to it: `trevrpc` runs the plugin with `messages_only` beside this
//! generator. Both take the same options and run the same checks, in the same order, so either
//! half fails alike; `messages_only` here writes nothing.
//!
//! It builds on the Erlang generator's modules, as the plugin builds on `protoc-gen-trevrpc-erlang`'s:
//! the request, the plugin protocol, the names of message modules, the checks of methods and their
//! options. [`names`] has the Elixir names, and [`service`] writes the modules.

pub mod names;
pub mod service;

use crate::erlang::descriptor::{File, Request, Service};
use crate::erlang::names::{Modules, check_part, message_module, qualified, snake};
use crate::erlang::{errors, plugin};

/// The features the generator's responses declare, as the plugin's do: proto3 optional fields, and
/// no editions.
pub const FEATURES: u64 = plugin::FEATURES;

/// The plugin's options.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// An Elixir alias put before every service module's name, such as `MyApp.Rpc`.
    pub module_prefix: String,
    /// The names of the message modules: `pb_prefix`, as their prefix, and `pb_suffix`.
    pub modules: Modules,
    /// Write gpb's message modules only, which this generator leaves to the plugin: so nothing.
    pub messages_only: bool,
}

impl Options {
    /// The options of a plugin parameter: `module_prefix`, `pb_prefix`, `pb_suffix` and
    /// `messages_only`.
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
            ("module_prefix", Some(value)) => {
                names::check_prefix(value)?;
                value.clone_into(&mut self.module_prefix);
            }
            ("pb_prefix", Some(value)) => {
                check_part(name, value)?;
                value.clone_into(&mut self.modules.prefix);
            }
            ("pb_suffix", Some(value)) => {
                check_part(name, value)?;
                value.clone_into(&mut self.modules.pb_suffix);
            }
            ("messages_only", value) => self.messages_only = plugin::messages_only(value)?,
            // As the plugin has it, an option without a value is unknown, even one it knows.
            _ => return Err(format!("unknown trevrpc-elixir option \"{name}\"")),
        }
        Ok(())
    }
}

/// A service to generate, with its file and Elixir module.
pub struct Generated<'a> {
    pub file: &'a File,
    pub service: &'a Service,
    /// The parts of its module's alias.
    pub module: Vec<String>,
}

impl Generated<'_> {
    fn described(&self) -> String {
        format!(
            "service {}",
            qualified(&self.file.package, &self.service.name)
        )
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
    crate::erlang::service::check_files(&generate)?;
    check_functions(&generate)?;
    let services = services(&generate, &options.module_prefix)?;
    check_modules(&generate, &services, &options.modules)?;
    // The plugin writes gpb's message modules here.
    if options.messages_only {
        return Ok(Vec::new());
    }
    let mut generated = Vec::with_capacity(services.len());
    // The services of a file are together: its messages' module and descriptor set are made once.
    let mut file: Option<(&str, String, Option<Vec<u8>>)> = None;
    for service in &services {
        let name = service.file.name.as_str();
        if file.as_ref().is_none_or(|(last, _, _)| *last != name) {
            file = Some((
                name,
                message_module(name, &options.modules),
                request.descriptor_set(name),
            ));
        }
        let Some((_, messages_module, descriptor_set)) = &file else {
            continue;
        };
        let context = service::Context {
            file: service.file,
            service: service.service,
            module: &names::alias(&service.module),
            messages_module,
            marks: &request.marks,
            descriptor_set: descriptor_set.as_deref(),
        };
        generated.push((names::path(&service.module), service::generate(&context)));
    }
    Ok(generated)
}

/// Checks that Elixir allows every method's function (see [`names::definable`]).
///
/// # Errors
///
/// The first method whose function Elixir doesn't allow.
pub fn check_functions(files: &[&File]) -> Result<(), String> {
    for file in files {
        for service in &file.services {
            for method in &service.methods {
                let function = snake(&method.name);
                if !names::definable(&function) {
                    return Err(format!(
                        "service {} RPC method {} requires Elixir function {function}, which \
                         Elixir does not allow",
                        qualified(&file.package, &service.name),
                        method.name
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The services of `files`, in order, each with its Elixir module.
///
/// # Errors
///
/// The first service whose module is no alias.
pub fn services<'a>(files: &[&'a File], prefix: &str) -> Result<Vec<Generated<'a>>, String> {
    let mut services = Vec::new();
    for file in files {
        for service in &file.services {
            services.push(Generated {
                file,
                service,
                module: names::service_module(prefix, &file.package, &service.name)?,
            });
        }
    }
    Ok(services)
}

/// Checks that every generated module has a name, and every Elixir file a path, no other one has:
/// gpb's message modules, which share Erlang's namespace, among themselves, then the services'
/// modules, then their files, whose paths may be the same for modules that differ in case.
///
/// # Errors
///
/// The first two things that need the same module or file.
pub fn check_modules(
    files: &[&File],
    services: &[Generated<'_>],
    modules: &Modules,
) -> Result<(), String> {
    let messages: Vec<(String, String)> = files
        .iter()
        .map(|file| {
            (
                message_module(&file.name, modules),
                format!("the messages of {}", file.name),
            )
        })
        .collect();
    errors::distinct(&messages, "module")?;
    let aliases: Vec<(String, String)> = services
        .iter()
        .map(|generated| (names::alias(&generated.module), generated.described()))
        .collect();
    errors::distinct(&aliases, "module")?;
    let paths: Vec<(String, String)> = services
        .iter()
        .map(|generated| (names::path(&generated.module), generated.described()))
        .collect();
    errors::distinct(&paths, "file")
}
