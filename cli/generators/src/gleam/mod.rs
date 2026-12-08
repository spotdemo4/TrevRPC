//! Gleam code: for every proto file, a Gleam module with a type per message, enum and oneof, which
//! gpb encodes and decodes, a shim that converts between them where Gleam's representation and
//! gpb's differ, and a module per service over the Gleam binding. It was ported from
//! `protoc-gen-trevrpc-gleam` (`trevrpc-erlang/protoc-gen-trevrpc-gleam`), whose checks, errors,
//! file names and content it keeps byte for byte: `tests/gleam/expected` in the code generator
//! holds the plugin's output.
//!
//! The plugin also writes gpb's modules, `<path-with-@>_pb.erl` and `.hrl`, whose records take the
//! Gleam constructors' names, which this generator leaves to it: `trevrpc` runs the plugin with
//! `messages_only` beside this generator. Both run the same checks, in the same order, so either
//! half fails alike; `messages_only` here writes nothing. What the Gleam types and shims need of
//! gpb's representation comes from [`gpb`](crate::erlang::gpb), computed from the descriptors as
//! gpb computes it.
//!
//! The plugin builds on `protoc-gen-trevrpc-erlang`'s modules, and this generator on their ports
//! in [`erlang`](crate::erlang): the request, the plugin protocol, names, and the checks and
//! options of methods. [`world`] gathers and checks the Gleam names of every file, [`module`] writes
//! a file's Gleam module, [`shim`] its shim, and [`service`] its services' modules.

mod module;
pub mod names;
mod service;
mod shim;
mod world;

use crate::erlang::descriptor::{self, Request};
use crate::erlang::gpb::Defs;
use crate::erlang::{plugin, service as erlang_service};
use crate::schema::Marks;
use world::World;

/// The features the generator's responses declare, as the plugin's do: proto3 optional fields, and
/// no editions.
pub const FEATURES: u64 = plugin::FEATURES;

/// Generates the Gleam modules, shims and service modules of the requested files: takes an encoded
/// `CodeGeneratorRequest` and returns an encoded `CodeGeneratorResponse`.
///
/// # Errors
///
/// None: errors in the request, such as a parameter, go in the response, as they do from the
/// plugin.
pub fn generate(request: &[u8]) -> Result<Vec<u8>, String> {
    Ok(plugin::generate(request, files))
}

/// Whether a plugin parameter asks for gpb's modules alone: `messages_only`, given once or more,
/// which `trevrpc` gives the plugin beside this generator.
///
/// # Errors
///
/// Any other parameter, as the plugin takes none. The error names the others alone, so that this
/// generator and the plugin beside it, which `trevrpc` gives `messages_only` too, report the same.
fn messages_only(parameter: &str) -> Result<bool, String> {
    if parameter.is_empty() {
        return Ok(false);
    }
    let others: Vec<&str> = parameter
        .split(',')
        .filter(|part| *part != "messages_only")
        .collect();
    if others.is_empty() {
        Ok(true)
    } else {
        Err(format!(
            "protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"{}\"",
            others.join(",")
        ))
    }
}

fn files(request: &Request) -> Result<Vec<plugin::File>, String> {
    let messages_only = messages_only(&request.parameter)?;
    let generate = request.to_generate()?;
    erlang_service::check_files(&generate)?;
    let defs = Defs::from_request(request)?;
    let world = World::new(&defs)?;
    let mut generated = Vec::new();
    for descriptor in generate {
        let name = descriptor.name.as_str();
        let descriptor_set = request.descriptor_set(name);
        let file = File::new(
            &world,
            descriptor,
            &request.marks,
            descriptor_set.as_deref(),
        )
        .map_err(|error| format!("{name}: {error}"))?;
        let files = file.files().map_err(|error| format!("{name}: {error}"))?;
        // The plugin writes gpb's modules here.
        if !messages_only {
            generated.extend(files);
        }
    }
    Ok(generated)
}

/// A proto file to generate, and what its files are generated from.
struct File<'w, 'a> {
    world: &'w World<'a>,
    /// Its index in the request's files, and gpb's.
    index: usize,
    name: &'w str,
    descriptor: &'w descriptor::File,
    marks: &'w Marks,
    /// The messages and enums it defines, sorted by name.
    own: Vec<&'a str>,
    /// The directory of its modules, with a trailing slash, or nothing.
    dir: String,
    /// gpb's module and the shim's.
    pb: String,
    shim: String,
    descriptor_set: Option<&'w [u8]>,
}

impl<'w, 'a> File<'w, 'a> {
    /// The file, checked: the records of the messages gpb's module of it holds are distinct.
    fn new(
        world: &'w World<'a>,
        descriptor: &'w descriptor::File,
        marks: &'w Marks,
        descriptor_set: Option<&'w [u8]>,
    ) -> Result<Self, String> {
        let name = descriptor.name.as_str();
        // The last file of the name, as the plugin's map of them keeps.
        let index = world
            .defs
            .files
            .iter()
            .rposition(|file| file.name == name)
            .ok_or_else(|| format!("the request lacks the file to generate {name}"))?;
        let module = world.module(index);
        let dir = match module.path.rsplit_once('/') {
            Some((dir, _)) => format!("{dir}/"),
            None => String::new(),
        };
        let file = Self {
            world,
            index,
            name,
            descriptor,
            marks,
            own: world.own(index),
            dir,
            pb: format!("{}_pb", module.erlang),
            shim: format!("{}_shim", module.erlang),
            descriptor_set,
        };
        file.distinct_records()?;
        Ok(file)
    }

    /// gpb's module holds the messages its file uses from others too: their records must not share
    /// a name.
    fn distinct_records(&self) -> Result<(), String> {
        let defs = self.world.defs;
        let Some(file) = defs.files.get(self.index) else {
            return Ok(());
        };
        let needed = defs.needed(
            file.contains
                .iter()
                .chain(&file.rpc_types)
                .map(String::as_str),
        );
        let records: Vec<String> = defs
            .message_order
            .iter()
            .filter(|message| needed.contains(message.as_str()))
            .map(|message| crate::erlang::names::atom(&self.world.record_name(message)))
            .collect();
        match world::first_duplicate(&records) {
            Some(record) => Err(format!(
                "two messages this file uses would both be Gleam's {record}, which a gpb module \
                 cannot tell apart"
            )),
            None => Ok(()),
        }
    }

    /// The file's Gleam module, its shim, and its services' modules.
    fn files(&self) -> Result<Vec<plugin::File>, String> {
        let mut services = Vec::new();
        for service in &self.descriptor.services {
            let path = service::module_path(&self.dir, &service.name);
            if self.world.modules.iter().any(|module| module.path == path) {
                return Err(format!(
                    "service {}'s module {path} is a proto file's module too",
                    service.name
                ));
            }
            services.push((format!("{path}.gleam"), self.service_module(service)?));
        }
        let module = self.world.module(self.index);
        let mut files = vec![
            (format!("{}.gleam", module.path), self.gleam_module()),
            (format!("{}{}.erl", self.dir, self.shim), self.shim_module()),
        ];
        files.extend(services);
        Ok(files)
    }
}

impl World<'_> {
    /// The import of a file's module, by its alias.
    fn import(&self, file: usize) -> String {
        let module = self.module(file);
        let alias = self.alias(file);
        if alias == module.last {
            format!("import {}\n", module.path)
        } else {
            format!("import {} as {alias}\n", module.path)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_only_parameter_is_messages_only() {
        assert_eq!(messages_only(""), Ok(false));
        assert_eq!(messages_only("messages_only"), Ok(true));
        assert_eq!(messages_only("messages_only,messages_only"), Ok(true));
        assert_eq!(
            messages_only("messages_only,x"),
            Err(
                "protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"x\""
                    .to_owned()
            )
        );
        assert!(messages_only("messages_only=true").is_err());
        assert!(messages_only(",").is_err());
    }
}
