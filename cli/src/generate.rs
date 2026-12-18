//! A run of `trevrpc generate`, which `trevrpc watch` repeats: the generators the settings name,
//! run on the compiled protos, and their files written.

use std::path::PathBuf;

use crate::compile::{Schema, Trace, compile};
use crate::deps;
use crate::fileoptions::Applied;
use crate::install;
use crate::output::Output;
use crate::plugin::{self, Invocation, Locator};
use crate::settings::Settings;
use crate::sync::Report;

/// What a run generates, and with which generators.
pub struct Plan {
    /// The settings of the run, whose includes are the command line's and `trevrpc.toml`'s.
    pub settings: Settings,
    /// The import roots: the includes, then those of the deps.
    imports: Vec<PathBuf>,
    locator: Locator,
    invocations: Vec<Invocation>,
}

impl Plan {
    /// The plan of `settings`, which fails when they generate nothing.
    pub fn new(settings: Settings) -> Result<Self, String> {
        let mut imports = settings.includes.clone();
        if !settings.deps.is_empty() {
            let lock = settings
                .lock
                .as_ref()
                .ok_or("deps need a trevrpc.toml, beside which trevrpc.lock goes")?;
            // After the include paths, so a schema's own copy of a file wins, as it does over the
            // built-in protos.
            imports.extend(deps::import_roots(&settings.deps, lock)?);
        }
        let locator = Locator::new(settings.generator_paths.clone());
        let invocations = settings.invocations(&locator)?;
        if invocations.is_empty() && settings.descriptor_set_out.is_none() {
            return Err(
                "nothing to generate: name a language, such as --go DIR, a --plugin NAME=DIR, or \
                 --descriptor-set-out FILE, or give them in trevrpc.toml"
                    .to_owned(),
            );
        }
        if settings.inputs.is_empty() {
            return Err(
                "no inputs: give the proto files or directories to generate, or inputs in \
                 trevrpc.toml"
                    .to_owned(),
            );
        }
        Ok(Self {
            settings,
            imports,
            locator,
            invocations,
        })
    }

    /// Compiles the inputs, with what the compilation saw going to `trace` (see [`compile`]).
    pub fn compile(&self, trace: &mut Trace) -> Result<Schema, String> {
        compile(&self.settings.inputs, &self.imports, trace)
    }

    /// Installs the generators that aren't found, as `mode` says, and warns of those and the
    /// runtimes at another version than they should be (see [`crate::sync`]).
    pub fn prepare(&self, mode: install::Mode) -> Result<(), String> {
        install::missing(&self.invocations, &self.locator, mode)?;
        // Before the generators run: the check runs each of TrevRPC's to ask its version, which one
        // from before --version may take for an empty request.
        let current = std::env::current_dir()
            .map_err(|error| format!("failed to read the current directory: {error}"))?;
        let report = Report::collect(&self.settings, &self.invocations, &self.locator, &current)?;
        for warning in report.warnings() {
            eprintln!("trevrpc: warning: {warning}");
        }
        Ok(())
    }

    /// The import roots of the deps, which `trevrpc.lock` pins.
    pub fn dep_roots(&self) -> &[PathBuf] {
        self.imports
            .get(self.settings.includes.len()..)
            .unwrap_or_default()
    }

    /// Runs every generator on `schema` and writes their files, all or none of them, returning
    /// how many changed.
    pub fn generate(&self, schema: &Schema) -> Result<usize, String> {
        let applied = Applied::new(
            &schema.files,
            self.invocations
                .iter()
                .map(|invocation| &invocation.file_options),
        )?;
        // Every generator runs at once: most are processes of their own.
        let results: Vec<_> = std::thread::scope(|scope| {
            // Collected, so that every generator is spawned before any is joined.
            let handles: Vec<_> = self
                .invocations
                .iter()
                .map(|invocation| {
                    scope.spawn(|| {
                        let files = applied.files(&schema.files, &invocation.file_options);
                        plugin::run(invocation, schema, files, &self.locator)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|_| Err("a generator panicked".to_owned()))
                })
                .collect()
        });

        let mut output = Output::default();
        let mut errors = Vec::new();
        if let Some(path) = &self.settings.descriptor_set_out {
            output.add(path, "--descriptor-set-out", schema.files.descriptor_set())?;
        }
        for (invocation, result) in self.invocations.iter().zip(results) {
            match result {
                Ok(files) => {
                    // In the order of the generators, as protoc runs them, so that a generator can
                    // insert into the files of those before it.
                    for file in files {
                        let path = invocation.out.join(&file.path);
                        let result = match &file.insertion_point {
                            Some(point) => {
                                output.insert(&path, &invocation.name, point, file.content)
                            }
                            None => output.add(&path, &invocation.name, file.content),
                        };
                        if let Err(error) = result {
                            errors.push(error);
                        }
                    }
                }
                Err(error) => errors.push(error),
            }
        }
        if !errors.is_empty() {
            return Err(format!(
                "{}\nnothing was written",
                errors.join("\ntrevrpc: ")
            ));
        }
        output.write()
    }
}
