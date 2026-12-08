//! The command line.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Arg, ArgAction, ArgMatches, Command, value_parser};

use crate::compile::compile;
use crate::languages::LANGUAGES;
use crate::output::Output;
use crate::plugin::{self, Invocation, Locator, Runner};
use crate::scope::Scope;

const GENERATE_ABOUT: &str = "Generate code from protobuf files";

const GENERATE_LONG_ABOUT: &str = "Generate code from protobuf files.

The files are compiled in-process, without protoc. trevrpc/options.proto, buf/validate/validate.proto \
and the well-known types are built in, so schemas import them without an include path. Each \
language generates the files its protobuf runtime needs: the given files and, for runtimes that \
need them, the files they import.

Generators that are not built in are found by --plugin-path, then in node_modules/.bin and \
.venv/bin of the current directory or a directory above it up to the root of its Git repository, \
then on PATH. Every generator runs before anything is written, and the files are written to \
temporary files first, which replace theirs once all are written. Files whose content is \
unchanged are not rewritten.";

const GENERATE_EXAMPLES: &str = "Examples:
  trevrpc generate --go gen --go-opt module=example.com/app/gen proto
  trevrpc generate --rust src/gen --js web/src/gen --js-opt target=ts proto
  trevrpc generate -I vendor --python gen proto/greeter.proto";

fn command() -> Command {
    let mut generate = Command::new("generate")
        .visible_alias("gen")
        .about(GENERATE_ABOUT)
        .long_about(GENERATE_LONG_ABOUT)
        .after_help(GENERATE_EXAMPLES)
        .arg(
            Arg::new("input")
                .value_name("INPUT")
                .required(true)
                .num_args(1..)
                .value_parser(value_parser!(PathBuf))
                .help(
                    "Proto files to generate, or directories whose .proto files are all \
                     generated; a directory is also an import root",
                ),
        )
        .arg(
            Arg::new("include")
                .short('I')
                .long("include")
                .value_name("DIR")
                .action(ArgAction::Append)
                .value_parser(value_parser!(PathBuf))
                .help("An import root whose files are imported but not generated"),
        )
        .arg(
            Arg::new("descriptor-set-out")
                .long("descriptor-set-out")
                .value_name("FILE")
                .value_parser(value_parser!(PathBuf))
                .help(
                    "Also write the files and every file they import as a FileDescriptorSet with \
                     source info, as protoc's --descriptor_set_out with --include_imports and \
                     --include_source_info does",
                ),
        );
    for language in &LANGUAGES {
        let mut out = Arg::new(language.name)
            .long(language.name)
            .value_name("DIR")
            .value_parser(value_parser!(PathBuf))
            .help_heading("Languages")
            .help(language.help);
        if let Some(alias) = language.alias {
            out = out.visible_alias(alias);
        }
        generate = generate.arg(out).arg(
            Arg::new(language.opt_flag)
                .long(language.opt_flag)
                .value_name("KEY[=VALUE]")
                .action(ArgAction::Append)
                .help_heading("Languages")
                .help(language.opt_help),
        );
    }
    generate = generate
        .arg(
            Arg::new("plugin")
                .long("plugin")
                .value_name("NAME=DIR")
                .action(ArgAction::Append)
                .help_heading("Plugins")
                .help(
                    "Also run protoc-gen-NAME, or protoc's built-in NAME generator, such as \
                     cpp, on the given files into DIR",
                ),
        )
        .arg(
            Arg::new("plugin-opt")
                .long("plugin-opt")
                .value_name("NAME:KEY[=VALUE]")
                .action(ArgAction::Append)
                .help_heading("Plugins")
                .help(
                    "An option for the generator NAME, such as trevrpc-go or a --plugin, after \
                     those of its language",
                ),
        )
        .arg(
            Arg::new("plugin-path")
                .long("plugin-path")
                .value_name("NAME=PATH")
                .action(ArgAction::Append)
                .help_heading("Plugins")
                .help(
                    "The executable to run as protoc-gen-NAME, built-in generators included; \
                     protoc=PATH names protoc, which runs its built-in generators",
                ),
        );

    Command::new("trevrpc")
        .version(env!("CARGO_PKG_VERSION"))
        .about("TrevRPC's code generator: protobuf to TrevRPC services and messages")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(generate)
}

pub fn main(args: Vec<OsString>) -> ExitCode {
    let matches = match command().try_get_matches_from(args) {
        Ok(matches) => matches,
        Err(error) => {
            // Usage errors exit with 2, help and the version with 0.
            let code = if error.use_stderr() { 2 } else { 0 };
            if let Err(print_error) = error.print() {
                eprintln!("trevrpc: {print_error}");
            }
            return ExitCode::from(code);
        }
    };
    let result = match matches.subcommand() {
        Some(("generate", matches)) => generate(matches),
        _ => Err("unknown command".to_owned()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("trevrpc: {error}");
            ExitCode::FAILURE
        }
    }
}

/// The values of a repeatable option, comma-separated lists split, as protoc splits them.
fn list(matches: &ArgMatches, id: &str) -> Vec<String> {
    matches
        .get_many::<String>(id)
        .unwrap_or_default()
        .flat_map(|value| value.split(','))
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn generate(matches: &ArgMatches) -> Result<(), String> {
    let paths = |id: &str| -> Vec<PathBuf> {
        matches
            .get_many::<PathBuf>(id)
            .unwrap_or_default()
            .cloned()
            .collect()
    };
    let locator = Locator::new(plugin_paths(matches)?);
    let invocations = invocations(matches, &locator)?;
    let descriptor_set = matches.get_one::<PathBuf>("descriptor-set-out");
    if invocations.is_empty() && descriptor_set.is_none() {
        return Err(
            "nothing to generate: name a language, such as --go DIR, a --plugin NAME=DIR, or \
             --descriptor-set-out FILE"
                .to_owned(),
        );
    }
    let schema = compile(&paths("input"), &paths("include"))?;

    // Every generator runs at once: most are processes of their own.
    let results: Vec<_> = std::thread::scope(|scope| {
        #[expect(
            clippy::needless_collect,
            reason = "every generator is spawned before any is joined"
        )]
        let handles: Vec<_> = invocations
            .iter()
            .map(|invocation| scope.spawn(|| plugin::run(invocation, &schema, &locator)))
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
    if let Some(path) = descriptor_set {
        output.add(path, "--descriptor-set-out", schema.encode())?;
    }
    for (invocation, result) in invocations.iter().zip(results) {
        match result {
            Ok(files) => {
                for file in files {
                    let path = invocation.out.join(&file.path);
                    if let Err(error) = output.add(&path, &invocation.name, file.content) {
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
    output.write()?;
    Ok(())
}

/// The executables that `--plugin-path` names, by generator name.
fn plugin_paths(matches: &ArgMatches) -> Result<BTreeMap<String, PathBuf>, String> {
    let mut overrides = BTreeMap::new();
    for value in matches
        .get_many::<String>("plugin-path")
        .unwrap_or_default()
    {
        let (name, path) = value
            .split_once('=')
            .filter(|(name, path)| !name.is_empty() && !path.is_empty())
            .ok_or_else(|| format!("invalid --plugin-path {value:?}: expected NAME=PATH"))?;
        overrides.insert(name.to_owned(), PathBuf::from(path));
    }
    Ok(overrides)
}

/// The generators to run: those of each language given, then each `--plugin`, with the options of
/// `--plugin-opt` after their language's.
fn invocations(matches: &ArgMatches, locator: &Locator) -> Result<Vec<Invocation>, String> {
    let mut invocations = Vec::new();
    for language in &LANGUAGES {
        let options = list(matches, language.opt_flag);
        let Some(out) = matches.get_one::<PathBuf>(language.name) else {
            if !options.is_empty() {
                return Err(format!(
                    "--{} needs --{} DIR",
                    language.opt_flag, language.name
                ));
            }
            continue;
        };
        for (plugin, options) in language.plan(&options)? {
            // --plugin-path swaps a built-in generator for an executable.
            let runner = if locator.overrides(plugin.name) {
                Runner::External
            } else {
                plugin.runner
            };
            invocations.push(Invocation {
                name: plugin.name.to_owned(),
                runner,
                scope: plugin.scope,
                install: plugin.install,
                options,
                out: out.clone(),
            });
        }
    }
    for value in list(matches, "plugin") {
        let (name, out) = value
            .split_once('=')
            .filter(|(name, out)| !name.is_empty() && !out.is_empty())
            .ok_or_else(|| format!("invalid --plugin {value:?}: expected NAME=DIR"))?;
        let runner = match plugin::builtin(name) {
            _ if locator.overrides(name) => Runner::External,
            Some(builtin) => Runner::Builtin(*builtin),
            None if plugin::is_protoc_generator(name)
                && locator.find(name, &format!("protoc-gen-{name}")).is_none() =>
            {
                Runner::Protoc
            }
            None => Runner::External,
        };
        invocations.push(Invocation {
            name: name.to_owned(),
            runner,
            scope: Scope::Own,
            install: None,
            options: Vec::new(),
            out: PathBuf::from(out),
        });
    }
    for value in list(matches, "plugin-opt") {
        let (name, option) = value
            .split_once(':')
            .ok_or_else(|| format!("invalid --plugin-opt {value:?}: expected NAME:KEY[=VALUE]"))?;
        let mut found = false;
        for invocation in invocations
            .iter_mut()
            .filter(|invocation| invocation.name == name)
        {
            invocation.options.push(option.to_owned());
            found = true;
        }
        if !found {
            return Err(format!(
                "--plugin-opt names {name}, which this run does not run"
            ));
        }
    }
    Ok(invocations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_command_is_well_formed() {
        command().debug_assert();
    }
}
