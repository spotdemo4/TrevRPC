//! The command line.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Arg, ArgAction, ArgMatches, Command, value_parser};

use crate::buflock;
use crate::compile::Trace;
use crate::config;
use crate::deps;
use crate::generate::Plan;
use crate::init;
use crate::install;
use crate::languages::LANGUAGES;
use crate::plugin::Locator;
use crate::schema;
use crate::scope::Scope;
use crate::settings::{Plugin, Settings, split_options};
use crate::sync::Report;
use crate::version::Version;
use crate::watch;

const GENERATE_ABOUT: &str = "Generate code from protobuf files";

const GENERATE_LONG_ABOUT: &str = "Generate code from protobuf files.

The files are compiled in-process, without protoc. trevrpc/options.proto, buf/validate/validate.proto \
and the well-known types are built in, so schemas import them without an include path. Each \
language generates the files its protobuf runtime needs: the given files and, for runtimes that \
need them, the files they import.

The settings can also come from a trevrpc.toml in the current directory or a directory above it up \
to the root of its Git repository, which names the inputs, the languages and their options as the \
command line does, and the buf Schema Registry modules and git repositories its deps name, which \
trevrpc dep update \
pins in trevrpc.lock. The command line adds to it, and its inputs, output directories and generator \
paths replace the file's: a --plugin that names a plugin of the file sends it to its directory.

With a TrevRPC version pinned, by version in trevrpc.toml or --trevrpc-version, TrevRPC's own \
generators are installed and found at it, a generator found at another version, or at one that \
can't be told, is installed at it as a missing one is, and a pin other than the version of the \
built-in Rust generator builds that version of it with cargo install. Generators and runtimes at another version than the pinned one, \
or without a pin, than each other, are warned of: trevrpc validate lists them.

Generators that are not built in are found by --plugin-path, then as tools that the go.mod of the \
output's module pins, which run with go tool, then in node_modules/.bin and \
.venv/bin of the current directory or a directory above it up to the root of its Git repository, \
then on PATH. A generator that isn't found is installed with its package manager, the Kotlin \
generator by downloading its JAR and the Swift generator by building it with swift build, \
after asking on a terminal, or without asking with --install. Every generator \
runs before anything is written, and the files are written to \
temporary files first, which replace theirs once all are written. Files whose content is \
unchanged are not rewritten.";

const GENERATE_EXAMPLES: &str = "Examples:
  trevrpc generate --go gen --go-opt module=example.com/app/gen proto
  trevrpc generate --rust src/gen --js web/src/gen --js-opt target=ts proto
  trevrpc generate -I vendor --python gen proto/greeter.proto
  trevrpc generate                 # with a trevrpc.toml";

const VALIDATE_LONG_ABOUT: &str = "Check that TrevRPC's generators and runtimes are at one version.

TrevRPC's runtimes and its generators release together, at one version. For each language that \
trevrpc generate would generate, with the same trevrpc.toml and options, this finds the version of \
TrevRPC's generator that it would run, as its --version prints it, or else as its package's \
metadata gives it, and the version of the TrevRPC runtime that the project the code is generated \
into depends on, from its lockfile, or else its manifest: go.mod, Cargo.lock, node_modules or \
package-lock.json, uv.lock or .venv, a Gradle lockfile, version catalog or build script, \
Package.resolved, and Gleam's manifest.toml, mix.lock or rebar.lock.

It fails when any is at another version than the one pinned by version in trevrpc.toml or \
--trevrpc-version, or, without a pin, than most of them, when a runtime is at a version no release \
is at, such as a prerelease, and, with a pin, when a generator's version can't be told. Generators \
that aren't installed, and runtimes that aren't found, are listed but don't fail it.";

const WATCH_LONG_ABOUT: &str =
    "Generate code from protobuf files, then again each time they change.

This generates as trevrpc generate does, with the same options, then watches the protos for \
changes and generates again after each, until stopped with Ctrl-C. A run that fails, such as on a \
proto that doesn't compile, prints its errors and writes nothing, and the next change runs again.

The input directories and the includes are watched with everything in them, and the directories \
of the input files and of every file the inputs import. The trevrpc.toml of the run and its \
trevrpc.lock are watched too, and their changes load the settings again; a trevrpc.toml made \
after trevrpc watch starts is not looked for. The files of deps are not watched: trevrpc.lock \
pins them.";

const INIT_LONG_ABOUT: &str = "Write a trevrpc.toml for a directory, from what it holds.

It describes the directory, the current one unless DIR is given, and writes trevrpc.toml there, \
with a comment on each setting that says where it comes from. In a git repository, the files are \
those git lists: tracked, and untracked but not ignored. Outside one, or when git can't list them, \
which it warns of, the directory is walked, passing over hidden directories and the languages' \
build and dependency directories.

A buf setup is moved over: the modules of buf.yaml or buf.work.yaml are the inputs and their deps \
the deps, and the plugins of the buf.gen.yaml files beside it, or in DIR, give the languages, \
their output directories and their options; the plugins of no language are kept as [[plugin]] \
tables. Without buf, the inputs are the directories of the .proto files from which their paths \
spell their packages, and those under vendor or third_party are includes.

The languages are those whose TrevRPC generators buf.gen.yaml runs, whose TrevRPC generators \
wrote code that is there, or whose projects depend on their TrevRPC runtime, by their manifests: \
go.mod, Cargo.toml, package.json, pyproject.toml, build.gradle(.kts), Package.swift, \
rebar.config, gleam.toml and mix.exs. When there are none, every language with a project, or with \
code its messages' generator wrote, is. Each generates into the directory of the code already \
generated, or else where its project keeps sources, such as gen beside go.mod or src/gen beside \
Cargo.toml.

The version pinned is the one the runtimes are locked at, when they agree, and with no runtime \
locked yet, the version of the built-in Rust generator.";

const WATCH_EXAMPLES: &str = "Examples:
  trevrpc watch --go gen --go-opt module=example.com/app/gen proto
  trevrpc watch                    # with a trevrpc.toml";

fn command() -> Command {
    let generate = generate_args(
        Command::new("generate")
            .visible_alias("gen")
            .about(GENERATE_ABOUT)
            .long_about(GENERATE_LONG_ABOUT)
            .after_help(GENERATE_EXAMPLES),
    );
    let watch = generate_args(
        Command::new("watch")
            .about("Generate code from protobuf files, then again each time they change")
            .long_about(WATCH_LONG_ABOUT)
            .after_help(WATCH_EXAMPLES),
    );
    let validate = plugin_args(language_args(
        Command::new("validate")
            .about("Check that TrevRPC's generators and runtimes are at one version")
            .long_about(VALIDATE_LONG_ABOUT)
            .arg(config_arg())
            .arg(no_config_arg())
            .arg(trevrpc_version_arg()),
    ));

    let init = Command::new("init")
        .about("Write a trevrpc.toml from what the directory holds")
        .long_about(INIT_LONG_ABOUT)
        .arg(
            Arg::new("dir")
                .value_name("DIR")
                .value_parser(value_parser!(PathBuf))
                .help("The directory to describe and write trevrpc.toml in, the current one by default"),
        )
        .arg(
            Arg::new("force")
                .long("force")
                .action(ArgAction::SetTrue)
                .help("Replace the trevrpc.toml that is there"),
        )
        .arg(
            Arg::new("print")
                .long("print")
                .action(ArgAction::SetTrue)
                .help("Print the trevrpc.toml rather than writing it"),
        );

    let dep = Command::new("dep")
        .about("Manage trevrpc.toml's deps: buf Schema Registry modules and git repositories")
        .subcommand_required(true)
        .subcommand(
            Command::new("update")
                .about(
                    "Resolve deps to commits, buf Schema Registry modules with everything they \
                     depend on and git repositories at their refs, fetch and check them, and \
                     write trevrpc.lock",
                )
                .arg(
                    Arg::new("config")
                        .long("config")
                        .value_name("FILE")
                        .value_parser(value_parser!(PathBuf))
                        .help("The trevrpc.toml to read, instead of the project's"),
                )
                .arg(
                    Arg::new("buf-lock")
                        .long("buf-lock")
                        .value_name("FILE")
                        .num_args(0..=1)
                        .value_parser(value_parser!(PathBuf))
                        .help(
                            "Keep the commits that buf's buf.lock pins, the one beside \
                             trevrpc.toml unless FILE is given, rather than resolving the deps \
                             to their latest: for a project moving from buf",
                        ),
                ),
        );

    Command::new("trevrpc")
        .version(env!("CARGO_PKG_VERSION"))
        .about("TrevRPC's code generator: protobuf to TrevRPC services and messages")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(init)
        .subcommand(generate)
        .subcommand(watch)
        .subcommand(validate)
        .subcommand(dep)
        .subcommand(
            Command::new("schema")
                .about("Print the JSON Schema of trevrpc.toml, which editors check it against")
                .long_about(
                    "Print the JSON Schema of trevrpc.toml, which editors check the file against \
                     and complete it from. trevrpc init points editors that read a #:schema line, \
                     such as Taplo's and Tombi's, at the schema on TrevRPC's main branch; this is \
                     the schema of this trevrpc, for other editors or offline.",
                ),
        )
}

/// The arguments of `trevrpc generate`, which `trevrpc watch` takes too.
fn generate_args(command: Command) -> Command {
    let command = command
        .arg(
            Arg::new("input")
                .value_name("INPUT")
                .num_args(0..)
                .value_parser(value_parser!(PathBuf))
                .help(
                    "Proto files to generate, or directories whose .proto files are all \
                 generated; a directory is also an import root. They replace the inputs of \
                 trevrpc.toml",
                ),
        )
        .arg(config_arg())
        .arg(no_config_arg())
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
        )
        .arg(
            Arg::new("install")
                .long("install")
                .action(ArgAction::SetTrue)
                .help(
                    "Install the generators that aren't found without asking, with go get -tool \
                 or go install, the project's npm, pnpm, yarn or bun, uv or pipx, mix or \
                 gleam, by downloading the Kotlin JAR, or by building the Swift generator \
                 with swift build. Without it, trevrpc asks first on a terminal, and doesn't \
                     install otherwise",
                ),
        )
        .arg(trevrpc_version_arg());
    plugin_args(language_args(command))
}

fn config_arg() -> Arg {
    Arg::new("config")
        .long("config")
        .value_name("FILE")
        .value_parser(value_parser!(PathBuf))
        .conflicts_with("no-config")
        .help("The trevrpc.toml to read, instead of the project's")
}

fn no_config_arg() -> Arg {
    Arg::new("no-config")
        .long("no-config")
        .action(ArgAction::SetTrue)
        .help("Ignore the project's trevrpc.toml")
}

/// `--trevrpc-version`: `version` of `trevrpc.toml`.
fn trevrpc_version_arg() -> Arg {
    Arg::new("trevrpc-version")
        .long("trevrpc-version")
        .value_name("VERSION")
        .help(
            "The TrevRPC version to install and find TrevRPC's generators at, and to check them \
             and the runtimes against, instead of version in trevrpc.toml",
        )
}

/// `--<language>` and `--<language>-opt` for each language.
fn language_args(mut generate: Command) -> Command {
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
    generate
}

/// `--plugin`, `--plugin-opt`, `--plugin-path`, `--plugin-scope` and `--protoc`.
fn plugin_args(generate: Command) -> Command {
    generate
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
                .help("The executable to run as protoc-gen-NAME, built-in generators included"),
        )
        .arg(
            Arg::new("plugin-scope")
                .long("plugin-scope")
                .value_name("NAME=SCOPE")
                .action(ArgAction::Append)
                .help_heading("Plugins")
                .help(
                    "The files the --plugin NAME generates: own, the given files (the default), \
                     used, those and the imported files whose messages and enums they use, \
                     imports, those and every file they import, or all, the well-known types \
                     too",
                ),
        )
        .arg(
            Arg::new("protoc")
                .long("protoc")
                .value_name("PATH")
                .value_parser(value_parser!(PathBuf))
                .help_heading("Plugins")
                .help(
                    "The protoc that runs protoc's built-in generators, such as Kotlin's Java \
                     messages, rather than the one on PATH",
                ),
        )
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
        Some(("init", matches)) => init(matches),
        Some(("generate", matches)) => generate(matches),
        Some(("watch", matches)) => watch(matches),
        Some(("validate", matches)) => validate(matches),
        Some(("schema", _)) => {
            print!("{}", schema::text());
            Ok(())
        }
        Some(("dep", matches)) => match matches.subcommand() {
            Some(("update", matches)) => dep_update(matches),
            _ => Err("unknown command".to_owned()),
        },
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

/// `trevrpc init`.
fn init(matches: &ArgMatches) -> Result<(), String> {
    let dir = match matches.get_one::<PathBuf>("dir") {
        Some(dir) => dir.clone(),
        None => current_dir()?,
    };
    init::run(&dir, matches.get_flag("force"), matches.get_flag("print"))
}

fn generate(matches: &ArgMatches) -> Result<(), String> {
    let plan = Plan::new(settings(matches)?)?;
    // Before installing: protos that don't compile fail before anything is asked.
    let mut trace = Trace::default();
    let schema = plan.compile(&mut trace);
    trace.print();
    let schema = schema?;
    plan.prepare(install_mode(matches))?;
    plan.generate(&schema)?;
    Ok(())
}

/// `trevrpc watch`.
fn watch(matches: &ArgMatches) -> Result<(), String> {
    watch::watch(
        &|| settings(matches),
        config_file(matches).as_deref(),
        install_mode(matches),
    )
}

/// Whether to install the generators that aren't found without asking: `--install`.
fn install_mode(matches: &ArgMatches) -> install::Mode {
    if matches.get_flag("install") {
        install::Mode::Always
    } else {
        install::Mode::Ask
    }
}

/// `trevrpc validate`.
fn validate(matches: &ArgMatches) -> Result<(), String> {
    let settings = settings(matches)?;
    let locator = Locator::new(settings.generator_paths.clone());
    let invocations = settings.invocations(&locator)?;
    if settings.languages.is_empty() {
        return Err(
            "nothing to validate: name a language, such as --go DIR, or give them in \
             trevrpc.toml"
                .to_owned(),
        );
    }
    let report = Report::collect(&settings, &invocations, &locator, &current_dir()?)?;
    print!("{}", report.render());
    match report.out_of_sync().len() {
        0 => Ok(()),
        1 => Err("1 generator or runtime is out of sync".to_owned()),
        count => Err(format!("{count} generators and runtimes are out of sync")),
    }
}

fn current_dir() -> Result<PathBuf, String> {
    std::env::current_dir()
        .map_err(|error| format!("failed to read the current directory: {error}"))
}

/// `trevrpc dep update`.
fn dep_update(matches: &ArgMatches) -> Result<(), String> {
    let file = config_file(matches).ok_or(
        "no trevrpc.toml: dep update resolves the deps of one, in the current directory or a \
         directory above it, or one --config names",
    )?;
    let settings = config::load(&file)?;
    let lock = settings
        .lock
        .ok_or_else(|| format!("{}: no directory for trevrpc.lock", file.display()))?;
    if settings.deps.is_empty() {
        return Err(format!("{} has no deps", file.display()));
    }
    let pins = match matches.get_raw("buf-lock") {
        None => Vec::new(),
        Some(mut values) => {
            let path = values
                .next()
                .map_or_else(|| file.with_file_name("buf.lock"), PathBuf::from);
            let pins = buflock::read(&path)?;
            if pins.is_empty() {
                return Err(format!("{} pins no modules", path.display()));
            }
            pins
        }
    };
    let (modules, repos) = deps::update(&settings.deps, &lock, &pins)?;
    eprintln!(
        "trevrpc: locked {modules} modules and {repos} git repositories in {}",
        lock.display()
    );
    Ok(())
}

/// The `trevrpc.toml` of the run: `--config`'s, or the project's, unless `--no-config`.
fn config_file(matches: &ArgMatches) -> Option<PathBuf> {
    let no_config = matches
        .try_get_one::<bool>("no-config")
        .ok()
        .flatten()
        .copied()
        .unwrap_or(false);
    if no_config {
        None
    } else if let Some(path) = matches.get_one::<PathBuf>("config") {
        Some(path.clone())
    } else {
        std::env::current_dir()
            .ok()
            .and_then(|current| config::find(&current))
    }
}

/// The settings of the run: those of the command line over those of `trevrpc.toml`.
fn settings(matches: &ArgMatches) -> Result<Settings, String> {
    let mut settings = match config_file(matches) {
        Some(path) => config::load(&path)?,
        None => Settings::default(),
    };
    // trevrpc validate takes the options of the generators, but not the inputs.
    let values = |id: &str| -> Vec<String> {
        matches
            .try_get_many::<String>(id)
            .ok()
            .flatten()
            .unwrap_or_default()
            .cloned()
            .collect()
    };
    let paths = |id: &str| -> Vec<PathBuf> {
        matches
            .try_get_many::<PathBuf>(id)
            .ok()
            .flatten()
            .unwrap_or_default()
            .cloned()
            .collect()
    };
    if let Some(version) = values("trevrpc-version").first() {
        settings.version =
            Some(Version::parse(version).map_err(|error| format!("--trevrpc-version: {error}"))?);
    }

    let inputs = paths("input");
    if !inputs.is_empty() {
        settings.inputs = inputs;
    }
    settings.includes.extend(paths("include"));
    if let Some(path) = paths("descriptor-set-out").pop() {
        settings.descriptor_set_out = Some(path);
    }
    for language in &LANGUAGES {
        let out = matches.get_one::<PathBuf>(language.name);
        let options = split_options(values(language.opt_flag).iter().map(String::as_str));
        if out.is_none() && options.is_empty() {
            continue;
        }
        let settings = settings.languages.entry(language.name).or_default();
        if let Some(out) = out {
            settings.out = Some(out.clone());
        }
        settings.options.extend(options);
    }
    add_plugins(&values("plugin"), &mut settings)?;
    set_plugin_scopes(&values("plugin-scope"), &mut settings)?;
    for value in values("plugin-opt") {
        let (name, options) = value
            .split_once(':')
            .filter(|(name, _)| !name.is_empty())
            .ok_or_else(|| format!("invalid --plugin-opt {value:?}: expected NAME:KEY[=VALUE]"))?;
        for option in split_options([options]) {
            settings.generator_options.push((name.to_owned(), option));
        }
    }
    for value in values("plugin-path") {
        let (name, path) = value
            .split_once('=')
            .filter(|(name, path)| !name.is_empty() && !path.is_empty())
            .ok_or_else(|| format!("invalid --plugin-path {value:?}: expected NAME=PATH"))?;
        settings
            .generator_paths
            .insert(name.to_owned(), PathBuf::from(path));
    }
    if let Some(protoc) = paths("protoc").pop() {
        settings.generator_paths.insert("protoc".to_owned(), protoc);
    }
    Ok(settings)
}

/// `--plugin NAME=DIR` for each of `values`. A plugin of the file that the command line names
/// again goes into the command line's directory instead, as a language does; one it names more
/// often runs more often.
fn add_plugins(values: &[String], settings: &mut Settings) -> Result<(), String> {
    let mut replaced = vec![false; settings.plugins.len()];
    for value in values {
        let (name, out) = value
            .split_once('=')
            .filter(|(name, out)| !name.is_empty() && !out.is_empty())
            .ok_or_else(|| format!("invalid --plugin {value:?}: expected NAME=DIR"))?;
        // Only the file's plugins have a flag, so only they can be replaced.
        let file_plugin = settings
            .plugins
            .iter_mut()
            .zip(replaced.iter_mut())
            .find(|(plugin, replaced)| !**replaced && plugin.name == name);
        if let Some((plugin, replaced)) = file_plugin {
            plugin.out = PathBuf::from(out);
            *replaced = true;
        } else {
            settings.plugins.push(Plugin {
                name: name.to_owned(),
                out: PathBuf::from(out),
                options: Vec::new(),
                scope: Scope::Own,
            });
        }
    }
    Ok(())
}

/// `--plugin-scope NAME=SCOPE` for each of `values`, which sets the scope of every plugin named
/// `NAME`, the file's included.
fn set_plugin_scopes(values: &[String], settings: &mut Settings) -> Result<(), String> {
    for value in values {
        let (name, scope) = value
            .split_once('=')
            .filter(|(name, _)| !name.is_empty())
            .ok_or_else(|| format!("invalid --plugin-scope {value:?}: expected NAME=SCOPE"))?;
        let scope = Scope::parse(scope).map_err(|error| format!("--plugin-scope: {error}"))?;
        let mut found = false;
        for plugin in settings
            .plugins
            .iter_mut()
            .filter(|plugin| plugin.name == name)
        {
            plugin.scope = scope;
            found = true;
        }
        if !found {
            return Err(format!(
                "--plugin-scope names {name}, which is no --plugin or [[plugin]] of the run"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_command_is_well_formed() {
        command().debug_assert();
    }

    fn settings_of(args: &[&str]) -> Settings {
        let matches = command()
            .try_get_matches_from(["trevrpc", "generate", "--no-config"].iter().chain(args))
            .unwrap();
        settings(matches.subcommand_matches("generate").unwrap()).unwrap()
    }

    #[test]
    fn plugin_options_split_after_the_generator_name() {
        assert_eq!(
            settings_of(&["--plugin-opt", "go:a=1,b=2"]).generator_options,
            [
                ("go".to_owned(), "a=1".to_owned()),
                ("go".to_owned(), "b=2".to_owned())
            ]
        );
    }

    /// `--protoc` names the protoc that runs protoc's built-in generators, as `protoc` does in
    /// `trevrpc.toml`.
    #[test]
    fn protoc_names_the_protoc_of_the_builtin_generators() {
        assert_eq!(
            settings_of(&["--protoc", "/opt/protoc"]).generator_paths,
            std::collections::BTreeMap::from([("protoc".to_owned(), PathBuf::from("/opt/protoc"))])
        );
    }

    #[test]
    fn a_plugin_of_the_file_named_again_goes_where_the_command_line_says() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("trevrpc.toml");
        std::fs::write(
            &file,
            "[[plugin]]\nname = \"cpp\"\nout = \"gen\"\nopt = [\"lite\"]\n",
        )
        .unwrap();
        let config = file.to_str().unwrap();
        let plugins = |args: &[&str]| {
            let matches = command()
                .try_get_matches_from(
                    ["trevrpc", "generate", "--config", config]
                        .iter()
                        .chain(args),
                )
                .unwrap();
            settings(matches.subcommand_matches("generate").unwrap())
                .unwrap()
                .plugins
        };
        let plugin = |out: PathBuf, options: &[&str]| Plugin {
            name: "cpp".to_owned(),
            out,
            options: options.iter().map(|option| (*option).to_owned()).collect(),
            scope: Scope::Own,
        };
        assert_eq!(
            plugins(&["--plugin", "cpp=other"]),
            [plugin(PathBuf::from("other"), &["lite"])]
        );
        assert_eq!(
            plugins(&["--plugin", "cpp=other", "--plugin", "cpp=third"]),
            [
                plugin(PathBuf::from("other"), &["lite"]),
                plugin(PathBuf::from("third"), &[])
            ]
        );
        assert_eq!(plugins(&[]), [plugin(temp.path().join("gen"), &["lite"])]);
    }

    #[test]
    fn plugin_directories_keep_their_commas() {
        assert_eq!(
            settings_of(&["--plugin", "cpp=out,dir"]).plugins,
            [Plugin {
                name: "cpp".to_owned(),
                out: PathBuf::from("out,dir"),
                options: Vec::new(),
                scope: Scope::Own,
            }]
        );
    }

    /// `--plugin-scope` sets the files of each plugin of that name, the file's included.
    #[test]
    fn plugin_scope_names_the_files_of_a_plugin() {
        let scopes = |args: &[&str]| -> Result<Vec<Scope>, String> {
            let matches = command()
                .try_get_matches_from(["trevrpc", "generate", "--no-config"].iter().chain(args))
                .unwrap();
            settings(matches.subcommand_matches("generate").unwrap())
                .map(|settings| settings.plugins.iter().map(|plugin| plugin.scope).collect())
        };
        assert_eq!(
            scopes(&[
                "--plugin",
                "cpp=a",
                "--plugin",
                "es=b",
                "--plugin-scope",
                "cpp=imports"
            ]),
            Ok(vec![Scope::Imports, Scope::Own])
        );
        assert_eq!(
            scopes(&["--plugin-scope", "cpp=all"]),
            Err(
                "--plugin-scope names cpp, which is no --plugin or [[plugin]] of the run"
                    .to_owned()
            )
        );
        assert!(
            scopes(&["--plugin", "cpp=a", "--plugin-scope", "cpp=every"])
                .unwrap_err()
                .starts_with("--plugin-scope: unknown scope \"every\": expected \"own\"")
        );
    }
}
