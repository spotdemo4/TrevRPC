//! The command line.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Arg, ArgAction, ArgMatches, Command, value_parser};

use crate::buflock;
use crate::compile::compile;
use crate::config;
use crate::deps;
use crate::install;
use crate::languages::LANGUAGES;
use crate::output::Output;
use crate::plugin::{self, Locator};
use crate::settings::{Plugin, Settings, split_options};
use crate::sync::Report;
use crate::version::Version;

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

fn command() -> Command {
    let mut generate = Command::new("generate")
        .visible_alias("gen")
        .about(GENERATE_ABOUT)
        .long_about(GENERATE_LONG_ABOUT)
        .after_help(GENERATE_EXAMPLES)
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
        );
    generate = plugin_args(language_args(generate.arg(trevrpc_version_arg())));

    let validate = plugin_args(language_args(
        Command::new("validate")
            .about("Check that TrevRPC's generators and runtimes are at one version")
            .long_about(VALIDATE_LONG_ABOUT)
            .arg(config_arg())
            .arg(no_config_arg())
            .arg(trevrpc_version_arg()),
    ));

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
        .subcommand(generate)
        .subcommand(validate)
        .subcommand(dep)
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

/// `--plugin`, `--plugin-opt` and `--plugin-path`.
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
                .help(
                    "The executable to run as protoc-gen-NAME, built-in generators included; \
                     protoc=PATH names protoc, which runs its built-in generators",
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
        Some(("generate", matches)) => generate(matches),
        Some(("validate", matches)) => validate(matches),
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

fn generate(matches: &ArgMatches) -> Result<(), String> {
    let mut settings = settings(matches)?;
    if !settings.deps.is_empty() {
        let lock = settings
            .lock
            .as_ref()
            .ok_or("deps need a trevrpc.toml, beside which trevrpc.lock goes")?;
        // After the include paths, so a schema's own copy of a file wins, as it does over the
        // built-in protos.
        let roots = deps::import_roots(&settings.deps, lock)?;
        settings.includes.extend(roots);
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
    let schema = compile(&settings.inputs, &settings.includes)?;
    let mode = if matches.get_flag("install") {
        install::Mode::Always
    } else {
        install::Mode::Ask
    };
    install::missing(&invocations, &locator, mode)?;
    // Before the generators run: the check runs each of TrevRPC's to ask its version, which one
    // from before --version may take for an empty request.
    let report = Report::collect(&settings, &invocations, &locator, &current_dir()?)?;
    for warning in report.warnings() {
        eprintln!("trevrpc: warning: {warning}");
    }

    // Every generator runs at once: most are processes of their own.
    let results: Vec<_> = std::thread::scope(|scope| {
        // Collected, so that every generator is spawned before any is joined.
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
    if let Some(path) = &settings.descriptor_set_out {
        output.add(path, "--descriptor-set-out", schema.files.descriptor_set())?;
    }
    for (invocation, result) in invocations.iter().zip(results) {
        match result {
            Ok(files) => {
                // In the order of the generators, as protoc runs them, so that a generator can
                // insert into the files of those before it.
                for file in files {
                    let path = invocation.out.join(&file.path);
                    let result = match &file.insertion_point {
                        Some(point) => output.insert(&path, &invocation.name, point, file.content),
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
    output.write()?;
    Ok(())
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
    // A plugin of the file that the command line names again goes into the command line's
    // directory instead, as a language does; one it names more often runs more often.
    let mut replaced = vec![false; settings.plugins.len()];
    for value in values("plugin") {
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
            });
        }
    }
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
    Ok(settings)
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
                options: Vec::new()
            }]
        );
    }
}
