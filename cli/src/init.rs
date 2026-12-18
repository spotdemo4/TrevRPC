//! `trevrpc init`: a `trevrpc.toml` for a directory, from what it holds, with a comment on each
//! setting that says where it comes from.
//!
//! - The inputs are the modules of a buf setup, or else the import roots of the `.proto` files,
//!   which their packages tell (see [`protos`]); vendored protos are includes. A buf setup's deps
//!   are the deps.
//! - The languages are those whose `TrevRPC` generators `buf.gen.yaml` runs, whose `TrevRPC`
//!   generators wrote code that is there, or whose projects depend on their `TrevRPC` runtime;
//!   or, when there are none of those, every language with a project, by its manifest, or with
//!   code its messages' generator wrote.
//! - A language's output directory and options are those of its plugins in `buf.gen.yaml`, or
//!   else the directory its generators already wrote code into, or else where its project's build
//!   tool keeps sources (see [`projects::convention`]).
//! - The version is the one the runtimes are locked at when they agree, or else, with none found,
//!   the version of the built-in Rust generator, which is this `trevrpc`'s.

mod buf;
mod generated;
mod projects;
mod protos;
mod tree;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::path::{Component, Path, PathBuf};

use crate::config;
use crate::embedded;
use crate::fileoptions::FileOption;
use crate::languages::{LANGUAGES, Language};
use crate::plugin::Runner;
use crate::runtime::Locked;
use crate::schema;
use crate::scope::Scope;
use crate::version::Version;
use tree::Tree;

/// The widest a comment's lines get.
const WIDTH: usize = 100;

/// The defaults that buf's plugins have and the languages' don't, which a plugin of
/// `buf.gen.yaml` without the option ran with: by generator, the option's keys and the default.
/// protoc-gen-go writes files under their import paths, while `trevrpc` writes them beside their
/// protos, as protoc-gen-trevrpc-go does.
const BUF_DEFAULTS: [(&str, &[&str], &str); 1] = [("go", &["paths", "module"], "paths=import")];

/// What `trevrpc init` writes, and why, which its comments say.
#[derive(Debug, Default, PartialEq, Eq)]
struct Proposal {
    version: Option<Version>,
    version_why: Vec<String>,
    inputs: Vec<PathBuf>,
    inputs_why: String,
    /// What the file can't say as the setup it comes from did.
    notes: Vec<String>,
    includes: Vec<PathBuf>,
    deps: Vec<String>,
    deps_why: Vec<String>,
    languages: Vec<LanguageEntry>,
    plugins: Vec<PluginEntry>,
}

/// `[<language>]`.
#[derive(Debug, PartialEq, Eq)]
struct LanguageEntry {
    language: &'static str,
    out: PathBuf,
    options: Vec<String>,
    why: Vec<String>,
    /// `[<language>.<generator>]`, by generator.
    generators: BTreeMap<String, GeneratorEntry>,
}

/// `[[plugin]]`.
#[derive(Debug, PartialEq, Eq)]
struct PluginEntry {
    name: String,
    out: PathBuf,
    options: Vec<String>,
    path: Option<PathBuf>,
    scope: Scope,
    why: Vec<String>,
}

/// `[<language>.<generator>]`.
#[derive(Debug, Default, PartialEq, Eq)]
struct GeneratorEntry {
    options: Vec<String>,
    path: Option<PathBuf>,
}

/// `trevrpc init`: writes the `trevrpc.toml` of `dir`, replacing one that is there only when
/// `force`, or prints it instead when `print`.
pub fn run(dir: &Path, force: bool, print: bool) -> Result<(), String> {
    let tree = Tree::scan(dir)?;
    if let Some(warning) = &tree.warning {
        eprintln!("trevrpc: warning: {warning}");
    }
    let file = tree.root.join(config::FILE_NAME);
    if !print && !force && file.exists() {
        return Err(format!(
            "{} already exists: --force replaces it, and --print prints the new one instead",
            file.display()
        ));
    }
    let proposal = propose(&tree)?;
    let text = render(&proposal)?;
    // What init writes, generate must read.
    config::parse(&text, &tree.root)
        .map_err(|error| format!("trevrpc init wrote a trevrpc.toml it can't read: {error}"))?;
    if print {
        print!("{text}");
        return Ok(());
    }
    let written = if force {
        fs::write(&file, &text)
    } else {
        // Not over a file made since it was looked for.
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)
            .and_then(|mut opened| opened.write_all(text.as_bytes()))
    };
    written.map_err(|error| format!("{}: {error}", file.display()))?;
    eprintln!("trevrpc: wrote {}", file.display());
    if proposal.languages.is_empty() {
        eprintln!("trevrpc: no language found: name each in it, such as [go] with out = \"gen\"");
    }
    for entry in &proposal.languages {
        eprintln!(
            "  {:<8} {}",
            entry.language,
            path_text(&entry.out).unwrap_or_default()
        );
    }
    if proposal.deps.is_empty() {
        eprintln!("trevrpc: check it, then run `trevrpc generate`");
    } else {
        eprintln!(
            "trevrpc: check it, then run `trevrpc dep update` to lock its deps, and `trevrpc \
             generate`"
        );
    }
    Ok(())
}

/// The `trevrpc.toml` of `tree`.
fn propose(tree: &Tree) -> Result<Proposal, String> {
    let buf = buf::read(tree)?;
    let mut proposal = Proposal::default();
    sources(tree, &buf, &mut proposal)?;
    if !buf.unread.is_empty() {
        let unread = buf
            .unread
            .iter()
            .map(|file| path_text(file))
            .collect::<Result<Vec<_>, _>>()?;
        proposal.notes.push(format!(
            "{} {} not read: trevrpc init reads one buf setup, the shallowest. Add the inputs and \
             deps of the others by hand.",
            unread.join(", "),
            if unread.len() == 1 { "is" } else { "are" },
        ));
    }
    if let Some(managed) = &buf.managed {
        proposal.notes.push(format!(
            "{} enables managed mode, of which trevrpc has go_package_prefix, \
             java_package_prefix and java_multiple_files, for the protos that don't declare \
             them: the protos keep the other file options they declare.",
            path_text(managed)?
        ));
    }
    let inputs = protos::inputs(tree, &proposal.inputs);
    let projects = projects::find(tree);
    let generated = generated::find(tree, &inputs);
    let selected = select(&buf, &projects, &generated);

    let mut consumed = vec![false; buf.plugins.len()];
    for language in LANGUAGES
        .iter()
        .filter(|language| selected.contains(language.name))
    {
        let entries: Vec<(usize, &buf::Plugin)> = buf
            .plugins
            .iter()
            .enumerate()
            .filter(|(_, plugin)| generator_of(language, &plugin.name).is_some())
            .collect();
        let entry = if entries.is_empty() {
            let Some(entry) = from_tree(tree, language, &projects, &generated, inputs.editions)
            else {
                continue;
            };
            entry
        } else {
            for (index, _) in &entries {
                if let Some(consumed) = consumed.get_mut(*index) {
                    *consumed = true;
                }
            }
            let plugins: Vec<&buf::Plugin> = entries.iter().map(|(_, plugin)| *plugin).collect();
            let mut entry = from_buf(language, &plugins)?;
            managed_options(language, &buf, &inputs, &mut entry)?;
            entry
        };
        proposal.languages.push(entry);
    }
    for (plugin, _) in buf
        .plugins
        .iter()
        .zip(&consumed)
        .filter(|(_, consumed)| !**consumed)
    {
        other_plugin(plugin, &mut proposal)?;
    }
    pin(tree, &mut proposal);
    Ok(proposal)
}

/// The inputs, includes and deps: a buf setup's, or else the protos' roots.
fn sources(tree: &Tree, buf: &buf::Buf, proposal: &mut Proposal) -> Result<(), String> {
    if buf.inputs.is_empty() {
        let roots = protos::find(tree);
        proposal.inputs = roots.inputs;
        proposal.includes = roots.includes;
        "The directories of the .proto files, from which their paths spell their packages."
            .clone_into(&mut proposal.inputs_why);
    } else {
        proposal.inputs.clone_from(&buf.inputs);
        let from = buf
            .config
            .as_deref()
            .or_else(|| buf.plugins.first().map(|plugin| plugin.file.as_path()))
            .map(path_text)
            .transpose()?
            .unwrap_or_default();
        proposal.inputs_why = format!("The modules of {from}.");
    }
    if proposal.inputs.is_empty() {
        return Err(format!(
            "found no .proto files in {}: trevrpc init describes a directory that has them",
            tree.root.display()
        ));
    }
    if let Some(config) = buf.config.as_deref().filter(|_| !buf.deps.is_empty()) {
        let config = path_text(config)?;
        let (carried, deps): (Vec<String>, Vec<String>) =
            buf.deps.iter().cloned().partition(|dep| {
                embedded::MODULES.contains(&dep.split(':').next().unwrap_or_default())
            });
        if !deps.is_empty() {
            proposal.deps_why.push(format!(
                "The deps of {config}, which `trevrpc dep update` locks in trevrpc.lock."
            ));
        }
        if !carried.is_empty() {
            proposal.deps_why.push(format!(
                "{config}'s {} {} left out: trevrpc carries {} files.",
                carried.join(" and "),
                if carried.len() == 1 { "is" } else { "are" },
                if carried.len() == 1 { "its" } else { "their" },
            ));
        }
        proposal.deps = deps;
    }
    Ok(())
}

/// A plugin of `buf.gen.yaml` of no language: a `[[plugin]]`.
fn other_plugin(plugin: &buf::Plugin, proposal: &mut Proposal) -> Result<(), String> {
    let mut why = vec![format!(
        "protoc-gen-{} of {}.",
        plugin.name,
        path_text(&plugin.file)?
    )];
    if let Some(remote) = &plugin.remote {
        why.push(format!(
            "buf ran it as the remote plugin {remote}: trevrpc runs protoc-gen-{} from PATH, \
             which must have it.",
            plugin.name
        ));
    }
    proposal.plugins.push(PluginEntry {
        name: plugin.name.clone(),
        out: plugin.out.clone(),
        options: plugin.options.clone(),
        path: plugin.path.clone(),
        scope: plugin.scope,
        why,
    });
    Ok(())
}

/// The languages to generate.
fn select(
    buf: &buf::Buf,
    projects: &[projects::Project],
    generated: &[generated::Found],
) -> BTreeSet<&'static str> {
    let buf_languages = |trevrpc_only: bool| {
        buf.plugins.iter().filter_map(move |plugin| {
            LANGUAGES.iter().find_map(|language| {
                let generator = generator_of(language, &plugin.name)?;
                (!trevrpc_only || generator.trevrpc).then_some(language.name)
            })
        })
    };
    let mut selected: BTreeSet<&'static str> = buf_languages(true)
        .chain(
            generated
                .iter()
                .filter(|found| found.trevrpc)
                .map(|found| found.language),
        )
        .chain(
            projects
                .iter()
                .filter(|project| project.uses_runtime)
                .map(|project| project.language),
        )
        .collect();
    if selected.is_empty() {
        selected = buf_languages(false)
            .chain(generated.iter().map(|found| found.language))
            .chain(projects.iter().map(|project| project.language))
            .collect();
    }
    selected
}

/// The generator of `language` named `name`.
fn generator_of(language: &Language, name: &str) -> Option<crate::languages::Plugin> {
    language
        .generators
        .iter()
        .find(|plugin| plugin.name == name)
        .copied()
}

/// A language whose plugins `buf.gen.yaml` runs: in the directory of its `TrevRPC` plugin, or
/// else of its first, with their options, each as the language's when the language gives it to
/// the plugins that had it, and else as that generator's alone.
fn from_buf(language: &Language, plugins: &[&buf::Plugin]) -> Result<LanguageEntry, String> {
    let main = plugins
        .iter()
        .find(|plugin| generator_of(language, &plugin.name).is_some_and(|plugin| plugin.trevrpc))
        .or_else(|| plugins.first())
        .ok_or("no plugins")?;
    let names: Vec<String> = plugins
        .iter()
        .map(|plugin| format!("protoc-gen-{}", plugin.name))
        .collect();
    let mut why = vec![format!(
        "{} of {}.",
        names.join(" and "),
        path_text(&main.file)?
    )];
    for plugin in plugins {
        if plugin.out != main.out {
            why.push(format!(
                "buf wrote protoc-gen-{}'s files to {}, and trevrpc writes them with the others.",
                plugin.name,
                path_text(&plugin.out)?
            ));
        }
    }
    // The messages' generators built in take fewer options than the executables buf ran.
    let mut kept: Vec<buf::Plugin> = Vec::new();
    for plugin in plugins {
        let mut plugin = (*plugin).clone();
        let taken =
            generator_of(language, &plugin.name).and_then(|generator| match generator.runner {
                Runner::Builtin(builtin) => builtin.options,
                _ => None,
            });
        if let Some(taken) = taken {
            let (options, dropped): (Vec<String>, Vec<String>) = plugin
                .options
                .into_iter()
                .partition(|option| taken.contains(&option.split('=').next().unwrap_or_default()));
            if !dropped.is_empty() {
                why.push(format!(
                    "The built-in {} generator takes only {} of protoc-gen-{}'s options: {} {} \
                     left out.",
                    plugin.name,
                    taken.join(", "),
                    plugin.name,
                    dropped.join(", "),
                    if dropped.len() == 1 { "is" } else { "are" },
                ));
            }
            plugin.options = options;
        }
        kept.push(plugin);
    }
    let plugins: Vec<&buf::Plugin> = kept.iter().collect();
    let plugins = plugins.as_slice();
    let (options, single) = route(language, plugins);
    let mut generators: BTreeMap<String, GeneratorEntry> = BTreeMap::new();
    for (name, option) in single {
        let entry = generators.entry(name).or_default();
        if !entry.options.contains(&option) {
            entry.options.push(option);
        }
    }
    for plugin in plugins {
        if let Some(path) = &plugin.path {
            generators.entry(plugin.name.clone()).or_default().path = Some(path.clone());
        }
    }
    Ok(LanguageEntry {
        language: language.name,
        out: main.out.clone(),
        options,
        why,
        generators,
    })
}

/// The options of `language` that give the protos the file options buf's managed mode gave them
/// (see [`crate::fileoptions`]). A value that every input proto the option reaches gets, by a rule
/// for every proto or for their paths, becomes the option, whatever managed mode's rules give other
/// paths, such as vendored protos it leaves alone; when the input protos get different values, Go's
/// become `M` options for each input proto without a `go_package`, and Kotlin's are left out.
fn managed_options(
    language: &Language,
    buf: &buf::Buf,
    inputs: &protos::Inputs,
    entry: &mut LanguageEntry,
) -> Result<(), String> {
    let options: &[(FileOption, &Option<buf::ManagedOption>)] = &[
        (FileOption::GoPackagePrefix, &buf.go_package_prefix),
        (FileOption::JavaPackagePrefix, &buf.java_package_prefix),
        (FileOption::JavaMultipleFiles, &buf.java_multiple_files),
    ];
    for (file_option, managed) in options {
        let Some(managed) = managed
            .as_ref()
            .filter(|_| language.file_options.contains(file_option))
        else {
            continue;
        };
        let key = file_option.key();
        let file = path_text(&managed.file)?;
        // A go_package_prefix doesn't reach the protos that declare a go_package.
        let mut reached = inputs
            .files
            .iter()
            .filter(|input| *file_option != FileOption::GoPackagePrefix || !input.go_package);
        // The value of the first input proto it reaches, or without any, of every proto.
        let value = match reached.next() {
            Some(first) => managed.value_at(&first.path),
            None => managed.value.as_deref(),
        };
        match value {
            Some(value) if reached.all(|input| managed.value_at(&input.path) == Some(value)) => {
                let option = match file_option {
                    FileOption::JavaMultipleFiles if value == "true" => key.to_owned(),
                    // protoc's default.
                    FileOption::JavaMultipleFiles => continue,
                    _ => format!("{key}={value}"),
                };
                entry.options.push(option);
                entry.why.push(format!(
                    "{key} gives the protos without the option what managed mode's {key} of \
                     {file} gave them."
                ));
            }
            _ if *file_option == FileOption::GoPackagePrefix => {
                managed_go_packages(managed, inputs, entry)?;
            }
            _ => {
                let disabled = inputs
                    .files
                    .iter()
                    .any(|input| managed.value_at(&input.path).is_none());
                let why = if disabled {
                    "leaves some of the protos alone with disable"
                } else {
                    "differs by path"
                };
                entry.why.push(format!(
                    "Managed mode's {key} of {file} {why}, which {key} can't: set the option in \
                     those protos instead."
                ));
            }
        }
    }
    Ok(())
}

/// The `M` options that give each input proto without a `go_package` the import path buf's
/// managed mode gave it, for a `go_package_prefix` that differs by path.
fn managed_go_packages(
    prefix: &buf::ManagedOption,
    inputs: &protos::Inputs,
    entry: &mut LanguageEntry,
) -> Result<(), String> {
    let mut count = 0_usize;
    for file in inputs.files.iter().filter(|file| !file.go_package) {
        if let Some(go_package) = prefix.go_package(&file.path, file.package.as_deref()) {
            let option = format!("M{}={go_package}", path_text(&file.path)?);
            if !entry.options.contains(&option) {
                entry.options.push(option);
                count = count.saturating_add(1);
            }
        }
    }
    if count > 0 {
        entry.why.push(format!(
            "import_paths give the protos without a go_package the import paths that managed \
             mode's go_package_prefix of {} gave them.",
            path_text(&prefix.file)?
        ));
    }
    Ok(())
}

/// The options of `language` and the options of single generators, `(generator, option)`, that
/// give each of `plugins` the options it had in `buf.gen.yaml`, those buf gave it by default
/// included ([`BUF_DEFAULTS`]).
fn route(language: &Language, plugins: &[&buf::Plugin]) -> (Vec<String>, Vec<(String, String)>) {
    let had: Vec<(&str, Vec<String>)> = plugins
        .iter()
        .map(|plugin| {
            let mut options = plugin.options.clone();
            for (generator, keys, default) in BUF_DEFAULTS {
                let has_key = options
                    .iter()
                    .any(|option| keys.contains(&option.split('=').next().unwrap_or_default()));
                if plugin.name == generator && !has_key {
                    options.push(default.to_owned());
                }
            }
            (plugin.name.as_str(), options)
        })
        .collect();
    let base: Vec<String> = language
        .enabling
        .iter()
        .filter(|(generator, _)| plugins.iter().any(|plugin| plugin.name == *generator))
        .map(|(_, option)| (*option).to_owned())
        .collect();
    let in_buf = |name: &str| plugins.iter().any(|plugin| plugin.name == name);
    let mut options = base.clone();
    let mut single = Vec::new();
    for (name, plugin_options) in &had {
        for option in plugin_options {
            let holders: Vec<&str> = had
                .iter()
                .filter(|(_, options)| options.contains(option))
                .map(|(name, _)| *name)
                .collect();
            let mut trial = base.clone();
            trial.push(option.clone());
            let receivers: Vec<&str> = language
                .plan(&trial)
                .map(|plan| {
                    plan.iter()
                        .filter(|(_, options)| options.contains(option))
                        .map(|(plugin, _)| plugin.name)
                        .collect()
                })
                .unwrap_or_default();
            let shared = receivers.contains(name)
                && receivers
                    .iter()
                    .all(|receiver| !in_buf(receiver) || holders.contains(receiver));
            if shared {
                if !options.contains(option) {
                    options.push(option.clone());
                }
            } else {
                let entry = ((*name).to_owned(), option.clone());
                if !single.contains(&entry) {
                    single.push(entry);
                }
            }
        }
    }
    (options, single)
}

/// A language that `buf.gen.yaml` doesn't run: where its generators already wrote code, or else
/// where its project keeps sources.
fn from_tree(
    tree: &Tree,
    language: &Language,
    projects: &[projects::Project],
    generated: &[generated::Found],
    editions: bool,
) -> Option<LanguageEntry> {
    let mut why = Vec::new();
    let out = if let Some(found) = generated
        .iter()
        .find(|found| found.language == language.name)
    {
        let names: Vec<String> = found
            .generators
            .iter()
            .map(|name| format!("protoc-gen-{name}"))
            .collect();
        why.push(format!(
            "The code {} generated is here ({} {}).",
            names.join(" and "),
            found.files,
            if found.files == 1 { "file" } else { "files" }
        ));
        found.out.clone()
    } else {
        let mut candidates: Vec<&projects::Project> = projects
            .iter()
            .filter(|project| project.language == language.name)
            .collect();
        // Those that use the runtime, then the shallowest.
        candidates.sort_by_key(|project| {
            (
                !project.uses_runtime,
                project.dir().components().count(),
                project.manifest.clone(),
            )
        });
        let project = candidates.first()?;
        let manifest = path_text(&project.manifest).ok()?;
        let runtime = language.runtime.name();
        if project.uses_runtime {
            why.push(format!("{manifest} depends on {runtime}."));
        } else {
            why.push(format!(
                "{manifest} is a project of the language, which doesn't depend on {runtime} yet."
            ));
        }
        let others: Vec<String> = candidates
            .iter()
            .skip(1)
            .filter(|other| other.uses_runtime == project.uses_runtime)
            .filter_map(|other| path_text(&other.manifest).ok())
            .collect();
        if let Some(first) = others.first() {
            let listed = match others.len() {
                1 => first.clone(),
                2 => others.join(" and "),
                count => format!("{first} and {} more", count.saturating_sub(1)),
            };
            why.push(format!(
                "Not {listed}, as a language generates into one directory: change out to pick \
                 another."
            ));
        }
        projects::convention(tree, language.name, project.dir())
    };
    let mut options = Vec::new();
    if language.name == "js" && typescript(tree, &out) {
        options.push("target=ts".to_owned());
        why.push("Its package has a tsconfig.json.".to_owned());
    }
    if language.name == "rust" && editions {
        options.push("codec=buffa".to_owned());
        why.push("Editions files need buffa's messages: prost reads none.".to_owned());
    }
    Some(LanguageEntry {
        language: language.name,
        out,
        options,
        why,
        generators: BTreeMap::new(),
    })
}

/// Whether the package of `out`, the nearest directory at or above it with a `package.json`,
/// has a `tsconfig.json`.
fn typescript(tree: &Tree, out: &Path) -> bool {
    out.ancestors()
        .find(|dir| tree.contains(&dir.join("package.json")))
        .is_some_and(|dir| tree.contains(&dir.join("tsconfig.json")))
}

/// The version to pin: the one the runtimes of the languages are locked at, when they agree; none
/// when they don't; and the built-in generator's when no runtime is found.
fn pin(tree: &Tree, proposal: &mut Proposal) {
    let mut found: Vec<(String, Locked)> = Vec::new();
    for entry in &proposal.languages {
        let Some(language) = LANGUAGES
            .iter()
            .find(|language| language.name == entry.language)
        else {
            continue;
        };
        for runtime in language
            .runtime
            .find(&tree.root.join(&entry.out), &tree.root)
        {
            let file = runtime.file.strip_prefix(&tree.root).map_or_else(
                |_| runtime.file.display().to_string(),
                |file| path_text(file).unwrap_or_default(),
            );
            let found_entry = (file, runtime.version);
            if !found.contains(&found_entry) {
                found.push(found_entry);
            }
        }
    }
    let mut versions: Vec<&Locked> = Vec::new();
    for (_, version) in &found {
        if !versions.contains(&version) {
            versions.push(version);
        }
    }
    match (versions.len(), versions.first()) {
        (0, _) => {
            proposal.version = Some(Version::builtin());
            proposal.version_why = vec![
                "The TrevRPC release: that of this trevrpc's built-in Rust generator, as no \
                 runtime is locked yet. Add the runtimes at it."
                    .to_owned(),
            ];
        }
        (1, Some(Locked::Release(version))) => {
            proposal.version = Some(version.clone());
            let files: Vec<&str> = found.iter().map(|(file, _)| file.as_str()).collect();
            proposal.version_why = vec![format!(
                "The TrevRPC release that {} {} the runtime at.",
                files.join(", "),
                if files.len() == 1 { "locks" } else { "lock" }
            )];
        }
        _ => {
            proposal.version_why = vec![
                "The runtimes are at different versions, or at one that no release is at, so \
                 no TrevRPC release is pinned. Pin one with version = \"<release>\" once they \
                 agree; `trevrpc validate` lists them:"
                    .to_owned(),
            ];
            proposal.version_why.extend(
                found
                    .iter()
                    .map(|(file, version)| format!("  {file}: {version}")),
            );
        }
    }
}

/// The text of `proposal`, as `trevrpc.toml`.
fn render(proposal: &Proposal) -> Result<String, String> {
    // First, where editors look for it.
    let mut text = format!("{}\n", schema::directive());
    comment(
        &mut text,
        "Written by `trevrpc init` from what this directory holds: check it, then run `trevrpc \
         generate`. Relative paths are relative to this file. See \
         https://trev.zip/llc/TrevRPC/src/branch/main/cli#trevrpctoml",
    );
    for note in &proposal.notes {
        text.push_str("#\n");
        comment(&mut text, note);
    }
    text.push('\n');
    for why in &proposal.version_why {
        comment(&mut text, why);
    }
    if let Some(version) = &proposal.version {
        let _ = writeln!(text, "version = {}", string(version.as_str()));
    }
    comment(&mut text, &proposal.inputs_why);
    let _ = writeln!(text, "inputs = {}", paths(&proposal.inputs)?);
    if !proposal.includes.is_empty() {
        comment(
            &mut text,
            "Vendored .proto files, which the inputs import but which aren't generated.",
        );
        let _ = writeln!(text, "includes = {}", paths(&proposal.includes)?);
    }
    for why in &proposal.deps_why {
        comment(&mut text, why);
    }
    if !proposal.deps.is_empty() {
        let deps: Vec<&str> = proposal.deps.iter().map(String::as_str).collect();
        let _ = writeln!(text, "deps = {}", strings(&deps));
    }
    if proposal.languages.is_empty() {
        text.push('\n');
        comment(
            &mut text,
            "No language was found: name each to generate in a table of its own, such as:",
        );
        comment(&mut text, "[go]");
        comment(&mut text, "out = \"gen\"");
    }
    for entry in &proposal.languages {
        text.push('\n');
        for why in &entry.why {
            comment(&mut text, why);
        }
        let _ = writeln!(text, "[{}]", entry.language);
        let _ = writeln!(text, "out = {}", string(&path_text(&entry.out)?));
        let language = LANGUAGES
            .iter()
            .find(|language| language.name == entry.language)
            .ok_or("no such language")?;
        let (keys, rest) = config::language_keys(language, &entry.options);
        // Tables after the keys, as TOML puts their entries under them.
        let (tables, values): (Vec<_>, Vec<_>) = keys
            .iter()
            .partition(|(_, value)| matches!(value, toml::Value::Table(_)));
        for (name, value) in values {
            let _ = writeln!(text, "{name} = {value}");
        }
        options(&mut text, &rest);
        for (name, value) in tables {
            let toml::Value::Table(table) = value else {
                continue;
            };
            text.push('\n');
            let _ = writeln!(text, "[{}.{name}]", entry.language);
            for (entry_key, entry_value) in table {
                let _ = writeln!(text, "{} = {entry_value}", key(entry_key));
            }
        }
        for (name, generator) in &entry.generators {
            text.push('\n');
            let _ = writeln!(text, "[{}.{}]", entry.language, key(name));
            options(&mut text, &generator.options);
            if let Some(path) = &generator.path {
                let _ = writeln!(text, "path = {}", string(&path_text(path)?));
            }
        }
    }
    for plugin in &proposal.plugins {
        text.push('\n');
        for why in &plugin.why {
            comment(&mut text, why);
        }
        text.push_str("[[plugin]]\n");
        let _ = writeln!(text, "name = {}", string(&plugin.name));
        let _ = writeln!(text, "out = {}", string(&path_text(&plugin.out)?));
        options(&mut text, &plugin.options);
        if let Some(path) = &plugin.path {
            let _ = writeln!(text, "path = {}", string(&path_text(path)?));
        }
        if plugin.scope != Scope::Own {
            let _ = writeln!(text, "scope = {}", string(plugin.scope.name()));
        }
    }
    Ok(text)
}

/// `opt = [...]`, when there are options.
fn options(text: &mut String, options: &[String]) {
    if !options.is_empty() {
        let options: Vec<&str> = options.iter().map(String::as_str).collect();
        let _ = writeln!(text, "opt = {}", strings(&options));
    }
}

/// `text` as `#` comment lines of at most [`WIDTH`] characters, where its words allow.
fn comment(text: &mut String, comment: &str) {
    let indent: String = comment.chars().take_while(|c| *c == ' ').collect();
    let mut line = format!("#{indent}");
    // Any whitespace, a line break in a path or a remote included, separates words, so that no
    // text gets out of the comment.
    for word in comment.split_whitespace() {
        if line.len() > indent.len().saturating_add(1)
            && line.len().saturating_add(1).saturating_add(word.len()) > WIDTH
        {
            text.push_str(&line);
            text.push('\n');
            line = format!("#{indent}");
        }
        line.push(' ');
        line.push_str(word);
    }
    text.push_str(&line);
    text.push('\n');
}

/// A TOML string.
fn string(value: &str) -> String {
    toml::Value::String(value.to_owned()).to_string()
}

/// A TOML array of strings.
fn strings(values: &[&str]) -> String {
    let values: Vec<String> = values.iter().map(|value| string(value)).collect();
    format!("[{}]", values.join(", "))
}

/// A TOML array of paths.
fn paths(values: &[PathBuf]) -> Result<String, String> {
    let values = values
        .iter()
        .map(|path| path_text(path))
        .collect::<Result<Vec<_>, _>>()?;
    let values: Vec<&str> = values.iter().map(String::as_str).collect();
    Ok(strings(&values))
}

/// A TOML key: bare when it can be.
fn key(name: &str) -> String {
    if !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    {
        name.to_owned()
    } else {
        string(name)
    }
}

/// A relative path as `trevrpc.toml` writes it, with `/` between its parts, and `.` for the
/// directory itself.
fn path_text(path: &Path) -> Result<String, String> {
    let parts = path
        .components()
        .map(|component| match component {
            Component::ParentDir => Some(".."),
            other => other.as_os_str().to_str(),
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| format!("{}: not UTF-8", path.display()))?;
    Ok(if parts.is_empty() {
        ".".to_owned()
    } else {
        parts.join("/")
    })
}

/// `path` without its `.` parts, and with each `..` taking off the part before it, if any.
fn normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let last_is_normal = matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                );
                if last_is_normal {
                    normalized.pop();
                } else {
                    normalized.push("..");
                }
            }
            other => normalized.push(other),
        }
    }
    normalized
}

#[cfg(test)]
mod tests;
