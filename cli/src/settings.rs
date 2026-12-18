//! What a run generates, from `trevrpc.toml` and the command line, which both fill these
//! settings, and the generators it runs.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::fileoptions::Defaults;
use crate::languages::LANGUAGES;
use crate::plugin::{self, Invocation, Locator, Runner};
use crate::scope::Scope;
use crate::version::Version;

/// What a run generates.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// Proto files and directories to generate.
    pub inputs: Vec<PathBuf>,
    /// Import roots whose files are imported but not generated.
    pub includes: Vec<PathBuf>,
    /// Where to write the compiled descriptors.
    pub descriptor_set_out: Option<PathBuf>,
    /// The languages to generate, by name.
    pub languages: BTreeMap<&'static str, Language>,
    /// Other generators to run.
    pub plugins: Vec<Plugin>,
    /// Options for single generators, by generator name, after those of their language.
    pub generator_options: Vec<(String, String)>,
    /// The executables of generators, by generator name.
    pub generator_paths: BTreeMap<String, PathBuf>,
    /// buf Schema Registry modules and git repositories whose files the inputs import (see
    /// [`crate::deps`]).
    pub deps: Vec<Dep>,
    /// The lock file of `deps`, beside `trevrpc.toml`.
    pub lock: Option<PathBuf>,
    /// The `TrevRPC` version that `TrevRPC`'s generators are installed and found at, and that `trevrpc
    /// validate` checks them and the runtimes against.
    pub version: Option<Version>,
}

/// A dependency of `deps`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Dep {
    /// A buf Schema Registry module, `registry/owner/module[:ref]`.
    Bsr(String),
    /// A git repository.
    Git(GitDep),
}

/// A git repository of `deps`: `{ git = URL, ref = REF, path = DIR }`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitDep {
    /// The repository, as git takes it; a relative local path is relative to `trevrpc.toml`.
    pub git: String,
    /// A tag, a branch, or a full commit SHA.
    #[serde(rename = "ref")]
    pub reference: String,
    /// The directory of the repository that is an import root, normalized; the root when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl GitDep {
    /// The import root's directory in the repository, empty for its root.
    pub fn dir(&self) -> &str {
        self.path.as_deref().unwrap_or_default()
    }
}

/// A language to generate.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Language {
    pub out: Option<PathBuf>,
    pub options: Vec<String>,
}

/// A generator to run besides those of the languages: `protoc-gen-<name>`, or protoc's built-in
/// generator `<name>`.
#[derive(Debug, PartialEq, Eq)]
pub struct Plugin {
    pub name: String,
    pub out: PathBuf,
    pub options: Vec<String>,
    /// The files it generates: the inputs, unless `scope` or `--plugin-scope` says otherwise.
    pub scope: Scope,
}

/// Options as `key[=value]` entries: each value can hold several separated by commas, as protoc's
/// `--<name>_opt` can.
pub fn split_options<'a>(values: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    values
        .into_iter()
        .flat_map(|value| value.split(','))
        .filter(|option| !option.is_empty())
        .map(str::to_owned)
        .collect()
}

impl Settings {
    /// The language named `name`, or `alias`, as `--<name>` and `[<name>]` take it.
    pub fn language_name(name: &str) -> Option<&'static str> {
        LANGUAGES
            .iter()
            .find(|language| language.name == name || language.alias == Some(name))
            .map(|language| language.name)
    }

    /// The generators to run: those of each language, in the order of [`LANGUAGES`], then the
    /// plugins, with the options for single generators after their language's.
    pub fn invocations(&self, locator: &Locator) -> Result<Vec<Invocation>, String> {
        let mut invocations = Vec::new();
        for language in &LANGUAGES {
            let Some(settings) = self.languages.get(language.name) else {
                continue;
            };
            let Some(out) = &settings.out else {
                return Err(format!(
                    "the {} options need an output directory: --{} DIR, or out in [{}]",
                    language.name, language.name, language.name
                ));
            };
            let (file_options, options) =
                Defaults::take(language.name, language.file_options, &settings.options)?;
            let plan = language.plan(&options)?;
            // A path for a built-in generator, or a go.mod that pins it, swaps it for that
            // executable, as does a pinned version of TrevRPC's built-in generator other than its
            // own, which is built from its crate.
            let runner = |plugin: &crate::languages::Plugin| {
                let pinned_elsewhere = plugin.trevrpc
                    && self
                        .version
                        .as_ref()
                        .is_some_and(|version| *version != Version::builtin());
                if locator.replaces(plugin.name, out)
                    || (matches!(plugin.runner, Runner::Builtin(_)) && pinned_elsewhere)
                {
                    Runner::External
                } else {
                    plugin.runner
                }
            };
            for (plugin, options) in &plan {
                invocations.push(Invocation {
                    name: plugin.name.to_owned(),
                    runner: runner(plugin),
                    scope: plugin.scope,
                    install: plugin.install,
                    language: Some(language.name),
                    trevrpc: plugin.trevrpc,
                    version: self.version.clone().filter(|_| plugin.trevrpc),
                    options: options.clone(),
                    file_options: file_options.clone(),
                    out: out.clone(),
                });
            }
        }
        for extra in &self.plugins {
            let name = extra.name.as_str();
            let runner = match plugin::builtin(name) {
                _ if locator.replaces(name, &extra.out) => Runner::External,
                Some(builtin) => Runner::Builtin(*builtin),
                None if plugin::is_protoc_generator(name)
                    && locator.plugin(name, &extra.out)?.is_none() =>
                {
                    Runner::Protoc
                }
                None => Runner::External,
            };
            invocations.push(Invocation {
                name: name.to_owned(),
                runner,
                scope: extra.scope,
                install: None,
                language: None,
                trevrpc: false,
                version: None,
                options: extra.options.clone(),
                file_options: Defaults::default(),
                out: extra.out.clone(),
            });
        }
        for (name, option) in &self.generator_options {
            let mut found = false;
            for invocation in invocations
                .iter_mut()
                .filter(|invocation| invocation.name == *name)
            {
                invocation.options.push(option.clone());
                found = true;
            }
            if !found {
                return Err(format!(
                    "options are given for the generator {name}, which this run does not run"
                ));
            }
        }
        Ok(invocations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_split_at_commas() {
        assert_eq!(
            split_options(["a=1,b", "", "c"]),
            ["a=1".to_owned(), "b".to_owned(), "c".to_owned()]
        );
    }

    #[test]
    fn languages_go_by_name_or_alias() {
        assert_eq!(Settings::language_name("py"), Some("python"));
        assert_eq!(Settings::language_name("go"), Some("go"));
        assert_eq!(Settings::language_name("golang"), None);
    }

    #[test]
    fn language_options_need_an_output_directory() {
        let mut settings = Settings::default();
        settings.languages.insert(
            "go",
            Language {
                out: None,
                options: vec!["module=x".to_owned()],
            },
        );
        let Err(error) = settings.invocations(&Locator::new(BTreeMap::new())) else {
            panic!("the settings were accepted");
        };
        assert!(error.contains("--go DIR, or out in [go]"), "{error}");
    }

    #[test]
    fn generator_options_must_name_a_generator_of_the_run() {
        let settings = Settings {
            languages: BTreeMap::from([(
                "rust",
                Language {
                    out: Some(PathBuf::from("gen")),
                    options: Vec::new(),
                },
            )]),
            generator_options: vec![
                ("trevrpc-rust".to_owned(), "validate=true".to_owned()),
                ("trevrpc-go".to_owned(), "x".to_owned()),
            ],
            ..Settings::default()
        };
        let Err(error) = settings.invocations(&Locator::new(BTreeMap::new())) else {
            panic!("the settings were accepted");
        };
        assert!(error.contains("trevrpc-go"), "{error}");
    }

    /// `TrevRPC`'s generators get the pinned version, and the Rust services' generator, built in,
    /// runs from its crate when another version is pinned.
    #[test]
    fn a_pinned_version_goes_to_trevrpcs_generators() {
        let runs = |version: &str| {
            let settings = Settings {
                languages: ["go", "rust"]
                    .into_iter()
                    .map(|name| {
                        (
                            name,
                            Language {
                                out: Some(PathBuf::from("gen")),
                                options: Vec::new(),
                            },
                        )
                    })
                    .collect(),
                version: Some(Version::parse(version).unwrap()),
                ..Settings::default()
            };
            settings
                .invocations(&Locator::new(BTreeMap::new()))
                .unwrap()
                .into_iter()
                .map(|invocation| {
                    (
                        invocation.name,
                        matches!(invocation.runner, Runner::External),
                        invocation.version.map(|version| version.to_string()),
                    )
                })
                .collect::<Vec<_>>()
        };
        let pinned = |name: &str, external: bool, version: Option<&str>| {
            (name.to_owned(), external, version.map(str::to_owned))
        };
        assert_eq!(
            runs("0.1.0"),
            [
                pinned("go", true, None),
                pinned("trevrpc-go", true, Some("0.1.0")),
                pinned("prost", false, None),
                pinned("trevrpc-rust", true, Some("0.1.0")),
            ]
        );
        assert_eq!(
            runs(crate::version::BUILTIN)[3],
            pinned("trevrpc-rust", false, Some(crate::version::BUILTIN))
        );
    }

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    /// Each language of the Erlang family runs its plugin, which writes gpb's messages and the
    /// services, with the language's options and the plugin's own.
    #[test]
    fn the_erlang_family_runs_its_plugins_whole() {
        let settings = Settings {
            languages: ["erlang", "gleam", "elixir"]
                .into_iter()
                .map(|name| {
                    (
                        name,
                        Language {
                            out: Some(PathBuf::from("gen")),
                            options: vec!["msg_format=records".to_owned()],
                        },
                    )
                })
                .collect(),
            generator_options: vec![("trevrpc-elixir".to_owned(), "pb_suffix=_proto".to_owned())],
            ..Settings::default()
        };
        let invocations: Vec<(String, bool, Vec<String>)> = settings
            .invocations(&Locator::new(BTreeMap::new()))
            .unwrap()
            .into_iter()
            .map(|invocation| {
                (
                    invocation.name,
                    matches!(invocation.runner, Runner::External),
                    invocation.options,
                )
            })
            .collect();
        assert_eq!(
            invocations,
            [
                (
                    "trevrpc-erlang".to_owned(),
                    true,
                    strings(&["msg_format=records"])
                ),
                (
                    "trevrpc-gleam".to_owned(),
                    true,
                    strings(&["msg_format=records"])
                ),
                (
                    "trevrpc-elixir".to_owned(),
                    true,
                    strings(&["msg_format=records", "pb_suffix=_proto"])
                ),
            ]
        );
    }
}
