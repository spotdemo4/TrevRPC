//! What a run generates, from `trevrpc.toml` and the command line, which both fill these
//! settings, and the generators it runs.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::languages::{self, LANGUAGES};
use crate::plugin::{self, Invocation, Locator, Runner};
use crate::scope::Scope;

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
            let plan = language.plan(&settings.options)?;
            // A path for a built-in generator, or a go.mod that pins it, swaps it for that
            // executable.
            let runner = |plugin: &crate::languages::Plugin| {
                if locator.replaces(plugin.name, out) {
                    Runner::External
                } else {
                    plugin.runner
                }
            };
            for (plugin, options) in &plan {
                // The half of a plugin runs only beside the built-in generator of its other half:
                // the whole plugin in that one's place writes both.
                if let Some(completes) = plugin.completes
                    && !plan.iter().any(|(other, _)| {
                        other.name == completes && matches!(runner(other), Runner::Builtin(_))
                    })
                {
                    continue;
                }
                invocations.push(Invocation {
                    name: plugin.name.to_owned(),
                    executable: plugin.executable.to_owned(),
                    runner: runner(plugin),
                    scope: plugin.scope,
                    install: plugin.install,
                    options: options.clone(),
                    out: out.clone(),
                    completes: plugin.completes.map(str::to_owned),
                });
            }
        }
        for extra in &self.plugins {
            let name = extra.name.as_str();
            let runner = match plugin::builtin(name) {
                _ if locator.replaces(name, &extra.out) => Runner::External,
                Some(builtin) => Runner::Builtin(*builtin),
                None if plugin::is_protoc_generator(name)
                    && locator.plugin(name, name, &extra.out)?.is_none() =>
                {
                    Runner::Protoc
                }
                None => Runner::External,
            };
            let half = match runner {
                Runner::Builtin(_) => languages::half_completing(name),
                _ => None,
            };
            invocations.push(Invocation {
                name: name.to_owned(),
                executable: name.to_owned(),
                runner,
                scope: Scope::Own,
                install: None,
                options: extra.options.clone(),
                out: extra.out.clone(),
                completes: None,
            });
            // A built-in generator that ports half of a plugin, as `--plugin trevrpc-erlang=DIR`
            // runs, gets the plugin's other half beside it, as its language does, or it would
            // write services without their messages.
            if let Some(half) = half {
                invocations.push(Invocation {
                    name: half.name.to_owned(),
                    executable: half.executable.to_owned(),
                    runner: half.runner,
                    scope: Scope::Own,
                    install: half.install,
                    options: languages::messages_only_options(&extra.options),
                    out: extra.out.clone(),
                    completes: Some(name.to_owned()),
                });
            }
        }
        for (name, option) in &self.generator_options {
            let mut found = false;
            // The half of a plugin that a built-in generator completes takes its options too, so
            // that both halves agree.
            for invocation in invocations.iter_mut().filter(|invocation| {
                invocation.name == *name || invocation.completes.as_deref() == Some(name)
            }) {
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

    /// The invocations of the languages `languages`, with `--plugin-path` naming `paths` and the
    /// generator options `generator_options`: each one's name, executable, whether it is built
    /// in, and options.
    fn erlang_family(
        languages: &[&'static str],
        paths: &[&str],
        generator_options: &[(&str, &str)],
    ) -> Vec<(String, String, bool, Vec<String>)> {
        let settings = Settings {
            languages: languages
                .iter()
                .map(|name| {
                    (
                        *name,
                        Language {
                            out: Some(PathBuf::from("gen")),
                            options: vec!["msg_format=records".to_owned()],
                        },
                    )
                })
                .collect(),
            generator_options: generator_options
                .iter()
                .map(|(name, option)| ((*name).to_owned(), (*option).to_owned()))
                .collect(),
            ..Settings::default()
        };
        let overrides = paths
            .iter()
            .map(|name| ((*name).to_owned(), PathBuf::from("/bin/plugin")))
            .collect();
        settings
            .invocations(&Locator::new(overrides))
            .unwrap()
            .into_iter()
            .map(|invocation| {
                (
                    invocation.name,
                    invocation.executable,
                    matches!(invocation.runner, Runner::Builtin(_)),
                    invocation.options,
                )
            })
            .collect()
    }

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    /// Erlang's services are built in, and protoc-gen-trevrpc-erlang writes gpb's messages beside
    /// them, with the same options.
    #[test]
    fn erlang_runs_its_built_in_generator_and_the_plugins_messages() {
        assert_eq!(
            erlang_family(&["erlang"], &[], &[("trevrpc-erlang", "pb_suffix=_proto")]),
            [
                (
                    "trevrpc-erlang".to_owned(),
                    "trevrpc-erlang".to_owned(),
                    true,
                    strings(&["msg_format=records", "pb_suffix=_proto"])
                ),
                (
                    "trevrpc-erlang-messages".to_owned(),
                    "trevrpc-erlang".to_owned(),
                    false,
                    strings(&["msg_format=records", "messages_only", "pb_suffix=_proto"])
                ),
            ]
        );
        // The half's own path and options are its alone.
        assert_eq!(
            erlang_family(
                &["erlang"],
                &["trevrpc-erlang-messages"],
                &[("trevrpc-erlang-messages", "x")]
            )
            .into_iter()
            .map(|(name, _, built_in, options)| (name, built_in, options))
            .collect::<Vec<_>>(),
            [
                (
                    "trevrpc-erlang".to_owned(),
                    true,
                    strings(&["msg_format=records"])
                ),
                (
                    "trevrpc-erlang-messages".to_owned(),
                    false,
                    strings(&["msg_format=records", "messages_only", "x"])
                ),
            ]
        );
    }

    /// The whole plugin in place of the built-in generator writes the messages too.
    #[test]
    fn a_plugin_in_place_of_erlangs_built_in_generator_runs_whole() {
        assert_eq!(
            erlang_family(&["erlang"], &["trevrpc-erlang"], &[]),
            [(
                "trevrpc-erlang".to_owned(),
                "trevrpc-erlang".to_owned(),
                false,
                strings(&["msg_format=records"])
            )]
        );
    }

    /// A plugin run as `--plugin trevrpc-erlang=DIR`, which names a built-in generator that ports
    /// half of a plugin, gets the plugin's other half beside it, as `--erlang` does, so that the
    /// messages aren't missing; a path for it runs the whole plugin alone.
    #[test]
    fn plugins_of_half_built_in_generators_run_the_other_half_too() {
        let invocations = |paths: &[&str]| -> Vec<(String, bool, Vec<String>)> {
            let settings = Settings {
                plugins: ["trevrpc-erlang", "trevrpc-gleam", "trevrpc-elixir"]
                    .into_iter()
                    .map(|name| Plugin {
                        name: name.to_owned(),
                        out: PathBuf::from("gen"),
                        options: vec!["pb_suffix=_proto".to_owned()],
                    })
                    .collect(),
                ..Settings::default()
            };
            let overrides = paths
                .iter()
                .map(|name| ((*name).to_owned(), PathBuf::from("/bin/plugin")))
                .collect();
            settings
                .invocations(&Locator::new(overrides))
                .unwrap()
                .into_iter()
                .map(|invocation| {
                    (
                        invocation.name,
                        matches!(invocation.runner, Runner::Builtin(_)),
                        invocation.options,
                    )
                })
                .collect()
        };
        let mut expected = Vec::new();
        for language in ["erlang", "gleam", "elixir"] {
            expected.push((
                format!("trevrpc-{language}"),
                true,
                strings(&["pb_suffix=_proto"]),
            ));
            expected.push((
                format!("trevrpc-{language}-messages"),
                false,
                strings(&["pb_suffix=_proto", "messages_only"]),
            ));
        }
        assert_eq!(invocations(&[]), expected);
        assert_eq!(
            invocations(&["trevrpc-erlang"]).first(),
            Some(&(
                "trevrpc-erlang".to_owned(),
                false,
                strings(&["pb_suffix=_proto"])
            ))
        );
        assert_eq!(
            invocations(&["trevrpc-erlang"])
                .get(1)
                .map(|(name, ..)| name.as_str()),
            Some("trevrpc-gleam")
        );
    }

    /// Gleam's types, shims and services and Elixir's services are built in, and their plugins
    /// write gpb's modules beside them, with the same options.
    #[test]
    fn gleam_and_elixir_run_their_built_in_generators_and_the_plugins_messages() {
        assert_eq!(
            erlang_family(
                &["gleam", "elixir"],
                &[],
                &[("trevrpc-elixir", "pb_suffix=_proto")]
            ),
            [
                (
                    "trevrpc-gleam".to_owned(),
                    "trevrpc-gleam".to_owned(),
                    true,
                    strings(&["msg_format=records"])
                ),
                (
                    "trevrpc-gleam-messages".to_owned(),
                    "trevrpc-gleam".to_owned(),
                    false,
                    strings(&["msg_format=records", "messages_only"])
                ),
                (
                    "trevrpc-elixir".to_owned(),
                    "trevrpc-elixir".to_owned(),
                    true,
                    strings(&["msg_format=records", "pb_suffix=_proto"])
                ),
                (
                    "trevrpc-elixir-messages".to_owned(),
                    "trevrpc-elixir".to_owned(),
                    false,
                    strings(&["msg_format=records", "messages_only", "pb_suffix=_proto"])
                ),
            ]
        );
        // A whole plugin in place of a built-in generator writes the messages too.
        for language in ["gleam", "elixir"] {
            let name = format!("trevrpc-{language}");
            assert_eq!(
                erlang_family(&[language], &[name.as_str()], &[]),
                [(
                    name.clone(),
                    name.clone(),
                    false,
                    strings(&["msg_format=records"])
                )]
            );
        }
    }
}
