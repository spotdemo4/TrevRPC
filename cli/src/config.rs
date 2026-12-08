//! `trevrpc.toml`: the command line's settings in a file, for projects that generate several
//! languages, or that want `trevrpc generate` alone to regenerate everything.
//!
//! ```toml
//! inputs = ["proto"]
//! includes = ["vendor"]
//!
//! [go]
//! out = "gen/go"
//! opt = ["module=example.com/app/gen"]
//!
//! [[plugin]]
//! name = "connect-go"
//! out = "gen/go"
//!
//! [generators.trevrpc-go]
//! opt = ["service_prefix=Api"]
//! path = "bin/protoc-gen-trevrpc-go"
//!
//! # buf Schema Registry modules, which trevrpc.lock pins (see crate::deps)
//! deps = ["buf.build/googleapis/googleapis"]
//! ```
//!
//! Relative paths are relative to the file's directory.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::deps;
use crate::languages::LANGUAGES;
use crate::project;
use crate::settings::{Language, Plugin, Settings, split_options};

/// The name of the file, which `trevrpc generate` finds in the current directory or above it.
pub const FILE_NAME: &str = "trevrpc.toml";

/// The keys of the file besides the languages'.
const KEYS: [&str; 6] = [
    "inputs",
    "includes",
    "descriptor_set_out",
    "plugin",
    "generators",
    "deps",
];

/// `[<language>]`: `--<language>` and `--<language>-opt`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LanguageTable {
    out: Option<PathBuf>,
    #[serde(default)]
    opt: Vec<String>,
}

/// `[[plugin]]`: `--plugin NAME=DIR` and `--plugin-opt NAME:...`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginTable {
    name: String,
    out: PathBuf,
    #[serde(default)]
    opt: Vec<String>,
}

/// `[generators.<name>]`: `--plugin-opt NAME:...` and `--plugin-path NAME=PATH`, for any generator.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GeneratorTable {
    #[serde(default)]
    opt: Vec<String>,
    path: Option<PathBuf>,
}

/// The `trevrpc.toml` of the project of `current`, the nearest to it. Like generators, it is not
/// looked for above the project (see [`project::dirs`]).
pub fn find(current: &Path) -> Option<PathBuf> {
    project::dirs(current)
        .into_iter()
        .map(|dir| dir.join(FILE_NAME))
        .find(|path| path.is_file())
}

/// The settings of the file at `path`.
pub fn load(path: &Path) -> Result<Settings, String> {
    let source =
        fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    parse(&source, path.parent().unwrap_or_else(|| Path::new("")))
        .map_err(|error| format!("{}: {error}", path.display()))
}

/// The settings of a file whose relative paths are relative to `dir`.
fn parse(source: &str, dir: &Path) -> Result<Settings, String> {
    let table: toml::Table = source
        .parse()
        .map_err(|error: toml::de::Error| error.to_string())?;
    let resolve = |path: PathBuf| dir.join(path);
    let mut settings = Settings {
        lock: Some(dir.join(deps::LOCK_FILE)),
        ..Settings::default()
    };
    // The key that set each language, which [py] or [python] can be.
    let mut language_keys = BTreeMap::new();
    for (key, value) in table {
        match key.as_str() {
            "inputs" => {
                settings.inputs = field::<Vec<PathBuf>>(&key, value)?
                    .into_iter()
                    .map(resolve)
                    .collect();
            }
            "includes" => {
                settings.includes = field::<Vec<PathBuf>>(&key, value)?
                    .into_iter()
                    .map(resolve)
                    .collect();
            }
            "deps" => settings.deps = field(&key, value)?,
            "descriptor_set_out" => {
                settings.descriptor_set_out = Some(resolve(field(&key, value)?));
            }
            "plugin" => {
                for plugin in field::<Vec<PluginTable>>(&key, value)? {
                    settings.plugins.push(Plugin {
                        name: plugin.name,
                        out: resolve(plugin.out),
                        options: split_options(plugin.opt.iter().map(String::as_str)),
                    });
                }
            }
            "generators" => {
                for (name, generator) in field::<BTreeMap<String, GeneratorTable>>(&key, value)? {
                    for option in split_options(generator.opt.iter().map(String::as_str)) {
                        settings.generator_options.push((name.clone(), option));
                    }
                    if let Some(path) = generator.path {
                        settings.generator_paths.insert(name, resolve(path));
                    }
                }
            }
            other => {
                let name = Settings::language_name(other).ok_or_else(|| unknown_key(other))?;
                let language = field::<LanguageTable>(&key, value)?;
                if let Some(first) = language_keys.insert(name, other.to_owned()) {
                    return Err(format!("[{other}] repeats [{first}]"));
                }
                settings.languages.insert(
                    name,
                    Language {
                        out: language.out.map(resolve),
                        options: split_options(language.opt.iter().map(String::as_str)),
                    },
                );
            }
        }
    }
    Ok(settings)
}

/// The value of `key`, deserialized.
fn field<T: DeserializeOwned>(key: &str, value: toml::Value) -> Result<T, String> {
    value
        .try_into()
        .map_err(|error: toml::de::Error| format!("{key}: {}", error.message()))
}

fn unknown_key(key: &str) -> String {
    let languages: Vec<&str> = LANGUAGES.iter().map(|language| language.name).collect();
    format!(
        "unknown key {key:?}: expected {}, or a language: {}",
        KEYS.join(", "),
        languages.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_holds_every_setting_of_the_command_line() {
        let settings = parse(
            r#"
inputs = ["proto"]
includes = ["vendor", "/abs/include"]
descriptor_set_out = "gen/schema.binpb"
deps = ["buf.build/googleapis/googleapis"]

[go]
out = "gen/go"
opt = ["module=example.com/app/gen", "Mfoo.proto=example.com/foo,annotate_code"]

[py]
out = "gen/py"

[[plugin]]
name = "connect-go"
out = "gen/go"
opt = ["simple"]

[generators.trevrpc-go]
opt = ["service_prefix=Api"]
path = "bin/protoc-gen-trevrpc-go"
"#,
            Path::new("/project"),
        )
        .unwrap();
        let path = |path: &str| PathBuf::from(path);
        assert_eq!(
            settings,
            Settings {
                inputs: vec![path("/project/proto")],
                includes: vec![path("/project/vendor"), path("/abs/include")],
                descriptor_set_out: Some(path("/project/gen/schema.binpb")),
                languages: BTreeMap::from([
                    (
                        "go",
                        Language {
                            out: Some(path("/project/gen/go")),
                            options: vec![
                                "module=example.com/app/gen".to_owned(),
                                "Mfoo.proto=example.com/foo".to_owned(),
                                "annotate_code".to_owned(),
                            ],
                        }
                    ),
                    (
                        "python",
                        Language {
                            out: Some(path("/project/gen/py")),
                            options: Vec::new(),
                        }
                    ),
                ]),
                plugins: vec![Plugin {
                    name: "connect-go".to_owned(),
                    out: path("/project/gen/go"),
                    options: vec!["simple".to_owned()],
                }],
                generator_options: vec![("trevrpc-go".to_owned(), "service_prefix=Api".to_owned())],
                generator_paths: BTreeMap::from([(
                    "trevrpc-go".to_owned(),
                    path("/project/bin/protoc-gen-trevrpc-go")
                )]),
                deps: vec!["buf.build/googleapis/googleapis".to_owned()],
                lock: Some(path("/project/trevrpc.lock")),
            }
        );
    }

    #[test]
    fn mistakes_are_reported_with_their_key() {
        let error = |source: &str| parse(source, Path::new("")).unwrap_err();
        assert!(error("inptus = [\"proto\"]").contains("unknown key \"inptus\": expected inputs"));
        assert!(error("[go]\nout = 1").contains("go: "));
        assert!(error("[go]\nouts = \"gen\"").contains("go: "));
        // Tables come in key order, so [py] comes first.
        assert_eq!(
            error("[python]\nout = \"a\"\n[py]\nout = \"b\""),
            "[python] repeats [py]"
        );
        assert!(error("inputs = [").contains("TOML parse error"));
    }

    #[test]
    fn the_nearest_file_of_the_project_is_found() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let nested = repo.join("web");
        fs::create_dir_all(&nested).unwrap();
        fs::create_dir(repo.join(".git")).unwrap();
        assert_eq!(find(&nested), None);
        fs::write(repo.join(FILE_NAME), "").unwrap();
        assert_eq!(find(&nested), Some(repo.join(FILE_NAME)));
        fs::write(nested.join(FILE_NAME), "").unwrap();
        assert_eq!(find(&nested), Some(nested.join(FILE_NAME)));
    }
}
