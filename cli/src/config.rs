//! `trevrpc.toml`: the command line's settings in a file, for projects that generate several
//! languages, or that want `trevrpc generate` alone to regenerate everything.
//!
//! ```toml
//! # The `TrevRPC` release that `TrevRPC`'s generators are installed and found at, and that `trevrpc
//! # validate` checks them and the runtimes against.
//! version = "1.14.1"
//! inputs = ["proto"]
//! includes = ["vendor"]
//! # The protoc that runs protoc's built-in generators, such as Kotlin's Java messages.
//! protoc = "bin/protoc"
//!
//! # A language, which runs its generators: protoc-gen-go and protoc-gen-trevrpc-go.
//! [go]
//! out = "gen/go"
//! opt = ["module=example.com/app/gen"]
//!
//! # One of the language's generators: its own options, after the language's, and its executable.
//! [go.trevrpc-go]
//! opt = ["service_prefix=Api"]
//! path = "bin/protoc-gen-trevrpc-go"
//!
//! # Any other generator, which runs on the inputs into its own directory.
//! [[plugin]]
//! name = "connect-go"
//! out = "gen/go"
//! path = "bin/protoc-gen-connect-go"
//!
//! # buf Schema Registry modules and git repositories, which trevrpc.lock pins (see crate::deps)
//! deps = [
//!   "buf.build/googleapis/googleapis",
//!   { git = "https://github.com/acme/schemas", ref = "v1.0.0", path = "proto" },
//! ]
//! ```
//!
//! Relative paths are relative to the file's directory.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::deps;
use crate::git;
use crate::languages::{Key, LANGUAGES, Value};
use crate::project;
use crate::scope::Scope;
use crate::settings::{Dep, GitDep, Language, Plugin, Settings, split_options};
use crate::version::Version;

/// The name of the file, which `trevrpc generate` finds in the current directory or above it.
pub const FILE_NAME: &str = "trevrpc.toml";

/// The keys of the file besides the languages'.
const KEYS: [&str; 7] = [
    "version",
    "inputs",
    "includes",
    "descriptor_set_out",
    "protoc",
    "plugin",
    "deps",
];

/// The keys of a language's table besides its generators'.
const LANGUAGE_KEYS: [&str; 2] = ["out", "opt"];

/// `[<language>.<generator>]`: `--plugin-opt NAME:...` and `--plugin-path NAME=PATH`, for one of
/// the language's generators.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GeneratorTable {
    #[serde(default)]
    opt: Vec<String>,
    path: Option<PathBuf>,
}

/// `[[plugin]]`: `--plugin NAME=DIR`, `--plugin-opt NAME:...` and `--plugin-path NAME=PATH`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginTable {
    name: String,
    out: PathBuf,
    #[serde(default)]
    opt: Vec<String>,
    path: Option<PathBuf>,
    /// `--plugin-scope NAME=SCOPE`: the files it generates (see [`Scope`]).
    scope: Option<String>,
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
pub fn parse(source: &str, dir: &Path) -> Result<Settings, String> {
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
            "version" => {
                let version = field::<String>(&key, value)?;
                settings.version =
                    Some(Version::parse(&version).map_err(|error| format!("version: {error}"))?);
            }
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
            "deps" => settings.deps = parse_deps(value)?,
            "descriptor_set_out" => {
                settings.descriptor_set_out = Some(resolve(field(&key, value)?));
            }
            "protoc" => {
                let path = resolve(field(&key, value)?);
                add_path(&mut settings.generator_paths, &key, "protoc", path)?;
            }
            "plugin" => {
                for (index, plugin) in field::<Vec<PluginTable>>(&key, value)?
                    .into_iter()
                    .enumerate()
                {
                    let scope = plugin
                        .scope
                        .as_deref()
                        .map(Scope::parse)
                        .transpose()
                        .map_err(|error| format!("plugin[{index}].scope: {error}"))?
                        .unwrap_or(Scope::Own);
                    if let Some(path) = plugin.path {
                        add_path(
                            &mut settings.generator_paths,
                            &key,
                            &plugin.name,
                            resolve(path),
                        )?;
                    }
                    settings.plugins.push(Plugin {
                        name: plugin.name,
                        out: resolve(plugin.out),
                        options: split_options(plugin.opt.iter().map(String::as_str)),
                        scope,
                    });
                }
            }
            other => {
                let language = LANGUAGES
                    .iter()
                    .find(|language| Some(language.name) == Settings::language_name(other))
                    .ok_or_else(|| unknown_key(other))?;
                if let Some(first) = language_keys.insert(language.name, other.to_owned()) {
                    return Err(format!("[{other}] repeats [{first}]"));
                }
                let language_settings =
                    parse_language(language, other, value, &resolve, &mut settings)?;
                settings.languages.insert(language.name, language_settings);
            }
        }
    }
    Ok(settings)
}

/// `[<language>]`, which `table` names: `--<language>` and `--<language>-opt`, and the tables of
/// its generators, `[<language>.<generator>]`, whose options and executables go to `settings`.
fn parse_language(
    language: &crate::languages::Language,
    table: &str,
    value: toml::Value,
    resolve: &impl Fn(PathBuf) -> PathBuf,
    settings: &mut Settings,
) -> Result<Language, String> {
    let toml::Value::Table(keys) = value else {
        return Err(format!("{table}: expected a table"));
    };
    let mut parsed = Language::default();
    // The options of each key, in the order of the language's keys, before those of opt.
    let mut typed_options: Vec<Vec<String>> = vec![Vec::new(); language.keys.len()];
    let mut opt = Vec::new();
    for (key, value) in keys {
        let path = format!("{table}.{key}");
        match key.as_str() {
            "out" => parsed.out = Some(resolve(field(&path, value)?)),
            "opt" => {
                for option in split_options(
                    field::<Vec<String>>(&path, value)?
                        .iter()
                        .map(String::as_str),
                ) {
                    if let Some(key) = language.keys.iter().find(|key| key.gives(&option)) {
                        return Err(format!(
                            "{path}: {option:?} has a key of its own: {} in [{table}]",
                            key.name
                        ));
                    }
                    opt.push(option);
                }
            }
            name if let Some((index, typed)) = language
                .keys
                .iter()
                .enumerate()
                .find(|(_, typed)| typed.name == name) =>
            {
                let options = key_options(&path, typed, value, resolve)?;
                if let Some(slot) = typed_options.get_mut(index) {
                    *slot = options;
                }
            }
            name if language
                .generators
                .iter()
                .any(|generator| generator.name == name) =>
            {
                let generator: GeneratorTable = field(&path, value)?;
                for option in split_options(generator.opt.iter().map(String::as_str)) {
                    settings.generator_options.push((key.clone(), option));
                }
                if let Some(executable) = generator.path {
                    add_path(
                        &mut settings.generator_paths,
                        &path,
                        &key,
                        resolve(executable),
                    )?;
                }
            }
            _ => return Err(unknown_language_key(table, language, &key)),
        }
    }
    parsed.options = typed_options.into_iter().flatten().chain(opt).collect();
    Ok(parsed)
}

/// The options that the key `key` of a language's table, at `path`, gives with `value`.
fn key_options(
    path: &str,
    key: &Key,
    value: toml::Value,
    resolve: &impl Fn(PathBuf) -> PathBuf,
) -> Result<Vec<String>, String> {
    let entries: Vec<(String, String)> = match key.value {
        Value::Text => vec![(String::new(), field(path, value)?)],
        Value::Path => {
            let resolved = resolve(field(path, value)?);
            let text = resolved
                .to_str()
                .ok_or_else(|| format!("{path}: {} is not UTF-8", resolved.display()))?;
            vec![(String::new(), text.to_owned())]
        }
        Value::Flag => vec![(String::new(), field::<bool>(path, value)?.to_string())],
        Value::Choice(choices) => {
            let choice: String = field(path, value)?;
            if !choices.contains(&choice.as_str()) {
                let choices: Vec<String> =
                    choices.iter().map(|choice| format!("{choice:?}")).collect();
                return Err(format!(
                    "{path}: expected {}, not {choice:?}",
                    choices.join(" or ")
                ));
            }
            vec![(String::new(), choice)]
        }
        Value::List => field::<Vec<String>>(path, value)?
            .into_iter()
            .map(|item| (String::new(), item))
            .collect(),
        Value::Map => field::<BTreeMap<String, String>>(path, value)?
            .into_iter()
            .collect(),
    };
    entries
        .into_iter()
        .map(|(entry, value)| {
            // The options reach the generators joined with commas.
            if let Some(text) = [&entry, &value].into_iter().find(|text| text.contains(',')) {
                return Err(format!(
                    "{path}: {text:?} has a comma, which separates options"
                ));
            }
            Ok(match key.value {
                Value::Map => format!("{}{entry}={value}", key.option),
                _ => format!("{}={value}", key.option),
            })
        })
        .collect()
}

/// The keys of `language`'s table that give `options`, as `trevrpc init` writes them, in the
/// order of the language's keys, and the options no key gives, which go in its `opt`. An option
/// whose value its key can't hold stays with the others, for the file's check to report.
pub fn language_keys(
    language: &crate::languages::Language,
    options: &[String],
) -> (Vec<(&'static str, toml::Value)>, Vec<String>) {
    let mut values: BTreeMap<&'static str, toml::Value> = BTreeMap::new();
    let mut rest = Vec::new();
    for option in options {
        let Some(key) = language.keys.iter().find(|key| key.gives(option)) else {
            rest.push(option.clone());
            continue;
        };
        let after = option.strip_prefix(key.option).unwrap_or_default();
        let value = match key.value {
            Value::Map => after,
            _ => after.strip_prefix('=').unwrap_or_default(),
        };
        let previous = values.remove(key.name);
        let typed = match key.value {
            Value::Text | Value::Path => Some(toml::Value::String(value.to_owned())),
            // Spelt as the key takes it, as generators such as protoc-gen-swift take any case.
            Value::Choice(choices) => Some(toml::Value::String(
                choices
                    .iter()
                    .find(|choice| choice.eq_ignore_ascii_case(value))
                    .map_or(value, |choice| choice)
                    .to_owned(),
            )),
            Value::Flag => match value.to_ascii_lowercase().as_str() {
                "" if !after.starts_with('=') => Some(toml::Value::Boolean(true)),
                "true" => Some(toml::Value::Boolean(true)),
                "false" => Some(toml::Value::Boolean(false)),
                _ => None,
            },
            Value::List => {
                let mut items = match previous.clone() {
                    Some(toml::Value::Array(items)) => items,
                    _ => Vec::new(),
                };
                items.push(toml::Value::String(value.to_owned()));
                Some(toml::Value::Array(items))
            }
            Value::Map => value.split_once('=').map(|(entry, target)| {
                let mut table = match previous.clone() {
                    Some(toml::Value::Table(table)) => table,
                    _ => toml::Table::new(),
                };
                table.insert(entry.to_owned(), toml::Value::String(target.to_owned()));
                toml::Value::Table(table)
            }),
        };
        if let Some(typed) = typed {
            values.insert(key.name, typed);
        } else {
            if let Some(previous) = previous {
                values.insert(key.name, previous);
            }
            rest.push(option.clone());
        }
    }
    let keys = language
        .keys
        .iter()
        .filter_map(|key| values.remove(key.name).map(|value| (key.name, value)))
        .collect();
    (keys, rest)
}

/// Records `path` as the executable of the generator `name`, which `key` gives it: two keys can't
/// give one generator different executables.
fn add_path(
    paths: &mut BTreeMap<String, PathBuf>,
    key: &str,
    name: &str,
    path: PathBuf,
) -> Result<(), String> {
    match paths.get(name) {
        Some(other) if *other != path => Err(format!(
            "{key}: the path of {name:?} differs from another the file gives it"
        )),
        _ => {
            paths.insert(name.to_owned(), path);
            Ok(())
        }
    }
}

/// `deps`: buf Schema Registry modules as strings, and git repositories as tables.
fn parse_deps(value: toml::Value) -> Result<Vec<Dep>, String> {
    let toml::Value::Array(entries) = value else {
        return Err("deps: expected an array".to_owned());
    };
    entries
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let key = format!("deps[{index}]");
            match entry {
                toml::Value::String(module) => Ok(Dep::Bsr(module)),
                table @ toml::Value::Table(_) => {
                    let mut dep: GitDep = field(&key, table)?;
                    git::check_url(&dep.git).map_err(|error| format!("{key}: {error}"))?;
                    git::check_ref(&dep.reference).map_err(|error| format!("{key}: {error}"))?;
                    let path = git::normalize_path(dep.path.as_deref())
                        .map_err(|error| format!("{key}: {error}"))?;
                    dep.path = (!path.is_empty()).then_some(path);
                    Ok(Dep::Git(dep))
                }
                _ => Err(format!(
                    "{key}: expected a buf Schema Registry module, such as \
                     \"buf.build/googleapis/googleapis\", or a git repository, such as \
                     {{ git = \"https://github.com/acme/schemas\", ref = \"v1.0.0\" }}"
                )),
            }
        })
        .collect()
}

/// The value of `key`, deserialized.
fn field<T: DeserializeOwned>(key: &str, value: toml::Value) -> Result<T, String> {
    value
        .try_into()
        .map_err(|error: toml::de::Error| format!("{key}: {}", error.message()))
}

fn unknown_language_key(table: &str, language: &crate::languages::Language, key: &str) -> String {
    let keys: Vec<&str> = LANGUAGE_KEYS
        .iter()
        .copied()
        .chain(language.keys.iter().map(|key| key.name))
        .collect();
    let generators: Vec<&str> = language
        .generators
        .iter()
        .map(|generator| generator.name)
        .collect();
    format!(
        "{table}: unknown key {key:?}: expected {}, or a generator of the language: {}",
        keys.join(", "),
        generators.join(", ")
    )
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
version = "1.14.1"
inputs = ["proto"]
includes = ["vendor", "/abs/include"]
descriptor_set_out = "gen/schema.binpb"
deps = [
  "buf.build/googleapis/googleapis",
  { git = "https://github.com/open-telemetry/opentelemetry-proto", ref = "v1.5.0" },
  { git = "git@github.com:acme/schemas.git", ref = "main", path = "proto/" },
]

protoc = "bin/protoc"

[go]
out = "gen/go"
opt = ["annotate_code"]
service_prefix = "Api"
module = "example.com/app/gen"

[go.import_paths]
"foo.proto" = "example.com/foo"
"bar/bar.proto" = "example.com/bar;bar"

[go.trevrpc-go]
opt = ["file_suffix=.rpc.go"]
path = "bin/protoc-gen-trevrpc-go"

[py]
out = "gen/py"
no_fmt_off = true
map_imports = ["shared/**:vendor", "**:."]

[swift]
out = "gen/swift"
visibility = "Public"
proto_path_module_mappings = "mappings.txt"

[[plugin]]
name = "connect-go"
out = "gen/go"
opt = ["simple"]
path = "bin/protoc-gen-connect-go"
scope = "imports"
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
                            // The keys' options, in the order of the language's keys, then opt.
                            options: strings(&[
                                "module=example.com/app/gen",
                                "Mbar/bar.proto=example.com/bar;bar",
                                "Mfoo.proto=example.com/foo",
                                "service_prefix=Api",
                                "annotate_code",
                            ]),
                        }
                    ),
                    (
                        "python",
                        Language {
                            out: Some(path("/project/gen/py")),
                            options: strings(&[
                                "no_fmt_off=true",
                                "map_imports=shared/**:vendor",
                                "map_imports=**:.",
                            ]),
                        }
                    ),
                    (
                        "swift",
                        Language {
                            out: Some(path("/project/gen/swift")),
                            options: strings(&[
                                "Visibility=Public",
                                "ProtoPathModuleMappings=/project/mappings.txt",
                            ]),
                        }
                    ),
                ]),
                plugins: vec![Plugin {
                    name: "connect-go".to_owned(),
                    out: path("/project/gen/go"),
                    options: vec!["simple".to_owned()],
                    scope: Scope::Imports,
                }],
                generator_options: vec![(
                    "trevrpc-go".to_owned(),
                    "file_suffix=.rpc.go".to_owned()
                )],
                generator_paths: BTreeMap::from([
                    (
                        "connect-go".to_owned(),
                        path("/project/bin/protoc-gen-connect-go")
                    ),
                    ("protoc".to_owned(), path("/project/bin/protoc")),
                    (
                        "trevrpc-go".to_owned(),
                        path("/project/bin/protoc-gen-trevrpc-go")
                    ),
                ]),
                deps: vec![
                    Dep::Bsr("buf.build/googleapis/googleapis".to_owned()),
                    Dep::Git(GitDep {
                        git: "https://github.com/open-telemetry/opentelemetry-proto".to_owned(),
                        reference: "v1.5.0".to_owned(),
                        path: None,
                    }),
                    Dep::Git(GitDep {
                        git: "git@github.com:acme/schemas.git".to_owned(),
                        reference: "main".to_owned(),
                        path: Some("proto".to_owned()),
                    }),
                ],
                lock: Some(path("/project/trevrpc.lock")),
                version: Some(Version::parse("1.14.1").unwrap()),
            }
        );
    }

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    /// Every key of every language gives the options `trevrpc init` writes it from: the options
    /// make the keys, which the file reads back as the same options.
    #[test]
    fn every_key_round_trips_through_the_file() {
        use crate::languages::Value;

        for language in &LANGUAGES {
            let mut options = Vec::new();
            for key in language.keys {
                let option = key.option;
                match key.value {
                    Value::Text => options.push(format!("{option}=text")),
                    Value::Path => options.push(format!("{option}=/abs/path")),
                    Value::Flag => options.push(format!("{option}=false")),
                    Value::Choice(choices) => {
                        options.push(format!("{option}={}", choices.last().unwrap()));
                    }
                    Value::List => {
                        options.push(format!("{option}=b"));
                        options.push(format!("{option}=a"));
                    }
                    Value::Map => {
                        options.push(format!("{option}a/a.proto=x"));
                        options.push(format!("{option}b.proto=y"));
                    }
                }
            }
            options.push("other=1".to_owned());
            let (keys, rest) = language_keys(language, &options);
            assert_eq!(rest, ["other=1"], "{}", language.name);
            let mut table: toml::Table = keys
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect();
            table.insert("out".to_owned(), toml::Value::String("gen".to_owned()));
            table.insert("opt".to_owned(), toml::Value::try_from(&rest).unwrap());
            let file =
                toml::Table::from_iter([(language.name.to_owned(), toml::Value::Table(table))]);
            let settings = parse(&toml::to_string(&file).unwrap(), Path::new("/p")).unwrap();
            assert_eq!(
                settings.languages[language.name].options, options,
                "{}",
                language.name
            );
        }
    }

    #[test]
    fn mistakes_are_reported_with_their_key() {
        let error = |source: &str| parse(source, Path::new("")).unwrap_err();
        assert!(error("deps = [{ git = \"x\" }]").contains("deps[0]: missing field `ref`"));
        assert!(
            error("deps = [{ git = \"-u\", ref = \"main\" }]").contains("deps[0]: invalid git")
        );
        assert!(
            error("deps = [{ git = \"x\", ref = \"-x\" }]").contains("deps[0]: invalid git ref")
        );
        assert!(
            error("deps = [\"a/b/c\", { git = \"x\", ref = \"v1\", path = \"../up\" }]")
                .contains("deps[1]: invalid path")
        );
        assert!(error("deps = [1]").contains("deps[0]: expected a buf Schema Registry module"));
        assert!(error("inptus = [\"proto\"]").contains("unknown key \"inptus\": expected version"));
        assert!(error("version = \"latest\"").contains("version: invalid version \"latest\""));
        assert!(error("version = 1").contains("version: "));
        assert!(error("[go]\nout = 1").contains("go.out: "));
        assert_eq!(
            error("[go]\nouts = \"gen\""),
            "go: unknown key \"outs\": expected out, opt, module, paths, import_paths, \
             go_package_prefix, runtime_import, file_suffix, service_prefix, or a generator of the \
             language: go, trevrpc-go"
        );
        // Each key takes its kind of value, and an option with a key of its own isn't in opt.
        assert!(error("[js]\ncodecs = \"yes\"").contains("js.codecs: invalid type"));
        assert_eq!(
            error("[rust]\ncodec = \"protobuf\""),
            "rust.codec: expected \"prost\" or \"buffa\", not \"protobuf\""
        );
        assert!(error("[go.import_paths]\n\"a.proto\" = 1").contains("go.import_paths: "));
        assert_eq!(
            error("[go]\nmodule = \"a,b\""),
            "go.module: \"a,b\" has a comma, which separates options"
        );
        assert_eq!(
            error("[go]\nopt = [\"paths=import\"]"),
            "go.opt: \"paths=import\" has a key of its own: paths in [go]"
        );
        assert!(error("[go]\nopt = [\"Ma.proto=x\"]").contains("key of its own: import_paths"));
        assert!(error("go = 1").contains("go: expected a table"));
        // A generator of another language, or a misspelt option, isn't one of the language's.
        assert!(error("[go.trevrpc-rust]\nopt = []").contains("go: unknown key \"trevrpc-rust\""));
        assert!(error("[go.trevrpc-go]\nopts = []").contains("go.trevrpc-go: unknown field"));
        assert!(error("[generators.trevrpc-go]\nopt = []").contains("unknown key \"generators\""));
        assert_eq!(
            error("[[plugin]]\nname = \"cpp\"\nout = \"x\"\nscope = \"every\""),
            "plugin[0].scope: unknown scope \"every\": expected \"own\", \"used\", \"imports\", \"all\""
        );
        assert!(
            error("protoc = \"a\"\n[[plugin]]\nname = \"protoc\"\nout = \"x\"\npath = \"b\"")
                .contains("the path of \"protoc\" differs")
        );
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
