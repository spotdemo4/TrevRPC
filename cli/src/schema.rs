//! The JSON Schema of `trevrpc.toml`, which editors check the file against and complete it from:
//! Taplo (Even Better TOML) and Tombi read it from the `#:schema` line `trevrpc init` writes at the
//! top of the file. It is made from the same tables the file is read with, so it can't drift from
//! them, and `cli/trevrpc.schema.json` is it, which a test holds to it.

use serde_json::{Map, Value as Json, json};

use crate::languages::{Key, LANGUAGES, Language, Value};
use crate::scope::Scope;

/// Where the schema is served from: the newest, on the main branch.
pub const URL: &str = "https://trev.zip/llc/TrevRPC/raw/branch/main/cli/trevrpc.schema.json";

/// The `#:schema` line that points editors at the schema, as the first line of the file.
pub fn directive() -> String {
    format!("#:schema {URL}")
}

/// A string that holds no comma, which separates options.
fn option_string(description: &str) -> Json {
    json!({
        "type": "string",
        "pattern": "^[^,]*$",
        "description": description,
    })
}

/// A list of strings.
fn strings(description: &str) -> Json {
    json!({
        "type": "array",
        "items": { "type": "string" },
        "description": description,
    })
}

/// The schema of a key of a language's table.
fn key_schema(key: &Key) -> Json {
    let description = key.help;
    match key.value {
        Value::Text => option_string(description),
        Value::Path => json!({
            "type": "string",
            "pattern": "^[^,]*$",
            "description": format!("{description}. A path, relative to trevrpc.toml"),
        }),
        Value::Flag => json!({ "type": "boolean", "description": description }),
        Value::Choice(choices) => json!({ "enum": choices, "description": description }),
        Value::List => json!({
            "type": "array",
            "items": { "type": "string", "pattern": "^[^,]*$" },
            "description": description,
        }),
        Value::Map => json!({
            "type": "object",
            "additionalProperties": { "type": "string", "pattern": "^[^,]*$" },
            "propertyNames": { "pattern": "^[^,]*$" },
            "description": description,
        }),
    }
}

/// `text` as a regular expression that matches it literally.
fn literal(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '=' | '-') {
                c.to_string()
            } else {
                format!("\\{c}")
            }
        })
        .collect()
}

/// The schema of a language's table: `out`, `opt`, its keys and the tables of its generators.
fn language_schema(language: &Language) -> Json {
    let mut properties = Map::new();
    properties.insert(
        "out".to_owned(),
        json!({
            "type": "string",
            "description": format!(
                "--{}: the directory the language's files are generated into, relative to \
                 trevrpc.toml",
                language.name
            ),
        }),
    );
    // An option that a key gives isn't in opt, which holds comma-separated options too.
    let given: Vec<String> = language
        .keys
        .iter()
        .map(|key| match key.value {
            Value::Map => format!("(^|,){}", literal(key.option)),
            _ => format!("(^|,){}(=|,|$)", literal(key.option)),
        })
        .collect();
    let mut opt_item = json!({ "type": "string" });
    if !given.is_empty()
        && let Some(item) = opt_item.as_object_mut()
    {
        item.insert("not".to_owned(), json!({ "pattern": given.join("|") }));
    }
    properties.insert(
        "opt".to_owned(),
        json!({
            "type": "array",
            "items": opt_item,
            "description": format!(
                "--{}: the language's options that no key of its own gives, as KEY[=VALUE], \
                 passed to its generators",
                language.opt_flag
            ),
        }),
    );
    for key in language.keys {
        properties.insert(key.name.to_owned(), key_schema(key));
    }
    for generator in language.generators {
        properties.insert(
            generator.name.to_owned(),
            json!({
                // Beside a $ref, draft 7 ignores the other keys.
                "allOf": [{ "$ref": "#/definitions/generator" }],
                "description": format!(
                    "protoc-gen-{}, one of the language's generators: options of its own and its \
                     executable",
                    generator.name
                ),
            }),
        );
    }
    json!({
        "type": "object",
        "description": language.help,
        "properties": properties,
        "additionalProperties": false,
    })
}

/// The schema of `deps`: buf Schema Registry modules and git repositories.
fn deps_schema() -> Json {
    json!({
        "type": "array",
        "description": "buf Schema Registry modules and git repositories whose files the \
                        inputs import, which trevrpc dep update locks in trevrpc.lock",
        "items": {
            "anyOf": [
                {
                    "type": "string",
                    "description": "A buf Schema Registry module, registry/owner/module, with \
                                    a label or commit after a :",
                },
                {
                    "type": "object",
                    "description": "A git repository",
                    "required": ["git", "ref"],
                    "properties": {
                        "git": {
                            "type": "string",
                            "description": "The repository, as git takes it; a relative local \
                                            path is relative to trevrpc.toml",
                        },
                        "ref": {
                            "type": "string",
                            "description": "A tag, a branch or a full commit SHA",
                        },
                        "path": {
                            "type": "string",
                            "description": "The directory of the repository that is an \
                                            import root, its root by default",
                        },
                    },
                    "additionalProperties": false,
                },
            ],
        },
    })
}

/// The schema of `[[plugin]]`.
fn plugin_schema() -> Json {
    let scopes: Vec<&str> = Scope::NAMES.iter().map(|(name, _)| *name).collect();
    json!({
        "type": "array",
        "description": "--plugin: generators of no language, each run on the inputs into its \
                        own directory",
        "items": {
            "type": "object",
            "required": ["name", "out"],
            "properties": {
                "name": {
                    "type": "string",
                    "description": "The <name> of protoc-gen-<name>, or of protoc's built-in \
                                    generator, such as cpp",
                },
                "out": {
                    "type": "string",
                    "description": "The directory it generates into, relative to \
                                    trevrpc.toml",
                },
                "opt": strings("--plugin-opt: its options, as KEY[=VALUE]"),
                "path": {
                    "type": "string",
                    "description": "--plugin-path: its executable, relative to trevrpc.toml",
                },
                "scope": {
                    "enum": scopes,
                    "description": "--plugin-scope: the files it generates: own, the inputs \
                                    (the default); used, those and the imported files whose \
                                    messages and enums they use; imports, those and every \
                                    file they import; all, the well-known types too",
                },
            },
            "additionalProperties": false,
        },
    })
}

/// The schema of `[<language>.<generator>]`.
fn generator_schema() -> Json {
    json!({
        "type": "object",
        "properties": {
            "opt": strings(
                "--plugin-opt: options for this generator alone, after the language's, as \
                 KEY[=VALUE]",
            ),
            "path": {
                "type": "string",
                "description": "--plugin-path: its executable, relative to trevrpc.toml",
            },
        },
        "additionalProperties": false,
    })
}

/// The schema of `trevrpc.toml`.
pub fn schema() -> Json {
    let mut properties = Map::new();
    properties.insert(
        "version".to_owned(),
        json!({
            "type": "string",
            "pattern": "^v?(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)$",
            "description": "The TrevRPC release that TrevRPC's generators are installed and \
                            found at, and that trevrpc validate checks them and the runtimes \
                            against, such as 1.14.1",
        }),
    );
    properties.insert(
        "inputs".to_owned(),
        strings(
            "The proto files and directories to generate, relative to trevrpc.toml; a directory is \
             an import root",
        ),
    );
    properties.insert(
        "includes".to_owned(),
        strings(
            "Import roots whose files the inputs import but which aren't generated, relative to \
             trevrpc.toml",
        ),
    );
    properties.insert(
        "descriptor_set_out".to_owned(),
        json!({
            "type": "string",
            "description": "--descriptor-set-out: where to write the compiled files and every \
                            file they import as a FileDescriptorSet",
        }),
    );
    properties.insert(
        "protoc".to_owned(),
        json!({
            "type": "string",
            "description": "--protoc: the protoc that runs protoc's built-in generators, such as \
                            Kotlin's Java messages, rather than the one on PATH",
        }),
    );
    properties.insert("deps".to_owned(), deps_schema());
    properties.insert("plugin".to_owned(), plugin_schema());
    let mut definitions = Map::new();
    definitions.insert("generator".to_owned(), generator_schema());
    for language in &LANGUAGES {
        definitions.insert(language.name.to_owned(), language_schema(language));
        let reference = json!({ "$ref": format!("#/definitions/{}", language.name) });
        properties.insert(language.name.to_owned(), reference.clone());
        if let Some(alias) = language.alias {
            properties.insert(alias.to_owned(), reference);
        }
    }
    json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "$id": URL,
        "title": "trevrpc.toml",
        "description": "The settings of trevrpc generate, which trevrpc init writes. See \
                        https://trev.zip/llc/TrevRPC/src/branch/main/cli#trevrpctoml",
        "type": "object",
        "properties": properties,
        "additionalProperties": false,
        "definitions": definitions,
    })
}

/// The schema as `cli/trevrpc.schema.json` holds it.
pub fn text() -> String {
    let mut text = serde_json::to_string_pretty(&schema()).unwrap_or_default();
    text.push('\n');
    text
}

#[cfg(test)]
pub mod tests;
