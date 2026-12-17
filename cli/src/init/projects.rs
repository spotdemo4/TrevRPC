//! The projects of a tree, by the manifests of the languages' build tools, and whether each
//! depends on its language's `TrevRPC` runtime. A manifest's dependency counts whether or not a
//! lockfile locks it yet, as a project that just added the runtime has none.

use std::path::{Path, PathBuf};

use super::tree::Tree;
use crate::gotool;
use crate::languages::LANGUAGES;
use crate::runtime::{Runtime, normalize_python};

/// A project of a language.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Project {
    pub language: &'static str,
    /// The manifest, relative to the tree.
    pub manifest: PathBuf,
    /// Whether it depends on the language's `TrevRPC` runtime.
    pub uses_runtime: bool,
}

impl Project {
    /// The project's directory, relative to the tree.
    pub fn dir(&self) -> &Path {
        self.manifest.parent().unwrap_or_else(|| Path::new(""))
    }
}

/// How a manifest tells a project of a language: by its file names, and what reading it says,
/// `None` when it isn't a project of the language at all, such as a Cargo workspace's root.
struct Manifest {
    language: &'static str,
    files: &'static [&'static str],
    read: fn(&Tree, &Path, &str, Runtime) -> Option<bool>,
}

const MANIFESTS: [Manifest; 9] = [
    Manifest {
        language: "go",
        files: &["go.mod"],
        read: |tree, manifest, _, runtime| {
            let dir = tree.root.join(manifest.parent()?);
            Some(gotool::required(&dir, &runtime.name()).is_some())
        },
    },
    Manifest {
        language: "rust",
        files: &["Cargo.toml"],
        read: |_, _, source, runtime| cargo_toml(source, &runtime.name()),
    },
    Manifest {
        language: "js",
        files: &["package.json"],
        read: |_, _, source, runtime| Some(package_json(source, &runtime.name())),
    },
    Manifest {
        language: "kotlin",
        files: &["build.gradle.kts", "build.gradle"],
        read: |tree, manifest, source, runtime| {
            let Runtime::Maven { group, .. } = runtime else {
                return None;
            };
            gradle(tree, manifest, source, group)
        },
    },
    Manifest {
        language: "python",
        files: &["pyproject.toml"],
        read: |_, _, source, runtime| Some(pyproject(source, &runtime.name())),
    },
    Manifest {
        language: "swift",
        files: &["Package.swift"],
        read: |_, _, source, runtime| Some(source.contains(&runtime.name())),
    },
    Manifest {
        language: "erlang",
        files: &["rebar.config"],
        read: |_, _, source, runtime| Some(has_token(source, &runtime.name(), "")),
    },
    Manifest {
        language: "gleam",
        files: &["gleam.toml"],
        read: |_, _, source, runtime| Some(gleam_toml(source, &runtime.name())),
    },
    Manifest {
        language: "elixir",
        files: &["mix.exs"],
        read: |_, _, source, runtime| Some(has_token(source, &runtime.name(), ":")),
    },
];

/// The projects of `tree`, in the order of its files.
pub fn find(tree: &Tree) -> Vec<Project> {
    let mut projects = Vec::new();
    for file in &tree.files {
        let Some(name) = file.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        for manifest in &MANIFESTS {
            if !manifest.files.contains(&name) {
                continue;
            }
            // A Gradle project has one build script, in Kotlin or Groovy.
            if name == "build.gradle" && tree.contains(&file.with_file_name("build.gradle.kts")) {
                continue;
            }
            let Some(language) = LANGUAGES
                .iter()
                .find(|language| language.name == manifest.language)
            else {
                continue;
            };
            let source = tree.read(file).unwrap_or_default();
            if let Some(uses_runtime) = (manifest.read)(tree, file, &source, language.runtime) {
                projects.push(Project {
                    language: manifest.language,
                    manifest: file.clone(),
                    uses_runtime,
                });
            }
        }
    }
    projects
}

/// Where a project of `language` in `dir` keeps its generated code, by its build tool's
/// conventions.
pub fn convention(tree: &Tree, language: &str, dir: &Path) -> PathBuf {
    match language {
        "rust" | "js" => dir.join("src/gen"),
        // Gradle compiles the Java messages and the Kotlin client from src/main/java alike.
        "kotlin" => dir.join("src/main/java"),
        // In the first target's sources, which SwiftPM compiles without being told.
        "swift" => {
            let sources = dir.join("Sources");
            let target = tree
                .files
                .iter()
                .filter_map(|file| file.strip_prefix(&sources).ok())
                .filter(|rest| rest.components().count() > 1)
                .find_map(|rest| rest.components().next());
            match target {
                Some(target) => sources.join(target).join("gen"),
                None => sources.join("gen"),
            }
        }
        "erlang" => dir.join("src/generated"),
        "elixir" => dir.join("lib/generated"),
        // Gleam compiles the modules of src, which the generated ones import each other from.
        "gleam" => dir.join("src"),
        _ => dir.join("gen"),
    }
}

/// Whether a `Cargo.toml` that is a package's depends on `name`; `None` for a workspace's root.
fn cargo_toml(source: &str, name: &str) -> Option<bool> {
    let table: toml::Table = source.parse().ok()?;
    table.get("package")?;
    let depends = |table: &toml::Table| {
        ["dependencies", "dev-dependencies", "build-dependencies"]
            .iter()
            .filter_map(|key| table.get(*key)?.as_table())
            .any(|dependencies| {
                dependencies.iter().any(|(key, value)| {
                    let package = value.get("package").and_then(toml::Value::as_str);
                    package.unwrap_or(key) == name
                })
            })
    };
    let targets = table
        .get("target")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(toml::Table::values)
        .filter_map(toml::Value::as_table);
    Some(depends(&table) || targets.into_iter().any(depends))
}

/// Whether a `package.json` depends on `name`.
fn package_json(source: &str, name: &str) -> bool {
    let Ok(json) = serde_json::from_str::<serde_json::Value>(source) else {
        return false;
    };
    [
        "dependencies",
        "devDependencies",
        "peerDependencies",
        "optionalDependencies",
    ]
    .iter()
    .any(|key| json.get(key).and_then(|deps| deps.get(name)).is_some())
}

/// Whether a `pyproject.toml` depends on `name`, in PEP 621's dependencies, its optional ones, a
/// dependency group, or Poetry's dependencies.
fn pyproject(source: &str, name: &str) -> bool {
    let Ok(table) = source.parse::<toml::Table>() else {
        return false;
    };
    let get = |path: &[&str]| {
        path.iter()
            .try_fold(None::<&toml::Value>, |value, key| {
                let table = match value {
                    None => &table,
                    Some(value) => value.as_table()?,
                };
                table.get(*key).map(Some)
            })
            .flatten()
    };
    let requirement = |value: &toml::Value| {
        value
            .as_str()
            .is_some_and(|requirement| requirement_name(requirement) == normalize_python(name))
    };
    let lists = |value: Option<&toml::Value>| -> Vec<toml::Value> {
        value
            .and_then(toml::Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let groups = |value: Option<&toml::Value>| -> Vec<toml::Value> {
        value
            .and_then(toml::Value::as_table)
            .into_iter()
            .flat_map(toml::Table::values)
            .flat_map(|list| lists(Some(list)))
            .collect()
    };
    let poetry = ["dependencies", "dev-dependencies"].iter().any(|key| {
        get(&["tool", "poetry", key])
            .and_then(toml::Value::as_table)
            .is_some_and(|deps| deps.keys().any(|key| normalize_python(key) == name))
    });
    lists(get(&["project", "dependencies"]))
        .iter()
        .chain(&groups(get(&["project", "optional-dependencies"])))
        .chain(&groups(get(&["dependency-groups"])))
        .chain(&lists(get(&["tool", "uv", "dev-dependencies"])))
        .any(requirement)
        || poetry
}

/// The name of a PEP 508 requirement, normalized.
fn requirement_name(requirement: &str) -> String {
    let end = requirement
        .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
        .unwrap_or(requirement.len());
    normalize_python(requirement.get(..end).unwrap_or_default().trim())
}

/// Whether a `gleam.toml` depends on `name`.
fn gleam_toml(source: &str, name: &str) -> bool {
    let Ok(table) = source.parse::<toml::Table>() else {
        return false;
    };
    ["dependencies", "dev-dependencies", "dev_dependencies"]
        .iter()
        .any(|key| {
            table
                .get(*key)
                .and_then(toml::Value::as_table)
                .is_some_and(|deps| deps.contains_key(name))
        })
}

/// Whether a Gradle build script is a Kotlin project's, and whether it depends on the runtime: by
/// its group, or by a `trevrpc` alias of a version catalog that names the group. `None` for a
/// script that is neither Kotlin nor the runtime's, such as a Java project's.
fn gradle(tree: &Tree, manifest: &Path, source: &str, group: &str) -> Option<bool> {
    let catalog_names_group = || {
        manifest.ancestors().skip(1).any(|dir| {
            tree.read(&dir.join("gradle/libs.versions.toml"))
                .is_some_and(|catalog| catalog.contains(group))
        })
    };
    let uses_runtime =
        source.contains(group) || (source.contains("trevrpc") && catalog_names_group());
    let kotlin = manifest.extension().is_some_and(|ext| ext == "kts") || source.contains("kotlin");
    (kotlin || uses_runtime).then_some(uses_runtime)
}

/// Whether `source` holds `prefix` and `token` as a whole Erlang or Elixir atom.
fn has_token(source: &str, token: &str, prefix: &str) -> bool {
    let atom = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '@');
    let needle = format!("{prefix}{token}");
    source.match_indices(&needle).any(|(at, _)| {
        let before = source
            .get(..at)
            .and_then(|before| before.chars().next_back());
        let after = source
            .get(at.saturating_add(needle.len())..)
            .and_then(|after| after.chars().next());
        before.is_none_or(|c| !atom(c) && c != ':') && after.is_none_or(|c| !atom(c))
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn every_language_has_a_manifest() {
        for language in &LANGUAGES {
            assert!(
                MANIFESTS
                    .iter()
                    .any(|manifest| manifest.language == language.name),
                "{}",
                language.name
            );
        }
    }

    #[test]
    fn manifests_say_whether_a_project_uses_the_runtime() {
        let files = [
            (
                "go/go.mod",
                "module example.com/app\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.1\n",
            ),
            ("other/go.mod", "module example.com/other\n"),
            ("Cargo.toml", "[workspace]\nmembers = [\"rs\"]\n"),
            (
                "rs/Cargo.toml",
                "[package]\nname = \"x\"\n[target.'cfg(unix)'.dependencies]\nrpc = { package = \"trevrpc\", version = \"1\" }\n",
            ),
            (
                "web/package.json",
                "{\"devDependencies\": {\"@trevrpc/trevrpc-js\": \"^1.14.1\"}}",
            ),
            (
                "py/pyproject.toml",
                "[project]\nname = \"x\"\ndependencies = [\"TrevRPC>=1.14 ; python_version > '3.12'\"]\n",
            ),
            (
                "android/app/build.gradle.kts",
                "dependencies { implementation(libs.trevrpc.core) }\n",
            ),
            (
                "android/gradle/libs.versions.toml",
                "[libraries]\ntrevrpc-core = { module = \"zip.trev.trevrpc:core\", version = \"1.14.1\" }\n",
            ),
            ("java/build.gradle", "apply plugin: 'java'\n"),
            ("erl/rebar.config", "{deps, [protoc_gen_trevrpc_erlang]}.\n"),
            ("ex/mix.exs", "defp deps, do: [{:trevrpc, \"~> 1.14\"}]\n"),
            (
                "gl/gleam.toml",
                "name = \"x\"\n[dependencies]\ntrevrpc = \">= 1.14.1 and < 2.0.0\"\n",
            ),
            (
                "ios/Package.swift",
                ".package(url: \"https://github.com/trev-zip/trevrpc-swift\", from: \"1.14.1\")\n",
            ),
        ];
        let temp = tempfile::tempdir().unwrap();
        for (file, source) in files {
            let path = temp.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, source).unwrap();
        }
        let tree = Tree::of(temp.path(), &files.map(|(file, _)| file));
        let projects = find(&tree);
        let mut found: Vec<(&str, &str, bool)> = projects
            .iter()
            .map(|project| {
                (
                    project.language,
                    project.manifest.to_str().unwrap(),
                    project.uses_runtime,
                )
            })
            .collect();
        found.sort_unstable();
        assert_eq!(
            found,
            [
                ("elixir", "ex/mix.exs", true),
                ("erlang", "erl/rebar.config", false),
                ("gleam", "gl/gleam.toml", true),
                ("go", "go/go.mod", true),
                ("go", "other/go.mod", false),
                ("js", "web/package.json", true),
                ("kotlin", "android/app/build.gradle.kts", true),
                ("python", "py/pyproject.toml", true),
                ("rust", "rs/Cargo.toml", true),
                ("swift", "ios/Package.swift", true),
            ]
        );
    }

    #[test]
    fn conventions_follow_each_build_tool() {
        let tree = Tree::of(Path::new("/r"), &["ios/Sources/App/main.swift"]);
        let convention = |language: &str, dir: &str| convention(&tree, language, Path::new(dir));
        assert_eq!(convention("js", "web"), Path::new("web/src/gen"));
        assert_eq!(convention("go", ""), Path::new("gen"));
        assert_eq!(convention("swift", "ios"), Path::new("ios/Sources/App/gen"));
        assert_eq!(convention("swift", "mac"), Path::new("mac/Sources/gen"));
        assert_eq!(convention("gleam", "gl"), Path::new("gl/src"));
    }
}
