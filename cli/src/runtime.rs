//! The `TrevRPC` runtime that generated code runs on, and the version a project depends on: read
//! from the lockfile, or else the manifest, of the project the code is generated into, the
//! nearest in the output directory or above it, or else in the current directory or above it,
//! within its repository (see [`project::nearest`]).

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use crate::gotool;
use crate::project;
use crate::version::Version;

/// A language's `TrevRPC` runtime, as its package manager names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runtime {
    /// A Go module, which `go.mod` requires.
    Go(&'static str),
    /// A crate, which `Cargo.lock` locks.
    Cargo(&'static str),
    /// An npm package, installed in `node_modules`, or locked in `package-lock.json`.
    Npm(&'static str),
    /// A Python distribution, which `uv.lock` locks, or installed in `.venv`.
    Python(&'static str),
    /// A Maven artifact, which a Gradle lockfile locks, or a version catalog or build script names.
    Maven {
        group: &'static str,
        artifact: &'static str,
    },
    /// A Swift package, by its identity, which `Package.resolved` pins.
    Swift(&'static str),
    /// A Hex package, which `rebar.lock`, `mix.lock` or Gleam's `manifest.toml` locks.
    Hex(&'static str),
}

/// A version that a lockfile or manifest names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Locked {
    /// A release's.
    Release(Version),
    /// Another, as written, such as a prerelease, `1.15.0-rc.1`, or a Go pseudo-version, which no
    /// release is at.
    Other(String),
}

impl fmt::Display for Locked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Release(version) => version.fmt(f),
            Self::Other(version) => f.write_str(version),
        }
    }
}

/// A version of a runtime that a project depends on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub version: Locked,
    /// The file that says so.
    pub file: PathBuf,
}

impl Runtime {
    /// The runtime's name, as its package manager names it.
    pub fn name(self) -> String {
        match self {
            Self::Go(name)
            | Self::Cargo(name)
            | Self::Npm(name)
            | Self::Python(name)
            | Self::Swift(name)
            | Self::Hex(name) => name.to_owned(),
            Self::Maven { group, artifact } => format!("{group}:{artifact}"),
        }
    }

    /// The versions of the runtime that the project of `out`, or else of `current`, depends on:
    /// usually one, but a lockfile can hold several.
    pub fn find(self, out: &Path, current: &Path) -> Vec<Found> {
        [out, current]
            .into_iter()
            .map(|dir| self.find_from(dir))
            .find(|found| !found.is_empty())
            .unwrap_or_default()
    }

    /// The versions that the nearest project of `dir` that names the runtime depends on.
    fn find_from(self, dir: &Path) -> Vec<Found> {
        // Each reader, by the file that it reads, in the order they are tried: a lockfile first,
        // which holds the version that builds, then a manifest.
        type Reader = fn(&str, &Path) -> Vec<Locked>;
        let readers: &[(&str, Reader)] = match self {
            Self::Go(_) => &[("go.mod", go_mod)],
            Self::Cargo(_) => &[("Cargo.lock", cargo_lock)],
            Self::Npm(_) => &[
                ("node_modules", node_modules),
                ("package-lock.json", package_lock),
            ],
            Self::Python(_) => &[("uv.lock", uv_lock), (".venv", venv)],
            Self::Maven { .. } => &[
                ("gradle.lockfile", gradle_lockfile),
                ("gradle/libs.versions.toml", version_catalog),
                ("build.gradle.kts", gradle_build),
                ("build.gradle", gradle_build),
            ],
            Self::Swift(_) => &[("Package.resolved", package_resolved)],
            Self::Hex(_) => &[
                ("manifest.toml", gleam_manifest),
                ("mix.lock", mix_lock),
                ("rebar.lock", rebar_lock),
            ],
        };
        let name = self.name();
        for (file, reader) in readers {
            let Some(found_in) = project::nearest_entry(dir, file) else {
                continue;
            };
            let path = found_in.join(file);
            let mut versions = reader(&name, &path);
            versions.dedup();
            if !versions.is_empty() {
                return versions
                    .into_iter()
                    .map(|version| Found {
                        version,
                        file: path.clone(),
                    })
                    .collect();
            }
        }
        Vec::new()
    }
}

/// The versions `versions` name, in order, without repeats: releases', and the others as written,
/// so that a project on a prerelease shows, rather than seeming not to depend on the runtime.
fn releases<'a>(versions: impl IntoIterator<Item = &'a str>) -> Vec<Locked> {
    let mut releases: Vec<Locked> = Vec::new();
    for version in versions.into_iter().map(str::trim) {
        if version.is_empty() {
            continue;
        }
        let version = Version::parse(version)
            .map_or_else(|_| Locked::Other(version.to_owned()), Locked::Release);
        if !releases.contains(&version) {
            releases.push(version);
        }
    }
    releases
}

fn read(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok()
}

/// The version that `go.mod` requires of the module.
fn go_mod(module: &str, path: &Path) -> Vec<Locked> {
    path.parent()
        .and_then(|dir| gotool::required(dir, module))
        .map(|version| releases([version.as_str()]))
        .unwrap_or_default()
}

/// The `version` of each `[[package]]` named `name` of a TOML lockfile, as `Cargo.lock`, `uv.lock`
/// and Gleam's `manifest.toml` write them.
fn toml_packages(name: &str, path: &Path) -> Vec<Locked> {
    let Some(table) = read(path).and_then(|source| source.parse::<toml::Table>().ok()) else {
        return Vec::new();
    };
    let packages = table
        .get("package")
        .or_else(|| table.get("packages"))
        .and_then(toml::Value::as_array);
    releases(
        packages
            .into_iter()
            .flatten()
            .filter(|package| package.get("name").and_then(toml::Value::as_str) == Some(name))
            .filter_map(|package| package.get("version").and_then(toml::Value::as_str)),
    )
}

fn cargo_lock(name: &str, path: &Path) -> Vec<Locked> {
    toml_packages(name, path)
}

fn uv_lock(name: &str, path: &Path) -> Vec<Locked> {
    toml_packages(&normalize_python(name), path)
}

fn gleam_manifest(name: &str, path: &Path) -> Vec<Locked> {
    toml_packages(name, path)
}

/// A Python distribution's name as `uv.lock` writes it: lowercase, with runs of `-`, `_` and `.`
/// as `-`.
pub fn normalize_python(name: &str) -> String {
    let mut normalized = String::with_capacity(name.len());
    for character in name.chars() {
        if matches!(character, '-' | '_' | '.') {
            if !normalized.ends_with('-') {
                normalized.push('-');
            }
        } else {
            normalized.push(character.to_ascii_lowercase());
        }
    }
    normalized
}

/// The version of the package installed in `node_modules`.
fn node_modules(name: &str, path: &Path) -> Vec<Locked> {
    package_json_version(&path.join(name).join("package.json"))
        .map(|version| releases([version.as_str()]))
        .unwrap_or_default()
}

/// The `version` of a `package.json`.
pub fn package_json_version(path: &Path) -> Option<String> {
    let json: serde_json::Value = serde_json::from_str(&read(path)?).ok()?;
    json.get("version")?.as_str().map(str::to_owned)
}

/// The version `package-lock.json` locks of the package at the top of `node_modules`.
fn package_lock(name: &str, path: &Path) -> Vec<Locked> {
    let Some(json) =
        read(path).and_then(|source| serde_json::from_str::<serde_json::Value>(&source).ok())
    else {
        return Vec::new();
    };
    let version = json
        .get("packages")
        .and_then(|packages| packages.get(format!("node_modules/{name}")))
        .and_then(|package| package.get("version"))
        .and_then(serde_json::Value::as_str);
    releases(version)
}

/// The version of the distribution installed in the virtual environment at `path`.
fn venv(name: &str, path: &Path) -> Vec<Locked> {
    releases(python_dist_versions(path, name).iter().map(String::as_str))
}

/// The versions of the distribution `name` installed in the virtual environment `venv`, from the
/// names of its `.dist-info` directories.
pub fn python_dist_versions(venv: &Path, name: &str) -> Vec<String> {
    // site-packages is in lib/pythonX.Y on Unix, and Lib on Windows.
    let lib = venv.join("lib");
    let site_packages: Vec<PathBuf> = fs::read_dir(&lib)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("site-packages"))
        .chain([venv.join("Lib").join("site-packages")])
        .filter(|dir| dir.is_dir())
        .collect();
    // Wheels name their .dist-info with the name normalized, with `_` for its separators.
    let prefix = format!("{}-", normalize_python(name).replace('-', "_"));
    let mut versions = Vec::new();
    for dir in site_packages {
        for entry in fs::read_dir(&dir)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
        {
            let file_name = entry.file_name();
            let Some(version) = file_name
                .to_str()
                .and_then(|file_name| file_name.strip_suffix(".dist-info"))
                .and_then(|stem| {
                    let lower = stem.to_ascii_lowercase();
                    lower
                        .starts_with(&prefix)
                        .then(|| stem.get(prefix.len()..).map(str::to_owned))
                        .flatten()
                })
            else {
                continue;
            };
            versions.push(version);
        }
    }
    versions
}

/// The version a Gradle lockfile locks: `group:artifact:version=configurations`.
fn gradle_lockfile(name: &str, path: &Path) -> Vec<Locked> {
    let Some(source) = read(path) else {
        return Vec::new();
    };
    let prefix = format!("{name}:");
    releases(
        source
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix))
            .filter_map(|rest| rest.split('=').next()),
    )
}

/// The version a Gradle version catalog gives the library `group:artifact`, as `module`, or `group`
/// and `name`, or a `group:artifact:version` string, with `version` or `version.ref`.
fn version_catalog(name: &str, path: &Path) -> Vec<Locked> {
    let Some(catalog) = read(path).and_then(|source| source.parse::<toml::Table>().ok()) else {
        return Vec::new();
    };
    let versions = catalog.get("versions").and_then(toml::Value::as_table);
    let resolve = |version: &toml::Value| -> Option<String> {
        match version {
            toml::Value::String(version) => Some(version.clone()),
            toml::Value::Table(table) => {
                if let Some(reference) = table.get("ref").and_then(toml::Value::as_str) {
                    versions?.get(reference)?.as_str().map(str::to_owned)
                } else {
                    // { strictly = "..." }, { require = "..." } or { prefer = "..." }.
                    ["strictly", "require", "prefer"]
                        .into_iter()
                        .find_map(|key| table.get(key)?.as_str().map(str::to_owned))
                }
            }
            _ => None,
        }
    };
    let mut found = Vec::new();
    let libraries = catalog
        .get("libraries")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flatten();
    for (_, library) in libraries {
        match library {
            toml::Value::String(notation) => {
                if let Some(version) = notation.strip_prefix(&format!("{name}:")) {
                    found.push(version.to_owned());
                }
            }
            toml::Value::Table(table) => {
                let module = table
                    .get("module")
                    .and_then(toml::Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| {
                        Some(format!(
                            "{}:{}",
                            table.get("group")?.as_str()?,
                            table.get("name")?.as_str()?
                        ))
                    });
                if module.as_deref() == Some(name)
                    && let Some(version) = table.get("version").and_then(resolve)
                {
                    found.push(version);
                }
            }
            _ => {}
        }
    }
    releases(found.iter().map(String::as_str))
}

/// The version in a `group:artifact:version` string of a Gradle build script.
fn gradle_build(name: &str, path: &Path) -> Vec<Locked> {
    let Some(source) = read(path) else {
        return Vec::new();
    };
    let prefix = format!("{name}:");
    let versions: Vec<&str> = source
        .match_indices(&prefix)
        .filter_map(|(start, _)| {
            let rest = source.get(start.checked_add(prefix.len())?..)?;
            let end = rest
                .find(|character: char| {
                    !(character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '+'))
                })
                .unwrap_or(rest.len());
            rest.get(..end)
        })
        .collect();
    releases(versions)
}

/// The version `Package.resolved` pins the package with identity `name` at.
fn package_resolved(name: &str, path: &Path) -> Vec<Locked> {
    let Some(json) =
        read(path).and_then(|source| serde_json::from_str::<serde_json::Value>(&source).ok())
    else {
        return Vec::new();
    };
    // Version 2 and later have `pins` at the top, version 1 under `object`.
    let pins = json
        .get("pins")
        .or_else(|| json.get("object").and_then(|object| object.get("pins")))
        .and_then(serde_json::Value::as_array);
    let identity = |pin: &serde_json::Value| {
        pin.get("identity")
            .or_else(|| pin.get("package"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_ascii_lowercase)
    };
    releases(
        pins.into_iter()
            .flatten()
            .filter(|pin| identity(pin).as_deref() == Some(name))
            .filter_map(|pin| pin.get("state")?.get("version")?.as_str()),
    )
}

/// The version `mix.lock` locks: `"name": {:hex, :name, "version", ...}`.
fn mix_lock(name: &str, path: &Path) -> Vec<Locked> {
    let Some(source) = read(path) else {
        return Vec::new();
    };
    let key = format!("\"{name}\": {{:hex, :{name}, \"");
    releases(
        source
            .lines()
            .filter_map(|line| line.trim().strip_prefix(&key))
            .filter_map(|rest| rest.split('"').next()),
    )
}

/// The version `rebar.lock` locks: `{<<"name">>,{pkg,<<"name">>,<<"version">>},level}`.
fn rebar_lock(name: &str, path: &Path) -> Vec<Locked> {
    let Some(source) = read(path) else {
        return Vec::new();
    };
    let compact: String = source.chars().filter(|c| !c.is_whitespace()).collect();
    let key = format!("{{<<\"{name}\">>,{{pkg,<<\"{name}\">>,<<\"");
    let versions: Vec<&str> = compact
        .match_indices(&key)
        .filter_map(|(start, _)| {
            compact
                .get(start.checked_add(key.len())?..)?
                .split('"')
                .next()
        })
        .collect();
    releases(versions)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A repository with `files`, and the versions `runtime` is found at from `dir` in it, with the
    /// files that say so relative to the repository.
    fn found(runtime: Runtime, files: &[(&str, &str)], dir: &str) -> Vec<(String, String)> {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        fs::create_dir(repo.join(".git")).unwrap();
        for (path, content) in files {
            let path = repo.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        runtime
            .find(&repo.join(dir), repo)
            .into_iter()
            .map(|found| {
                (
                    found.version.to_string(),
                    found.file.strip_prefix(repo).unwrap().display().to_string(),
                )
            })
            .collect()
    }

    fn one(version: &str, file: &str) -> Vec<(String, String)> {
        vec![(version.to_owned(), file.to_owned())]
    }

    #[test]
    fn go_reads_go_mod() {
        let go = Runtime::Go("trev.zip/llc/trevrpc/trevrpc-go");
        let files = [(
            "backend/go.mod",
            "module x\n\nrequire (\n\ttrev.zip/llc/trevrpc/trevrpc-go v1.14.1\n)\n",
        )];
        assert_eq!(
            found(go, &files, "backend/gen"),
            one("1.14.1", "backend/go.mod")
        );
        // Not from a module beside it.
        assert_eq!(found(go, &files, "web/gen"), []);
    }

    #[test]
    fn rust_reads_cargo_lock() {
        let lock = "version = 4\n\n[[package]]\nname = \"trevrpc\"\nversion = \"1.14.0\"\n\n\
                    [[package]]\nname = \"trevrpc-protovalidate\"\nversion = \"1.14.1\"\n";
        assert_eq!(
            found(
                Runtime::Cargo("trevrpc"),
                &[("Cargo.lock", lock)],
                "crates/app/src/gen"
            ),
            one("1.14.0", "Cargo.lock")
        );
    }

    #[test]
    fn npm_reads_node_modules_then_package_lock() {
        let npm = Runtime::Npm("@trevrpc/trevrpc-js");
        let lock =
            r#"{"packages":{"":{},"node_modules/@trevrpc/trevrpc-js":{"version":"1.13.0"}}}"#;
        assert_eq!(
            found(npm, &[("web/package-lock.json", lock)], "web/src/gen"),
            one("1.13.0", "web/package-lock.json")
        );
        assert_eq!(
            found(
                npm,
                &[
                    ("web/package-lock.json", lock),
                    (
                        "web/node_modules/@trevrpc/trevrpc-js/package.json",
                        r#"{"name":"@trevrpc/trevrpc-js","version":"1.14.1"}"#
                    )
                ],
                "web/src/gen"
            ),
            one("1.14.1", "web/node_modules")
        );
    }

    #[test]
    fn python_reads_uv_lock_then_the_venv() {
        let python = Runtime::Python("trevrpc");
        assert_eq!(
            found(
                python,
                &[(
                    "uv.lock",
                    "version = 1\n\n[[package]]\nname = \"trevrpc\"\nversion = \"1.14.1\"\n"
                )],
                "gen"
            ),
            one("1.14.1", "uv.lock")
        );
        assert_eq!(
            found(
                python,
                &[(
                    ".venv/lib/python3.14/site-packages/trevrpc-1.13.2.dist-info/METADATA",
                    ""
                )],
                "gen"
            ),
            one("1.13.2", ".venv")
        );
    }

    #[test]
    fn kotlin_reads_gradle_lockfiles_catalogs_and_build_scripts() {
        let kotlin = Runtime::Maven {
            group: "zip.trev.trevrpc",
            artifact: "core",
        };
        assert_eq!(
            found(
                kotlin,
                &[(
                    "app/gradle.lockfile",
                    "zip.trev.trevrpc:core:1.14.1=compileClasspath\nzip.trev.trevrpc:core-x:9.9.9=a\n"
                )],
                "app/src/main/kotlin/gen"
            ),
            one("1.14.1", "app/gradle.lockfile")
        );
        assert_eq!(
            found(
                kotlin,
                &[(
                    "gradle/libs.versions.toml",
                    "[versions]\ntrevrpc = \"1.14.0\"\n\n[libraries]\n\
                     trevrpc = { module = \"zip.trev.trevrpc:core\", version.ref = \"trevrpc\" }\n\
                     other = { group = \"zip.trev.trevrpc\", name = \"protovalidate\", version = \"9.9.9\" }\n"
                )],
                "app/src/gen"
            ),
            one("1.14.0", "gradle/libs.versions.toml")
        );
        assert_eq!(
            found(
                kotlin,
                &[(
                    "app/build.gradle.kts",
                    "dependencies {\n    implementation(\"zip.trev.trevrpc:core:1.13.0\")\n}\n"
                )],
                "app/src/gen"
            ),
            one("1.13.0", "app/build.gradle.kts")
        );
    }

    #[test]
    fn swift_reads_package_resolved() {
        let resolved = r#"{"pins":[{"identity":"trevrpc-swift","kind":"remoteSourceControl",
            "location":"https://github.com/trev-zip/trevrpc-swift.git",
            "state":{"revision":"abc","version":"1.14.1"}}],"version":3}"#;
        assert_eq!(
            found(
                Runtime::Swift("trevrpc-swift"),
                &[("Package.resolved", resolved)],
                "Sources/App/gen"
            ),
            one("1.14.1", "Package.resolved")
        );
    }

    #[test]
    fn hex_reads_gleams_manifest_mix_lock_and_rebar_lock() {
        let hex = Runtime::Hex("trevrpc");
        assert_eq!(
            found(
                hex,
                &[(
                    "manifest.toml",
                    "packages = [\n  { name = \"trevrpc\", version = \"1.14.1\", build_tools = [\"gleam\"] },\n]\n"
                )],
                "src/gen"
            ),
            one("1.14.1", "manifest.toml")
        );
        assert_eq!(
            found(
                hex,
                &[(
                    "mix.lock",
                    "%{\n  \"trevrpc\": {:hex, :trevrpc, \"1.14.0\", \"abc\", [:rebar3], [], \"hexpm\", \"def\"},\n}\n"
                )],
                "lib/gen"
            ),
            one("1.14.0", "mix.lock")
        );
        assert_eq!(
            found(
                hex,
                &[(
                    "rebar.lock",
                    "{\"1.2.0\",\n[{<<\"trevrpc\">>,{pkg,<<\"trevrpc\">>,<<\"1.13.0\">>},0}]}.\n"
                )],
                "src"
            ),
            one("1.13.0", "rebar.lock")
        );
    }

    /// A prerelease or a Go pseudo-version, which no release is at, is kept as written.
    #[test]
    fn versions_that_arent_releases_are_kept_as_written() {
        let go = Runtime::Go("trev.zip/llc/trevrpc/trevrpc-go");
        assert_eq!(
            found(
                go,
                &[(
                    "go.mod",
                    "module x\n\nrequire trev.zip/llc/trevrpc/trevrpc-go v1.14.2-0.20261201000000-abcdef123456\n"
                )],
                "gen"
            ),
            one("v1.14.2-0.20261201000000-abcdef123456", "go.mod")
        );
        let kotlin = Runtime::Maven {
            group: "zip.trev.trevrpc",
            artifact: "core",
        };
        assert_eq!(
            found(
                kotlin,
                &[(
                    "build.gradle.kts",
                    "implementation(\"zip.trev.trevrpc:core:1.15.0-rc.1\")\n"
                )],
                "gen"
            ),
            one("1.15.0-rc.1", "build.gradle.kts")
        );
        assert_eq!(
            releases(["1.14.1", "v1.14.1", "1.15.0-rc.1", " ", "1.15.0-rc.1"]),
            [
                Locked::Release(Version::parse("1.14.1").unwrap()),
                Locked::Other("1.15.0-rc.1".to_owned())
            ]
        );
    }

    #[test]
    fn a_project_without_the_runtime_has_none() {
        assert_eq!(
            found(
                Runtime::Cargo("trevrpc"),
                &[("Cargo.lock", "version = 4\n")],
                "gen"
            ),
            []
        );
        assert_eq!(found(Runtime::Swift("trevrpc-swift"), &[], "gen"), []);
    }

    #[test]
    fn python_names_are_normalized() {
        assert_eq!(
            normalize_python("Protoc_Gen.TrevRPC--py"),
            "protoc-gen-trevrpc-py"
        );
    }
}
