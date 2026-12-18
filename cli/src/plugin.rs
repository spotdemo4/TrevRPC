//! Runs generators, through the protoc plugin protocol: `protoc-gen-<name>` executables,
//! protoc's built-in generators, and the Rust generators built into this binary.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use prost::Message;
use prost_types::compiler::code_generator_response;

use libprotoc::descriptor::{EDITION_2024, EDITION_PROTO2};
use libprotoc::{EncodedFileSet, FileSet, Imports, PROTO3_OPTIONAL, SUPPORTS_EDITIONS, Support};

use crate::cache;
use crate::cargo;
use crate::compile::Schema;
use crate::fileoptions::Defaults;
use crate::gleamtool;
use crate::gotool;
use crate::install::{Install, Package};
use crate::jar;
use crate::output::{GeneratedFile, relative_path};
use crate::process;
use crate::project;
use crate::runtime;
use crate::scope::{self, Scope};
use crate::swiftpm;
use crate::version::{self, Version};

/// What a built-in generator that supports no edition declares.
const NO_EDITIONS: Support = Support {
    features: PROTO3_OPTIONAL,
    minimum_edition: 0,
    maximum_edition: 0,
};

/// What a built-in generator that supports the editions up to 2024 declares.
const EDITIONS_TO_2024: Support = Support {
    features: PROTO3_OPTIONAL | SUPPORTS_EDITIONS,
    minimum_edition: EDITION_PROTO2,
    maximum_edition: EDITION_2024,
};

/// A generator built into this binary, which takes an encoded `CodeGeneratorRequest` and returns
/// an encoded `CodeGeneratorResponse`, as a plugin would.
#[derive(Clone, Copy)]
pub struct Builtin {
    pub name: &'static str,
    pub generate: fn(&[u8]) -> Result<Vec<u8>, String>,
    /// What its responses declare. The files it would generate are checked against it before it
    /// runs, as protoc checks them after a plugin's response.
    pub support: Support,
    /// The keys of the options it takes, when it takes only some: the messages' generators take
    /// fewer than the executables of the same name, `protoc-gen-prost` and `protoc-gen-buffa`.
    pub options: Option<&'static [&'static str]>,
}

/// A `CodeGeneratorResponse`, with the editions it supports, which `prost_types` lacks.
#[derive(Clone, PartialEq, Message)]
pub struct Response {
    #[prost(string, optional, tag = "1")]
    pub error: Option<String>,
    #[prost(uint64, optional, tag = "2")]
    pub supported_features: Option<u64>,
    #[prost(int32, optional, tag = "3")]
    pub minimum_edition: Option<i32>,
    #[prost(int32, optional, tag = "4")]
    pub maximum_edition: Option<i32>,
    #[prost(message, repeated, tag = "15")]
    pub file: Vec<code_generator_response::File>,
}

/// The services of Rust code, from `protoc-gen-trevrpc-rust`, with what the generator declares: it
/// supports the editions up to 2024, and refuses by itself the files whose messages `prost` would
/// generate (`codec=prost`, the default), which can't read editions, so the check before it runs
/// can't depend on its options.
pub const TREVRPC_RUST: Builtin = Builtin {
    name: "trevrpc-rust",
    generate: generate_trevrpc_rust,
    support: Support {
        features: protoc_gen_trevrpc_rust::SUPPORTED_FEATURES,
        minimum_edition: protoc_gen_trevrpc_rust::MINIMUM_EDITION,
        maximum_edition: protoc_gen_trevrpc_rust::MAXIMUM_EDITION,
    },
    options: None,
};
/// The `prost` messages of Rust code, from `prost-build`, which reads every file as proto2 or
/// proto3.
pub const PROST: Builtin = Builtin {
    name: "prost",
    generate: generate_prost,
    support: NO_EDITIONS,
    options: Some(&["extern_path"]),
};
/// The `buffa` messages of Rust code, from `buffa-codegen`, with the editions
/// `protoc-gen-buffa` declares.
pub const BUFFA: Builtin = Builtin {
    name: "buffa",
    generate: generate_buffa,
    support: EDITIONS_TO_2024,
    options: Some(&["extern_path"]),
};

const BUILTINS: [Builtin; 3] = [TREVRPC_RUST, PROST, BUFFA];

/// The built-in generator named `name`.
pub fn builtin(name: &str) -> Option<&'static Builtin> {
    const { &BUILTINS }
        .iter()
        .find(|builtin| builtin.name == name)
}

/// The generators built into protoc, which have no `protoc-gen-<name>` executable.
const PROTOC_GENERATORS: [&str; 9] = [
    "cpp", "csharp", "java", "kotlin", "objc", "php", "pyi", "python", "ruby",
];

/// Whether `name` is one of protoc's built-in generators.
pub fn is_protoc_generator(name: &str) -> bool {
    PROTOC_GENERATORS.contains(&name)
}

/// How a generator runs.
#[derive(Clone, Copy)]
pub enum Runner {
    /// The `protoc-gen-<name>` executable.
    External,
    /// protoc's built-in generator, from the compiled descriptors.
    Protoc,
    /// Built into this binary.
    Builtin(Builtin),
}

/// A run of one generator into one output directory.
pub struct Invocation {
    /// The generator's name, `<name>` of `protoc-gen-<name>`, which `--plugin-path` and errors
    /// name it by.
    pub name: String,
    pub runner: Runner,
    pub scope: Scope,
    /// How to install the generator, for the error when it can't be found and for `--install`.
    pub install: Option<Install>,
    /// The language it generates for, or `None` for a `--plugin`.
    pub language: Option<&'static str>,
    /// Whether the generator is one of `TrevRPC`'s, which release at `TrevRPC`'s version.
    pub trevrpc: bool,
    /// The version `trevrpc.toml` pins, for one of `TrevRPC`'s generators, which is installed and
    /// found at it.
    pub version: Option<Version>,
    /// The options, which the generator gets joined with commas.
    pub options: Vec<String>,
    /// The file options its language's options give the files that don't declare them, which
    /// the generator gets set in its request.
    pub file_options: Defaults,
    pub out: PathBuf,
}

/// Finds the executables of generators: those `--plugin-path` names, then those the `go.mod` of
/// the output's module pins as tools, then those of the project, in `node_modules/.bin` and
/// `.venv/bin`, as npx and uv run find them, then those on `PATH`, then the escripts `mix
/// escript.install` installed.
pub struct Locator {
    overrides: BTreeMap<String, PathBuf>,
    current: Option<PathBuf>,
    dirs: Vec<PathBuf>,
    /// The JARs in the cache whose checksums matched, by artifact and version, so that a run
    /// checks each one once. Only those found are kept: a JAR installed during the run is found
    /// afterwards.
    jars: Mutex<HashMap<(&'static str, Option<Version>), PathBuf>>,
    /// The versions of the generators' executables, as [`Self::version_of`] found them, until an
    /// install, which may change them, forgets them.
    versions: Mutex<HashMap<Executable, Option<Version>>>,
}

/// How to run a generator.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Executable {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    /// The directory to run it in, or the current one.
    pub dir: Option<PathBuf>,
    /// Whether it writes its response to a file whose path follows its arguments, instead of to its
    /// standard output, which then goes to the user's stderr.
    pub response_file: bool,
}

impl Executable {
    fn at(program: PathBuf) -> Self {
        Self {
            program,
            args: Vec::new(),
            dir: None,
            response_file: false,
        }
    }

    /// Where it is, as messages name it: its path, or what runs it.
    pub fn describe(&self) -> String {
        match (self.args.as_slice(), &self.dir) {
            ([flag, jar], _) if flag == "-jar" => Path::new(jar).display().to_string(),
            ([tool, ..], Some(dir)) if tool == "tool" => format!("go tool in {}", dir.display()),
            ([run, ..], Some(dir)) if run == "run" => format!("gleam run in {}", dir.display()),
            _ => self.program.display().to_string(),
        }
    }
}

impl Locator {
    pub fn new(overrides: BTreeMap<String, PathBuf>) -> Self {
        let current = std::env::current_dir().ok();
        let mut dirs = Vec::new();
        if let Some(current) = &current {
            for dir in project::dirs(current) {
                dirs.push(dir.join("node_modules").join(".bin"));
                dirs.push(
                    dir.join(".venv")
                        .join(if cfg!(windows) { "Scripts" } else { "bin" }),
                );
            }
        }
        if let Some(path) = std::env::var_os("PATH") {
            dirs.extend(std::env::split_paths(&path));
        }
        dirs.extend(mix_escripts());
        Self {
            overrides,
            current,
            dirs,
            jars: Mutex::new(HashMap::new()),
            versions: Mutex::new(HashMap::new()),
        }
    }

    /// How to run the generator `name`, `protoc-gen-<name>`, for output into `out`. A tool that the
    /// `go.mod` of the module holding `out`, or else of the current directory, pins runs with
    /// `go tool` in the module's directory.
    pub fn plugin(&self, name: &str, out: &Path) -> Result<Option<Executable>, String> {
        let executable = format!("protoc-gen-{name}");
        if let Some(path) = self.overrides.get(name) {
            return Ok(Some(Executable::at(path.clone())));
        }
        if let Some(tool) = self.go_tool(&executable, out) {
            // go itself, which --plugin-path, whose names are those of generators, doesn't name.
            let go = self.search("go").ok_or_else(|| {
                format!(
                    "{} pins {executable} as a tool, but go was not found",
                    tool.module.join("go.mod").display()
                )
            })?;
            return Ok(Some(Executable {
                program: go,
                args: vec![OsString::from("tool"), OsString::from(tool.package)],
                dir: Some(tool.module),
                response_file: false,
            }));
        }
        Ok(self.find(name, &executable).map(Executable::at))
    }

    /// How to run the generator `name` for output into `out`: the one `--plugin-path` names; for one
    /// that runs as a module of a Gleam project's dependency, with `gleam run -m` in the Gleam
    /// project the files are generated into, or else that of the current directory, when it
    /// depends on its package; as [`Self::plugin`] finds it; or else, for one that `install`
    /// downloads as a JAR, the one of `version` in the cache, or else the newest, with java, for
    /// one that it builds with `SwiftPM`, the build of `version` in the cache, or else the newest,
    /// and for one that it builds with Cargo, the build of `version` in the cache.
    pub fn generator(
        &self,
        name: &str,
        out: &Path,
        install: Option<Install>,
        version: Option<&Version>,
    ) -> Result<Option<Executable>, String> {
        if let (false, Some(Install::Package(Package::Gleam(tool)))) =
            (self.overrides.contains_key(name), install)
            && let Some(project) = self.gleam_project(out, tool.package)
        {
            let gleam = self.search("gleam").ok_or_else(|| {
                format!(
                    "{} depends on {}, which runs protoc-gen-{name}, but gleam was not found",
                    project.join("gleam.toml").display(),
                    tool.package
                )
            })?;
            return Ok(Some(Executable {
                program: gleam,
                args: tool.run_args(),
                dir: Some(project),
                // gleam run passes on what rebar3 prints while it builds a dependency.
                response_file: true,
            }));
        }
        if let Some(executable) = self.plugin(name, out)? {
            return Ok(Some(executable));
        }
        let jar = match install {
            Some(Install::Jar(jar)) => jar,
            Some(Install::SwiftPM(product)) => {
                return Ok(swiftpm::cached(&product, version).map(Executable::at));
            }
            Some(Install::Cargo(krate)) => {
                return Ok(version
                    .and_then(|version| cargo::cached(krate, version))
                    .map(Executable::at));
            }
            _ => return Ok(None),
        };
        let Some(path) = self.cached_jar(&jar, version) else {
            return Ok(None);
        };
        let java = jar::java(|program| self.search(program)).ok_or_else(|| {
            format!(
                "protoc-gen-{name} is {}, but java, which runs it, was not found: set JAVA_HOME, \
                 or put java on PATH",
                path.display()
            )
        })?;
        Ok(Some(Executable {
            program: java,
            args: vec![OsString::from("-jar"), path.into_os_string()],
            dir: None,
            response_file: false,
        }))
    }

    /// The JAR of `jar` at `version`, or else the newest, in the cache whose checksum matches,
    /// checked once per run.
    fn cached_jar(&self, jar: &jar::Jar, version: Option<&Version>) -> Option<PathBuf> {
        let jars = || {
            self.jars
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let key = (jar.artifact, version.cloned());
        let known = jars().get(&key).cloned();
        if known.is_some() {
            return known;
        }
        // Checked without the lock: two generators that run the same JAR check it at most twice.
        let path = jar::cached(jar, version)?;
        jars().insert(key, path.clone());
        Some(path)
    }

    /// The version of one of `TrevRPC`'s generators, `protoc-gen-<name>`, that runs as `executable`
    /// and installs as `install`: that of the cache's directory it was built or downloaded into,
    /// or else the one its `--version` prints, or else, for one that older releases without
    /// `--version`, the one its package's metadata gives. Each executable's is found once, until
    /// [`Self::forget_versions`].
    pub fn version_of(
        &self,
        name: &str,
        executable: &Executable,
        install: Option<Install>,
    ) -> Option<Version> {
        let versions = || {
            self.versions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        if let Some(known) = versions().get(executable) {
            return known.clone();
        }
        let version = cached_version(executable)
            .or_else(|| asked_version(name, executable))
            .or_else(|| metadata_version(executable, install));
        versions().insert(executable.clone(), version.clone());
        version
    }

    /// Forgets the versions [`Self::version_of`] found, after an install that may change them.
    pub fn forget_versions(&self) {
        self.versions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// The Gleam project holding `out`, or else the current directory, when it depends on `package`.
    fn gleam_project(&self, out: &Path, package: &str) -> Option<PathBuf> {
        gleamtool::project(out)
            .into_iter()
            .chain(self.current.as_deref().and_then(gleamtool::project))
            .find(|project| gleamtool::depends(project, package))
    }

    /// The tool named `executable` that the `go.mod` of the module holding `out`, or else of the
    /// current directory, pins.
    fn go_tool(&self, executable: &str, out: &Path) -> Option<gotool::Tool> {
        gotool::find(executable, out).or_else(|| {
            self.current
                .as_deref()
                .and_then(|current| gotool::find(executable, current))
        })
    }

    /// Whether an executable replaces the built-in generator `name` for output into `out`: one
    /// that `--plugin-path` names, or a `protoc-gen-<name>` that a `go.mod` pins, so that a Go
    /// module keeps the generator it pins.
    pub fn replaces(&self, name: &str, out: &Path) -> bool {
        self.overrides.contains_key(name)
            || self.go_tool(&format!("protoc-gen-{name}"), out).is_some()
    }

    /// The executable that `--plugin-path` names for `name`, or else the one named `executable`.
    pub fn find(&self, name: &str, executable: &str) -> Option<PathBuf> {
        if let Some(path) = self.overrides.get(name) {
            return Some(path.clone());
        }
        self.search(executable)
    }

    /// The executable named `executable` in the project's directories or on `PATH`.
    pub fn search(&self, executable: &str) -> Option<PathBuf> {
        let candidates: &[&str] = if cfg!(windows) {
            &[".exe", ".cmd", ".bat"]
        } else {
            &[""]
        };
        self.dirs.iter().find_map(|dir| {
            candidates.iter().find_map(|extension| {
                let path = dir.join(format!("{executable}{extension}"));
                is_executable(&path).then_some(path)
            })
        })
    }
}

/// The version of a generator that trevrpc downloaded or built into the cache: that of the
/// directory of the version it is in.
fn cached_version(executable: &Executable) -> Option<Version> {
    let root = cache::root()?;
    // A JAR runs with java, whose argument it is.
    let path = match executable.args.as_slice() {
        [flag, jar] if flag == "-jar" => Path::new(jar),
        _ => executable.program.as_path(),
    };
    let relative = path.strip_prefix(&root).ok()?;
    relative
        .ancestors()
        .filter_map(|dir| dir.file_name()?.to_str())
        .find_map(|name| Version::parse(name).ok())
}

/// How long a generator may take to print its version: long enough for `gleam run` or `go tool` to
/// build it the first time, but bounded, so that one that stalls, as on a download, leaves its
/// version unknown rather than holding up the run.
const VERSION_TIMEOUT: Duration = Duration::from_mins(2);

/// The version the generator `protoc-gen-<name>` prints with `--version`, as `TrevRPC`'s do since
/// they first took it. One from before prints none: it answers an empty request, as its standard
/// input is empty, or fails.
fn asked_version(name: &str, executable: &Executable) -> Option<Version> {
    asked_version_within(name, executable, VERSION_TIMEOUT)
}

/// [`asked_version`], from a generator that prints it within `timeout`, which is killed otherwise.
fn asked_version_within(name: &str, executable: &Executable, timeout: Duration) -> Option<Version> {
    let mut command = Command::new(&executable.program);
    command.args(&executable.args).arg("--version");
    if let Some(dir) = &executable.dir {
        command.current_dir(dir);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = process::spawn(&mut command).ok()?;
    let mut stdout = child.stdout.take()?;
    // Read on a thread of its own, which the end of the output, when the generator exits, wakes;
    // the timeout is only a backstop.
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut output = Vec::new();
        let _ = sender.send(stdout.read_to_end(&mut output).map(|_| output));
    });
    let Ok(Ok(output)) = receiver.recv_timeout(timeout) else {
        let _ = child.kill();
        let _ = child.wait();
        return None;
    };
    if !child.wait().ok()?.success() {
        return None;
    }
    version::from_version_output(
        &String::from_utf8_lossy(&output),
        &format!("protoc-gen-{name}"),
    )
}

/// The version of a generator from its package's metadata, for one from before `--version`: the
/// version `go.mod` requires of a Go tool's module, the `package.json` of an npm package, the
/// `.dist-info` of a Python package in its virtual environment, or the `manifest.toml` of the Gleam
/// project that runs it. Mix's escripts have none.
fn metadata_version(executable: &Executable, install: Option<Install>) -> Option<Version> {
    let only = |versions: Vec<String>| match versions.as_slice() {
        [version] => Version::parse(version).ok(),
        _ => None,
    };
    match install? {
        Install::Package(Package::Go(command)) => {
            let module = executable.dir.as_deref()?;
            (executable.args.first()? == "tool")
                .then(|| gotool::required(module, command))
                .flatten()
                .and_then(|version| Version::parse(&version).ok())
        }
        Install::Package(Package::Npm(package)) => {
            // node_modules/.bin links to a file of its package, as a global install does.
            let path = fs::canonicalize(&executable.program).ok()?;
            path.ancestors().skip(1).find_map(|dir| {
                let manifest = dir.join("package.json");
                let json: serde_json::Value =
                    serde_json::from_str(&fs::read_to_string(&manifest).ok()?).ok()?;
                (json.get("name")?.as_str()? == package)
                    .then(|| runtime::package_json_version(&manifest))
                    .flatten()
                    .and_then(|version| Version::parse(&version).ok())
            })
        }
        Install::Package(Package::Python(package)) => {
            // The executable is in the bin (or Scripts) of its virtual environment, as uv and
            // pipx link to it.
            let path = fs::canonicalize(&executable.program).ok()?;
            let venv = path.parent()?.parent()?;
            venv.join("pyvenv.cfg")
                .is_file()
                .then(|| only(runtime::python_dist_versions(venv, package)))
                .flatten()
        }
        Install::Package(Package::Gleam(tool)) => {
            let project = executable.dir.as_deref()?;
            only(
                runtime::Runtime::Hex(tool.package)
                    .find(project, project)
                    .into_iter()
                    .map(|found| found.version.to_string())
                    .collect(),
            )
        }
        _ => None,
    }
}

/// The directory `mix escript.install` installs escripts into: `escripts` in Mix's home, which is
/// `MIX_HOME`, or with `MIX_XDG` set, `mix` in the XDG data directory, or else `~/.mix`.
fn mix_escripts() -> Option<PathBuf> {
    let set = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty());
    let home = set("MIX_HOME").map(PathBuf::from).or_else(|| {
        let user = set("HOME")
            .or_else(|| set("USERPROFILE"))
            .map(PathBuf::from);
        if set("MIX_XDG").is_some() {
            set("XDG_DATA_HOME")
                .map(PathBuf::from)
                .or_else(|| user.map(|user| user.join(".local").join("share")))
                .map(|data| data.join("mix"))
        } else {
            user.map(|user| user.join(".mix"))
        }
    })?;
    Some(home.join("escripts"))
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

/// Runs `invocation` on `schema`, whose files are `file_set` with the invocation's file options
/// given (see [`crate::fileoptions::Applied`]), and returns the files it generated.
pub fn run(
    invocation: &Invocation,
    schema: &Schema,
    file_set: &FileSet,
    locator: &Locator,
) -> Result<Vec<GeneratedFile>, String> {
    let name = &invocation.name;
    let files = scope::select(schema, invocation.scope);
    let parameter = (!invocation.options.is_empty()).then(|| invocation.options.join(","));
    let request = || file_set.code_generator_request(&files, parameter.as_deref());

    let response = match invocation.runner {
        Runner::Protoc => {
            // protoc's own generators read the files with every option, as protoc parsed them.
            let proto_file = file_set
                .closure(&files, Imports::WithOptionImports)
                .into_iter()
                .map(|file| file.retained.clone())
                .collect();
            return run_protoc(invocation, &files, proto_file, parameter, locator);
        }
        Runner::Builtin(builtin) => {
            // Before it runs, so that a generator that can't read an edition never sees it.
            file_set.check_support(name, builtin.support, &files)?;
            (builtin.generate)(&request()).map_err(|error| format!("{name}: {error}"))?
        }
        Runner::External => {
            let version = invocation.version.as_ref();
            let Some(executable) =
                locator.generator(name, &invocation.out, invocation.install, version)?
            else {
                let install = invocation
                    .install
                    .map(|install| format!("; {}", install.hint(version)))
                    .unwrap_or_default();
                return Err(format!(
                    "protoc-gen-{name} was not found{install}, or name it with --plugin-path \
                     {name}=PATH"
                ));
            };
            run_process(&executable, Some(request())).map_err(|error| format!("{name}: {error}"))?
        }
    };

    let response = Response::decode(response.as_slice())
        .map_err(|error| format!("{name}: failed to decode its response: {error}"))?;
    if let Some(error) = response.error {
        return Err(format!("{name}: {error}"));
    }
    let support = Support {
        features: response.supported_features.unwrap_or(0),
        minimum_edition: response.minimum_edition.unwrap_or(0),
        maximum_edition: response.maximum_edition.unwrap_or(0),
    };
    file_set.check_support(name, support, &files)?;
    response_files(name, response.file)
}

/// The files of a response, whose nameless files continue the file before them.
fn response_files(
    name: &str,
    files: Vec<code_generator_response::File>,
) -> Result<Vec<GeneratedFile>, String> {
    let mut generated: Vec<GeneratedFile> = Vec::with_capacity(files.len());
    for file in files {
        let content = file.content.unwrap_or_default().into_bytes();
        match file.name.filter(|file_name| !file_name.is_empty()) {
            Some(file_name) => generated.push(GeneratedFile {
                path: relative_path(&file_name).map_err(|error| format!("{name}: {error}"))?,
                content,
                insertion_point: file.insertion_point.filter(|point| !point.is_empty()),
            }),
            None => generated
                .last_mut()
                .ok_or_else(|| format!("{name}: its first file has no name"))?
                .content
                .extend(content),
        }
    }
    Ok(generated)
}

/// Runs `executable`, writing `input` to its stdin, and returns its stdout, or for one that writes
/// its response to a file, the file. Its stderr is the user's, where generators print their
/// warnings.
fn run_process(executable: &Executable, input: Option<Vec<u8>>) -> Result<Vec<u8>, String> {
    let program = &executable.program;
    let mut command = Command::new(program);
    command.args(&executable.args);
    if let Some(dir) = &executable.dir {
        command.current_dir(dir);
    }
    let response = if executable.response_file {
        let dir = tempfile::tempdir()
            .map_err(|error| format!("failed to create a directory: {error}"))?;
        let path = dir.path().join("response.binpb");
        command.arg(&path);
        Some((dir, path))
    } else {
        None
    };
    let stdout = if response.is_some() {
        Stdio::from(std::io::stderr())
    } else {
        Stdio::piped()
    };
    command
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(stdout)
        .stderr(Stdio::inherit());
    let mut child = process::spawn(&mut command)
        .map_err(|error| format!("failed to run {}: {error}", program.display()))?;
    // Written from another thread, so that a generator that writes before it has read everything
    // can't deadlock.
    let writer = child
        .stdin
        .take()
        .zip(input)
        .map(|(mut stdin, input)| std::thread::spawn(move || stdin.write_all(&input)));
    let output = child
        .wait_with_output()
        .map_err(|error| format!("failed to run {}: {error}", program.display()))?;
    if !output.status.success() {
        return Err(format!("{} failed ({})", program.display(), output.status));
    }
    if let Some(writer) = writer {
        writer
            .join()
            .map_err(|_| "the request writer panicked".to_owned())?
            .map_err(|error| format!("failed to write the request: {error}"))?;
    }
    match response {
        Some((_dir, path)) => fs::read(&path).map_err(|error| {
            format!(
                "{} wrote no response to {}: {error}",
                program.display(),
                path.display()
            )
        }),
        None => Ok(output.stdout),
    }
}

/// Runs protoc's built-in generator `invocation.name`, which reads the compiled descriptors rather
/// than any source files, and returns the files it wrote.
fn run_protoc(
    invocation: &Invocation,
    files: &[String],
    proto_file: Vec<Vec<u8>>,
    parameter: Option<String>,
    locator: &Locator,
) -> Result<Vec<GeneratedFile>, String> {
    let name = &invocation.name;
    let protoc = locator.find("protoc", "protoc").ok_or_else(|| {
        format!(
            "protoc was not found, which the {name} generator is built into; install it from \
             https://github.com/protocolbuffers/protobuf/releases, or name it with --protoc \
             PATH or protoc in trevrpc.toml"
        )
    })?;
    let temp =
        tempfile::tempdir().map_err(|error| format!("failed to create a directory: {error}"))?;
    let set = temp.path().join("schema.binpb");
    let out = temp.path().join("out");
    fs::write(&set, EncodedFileSet { file: proto_file }.encode_to_vec())
        .map_err(|error| format!("{}: {error}", set.display()))?;
    fs::create_dir(&out).map_err(|error| format!("{}: {error}", out.display()))?;

    let mut args = vec![
        OsString::from(format!("--descriptor_set_in={}", set.display())),
        OsString::from(format!("--{name}_out={}", out.display())),
    ];
    if let Some(parameter) = parameter {
        args.push(OsString::from(format!("--{name}_opt={parameter}")));
    }
    args.extend(files.iter().map(OsString::from));
    let protoc = Executable {
        program: protoc,
        args,
        dir: None,
        response_file: false,
    };
    run_process(&protoc, None).map_err(|error| format!("{name}: {error}"))?;

    let mut generated = Vec::new();
    let mut pending = vec![out.clone()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).map_err(|error| format!("{}: {error}", dir.display()))? {
            let path = entry
                .map_err(|error| format!("{}: {error}", dir.display()))?
                .path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let content =
                fs::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
            let relative = path.strip_prefix(&out).unwrap_or(&path).to_path_buf();
            generated.push(GeneratedFile {
                path: relative,
                content,
                insertion_point: None,
            });
        }
    }
    generated.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(generated)
}

/// The `key[=value]` options of a request's parameter.
fn options(parameter: Option<&str>) -> impl Iterator<Item = (&str, Option<&str>)> {
    parameter
        .unwrap_or_default()
        .split(',')
        .filter(|option| !option.is_empty())
        .map(|option| match option.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (option, None),
        })
}

/// The `.package=::rust::path` of an `extern_path` option.
fn extern_path(value: Option<&str>) -> Result<(String, String), String> {
    value
        .and_then(|value| value.split_once('='))
        .map(|(proto, rust)| (proto.to_owned(), rust.to_owned()))
        .ok_or_else(|| {
            format!("invalid extern_path {value:?}; expected .protobuf.package=::rust::path")
        })
}

/// Whether an `extern_path` (`.package` to a Rust path) maps the protobuf package `package`, or a
/// package it is nested in, to another crate.
fn is_extern(package: &str, extern_paths: &[(String, String)]) -> bool {
    let package = format!(".{package}");
    extern_paths.iter().any(|(proto, _)| {
        package == *proto
            || package
                .strip_prefix(proto.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
    })
}

/// The response of the built-in generator `builtin`, with the features and editions it declares.
fn encode_response(builtin: &Builtin, files: Vec<code_generator_response::File>) -> Vec<u8> {
    let support = builtin.support;
    let editions = support.features & SUPPORTS_EDITIONS != 0;
    Response {
        supported_features: Some(support.features),
        minimum_edition: editions.then_some(support.minimum_edition),
        maximum_edition: editions.then_some(support.maximum_edition),
        file: files,
        ..Response::default()
    }
    .encode_to_vec()
}

fn generate_trevrpc_rust(request: &[u8]) -> Result<Vec<u8>, String> {
    let mut response = Vec::new();
    protoc_gen_trevrpc_rust::run_plugin(request, &mut response)
        .map_err(|error| error.to_string())?;
    Ok(response)
}

/// Generates the `prost` messages of the requested files, a file per package, named as
/// `prost-build` names them in a build script.
fn generate_prost(request: &[u8]) -> Result<Vec<u8>, String> {
    let request = prost_types::compiler::CodeGeneratorRequest::decode(request)
        .map_err(|error| format!("failed to decode the request: {error}"))?;
    // prost-build panics on the files of editions, which every file going in would include.
    if let Some(file) = request
        .proto_file
        .iter()
        .find(|file| file.syntax() == "editions")
    {
        return Err(format!(
            "{}: is an editions file, which prost-build can't read",
            file.name()
        ));
    }
    let mut config = prost_build::Config::new();
    for (key, value) in options(request.parameter.as_deref()) {
        match key {
            "extern_path" => {
                let (proto, rust) = extern_path(value)?;
                config.extern_path(proto, rust);
            }
            _ => return Err(format!("unknown prost option {key:?}")),
        }
    }
    // Every file goes in, as in a build script: prost-build looks up the messages that fields
    // refer to among them, and generates nothing for the well-known types, which prost-types has.
    // Only the packages of the requested files come out.
    let wanted: HashSet<prost_build::Module> = request
        .proto_file
        .iter()
        .filter(|file| {
            request
                .file_to_generate
                .iter()
                .any(|name| name == file.name())
        })
        .map(|file| prost_build::Module::from_protobuf_package_name(file.package()))
        .collect();
    let requests = request
        .proto_file
        .into_iter()
        .map(|file| {
            (
                prost_build::Module::from_protobuf_package_name(file.package()),
                file,
            )
        })
        .collect();
    let mut modules = config
        .generate(requests)
        .map_err(|error| error.to_string())?;
    modules.retain(|module, _| wanted.contains(module));
    let mut files: Vec<code_generator_response::File> = modules
        .into_iter()
        .map(|(module, content)| code_generator_response::File {
            name: Some(module.to_file_name_or("_")),
            content: Some(content),
            ..code_generator_response::File::default()
        })
        .collect();
    files.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(encode_response(&PROST, files))
}

/// Generates the `buffa` messages of the requested files, a file per package.
fn generate_buffa(request: &[u8]) -> Result<Vec<u8>, String> {
    use buffa::Message as _;

    let request =
        buffa_descriptor::generated::compiler::CodeGeneratorRequest::decode_from_slice(request)
            .map_err(|error| format!("failed to decode the request: {error}"))?;
    let mut config = buffa_codegen::CodeGenConfig::default();
    config.file_per_package = true;
    for (key, value) in options(request.parameter.as_deref()) {
        match key {
            "extern_path" => config.extern_paths.push(extern_path(value)?),
            _ => return Err(format!("unknown buffa option {key:?}")),
        }
    }
    // Unlike prost-build, buffa-codegen generates the files of packages that an extern_path maps
    // to another crate, so they are left out.
    let file_to_generate: Vec<String> = request
        .proto_file
        .iter()
        .filter(|file| {
            file.name
                .as_ref()
                .is_some_and(|name| request.file_to_generate.contains(name))
                && !is_extern(
                    file.package.as_deref().unwrap_or_default(),
                    &config.extern_paths,
                )
        })
        .filter_map(|file| file.name.clone())
        .collect();
    let files = buffa_codegen::generate(&request.proto_file, &file_to_generate, &config)
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|file| code_generator_response::File {
            name: Some(file.name),
            content: Some(file.content),
            ..code_generator_response::File::default()
        })
        .collect();
    Ok(encode_response(&BUFFA, files))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn script(path: &Path, content: &str) {
        use std::os::unix::fs::PermissionsExt;

        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// A generator's `--version` gives its version; one from before it, which answers a request or
    /// fails, gives none.
    #[cfg(unix)]
    #[test]
    fn generators_are_asked_their_version() {
        let temp = tempfile::tempdir().unwrap();
        let asked = |body: &str| {
            let path = temp.path().join("protoc-gen-trevrpc-x");
            let _ = fs::remove_file(&path);
            script(&path, &format!("#!/bin/sh\n{body}\n"));
            asked_version("trevrpc-x", &Executable::at(path))
        };
        assert_eq!(
            asked("[ \"$1\" = --version ] && echo protoc-gen-trevrpc-x 1.2.3"),
            Version::parse("1.2.3").ok()
        );
        assert_eq!(asked("cat > /dev/null; printf '\\020\\001'"), None);
        assert_eq!(asked("exit 1"), None);
        assert_eq!(asked("echo protoc-gen-trevrpc-x 1.2.3; exit 1"), None);
    }

    /// A generator that doesn't print its version in time is killed, and its version is unknown.
    #[cfg(unix)]
    #[test]
    fn a_generator_that_stalls_has_no_version() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("protoc-gen-trevrpc-x");
        script(&path, "#!/bin/sh\nexec sleep 600\n");
        let started = std::time::Instant::now();
        assert_eq!(
            asked_version_within(
                "trevrpc-x",
                &Executable::at(path),
                Duration::from_millis(200)
            ),
            None
        );
        assert!(started.elapsed() < Duration::from_secs(60));
    }

    /// Without `--version`, an npm package's version is its `package.json`'s, and a Python
    /// package's its `.dist-info`'s in its virtual environment.
    #[cfg(unix)]
    #[test]
    fn package_metadata_gives_the_version_of_older_generators() {
        let temp = tempfile::tempdir().unwrap();
        let modules = temp.path().join("node_modules");
        let package = modules.join("@scope/protoc-gen-x");
        script(&package.join("bin/x.js"), "");
        fs::write(
            package.join("package.json"),
            r#"{"name":"@scope/protoc-gen-x","version":"1.2.3"}"#,
        )
        .unwrap();
        fs::create_dir_all(modules.join(".bin")).unwrap();
        std::os::unix::fs::symlink(
            "../@scope/protoc-gen-x/bin/x.js",
            modules.join(".bin/protoc-gen-x"),
        )
        .unwrap();
        let npm = Some(Install::Package(Package::Npm("@scope/protoc-gen-x")));
        let at = |path: PathBuf| Executable::at(path);
        assert_eq!(
            metadata_version(&at(modules.join(".bin/protoc-gen-x")), npm),
            Version::parse("1.2.3").ok()
        );
        // Another package's manifest doesn't count.
        assert_eq!(
            metadata_version(
                &at(modules.join(".bin/protoc-gen-x")),
                Some(Install::Package(Package::Npm("other")))
            ),
            None
        );

        let venv = temp.path().join(".venv");
        script(&venv.join("bin/protoc-gen-x"), "");
        fs::write(venv.join("pyvenv.cfg"), "").unwrap();
        fs::create_dir_all(venv.join("lib/python3.14/site-packages/protoc_gen_x-1.4.0.dist-info"))
            .unwrap();
        let python = Some(Install::Package(Package::Python("protoc-gen-x")));
        assert_eq!(
            metadata_version(&at(venv.join("bin/protoc-gen-x")), python),
            Version::parse("1.4.0").ok()
        );
        // Mix's escripts have none.
        assert_eq!(
            metadata_version(
                &at(venv.join("bin/protoc-gen-x")),
                Some(Install::Package(Package::Mix("protoc_gen_x")))
            ),
            None
        );
    }

    #[test]
    fn executables_describe_where_they_are() {
        let go = Executable {
            program: PathBuf::from("/bin/go"),
            args: vec![OsString::from("tool"), OsString::from("x")],
            dir: Some(PathBuf::from("/app")),
            response_file: false,
        };
        assert_eq!(go.describe(), "go tool in /app");
        let jar = Executable {
            program: PathBuf::from("/bin/java"),
            args: vec![OsString::from("-jar"), OsString::from("/cache/x.jar")],
            dir: None,
            response_file: false,
        };
        assert_eq!(jar.describe(), "/cache/x.jar");
        assert_eq!(Executable::at(PathBuf::from("/bin/x")).describe(), "/bin/x");
    }

    #[test]
    fn nameless_files_continue_the_file_before_them() {
        let file = |name: Option<&str>, content: &str| code_generator_response::File {
            name: name.map(str::to_owned),
            content: Some(content.to_owned()),
            ..code_generator_response::File::default()
        };
        let files =
            response_files("x", vec![file(Some("a.txt"), "one"), file(None, " two")]).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(
            files.first().map(|file| file.content.as_slice()),
            Some(&b"one two"[..])
        );
        assert!(response_files("x", vec![file(None, "orphan")]).is_err());
    }

    /// The Rust services' generator declares what its library does, and buffa's declaration is the
    /// range of libprotoc's editions: both are the editions up to 2024.
    #[test]
    fn the_rust_services_support_the_editions_buffa_does() {
        assert_eq!(TREVRPC_RUST.support, EDITIONS_TO_2024);
        assert_eq!(TREVRPC_RUST.support, BUFFA.support);
    }

    /// Only the Rust generators are built in: every other language's runs as its plugin.
    #[test]
    fn only_the_rust_generators_are_built_in() {
        for name in ["trevrpc-rust", "prost", "buffa"] {
            assert!(builtin(name).is_some(), "{name}");
        }
        for name in [
            "trevrpc-go",
            "trevrpc-js",
            "trevrpc-kotlin",
            "trevrpc-erlang",
        ] {
            assert!(builtin(name).is_none(), "{name}");
        }
    }

    #[test]
    fn extern_paths_cover_their_packages_and_those_nested_in_them() {
        let paths = [(".lib".to_owned(), "::lib".to_owned())];
        assert!(is_extern("lib", &paths));
        assert!(is_extern("lib.sub", &paths));
        assert!(!is_extern("library", &paths));
        assert!(!is_extern("app", &paths));
    }

    #[test]
    fn insertions_keep_their_point_and_take_the_chunks_after_them() {
        let file = |name: Option<&str>, point: Option<&str>, content: &str| {
            code_generator_response::File {
                name: name.map(str::to_owned),
                insertion_point: point.map(str::to_owned),
                content: Some(content.to_owned()),
                ..code_generator_response::File::default()
            }
        };
        let files = response_files(
            "x",
            vec![
                file(Some("a.py"), Some("imports"), "import os\n"),
                file(None, None, "import sys\n"),
            ],
        )
        .unwrap();
        assert_eq!(files.len(), 1);
        let first = files.first().unwrap();
        assert_eq!(first.insertion_point.as_deref(), Some("imports"));
        assert_eq!(first.content, b"import os\nimport sys\n");
    }
}
