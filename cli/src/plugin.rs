//! Runs generators, through the protoc plugin protocol: `protoc-gen-<name>` executables,
//! protoc's built-in generators, and the generators built into this binary.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use prost::Message;
use prost_types::compiler::code_generator_response;

use libprotoc::descriptor::EDITION_PROTO2;
use libprotoc::{EncodedFileSet, Imports, PROTO3_OPTIONAL, SUPPORTS_EDITIONS, Support};
use trevrpc_generators::{
    EDITION_2024, Response, elixir, erlang, gleam, go, js, kotlin, py, swift,
};

use crate::compile::Schema;
use crate::gotool;
use crate::output::{GeneratedFile, relative_path};
use crate::project;
use crate::scope::{self, Scope};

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
    /// Whether it ports half of its plugin, which writes the other half beside it (see
    /// `languages::Plugin::completes`): the binary run as `protoc-gen-<name>` isn't it, since that
    /// is the whole plugin's name.
    pub half: bool,
}

/// The services of Rust code, from `protoc-gen-trevrpc-rust`.
pub const TREVRPC_RUST: Builtin = Builtin {
    name: "trevrpc-rust",
    generate: generate_trevrpc_rust,
    support: NO_EDITIONS,
    half: false,
};
/// The services of Erlang code, from `protoc-gen-trevrpc-erlang`, which supports no edition. The
/// plugin writes gpb's message modules too, which this generator leaves to it.
pub const TREVRPC_ERLANG: Builtin = Builtin {
    name: "trevrpc-erlang",
    generate: erlang::generate,
    support: Support {
        features: erlang::FEATURES,
        ..NO_EDITIONS
    },
    half: true,
};
/// The services of Elixir code, from `protoc-gen-trevrpc-elixir`, which supports no edition. The
/// plugin writes gpb's message modules too, which this generator leaves to it.
pub const TREVRPC_ELIXIR: Builtin = Builtin {
    name: "trevrpc-elixir",
    generate: elixir::generate,
    support: Support {
        features: elixir::FEATURES,
        ..NO_EDITIONS
    },
    half: true,
};
/// The Gleam modules, shims and services of Gleam code, from `protoc-gen-trevrpc-gleam`, which
/// supports no edition. The plugin writes gpb's modules too, which this generator leaves to it.
pub const TREVRPC_GLEAM: Builtin = Builtin {
    name: "trevrpc-gleam",
    generate: gleam::generate,
    support: Support {
        features: gleam::FEATURES,
        ..NO_EDITIONS
    },
    half: true,
};
/// The services of Go code, which `protoc-gen-trevrpc-go` runs as WebAssembly, with the editions
/// it and protoc-gen-go declare.
pub const TREVRPC_GO: Builtin = Builtin {
    name: "trevrpc-go",
    generate: go::generate,
    support: Support {
        features: go::FEATURES,
        minimum_edition: go::MINIMUM_EDITION,
        maximum_edition: go::MAXIMUM_EDITION,
    },
    half: false,
};
/// The message codecs of JavaScript code, ported from `protoc-gen-trevrpc-js`, with the editions
/// protobuf-es supports.
pub const TREVRPC_JS: Builtin = Builtin {
    name: "trevrpc-js",
    generate: js::generate,
    support: Support {
        features: js::FEATURES,
        minimum_edition: js::MINIMUM_EDITION,
        maximum_edition: js::MAXIMUM_EDITION,
    },
    half: false,
};
/// The clients of Kotlin code, from `protoc-gen-trevrpc-kotlin`, which supports no edition.
pub const TREVRPC_KOTLIN: Builtin = Builtin {
    name: "trevrpc-kotlin",
    generate: kotlin::generate,
    support: Support {
        features: kotlin::FEATURES,
        ..NO_EDITIONS
    },
    half: false,
};
/// The clients of Python code, from `protoc-gen-trevrpc-py`, with the editions it and
/// protoc-gen-py declare.
pub const TREVRPC_PY: Builtin = Builtin {
    name: "trevrpc-py",
    generate: py::generate,
    support: Support {
        features: py::FEATURES,
        minimum_edition: py::MINIMUM_EDITION,
        maximum_edition: py::MAXIMUM_EDITION,
    },
    half: false,
};
/// The clients of Swift code, from `protoc-gen-trevrpc-swift`, with the editions it declares.
pub const TREVRPC_SWIFT: Builtin = Builtin {
    name: "trevrpc-swift",
    generate: generate_trevrpc_swift,
    support: Support {
        features: swift::FEATURES,
        minimum_edition: swift::MINIMUM_EDITION,
        maximum_edition: swift::MAXIMUM_EDITION,
    },
    half: false,
};
/// The `prost` messages of Rust code, from `prost-build`, which reads every file as proto2 or
/// proto3.
pub const PROST: Builtin = Builtin {
    name: "prost",
    generate: generate_prost,
    support: NO_EDITIONS,
    half: false,
};
/// The `buffa` messages of Rust code, from `buffa-codegen`, with the editions
/// `protoc-gen-buffa` declares.
pub const BUFFA: Builtin = Builtin {
    name: "buffa",
    generate: generate_buffa,
    support: EDITIONS_TO_2024,
    half: false,
};

const BUILTINS: [Builtin; 11] = [
    TREVRPC_ELIXIR,
    TREVRPC_ERLANG,
    TREVRPC_GLEAM,
    TREVRPC_GO,
    TREVRPC_JS,
    TREVRPC_KOTLIN,
    TREVRPC_PY,
    TREVRPC_RUST,
    TREVRPC_SWIFT,
    PROST,
    BUFFA,
];

/// The built-in generator named `name`.
pub fn builtin(name: &str) -> Option<&'static Builtin> {
    const { &BUILTINS }
        .iter()
        .find(|builtin| builtin.name == name)
}

/// The built-in generator the binary is when run as `protoc-gen-<name>`: any but a port of half a
/// plugin, whose name is the whole plugin's.
pub fn plugin_builtin(name: &str) -> Option<&'static Builtin> {
    builtin(name).filter(|builtin| !builtin.half)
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
    /// The generator's name, which `--plugin-path` and errors name it by.
    pub name: String,
    /// The `<executable>` of `protoc-gen-<executable>`, its name but for the half of a plugin.
    pub executable: String,
    pub runner: Runner,
    pub scope: Scope,
    /// How to install the generator, for the error when it can't be found.
    pub install: Option<&'static str>,
    /// The options, which the generator gets joined with commas.
    pub options: Vec<String>,
    pub out: PathBuf,
    /// The built-in generator whose output this half of a plugin completes, whose errors it shares
    /// (see `languages::Plugin::completes`).
    pub completes: Option<String>,
}

/// Finds the executables of generators: those `--plugin-path` names, then those the `go.mod` of
/// the output's module pins as tools, then those of the project, in `node_modules/.bin` and
/// `.venv/bin`, as npx and uv run find them, then those on `PATH`.
pub struct Locator {
    overrides: BTreeMap<String, PathBuf>,
    current: Option<PathBuf>,
    dirs: Vec<PathBuf>,
}

/// How to run a generator.
#[derive(Debug, PartialEq, Eq)]
pub struct Executable {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    /// The directory to run it in, or the current one.
    pub dir: Option<PathBuf>,
}

impl Executable {
    fn at(program: PathBuf) -> Self {
        Self {
            program,
            args: Vec::new(),
            dir: None,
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
        Self {
            overrides,
            current,
            dirs,
        }
    }

    /// How to run the generator `name`, `protoc-gen-<executable>`, for output into `out`. A tool
    /// that the `go.mod` of the module holding `out`, or else of the current directory, pins runs
    /// with `go tool` in the module's directory.
    pub fn plugin(
        &self,
        name: &str,
        executable: &str,
        out: &Path,
    ) -> Result<Option<Executable>, String> {
        let executable = format!("protoc-gen-{executable}");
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
            }));
        }
        Ok(self.find(name, &executable).map(Executable::at))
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
    fn search(&self, executable: &str) -> Option<PathBuf> {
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

/// Runs `invocation` on `schema` and returns the files it generated.
pub fn run(
    invocation: &Invocation,
    schema: &Schema,
    locator: &Locator,
) -> Result<Vec<GeneratedFile>, String> {
    let name = &invocation.name;
    let files = scope::select(schema, invocation.scope);
    let parameter = (!invocation.options.is_empty()).then(|| invocation.options.join(","));
    let request = || {
        schema
            .files
            .code_generator_request(&files, parameter.as_deref())
    };

    let response = match invocation.runner {
        Runner::Protoc => {
            // protoc's own generators read the files with every option, as protoc parsed them.
            let proto_file = schema
                .files
                .closure(&files, Imports::WithOptionImports)
                .into_iter()
                .map(|file| file.retained.clone())
                .collect();
            return run_protoc(invocation, &files, proto_file, parameter, locator);
        }
        Runner::Builtin(builtin) => {
            // Before it runs, so that a generator that can't read an edition never sees it.
            schema.files.check_support(name, builtin.support, &files)?;
            (builtin.generate)(&request()).map_err(|error| format!("{name}: {error}"))?
        }
        Runner::External => {
            // The half of a plugin declares what the port of its other half does: it isn't run on
            // files it would refuse, as a whole plugin can fail on them before protoc refuses them.
            if let Some(completed) = invocation.completes.as_deref().and_then(builtin) {
                schema
                    .files
                    .check_support(name, completed.support, &files)?;
            }
            let Some(executable) = locator.plugin(name, &invocation.executable, &invocation.out)?
            else {
                let install = invocation
                    .install
                    .map(|install| format!("; {install}"))
                    .unwrap_or_default();
                return Err(format!(
                    "protoc-gen-{} was not found{install}, or name it with --plugin-path \
                     {name}=PATH",
                    invocation.executable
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
    schema.files.check_support(name, support, &files)?;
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

/// Runs `executable`, writing `input` to its stdin, and returns its stdout. Its stderr is the
/// user's, where generators print their warnings.
fn run_process(executable: &Executable, input: Option<Vec<u8>>) -> Result<Vec<u8>, String> {
    let program = &executable.program;
    let mut command = Command::new(program);
    command.args(&executable.args);
    if let Some(dir) = &executable.dir {
        command.current_dir(dir);
    }
    let mut child = command
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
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
    Ok(output.stdout)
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
             https://github.com/protocolbuffers/protobuf/releases, or name it with \
             --plugin-path protoc=PATH"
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

/// Generates the Swift clients of the requested files. A `ProtoPathModuleMappings` file is read
/// relative to the current directory, which the plugin's process would run in.
fn generate_trevrpc_swift(request: &[u8]) -> Result<Vec<u8>, String> {
    swift::generate(request, &|path| fs::read(path).ok())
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

    /// `protoc-gen-trevrpc-erlang` is the whole plugin, which the built-in generator is half of.
    #[test]
    fn the_binary_is_no_half_of_a_plugin() {
        assert!(builtin("trevrpc-erlang").is_some());
        assert!(plugin_builtin("trevrpc-erlang").is_none());
        assert!(builtin("trevrpc-elixir").is_some());
        assert!(plugin_builtin("trevrpc-elixir").is_none());
        assert!(builtin("trevrpc-gleam").is_some());
        assert!(plugin_builtin("trevrpc-gleam").is_none());
        assert!(plugin_builtin("trevrpc-go").is_some());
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
