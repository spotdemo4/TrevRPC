//! A buf setup, which `trevrpc init` moves over: the modules of `buf.yaml` (or the directories of
//! `buf.work.yaml`) are the inputs and its `deps` the deps, and the plugins of `buf.gen.yaml` say
//! which languages to generate, where, and with which options.
//!
//! buf's files are read in versions v1beta1, v1 and v2, and only for those keys, and for the file
//! options of managed mode that `trevrpc` sets too (see [`crate::fileoptions`]); the others, such
//! as `lint`, managed mode's other options or a plugin's `strategy`, have no counterpart, or none
//! needed, as `trevrpc generate` picks the files each language needs as `include_imports` would.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use super::normalize;
use super::tree::Tree;
use crate::fileoptions;
use crate::scope::Scope;
use crate::settings::split_options;

/// What a buf setup holds.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Buf {
    /// The modules' directories, relative to the tree.
    pub inputs: Vec<PathBuf>,
    /// The deps of every module, in order, without repeats.
    pub deps: Vec<String>,
    /// The file the inputs and deps come from.
    pub config: Option<PathBuf>,
    /// The other `buf.work.yaml` and `buf.yaml` files as shallow as it, in other directories,
    /// which aren't read: one buf setup is.
    pub unread: Vec<PathBuf>,
    /// The plugins of the `buf.gen*.yaml` files, in order.
    pub plugins: Vec<Plugin>,
    /// Managed mode's `go_package_prefix`.
    pub go_package_prefix: Option<ManagedOption>,
    /// Managed mode's `java_package_prefix`, `com` unless it says otherwise.
    pub java_package_prefix: Option<ManagedOption>,
    /// Managed mode's `java_multiple_files`, `true` unless it says otherwise.
    pub java_multiple_files: Option<ManagedOption>,
    /// The `buf.gen.yaml` that enables managed mode, which sets file options `trevrpc` doesn't.
    pub managed: Option<PathBuf>,
}

/// The value managed mode gives a file option: that of every proto, and those of the protos under
/// paths.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ManagedOption {
    /// The `buf.gen.yaml` that sets it.
    pub file: PathBuf,
    /// The value of every proto, if any.
    pub value: Option<String>,
    /// The values of the protos under paths, from their roots, the last that matches winning;
    /// `None` for paths that managed mode leaves alone.
    pub paths: Vec<(PathBuf, Option<String>)>,
}

impl ManagedOption {
    /// The value of the proto at `path`, from its root.
    pub fn value_at(&self, path: &Path) -> Option<&str> {
        self.paths
            .iter()
            .rev()
            .find(|(under, _)| path.starts_with(under))
            .map_or(self.value.as_deref(), |(_, value)| value.as_deref())
    }

    /// The `go_package` that a `go_package_prefix` gives the proto at `path`, from its root, of
    /// `package` (see [`fileoptions::go_package`]).
    pub fn go_package(&self, path: &Path, package: Option<&str>) -> Option<String> {
        let prefix = self.value_at(path)?;
        let name: Vec<&str> = path
            .components()
            .map(|component| component.as_os_str().to_str())
            .collect::<Option<_>>()?;
        Some(fileoptions::go_package(prefix, &name.join("/"), package))
    }
}

/// A plugin of `buf.gen.yaml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plugin {
    /// The `<name>` of `protoc-gen-<name>`, or of protoc's built-in generator.
    pub name: String,
    /// The output directory, relative to the tree.
    pub out: PathBuf,
    pub options: Vec<String>,
    /// The executable that `local` or `path` names by its path, relative to the tree.
    pub path: Option<PathBuf>,
    /// The remote plugin, which `trevrpc` runs locally as `protoc-gen-<name>`.
    pub remote: Option<String>,
    /// The `buf.gen.yaml` it comes from.
    pub file: PathBuf,
    /// The files buf generated with it: the inputs, with `include_imports` every file they
    /// import, and with `include_wkt` too, the well-known types.
    pub scope: Scope,
}

/// `buf.yaml`.
#[derive(Deserialize)]
struct BufYaml {
    version: Option<String>,
    #[serde(default)]
    modules: Vec<Module>,
    #[serde(default)]
    deps: Vec<String>,
    build: Option<Build>,
}

/// A module of a v2 `buf.yaml`.
#[derive(Deserialize)]
struct Module {
    path: Option<String>,
}

/// `build` of a v1beta1 `buf.yaml`.
#[derive(Deserialize)]
struct Build {
    #[serde(default)]
    roots: Vec<String>,
}

/// `buf.work.yaml`.
#[derive(Deserialize)]
struct BufWork {
    #[serde(default)]
    directories: Vec<String>,
}

/// `buf.gen.yaml`.
#[derive(Deserialize)]
struct BufGen {
    #[serde(default)]
    plugins: Vec<GenPlugin>,
    #[serde(default)]
    inputs: Vec<GenInput>,
    managed: Option<Managed>,
}

/// `managed` of `buf.gen.yaml`, for the file options `trevrpc` sets too: v2 sets them in
/// `override` and leaves paths alone with `disable`, and v1 sets them in keys of their own, with
/// `except` for modules.
#[derive(Deserialize)]
struct Managed {
    #[serde(default)]
    enabled: bool,
    #[serde(rename = "override")]
    overrides: Option<Overrides>,
    #[serde(default)]
    disable: Vec<Rule>,
    go_package_prefix: Option<PrefixV1>,
    java_package_prefix: Option<PrefixV1>,
    java_multiple_files: Option<bool>,
}

/// v2's list of rules, or v1's table of other options, which sets none of those `trevrpc` does.
#[derive(Deserialize)]
#[serde(untagged)]
enum Overrides {
    V2(Vec<Rule>),
    V1(serde::de::IgnoredAny),
}

/// A rule of v2's `override` or `disable`.
#[derive(Deserialize)]
struct Rule {
    file_option: Option<String>,
    value: Option<Scalar>,
    path: Option<String>,
    module: Option<String>,
    /// For field options, such as `jstype`, which `trevrpc` sets none of.
    field_option: Option<String>,
    field: Option<String>,
}

/// The value of a rule: a string, or a boolean, such as `java_multiple_files`'.
#[derive(Deserialize)]
#[serde(untagged)]
enum Scalar {
    Bool(bool),
    Text(String),
}

/// v1's `go_package_prefix` and `java_package_prefix`: a table with the prefix in `default`, or
/// for `java_package_prefix`, the prefix itself.
#[derive(Deserialize)]
#[serde(untagged)]
enum PrefixV1 {
    Prefix(String),
    Table { default: Option<String> },
}

impl PrefixV1 {
    fn into_value(self) -> Option<String> {
        match self {
            Self::Prefix(prefix) => Some(prefix),
            Self::Table { default } => default,
        }
    }
}

/// A plugin of `buf.gen.yaml`: v2 names it with `local`, `remote` or `protoc_builtin`, v1 with
/// `plugin` (or `name`, before it), which is remote when it has a `/`, and `path`.
#[derive(Deserialize)]
struct GenPlugin {
    local: Option<OneOrMany>,
    remote: Option<String>,
    protoc_builtin: Option<String>,
    plugin: Option<String>,
    name: Option<String>,
    path: Option<OneOrMany>,
    out: Option<String>,
    opt: Option<OneOrMany>,
    #[serde(default)]
    include_imports: bool,
    #[serde(default)]
    include_wkt: bool,
}

/// An input of a v2 `buf.gen.yaml`; only directories are taken.
#[derive(Deserialize)]
struct GenInput {
    directory: Option<String>,
}

/// A string, or a list of them.
#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

impl OneOrMany {
    fn into_vec(self) -> Vec<String> {
        match self {
            Self::One(one) => vec![one],
            Self::Many(many) => many,
        }
    }
}

/// The buf setup of `tree`: its `buf.work.yaml` or `buf.yaml`, at its root or else the
/// shallowest, and the `buf.gen*.yaml` files at its root, or else beside that file.
pub fn read(tree: &Tree) -> Result<Buf, String> {
    let mut buf = Buf::default();
    let config = tree
        .named("buf.work.yaml")
        .chain(tree.named("buf.yaml"))
        .min_by_key(|file| {
            (
                file.components().count(),
                file.file_name().is_some_and(|name| name != "buf.work.yaml"),
                file.to_path_buf(),
            )
        })
        .map(Path::to_path_buf);
    if let Some(config) = &config {
        read_config(tree, config, &mut buf)?;
    }

    let gen_dir = |dir: &Path| -> Vec<PathBuf> {
        tree.files
            .iter()
            .filter(|file| file.parent() == Some(dir))
            .filter(|file| {
                let yaml = file.extension().is_some_and(|ext| {
                    ext.eq_ignore_ascii_case("yaml") || ext.eq_ignore_ascii_case("yml")
                });
                let gen_file = file
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("buf.gen"));
                yaml && gen_file
            })
            .cloned()
            .collect()
    };
    let mut gen_files = gen_dir(Path::new(""));
    if gen_files.is_empty()
        && let Some(dir) = config.as_deref().and_then(Path::parent)
    {
        gen_files = gen_dir(dir);
    }
    for file in gen_files {
        let generate: BufGen = parse(tree, &file)?;
        let dir = file.parent().unwrap_or_else(|| Path::new(""));
        for (index, plugin) in generate.plugins.into_iter().enumerate() {
            let plugin = gen_plugin(plugin, dir, &file)
                .map_err(|error| format!("{}: plugins[{index}]: {error}", file.display()))?;
            buf.plugins.push(plugin);
        }
        if let Some(managed) = generate.managed.filter(|managed| managed.enabled) {
            read_managed(managed, &file, &mut buf);
        }
        if buf.config.is_none() {
            for input in generate.inputs {
                if let Some(directory) = input.directory {
                    buf.inputs.push(normalize(&dir.join(directory)));
                }
            }
        }
    }
    let mut seen = Vec::new();
    buf.inputs.retain(|input| {
        let new = !seen.contains(input);
        if new {
            seen.push(input.clone());
        }
        new
    });
    Ok(buf)
}

/// The file options of managed mode that `trevrpc` sets too. Rules for modules apply to deps,
/// whose files declare their packages when their code ships, and are passed over.
fn read_managed(managed: Managed, file: &Path, buf: &mut Buf) {
    let mut rules = match managed.overrides {
        Some(Overrides::V2(rules)) => rules,
        _ => Vec::new(),
    };
    let for_files =
        |rule: &Rule| rule.module.is_none() && rule.field_option.is_none() && rule.field.is_none();
    rules.retain(for_files);
    let disable: Vec<Rule> = managed.disable.into_iter().filter(for_files).collect();
    let option = |key: &str, disabled_by: &[&str], value: Option<String>| {
        managed_option(file, &rules, &disable, key, disabled_by, value)
    };
    buf.go_package_prefix = option(
        "go_package_prefix",
        &["go_package", "go_package_prefix"],
        managed.go_package_prefix.and_then(PrefixV1::into_value),
    );
    buf.java_package_prefix = option(
        "java_package_prefix",
        &["java_package", "java_package_prefix"],
        Some(
            managed
                .java_package_prefix
                .and_then(PrefixV1::into_value)
                .unwrap_or_else(|| "com".to_owned()),
        ),
    );
    buf.java_multiple_files = option(
        "java_multiple_files",
        &["java_multiple_files"],
        Some(managed.java_multiple_files.unwrap_or(true).to_string()),
    );
    buf.managed = Some(file.to_path_buf());
}

/// The value managed mode gives the file option `key`: `value`, then the `override` rules that set
/// `key`, then the `disable` rules for any of `disabled_by` or for every option, which leave paths
/// alone whatever the rules say. `None` when no proto gets one.
fn managed_option(
    file: &Path,
    rules: &[Rule],
    disable: &[Rule],
    key: &str,
    disabled_by: &[&str],
    value: Option<String>,
) -> Option<ManagedOption> {
    let mut option = ManagedOption {
        file: file.to_path_buf(),
        value,
        paths: Vec::new(),
    };
    for rule in rules
        .iter()
        .filter(|rule| rule.file_option.as_deref() == Some(key))
    {
        let value = match &rule.value {
            Some(Scalar::Bool(value)) => Some(value.to_string()),
            Some(Scalar::Text(text)) => Some(text.clone()),
            None => None,
        };
        match &rule.path {
            Some(path) => option.paths.push((normalize(Path::new(path)), value)),
            None => option.value = value,
        }
    }
    for rule in disable.iter().filter(|rule| {
        rule.file_option
            .as_deref()
            .is_none_or(|option| disabled_by.contains(&option))
    }) {
        match &rule.path {
            Some(path) => option.paths.push((normalize(Path::new(path)), None)),
            None => option.value = None,
        }
    }
    (option.value.is_some() || option.paths.iter().any(|(_, value)| value.is_some()))
        .then_some(option)
}

/// The inputs and deps of `config`, a `buf.work.yaml` or a `buf.yaml`.
fn read_config(tree: &Tree, config: &Path, buf: &mut Buf) -> Result<(), String> {
    let dir = config.parent().unwrap_or_else(|| Path::new(""));
    let depth = config.components().count();
    buf.unread = tree
        .named("buf.work.yaml")
        .chain(tree.named("buf.yaml"))
        .filter(|file| file.components().count() == depth && file.parent() != Some(dir))
        .map(Path::to_path_buf)
        .collect();
    buf.unread.sort();
    if config.ends_with("buf.work.yaml") {
        let work: BufWork = parse(tree, config)?;
        for directory in work.directories {
            let module_dir = normalize(&dir.join(directory));
            let module_config = module_dir.join("buf.yaml");
            if tree.contains(&module_config) {
                let module: BufYaml = parse(tree, &module_config)?;
                push_deps(&mut buf.deps, module.deps);
            }
            buf.inputs.push(module_dir);
        }
    } else {
        let module: BufYaml = parse(tree, config)?;
        let paths: Vec<String> = match module.version.as_deref() {
            Some("v2") => module
                .modules
                .into_iter()
                .map(|module| module.path.unwrap_or_else(|| ".".to_owned()))
                .collect(),
            _ => module.build.map(|build| build.roots).unwrap_or_default(),
        };
        if paths.is_empty() {
            buf.inputs.push(normalize(dir));
        }
        for path in paths {
            buf.inputs.push(normalize(&dir.join(path)));
        }
        push_deps(&mut buf.deps, module.deps);
    }
    buf.config = Some(config.to_path_buf());
    Ok(())
}

fn parse<T: for<'de> Deserialize<'de>>(tree: &Tree, file: &Path) -> Result<T, String> {
    let source = tree
        .read(file)
        .ok_or_else(|| format!("{}: not readable as UTF-8", file.display()))?;
    serde_saphyr::from_str(&source).map_err(|error| format!("{}: {error}", file.display()))
}

fn push_deps(deps: &mut Vec<String>, more: Vec<String>) {
    for dep in more {
        if !deps.contains(&dep) {
            deps.push(dep);
        }
    }
}

/// A plugin of a `buf.gen.yaml` in `dir`.
fn gen_plugin(plugin: GenPlugin, dir: &Path, file: &Path) -> Result<Plugin, String> {
    let out = plugin.out.ok_or("no out")?;
    let options = split_options(
        plugin
            .opt
            .map(OneOrMany::into_vec)
            .unwrap_or_default()
            .iter()
            .map(String::as_str),
    );
    let (name, path, remote) = if let Some(local) = plugin.local.or(plugin.path) {
        let (name, path) = local_name(&local.into_vec(), dir)?;
        (name, path, None)
    } else if let Some(builtin) = plugin.protoc_builtin {
        (builtin, None, None)
    } else if let Some(remote) = plugin.remote {
        (remote_name(&remote), None, Some(remote))
    } else if let Some(plugin) = plugin.plugin.or(plugin.name) {
        if plugin.contains('/') {
            (remote_name(&plugin), None, Some(plugin))
        } else {
            let name = plugin
                .strip_prefix("protoc-gen-")
                .unwrap_or(&plugin)
                .to_owned();
            (name, None, None)
        }
    } else {
        return Err("no local, remote or protoc_builtin plugin".to_owned());
    };
    let scope = match (plugin.include_imports, plugin.include_wkt) {
        (false, _) => Scope::Own,
        (true, false) => Scope::Imports,
        (true, true) => Scope::All,
    };
    Ok(Plugin {
        name,
        out: normalize(&dir.join(out)),
        options,
        path,
        remote,
        file: file.to_path_buf(),
        scope,
    })
}

/// The generator that a local plugin runs, and its path when it is named by one. A command, such
/// as `[go, run, google.golang.org/protobuf/cmd/protoc-gen-go]`, names it by its last argument
/// that is a `protoc-gen-*`, and has no path: `trevrpc` finds the generator itself.
fn local_name(command: &[String], dir: &Path) -> Result<(String, Option<PathBuf>), String> {
    let base = |arg: &str| {
        let base = arg.rsplit(['/', '\\']).next().unwrap_or(arg);
        base.strip_suffix(".exe").unwrap_or(base).to_owned()
    };
    match command {
        [] => Err("empty local".to_owned()),
        [only] => {
            let name = base(only);
            let path = only
                .contains(['/', '\\'])
                .then(|| normalize(&dir.join(only)));
            let name = name.strip_prefix("protoc-gen-").unwrap_or(&name).to_owned();
            Ok((name, path))
        }
        [first, ..] => {
            let name = command
                .iter()
                .rev()
                .map(|arg| base(arg))
                .find(|name| name.starts_with("protoc-gen-"))
                .unwrap_or_else(|| base(first));
            let name = name.strip_prefix("protoc-gen-").unwrap_or(&name).to_owned();
            Ok((name, None))
        }
    }
}

/// The generator a remote plugin, `<registry>/<owner>/<name>[:<version>]`, is, by the name its
/// local executable has: `<name>`, as for `protocolbuffers/go` and `bufbuild/es`, but for the
/// owners whose executables carry their names: `grpc/go` is `protoc-gen-go-grpc`, another
/// `grpc/<name>` `protoc-gen-grpc-<name>`, and `connectrpc/<name>` `protoc-gen-connect-<name>`.
fn remote_name(remote: &str) -> String {
    let without_version = remote.split(':').next().unwrap_or(remote);
    let mut parts = without_version.rsplit('/');
    let name = parts.next().unwrap_or(without_version);
    let name = name.strip_prefix("protoc-gen-").unwrap_or(name);
    match (parts.next(), name) {
        (Some("grpc"), "go") => "go-grpc".to_owned(),
        (Some("grpc"), name) => format!("grpc-{name}"),
        (Some("connectrpc"), name) => format!("connect-{name}"),
        (_, name) => name.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    /// A plugin's name, out, options, path and remote.
    type Seen<'a> = (
        &'a str,
        &'a str,
        Vec<&'a str>,
        Option<&'a Path>,
        Option<&'a str>,
    );

    fn tree_with(files: &[(&str, &str)]) -> (tempfile::TempDir, Tree) {
        let temp = tempfile::tempdir().unwrap();
        for (file, source) in files {
            let path = temp.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, source).unwrap();
        }
        let names: Vec<&str> = files.iter().map(|(file, _)| *file).collect();
        let tree = Tree::of(temp.path(), &names);
        (temp, tree)
    }

    #[test]
    fn a_v2_setup_gives_modules_deps_and_plugins() {
        let (_temp, tree) = tree_with(&[
            (
                "buf.yaml",
                "version: v2\nmodules:\n  - path: proto\n  - path: ./api/\n    name: x\n\
                 deps:\n  - buf.build/googleapis/googleapis\nlint:\n  use: [STANDARD]\n",
            ),
            (
                "buf.gen.yaml",
                "version: v2\nmanaged:\n  enabled: true\nplugins:\n\
                 \x20 - local: protoc-gen-go\n    out: gen\n    opt: paths=source_relative\n\
                 \x20 - local: [go, run, google.golang.org/protobuf/cmd/protoc-gen-trevrpc-go]\n\
                 \x20   out: gen\n    opt: [paths=source_relative, service_prefix=Api]\n\
                 \x20 - remote: buf.build/bufbuild/es:v2.2.0\n    out: web/src/gen\n\
                 \x20   include_imports: true\n\
                 \x20 - local: ./bin/protoc-gen-trevrpc-js\n    out: web/src/gen\n\
                 \x20 - protoc_builtin: java\n    out: java\n",
            ),
        ]);
        let buf = read(&tree).unwrap();
        assert_eq!(buf.inputs, [PathBuf::from("proto"), PathBuf::from("api")]);
        assert_eq!(buf.deps, ["buf.build/googleapis/googleapis"]);
        assert_eq!(buf.config, Some(PathBuf::from("buf.yaml")));
        let plugins: Vec<Seen<'_>> = buf
            .plugins
            .iter()
            .map(|plugin| {
                (
                    plugin.name.as_str(),
                    plugin.out.to_str().unwrap(),
                    plugin.options.iter().map(String::as_str).collect(),
                    plugin.path.as_deref(),
                    plugin.remote.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            plugins,
            [
                ("go", "gen", vec!["paths=source_relative"], None, None),
                (
                    "trevrpc-go",
                    "gen",
                    vec!["paths=source_relative", "service_prefix=Api"],
                    None,
                    None
                ),
                (
                    "es",
                    "web/src/gen",
                    vec![],
                    None,
                    Some("buf.build/bufbuild/es:v2.2.0")
                ),
                (
                    "trevrpc-js",
                    "web/src/gen",
                    vec![],
                    Some(Path::new("bin/protoc-gen-trevrpc-js")),
                    None
                ),
                ("java", "java", vec![], None, None),
            ]
        );
    }

    #[test]
    fn a_v1_workspace_gives_its_directories_and_their_deps() {
        let (_temp, tree) = tree_with(&[
            (
                "schemas/buf.work.yaml",
                "version: v1\ndirectories:\n  - proto\n  - vendor\n",
            ),
            (
                "schemas/proto/buf.yaml",
                "version: v1\ndeps:\n  - buf.build/a/b\n",
            ),
            (
                "schemas/vendor/buf.yaml",
                "version: v1\ndeps: [buf.build/a/b, buf.build/c/d]\n",
            ),
            (
                "schemas/buf.gen.yaml",
                "version: v1\nplugins:\n  - plugin: buf.build/protocolbuffers/go\n    out: ../gen\n\
                 \x20 - name: trevrpc-go\n    out: ../gen\n    path: ../bin/protoc-gen-trevrpc-go\n",
            ),
        ]);
        let buf = read(&tree).unwrap();
        assert_eq!(
            buf.inputs,
            [
                PathBuf::from("schemas/proto"),
                PathBuf::from("schemas/vendor")
            ]
        );
        assert_eq!(buf.deps, ["buf.build/a/b", "buf.build/c/d"]);
        let names: Vec<(&str, &Path, Option<&Path>)> = buf
            .plugins
            .iter()
            .map(|plugin| {
                (
                    plugin.name.as_str(),
                    plugin.out.as_path(),
                    plugin.path.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            names,
            [
                ("go", Path::new("gen"), None),
                (
                    "trevrpc-go",
                    Path::new("gen"),
                    Some(Path::new("bin/protoc-gen-trevrpc-go"))
                )
            ]
        );
    }

    #[test]
    fn one_setup_is_read_and_the_others_as_shallow_are_named() {
        let (_temp, tree) = tree_with(&[
            (
                "b/buf.yaml",
                "version: v2\nmodules:\n  - path: proto\n  - path: x\n  - path: proto\n",
            ),
            ("a/buf.yaml", "version: v1\n"),
            ("c/buf.work.yaml", "version: v1\ndirectories: [x]\n"),
            ("deeper/d/buf.yaml", "version: v1\n"),
        ]);
        let buf = read(&tree).unwrap();
        assert_eq!(buf.config, Some(PathBuf::from("c/buf.work.yaml")));
        assert_eq!(
            buf.unread,
            [PathBuf::from("a/buf.yaml"), PathBuf::from("b/buf.yaml")]
        );
        let (_temp, tree) = tree_with(&[(
            "buf.yaml",
            "version: v2\nmodules:\n  - path: proto\n  - path: x\n  - path: ./proto\n",
        )]);
        assert_eq!(
            read(&tree).unwrap().inputs,
            [PathBuf::from("proto"), PathBuf::from("x")]
        );
    }

    #[test]
    fn a_v1_module_is_its_directory_and_v2_generate_inputs_count_without_one() {
        let (_temp, tree) = tree_with(&[("proto/buf.yaml", "version: v1\n")]);
        assert_eq!(read(&tree).unwrap().inputs, [PathBuf::from("proto")]);
        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v2\nplugins: []\ninputs:\n  - directory: schemas\n  - git_repo: x\n",
        )]);
        assert_eq!(read(&tree).unwrap().inputs, [PathBuf::from("schemas")]);
    }

    #[test]
    fn remote_plugins_are_named_as_their_executables() {
        assert_eq!(remote_name("buf.build/protocolbuffers/go:v1.36.0"), "go");
        assert_eq!(remote_name("buf.build/bufbuild/es"), "es");
        assert_eq!(remote_name("buf.build/grpc/go:v1.5.1"), "go-grpc");
        assert_eq!(remote_name("buf.build/grpc/java"), "grpc-java");
        assert_eq!(remote_name("buf.build/connectrpc/go"), "connect-go");
        assert_eq!(
            remote_name("buf.build/community/neoeinstein-prost"),
            "neoeinstein-prost"
        );
    }

    #[test]
    fn managed_mode_gives_go_packages_by_directory() {
        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: example.com/app/gen
    - file_option: go_package_prefix
      path: legacy
      value: example.com/legacy
    - file_option: java_package_prefix
      value: net.example
    - file_option: java_multiple_files
      path: single
      value: false
  disable:
    - file_option: go_package_prefix
      module: buf.build/trevrpc/trevrpc
    - path: vendored
    - field_option: jstype
plugins: []
",
        )]);
        let buf = read(&tree).unwrap();
        let prefix = buf.go_package_prefix.unwrap();
        let go_package = |path: &str| prefix.go_package(Path::new(path), Some("acme.v1"));
        assert_eq!(
            go_package("acme/v1/a.proto").as_deref(),
            Some("example.com/app/gen/acme/v1;acmev1")
        );
        assert_eq!(
            go_package("a.proto").as_deref(),
            Some("example.com/app/gen;acmev1")
        );
        assert_eq!(
            go_package("legacy/x/b.proto").as_deref(),
            Some("example.com/legacy/legacy/x;acmev1")
        );
        assert_eq!(go_package("vendored/c.proto"), None);
        let java = buf.java_package_prefix.unwrap();
        assert_eq!(java.value.as_deref(), Some("net.example"));
        assert_eq!(java.value_at(Path::new("vendored/c.proto")), None);
        let multiple = buf.java_multiple_files.unwrap();
        assert_eq!(multiple.value.as_deref(), Some("true"));
        assert_eq!(
            multiple.value_at(Path::new("single/s.proto")),
            Some("false")
        );

        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v1
managed:
  enabled: true
  go_package_prefix:
    default: example.com/v1/gen
    except: [buf.build/googleapis/googleapis]
  java_package_prefix: org
  java_multiple_files: false
  override:
    JAVA_PACKAGE:
      acme/v1/a.proto: com.acme
plugins: []
",
        )]);
        let buf = read(&tree).unwrap();
        assert_eq!(
            buf.go_package_prefix
                .unwrap()
                .go_package(Path::new("acme/v1/a.proto"), None)
                .as_deref(),
            Some("example.com/v1/gen/acme/v1")
        );
        assert_eq!(
            buf.java_package_prefix.unwrap().value.as_deref(),
            Some("org")
        );
        assert_eq!(
            buf.java_multiple_files.unwrap().value.as_deref(),
            Some("false")
        );

        // Managed mode's Java defaults, which disable rules turn off.
        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v2\nmanaged:\n  enabled: true\n  disable:\n    - file_option: java_package\nplugins: []\n",
        )]);
        let buf = read(&tree).unwrap();
        assert_eq!(buf.go_package_prefix, None);
        assert_eq!(buf.java_package_prefix, None);
        assert_eq!(
            buf.java_multiple_files.unwrap().value.as_deref(),
            Some("true")
        );

        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v2\nmanaged:\n  enabled: false\n  override:\n    - file_option: go_package_prefix\n      value: x\nplugins: []\n",
        )]);
        let buf = read(&tree).unwrap();
        assert_eq!(buf.go_package_prefix, None);
        assert_eq!(buf.managed, None);
    }

    #[test]
    fn malformed_files_are_errors_naming_them() {
        let (_temp, tree) = tree_with(&[("buf.yaml", "version: [v2\n")]);
        assert!(read(&tree).unwrap_err().starts_with("buf.yaml: "));
        let (_temp, tree) = tree_with(&[("buf.gen.yaml", "plugins:\n  - local: x\n")]);
        assert_eq!(read(&tree).unwrap_err(), "buf.gen.yaml: plugins[0]: no out");
    }
}
