//! A buf setup, which `trevrpc init` moves over: the modules of `buf.yaml` (or the directories of
//! `buf.work.yaml`) are the inputs and its `deps` the deps, and the plugins of `buf.gen.yaml` say
//! which languages to generate, where, and with which options.
//!
//! buf's files are read in versions v1beta1, v1 and v2, and only for those keys; the others, such
//! as `lint`, `managed` or a plugin's `strategy`, have no counterpart, or none needed, as
//! `trevrpc generate` picks the files each language needs as `include_imports` would.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use super::normalize;
use super::tree::Tree;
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
    /// The Go import paths that managed mode gives the protos without a `go_package`.
    pub go_package_prefix: Option<GoPackagePrefix>,
    /// The `buf.gen.yaml` that enables managed mode, which sets file options `trevrpc` doesn't.
    pub managed: Option<PathBuf>,
}

/// Managed mode's `go_package_prefix`: a proto without a `go_package` gets the prefix and its
/// directory as its import path, as `<prefix>/<directory>`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct GoPackagePrefix {
    /// The `buf.gen.yaml` that sets it.
    pub file: PathBuf,
    /// The prefix of every proto, if any.
    pub prefix: Option<String>,
    /// The prefixes of the protos under paths, from their roots, the last that matches winning;
    /// `None` for paths that managed mode leaves alone.
    pub paths: Vec<(PathBuf, Option<String>)>,
}

impl GoPackagePrefix {
    /// The `go_package` managed mode gives the proto at `path`, from its root, of `package`: its
    /// import path, and with a package, the Go package's name after a `;`, as buf names it: the
    /// package's last part, or its last two, joined, when the last is a version, such as `v1`.
    pub fn go_package(&self, path: &Path, package: Option<&str>) -> Option<String> {
        let import_path = self.import_path(path)?;
        let parts: Vec<&str> = package.unwrap_or_default().split('.').collect();
        let name = match parts.as_slice() {
            [.., parent, last] if is_version(last) => format!("{parent}{last}"),
            [.., last] if !last.is_empty() => (*last).to_owned(),
            _ => return Some(import_path),
        };
        Some(format!("{import_path};{name}"))
    }

    /// The import path managed mode gives the proto at `path`, from its root.
    pub fn import_path(&self, path: &Path) -> Option<String> {
        let prefix = self
            .paths
            .iter()
            .rev()
            .find(|(under, _)| path.starts_with(under))
            .map_or(self.prefix.as_deref(), |(_, prefix)| prefix.as_deref())?;
        let dir = path.parent().unwrap_or_else(|| Path::new(""));
        let dir: Vec<&str> = dir
            .components()
            .map(|component| component.as_os_str().to_str())
            .collect::<Option<_>>()?;
        Some(if dir.is_empty() {
            prefix.to_owned()
        } else {
            format!("{prefix}/{}", dir.join("/"))
        })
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

/// `managed` of `buf.gen.yaml`, for its `go_package_prefix`: v2 sets it in `override` and leaves
/// paths alone with `disable`, and v1 sets it in `go_package_prefix`, with `except` for modules.
#[derive(Deserialize)]
struct Managed {
    #[serde(default)]
    enabled: bool,
    #[serde(rename = "override")]
    overrides: Option<Overrides>,
    #[serde(default)]
    disable: Vec<Rule>,
    go_package_prefix: Option<GoPackagePrefixV1>,
}

/// v2's list of rules, or v1's table of other options, which has no `go_package_prefix`.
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
    value: Option<String>,
    path: Option<String>,
    module: Option<String>,
}

/// v1's `go_package_prefix`.
#[derive(Deserialize)]
struct GoPackagePrefixV1 {
    default: Option<String>,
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
            buf.go_package_prefix = go_package_prefix(managed, &file);
            buf.managed = Some(file.clone());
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

/// Whether a package's part is a version, as buf's lint has them: `v1`, `v1beta1`, `v2alpha`,
/// `v1test`.
fn is_version(part: &str) -> bool {
    let Some(rest) = part.strip_prefix('v') else {
        return false;
    };
    let digits = rest
        .len()
        .saturating_sub(rest.trim_start_matches(|c: char| c.is_ascii_digit()).len());
    let (major, stability) = rest.split_at(digits);
    if major.is_empty() || major.starts_with('0') {
        return false;
    }
    let stability = stability.trim_end_matches(|c: char| c.is_ascii_digit());
    matches!(
        stability,
        "" | "alpha" | "beta" | "test" | "p1alpha" | "p1beta"
    )
}

/// The `go_package_prefix` of managed mode, if it sets one. Rules for modules apply to deps, and
/// are passed over: only the inputs are generated.
fn go_package_prefix(managed: Managed, file: &Path) -> Option<GoPackagePrefix> {
    let mut prefix = GoPackagePrefix {
        file: file.to_path_buf(),
        prefix: managed.go_package_prefix.and_then(|v1| v1.default),
        paths: Vec::new(),
    };
    let applies = |rule: &Rule| {
        rule.module.is_none()
            && rule
                .file_option
                .as_deref()
                .is_none_or(|option| option == "go_package_prefix")
    };
    let rules = match managed.overrides {
        Some(Overrides::V2(rules)) => rules,
        _ => Vec::new(),
    };
    for rule in rules
        .into_iter()
        .filter(|rule| applies(rule) && rule.file_option.is_some())
    {
        match rule.path {
            Some(path) => prefix.paths.push((normalize(Path::new(&path)), rule.value)),
            None => prefix.prefix = rule.value,
        }
    }
    // Disabled paths are left alone whatever the rules say, so they go last.
    for rule in managed.disable.into_iter().filter(applies) {
        match rule.path {
            Some(path) => prefix.paths.push((normalize(Path::new(&path)), None)),
            None => prefix.prefix = None,
        }
    }
    (prefix.prefix.is_some() || prefix.paths.iter().any(|(_, value)| value.is_some()))
        .then_some(prefix)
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
    Ok(Plugin {
        name,
        out: normalize(&dir.join(out)),
        options,
        path,
        remote,
        file: file.to_path_buf(),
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
      value: com.example
  disable:
    - file_option: go_package_prefix
      module: buf.build/trevrpc/trevrpc
    - path: vendored
plugins: []
",
        )]);
        let prefix = read(&tree).unwrap().go_package_prefix.unwrap();
        let import_path = |path: &str| prefix.import_path(Path::new(path));
        assert_eq!(
            import_path("acme/v1/a.proto").as_deref(),
            Some("example.com/app/gen/acme/v1")
        );
        assert_eq!(
            import_path("a.proto").as_deref(),
            Some("example.com/app/gen")
        );
        assert_eq!(
            import_path("legacy/x/b.proto").as_deref(),
            Some("example.com/legacy/legacy/x")
        );
        assert_eq!(import_path("vendored/c.proto"), None);
        let go_package = |package: Option<&str>| prefix.go_package(Path::new("a/b.proto"), package);
        let path = "example.com/app/gen/a";
        assert_eq!(go_package(Some("auth.v1")), Some(format!("{path};authv1")));
        assert_eq!(
            go_package(Some("acme.auth.v2beta1")),
            Some(format!("{path};authv2beta1"))
        );
        assert_eq!(go_package(Some("acme.auth")), Some(format!("{path};auth")));
        assert_eq!(go_package(Some("v1")), Some(format!("{path};v1")));
        assert_eq!(go_package(None), Some(path.to_owned()));
        assert!(!is_version("v01") && !is_version("version") && !is_version("v"));

        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v1
managed:
  enabled: true
  go_package_prefix:
    default: example.com/v1/gen
    except: [buf.build/googleapis/googleapis]
  override:
    JAVA_PACKAGE:
      acme/v1/a.proto: com.acme
plugins: []
",
        )]);
        let prefix = read(&tree).unwrap().go_package_prefix.unwrap();
        assert_eq!(
            prefix.import_path(Path::new("acme/v1/a.proto")).as_deref(),
            Some("example.com/v1/gen/acme/v1")
        );

        let (_temp, tree) = tree_with(&[(
            "buf.gen.yaml",
            "version: v2\nmanaged:\n  enabled: false\n  override:\n    - file_option: go_package_prefix\n      value: x\nplugins: []\n",
        )]);
        assert_eq!(read(&tree).unwrap().go_package_prefix, None);
    }

    #[test]
    fn malformed_files_are_errors_naming_them() {
        let (_temp, tree) = tree_with(&[("buf.yaml", "version: [v2\n")]);
        assert!(read(&tree).unwrap_err().starts_with("buf.yaml: "));
        let (_temp, tree) = tree_with(&[("buf.gen.yaml", "plugins:\n  - local: x\n")]);
        assert_eq!(read(&tree).unwrap_err(), "buf.gen.yaml: plugins[0]: no out");
    }
}
