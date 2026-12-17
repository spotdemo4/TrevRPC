//! Installs the generators that aren't found, or whose version isn't the one `trevrpc.toml` pins,
//! with their language's package manager, for one that runs as a JAR, by downloading it from Maven
//! Central, for a Swift package's, by building it with `SwiftPM`, or for a crate's, with `cargo
//! install`: `trevrpc generate` offers to on a terminal, and `--install` does without asking.
//! Generators that none of these installs keep their hint. `TrevRPC`'s generators are installed at
//! the pinned version; the others, and `TrevRPC`'s without a pin, as each package manager chooses.

use std::collections::HashSet;
use std::fmt;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::cargo::{self, Crate};
use crate::gleamtool;
use crate::gotool;
use crate::jar::{self, Jar};
use crate::plugin::{Invocation, Locator, Runner};
use crate::process;
use crate::project;
use crate::swiftpm;
use crate::version::Version;

/// A generator's package, which its language's package manager installs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Package {
    /// The import path of a Go command.
    Go(&'static str),
    /// An npm package.
    Npm(&'static str),
    /// A Python package on pypi.org.
    Python(&'static str),
    /// A Hex package whose `mix.exs` builds an escript, which `mix escript.install` installs.
    Mix(&'static str),
    /// A module of a Hex package, which a Gleam project depends on and runs with `gleam run -m`.
    Gleam(gleamtool::Tool),
}

impl Package {
    /// How to install it at `version`, or as its package manager chooses, by hand, for the error
    /// when it can't be found.
    pub fn hint(self, version: Option<&Version>) -> String {
        let how = match self {
            Self::Go(command) => {
                let at =
                    version.map_or_else(|| "latest".to_owned(), |version| format!("v{version}"));
                let pinned = version.map_or_else(String::new, |version| format!("@v{version}"));
                format!(
                    "`go install {command}@{at}`, or pin it in go.mod with `go get -tool \
                     {command}{pinned}`"
                )
            }
            Self::Npm(_) => format!("`npm install --save-dev {}`", self.spec(version)),
            Self::Python(_) => {
                let spec = self.spec(version);
                format!("`uv tool install {spec}` or `pip install {spec}`")
            }
            Self::Mix(_) => format!("`mix escript.install hex {}`", self.spec(version)),
            Self::Gleam(_) => {
                return format!(
                    "run again with --install in a Gleam project to add it as a dev dependency, \
                     or add it with `gleam add --dev {}`",
                    self.spec(version)
                );
            }
        };
        format!("run again with --install to install it, or install it with {how}")
    }

    /// The package, at `version` when one is given, as its package manager's install command
    /// takes it.
    fn spec(self, version: Option<&Version>) -> String {
        let (name, separator) = match self {
            Self::Go(command) => (command, "@v"),
            Self::Npm(package) => (package, "@"),
            Self::Python(package) => (package, "=="),
            // mix escript.install hex PACKAGE VERSION
            Self::Mix(package) => (package, " "),
            Self::Gleam(tool) => (tool.package, "@"),
        };
        match version {
            Some(version) => format!("{name}{separator}{version}"),
            None => name.to_owned(),
        }
    }
}

/// How to install a generator that isn't found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Install {
    /// With its package manager, which `--install` runs.
    Package(Package),
    /// By downloading its JAR, which runs with java, from Maven Central into the cache.
    Jar(Jar),
    /// By building its Swift package's product with `SwiftPM` into the cache.
    SwiftPM(swiftpm::Product),
    /// By building its crate at a pinned version with `cargo install` into the cache.
    Cargo(Crate),
    /// By hand, as this says, such as "build it with ...".
    Hint(&'static str),
}

impl Install {
    /// How to install it at `version`, or as it chooses, by hand, for the error when it can't be
    /// found.
    pub fn hint(self, version: Option<&Version>) -> String {
        match self {
            Self::Package(package) => package.hint(version),
            Self::Jar(jar) => jar.hint(version),
            Self::SwiftPM(product) => product.hint(version),
            Self::Cargo(krate) => krate.hint(version),
            Self::Hint(hint) => hint.to_owned(),
        }
    }
}

/// When to install the generators that aren't found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Without asking: `--install`.
    Always,
    /// After asking on the terminal, when there is one.
    Ask,
}

/// A command that installs a generator.
#[derive(Debug, PartialEq, Eq)]
pub struct Installer {
    /// The package manager, as found.
    program: PathBuf,
    args: Vec<String>,
    /// The directory it runs in, whose project it installs into, or `None` for one that installs
    /// for the user.
    dir: Option<PathBuf>,
    /// What its error adds when it fails.
    advice: Option<String>,
}

impl fmt::Display for Installer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let program = self.program.file_stem().map_or_else(
            || self.program.display().to_string(),
            |stem| stem.to_string_lossy().into_owned(),
        );
        write!(f, "`{program} {}`", self.args.join(" "))?;
        if let Some(dir) = &self.dir {
            write!(f, " in {}", dir.display())?;
        }
        Ok(())
    }
}

impl Installer {
    /// The command that installs `package` at `version`, or else as its package manager chooses,
    /// for a generator that writes into `out`, where the generators of `current`, the current
    /// directory, are found:
    ///
    /// - a Go command, with `go get -tool` into the module the files are generated into, or else
    ///   that of `current`, as [`gotool::find`] finds its tools, at `version`, or else the version
    ///   that module requires of the command's module, or else the latest, or else with `go
    ///   install`;
    /// - an npm package, as a dev dependency of the project of `current` with a `package.json`,
    ///   with the package manager its lockfile names, or else globally with npm;
    /// - a Python package, with `uv add --dev` into the uv project of `current`, or else with `uv
    ///   tool install` or `pipx install`;
    /// - a Hex package with an escript, with `mix escript.install`, into Mix's escripts directory;
    /// - a Gleam project's tool, with `gleam add --dev` into the Gleam project the files are
    ///   generated into, or else that of `current`.
    ///
    /// `program` finds a package manager.
    pub fn new(
        package: Package,
        version: Option<&Version>,
        out: &Path,
        current: &Path,
        program: &dyn Fn(&str) -> Option<PathBuf>,
    ) -> Result<Self, String> {
        let find = |name: &str| {
            program(name).ok_or_else(|| format!("{name} was not found, which would install it"))
        };
        let spec = package.spec(version);
        match package {
            Package::Go(command) => Ok(Self::go(command, version, out, current, find("go")?)),
            Package::Npm(_) => Self::npm(&spec, current, &find),
            Package::Python(_) => Self::python(&spec, version.is_some(), current, program),
            // --force, as trevrpc has asked already, or was told to install, and so that a
            // pinned version replaces another.
            Package::Mix(package) => {
                let mut args = vec!["escript.install", "hex", package];
                let version = version.map(Version::to_string);
                if let Some(version) = &version {
                    args.push(version);
                }
                args.push("--force");
                Ok(Self::command(find("mix")?, &args, None))
            }
            Package::Gleam(_) => {
                let project = gleamtool::project(out)
                    .or_else(|| gleamtool::project(current))
                    .ok_or_else(|| {
                        "it runs in a Gleam project, but neither the output directory nor the \
                         current directory is in one"
                            .to_owned()
                    })?;
                Ok(Self::command(
                    find("gleam")?,
                    &["add", "--dev", &spec],
                    Some(project),
                ))
            }
        }
    }

    fn command(program: PathBuf, args: &[&str], dir: Option<PathBuf>) -> Self {
        Self {
            program,
            args: strings(args),
            dir,
            advice: None,
        }
    }

    /// The nearest directory of the project of `current` that holds `file`.
    fn project_with(current: &Path, file: &str) -> Option<PathBuf> {
        project::dirs(current)
            .into_iter()
            .find(|dir| dir.join(file).is_file())
            .map(Path::to_path_buf)
    }

    fn go(
        command: &str,
        version: Option<&Version>,
        out: &Path,
        current: &Path,
        go: PathBuf,
    ) -> Self {
        let pinned = version.map(|version| format!("{command}@v{version}"));
        let Some(module) = gotool::module(out).or_else(|| gotool::module(current)) else {
            let at = pinned.unwrap_or_else(|| format!("{command}@latest"));
            return Self::command(go, &["install", &at], None);
        };
        if let Some(pinned) = pinned {
            return Self::command(go, &["get", "-tool", &pinned], Some(module));
        }
        // At the version of the module the module already requires, such as the runtime the
        // generated code is for, rather than an upgrade of it.
        let required = gotool::required(&module, command);
        let install = Self::command(
            go,
            &[
                "get",
                "-tool",
                &format!("{command}@{}", required.as_deref().unwrap_or("latest")),
            ],
            Some(module),
        );
        Self {
            advice: required.map(|version| {
                format!(
                    "{version} is the version go.mod requires of its module: if that version \
                     doesn't provide it, upgrade the module, or run `go get -tool \
                     {command}@latest` there"
                )
            }),
            ..install
        }
    }

    fn npm(
        package: &str,
        current: &Path,
        find: &dyn Fn(&str) -> Result<PathBuf, String>,
    ) -> Result<Self, String> {
        let Some(dir) = Self::project_with(current, "package.json") else {
            return Ok(Self::command(
                find("npm")?,
                &["install", "--global", package],
                None,
            ));
        };
        let (manager, args): (&str, &[&str]) = if dir.join("pnpm-lock.yaml").is_file() {
            ("pnpm", &["add", "--save-dev"])
        } else if dir.join("yarn.lock").is_file() {
            ("yarn", &["add", "--dev"])
        } else if dir.join("bun.lock").is_file() || dir.join("bun.lockb").is_file() {
            ("bun", &["add", "--dev"])
        } else {
            ("npm", &["install", "--save-dev"])
        };
        let mut args = args.to_vec();
        args.push(package);
        Ok(Self::command(find(manager)?, &args, Some(dir)))
    }

    /// `package` is the requirement, `pinned` whether it pins a version, which may replace
    /// another that pipx installed, which it does only when forced.
    fn python(
        package: &str,
        pinned: bool,
        current: &Path,
        program: &dyn Fn(&str) -> Option<PathBuf>,
    ) -> Result<Self, String> {
        match (
            Self::project_with(current, "uv.lock"),
            program("uv"),
            program("pipx"),
        ) {
            (Some(dir), Some(uv), _) => {
                Ok(Self::command(uv, &["add", "--dev", package], Some(dir)))
            }
            (_, Some(uv), _) => Ok(Self::command(uv, &["tool", "install", package], None)),
            (_, None, Some(pipx)) => {
                let args: &[&str] = if pinned {
                    &["install", "--force", package]
                } else {
                    &["install", package]
                };
                Ok(Self::command(pipx, args, None))
            }
            (_, None, None) => {
                Err("neither uv nor pipx was found, which would install it".to_owned())
            }
        }
    }

    /// Runs the command, with its output on stderr, as trevrpc's own.
    fn run(&self) -> Result<(), String> {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        if let Some(dir) = &self.dir {
            command.current_dir(dir);
        }
        command.stdin(Stdio::null()).stdout(io::stderr());
        let status = process::spawn(&mut command)
            .and_then(|mut child| child.wait())
            .map_err(|error| format!("{self} failed to run: {error}"))?;
        if status.success() {
            Ok(())
        } else {
            let advice = self
                .advice
                .as_ref()
                .map(|advice| format!("; {advice}"))
                .unwrap_or_default();
            Err(format!("{self} failed ({status}){advice}"))
        }
    }
}

/// How a missing generator is installed.
enum Action {
    Command(Installer),
    Download(Jar, Option<Version>),
    Build(swiftpm::Product, swiftpm::Tools, Option<Version>),
    Cargo(Crate, Version, PathBuf),
}

impl fmt::Display for Action {
    /// After "Install it" and "installing it".
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command(install) => write!(f, "with {install}"),
            Self::Download(jar, version) => f.write_str(&jar.describe(version.as_ref())),
            Self::Build(product, _, version) => f.write_str(&product.describe(version.as_ref())),
            Self::Cargo(krate, version, _) => f.write_str(&krate.describe(version)),
        }
    }
}

impl Action {
    /// What installs the generator at `version`, or as it chooses, as `install` says, for output
    /// into `out` from `current`.
    fn new(
        install: Install,
        version: Option<&Version>,
        out: &Path,
        current: &Path,
        locator: &Locator,
    ) -> Result<Option<Self>, String> {
        let find = |name: &str, does: &str| {
            locator
                .search(name)
                .ok_or_else(|| format!("{name} was not found, which would {does} it"))
        };
        match install {
            Install::Package(package) => {
                Installer::new(package, version, out, current, &|program| {
                    locator.search(program)
                })
                .map(|install| Some(Self::Command(install)))
            }
            Install::Jar(jar) => {
                jar::java(|program| locator.search(program)).ok_or_else(|| {
                    "java was not found, which would run it: set JAVA_HOME, or put java \
                         on PATH"
                        .to_owned()
                })?;
                Ok(Some(Self::Download(jar, version.cloned())))
            }
            Install::SwiftPM(product) => {
                let tools = swiftpm::Tools {
                    git: find("git", "build")?,
                    swift: find("swift", "build")?,
                };
                Ok(Some(Self::Build(product, tools, version.cloned())))
            }
            // Only a pinned version, as one is built into trevrpc.
            Install::Cargo(krate) => match version {
                Some(version) => Ok(Some(Self::Cargo(
                    krate,
                    version.clone(),
                    find("cargo", "build")?,
                ))),
                None => Ok(None),
            },
            Install::Hint(_) => Ok(None),
        }
    }

    fn run(&self) -> Result<(), String> {
        match self {
            Self::Command(install) => install.run(),
            Self::Download(jar, version) => jar::download(jar, version.as_ref()).map(drop),
            Self::Build(product, tools, version) => {
                swiftpm::build(product, tools, version.as_ref()).map(drop)
            }
            Self::Cargo(krate, version, cargo) => cargo::install(*krate, version, cargo).map(drop),
        }
    }
}

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|&arg| arg.to_owned()).collect()
}

/// Why a generator is installed.
enum Reason {
    /// It wasn't found.
    Missing,
    /// It was found at another version than the pinned one, or at one that can't be told.
    Version {
        found: Option<Version>,
        pinned: Version,
    },
}

impl Reason {
    /// What was found, after "protoc-gen-<name>".
    fn found(found: Option<&Version>) -> String {
        found.map_or_else(
            || "'s version can't be told".to_owned(),
            |found| format!(" is {found}"),
        )
    }
}

/// Installs the generators of `invocations` that `locator` doesn't find, or, for `TrevRPC`'s with a
/// pinned version, finds at another, and that a package manager, a download or a build installs:
/// each one, with `Mode::Always`, or each one the user agrees to on the terminal, with
/// `Mode::Ask`, which asks nothing without one. The others are left for their errors, or, at
/// another version, for the warning of [`crate::sync`].
pub fn missing(invocations: &[Invocation], locator: &Locator, mode: Mode) -> Result<(), String> {
    let ask = match mode {
        Mode::Always => false,
        Mode::Ask if io::stdin().is_terminal() && io::stderr().is_terminal() => true,
        Mode::Ask => return Ok(()),
    };
    let current = std::env::current_dir()
        .map_err(|error| format!("failed to read the current directory: {error}"))?;
    let mut seen = HashSet::new();
    for invocation in invocations {
        let (Runner::External, Some(install)) = (invocation.runner, invocation.install) else {
            continue;
        };
        let name = &invocation.name;
        if !seen.insert(name) {
            continue;
        }
        let version = invocation.version.as_ref();
        let reason = match (
            locator.generator(name, &invocation.out, Some(install), version)?,
            version,
        ) {
            (None, _) => Reason::Missing,
            // Without a pin, any version will do, and the generator, which may not be one of
            // TrevRPC's, isn't asked for it.
            (Some(_), None) => continue,
            // With one, a generator at another version, or at one that can't be told, is installed
            // at it.
            (Some(executable), Some(pinned)) => {
                match locator.version_of(name, &executable, Some(install)) {
                    Some(found) if found == *pinned => continue,
                    found => Reason::Version {
                        found,
                        pinned: pinned.clone(),
                    },
                }
            }
        };
        let action = match Action::new(install, version, &invocation.out, &current, locator) {
            Ok(Some(action)) => action,
            Ok(None) => continue,
            // Its error says how to install it by hand.
            Err(_) if ask => continue,
            Err(error) => return Err(format!("can't install protoc-gen-{name}: {error}")),
        };
        if ask {
            let question = match &reason {
                Reason::Missing => format!("protoc-gen-{name} was not found. Install it {action}?"),
                Reason::Version { found, pinned } => format!(
                    "protoc-gen-{name}{}, but TrevRPC {pinned} is pinned. Install {pinned} \
                     {action}?",
                    Reason::found(found.as_ref())
                ),
            };
            if !confirm(&question, &mut io::stdin().lock(), &mut io::stderr())? {
                continue;
            }
        } else {
            match &reason {
                Reason::Missing => eprintln!("trevrpc: installing protoc-gen-{name} {action}"),
                Reason::Version { found, pinned } => {
                    let found = found.as_ref().map_or_else(
                        || "one whose version can't be told".to_owned(),
                        Version::to_string,
                    );
                    eprintln!(
                        "trevrpc: installing protoc-gen-{name} {pinned}, in place of {found}, \
                         {action}"
                    );
                }
            }
        }
        action
            .run()
            .map_err(|error| format!("installing protoc-gen-{name}: {error}"))?;
        locator.forget_versions();
        let Some(executable) = locator.generator(name, &invocation.out, Some(install), version)?
        else {
            return Err(format!(
                "protoc-gen-{name} was installed {action}, but it is in neither the project \
                 nor PATH: add the directory it went into to PATH, or name it with --plugin-path \
                 {name}=PATH"
            ));
        };
        // One whose version can't be told, as a release from before --version that its package's
        // metadata doesn't name, is taken for the one installed.
        if let Some(pinned) = version
            && let Some(found) = locator.version_of(name, &executable, Some(install))
            && found != *pinned
        {
            return Err(format!(
                "protoc-gen-{name} {pinned} was installed {action}, but the one found, {}, is \
                 {found}: remove it, or name the one installed with --plugin-path {name}=PATH",
                executable.program.display()
            ));
        }
    }
    Ok(())
}

/// Asks `question` on `output` and reads the answer from `input`: yes when it is empty or starts
/// with `y`, no otherwise, and at the end of the input.
fn confirm(
    question: &str,
    input: &mut impl BufRead,
    output: &mut impl Write,
) -> Result<bool, String> {
    write!(output, "trevrpc: {question} [Y/n] ")
        .and_then(|()| output.flush())
        .map_err(|error| format!("failed to ask: {error}"))?;
    let mut answer = String::new();
    let read = input
        .read_line(&mut answer)
        .map_err(|error| format!("failed to read the answer: {error}"))?;
    let answer = answer.trim().to_ascii_lowercase();
    Ok(read > 0 && (answer.is_empty() || answer.starts_with('y')))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    /// A project in a repository, with every package manager found as `/bin/<name>`.
    struct Project {
        _temp: tempfile::TempDir,
        root: PathBuf,
    }

    impl Project {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("repo");
            fs::create_dir_all(root.join(".git")).unwrap();
            Self { _temp: temp, root }
        }

        fn file(&self, path: &str, content: &str) -> &Self {
            let path = self.root.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
            self
        }

        /// The command that installs `package` into `out`, from `current`, both in the project,
        /// with the package managers `found`.
        fn install(
            &self,
            package: Package,
            out: &str,
            current: &str,
            found: &[&str],
        ) -> Result<Installer, String> {
            self.install_at(package, None, out, current, found)
        }

        /// The command that installs `package` at `version`, as [`Self::install`] does.
        fn install_at(
            &self,
            package: Package,
            version: Option<&str>,
            out: &str,
            current: &str,
            found: &[&str],
        ) -> Result<Installer, String> {
            let current = self.root.join(current);
            fs::create_dir_all(&current).unwrap();
            let version = version.map(|version| Version::parse(version).unwrap());
            Installer::new(
                package,
                version.as_ref(),
                &self.root.join(out),
                &current,
                &|name| {
                    found
                        .contains(&name)
                        .then(|| PathBuf::from(format!("/bin/{name}")))
                },
            )
        }
    }

    fn install(program: &str, args: &[&str], dir: Option<PathBuf>) -> Installer {
        Installer {
            program: PathBuf::from(format!("/bin/{program}")),
            args: strings(args),
            dir,
            advice: None,
        }
    }

    const GO: Package = Package::Go("example.com/cmd/protoc-gen-x");
    const NPM: Package = Package::Npm("@example/protoc-gen-x");
    const PYTHON: Package = Package::Python("protoc-gen-x");

    #[test]
    fn a_go_command_is_pinned_in_the_module_the_files_go_into() {
        let project = Project::new();
        project.file("backend/go.mod", "module example.com/backend\n");
        project.file("go.mod", "module example.com/root\n");
        assert_eq!(
            project.install(GO, "backend/gen", "", &["go"]),
            Ok(install(
                "go",
                &["get", "-tool", "example.com/cmd/protoc-gen-x@latest"],
                Some(project.root.join("backend"))
            ))
        );
        // At the version the module requires of the command's module.
        project.file(
            "backend/go.mod",
            "module example.com/backend\n\nrequire example.com v1.2.3\n",
        );
        assert_eq!(
            project.install(GO, "backend/gen", "", &["go"]),
            Ok(Installer {
                advice: Some(
                    "v1.2.3 is the version go.mod requires of its module: if that version \
                     doesn't provide it, upgrade the module, or run `go get -tool \
                     example.com/cmd/protoc-gen-x@latest` there"
                        .to_owned()
                ),
                ..install(
                    "go",
                    &["get", "-tool", "example.com/cmd/protoc-gen-x@v1.2.3"],
                    Some(project.root.join("backend"))
                )
            })
        );
        // Or else in the current directory's.
        assert_eq!(
            project.install(GO, "../elsewhere", "web", &["go"]),
            Ok(install(
                "go",
                &["get", "-tool", "example.com/cmd/protoc-gen-x@latest"],
                Some(project.root)
            ))
        );
    }

    #[test]
    fn a_go_command_outside_a_module_is_installed_with_go_install() {
        let project = Project::new();
        assert_eq!(
            project.install(GO, "gen", "", &["go"]),
            Ok(install(
                "go",
                &["install", "example.com/cmd/protoc-gen-x@latest"],
                None
            ))
        );
        assert_eq!(
            project.install(GO, "gen", "", &[]),
            Err("go was not found, which would install it".to_owned())
        );
    }

    #[test]
    fn an_npm_package_is_a_dev_dependency_with_the_projects_package_manager() {
        let project = Project::new();
        project.file("web/package.json", "{}");
        let dir = Some(project.root.join("web"));
        let all = ["npm", "pnpm", "yarn", "bun"];
        assert_eq!(
            project.install(NPM, "web/gen", "web/src", &all),
            Ok(install(
                "npm",
                &["install", "--save-dev", "@example/protoc-gen-x"],
                dir.clone()
            ))
        );
        for (lockfile, manager, args) in [
            ("bun.lockb", "bun", &["add", "--dev"]),
            ("bun.lock", "bun", &["add", "--dev"]),
            ("yarn.lock", "yarn", &["add", "--dev"]),
            ("pnpm-lock.yaml", "pnpm", &["add", "--save-dev"]),
        ] {
            project.file(&format!("web/{lockfile}"), "");
            let mut args = args.to_vec();
            args.push("@example/protoc-gen-x");
            assert_eq!(
                project.install(NPM, "web/gen", "web/src", &all),
                Ok(install(manager, &args, dir.clone())),
                "{lockfile}"
            );
        }
        assert_eq!(
            project.install(NPM, "web/gen", "web/src", &["npm"]),
            Err("pnpm was not found, which would install it".to_owned())
        );
    }

    #[test]
    fn an_npm_package_outside_a_project_is_installed_globally() {
        let project = Project::new();
        assert_eq!(
            project.install(NPM, "gen", "", &["npm"]),
            Ok(install(
                "npm",
                &["install", "--global", "@example/protoc-gen-x"],
                None
            ))
        );
    }

    #[test]
    fn a_python_package_is_a_dev_dependency_of_a_uv_project() {
        let project = Project::new();
        project.file("py/pyproject.toml", "").file("py/uv.lock", "");
        assert_eq!(
            project.install(PYTHON, "py/gen", "py", &["uv", "pipx"]),
            Ok(install(
                "uv",
                &["add", "--dev", "protoc-gen-x"],
                Some(project.root.join("py"))
            ))
        );
    }

    #[test]
    fn a_python_package_outside_a_uv_project_is_a_tool() {
        let project = Project::new();
        project.file("pyproject.toml", "");
        assert_eq!(
            project.install(PYTHON, "gen", "", &["uv", "pipx"]),
            Ok(install("uv", &["tool", "install", "protoc-gen-x"], None))
        );
        assert_eq!(
            project.install(PYTHON, "gen", "", &["pipx"]),
            Ok(install("pipx", &["install", "protoc-gen-x"], None))
        );
        assert_eq!(
            project.install(PYTHON, "gen", "", &[]),
            Err("neither uv nor pipx was found, which would install it".to_owned())
        );
    }

    /// A pinned version goes to every package manager, as each spells it, and wins over the
    /// version go.mod requires.
    #[test]
    fn a_pinned_version_is_installed_with_every_package_manager() {
        let project = Project::new();
        project
            .file(
                "go.mod",
                "module example.com/app\n\nrequire example.com v1.2.3\n",
            )
            .file("package.json", "{}")
            .file("uv.lock", "")
            .file("gleam.toml", "name = \"app\"\n");
        let root = Some(project.root.clone());
        let all = ["go", "npm", "uv", "pipx", "mix", "gleam"];
        let at = |package| project.install_at(package, Some("1.14.1"), "gen", "", &all);
        assert_eq!(
            at(GO),
            Ok(install(
                "go",
                &["get", "-tool", "example.com/cmd/protoc-gen-x@v1.14.1"],
                root.clone()
            ))
        );
        assert_eq!(
            at(NPM),
            Ok(install(
                "npm",
                &["install", "--save-dev", "@example/protoc-gen-x@1.14.1"],
                root.clone()
            ))
        );
        assert_eq!(
            at(PYTHON),
            Ok(install(
                "uv",
                &["add", "--dev", "protoc-gen-x==1.14.1"],
                root.clone()
            ))
        );
        assert_eq!(
            at(Package::Mix("protoc_gen_x")),
            Ok(install(
                "mix",
                &[
                    "escript.install",
                    "hex",
                    "protoc_gen_x",
                    "1.14.1",
                    "--force"
                ],
                None
            ))
        );
        assert_eq!(
            at(Package::Gleam(gleamtool::Tool {
                package: "protoc_gen_x",
                module: "protoc_gen_x/run",
            })),
            Ok(install(
                "gleam",
                &["add", "--dev", "protoc_gen_x@1.14.1"],
                root
            ))
        );
        // Outside a project: installed for the user, pipx forced to replace another version.
        let loose = Project::new();
        assert_eq!(
            loose.install_at(GO, Some("1.14.1"), "gen", "", &["go"]),
            Ok(install(
                "go",
                &["install", "example.com/cmd/protoc-gen-x@v1.14.1"],
                None
            ))
        );
        assert_eq!(
            loose.install_at(PYTHON, Some("1.14.1"), "gen", "", &["pipx"]),
            Ok(install(
                "pipx",
                &["install", "--force", "protoc-gen-x==1.14.1"],
                None
            ))
        );
    }

    #[test]
    fn hints_name_the_pinned_version() {
        let version = Version::parse("1.14.1").unwrap();
        assert_eq!(
            GO.hint(Some(&version)),
            "run again with --install to install it, or install it with `go install \
             example.com/cmd/protoc-gen-x@v1.14.1`, or pin it in go.mod with `go get -tool \
             example.com/cmd/protoc-gen-x@v1.14.1`"
        );
        assert_eq!(
            NPM.hint(Some(&version)),
            "run again with --install to install it, or install it with `npm install --save-dev \
             @example/protoc-gen-x@1.14.1`"
        );
        assert_eq!(
            GO.hint(None),
            "run again with --install to install it, or install it with `go install \
             example.com/cmd/protoc-gen-x@latest`, or pin it in go.mod with `go get -tool \
             example.com/cmd/protoc-gen-x`"
        );
    }

    #[test]
    fn installs_name_their_command_and_directory() {
        assert_eq!(
            install("go", &["install", "x@latest"], None).to_string(),
            "`go install x@latest`"
        );
        assert_eq!(
            install(
                "npm",
                &["install", "--save-dev", "x"],
                Some(PathBuf::from("/web"))
            )
            .to_string(),
            "`npm install --save-dev x` in /web"
        );
    }

    #[test]
    fn an_empty_answer_or_yes_agrees() {
        let ask = |answer: &str| {
            let mut output = Vec::new();
            let agreed = confirm("Install it?", &mut answer.as_bytes(), &mut output).unwrap();
            assert_eq!(output, b"trevrpc: Install it? [Y/n] ");
            agreed
        };
        assert!(ask("\n"));
        assert!(ask("y\n"));
        assert!(ask(" Yes\n"));
        assert!(!ask("n\n"));
        assert!(!ask("no\n"));
        assert!(!ask("maybe\n"));
        // The end of the input, as when it's closed, is no.
        assert!(!ask(""));
    }
}
