//! Installs the generators that aren't found, with their language's package manager: `trevrpc
//! generate` offers to on a terminal, and `--install` does without asking. Generators that no
//! package manager installs, such as the Erlang family's escripts, keep their hint.

use std::collections::HashSet;
use std::fmt;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::gotool;
use crate::plugin::{Invocation, Locator, Runner};
use crate::project;

/// A generator's package, which its language's package manager installs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Package {
    /// The import path of a Go command.
    Go(&'static str),
    /// An npm package.
    Npm(&'static str),
    /// A Python package on pypi.org.
    Python(&'static str),
}

impl Package {
    /// How to install it by hand, for the error when it can't be found.
    pub fn hint(self) -> String {
        let how = match self {
            Self::Go(command) => format!(
                "`go install {command}@latest`, or pin it in go.mod with `go get -tool {command}`"
            ),
            Self::Npm(package) => format!("`npm install --save-dev {package}`"),
            Self::Python(package) => {
                format!("`uv tool install {package}` or `pip install {package}`")
            }
        };
        format!("run again with --install to install it, or install it with {how}")
    }
}

/// How to install a generator that isn't found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Install {
    /// With its package manager, which `--install` runs.
    Package(Package),
    /// By hand, as this says, such as "build it with ...".
    Hint(&'static str),
}

impl Install {
    /// How to install it by hand, for the error when it can't be found.
    pub fn hint(self) -> String {
        match self {
            Self::Package(package) => package.hint(),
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
    /// The command that installs `package` for a generator that writes into `out`, where the
    /// generators of `current`, the current directory, are found:
    ///
    /// - a Go command, with `go get -tool` into the module the files are generated into, or else
    ///   that of `current`, as [`gotool::find`] finds its tools, at the version that module
    ///   requires of the command's module, or else the latest, or else with `go install`;
    /// - an npm package, as a dev dependency of the project of `current` with a `package.json`,
    ///   with the package manager its lockfile names, or else globally with npm;
    /// - a Python package, with `uv add --dev` into the uv project of `current`, or else with `uv
    ///   tool install` or `pipx install`.
    ///
    /// `program` finds a package manager.
    pub fn new(
        package: Package,
        out: &Path,
        current: &Path,
        program: &dyn Fn(&str) -> Option<PathBuf>,
    ) -> Result<Self, String> {
        let find = |name: &str| {
            program(name).ok_or_else(|| format!("{name} was not found, which would install it"))
        };
        let project = |file: &str| {
            project::dirs(current)
                .into_iter()
                .find(|dir| dir.join(file).is_file())
                .map(Path::to_path_buf)
        };
        let install = match package {
            Package::Go(command) => {
                let go = find("go")?;
                match gotool::module(out).or_else(|| gotool::module(current)) {
                    Some(module) => {
                        // At the version of the module the module already requires, such as the
                        // runtime the generated code is for, rather than an upgrade of it.
                        let required = gotool::required(&module, command);
                        let version = required.as_deref().unwrap_or("latest");
                        Self {
                            program: go,
                            args: strings(&["get", "-tool", &format!("{command}@{version}")]),
                            dir: Some(module),
                            advice: required.map(|version| {
                                format!(
                                    "{version} is the version go.mod requires of its module: if \
                                     that version doesn't provide it, upgrade the module, or run \
                                     `go get -tool {command}@latest` there"
                                )
                            }),
                        }
                    }
                    None => Self {
                        program: go,
                        args: strings(&["install", &format!("{command}@latest")]),
                        dir: None,
                        advice: None,
                    },
                }
            }
            Package::Npm(package) => match project("package.json") {
                Some(dir) => {
                    let (manager, args): (&str, &[&str]) = if dir.join("pnpm-lock.yaml").is_file() {
                        ("pnpm", &["add", "--save-dev"])
                    } else if dir.join("yarn.lock").is_file() {
                        ("yarn", &["add", "--dev"])
                    } else if dir.join("bun.lock").is_file() || dir.join("bun.lockb").is_file() {
                        ("bun", &["add", "--dev"])
                    } else {
                        ("npm", &["install", "--save-dev"])
                    };
                    let mut args = strings(args);
                    args.push(package.to_owned());
                    Self {
                        program: find(manager)?,
                        args,
                        dir: Some(dir),
                        advice: None,
                    }
                }
                None => Self {
                    program: find("npm")?,
                    args: strings(&["install", "--global", package]),
                    dir: None,
                    advice: None,
                },
            },
            Package::Python(package) => {
                match (project("uv.lock"), program("uv"), program("pipx")) {
                    (Some(dir), Some(uv), _) => Self {
                        program: uv,
                        args: strings(&["add", "--dev", package]),
                        dir: Some(dir),
                        advice: None,
                    },
                    (_, Some(uv), _) => Self {
                        program: uv,
                        args: strings(&["tool", "install", package]),
                        dir: None,
                        advice: None,
                    },
                    (_, None, Some(pipx)) => Self {
                        program: pipx,
                        args: strings(&["install", package]),
                        dir: None,
                        advice: None,
                    },
                    (_, None, None) => {
                        return Err(
                            "neither uv nor pipx was found, which would install it".to_owned()
                        );
                    }
                }
            }
        };
        Ok(install)
    }

    /// Runs the command, with its output on stderr, as trevrpc's own.
    fn run(&self) -> Result<(), String> {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        if let Some(dir) = &self.dir {
            command.current_dir(dir);
        }
        let status = command
            .stdin(Stdio::null())
            .stdout(io::stderr())
            .status()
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

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|&arg| arg.to_owned()).collect()
}

/// Installs the generators of `invocations` that `locator` doesn't find and a package manager
/// installs: each one, with `Mode::Always`, or each one the user agrees to on the terminal, with
/// `Mode::Ask`, which asks nothing without one. The others are left for their errors.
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
        let (Runner::External, Some(Install::Package(package))) =
            (invocation.runner, invocation.install)
        else {
            continue;
        };
        let name = &invocation.name;
        if !seen.insert(name) || locator.plugin(name, &invocation.out)?.is_some() {
            continue;
        }
        let install = match Installer::new(package, &invocation.out, &current, &|program| {
            locator.search(program)
        }) {
            Ok(install) => install,
            // Its error says how to install it by hand.
            Err(_) if ask => continue,
            Err(error) => return Err(format!("can't install protoc-gen-{name}: {error}")),
        };
        if ask {
            let question = format!("protoc-gen-{name} was not found. Install it with {install}?");
            if !confirm(&question, &mut io::stdin().lock(), &mut io::stderr())? {
                continue;
            }
        } else {
            eprintln!("trevrpc: installing protoc-gen-{name} with {install}");
        }
        install
            .run()
            .map_err(|error| format!("installing protoc-gen-{name}: {error}"))?;
        if locator.plugin(name, &invocation.out)?.is_none() {
            return Err(format!(
                "{install} installed protoc-gen-{name}, but it is in neither the project nor \
                 PATH: add the directory it went into to PATH, or name it with --plugin-path \
                 {name}=PATH"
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
            let current = self.root.join(current);
            fs::create_dir_all(&current).unwrap();
            Installer::new(package, &self.root.join(out), &current, &|name| {
                found
                    .contains(&name)
                    .then(|| PathBuf::from(format!("/bin/{name}")))
            })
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
