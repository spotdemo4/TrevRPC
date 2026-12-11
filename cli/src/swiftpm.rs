//! Generators that `SwiftPM` builds from their package's source, such as the Swift generator: Swift
//! has no package manager that installs an executable. Installing one clones the newest release
//! tag (`vX.Y.Z` or `X.Y.Z`) of its package's Git repository and builds the product with `swift
//! build -c release` into the cache, and the newest build in the cache is the one that runs.
//! `TREVRPC_SWIFT_GIT_URL` replaces the repository's URL, for a mirror, and for the tests.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use crate::cache;

/// The prefix of the directories builds run in, beside the versions.
const BUILD_PREFIX: &str = ".trevrpc-";
/// How old a build's directory is when it is taken for one left by a build that was interrupted:
/// far longer than a build takes, so that a build running at the same time keeps its own.
const STALE_BUILD: Duration = Duration::from_hours(24);

/// An executable product of a Swift package.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Product {
    /// The package's Git repository, which `SwiftPM` resolves it from.
    pub repository: &'static str,
    /// The executable product, which is also the executable's name.
    pub name: &'static str,
    /// What else provides it, for the error when it can't be found.
    pub otherwise: &'static str,
}

impl Product {
    /// How to install it, for the error when it can't be found.
    pub fn hint(&self) -> String {
        format!(
            "run again with --install to build it with `swift build` from the newest release of {}, \
             or {}",
            self.repository(),
            self.otherwise
        )
    }

    /// What installing it does, after "Install it" and "installing it".
    pub fn describe(&self) -> String {
        let dir = cache::root().map_or_else(
            || "the cache".to_owned(),
            |root| self.dir(&root).display().to_string(),
        );
        format!(
            "by building it with `swift build` from the newest release of {} into {dir}",
            self.repository()
        )
    }

    /// The repository it is built from: `TREVRPC_SWIFT_GIT_URL`, or else its own.
    fn repository(&self) -> String {
        std::env::var("TREVRPC_SWIFT_GIT_URL")
            .ok()
            .filter(|url| !url.is_empty())
            .unwrap_or_else(|| self.repository.to_owned())
    }

    /// Its versions' directory in the cache at `root`.
    fn dir(&self, root: &Path) -> PathBuf {
        root.join("swift").join(self.name)
    }

    /// The name of its executable.
    fn executable(&self) -> String {
        if cfg!(windows) {
            format!("{}.exe", self.name)
        } else {
            self.name.to_owned()
        }
    }
}

/// The newest build of `product` in the cache.
pub fn cached(product: &Product) -> Option<PathBuf> {
    cached_in(product, &cache::root()?)
}

fn cached_in(product: &Product, root: &Path) -> Option<PathBuf> {
    cache::newest(&product.dir(root), |dir, _| {
        let path = dir.join(product.executable());
        path.is_file().then_some(path)
    })
}

/// The programs that build a product.
pub struct Tools {
    pub git: PathBuf,
    pub swift: PathBuf,
}

/// Builds the newest release of `product` into the cache with `tools`, and returns its path.
pub fn build(product: &Product, tools: &Tools) -> Result<PathBuf, String> {
    build_into(product, tools, &cache::required()?)
}

fn build_into(product: &Product, tools: &Tools, root: &Path) -> Result<PathBuf, String> {
    let repository = product.repository();
    let tags = output(
        Command::new(&tools.git).args(["ls-remote", "--tags", "--refs", &repository]),
        &tools.git,
    )?;
    let (tag, version) = newest_tag(&tags)
        .ok_or_else(|| format!("{repository} has no release tag, such as v1.0.0"))?;

    let dir = product.dir(root);
    fs::create_dir_all(&dir).map_err(|error| format!("{}: {error}", dir.display()))?;
    // A build that was interrupted, as by Ctrl-C, leaves its clone and build behind, which nothing
    // else removes.
    if let Some(before) = SystemTime::now().checked_sub(STALE_BUILD) {
        remove_stale_builds(&dir, before);
    }
    // Built beside its place, and moved into it once it has the executable, so that a build that
    // fails or is interrupted never leaves a version that runs.
    let temp = tempfile::Builder::new()
        .prefix(BUILD_PREFIX)
        .tempdir_in(&dir)
        .map_err(|error| format!("{}: {error}", dir.display()))?;
    let source = temp.path().join("source");
    let scratch = temp.path().join("build");
    run(
        Command::new(&tools.git)
            .args([
                "-c",
                "advice.detachedHead=false",
                "clone",
                "--quiet",
                "--depth",
                "1",
            ])
            .arg("--branch")
            .arg(tag)
            .arg(&repository)
            .arg(&source),
        &tools.git,
    )?;
    let swift_build = || {
        let mut command = Command::new(&tools.swift);
        command
            .args(["build", "-c", "release", "--package-path"])
            .arg(&source)
            .arg("--scratch-path")
            .arg(&scratch);
        command
    };
    run(
        swift_build().args(["--product", product.name]),
        &tools.swift,
    )?;
    let bin = output(swift_build().arg("--show-bin-path"), &tools.swift)?;
    let built = Path::new(bin.trim()).join(product.executable());

    let out = temp.path().join("out");
    fs::create_dir(&out).map_err(|error| format!("{}: {error}", out.display()))?;
    // fs::copy keeps its permissions, and so that it is executable.
    fs::copy(&built, out.join(product.executable()))
        .map_err(|error| format!("{}: {error}", built.display()))?;
    let versioned = dir.join(version);
    match fs::rename(&out, &versioned) {
        Ok(()) => {}
        // Built at the same time by another run, whose build is as good.
        Err(_) if versioned.join(product.executable()).is_file() => {}
        Err(error) => return Err(format!("{}: {error}", versioned.display())),
    }
    Ok(versioned.join(product.executable()))
}

/// Removes the builds' directories in `dir` last changed before `before`. One that can't be removed
/// is left: it only takes space.
fn remove_stale_builds(dir: &Path, before: SystemTime) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let stale = entry
            .file_name()
            .to_string_lossy()
            .starts_with(BUILD_PREFIX)
            && entry
                .metadata()
                .and_then(|metadata| metadata.modified())
                .is_ok_and(|modified| modified < before);
        if stale {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// Runs `command`, with its output on stderr, as trevrpc's own.
fn run(command: &mut Command, program: &Path) -> Result<(), String> {
    let status = command
        .stdin(Stdio::null())
        .stdout(io::stderr())
        .status()
        .map_err(|error| format!("{} failed to run: {error}", name(program)))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{}` failed ({status})", shown(command)))
    }
}

/// Runs `command`, with its errors on stderr, and returns its output.
fn output(command: &mut Command, program: &Path) -> Result<String, String> {
    let output = command
        .stdin(Stdio::null())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|error| format!("{} failed to run: {error}", name(program)))?;
    if output.status.success() {
        String::from_utf8(output.stdout)
            .map_err(|_| format!("`{}` printed something that isn't UTF-8", shown(command)))
    } else {
        Err(format!("`{}` failed ({})", shown(command), output.status))
    }
}

/// A program, as an error names it: by its name alone.
fn name(program: &Path) -> String {
    program
        .file_stem()
        .unwrap_or(program.as_os_str())
        .to_string_lossy()
        .into_owned()
}

/// A command, as an error shows it.
fn shown(command: &Command) -> String {
    let mut shown = name(Path::new(command.get_program()));
    for arg in command.get_args() {
        shown.push(' ');
        shown.push_str(&arg.to_string_lossy());
    }
    shown
}

/// The newest release tag of those that `git ls-remote --tags --refs` lists, and its version.
fn newest_tag(listing: &str) -> Option<(&str, &str)> {
    listing
        .lines()
        .filter_map(|line| {
            let tag = line.split_whitespace().nth(1)?.strip_prefix("refs/tags/")?;
            let version = tag.strip_prefix('v').unwrap_or(tag);
            Some((cache::version_key(version)?, tag, version))
        })
        .max_by(|a, b| a.0.cmp(&b.0))
        .map(|(_, tag, version)| (tag, version))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRODUCT: Product = Product {
        repository: "https://example.com/x.git",
        name: "protoc-gen-x",
        otherwise: "build it",
    };

    #[test]
    fn the_newest_release_tag_is_built() {
        let listing = "\
            1111111111111111111111111111111111111111\trefs/tags/v1.9.0\n\
            2222222222222222222222222222222222222222\trefs/tags/1.10.0\n\
            3333333333333333333333333333333333333333\trefs/tags/v2.0.0-rc.1\n\
            4444444444444444444444444444444444444444\trefs/tags/nightly\n\
            5555555555555555555555555555555555555555\trefs/heads/v9.0.0\n\
            6666666666666666666666666666666666666666\trefs/tags/v../1.0\n";
        assert_eq!(newest_tag(listing), Some(("1.10.0", "1.10.0")));
        assert_eq!(
            newest_tag("1111111111111111111111111111111111111111\trefs/tags/v1.14.1\n"),
            Some(("v1.14.1", "1.14.1"))
        );
        assert_eq!(newest_tag(""), None);
        assert_eq!(newest_tag("x\trefs/tags/latest\n"), None);
    }

    #[test]
    fn the_newest_cached_build_runs() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert_eq!(cached_in(&PRODUCT, root), None);
        let put = |version: &str| {
            let dir = PRODUCT.dir(root).join(version);
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join(PRODUCT.executable());
            fs::write(&path, "").unwrap();
            path
        };
        put("1.9.0");
        let newest = put("1.10.0");
        // A build in progress, and a version without the executable, are passed over.
        fs::create_dir_all(PRODUCT.dir(root).join(".trevrpc-abc/out")).unwrap();
        fs::create_dir_all(PRODUCT.dir(root).join("1.11.0")).unwrap();
        assert_eq!(cached_in(&PRODUCT, root), Some(newest));
    }

    #[test]
    fn builds_left_behind_are_removed_once_stale() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        for name in [".trevrpc-left/source", "1.10.0", ".other"] {
            fs::create_dir_all(dir.join(name)).unwrap();
        }
        // Newer than the cutoff: a build that may still be running.
        remove_stale_builds(dir, SystemTime::UNIX_EPOCH);
        assert!(dir.join(".trevrpc-left/source").is_dir());
        // Older than it: only the build's directory goes.
        remove_stale_builds(
            dir,
            SystemTime::now()
                .checked_add(Duration::from_hours(1))
                .unwrap(),
        );
        assert!(!dir.join(".trevrpc-left").exists());
        assert!(dir.join("1.10.0").is_dir());
        assert!(dir.join(".other").is_dir());
        // A missing directory is no error.
        remove_stale_builds(&dir.join("missing"), SystemTime::now());
    }

    #[test]
    fn hints_name_the_repository() {
        assert_eq!(
            PRODUCT.hint(),
            "run again with --install to build it with `swift build` from the newest release of \
             https://example.com/x.git, or build it"
        );
    }
}
