//! Generators that `SwiftPM` builds from their package's source, such as the Swift generator: Swift
//! has no package manager that installs an executable. Installing one clones the release tag
//! (`vX.Y.Z` or `X.Y.Z`) of the version that `trevrpc.toml` pins, or else the newest, of its
//! package's Git repository and builds the product with `swift build -c release` into the cache,
//! and the build of the pinned version in the cache, or else the newest, is the one that runs.
//! `TREVRPC_SWIFT_GIT_URL` replaces the repository's URL, for a mirror, and for the tests.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cache;
use crate::cachebuild::{self, Build, output, run};
use crate::version::Version;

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
    /// How to install it at `version`, or the newest release, for the error when it can't be found.
    pub fn hint(&self, version: Option<&Version>) -> String {
        format!(
            "run again with --install to build it with `swift build` from {}, or {}",
            self.release(version),
            self.otherwise
        )
    }

    /// What installing it at `version`, or the newest release, does, after "Install it" and
    /// "installing it".
    pub fn describe(&self, version: Option<&Version>) -> String {
        let dir = cache::root().map_or_else(
            || "the cache".to_owned(),
            |root| self.dir(&root).display().to_string(),
        );
        format!(
            "by building it with `swift build` from {} into {dir}",
            self.release(version)
        )
    }

    /// The release it is built from, as messages name it.
    fn release(&self, version: Option<&Version>) -> String {
        match version {
            Some(version) => format!("release {version} of {}", self.repository()),
            None => format!("the newest release of {}", self.repository()),
        }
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
}

/// The build of `product` at `version`, or else the newest, in the cache.
pub fn cached(product: &Product, version: Option<&Version>) -> Option<PathBuf> {
    cached_in(product, version, &cache::root()?)
}

fn cached_in(product: &Product, version: Option<&Version>, root: &Path) -> Option<PathBuf> {
    cache::release(&product.dir(root), version, |dir, _| {
        let path = dir.join(cachebuild::executable(product.name));
        path.is_file().then_some(path)
    })
}

/// The programs that build a product.
pub struct Tools {
    pub git: PathBuf,
    pub swift: PathBuf,
}

/// Builds the release of `product` at `version`, or else the newest, into the cache with `tools`,
/// and returns its path.
pub fn build(
    product: &Product,
    tools: &Tools,
    version: Option<&Version>,
) -> Result<PathBuf, String> {
    build_into(product, tools, version, &cache::required()?)
}

fn build_into(
    product: &Product,
    tools: &Tools,
    version: Option<&Version>,
    root: &Path,
) -> Result<PathBuf, String> {
    let repository = product.repository();
    let tags = output(
        Command::new(&tools.git).args(["ls-remote", "--tags", "--refs", &repository]),
        &tools.git,
    )?;
    let (tag, version) = match version {
        Some(version) => (
            release_tag(&tags, version).ok_or_else(|| {
                format!("{repository} has no release tag v{version} or {version}")
            })?,
            version.as_str(),
        ),
        None => newest_tag(&tags)
            .ok_or_else(|| format!("{repository} has no release tag, such as v1.0.0"))?,
    };

    let staging = Build::start(&product.dir(root))?;
    let source = staging.path().join("source");
    let scratch = staging.path().join("build");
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
    let executable = cachebuild::executable(product.name);
    let built = Path::new(bin.trim()).join(&executable);

    let out = staging.path().join("out");
    fs::create_dir(&out).map_err(|error| format!("{}: {error}", out.display()))?;
    // fs::copy keeps its permissions, and so that it is executable.
    fs::copy(&built, out.join(&executable))
        .map_err(|error| format!("{}: {error}", built.display()))?;
    staging.finish(&out, version, Path::new(&executable))
}

/// The release tags of those that `git ls-remote --tags --refs` lists, with their versions.
fn release_tags(listing: &str) -> impl Iterator<Item = (Vec<u64>, &str, &str)> {
    listing.lines().filter_map(|line| {
        let tag = line.split_whitespace().nth(1)?.strip_prefix("refs/tags/")?;
        let version = tag.strip_prefix('v').unwrap_or(tag);
        Some((cache::version_key(version)?, tag, version))
    })
}

/// The newest release tag of those that `git ls-remote --tags --refs` lists, and its version.
fn newest_tag(listing: &str) -> Option<(&str, &str)> {
    release_tags(listing)
        .max_by(|a, b| a.0.cmp(&b.0))
        .map(|(_, tag, version)| (tag, version))
}

/// The tag of the release `version` of those that `git ls-remote --tags --refs` lists: `vX.Y.Z`,
/// or else `X.Y.Z`.
fn release_tag<'a>(listing: &'a str, version: &Version) -> Option<&'a str> {
    let tags: Vec<&str> = release_tags(listing)
        .filter(|(_, _, tag_version)| *tag_version == version.as_str())
        .map(|(_, tag, _)| tag)
        .collect();
    tags.iter()
        .find(|tag| tag.starts_with('v'))
        .or_else(|| tags.first())
        .copied()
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
    fn the_pinned_release_tag_is_built() {
        let listing = "\
            1111111111111111111111111111111111111111\trefs/tags/1.9.0\n\
            2222222222222222222222222222222222222222\trefs/tags/v1.9.0\n\
            3333333333333333333333333333333333333333\trefs/tags/1.10.0\n";
        let version = |text: &str| Version::parse(text).unwrap();
        assert_eq!(release_tag(listing, &version("1.9.0")), Some("v1.9.0"));
        assert_eq!(release_tag(listing, &version("1.10.0")), Some("1.10.0"));
        assert_eq!(release_tag(listing, &version("1.11.0")), None);
    }

    #[test]
    fn the_pinned_or_newest_cached_build_runs() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert_eq!(cached_in(&PRODUCT, None, root), None);
        let put = |version: &str| {
            let dir = PRODUCT.dir(root).join(version);
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join(cachebuild::executable(PRODUCT.name));
            fs::write(&path, "").unwrap();
            path
        };
        let pinned = put("1.9.0");
        let newest = put("1.10.0");
        // A build in progress, and a version without the executable, are passed over.
        fs::create_dir_all(PRODUCT.dir(root).join(".trevrpc-abc/out")).unwrap();
        fs::create_dir_all(PRODUCT.dir(root).join("1.11.0")).unwrap();
        assert_eq!(cached_in(&PRODUCT, None, root), Some(newest));
        let version = |text: &str| Version::parse(text).unwrap();
        assert_eq!(
            cached_in(&PRODUCT, Some(&version("1.9.0")), root),
            Some(pinned)
        );
        assert_eq!(cached_in(&PRODUCT, Some(&version("1.11.0")), root), None);
    }

    #[test]
    fn hints_name_the_repository_and_the_release() {
        assert_eq!(
            PRODUCT.hint(None),
            "run again with --install to build it with `swift build` from the newest release of \
             https://example.com/x.git, or build it"
        );
        assert_eq!(
            PRODUCT.hint(Some(&Version::parse("1.14.1").unwrap())),
            "run again with --install to build it with `swift build` from release 1.14.1 of \
             https://example.com/x.git, or build it"
        );
    }
}
