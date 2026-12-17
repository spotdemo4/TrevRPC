//! Generators that Cargo builds from their crate on crates.io, such as the Rust services' generator
//! when `trevrpc.toml` pins a version other than the one built into this binary. Installing one
//! runs `cargo install --locked` of the pinned version into the cache, where that version's build
//! is the one that runs.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cache;
use crate::cachebuild::{self, Build, run};
use crate::version::Version;

/// A crate with an executable of its own name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crate {
    pub name: &'static str,
}

impl Crate {
    /// How to install it at `version`, for the error when it can't be found.
    pub fn hint(self, version: Option<&Version>) -> String {
        let version = version.map_or_else(String::new, |version| format!(" --version {version}"));
        format!(
            "run again with --install to build it with `cargo install`, or install it with \
             `cargo install --locked {}{version}` and name it with --plugin-path",
            self.name
        )
    }

    /// What installing it at `version` does, after "Install it" and "installing it".
    pub fn describe(self, version: &Version) -> String {
        let dir = cache::root().map_or_else(
            || "the cache".to_owned(),
            |root| self.dir(&root).display().to_string(),
        );
        format!(
            "by building release {version} of the {} crate with `cargo install` into {dir}",
            self.name
        )
    }

    /// Its versions' directory in the cache at `root`.
    fn dir(self, root: &Path) -> PathBuf {
        root.join("cargo").join(self.name)
    }

    /// Its executable, in a version's directory.
    fn executable(self) -> PathBuf {
        Path::new("bin").join(cachebuild::executable(self.name))
    }
}

/// The build of `krate` at `version` in the cache. Cargo installs no version but the one asked for,
/// so there is no newest to fall back on.
pub fn cached(krate: Crate, version: &Version) -> Option<PathBuf> {
    cached_in(krate, version, &cache::root()?)
}

fn cached_in(krate: Crate, version: &Version, root: &Path) -> Option<PathBuf> {
    cache::release(&krate.dir(root), Some(version), |dir, _| {
        let path = dir.join(krate.executable());
        path.is_file().then_some(path)
    })
}

/// Builds `krate` at `version` into the cache with `cargo`, and returns its path.
pub fn install(krate: Crate, version: &Version, cargo: &Path) -> Result<PathBuf, String> {
    install_into(krate, version, cargo, &cache::required()?)
}

fn install_into(
    krate: Crate,
    version: &Version,
    cargo: &Path,
    root: &Path,
) -> Result<PathBuf, String> {
    let build = Build::start(&krate.dir(root))?;
    let out = build.path().join("out");
    run(
        Command::new(cargo)
            .args(["install", "--locked", "--quiet", "--version"])
            // An exact requirement: cargo takes a bare version as one too, but says so.
            .arg(format!("={version}"))
            .arg("--root")
            .arg(&out)
            // Its own target directory, which goes with the build, rather than CARGO_TARGET_DIR.
            .arg("--target-dir")
            .arg(build.path().join("target"))
            .arg(krate.name),
        cargo,
    )?;
    build.finish(&out, version.as_str(), &krate.executable())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    const CRATE: Crate = Crate {
        name: "protoc-gen-x",
    };

    #[test]
    fn only_the_pinned_build_runs() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let version = |text: &str| Version::parse(text).unwrap();
        assert_eq!(cached_in(CRATE, &version("1.0.0"), root), None);
        let dir = CRATE.dir(root).join("1.0.0");
        fs::create_dir_all(dir.join("bin")).unwrap();
        fs::write(dir.join(CRATE.executable()), "").unwrap();
        assert_eq!(
            cached_in(CRATE, &version("1.0.0"), root),
            Some(dir.join(CRATE.executable()))
        );
        assert_eq!(cached_in(CRATE, &version("1.1.0"), root), None);
    }

    #[cfg(unix)]
    #[test]
    fn install_runs_cargo_install_into_the_versions_directory() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("cache");
        let log = temp.path().join("log");
        // A cargo that records its arguments and installs into --root.
        let cargo = temp.path().join("cargo");
        fs::write(
            &cargo,
            format!(
                "#!/bin/sh\necho \"$@\" > \"{}\"\nwhile [ \"$1\" != --root ]; do shift; done\n\
                 mkdir -p \"$2/bin\"\ntouch \"$2/bin/protoc-gen-x\"\n",
                log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).unwrap();
        let version = Version::parse("1.2.3").unwrap();
        let path = install_into(CRATE, &version, &cargo, &root).unwrap();
        assert_eq!(
            path,
            CRATE.dir(&root).join("1.2.3").join(CRATE.executable())
        );
        assert_eq!(cached_in(CRATE, &version, &root), Some(path));
        let args = fs::read_to_string(&log).unwrap();
        assert!(
            args.starts_with("install --locked --quiet --version =1.2.3 --root "),
            "{args}"
        );
        assert!(args.trim_end().ends_with(" protoc-gen-x"), "{args}");
    }

    #[test]
    fn hints_name_the_version() {
        assert_eq!(
            CRATE.hint(Some(&Version::parse("1.2.3").unwrap())),
            "run again with --install to build it with `cargo install`, or install it with \
             `cargo install --locked protoc-gen-x --version 1.2.3` and name it with --plugin-path"
        );
    }
}
