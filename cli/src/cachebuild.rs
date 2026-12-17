//! Generators that trevrpc builds from source into the cache, as `SwiftPM` builds the Swift
//! generator and Cargo the Rust services' generator at a pinned version: each is built in a
//! directory beside the versions, then moved into its version's directory once it has the
//! executable, so that a build that fails or is interrupted never leaves a version that runs.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use crate::process;

/// The prefix of the directories builds run in, beside the versions.
pub const BUILD_PREFIX: &str = ".trevrpc-";
/// How old a build's directory is when it is taken for one left by a build that was interrupted:
/// far longer than a build takes, so that a build running at the same time keeps its own.
const STALE_BUILD: Duration = Duration::from_hours(24);

/// A build of a generator's version into `dir`, its versions' directory in the cache.
pub struct Build {
    dir: PathBuf,
    temp: tempfile::TempDir,
}

impl Build {
    /// Starts a build in `dir`, removing those left there by builds that were interrupted.
    pub fn start(dir: &Path) -> Result<Self, String> {
        fs::create_dir_all(dir).map_err(|error| format!("{}: {error}", dir.display()))?;
        // A build that was interrupted, as by Ctrl-C, leaves its directory behind, which nothing
        // else removes.
        if let Some(before) = SystemTime::now().checked_sub(STALE_BUILD) {
            remove_stale_builds(dir, before);
        }
        let temp = tempfile::Builder::new()
            .prefix(BUILD_PREFIX)
            .tempdir_in(dir)
            .map_err(|error| format!("{}: {error}", dir.display()))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            temp,
        })
    }

    /// The build's own directory, for its sources and its output.
    pub fn path(&self) -> &Path {
        self.temp.path()
    }

    /// Moves `out`, a directory in the build's that holds the built generator at `executable`
    /// within it, into the directory of `version`, and returns the generator's path there.
    pub fn finish(self, out: &Path, version: &str, executable: &Path) -> Result<PathBuf, String> {
        let versioned = self.dir.join(version);
        match fs::rename(out, &versioned) {
            Ok(()) => {}
            // Built at the same time by another run, whose build is as good.
            Err(_) if versioned.join(executable).is_file() => {}
            Err(error) => return Err(format!("{}: {error}", versioned.display())),
        }
        Ok(versioned.join(executable))
    }
}

/// Removes the builds' directories in `dir` last changed before `before`. One that can't be removed
/// is left: it only takes space.
pub fn remove_stale_builds(dir: &Path, before: SystemTime) {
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

/// The name of an executable, with `.exe` on Windows.
pub fn executable(name: &str) -> String {
    if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    }
}

/// Runs `command`, with its output on stderr, as trevrpc's own.
pub fn run(command: &mut Command, program: &Path) -> Result<(), String> {
    command.stdin(Stdio::null()).stdout(io::stderr());
    let status = process::spawn(command)
        .and_then(|mut child| child.wait())
        .map_err(|error| format!("{} failed to run: {error}", name(program)))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{}` failed ({status})", shown(command)))
    }
}

/// Runs `command`, with its errors on stderr, and returns its output.
pub fn output(command: &mut Command, program: &Path) -> Result<String, String> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let output = process::spawn(command)
        .and_then(std::process::Child::wait_with_output)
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

#[cfg(test)]
mod tests {
    use super::*;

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
    fn a_finished_build_moves_into_its_version() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("x");
        let build = Build::start(&dir).unwrap();
        let out = build.path().join("out");
        fs::create_dir_all(out.join("bin")).unwrap();
        fs::write(out.join("bin").join("x"), "").unwrap();
        let path = build.finish(&out, "1.2.3", Path::new("bin/x")).unwrap();
        assert_eq!(path, dir.join("1.2.3").join("bin").join("x"));
        assert!(path.is_file());
        // Its build directory is gone.
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }
}
