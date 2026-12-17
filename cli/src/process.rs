//! Starting the programs trevrpc runs: generators, the tools that install and build them, and git.

use std::io;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

/// How long [`spawn`] keeps trying a program that is busy.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest pause between two tries of a busy program.
const MAX_PAUSE: Duration = Duration::from_millis(100);

/// Starts `command`, as [`Command::spawn`] does, but tries again for a while if its program is busy
/// (`ETXTBSY`).
///
/// Linux refuses to run a file that any process has open for writing. That includes, for a moment,
/// a process that another thread forks while this one writes the program, which inherits the open
/// file until it runs its own program or exits. Tests that write a fake generator and run it while
/// other tests start processes hit that, and so could trevrpc on a generator just written to its
/// cache.
pub fn spawn(command: &mut Command) -> io::Result<Child> {
    spawn_within(command, BUSY_TIMEOUT)
}

/// [`spawn`], trying a busy program for up to `timeout`.
fn spawn_within(command: &mut Command, timeout: Duration) -> io::Result<Child> {
    retry_busy(|| command.spawn(), timeout)
}

/// Calls `attempt` until it succeeds, fails other than with a busy program, or `timeout` would
/// pass before the next try, with pauses that grow up to [`MAX_PAUSE`] between tries.
fn retry_busy<T>(mut attempt: impl FnMut() -> io::Result<T>, timeout: Duration) -> io::Result<T> {
    let deadline = Instant::now().checked_add(timeout);
    let mut pause = Duration::from_millis(1);
    loop {
        match attempt() {
            Err(error)
                if error.kind() == io::ErrorKind::ExecutableFileBusy
                    && deadline.is_some_and(|deadline| {
                        Instant::now()
                            .checked_add(pause)
                            .is_some_and(|resume| resume < deadline)
                    }) =>
            {
                thread::sleep(pause);
                pause = pause.saturating_mul(2).min(MAX_PAUSE);
            }
            result => return result,
        }
    }
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use super::*;

    /// Writes an executable shell script that exits with success to `path`, and returns it open for
    /// writing, which keeps Linux from running it.
    fn busy_script(path: &Path) -> fs::File {
        fs::write(path, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        fs::OpenOptions::new().append(true).open(path).unwrap()
    }

    /// A program that is busy when it is started runs once it no longer is. The file is closed
    /// right after the first try, which fails as it is still open.
    #[test]
    fn a_busy_program_runs_once_it_is_free() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("program");
        let mut file = Some(busy_script(&path));
        let mut command = Command::new(&path);
        let mut results = Vec::new();
        let mut child = retry_busy(
            || {
                let result = command.spawn();
                results.push(result.as_ref().map(|_| ()).map_err(io::Error::kind));
                drop(file.take());
                result
            },
            BUSY_TIMEOUT,
        )
        .unwrap();
        assert!(child.wait().unwrap().success());
        assert!(results.len() >= 2, "{results:?}");
        assert_eq!(
            results.first(),
            Some(&Err(io::ErrorKind::ExecutableFileBusy))
        );
        assert_eq!(results.last(), Some(&Ok(())));
    }

    /// A program that stays busy fails to start, with the error that says so.
    #[test]
    fn a_program_that_stays_busy_does_not_run() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("program");
        let _file = busy_script(&path);
        let started = Instant::now();
        let error = spawn_within(&mut Command::new(&path), Duration::from_millis(50)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ExecutableFileBusy);
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// Other errors aren't retried.
    #[test]
    fn a_missing_program_fails_at_once() {
        let temp = tempfile::tempdir().unwrap();
        let started = Instant::now();
        let error = spawn_within(
            &mut Command::new(temp.path().join("missing")),
            Duration::from_secs(60),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(started.elapsed() < Duration::from_secs(30));
    }
}
