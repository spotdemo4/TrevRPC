//! Git repositories as dependencies, through the system `git`, so that the user's SSH keys,
//! credential helpers and `insteadOf` rules apply, as they do to their other git commands.
//!
//! What goes on git's command line comes from `trevrpc.toml` and `trevrpc.lock`, which a change to
//! a repository can set to anything, so every URL and reference follows `--`, and neither may
//! start with `-`. `GIT_ALLOW_PROTOCOL`, unless the user set it, limits git to the file, git, http,
//! https and ssh transports, which leaves out `ext::`, which runs a command. Files are read from
//! the fetched objects, never checked out, so no hook, filter or symbolic link of the repository
//! takes part.

use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use crate::output::relative_path;
use crate::process;

/// The transports git may use, unless `GIT_ALLOW_PROTOCOL` says otherwise.
const ALLOWED_PROTOCOLS: &str = "file:git:http:https:ssh";

/// The longest a git command may run, so that a stalled connection can't hang a run.
const TIMEOUT: Duration = Duration::from_secs(600);

/// How long, once git exits, its pipes are read until they close: a child of git, such as an ssh
/// `ControlPersist` master, may hold them open long after.
const PIPE_GRACE: Duration = Duration::from_secs(2);

/// The largest `.proto` file kept, and the most a repository's kept files may hold, which bound
/// the memory a repository can take.
const MAX_FILE: usize = 64 << 20;
const MAX_FILES: usize = 512 << 20;

/// Checks a repository URL, which git gets after `--`.
pub fn check_url(url: &str) -> Result<(), String> {
    if url.is_empty() || url.starts_with('-') || url.chars().any(char::is_control) {
        return Err(format!("invalid git repository {url:?}"));
    }
    Ok(())
}

/// Checks a reference: a tag, a branch, `HEAD`, a full ref name, or a full commit SHA. It may
/// not start with `-` or hold what git's ref names can't.
pub fn check_ref(reference: &str) -> Result<(), String> {
    let forbidden = |c: char| c.is_whitespace() || c.is_control() || "~^:?*[\\".contains(c);
    if reference.is_empty()
        || reference.starts_with('-')
        || reference.contains("..")
        || reference.contains("@{")
        || reference.chars().any(forbidden)
    {
        return Err(format!("invalid git ref {reference:?}"));
    }
    Ok(())
}

/// The directory of a repository that becomes an import root, `/`-separated, empty for the
/// repository's root. It can't leave the repository.
pub fn normalize_path(path: Option<&str>) -> Result<String, String> {
    match path.map(str::trim) {
        None | Some("" | "." | "./") => Ok(String::new()),
        Some(path) => {
            let relative = relative_path(path)
                .map_err(|_| format!("invalid path {path:?} in a git repository"))?;
            relative
                .components()
                .map(|component| component.as_os_str().to_str())
                .collect::<Option<Vec<_>>>()
                .map(|parts| parts.join("/"))
                .ok_or_else(|| format!("invalid path {path:?} in a git repository"))
        }
    }
}

/// `url` as git gets it: a relative local path is relative to `dir`, the directory of
/// `trevrpc.toml`, rather than to wherever git runs.
pub fn absolute_url(url: &str, dir: &Path) -> String {
    let scp_like = url
        .split_once(':')
        .is_some_and(|(host, _)| !host.is_empty() && !host.contains('/'));
    if url.contains("://") || scp_like || Path::new(url).is_absolute() {
        url.to_owned()
    } else {
        dir.join(url).to_string_lossy().into_owned()
    }
}

/// Whether `reference` is a full commit SHA, of SHA-1 or SHA-256.
fn is_commit(reference: &str) -> bool {
    matches!(reference.len(), 40 | 64) && reference.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The system `git`.
pub struct Git {
    program: PathBuf,
    /// The longest a command may run, [`TIMEOUT`].
    timeout: Duration,
    /// The bounds of the kept files, [`MAX_FILE`] and [`MAX_FILES`].
    limits: Limits,
}

/// The largest file kept, and the most all kept files may hold.
#[derive(Debug, Clone, Copy)]
struct Limits {
    file: usize,
    total: usize,
}

impl Git {
    /// `git` on `PATH`.
    pub fn find() -> Result<Self, String> {
        let names: &[&str] = if cfg!(windows) {
            &["git.exe", "git.cmd"]
        } else {
            &["git"]
        };
        std::env::var_os("PATH")
            .iter()
            .flat_map(std::env::split_paths)
            .flat_map(|dir| names.iter().map(move |name| dir.join(name)))
            .find(|path| path.is_file())
            .map(|program| Self {
                program,
                timeout: TIMEOUT,
                limits: Limits {
                    file: MAX_FILE,
                    total: MAX_FILES,
                },
            })
            .ok_or_else(|| {
                "git was not found on PATH: git dependencies run it to fetch their repositories"
                    .to_owned()
            })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.program);
        // Unless the user chose otherwise: the transports, and an HTTP transfer slower than 1 kB/s
        // for a minute, which counts as stalled.
        for (name, value) in [
            ("GIT_ALLOW_PROTOCOL", ALLOWED_PROTOCOLS),
            ("GIT_HTTP_LOW_SPEED_LIMIT", "1000"),
            ("GIT_HTTP_LOW_SPEED_TIME", "60"),
        ] {
            if std::env::var_os(name).is_none() {
                command.env(name, value);
            }
        }
        command
    }

    /// Runs git with `args`, in `dir` if given, and returns its stdout. It is stopped after
    /// [`TIMEOUT`].
    fn run(&self, dir: Option<&Path>, args: &[OsString]) -> Result<Vec<u8>, String> {
        let name = args
            .first()
            .map(|arg| arg.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut command = self.command();
        if let Some(dir) = dir {
            command.arg("-C").arg(dir);
        }
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child =
            process::spawn(&mut command).map_err(|error| format!("failed to run git: {error}"))?;
        let stdout = drain(child.stdout.take());
        let stderr = drain(child.stderr.take());
        let Some(status) = wait_until(&mut child, Instant::now().checked_add(self.timeout)) else {
            // Not waiting for the pipes: a child of git, such as ssh, may still hold them open,
            // and the threads end once it closes them.
            return Err(format!(
                "git {name} took more than {} seconds and was stopped",
                self.timeout.as_secs()
            ));
        };
        let grace = Instant::now().checked_add(PIPE_GRACE);
        let stdout = stdout.wait(grace);
        let stderr = stderr.wait(grace);
        if status.success() {
            Ok(stdout)
        } else {
            Err(format!(
                "git {name} failed: {}",
                String::from_utf8_lossy(&stderr).trim()
            ))
        }
    }

    /// The files of the work tree that `dir` is in, under `dir` and relative to it: those git
    /// tracks and the untracked ones it doesn't ignore, so that what `.gitignore` leaves out, such
    /// as build output and dependencies, isn't listed. Files that are gone from the work tree, and
    /// submodules, are listed too, and a file with unmerged changes once for each stage: the
    /// caller checks what it reads, and removes repeats.
    pub fn work_tree_files(&self, dir: &Path) -> Result<Vec<PathBuf>, String> {
        let listing = self.run(
            Some(dir),
            &[
                "ls-files".into(),
                "-z".into(),
                "--cached".into(),
                "--others".into(),
                "--exclude-standard".into(),
            ],
        )?;
        Ok(listing
            .split(|byte| *byte == 0)
            .filter(|entry| !entry.is_empty())
            .filter_map(|entry| std::str::from_utf8(entry).ok())
            .map(PathBuf::from)
            .collect())
    }

    /// The commit that `reference` names in the repository at `url`: a full SHA as it is, else a
    /// tag, peeled to its commit, before a branch of that name, as git prefers them.
    pub fn resolve(&self, url: &str, reference: &str) -> Result<String, String> {
        check_url(url)?;
        check_ref(reference)?;
        if is_commit(reference) {
            return Ok(reference.to_ascii_lowercase());
        }
        let candidates: Vec<String> = if reference == "HEAD" || reference.starts_with("refs/") {
            vec![format!("{reference}^{{}}"), reference.to_owned()]
        } else {
            vec![
                format!("refs/tags/{reference}^{{}}"),
                format!("refs/tags/{reference}"),
                format!("refs/heads/{reference}"),
            ]
        };
        let mut args: Vec<OsString> = vec!["ls-remote".into(), "--".into(), url.into()];
        args.extend(candidates.iter().map(OsString::from));
        let output = self.run(None, &args)?;
        let refs = parse_ls_remote(&String::from_utf8_lossy(&output));
        candidates
            .iter()
            .find_map(|candidate| refs.iter().find(|(_, name)| name == candidate))
            .map(|(commit, _)| commit.clone())
            .ok_or_else(|| {
                format!(
                    "{url} has no tag or branch {reference:?}; a git ref is a tag, a branch, or \
                     a full commit SHA"
                )
            })
    }

    /// Fetches `commit` of the repository at `url`, and nothing else, and returns the `.proto`
    /// files under `path` in it, by their paths relative to `path`. When the server won't send a
    /// commit by its SHA, `reference` is fetched instead, and must still name `commit`.
    pub fn proto_files(
        &self,
        url: &str,
        commit: &str,
        reference: &str,
        path: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, String> {
        check_url(url)?;
        check_ref(reference)?;
        if !is_commit(commit) {
            return Err(format!("invalid commit {commit:?} of {url}"));
        }
        let repo = tempfile::tempdir()
            .map_err(|error| format!("failed to create a directory: {error}"))?;
        self.run(
            None,
            &[
                "init".into(),
                "--quiet".into(),
                "--bare".into(),
                repo.path().into(),
            ],
        )?;
        let fetch = |what: &str| {
            self.run(
                Some(repo.path()),
                &[
                    "fetch".into(),
                    "--quiet".into(),
                    "--depth=1".into(),
                    "--no-tags".into(),
                    "--".into(),
                    url.into(),
                    what.into(),
                ],
            )
        };
        if let Err(by_commit) = fetch(commit) {
            fetch(reference).map_err(|by_reference| {
                format!(
                    "fetching {commit} of {url}: {by_commit}; and fetching {reference} instead: \
                     {by_reference}"
                )
            })?;
            let fetched = self.run(
                Some(repo.path()),
                &[
                    "rev-parse".into(),
                    "--verify".into(),
                    "FETCH_HEAD^{commit}".into(),
                ],
            )?;
            if String::from_utf8_lossy(&fetched).trim() != commit {
                return Err(format!(
                    "{url} no longer has commit {commit} at {reference}, and won't send it by \
                     its SHA: run `trevrpc dep update`"
                ));
            }
        }

        let listing = self.run(
            Some(repo.path()),
            &[
                "ls-tree".into(),
                "-r".into(),
                "-z".into(),
                "--full-tree".into(),
                commit.into(),
            ],
        )?;
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        let mut blobs = Vec::new();
        for entry in listing
            .split(|byte| *byte == 0)
            .filter(|entry| !entry.is_empty())
        {
            let entry = String::from_utf8_lossy(entry);
            let Some((meta, file)) = entry.split_once('\t') else {
                continue;
            };
            let mut meta = meta.split(' ');
            let (Some(mode), Some("blob"), Some(object)) = (meta.next(), meta.next(), meta.next())
            else {
                continue;
            };
            // Regular files only: not symbolic links, nor submodules.
            let proto = Path::new(file)
                .extension()
                .is_some_and(|extension| extension == "proto");
            if !matches!(mode, "100644" | "100755") || !proto {
                continue;
            }
            let Some(relative) = file.strip_prefix(&prefix) else {
                continue;
            };
            relative_path(relative).map_err(|error| format!("{url}: {error}"))?;
            blobs.push((relative.to_owned(), object.to_owned()));
        }
        let contents =
            self.read_blobs(repo.path(), blobs.iter().map(|(_, object)| object.as_str()))?;
        Ok(blobs
            .into_iter()
            .map(|(relative, _)| relative)
            .zip(contents)
            .collect())
    }

    /// The contents of `objects`, which are blobs of `repo`, in order, through one
    /// `git cat-file --batch`, at most [`MAX_FILE`] each and [`MAX_FILES`] in all.
    fn read_blobs<'a>(
        &self,
        repo: &Path,
        objects: impl Iterator<Item = &'a str>,
    ) -> Result<Vec<Vec<u8>>, String> {
        let input = objects.fold(String::new(), |mut input, object| {
            input.push_str(object);
            input.push('\n');
            input
        });
        let count = input.lines().count();
        let mut command = self.command();
        command
            .arg("-C")
            .arg(repo)
            .args(["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child =
            process::spawn(&mut command).map_err(|error| format!("failed to run git: {error}"))?;
        let stdin = child.stdin.take();
        // Written from another thread, so that a large output can't deadlock it.
        let writer = std::thread::spawn(move || match stdin {
            Some(mut stdin) => stdin.write_all(input.as_bytes()),
            None => Ok(()),
        });
        let read = child
            .stdout
            .take()
            .ok_or_else(|| "git cat-file has no stdout".to_owned())
            .and_then(|stdout| read_batch(BufReader::new(stdout), count, self.limits));
        if read.is_err() {
            // Stopped rather than waited for, so that neither it nor the writer outlives the error.
            let _ = child.kill();
        }
        let status = child
            .wait()
            .map_err(|error| format!("git cat-file: {error}"));
        let written = writer
            .join()
            .map_err(|_| "the git cat-file writer panicked".to_owned());
        let contents = read?;
        written?.map_err(|error| format!("git cat-file: {error}"))?;
        let status = status?;
        if !status.success() {
            return Err(format!("git cat-file failed ({status})"));
        }
        Ok(contents)
    }
}

/// What a thread has read from a pipe so far, and whether it has read all of it.
struct Drained {
    output: Arc<Mutex<Vec<u8>>>,
    done: mpsc::Receiver<()>,
}

impl Drained {
    /// What has been read once the pipe closes, or once `deadline` passes, when a process other
    /// than the one waited for holds it open.
    fn wait(self, deadline: Option<Instant>) -> Vec<u8> {
        let left = deadline.map_or(Duration::ZERO, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        });
        let _ = self.done.recv_timeout(left);
        std::mem::take(&mut *lock(&self.output))
    }
}

fn lock(output: &Mutex<Vec<u8>>) -> std::sync::MutexGuard<'_, Vec<u8>> {
    output
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Reads `pipe` on another thread, so that a child filling one pipe can't block on it while the
/// other is read.
fn drain(pipe: Option<impl Read + Send + 'static>) -> Drained {
    let output = Arc::new(Mutex::new(Vec::new()));
    let (sender, done) = mpsc::channel();
    let shared = Arc::clone(&output);
    std::thread::spawn(move || {
        if let Some(mut pipe) = pipe {
            let mut buffer = [0u8; 8192];
            while let Ok(read) = pipe.read(&mut buffer) {
                if read == 0 {
                    break;
                }
                lock(&shared).extend_from_slice(buffer.get(..read).unwrap_or_default());
            }
        }
        let _ = sender.send(());
    });
    Drained { output, done }
}

/// Waits for `child` until `deadline`, and stops it then: its status, or `None` when it was
/// stopped.
fn wait_until(child: &mut Child, deadline: Option<Instant>) -> Option<ExitStatus> {
    let mut pause = Duration::from_millis(1);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if deadline.is_some_and(|deadline| Instant::now() < deadline) => {
                std::thread::sleep(pause);
                pause = pause.saturating_mul(2).min(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

/// The `count` blobs of a `git cat-file --batch` output: a `<oid> blob <size>` line, then the
/// content and a line break, each, within `limits`.
fn read_batch(
    mut reader: impl BufRead,
    count: usize,
    limits: Limits,
) -> Result<Vec<Vec<u8>>, String> {
    let mut contents = Vec::with_capacity(count);
    let mut total = 0usize;
    for _ in 0..count {
        let mut header = String::new();
        reader
            .read_line(&mut header)
            .map_err(|error| format!("git cat-file: {error}"))?;
        let size: usize = header
            .split_whitespace()
            .nth(2)
            .and_then(|size| size.parse().ok())
            .ok_or_else(|| format!("git cat-file: unexpected {:?}", header.trim()))?;
        total = total.saturating_add(size);
        if size > limits.file || total > limits.total {
            return Err(format!(
                "the repository's .proto files are larger than {} bytes each or {} bytes in all",
                limits.file, limits.total
            ));
        }
        let mut content = vec![0; size];
        reader
            .read_exact(&mut content)
            .map_err(|error| format!("git cat-file: {error}"))?;
        let mut newline = [0u8; 1];
        reader
            .read_exact(&mut newline)
            .map_err(|error| format!("git cat-file: {error}"))?;
        contents.push(content);
    }
    Ok(contents)
}

/// The `(commit, ref)` lines of `git ls-remote`.
fn parse_ls_remote(output: &str) -> Vec<(String, String)> {
    output
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .map(|(commit, name)| (commit.trim().to_owned(), name.trim().to_owned()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_and_refs_cannot_pass_for_options() {
        for invalid in ["", "-u", "--upload-pack=touch x", "a\nb"] {
            assert!(check_url(invalid).is_err(), "{invalid:?}");
        }
        assert!(check_url("git@github.com:acme/schemas.git").is_ok());
        for invalid in [
            "",
            "-x",
            "--output=x",
            "a b",
            "a..b",
            "a~1",
            "a^",
            "x:y",
            "@{u}",
        ] {
            assert!(check_ref(invalid).is_err(), "{invalid:?}");
        }
        for valid in ["v1.5.0", "main", "release/1.x", "HEAD", "refs/heads/main"] {
            assert!(check_ref(valid).is_ok(), "{valid:?}");
        }
    }

    #[test]
    fn paths_stay_in_the_repository() {
        assert_eq!(normalize_path(None).unwrap(), "");
        assert_eq!(normalize_path(Some(".")).unwrap(), "");
        assert_eq!(normalize_path(Some("proto/")).unwrap(), "proto");
        assert_eq!(normalize_path(Some("a/./b")).unwrap(), "a/b");
        for invalid in ["../x", "a/../../x", "/etc", "a\\b"] {
            assert!(normalize_path(Some(invalid)).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn relative_local_repositories_are_relative_to_trevrpc_toml() {
        let dir = Path::new("/project");
        assert_eq!(absolute_url("../schemas", dir), "/project/../schemas");
        for kept in [
            "https://github.com/acme/schemas",
            "git@github.com:acme/schemas.git",
            "ssh://git@host/x",
            "/abs/repo",
        ] {
            assert_eq!(absolute_url(kept, dir), kept);
        }
    }

    const LIMITS: Limits = Limits { file: 4, total: 6 };

    #[test]
    fn batch_output_is_read_within_bounds() {
        let output = b"aaa blob 3\nabc\nbbb blob 0\n\n";
        assert_eq!(
            read_batch(&output[..], 2, LIMITS).unwrap(),
            [b"abc".to_vec(), Vec::new()]
        );
        assert!(read_batch(&b"aaa missing\n"[..], 1, LIMITS).is_err());
        // A file larger than the limit, and files that together are.
        for (output, count) in [
            (&b"aaa blob 5\n"[..], 1),
            (&b"aaa blob 4\nabcd\nbbb blob 3\n"[..], 2),
        ] {
            assert!(
                read_batch(output, count, LIMITS)
                    .unwrap_err()
                    .contains("larger than"),
                "{}",
                String::from_utf8_lossy(output)
            );
        }
    }

    /// A git whose program is `program`, with `timeout`.
    fn git(program: &str, timeout: Duration) -> Git {
        let program = std::env::var_os("PATH")
            .iter()
            .flat_map(std::env::split_paths)
            .map(|dir| dir.join(program))
            .find(|path| path.is_file())
            .unwrap();
        Git {
            program,
            timeout,
            limits: LIMITS,
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_command_is_stopped_at_its_deadline() {
        let mut child = Command::new(git("sleep", TIMEOUT).program)
            .arg("30")
            .spawn()
            .unwrap();
        let started = Instant::now();
        assert!(wait_until(&mut child, started.checked_add(Duration::from_millis(100))).is_none());
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(child.try_wait().unwrap().is_some());
    }

    /// A child of git that holds its pipes open, as a stalled ssh does, doesn't hold the run past
    /// the timeout.
    #[cfg(unix)]
    #[test]
    fn a_grandchild_holding_the_pipes_does_not_outlast_the_timeout() {
        let started = Instant::now();
        let error = git("sh", Duration::from_millis(200))
            .run(None, &["-c".into(), "sleep 30 & sleep 30".into()])
            .unwrap_err();
        assert!(error.contains("was stopped"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// A child of git that holds its pipes open after git exits, as an ssh `ControlPersist` master
    /// does, doesn't hold the run either.
    #[cfg(unix)]
    #[test]
    fn a_grandchild_holding_the_pipes_after_an_exit_does_not_hold_the_run() {
        let started = Instant::now();
        let output = git("sh", TIMEOUT)
            .run(None, &["-c".into(), "echo done; sleep 30 &".into()])
            .unwrap();
        assert_eq!(output, b"done\n");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn stalled_http_transfers_are_aborted_unless_the_user_chose() {
        let command = git("sh", TIMEOUT).command();
        let envs: Vec<_> = command.get_envs().collect();
        for (name, value) in [
            ("GIT_ALLOW_PROTOCOL", ALLOWED_PROTOCOLS),
            ("GIT_HTTP_LOW_SPEED_LIMIT", "1000"),
            ("GIT_HTTP_LOW_SPEED_TIME", "60"),
        ] {
            let set = envs
                .iter()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| *value);
            if std::env::var_os(name).is_some() {
                assert_eq!(set, None, "{name} is the user's");
            } else {
                assert_eq!(set, Some(std::ffi::OsStr::new(value)), "{name}");
            }
        }
    }

    #[test]
    fn ls_remote_lines_are_commit_and_ref() {
        assert_eq!(
            parse_ls_remote("aaa\trefs/tags/v1\nbbb\trefs/tags/v1^{}\n"),
            [
                ("aaa".to_owned(), "refs/tags/v1".to_owned()),
                ("bbb".to_owned(), "refs/tags/v1^{}".to_owned())
            ]
        );
    }
}
