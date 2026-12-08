//! Tests of the generators built into `trevrpc`, one test file per generator, each with a corpus
//! of protos in `tests/<corpus>` and a list of [`Case`]s, the options each run takes.
//!
//! [`Generator::check_expected`] checks each run's output against `tests/<corpus>/expected`, which
//! holds the output of the plugin the generator was ported from: a change to the output must
//! change those files too. `TREVRPC_BLESS=1` writes them again.
//!
//! [`Generator::check_plugin`] checks the plugin, named by an environment variable, against the
//! built-in generator: the same files and errors, which a plugin either puts in its response or
//! prints as it exits (see [`Failure`]). The Nix checks build it; locally, set the variable and
//! run the test with `-- --ignored`.

// Helpers fail by panicking, like the tests themselves.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "tests"
)]

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// A run of a generator.
pub struct Case {
    /// The name of its expected output in `tests/<corpus>/expected`: a directory of the files it
    /// generates, or `<name>.stderr`, the error it prints.
    pub name: &'static str,
    /// The directory of the corpus it generates.
    pub dir: &'static str,
    /// The generator's options.
    pub options: &'static [&'static str],
    /// `None` when it generates files, or a part of the generator's error when it fails, so that a
    /// case can't pass by failing elsewhere.
    pub error: Option<&'static str>,
}

/// How the plugin a generator was ported from reports an error.
#[derive(Clone, Copy, PartialEq, Eq)]
#[allow(dead_code, reason = "each generator's test file uses one variant")]
pub enum Failure {
    /// In its response, which `trevrpc` reports as it reports the built-in generator's errors.
    Response,
    /// On stderr, as `protoc-gen-<name>: <error>`, exiting with status 1, which `trevrpc` follows
    /// with a line of its own. The built-in generator's error is the same `<error>`.
    Exit,
    /// As [`Failure::Response`], but the plugin is in Python, and its errors carry the traceback of
    /// the exception before its last line, which the built-in generator reports alone: the plugin's
    /// stderr is compared without it.
    Traceback,
}

/// A built-in generator and its corpus.
pub struct Generator {
    /// The generator's name, the `<name>` of `--plugin <name>=DIR` and `protoc-gen-<name>`.
    pub name: &'static str,
    /// The directory of `tests` that holds the corpus.
    pub corpus: &'static str,
    /// How the plugin it was ported from reports errors.
    pub failure: Failure,
    pub cases: &'static [Case],
}

impl Generator {
    fn corpus(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join(self.corpus)
    }

    /// Generates `case` into `out`, with the built-in generator, or with `plugin` in its place.
    fn generate(&self, case: &Case, out: &Path, plugin: Option<&Path>) -> Output {
        let name = self.name;
        let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
        command
            .current_dir(self.corpus().join(case.dir))
            .arg("generate")
            .arg("--plugin")
            .arg(format!("{name}={}", out.display()));
        for option in case.options {
            command.arg("--plugin-opt").arg(format!("{name}:{option}"));
        }
        if let Some(plugin) = plugin {
            command
                .arg("--plugin-path")
                .arg(format!("{name}={}", plugin.display()));
        }
        command.arg(".").output().unwrap()
    }

    /// Checks that `output` succeeded or failed as `case` says it does.
    fn check_outcome(&self, case: &Case, output: &Output) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        match case.error {
            None => assert!(output.status.success(), "{}: failed: {stderr}", case.name),
            Some(error) => assert!(
                !output.status.success()
                    && stderr.contains(&format!("trevrpc: {}: ", self.name))
                    && stderr.contains(error),
                "{}: expected the error {error:?}, got: {stderr}",
                case.name
            ),
        }
    }

    /// Checks the built-in generator's output for every case against `tests/<corpus>/expected`,
    /// or writes it there with `TREVRPC_BLESS` set.
    pub fn check_expected(&self) {
        let bless = std::env::var_os("TREVRPC_BLESS").is_some();
        let expected = self.corpus().join("expected");
        if bless {
            let _ = fs::remove_dir_all(&expected);
        }
        let mut names = HashSet::new();
        for case in self.cases {
            assert!(
                names.insert(case.name),
                "{}: two cases share the name",
                case.name
            );
            let temp = tempfile::tempdir().unwrap();
            let out = temp.path().join("out");
            let output = self.generate(case, &out, None);
            self.check_outcome(case, &output);
            let files = read_tree(&out);
            assert_eq!(
                files.is_empty(),
                case.error.is_some(),
                "{}: generated files",
                case.name
            );
            let stderr_path = expected.join(format!("{}.stderr", case.name));
            let files_path = expected.join(case.name);
            if bless {
                if case.error.is_some() {
                    fs::create_dir_all(&expected).unwrap();
                    fs::write(&stderr_path, &output.stderr).unwrap();
                }
                for (name, content) in &files {
                    let path = files_path.join(name);
                    fs::create_dir_all(path.parent().unwrap()).unwrap();
                    fs::write(path, content).unwrap();
                }
                continue;
            }
            if case.error.is_some() {
                assert_eq!(
                    String::from_utf8_lossy(&output.stderr),
                    fs::read_to_string(&stderr_path).unwrap_or_default(),
                    "{}: stderr differs from {}",
                    case.name,
                    stderr_path.display()
                );
            }
            let want = read_tree(&files_path);
            assert_eq!(
                files.keys().collect::<Vec<_>>(),
                want.keys().collect::<Vec<_>>(),
                "{}: files differ from {}",
                case.name,
                files_path.display()
            );
            for (name, content) in &files {
                assert_eq!(
                    String::from_utf8_lossy(content),
                    String::from_utf8_lossy(&want[name]),
                    "{}: {name} differs from {}",
                    case.name,
                    files_path.display()
                );
            }
        }
        // No expected output belongs to no case.
        for entry in fs::read_dir(&expected).unwrap() {
            let file_name = entry.unwrap().file_name();
            let file_name = file_name.to_string_lossy();
            let name = file_name.strip_suffix(".stderr").unwrap_or(&file_name);
            assert!(
                names.contains(name),
                "{} belongs to no case",
                expected.join(&*file_name).display()
            );
        }
    }

    /// The stderr of `trevrpc` with `plugin` in place of the built-in generator, given its stderr
    /// with the built-in generator.
    fn plugin_stderr(&self, built_in: &str, plugin: &Path) -> String {
        let name = self.name;
        let prefix = format!("trevrpc: {name}: ");
        if self.failure != Failure::Exit {
            return built_in.to_owned();
        }
        built_in
            .split_inclusive('\n')
            .map(|line| match line.strip_prefix(&prefix) {
                Some(error) => format!(
                    "protoc-gen-{name}: {error}{prefix}{} failed (exit status: 1)\n",
                    plugin.display()
                ),
                None => line.to_owned(),
            })
            .collect()
    }

    /// Checks the plugin that the environment variable `variable` names against the built-in
    /// generator, on every case: the same files, errors and exit status.
    pub fn check_plugin(&self, variable: &str) {
        self.check_plugin_with(
            variable,
            if self.failure == Failure::Traceback {
                without_traceback
            } else {
                str::to_owned
            },
        );
    }

    /// [`Generator::check_plugin`], with the plugin's stderr passed through `normalize` first.
    fn check_plugin_with(&self, variable: &str, normalize: fn(&str) -> String) {
        let Some(plugin) = std::env::var_os(variable) else {
            panic!("{variable} names the plugin to compare the built-in generator with");
        };
        let plugin = PathBuf::from(plugin);
        for case in self.cases {
            let temp = tempfile::tempdir().unwrap();
            let (built_in_out, plugin_out) =
                (temp.path().join("built-in"), temp.path().join("plugin"));
            let built_in = self.generate(case, &built_in_out, None);
            let mut external = self.generate(case, &plugin_out, Some(&plugin));
            external.stderr = normalize(&String::from_utf8_lossy(&external.stderr)).into_bytes();
            self.check_outcome(case, &external);
            assert_eq!(
                self.plugin_stderr(&String::from_utf8_lossy(&built_in.stderr), &plugin),
                String::from_utf8_lossy(&external.stderr),
                "{}: stderr",
                case.name
            );
            assert_eq!(
                built_in.status.success(),
                external.status.success(),
                "{}: status",
                case.name
            );
            assert_eq!(
                read_tree(&built_in_out),
                read_tree(&plugin_out),
                "{}: files",
                case.name
            );
        }
    }
}

/// `stderr` without the tracebacks Python prints before an exception: each `Traceback (most recent
/// call last):` line and the indented lines of the frames after it.
fn without_traceback(stderr: &str) -> String {
    const HEADER: &str = "Traceback (most recent call last):\n";
    let mut kept = String::with_capacity(stderr.len());
    let mut rest = stderr;
    while let Some((before, after)) = rest.split_once(HEADER) {
        kept.push_str(before);
        rest = after;
        while rest.starts_with("  ") {
            rest = rest.split_once('\n').map_or("", |(_, next)| next);
        }
    }
    kept.push_str(rest);
    kept
}

/// The files under `dir`, by path relative to it.
fn read_tree(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, files);
            } else {
                let name = path.strip_prefix(root).unwrap().display().to_string();
                files.insert(name, fs::read(&path).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(dir, dir, &mut files);
    files
}
