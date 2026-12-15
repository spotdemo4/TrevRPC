//! Tests of the `protoc-gen-trevrpc-<language>` plugins as `trevrpc` runs them, one test file per
//! plugin, each with a corpus of protos in `tests/<corpus>` and a list of [`Case`]s, the options
//! each run takes.
//!
//! [`Generator::check_expected`] runs every case through `trevrpc` with the plugin, which an
//! environment variable names, and checks the files it writes and the errors `trevrpc` reports
//! against `tests/<corpus>/expected`: a change to a plugin's output must change those files too.
//! `TREVRPC_BLESS=1` writes them again. The Nix checks build each plugin and run its tests;
//! locally, set the variable and run the test with `-- --ignored`.
//!
//! The files gpb writes for the Erlang family's plugins are kept as their first attribute alone
//! (see [`snapshot`]): their names are the plugins', their bodies gpb's.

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

/// A run of a plugin.
pub struct Case {
    /// The name of its expected output in `tests/<corpus>/expected`: a directory of the files it
    /// generates, or `<name>.stderr`, the error it prints.
    pub name: &'static str,
    /// The directory of the corpus it generates.
    pub dir: &'static str,
    /// The plugin's options.
    pub options: &'static [&'static str],
    /// `None` when it generates files, or a part of the plugin's error when it fails, so that a
    /// case can't pass by failing elsewhere.
    pub error: Option<&'static str>,
}

impl Case {
    /// A run that generates files.
    pub const fn ok(
        name: &'static str,
        dir: &'static str,
        options: &'static [&'static str],
    ) -> Self {
        Self {
            name,
            dir,
            options,
            error: None,
        }
    }

    /// A run that fails with `error`.
    pub const fn fails(
        name: &'static str,
        dir: &'static str,
        options: &'static [&'static str],
        error: &'static str,
    ) -> Self {
        Self {
            name,
            dir,
            options,
            error: Some(error),
        }
    }
}

/// A plugin and its corpus.
pub struct Generator {
    /// The plugin's generator name, the `<name>` of `--plugin <name>=DIR` and `protoc-gen-<name>`.
    pub name: &'static str,
    /// The directory of `tests` that holds the corpus.
    pub corpus: &'static str,
    /// The environment variable that names the plugin's executable.
    pub variable: &'static str,
    pub cases: &'static [Case],
}

impl Generator {
    fn corpus(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join(self.corpus)
    }

    /// The plugin's executable, which [`Generator::variable`] names.
    fn plugin(&self) -> PathBuf {
        let variable = self.variable;
        let Some(plugin) = std::env::var_os(variable) else {
            panic!("{variable} names protoc-gen-{} to test", self.name);
        };
        PathBuf::from(plugin)
    }

    /// Generates `dir` of the corpus into `out` with the plugin and `options`, and returns the
    /// output with its stderr made the same wherever the plugin is (see [`Generator::stderr`]).
    fn generate(&self, plugin: &Path, dir: &str, options: &[&str], out: &Path) -> Output {
        let name = self.name;
        let mut command = Command::new(env!("CARGO_BIN_EXE_trevrpc"));
        command
            .current_dir(self.corpus().join(dir))
            .arg("generate")
            .arg("--plugin-path")
            .arg(format!("{name}={}", plugin.display()))
            .arg("--plugin")
            .arg(format!("{name}={}", out.display()));
        for option in options {
            command.arg("--plugin-opt").arg(format!("{name}:{option}"));
        }
        let mut output = command.arg(".").output().unwrap();
        output.stderr = self.stderr(&output.stderr, plugin).into_bytes();
        output
    }

    /// `stderr` with the plugin's path as `protoc-gen-<name>`, as `trevrpc` names a plugin that
    /// fails as it exits, and without the tracebacks a plugin in Python carries in its errors,
    /// which name the files of its installation.
    fn stderr(&self, stderr: &[u8], plugin: &Path) -> String {
        without_traceback(&String::from_utf8_lossy(stderr).replace(
            &plugin.display().to_string(),
            &format!("protoc-gen-{}", self.name),
        ))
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

    /// Checks the plugin's output for every case against `tests/<corpus>/expected`, or writes it
    /// there with `TREVRPC_BLESS` set.
    pub fn check_expected(&self) {
        let plugin = self.plugin();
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
            let output = self.generate(&plugin, case.dir, case.options, &out);
            self.check_outcome(case, &output);
            let files: BTreeMap<_, _> = read_tree(&out)
                .into_iter()
                .map(|(name, content)| (name, snapshot(content)))
                .collect();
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

    /// Checks that `trevrpc` refuses `tests/<corpus>/editions`, an editions file, for the plugin,
    /// whose responses declare no editions support. The error is `trevrpc`'s, not the plugin's,
    /// so it is no [`Case`].
    #[allow(dead_code, reason = "only the plugins with an editions corpus use it")]
    pub fn check_refuses_editions(&self) {
        let temp = tempfile::tempdir().unwrap();
        let output = self.generate(&self.plugin(), "editions", &[], &temp.path().join("out"));
        assert!(!output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!(
                "trevrpc: service.proto: is an editions file, but code generator {} hasn't been \
                 updated to support editions yet. Please ask the owner of this code generator to \
                 add support or switch back to proto2/proto3.\nnothing was written\n",
                self.name
            )
        );
    }
}

/// The expected form of a generated file: a file gpb generated as its first attribute, the
/// `-module` of a module or the `-ifndef` of a header, as the plugins name gpb's files, and gpb
/// alone writes the rest, which the runtimes' tests compile and run; any other file as it is.
fn snapshot(content: Vec<u8>) -> Vec<u8> {
    let text = String::from_utf8_lossy(&content);
    let mut lines = text.lines();
    if !lines
        .by_ref()
        .take_while(|line| line.starts_with("%%"))
        .any(|line| line.starts_with("%% Generated by gpb_compile version "))
    {
        return content;
    }
    let attribute = lines.find(|line| line.starts_with('-')).unwrap_or_default();
    format!("%% gpb's file, but for its name\n{attribute}\n").into_bytes()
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
