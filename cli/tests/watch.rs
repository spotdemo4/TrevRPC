//! Runs `trevrpc watch` and changes the files it watches.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

/// Long enough for a loaded machine: a run takes milliseconds.
const PATIENCE: Duration = Duration::from_mins(1);

/// A running `trevrpc watch`, killed when dropped, and the lines it prints to stderr.
struct Watch {
    child: Child,
    lines: Receiver<String>,
    seen: Vec<String>,
    /// The index in `seen` after the line [`Watch::wait_for_line`] found last.
    cursor: usize,
}

impl Watch {
    fn start(dir: &Path, args: &[&str]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_trevrpc"))
            .arg("watch")
            .args(args)
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = child.stderr.take().unwrap();
        let (sender, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
            cursor: 0,
        }
    }

    /// Waits for a line that contains `text`, after the line it found before.
    fn wait_for_line(&mut self, text: &str) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(found) = self.seen[self.cursor..]
                .iter()
                .position(|line| line.contains(text))
            {
                self.cursor += found + 1;
                return;
            }
            self.receive(deadline, &format!("no line with {text:?}"));
        }
    }

    /// Waits for `runs` runs or more, and for the last to finish: for trevrpc to be watching for
    /// changes after each run it printed. Returns how many it printed.
    fn wait_until_idle(&mut self, runs: usize) -> usize {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let count = |text: &str| self.seen.iter().filter(|line| line.contains(text)).count();
            let (generated, watching) = (count("generated in"), count("watching for changes"));
            if generated >= runs && watching == generated {
                return generated;
            }
            self.receive(deadline, &format!("never idle after {runs} runs"));
        }
    }

    /// Adds the next line to `seen`, failing with `failure` once `deadline` passes.
    fn receive(&mut self, deadline: Instant, failure: &str) {
        let left = deadline.saturating_duration_since(Instant::now());
        match self.lines.recv_timeout(left) {
            Ok(line) => self.seen.push(line),
            Err(error) => panic!(
                "{failure} ({error}); trevrpc printed:\n{}",
                self.seen.join("\n")
            ),
        }
    }

    /// Waits for the file at `path` to hold `text`.
    fn wait_for_content(&mut self, path: &Path, text: &str) {
        let deadline = Instant::now() + PATIENCE;
        while !fs::read(path).is_ok_and(|content| {
            content
                .windows(text.len())
                .any(|window| window == text.as_bytes())
        }) {
            // What it printed, for the failure.
            self.seen.extend(self.lines.try_iter());
            assert!(
                Instant::now() < deadline,
                "{} never held {text:?}; trevrpc printed:\n{}",
                path.display(),
                self.seen.join("\n")
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn message(name: &str) -> String {
    format!("syntax = \"proto3\";\npackage watched;\nmessage {name} {{}}\n")
}

#[test]
fn changes_to_the_protos_and_the_settings_generate_again() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::create_dir(dir.join("proto")).unwrap();
    fs::write(dir.join("proto/a.proto"), message("First")).unwrap();
    fs::write(
        dir.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndescriptor_set_out = \"out.pb\"\n",
    )
    .unwrap();
    let out = dir.join("out.pb");

    let mut watch = Watch::start(dir, &[]);
    watch.wait_for_line("watching for changes");
    watch.wait_for_content(&out, "First");

    fs::write(dir.join("proto/a.proto"), message("Second")).unwrap();
    watch.wait_for_content(&out, "Second");

    // A proto that doesn't compile writes nothing, and the watch goes on.
    fs::write(dir.join("proto/a.proto"), "syntax = \"proto3\";\nmessage {").unwrap();
    watch.wait_for_line("failed to compile the protos");
    watch.wait_for_line("watching for changes");
    assert!(fs::read_to_string(&out).unwrap().contains("Second"));
    fs::write(dir.join("proto/a.proto"), message("Third")).unwrap();
    watch.wait_for_content(&out, "Third");

    // A new directory of the inputs is watched too.
    fs::create_dir(dir.join("proto/nested")).unwrap();
    fs::write(dir.join("proto/nested/b.proto"), message("Nested")).unwrap();
    watch.wait_for_content(&out, "Nested");

    // As an editor saves: a new file renamed over the old.
    fs::write(dir.join("proto/a.proto.tmp"), message("Renamed")).unwrap();
    fs::rename(dir.join("proto/a.proto.tmp"), dir.join("proto/a.proto")).unwrap();
    watch.wait_for_content(&out, "Renamed");

    // trevrpc.toml loads again.
    fs::write(
        dir.join("trevrpc.toml"),
        "inputs = [\"proto\"]\ndescriptor_set_out = \"moved.pb\"\n",
    )
    .unwrap();
    watch.wait_for_content(&dir.join("moved.pb"), "Renamed");
}

#[test]
fn the_imports_of_input_files_are_watched() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::create_dir(dir.join("lib")).unwrap();
    fs::write(
        dir.join("lib/lib.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage Before {}\n",
    )
    .unwrap();
    fs::write(
        dir.join("app.proto"),
        "syntax = \"proto3\";\npackage app;\nimport \"lib/lib.proto\";\nmessage App {}\n",
    )
    .unwrap();
    let out = dir.join("out.pb");

    let mut watch = Watch::start(
        dir,
        &["--no-config", "--descriptor-set-out", "out.pb", "app.proto"],
    );
    watch.wait_for_line("watching for changes");
    watch.wait_for_content(&out, "Before");

    // lib is neither an input nor an include: it is watched as the directory of an import.
    fs::write(
        dir.join("lib/lib.proto"),
        "syntax = \"proto3\";\npackage lib;\nmessage After {}\n",
    )
    .unwrap();
    watch.wait_for_content(&out, "After");
}

#[test]
fn directories_moved_in_and_out_generate_again() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::create_dir_all(dir.join("proto")).unwrap();
    fs::create_dir_all(dir.join("away/v2")).unwrap();
    fs::write(dir.join("proto/a.proto"), message("Stays")).unwrap();
    fs::write(dir.join("away/v2/b.proto"), message("Moves")).unwrap();

    // The output directory is in the watched one, and its files don't start another run.
    let mut watch = Watch::start(
        dir,
        &[
            "--no-config",
            "--descriptor-set-out",
            "proto/gen/out.pb",
            "proto",
        ],
    );
    let out = dir.join("proto/gen/out.pb");
    watch.wait_for_line("watching for changes");
    watch.wait_for_content(&out, "Stays");

    fs::rename(dir.join("away/v2"), dir.join("proto/v2")).unwrap();
    watch.wait_for_content(&out, "Moves");
    fs::rename(dir.join("proto/v2"), dir.join("away/v2")).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while fs::read_to_string(&out).unwrap().contains("Moves") {
        assert!(Instant::now() < deadline, "the moved directory stayed");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Runs one at a time, so a run that the moves or the output started comes before the run of
    // this edit, whose output shows that it ran.
    fs::write(dir.join("proto/a.proto"), message("Sentinel")).unwrap();
    watch.wait_for_content(&out, "Sentinel");
    // One run for the start, one for each move, and one for the edit.
    let runs = watch.wait_until_idle(4);
    assert_eq!(runs, 4, "{}", watch.seen.join("\n"));
}
