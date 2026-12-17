//! `--version`, which the trevrpc CLI runs to check an installed generator against the version a
//! project pins.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::expect_used)]

use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn version_flag_prints_the_crate_version_without_reading_stdin() {
    // Stdin stays open and empty until the plugin exits: reading it would block until the wait
    // below gives up.
    let mut child = Command::new(env!("CARGO_BIN_EXE_protoc-gen-trevrpc-rust"))
        .arg("--version")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("run the plugin");
    let stdin = child.stdin.take();
    // The helper thread blocks until the plugin exits; the timeout is only a backstop.
    let (exited, exit) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = exited.send(child.wait_with_output());
    });
    let output = exit
        .recv_timeout(Duration::from_secs(30))
        .expect("--version did not exit")
        .expect("read the plugin's output");
    drop(stdin);

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 output");
    assert_eq!(
        stdout,
        format!("protoc-gen-trevrpc-rust {}\n", env!("CARGO_PKG_VERSION"))
    );
}
