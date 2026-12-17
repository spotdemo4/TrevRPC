//! `--version`, which the trevrpc CLI runs to check an installed generator against the version a
//! project pins.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::expect_used)]

use std::process::{Command, Stdio};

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
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while child.try_wait().expect("wait for the plugin").is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "--version did not exit"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(stdin);
    let output = child.wait_with_output().expect("read the plugin's output");

    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 output");
    assert_eq!(
        stdout,
        format!("protoc-gen-trevrpc-rust {}\n", env!("CARGO_PKG_VERSION"))
    );
}
