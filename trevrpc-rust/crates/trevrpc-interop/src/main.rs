//! Cross-runtime interop executable; see `interop/README.md` for the contract.
//!
//! ```text
//! trevrpc-interop-rust server --cert <pem> --key <pem> [--host 127.0.0.1] [--port 0]
//!                             [--web-root <dir>] [--dictionary <file>] [--connection-threads 0]
//! trevrpc-interop-rust client --addr <host:port> --ca <pem> [--server-name localhost]
//!                             [--transport quic|tcp|auto] [--tcp-addr <host:port>]
//!                             [--expect-transport quic|qmux] [--dictionary <file>]
//!                             [--scenarios <name,...>] [--early-addr <host:port>]
//! trevrpc-interop-rust bench --addr <host:port> [--tcp-addr <host:port>] --ca <pem>
//!                            [--server-name localhost] --transport quic|tcp
//!                            --scenario unary|server-stream|client-stream|bidi|
//!                                       unreliable-server-stream|unreliable-client-stream|
//!                                       paced|unreliable-paced|paced-bulk|paced-background|
//!                                       burst-stream|validation-unary|validation-client-stream|
//!                                       live|live-droppable|live-video|live-video-layers|
//!                                       live-video-urgent
//!                            [--size 64] [--concurrency 1] [--connections 1]
//!                            [--duration 5] [--warmup 1]
//!                            [--messages 100] [--rate 100] [--pause 1] [--metadata-size 0]
//!                            [--metadata-scope call|connection]
//!                            [--payload repeat|records]
//!                            [--compression none|dictionary|stream|stream-zstd|stream-dictionary]
//!                            [--dictionary <file>] [--min-quic-connections 1]
//!                            [--validation none|standard|cel] [--client-validation off|on]
//!                            [--slow-us 0] [--timeline-ms 0]
//! ```
//!
//! The `bench` subcommand follows `bench/README.md`.

#![forbid(unsafe_code)]

mod bench;
#[cfg(test)]
mod buffa_tests;
mod client;
mod connect;
mod early_data;
mod editions;
mod live;
mod proto;
mod records;
mod server;
mod validation;
#[cfg(test)]
mod validation_tests;

use std::collections::HashMap;
use std::error::Error;
use std::process::ExitCode;

type BoxError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let result = match args.next().as_deref() {
        Some("server") => parse_flags(
            args,
            &[
                "cert",
                "key",
                "host",
                "port",
                "web-root",
                "dictionary",
                "connection-threads",
            ],
        )
        .map(Command::Server),
        Some("client") => parse_flags(
            args,
            &[
                "addr",
                "ca",
                "server-name",
                "transport",
                "tcp-addr",
                "expect-transport",
                "dictionary",
                "scenarios",
                "early-addr",
            ],
        )
        .and_then(|flags| {
            client::selection(&flags).map(|selected| Command::Client(flags, selected))
        }),
        Some("bench") => parse_flags(
            args,
            &[
                "addr",
                "tcp-addr",
                "ca",
                "server-name",
                "transport",
                "scenario",
                "size",
                "concurrency",
                "connections",
                "duration",
                "warmup",
                "messages",
                "rate",
                "pause",
                "metadata-size",
                "metadata-scope",
                "payload",
                "compression",
                "dictionary",
                "min-quic-connections",
                "validation",
                "client-validation",
                "slow-us",
                "timeline-ms",
            ],
        )
        .map(Command::Bench),
        _ => Err("usage: trevrpc-interop-rust (server|client|bench) [--flag value]...".into()),
    };
    let command = match result {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };

    match command {
        Command::Server(flags) => match server::run(&flags).await {
            // The stdin reader runs on a blocking thread that cannot be cancelled, so a signal
            // shutdown would otherwise wait for stdin to close before the runtime drops.
            Ok(()) => std::process::exit(0),
            Err(error) => failure(&error),
        },
        Command::Client(flags, selected) => match client::run(&flags, selected.as_ref()).await {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(error) => failure(&error),
        },
        Command::Bench(flags) => match bench::run(&flags).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => failure(&error),
        },
    }
}

fn failure(error: &BoxError) -> ExitCode {
    eprintln!("error: {error}");
    ExitCode::FAILURE
}

enum Command {
    Server(Flags),
    Client(Flags, Option<client::Selection>),
    Bench(Flags),
}

/// Parsed `--name value` flags.
pub struct Flags(HashMap<&'static str, String>);

impl Flags {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// # Errors
    ///
    /// Returns an error when the flag was not passed.
    pub fn require(&self, name: &str) -> Result<&str, BoxError> {
        self.get(name)
            .ok_or_else(|| format!("missing required flag --{name}").into())
    }
}

fn parse_flags(
    mut args: impl Iterator<Item = String>,
    allowed: &[&'static str],
) -> Result<Flags, BoxError> {
    let mut flags = HashMap::new();
    while let Some(arg) = args.next() {
        let name = arg
            .strip_prefix("--")
            .and_then(|name| allowed.iter().find(|allowed| **allowed == name))
            .ok_or_else(|| format!("unknown argument {arg}"))?;
        let value = args
            .next()
            .ok_or_else(|| format!("flag --{name} needs a value"))?;
        flags.insert(*name, value);
    }
    Ok(Flags(flags))
}
