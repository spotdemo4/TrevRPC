//! `trevrpc-bench-baseline-rust`: the tonic and connect-rust baselines of TrevRPC's load
//! benchmarks (see `README.md`). Its `server` subcommand serves the interop Echo service over gRPC
//! with tonic and over the Connect protocol with connect-rust (both HTTP/2 over TLS), and its
//! `bench` subcommand is a load client with the same flags and JSON output as the other bench
//! clients.

mod bench;
mod client;
mod flags;
mod payload;
mod proto;
mod server;
mod wire;

use std::process::ExitCode;

/// The error of every fallible step, printed once by `main`.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

const USAGE: &str = "usage: trevrpc-bench-baseline-rust server|bench [flags]";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => return fail(&err.into()),
    };
    match runtime.block_on(run(&args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => fail(&err),
    }
}

fn fail(err: &BoxError) -> ExitCode {
    eprintln!("trevrpc-bench-baseline-rust: {}", error_chain(err.as_ref()));
    ExitCode::FAILURE
}

async fn run(args: &[String]) -> Result<(), BoxError> {
    let Some((command, rest)) = args.split_first() else {
        return Err(USAGE.into());
    };
    match command.as_str() {
        "server" => server::run(&server::Config::parse(rest)?).await,
        "bench" => {
            let config = bench::Config::parse(rest)?;
            let result = tokio::select! {
                result = bench::run(&config) => result?,
                () = interrupted() => return Err("interrupted".into()),
            };
            let line = serde_json::to_string(&result)?;
            println!("{line}");
            Ok(())
        }
        other => Err(format!("unknown subcommand {other:?}\n{USAGE}").into()),
    }
}

/// Resolves on SIGINT or SIGTERM.
pub async fn interrupted() {
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = terminate => {}
    }
}

/// rustls' default crypto provider, aws-lc-rs, which tonic's TLS uses too.
pub fn crypto_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// An error and its sources, as `error: source: source`, since tonic's and hyper's errors say
/// little without their sources.
pub fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        let next = err.to_string();
        if !text.ends_with(&next) {
            text.push_str(": ");
            text.push_str(&next);
        }
        source = err.source();
    }
    text
}
