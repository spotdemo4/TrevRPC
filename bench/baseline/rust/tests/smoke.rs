//! Runs the executable as `bench/run.py` does: its `server`, and its `bench` client against it in
//! every scenario over both transports, checking the result lines.

use std::io::{BufRead, BufReader, Write as _};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::time::{Duration, Instant};

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_trevrpc-bench-baseline-rust");
const TRANSPORTS: [&str; 2] = ["grpc", "connect"];
const SCENARIOS: [&str; 4] = ["unary", "server-stream", "client-stream", "bidi"];
/// How many more times a run in which no operation completed runs, as `run.py`'s `RETRIES`: a
/// short window on a busy machine may not fit a single call.
const RETRIES: usize = 2;

/// A CA and a certificate it issues for localhost, as `run.py` makes them: rustls rejects a CA
/// certificate as a server's identity.
struct Certificates {
    dir: PathBuf,
}

impl Certificates {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "trevrpc-bench-baseline-rust-{}-{name}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
        std::fs::write(dir.join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> String {
        self.dir.join(name).to_string_lossy().into_owned()
    }
}

impl Drop for Certificates {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Server {
    process: Child,
    stdin: Option<ChildStdin>,
    ports: serde_json::Map<String, Value>,
    certificates: Certificates,
}

impl Server {
    fn start(name: &str) -> Self {
        let certificates = Certificates::new(name);
        let mut process = Command::new(BIN)
            .args(["server", "--cert", &certificates.path("cert.pem")])
            .args(["--key", &certificates.path("key.pem")])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports = match serde_json::from_str(&line) {
            Ok(Value::Object(ports)) => ports,
            other => panic!("port line {line:?} is not an object: {other:?}"),
        };
        let stdin = process.stdin.take();
        Self {
            process,
            stdin,
            ports,
            certificates,
        }
    }

    fn addr(&self, transport: &str) -> String {
        format!("127.0.0.1:{}", self.ports[transport])
    }

    /// Runs `bench` against the server's port for the transport, again up to `RETRIES` times when
    /// no operation completed, and returns its result line.
    fn bench(&self, transport: &str, args: &[&str]) -> Value {
        let addr = self.addr(transport);
        let ca = self.certificates.path("ca.pem");
        for _ in 0..=RETRIES {
            let output = Command::new(BIN)
                .args([
                    "bench",
                    "--addr",
                    &addr,
                    "--ca",
                    &ca,
                    "--transport",
                    transport,
                ])
                .args(args)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            if stderr.contains("no operation completed") {
                continue;
            }
            assert!(output.status.success(), "bench {args:?} failed: {stderr}");
            return serde_json::from_slice(&output.stdout).unwrap();
        }
        panic!(
            "bench {args:?} completed no operation in {} runs",
            RETRIES + 1
        );
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn server_prints_its_two_ports_and_exits_on_stdin_eof() {
    let mut server = Server::start("eof");
    let mut names: Vec<_> = server.ports.keys().cloned().collect();
    names.sort();
    assert_eq!(names, ["connect", "grpc"]);
    let mut stdin = server.stdin.take().unwrap();
    stdin.flush().unwrap();
    drop(stdin);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.process.try_wait().unwrap() {
            assert!(status.success(), "server exited with {status}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not exit after stdin EOF"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn check(line: &Value, transport: &str, scenario: &str, concurrency: u64) {
    assert_eq!(line["transport"], transport, "{line}");
    assert_eq!(line["scenario"], scenario, "{line}");
    assert_eq!(line["concurrency"], concurrency, "{line}");
    assert_eq!(line["errors"], 0, "{line}");
    assert!(line["msgs"].as_u64().unwrap() > 0, "{line}");
    assert!(line["msgs_per_sec"].as_f64().unwrap() > 0.0, "{line}");
    assert!(line["wire_bytes_per_msg"].as_f64().unwrap() > 0.0, "{line}");
    if line["ops"].as_u64().unwrap() > 0 {
        for percentile in ["p50", "p90", "p99", "p999"] {
            assert!(
                line["latency_us"][percentile].as_f64().unwrap() > 0.0,
                "{line}"
            );
        }
    }
    assert!(line.get("slow").is_none(), "{line}");
    assert!(line.get("timeline").is_none(), "{line}");
}

#[test]
fn bench_runs_every_scenario_over_both_transports() {
    let server = Server::start("scenarios");
    for transport in TRANSPORTS {
        for scenario in SCENARIOS {
            for concurrency in [1, 4] {
                let workers = concurrency.to_string();
                let line = server.bench(
                    transport,
                    &[
                        "--scenario",
                        scenario,
                        "--size",
                        "64",
                        "--concurrency",
                        &workers,
                        "--messages",
                        "10",
                        "--metadata-size",
                        "100",
                        "--duration",
                        "0.3",
                        "--warmup",
                        "0.05",
                    ],
                );
                check(&line, transport, scenario, concurrency);
                assert_eq!(line["metadata_size"], 100, "{line}");
            }
        }
    }
}

/// 64 Connect client streams of 100 small messages, each message a DATA frame of its own, which
/// the server must hold unread without h2 closing the connection for too many small DATA frames,
/// as it did with connect-rust's adaptive window (see `CONNECT_CONNECTION_WINDOW` in server.rs).
#[test]
fn connect_server_takes_many_client_streams_of_small_messages() {
    let server = Server::start("small-frames");
    let line = server.bench(
        "connect",
        &[
            "--scenario",
            "client-stream",
            "--size",
            "64",
            "--concurrency",
            "64",
            "--messages",
            "100",
            "--duration",
            "0.5",
            "--warmup",
            "0.1",
        ],
    );
    check(&line, "connect", "client-stream", 64);
}

#[test]
fn bench_compresses_records_in_every_mode() {
    let server = Server::start("compression");
    for transport in TRANSPORTS {
        let mut wire = Vec::new();
        for compression in ["none", "gzip", "zstd"] {
            let line = server.bench(
                transport,
                &[
                    "--scenario",
                    "bidi",
                    "--size",
                    "1024",
                    "--concurrency",
                    "2",
                    "--payload",
                    "records",
                    "--compression",
                    compression,
                    "--duration",
                    "0.3",
                    "--warmup",
                    "0.05",
                ],
            );
            check(&line, transport, "bidi", 2);
            assert_eq!(line["compression"], compression, "{line}");
            assert_eq!(line["payload"], "records", "{line}");
            wire.push(line["wire_bytes_per_msg"].as_f64().unwrap());
        }
        // Both directions of every round trip are compressed.
        assert!(
            wire[1] < wire[0] * 0.75 && wire[2] < wire[0] * 0.75,
            "{transport}: {wire:?}"
        );
    }
}

#[test]
fn bench_reports_slow_and_timeline_when_asked() {
    let server = Server::start("options");
    for transport in TRANSPORTS {
        let line = server.bench(
            transport,
            &[
                "--scenario",
                "unary",
                "--duration",
                "0.3",
                "--warmup",
                "0.05",
                "--slow-us",
                "1",
                "--timeline-ms",
                "100",
            ],
        );
        assert_eq!(line["slow"], line["ops"], "{line}");
        let timeline = &line["timeline"];
        assert_eq!(timeline["bucket_ms"], 100, "{line}");
        assert_eq!(timeline["msgs"].as_array().unwrap().len(), 3, "{line}");
        let counted: u64 = timeline["msgs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|count| count.as_u64().unwrap())
            .sum();
        assert_eq!(counted, line["msgs"].as_u64().unwrap(), "{line}");
    }
}

#[test]
fn bench_says_when_it_could_not_connect() {
    let certificates = Certificates::new("unconnected");
    // A port nothing listens on: bind one, then close it.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for transport in TRANSPORTS {
        let output = Command::new(BIN)
            .args(["bench", "--addr", &format!("127.0.0.1:{port}")])
            .args([
                "--ca",
                &certificates.path("ca.pem"),
                "--transport",
                transport,
            ])
            .args(["--scenario", "unary"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("could not connect"), "{stderr}");
    }
}

#[test]
fn bench_refuses_what_it_does_not_run() {
    for args in [
        &["--transport", "quic", "--scenario", "unary"][..],
        &["--scenario", "paced"],
        &["--scenario", "unary", "--metadata-size", "9000"],
        &["--scenario", "unary", "--compression", "dictionary"],
        &["--scenario", "server-stream", "--compression", "gzip"],
        &["--scenario", "unary", "--slow-us", "-1"],
    ] {
        let output = Command::new(BIN)
            .args(["bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem"])
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?} ran");
    }
    let output = Command::new(BIN).output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("server|bench"));
}
