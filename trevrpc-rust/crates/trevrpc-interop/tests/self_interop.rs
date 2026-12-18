//! Runs the built `server`, `client` and `bench` subcommands against each other, checking the
//! command-line contracts in `interop/README.md` and `bench/README.md`.

// Test helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};

const BIN: &str = env!("CARGO_BIN_EXE_trevrpc-interop-rust");
/// How many benches the test binary runs at once, across all of its tests, which libtest runs in
/// parallel. Each keeps its workers busy for its whole window, so a few at once already fill a
/// small machine; beyond that, on a loaded one, windows complete no operation and paced messages
/// miss their deadline.
const BENCH_PARALLELISM: usize = 4;

/// The slots every bench run takes one of, in [`Server::bench`].
static BENCH_SLOTS: Slots = Slots::new(BENCH_PARALLELISM);

/// A counting semaphore: at most `limit` holders at once.
struct Slots {
    taken: Mutex<usize>,
    freed: Condvar,
    limit: usize,
}

impl Slots {
    const fn new(limit: usize) -> Self {
        Self {
            taken: Mutex::new(0),
            freed: Condvar::new(),
            limit,
        }
    }

    /// Waits for a free slot and holds it until the returned guard drops.
    fn take(&self) -> Slot<'_> {
        {
            let mut taken = self
                .freed
                .wait_while(self.taken.lock().unwrap(), |taken| *taken >= self.limit)
                .unwrap();
            *taken = taken.saturating_add(1);
        }
        Slot(self)
    }
}

/// A slot of [`Slots`], given back when dropped.
struct Slot<'a>(&'a Slots);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        {
            let mut taken = self.0.taken.lock().unwrap();
            *taken = taken.saturating_sub(1);
        }
        self.0.freed.notify_one();
    }
}
const SCENARIOS: [&str; 26] = [
    "unary",
    "unary-metadata",
    "unary-error",
    "unary-retry-delay",
    "unary-large",
    "client-stream",
    "server-stream",
    "server-stream-error",
    "bidi",
    "bidi-error",
    "unary-headers",
    "server-stream-headers",
    "unreliable",
    "droppable",
    "droppable-tagged",
    "compressed",
    "compressed-stream",
    "refused-stream",
    "compressed-plain",
    "connection-metadata",
    "validation",
    "transport",
    "priority",
    "priority-update",
    "editions",
    "early-data",
];

/// Writes the compression dictionary of the shared golden vectors into `dir`, as `interop/run.py`
/// does, and returns its path.
fn write_dictionary(dir: &std::path::Path) -> PathBuf {
    let hex = include_str!("../../../../testdata/zstd-golden-vectors.txt")
        .lines()
        .find_map(|line| line.strip_prefix("dict.d1.dictionary = "))
        .expect("the golden vectors have a dictionary");
    let dictionary: Vec<u8> = hex
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let path = dir.join("interop.dict");
    std::fs::write(&path, dictionary).unwrap();
    path
}

/// A running `server` subcommand with its certificate.
struct Server {
    process: Child,
    dir: PathBuf,
    cert: PathBuf,
    native: String,
    qmux: String,
}

impl Server {
    /// Starts a server that runs until its stdin closes, which `finish` or a drop does.
    fn start(name: &str) -> Self {
        Self::start_with(name, &[])
    }

    /// Starts a server like [`Server::start`] with `flags` added to its command line.
    fn start_with(name: &str, flags: &[&std::ffi::OsStr]) -> Self {
        let dir =
            std::env::temp_dir().join(format!("trevrpc-interop-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let cert_path = dir.join("cert.pem");
        let key_path = dir.join("key.pem");
        std::fs::write(&cert_path, cert.cert.pem()).unwrap();
        std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

        let mut process = Command::new(BIN)
            .arg("server")
            .arg("--cert")
            .arg(&cert_path)
            .arg("--key")
            .arg(&key_path)
            .args(flags)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ports = String::new();
        BufReader::new(process.stdout.take().expect("server stdout"))
            .read_line(&mut ports)
            .unwrap();
        assert!(ports.contains("\"http3\":") && ports.contains("\"webtransport\":"));
        let native = port(&ports, "native");
        let qmux = port(&ports, "qmux");
        Self {
            process,
            dir,
            cert: cert_path,
            native,
            qmux,
        }
    }

    /// Runs a subcommand against the server with the connection flags every client takes.
    fn run(&self, subcommand: &str, flags: &[&str]) -> Output {
        Command::new(BIN)
            .arg(subcommand)
            .arg("--addr")
            .arg(format!("127.0.0.1:{}", self.native))
            .arg("--tcp-addr")
            .arg(format!("127.0.0.1:{}", self.qmux))
            .arg("--ca")
            .arg(&self.cert)
            .args(flags)
            .output()
            .unwrap()
    }

    /// Runs `bench` against the server, retrying a run whose measured window saw no operation
    /// complete at all.
    ///
    /// The tests keep the windows short, a few tenths of a second, so on a machine saturated by
    /// other builds the workers may not finish a single call inside one. That says nothing about
    /// the code under test, unlike every other failure, which is returned at once. A bench that
    /// never completes an operation still fails: every attempt reports the same error.
    fn bench(&self, flags: &[&str]) -> Output {
        // Keep it in step with RETRIES in bench/run.py, the baseline smoke tests, the
        // trevrpc-interop bench tests and the Erlang bench tests.
        const RETRIES: usize = 2;
        let run = || {
            let _slot = BENCH_SLOTS.take();
            self.run("bench", flags)
        };
        for _ in 0..RETRIES {
            let output = run();
            let starved = !output.status.success()
                && String::from_utf8_lossy(&output.stderr)
                    .contains("no operation completed in the measured window (0 failed)");
            if !starved {
                return output;
            }
            eprintln!("bench {flags:?}: no operation completed in the window, retrying");
        }
        run()
    }

    /// Runs [`Server::bench`] for each of `cells` and returns their outputs in the same order.
    /// A bench spends most of its time waiting out its window, so the cells run at once, each over
    /// connections of its own, as far as [`BENCH_SLOTS`] lets them.
    fn bench_each(&self, cells: &[Vec<&str>]) -> Vec<Output> {
        let next = AtomicUsize::new(0);
        let outputs: Vec<OnceLock<Output>> = cells.iter().map(|_| OnceLock::new()).collect();
        std::thread::scope(|scope| {
            for _ in 0..BENCH_PARALLELISM.min(cells.len()) {
                scope.spawn(|| {
                    loop {
                        let cell = next.fetch_add(1, Ordering::Relaxed);
                        let (Some(flags), Some(output)) = (cells.get(cell), outputs.get(cell))
                        else {
                            break;
                        };
                        let _ = output.set(self.bench(flags));
                    }
                });
            }
        });
        outputs
            .into_iter()
            .map(|output| output.into_inner().expect("every cell ran"))
            .collect()
    }

    /// Closes stdin to ask the server to shut down gracefully.
    fn finish(mut self) {
        drop(self.process.stdin.take());
        assert!(self.process.wait().unwrap().success());
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn port(line: &str, name: &str) -> String {
    line.split(&format!("\"{name}\":"))
        .nth(1)
        .and_then(|rest| rest.split([',', '}']).next())
        .unwrap_or_else(|| panic!("no {name} port in {line:?}"))
        .trim()
        .to_owned()
}

#[test]
fn rust_client_passes_every_scenario_against_rust_server() {
    let server = Server::start("client");
    let client = server.run("client", &[]);
    assert_passed(&client);
    server.finish();
}

/// Over `QMux` the client's channel reports `qmux`, and so does the server's `transport` answer.
#[test]
fn rust_client_passes_every_scenario_over_qmux() {
    let server = Server::start("client-qmux");
    let client = server.run(
        "client",
        &["--transport", "tcp", "--expect-transport", "qmux"],
    );
    assert_passed(&client);
    server.finish();
}

#[test]
fn every_scenario_passes_with_compression_on_both_sides() {
    let dir = std::env::temp_dir().join(format!("trevrpc-interop-{}-dict", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let dictionary = write_dictionary(&dir);
    let server = Server::start_with(
        "compressed",
        &["--dictionary".as_ref(), dictionary.as_os_str()],
    );
    let client = server.run("client", &["--dictionary", dictionary.to_str().unwrap()]);
    assert_passed(&client);
    server.finish();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Asserts that a client run passed every scenario.
fn assert_passed(client: &Output) {
    let report = String::from_utf8_lossy(&client.stdout);
    assert!(client.status.success(), "client failed:\n{report}");
    for scenario in SCENARIOS {
        assert!(
            report.lines().any(|line| line == format!("ok {scenario}")),
            "scenario {scenario} did not pass:\n{report}"
        );
    }
}

/// How far a run's messages may be from its operations times `per_op`. Operations count when they
/// finish inside the window, but the messages of the streaming scenarios that note them one by one
/// count when each moved. Each of `concurrency` workers has at most one operation straddling the
/// window's start, which counts in `ops` without the messages that moved before the window, and
/// one straddling its end, whose messages that moved inside count without an operation. Each
/// differs by fewer than `per_op`, in opposite directions, so a worker's messages are within
/// `per_op` of its operations times `per_op`. The other scenarios' messages move when their
/// operation finishes.
fn moved_tolerance(scenario: &str, concurrency: f64, per_op: f64) -> f64 {
    if matches!(
        scenario,
        "server-stream"
            | "client-stream"
            | "validation-client-stream"
            | "unreliable-server-stream"
            | "burst-stream"
    ) {
        concurrency * per_op
    } else {
        1e-9
    }
}

fn assert_close(actual: f64, expected: f64, tolerance: f64, json: &str) {
    assert!(
        (actual - expected).abs() <= tolerance,
        "{actual} is not within {tolerance} of {expected} in {json}"
    );
}

/// The number after `"name":` in a flat JSON line, searching the whole line.
fn number(json: &str, name: &str) -> f64 {
    json.split(&format!("\"{name}\":"))
        .nth(1)
        .and_then(|rest| rest.split([',', '}']).next())
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_else(|| panic!("no numeric {name} in {json}"))
}

#[test]
#[allow(clippy::too_many_lines)]
fn bench_reports_every_scenario_over_both_transports() {
    let server = Server::start("bench");
    let mut cells = Vec::new();
    for (transport, name, metadata_size) in [("quic", "quic", "0"), ("tcp", "qmux", "1024")] {
        for scenario in [
            "unary",
            "server-stream",
            "client-stream",
            "bidi",
            "unreliable-server-stream",
            "unreliable-client-stream",
            "paced",
            "unreliable-paced",
        ] {
            cells.push((transport, name, metadata_size, scenario));
        }
    }
    let flags: Vec<Vec<&str>> = cells
        .iter()
        .map(|&(transport, _, metadata_size, scenario)| {
            vec![
                "--transport",
                transport,
                "--scenario",
                scenario,
                "--size",
                "32",
                "--metadata-size",
                metadata_size,
                "--concurrency",
                "2",
                "--duration",
                "0.2",
                "--warmup",
                "0.05",
                "--messages",
                "5",
                "--rate",
                "1000",
            ]
        })
        .collect();
    for ((transport, name, metadata_size, scenario), output) in
        cells.into_iter().zip(server.bench_each(&flags))
    {
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{name} {scenario} failed: {stderr}"
        );
        let mut lines = stdout.lines();
        let json = lines.next().expect("one JSON line");
        assert!(lines.next().is_none(), "more than one line:\n{stdout}");

        assert!(
            json.contains(&format!("\"scenario\":\"{scenario}\"")),
            "{json}"
        );
        assert!(
            json.contains(&format!("\"transport\":\"{name}\"")),
            "{json}"
        );
        assert_close(number(json, "size"), 32.0, 1e-9, json);
        assert_close(
            number(json, "metadata_size"),
            metadata_size.parse().unwrap(),
            1e-9,
            json,
        );
        assert_close(number(json, "concurrency"), 2.0, 1e-9, json);
        assert_close(number(json, "duration_s"), 0.2, 1e-9, json);
        assert_close(number(json, "errors"), 0.0, 1e-9, json);
        let ops = number(json, "ops");
        assert!(ops > 0.0, "{json}");
        let per_op = if scenario.ends_with("stream") {
            5.0
        } else {
            1.0
        };
        let lost = number(json, "lost");
        if scenario.ends_with("paced") {
            // Each operation is one delivered message. Two workers at 1000 messages per
            // second schedule about 400 in the window, each either delivered or lost, and
            // a stream loses none.
            let msgs = number(json, "msgs");
            assert_close(msgs, ops, 1e-9, json);
            assert_close(msgs + lost, 400.0, 100.0, json);
            if transport == "tcp" || scenario == "paced" {
                assert_close(lost, 0.0, 1e-9, json);
            }
            assert_close(number(json, "rate"), 1000.0, 1e-9, json);
        } else if json.contains("\"rate\"") {
            panic!("only the paced scenarios report a rate: {json}");
        } else if json.contains("\"validation\"") || json.contains("client_validation") {
            panic!("only the validation scenarios report a validation: {json}");
        } else if scenario.starts_with("unreliable") && transport == "quic" {
            // Datagram messages may be lost, but each is either delivered or counted as lost.
            assert_close(
                number(json, "msgs") + lost,
                ops * per_op,
                moved_tolerance(scenario, 2.0, per_op),
                json,
            );
            assert!(number(json, "msgs") > 0.0, "{json}");
        } else {
            // Everything else is reliable, including unreliable methods over QMux.
            assert_close(
                number(json, "msgs"),
                ops * per_op,
                moved_tolerance(scenario, 2.0, per_op),
                json,
            );
            assert_close(lost, 0.0, 1e-9, json);
        }
        let msgs_per_sec = number(json, "msgs_per_sec");
        assert!(msgs_per_sec > 0.0, "{json}");
        assert!(number(json, "ops_per_sec") > 0.0, "{json}");
        // `bytes_per_sec` is `msgs_per_sec` times the size, up to rounding to one decimal.
        assert_close(
            number(json, "bytes_per_sec"),
            msgs_per_sec * 32.0,
            4.0,
            json,
        );
        let (p50, p90, p99, p999) = (
            number(json, "p50"),
            number(json, "p90"),
            number(json, "p99"),
            number(json, "p999"),
        );
        assert!(
            0.0 < p50 && p50 <= p90 && p90 <= p99 && p99 <= p999,
            "{json}"
        );
        // Only the QUIC connection exposes its wire statistics.
        assert_eq!(
            json.contains("wire_bytes_per_msg"),
            transport == "quic",
            "{json}"
        );
        if transport == "quic" {
            assert!(number(json, "wire_bytes_per_msg") > 0.0, "{json}");
        }
    }
    server.finish();
}

#[test]
fn bench_metadata_size_pads_every_call() {
    let server = Server::start("bench-metadata");
    let wire_bytes_per_msg = |metadata_size: &str, scope: &str| {
        let output = server.bench(&[
            "--transport",
            "quic",
            "--scenario",
            "unary",
            "--concurrency",
            "1",
            "--duration",
            "0.3",
            "--warmup",
            "0.05",
            "--metadata-size",
            metadata_size,
            "--metadata-scope",
            scope,
        ]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{metadata_size} {scope}: {stderr}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let json = stdout.lines().next().expect("one JSON line");
        assert_close(number(json, "errors"), 0.0, 1e-9, json);
        assert_close(
            number(json, "metadata_size"),
            metadata_size.parse().unwrap(),
            1e-9,
            json,
        );
        assert!(
            json.contains(&format!(r#""metadata_scope":"{scope}""#)),
            "{json}"
        );
        number(json, "wire_bytes_per_msg")
    };

    let bare = wire_bytes_per_msg("0", "call");
    let padded = wire_bytes_per_msg("2000", "call");
    let connection = wire_bytes_per_msg("2000", "connection");

    // The padding rides in every request, so each call sends at least its bytes more.
    assert!(
        padded - bare >= 2000.0,
        "wire bytes per message: {bare} bare, {padded} padded"
    );
    // As connection metadata, it crossed the connection before the measured window.
    assert!(
        connection - bare < 50.0,
        "wire bytes per message: {bare} bare, {connection} with connection metadata"
    );
    server.finish();
}

#[test]
fn bench_spreads_workers_over_connections() {
    let server = Server::start("bench-connections");
    for transport in ["quic", "tcp"] {
        let output = server.bench(&[
            "--transport",
            transport,
            "--scenario",
            "unary",
            "--concurrency",
            "6",
            "--connections",
            "3",
            "--duration",
            "0.3",
            "--warmup",
            "0.05",
        ]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{transport}: {stderr}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let json = stdout.lines().next().expect("one JSON line");
        assert_close(number(json, "connections"), 3.0, 1e-9, json);
        assert_close(number(json, "errors"), 0.0, 1e-9, json);
        assert!(number(json, "ops") > 0.0, "{json}");
    }
    server.finish();
}

/// The line `bench/run.py` runs a cell again on, which a configuration error does not print.
#[test]
fn bench_says_when_it_could_not_connect() {
    let dir = std::env::temp_dir().join(format!("trevrpc-interop-{}-closed", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert_path = dir.join("cert.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    // Nothing listens on the port once the listener is dropped.
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    for (addr, ca, want) in [
        (addr.as_str(), cert_path.clone(), true),
        (addr.as_str(), dir.join("missing.pem"), false),
        // An address without a port fails before the connect.
        ("127.0.0.1", cert_path, false),
    ] {
        let output = Command::new(BIN)
            .args(["bench", "--addr", addr, "--tcp-addr", addr, "--ca"])
            .arg(&ca)
            .args(["--transport", "tcp", "--scenario", "unary"])
            .args(["--duration", "0.2", "--warmup", "0"])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let last = stderr.trim().lines().last().unwrap_or_default();
        assert!(!output.status.success(), "bench connected to a closed port");
        assert_eq!(
            last.contains("could not connect"),
            want,
            "--addr {addr} --ca {}: last line {last:?}",
            ca.display()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bench_rejects_unusable_flags() {
    let server = Server::start("bench-flags");
    for flags in [
        &["--scenario", "nope"][..],
        &["--scenario", "unary", "--transport", "grpc"],
        &["--scenario", "unary", "--concurrency", "0"],
        &["--scenario", "unary", "--metadata-size", "-1"],
        &["--scenario", "unary", "--metadata-size", "lots"],
        // One byte over the 8 KiB metadata value limit.
        &["--scenario", "unary", "--metadata-size", "8193"],
        &["--scenario", "unary", "--metadata-scope", "stream"],
        &["--scenario", "unary", "--connections", "0"],
        &[
            "--scenario",
            "unary",
            "--concurrency",
            "2",
            "--connections",
            "3",
        ],
        &["--scenario", "unary", "--payload", "zeros"],
        &["--scenario", "unary", "--compression", "gzip"],
        // No compression runs on server-stream or the datagram scenarios.
        &["--scenario", "server-stream", "--compression", "stream"],
        &[
            "--scenario",
            "unreliable-client-stream",
            "--compression",
            "stream",
        ],
        &["--scenario", "unreliable-paced", "--compression", "stream"],
        &["--scenario", "unreliable-paced", "--rate", "0"],
        &["--scenario", "unreliable-paced", "--rate", "-5"],
        // The dictionary modes need --dictionary, and only they take it.
        &["--scenario", "bidi", "--compression", "dictionary"],
        &["--scenario", "bidi", "--dictionary", "none.dict"],
        &["--scenario", "validation-unary", "--validation", "nope"],
        // --validation picks the request type of the validation scenarios only.
        &["--scenario", "unary", "--validation", "cel"],
        // --client-validation is on or off, and on runs the validation scenarios only.
        &[
            "--scenario",
            "validation-unary",
            "--client-validation",
            "yes",
        ],
        &["--scenario", "unary", "--client-validation", "on"],
        &["--scenario", "paced", "--client-validation", "on"],
        // The pause between bursts is a finite number of seconds, not negative, and the bursts
        // run without compression.
        &["--scenario", "burst-stream", "--pause", "-1"],
        &["--scenario", "burst-stream", "--pause", "inf"],
        &["--scenario", "burst-stream", "--pause", "NaN"],
        &["--scenario", "burst-stream", "--pause", "soon"],
        &["--scenario", "burst-stream", "--compression", "stream"],
        &["--scenario", "unary", "--slow-us", "-1"],
        &["--scenario", "unary", "--slow-us", "soon"],
        &["--scenario", "unary", "--timeline-ms", "-50"],
        &["--scenario", "unary", "--timeline-ms", "often"],
        // The live scenarios run the repeat payload without compression only, and their frames
        // are at most 4 MiB.
        &["--scenario", "live", "--payload", "records"],
        &["--scenario", "live-droppable", "--compression", "stream"],
        &["--scenario", "live-video", "--payload", "records"],
        &["--scenario", "live-video-layers", "--compression", "stream"],
        &["--scenario", "live", "--size", "4194305"],
        // The keyframes of the video scenarios are four times as large.
        &["--scenario", "live-video-urgent", "--size", "1048577"],
        &["--scenario", "live", "--rate", "0"],
        &[
            "--scenario",
            "validation-client-stream",
            "--compression",
            "stream",
        ],
    ] {
        let output = server.run("bench", flags);
        assert!(!output.status.success(), "{flags:?} should fail");
        assert!(output.stdout.is_empty(), "{flags:?} printed to stdout");
    }
    server.finish();
}

#[test]
fn bench_validation_scenarios_call_every_request_type() {
    let server = Server::start("bench-validation");
    for scenario in ["validation-unary", "validation-client-stream"] {
        for validation in ["none", "standard", "cel"] {
            let json = bench_json(
                &server,
                &["--scenario", scenario, "--validation", validation],
            );
            assert!(
                json.contains(&format!("\"scenario\":\"{scenario}\"")),
                "{json}"
            );
            assert!(
                json.contains(&format!("\"validation\":\"{validation}\"")),
                "{json}"
            );
            assert!(json.contains("\"client_validation\":\"off\""), "{json}");
            let per_op = if scenario.ends_with("stream") {
                5.0
            } else {
                1.0
            };
            assert_close(
                number(&json, "msgs"),
                number(&json, "ops") * per_op,
                moved_tolerance(scenario, 2.0, per_op),
                &json,
            );
        }
    }
    server.finish();
}

/// With `--client-validation on` the client checks every request against the rules of its rule
/// set before it sends it; the requests keep them, so the server answers all of them, and the
/// result says so.
#[test]
fn bench_validation_scenarios_check_requests_on_the_client() {
    let server = Server::start("bench-client-validation");
    for scenario in ["validation-unary", "validation-client-stream"] {
        for validation in ["none", "standard", "cel"] {
            let json = bench_json(
                &server,
                &[
                    "--scenario",
                    scenario,
                    "--validation",
                    validation,
                    "--client-validation",
                    "on",
                ],
            );
            assert!(
                json.contains(&format!(
                    "\"validation\":\"{validation}\",\"client_validation\":\"on\""
                )),
                "{json}"
            );
            assert_close(number(&json, "errors"), 0.0, 1e-9, &json);
            assert!(number(&json, "msgs") > 0.0, "{json}");
        }
    }
    server.finish();
}

/// `paced-bulk` and `paced-background` run the paced workers next to a bulk call on their
/// connection, over both transports, and report what `paced` does, without wire bytes, which the
/// bulk call would swamp.
#[test]
fn bench_runs_the_paced_scenarios_next_to_a_bulk_call() {
    let server = Server::start("bench-bulk");
    let cells: Vec<Vec<&str>> = ["quic", "tcp"]
        .into_iter()
        .flat_map(|transport| {
            ["paced-bulk", "paced-background"].map(|scenario| {
                vec![
                    "--transport",
                    transport,
                    "--scenario",
                    scenario,
                    "--rate",
                    "1000",
                ]
            })
        })
        .collect();
    for (flags, json) in cells.iter().zip(bench_json_each(&server, &cells)) {
        let scenario = flags[3];
        assert!(
            json.contains(&format!("\"scenario\":\"{scenario}\"")),
            "{json}"
        );
        // Each operation is one delivered message, and two workers at 1000 messages per second
        // schedule about 600 in the window, each either delivered or lost.
        let (msgs, lost) = (number(&json, "msgs"), number(&json, "lost"));
        assert_close(msgs, number(&json, "ops"), 1e-9, &json);
        assert_close(msgs + lost, 600.0, 150.0, &json);
        assert_close(number(&json, "rate"), 1000.0, 1e-9, &json);
        assert!(!json.contains("wire_bytes_per_msg"), "{json}");
        // A run whose bulk call never moved would pass for paced.
        assert!(number(&json, "bulk_msgs") >= 1.0, "{json}");
    }
    server.finish();
}

/// `burst-stream` keeps one `Echo.Bidi` stream per worker, asks for a burst of `--messages` echoes
/// with one request and rests for `--pause` between bursts, over both transports. Its bursts are
/// the operations and its echoes the messages, and only the time in bursts counts towards
/// `msgs_per_sec`: `msgs` over each worker's mean busy time, with the workers' `busy_s` summed.
#[test]
fn bench_runs_burst_stream_counting_only_the_time_in_bursts() {
    let server = Server::start("bench-burst");
    let cells: Vec<Vec<&str>> = ["quic", "tcp"]
        .into_iter()
        .map(|transport| {
            vec![
                "--transport",
                transport,
                "--scenario",
                "burst-stream",
                "--pause",
                "0.02",
                "--slow-us",
                "1",
            ]
        })
        .collect();
    for (flags, json) in cells.iter().zip(bench_json_each(&server, &cells)) {
        let (ops, msgs, duration) = (
            number(&json, "ops"),
            number(&json, "msgs"),
            number(&json, "duration_s"),
        );
        // Five echoes of 512 bytes a burst, two workers: a burst that straddles an edge of the
        // window moves some of its echoes outside it.
        assert_close(
            msgs,
            ops * 5.0,
            moved_tolerance("burst-stream", 2.0, 5.0),
            &json,
        );
        assert_close(number(&json, "lost"), 0.0, 1e-9, &json);
        assert_close(number(&json, "ops_per_sec"), ops / duration, 0.05, &json);
        assert_close(number(&json, "pause_s"), 0.02, 1e-9, &json);
        let busy = number(&json, "busy_s");
        assert!(0.0 < busy && busy < 2.0 * duration, "{json}");
        assert_close(
            number(&json, "msgs_per_sec"),
            msgs / (busy / 2.0),
            0.05,
            &json,
        );
        assert_close(
            number(&json, "bytes_per_sec"),
            number(&json, "msgs_per_sec") * 512.0,
            512.0 * 0.05,
            &json,
        );
        // One latency sample for every echo of the bursts that finished in the window, which a
        // threshold of a microsecond makes slow.
        assert_close(number(&json, "slow"), ops * 5.0, 1e-9, &json);
        let (p50, p99) = (number(&json, "p50"), number(&json, "p99"));
        assert!(0.0 < p50 && p50 <= p99, "{flags:?}: {json}");
        assert!(!json.contains(r#""rate""#), "{json}");
        assert_eq!(
            json.contains("wire_bytes_per_msg"),
            flags[1] == "quic",
            "{json}"
        );
    }
    // The other scenarios report neither.
    let json = bench_json(&server, &["--scenario", "unary", "--pause", "0.02"]);
    assert!(
        !json.contains("pause_s") && !json.contains("busy_s"),
        "{json}"
    );
    server.finish();
}

/// `live` and `live-droppable` call `LiveBench` for the whole run over both transports and report
/// the staleness of the newest frame: the frames that arrived are the operations and the messages,
/// there is a staleness sample for every millisecond of the window, and no wire bytes.
#[test]
fn bench_runs_the_live_scenarios() {
    let server = Server::start("bench-live");
    let cells: Vec<Vec<&str>> = ["quic", "tcp"]
        .into_iter()
        .flat_map(|transport| {
            ["live", "live-droppable"].map(|scenario| {
                vec![
                    "--transport",
                    transport,
                    "--scenario",
                    scenario,
                    "--size",
                    "2048",
                    "--rate",
                    "100",
                    "--concurrency",
                    "2",
                    "--duration",
                    "0.6",
                    "--warmup",
                    "0.1",
                    "--slow-us",
                    "1",
                    "--timeline-ms",
                    "200",
                ]
            })
        })
        .collect();
    for (flags, output) in cells.iter().zip(server.bench_each(&cells)) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{flags:?} failed: {stderr}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let json = stdout.lines().next().expect("one JSON line");
        let scenario = flags[3];
        assert!(
            json.contains(&format!("\"scenario\":\"{scenario}\"")),
            "{json}"
        );
        // Two workers at 100 frames per second for 0.6 s are due about 120 frames in the window.
        let (msgs, lost) = (number(json, "msgs"), number(json, "lost"));
        assert_close(msgs, number(json, "ops"), 1e-9, json);
        assert_close(msgs + lost, 120.0, 30.0, json);
        assert!(msgs >= 40.0, "{json}");
        assert_close(number(json, "errors"), 0.0, 1e-9, json);
        // `bytes_per_sec` is the frames' bytes over the window, rounded to one decimal; computing
        // it from `msgs_per_sec`, itself rounded, could be off by up to 0.05 times the size.
        assert_close(
            number(json, "bytes_per_sec"),
            msgs * 2048.0 / number(json, "duration_s"),
            0.05,
            json,
        );
        // A staleness sample for every millisecond of the window once a frame has arrived, every
        // one of them slower than a microsecond.
        assert!(
            number(json, "p50") > 0.0 && number(json, "p50") <= 600_000.0,
            "{json}"
        );
        assert!(number(json, "p999") >= number(json, "p50"), "{json}");
        assert!(number(json, "slow") >= 2.0 * 500.0, "{json}");
        assert!(!json.contains("wire_bytes_per_msg"), "{json}");
        assert_close(number(json, "rate"), 100.0, 1e-9, json);
        assert!(json.contains(r#""bucket_ms":200"#), "{json}");
    }
    server.finish();
}

/// The video scenarios call `DroppableFrames` with groups of pictures over both transports, and
/// report when each keyframe due in the window arrived next to the staleness, and how many never
/// did: a keyframe a second at 20 frames per second, so the window of a second after a warmup of
/// 0.1 s holds the one due at 1 s, which arrives, and `bytes_per_sec` counts the mean frame of the group, one of 20 four times as large.
#[test]
fn bench_runs_the_video_scenarios() {
    let server = Server::start("bench-video");
    let cells: Vec<Vec<&str>> = ["quic", "tcp"]
        .into_iter()
        .flat_map(|transport| {
            ["live-video", "live-video-layers", "live-video-urgent"].map(|scenario| {
                vec![
                    "--transport",
                    transport,
                    "--scenario",
                    scenario,
                    "--size",
                    "1000",
                    "--rate",
                    "20",
                    "--duration",
                    "1",
                    "--warmup",
                    "0.1",
                ]
            })
        })
        .collect();
    for (flags, output) in cells.iter().zip(server.bench_each(&cells)) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{flags:?} failed: {stderr}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let json = stdout.lines().next().expect("one JSON line");
        assert!(
            json.contains(&format!("\"scenario\":\"{}\"", flags[3])),
            "{json}"
        );
        assert_close(number(json, "errors"), 0.0, 1e-9, json);
        let msgs = number(json, "msgs");
        assert!((10.0..=25.0).contains(&msgs), "{json}");
        assert_close(
            number(json, "bytes_per_sec"),
            number(json, "msgs_per_sec") * 1000.0 * 23.0 / 20.0,
            0.05 * 1000.0 * 23.0 / 20.0,
            json,
        );
        // The staleness, then the latency of the keyframe: `number` finds the first of each name.
        let (latency, keyframe) = json
            .split_once(r#""keyframe_us":"#)
            .expect("a keyframe was due in the window");
        assert!(number(latency, "p50") > 0.0, "{json}");
        assert!(number(keyframe, "p50") > 0.0, "{json}");
        assert!(
            number(keyframe, "p999") >= number(keyframe, "p50"),
            "{json}"
        );
        assert_close(number(keyframe, "keyframes"), 1.0, 1e-9, json);
        assert_close(number(keyframe, "keyframes_lost"), 0.0, 1e-9, json);
        assert!(!json.contains("wire_bytes_per_msg"), "{json}");
    }
    server.finish();
}

/// Runs `bench` with `flags` and the records payload, and returns its JSON line.
fn bench_json(server: &Server, flags: &[&str]) -> String {
    bench_json_each(server, &[flags.to_vec()]).remove(0)
}

/// Runs the records bench with each of `cells` added to its flags, through [`Server::bench_each`],
/// and returns each result line once it has checked that the run completed operations and no
/// errors.
fn bench_json_each(server: &Server, cells: &[Vec<&str>]) -> Vec<String> {
    let args: Vec<Vec<&str>> = cells
        .iter()
        .map(|flags| {
            let mut args = vec![
                "--payload",
                "records",
                "--size",
                "512",
                "--concurrency",
                "2",
                "--duration",
                "0.3",
                "--warmup",
                "0.05",
                "--messages",
                "5",
            ];
            args.extend_from_slice(flags);
            args
        })
        .collect();
    cells
        .iter()
        .zip(server.bench_each(&args))
        .map(|(flags, output)| {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{flags:?} failed: {stderr}");
            let stdout = String::from_utf8(output.stdout).unwrap();
            let json = stdout.lines().next().expect("one JSON line").to_owned();
            assert_close(number(&json, "errors"), 0.0, 1e-9, &json);
            assert!(number(&json, "ops") > 0.0, "{json}");
            json
        })
        .collect()
}

/// `--slow-us` and `--timeline-ms` add their fields to the result, and only then. A threshold of
/// one microsecond is slower than any loopback call, so every counted operation is slow.
#[test]
fn bench_reports_slow_operations_and_a_delivery_timeline_on_request() {
    let server = Server::start("bench-timeline");
    let cells = ["unary", "server-stream", "paced", "unreliable-paced"].map(|scenario| {
        vec![
            "--scenario",
            scenario,
            "--slow-us",
            "1",
            "--timeline-ms",
            "100",
            "--duration",
            "0.45",
        ]
    });
    for (cell, json) in cells.iter().zip(bench_json_each(&server, &cells)) {
        assert_close(number(&json, "slow"), number(&json, "ops"), 1e-9, &json);
        let (_, timeline) = json
            .split_once(r#""timeline":{"start_unix_us":"#)
            .expect(&json);
        let (start, rest) = timeline
            .split_once(r#","bucket_ms":100,"msgs":["#)
            .expect(&json);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros();
        let start: u128 = start.parse().unwrap();
        assert!(now.abs_diff(start) < 60_000_000, "{json}");
        let (buckets, _) = rest.split_once("]}").expect(&json);
        let buckets: Vec<u64> = buckets.split(',').map(|n| n.parse().unwrap()).collect();
        // ceil(450 / 100) buckets, and messages delivered in the window land in them.
        assert_eq!(buckets.len(), 5, "{cell:?}: {json}");
        assert!(buckets.iter().sum::<u64>() > 0, "{cell:?}: {json}");
    }

    let json = bench_json(&server, &["--scenario", "unary"]);
    assert!(
        !json.contains("slow") && !json.contains("timeline"),
        "{json}"
    );
    server.finish();
}

#[test]
fn bench_runs_every_compression_mode_with_the_records_payload() {
    let dir = std::env::temp_dir().join(format!("trevrpc-bench-dict-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let dictionary = write_dictionary(&dir);
    let server = Server::start_with(
        "bench-compression",
        &["--dictionary".as_ref(), dictionary.as_os_str()],
    );
    let dictionary = dictionary.to_str().unwrap();
    let mut compressions = Vec::new();
    let mut cells = Vec::new();
    for transport in ["quic", "tcp"] {
        for compression in ["none", "dictionary", "stream", "stream-dictionary"] {
            for scenario in ["unary", "client-stream", "bidi"] {
                let mut flags = vec![
                    "--transport",
                    transport,
                    "--scenario",
                    scenario,
                    "--compression",
                    compression,
                ];
                if compression.ends_with("dictionary") {
                    flags.extend(["--dictionary", dictionary]);
                }
                compressions.push(compression);
                cells.push(flags);
            }
        }
    }
    for (compression, json) in compressions
        .into_iter()
        .zip(bench_json_each(&server, &cells))
    {
        assert!(json.contains(r#""payload":"records""#), "{json}");
        assert!(
            json.contains(&format!(r#""compression":"{compression}""#)),
            "{json}"
        );
    }

    // Each records message differs, but their keys and values repeat, which a stream context
    // learns: it carries far fewer bytes than the plain messages.
    let wire: Vec<f64> = bench_json_each(
        &server,
        &["none", "stream"].map(|compression| {
            vec![
                "--transport",
                "quic",
                "--scenario",
                "bidi",
                "--compression",
                compression,
            ]
        }),
    )
    .iter()
    .map(|json| number(json, "wire_bytes_per_msg"))
    .collect();
    let [plain, stream] = wire[..] else {
        panic!("one result per cell, got {wire:?}")
    };
    assert!(
        stream < plain * 0.6,
        "wire bytes per round trip: {plain} plain, {stream} stream-compressed"
    );
    server.finish();
    let _ = std::fs::remove_dir_all(&dir);
}
