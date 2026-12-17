//! `bench`: the load client of the client contract in `bench/README.md`, measuring as the Go
//! baseline does (`bench/baseline/go/bench.go`). Every worker shares one connection and has one
//! call in flight; operations count when they finish inside the measured window, and streamed
//! messages when they move inside it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::BoxError;
use crate::client::{self, Bidi, Client};
use crate::flags::Flags;
use crate::payload::Payload;
use crate::wire::WireCounter;

/// How long after the measured window a call may still run before the run gives up on it.
const DRAIN_GRACE: Duration = Duration::from_secs(10);
/// How long opening a worker's `bidi` call before the run may take; one that does not open in
/// time opens again on the worker's first operation.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// Keeps a worker from spinning when every call fails.
const ERROR_BACKOFF: Duration = Duration::from_millis(1);
/// The largest `--metadata-size`, the largest value TrevRPC metadata allows, so every runtime
/// accepts the same sizes.
const MAX_METADATA_SIZE: usize = 8 * 1024;

const TRANSPORTS: [&str; 2] = ["grpc", "connect"];
const SCENARIOS: [&str; 4] = ["unary", "server-stream", "client-stream", "bidi"];
/// The `--compression` modes, each of which compresses every message on its own, which is all
/// gRPC and Connect offer, and the scenarios they run.
const COMPRESSIONS: [&str; 3] = ["none", "gzip", "zstd"];
const COMPRESSED_SCENARIOS: [&str; 3] = ["unary", "client-stream", "bidi"];

pub struct Config {
    pub addr: String,
    pub ca: String,
    pub server_name: String,
    pub transport: String,
    scenario: String,
    size: usize,
    concurrency: usize,
    messages: usize,
    pub metadata_size: usize,
    duration: Duration,
    warmup: Duration,
    payload: String,
    pub compression: String,
    /// `--slow-us`: the latency above which an operation counts as slow, or zero for none.
    slow: Duration,
    /// `--timeline-ms`: the width of the timeline's intervals, or zero for no timeline.
    timeline: Duration,
}

impl Config {
    pub fn parse(args: &[String]) -> Result<Self, BoxError> {
        let flags = Flags::parse(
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
                "duration",
                "warmup",
                "messages",
                "metadata-size",
                "payload",
                "compression",
                "slow-us",
                "timeline-ms",
            ],
        )?;
        let duration: f64 = flags.number("duration", 5.0)?;
        let warmup: f64 = flags.number("warmup", 1.0)?;
        if !(duration > 0.0 && warmup >= 0.0 && duration.is_finite() && warmup.is_finite()) {
            return Err("--duration must be > 0 and --warmup >= 0".into());
        }
        let size: i64 = flags.number("size", 64)?;
        let concurrency: i64 = flags.number("concurrency", 1)?;
        let messages: i64 = flags.number("messages", 100)?;
        if size < 0 || concurrency < 1 || messages < 1 {
            return Err("--size must be >= 0, --concurrency and --messages >= 1".into());
        }
        let metadata_size: i64 = flags.number("metadata-size", 0)?;
        if !(0..=i64::try_from(MAX_METADATA_SIZE)?).contains(&metadata_size) {
            return Err(
                format!("--metadata-size must be between 0 and {MAX_METADATA_SIZE}").into(),
            );
        }
        let slow_us: i64 = flags.number("slow-us", 0)?;
        let timeline_ms: i64 = flags.number("timeline-ms", 0)?;
        if slow_us < 0 || timeline_ms < 0 {
            return Err("--slow-us and --timeline-ms must be >= 0".into());
        }
        let config = Self {
            addr: flags.string("addr", ""),
            ca: flags.string("ca", ""),
            server_name: flags.string("server-name", "localhost"),
            transport: flags.string("transport", "grpc"),
            scenario: flags.string("scenario", ""),
            size: usize::try_from(size)?,
            concurrency: usize::try_from(concurrency)?,
            messages: usize::try_from(messages)?,
            metadata_size: usize::try_from(metadata_size)?,
            duration: Duration::from_secs_f64(duration),
            warmup: Duration::from_secs_f64(warmup),
            payload: flags.string("payload", "repeat"),
            compression: flags.string("compression", "none"),
            slow: Duration::from_micros(u64::try_from(slow_us)?),
            timeline: Duration::from_millis(u64::try_from(timeline_ms)?),
        };
        if config.addr.is_empty() || config.ca.is_empty() {
            return Err("bench needs --addr and --ca".into());
        }
        if !TRANSPORTS.contains(&config.transport.as_str()) {
            return Err(format!(
                "unsupported --transport {:?} (this binary speaks {})",
                config.transport,
                TRANSPORTS.join(", ")
            )
            .into());
        }
        if !SCENARIOS.contains(&config.scenario.as_str()) {
            return Err(format!("--scenario must be one of {}", SCENARIOS.join(", ")).into());
        }
        if config.payload != "repeat" && config.payload != "records" {
            return Err(format!(
                "--payload must be repeat or records, not {:?}",
                config.payload
            )
            .into());
        }
        if !COMPRESSIONS.contains(&config.compression.as_str()) {
            return Err(format!("--compression must be one of {}", COMPRESSIONS.join(", ")).into());
        }
        if config.compression != "none" && !COMPRESSED_SCENARIOS.contains(&config.scenario.as_str())
        {
            return Err(format!(
                "--compression {} does not run the {} scenario",
                config.compression, config.scenario
            )
            .into());
        }
        Ok(config)
    }

    fn messages_u32(&self) -> u32 {
        u32::try_from(self.messages).unwrap_or(u32::MAX)
    }
}

/// The result line of the client contract.
#[derive(Serialize)]
pub struct BenchResult {
    scenario: String,
    transport: String,
    size: usize,
    metadata_size: usize,
    concurrency: usize,
    duration_s: f64,
    ops: u64,
    msgs: u64,
    errors: u64,
    ops_per_sec: f64,
    msgs_per_sec: f64,
    bytes_per_sec: f64,
    /// `None` when no operation finished inside the window.
    #[serde(skip_serializing_if = "Option::is_none")]
    latency_us: Option<LatencySummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wire_bytes_per_msg: Option<f64>,
    payload: String,
    compression: String,
    /// The measured operations slower than `--slow-us`, without it `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    slow: Option<u64>,
    /// The messages delivered in each interval of the window, without `--timeline-ms` `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    timeline: Option<TimelineResult>,
}

/// Latency percentiles, in microseconds.
#[derive(Serialize)]
struct LatencySummary {
    p50: f64,
    p90: f64,
    p99: f64,
    p999: f64,
}

#[derive(Serialize)]
struct TimelineResult {
    start_unix_us: u64,
    bucket_ms: u128,
    msgs: Vec<u64>,
}

/// Notes when each message of a worker's running operation moved: a server stream's response
/// when it was received, a client stream's request when the library took it. An operation that
/// carries one message notes none, and its message moves when it finishes.
pub struct Moments {
    delivered: Arc<AtomicU64>,
    times: Vec<Instant>,
}

impl Moments {
    /// Notes that a message moved now.
    pub fn moved(&mut self) {
        // Delivered before the time is read, so that a message that moves in the window is
        // delivered before the end sample.
        self.delivered.fetch_add(1, Ordering::Relaxed);
        self.times.push(Instant::now());
    }
}

/// One operation at a time on behalf of one worker.
pub trait Operation: Send {
    /// Runs one operation and returns how many messages it carried, noting in `moments` when
    /// each moved if it carried them one by one.
    fn run(&mut self, moments: &mut Moments) -> impl Future<Output = Result<u64, BoxError>> + Send;
}

/// A worker of one of the four scenarios.
enum Worker {
    Unary {
        client: Client,
        payload: Payload,
    },
    ServerStream {
        client: Client,
        payload: Payload,
        messages: u32,
    },
    ClientStream {
        client: Client,
        payload: Payload,
        messages: usize,
    },
    /// Keeps one call open for the whole run, reopening it only after an error.
    Bidi {
        client: Client,
        payload: Payload,
        call: Option<Bidi>,
        next: u32,
    },
}

fn check_size(got: usize, want: usize) -> Result<(), BoxError> {
    if got == want {
        Ok(())
    } else {
        Err(format!("response message is {got} bytes, want {want}").into())
    }
}

impl Worker {
    async fn new(client: Client, config: &Config, payload: Payload) -> Self {
        match config.scenario.as_str() {
            "unary" => Self::Unary { client, payload },
            "server-stream" => Self::ServerStream {
                client,
                payload,
                messages: config.messages_u32(),
            },
            "client-stream" => Self::ClientStream {
                client,
                payload,
                messages: config.messages,
            },
            _ => {
                // An error here surfaces on the first operation, which opens the call again.
                let call = tokio::time::timeout(OPEN_TIMEOUT, client.bidi())
                    .await
                    .ok()
                    .and_then(Result::ok);
                Self::Bidi {
                    client,
                    payload,
                    call,
                    next: 0,
                }
            }
        }
    }

    fn close(&mut self) {
        if let Self::Bidi {
            call: Some(call), ..
        } = self
        {
            call.close();
        }
    }
}

impl Operation for Worker {
    async fn run(&mut self, moments: &mut Moments) -> Result<u64, BoxError> {
        match self {
            Self::Unary { client, payload } => {
                let message = payload.next();
                let want = message.len();
                check_size(client.unary(message).await?.len, want)?;
                Ok(1)
            }
            Self::ServerStream {
                client,
                payload,
                messages,
            } => {
                let message = payload.next();
                let want = message.len();
                let mut responses = client.server_stream(message, *messages).await?;
                let mut received = 0_u32;
                while let Some(echo) = responses.next().await? {
                    check_size(echo.len, want)?;
                    received = received.saturating_add(1);
                    moments.moved();
                }
                if received != *messages {
                    return Err(format!("received {received} responses, want {messages}").into());
                }
                Ok(u64::from(received))
            }
            Self::ClientStream {
                client,
                payload,
                messages,
            } => {
                let (echo, sent) = client.client_stream(*messages, payload, moments).await?;
                check_size(echo.len, sent)?;
                if usize::try_from(echo.index)? != *messages {
                    return Err(
                        format!("server counted {} requests, want {messages}", echo.index).into(),
                    );
                }
                Ok(u64::try_from(*messages)?)
            }
            Self::Bidi {
                client,
                payload,
                call,
                next,
            } => {
                if call.is_none() {
                    *call = Some(client.bidi().await?);
                    *next = 0;
                }
                let Some(open) = call.as_mut() else {
                    return Err("no bidi call".into());
                };
                let message = payload.next();
                let want = message.len();
                let result = match open.round_trip(message).await {
                    Ok(echo) if echo.index != *next => {
                        Err(format!("echo index {}, want {next}", echo.index).into())
                    }
                    Ok(echo) => check_size(echo.len, want),
                    Err(err) => Err(err),
                };
                if result.is_err() {
                    *call = None;
                } else {
                    *next = next.wrapping_add(1);
                }
                result.map(|()| 1)
            }
        }
    }
}

/// Connects, runs the warmup and the measured window, and summarizes.
pub async fn run(config: &Config) -> Result<BenchResult, BoxError> {
    let (client, counter) = client::dial(config).await?;
    let mut workers = Vec::with_capacity(config.concurrency);
    for index in 0..config.concurrency {
        let payload = Payload::new(&config.payload, config.size, index);
        workers.push(Worker::new(client.clone(), config, payload).await);
    }

    let start = Instant::now();
    let unix_start = SystemTime::now();
    let window = Window {
        start: start + config.warmup,
        end: start + config.warmup + config.duration,
    };
    let sampler = Arc::new(WireSampler::new(counter, config.concurrency, window));
    let options = WorkerOptions {
        slow: config.slow,
        timeline: config.timeline,
    };
    let tasks: Vec<_> = workers
        .into_iter()
        .enumerate()
        .map(|(index, mut worker)| {
            let sampler = Arc::clone(&sampler);
            tokio::spawn(async move {
                let result = run_worker(&mut worker, &sampler, index, window, options).await;
                worker.close();
                result
            })
        })
        .collect();

    sleep_until(window.start).await;
    sampler.observe(Instant::now());
    sleep_until(window.end).await;
    sampler.observe(Instant::now());
    let mut results = Vec::with_capacity(tasks.len());
    for task in tasks {
        results.push(task.await?);
    }
    report_errors(&results);
    // The wall clock of the window's start, for the timeline.
    let unix_window_start = unix_start + config.warmup;
    summarize(config, &results, sampler.sample(), unix_window_start)
}

/// The measured window, `[start, end)`.
#[derive(Clone, Copy)]
struct Window {
    start: Instant,
    end: Instant,
}

impl Window {
    fn contains(&self, at: Instant) -> bool {
        at >= self.start && at < self.end
    }
}

/// The optional counts of a worker.
#[derive(Clone, Copy, Default)]
struct WorkerOptions {
    /// The latency above which a measured operation counts as slow, or zero for none.
    slow: Duration,
    /// The width of the timeline's intervals, or zero for no timeline.
    timeline: Duration,
}

/// The bytes the connection carried between two instants, and the messages the workers delivered
/// between the same two instants.
#[derive(Clone, Copy, Default)]
struct WireSample {
    bytes: u64,
    msgs: u64,
}

/// Samples the connection's byte total and the messages that moved at the start and at the end of
/// the measured window, so that the bytes are divided by the messages of the same interval.
/// Whoever first sees a boundary pass takes its sample: the main task when its timer fires, or a
/// worker about to start an operation.
struct WireSampler {
    counter: Arc<WireCounter>,
    delivered: Vec<Arc<AtomicU64>>,
    window: Window,
    at: [OnceLock<WireSample>; 2],
}

impl WireSampler {
    fn new(counter: Arc<WireCounter>, workers: usize, window: Window) -> Self {
        Self {
            counter,
            delivered: (0..workers).map(|_| Arc::default()).collect(),
            window,
            at: [OnceLock::new(), OnceLock::new()],
        }
    }

    /// Takes the sample of each boundary that has passed by `now`, unless it is already taken.
    /// The start sample is always taken before the end sample.
    fn observe(&self, now: Instant) {
        if now < self.window.start {
            return;
        }
        let [start, end] = &self.at;
        start.get_or_init(|| self.snapshot());
        if now >= self.window.end {
            end.get_or_init(|| self.snapshot());
        }
    }

    fn snapshot(&self) -> WireSample {
        WireSample {
            bytes: self.counter.total(),
            msgs: self
                .delivered
                .iter()
                .map(|delivered| delivered.load(Ordering::Relaxed))
                .sum(),
        }
    }

    /// What changed between the two samples, once both are taken.
    fn sample(&self) -> WireSample {
        let [start, end] = &self.at;
        let (start, end) = (
            start.get().copied().unwrap_or_default(),
            end.get().copied().unwrap_or_default(),
        );
        WireSample {
            bytes: end.bytes.saturating_sub(start.bytes),
            msgs: end.msgs.saturating_sub(start.msgs),
        }
    }
}

/// Counts messages in the consecutive intervals of the measured window.
struct Timeline {
    window: Window,
    bucket: Duration,
    msgs: Vec<u64>,
}

impl Timeline {
    /// A timeline of `ceil(window / bucket)` intervals. The window is rounded to a microsecond
    /// first, so that `--duration 0.3`, a few nanoseconds more or less than 300 ms, neither gains
    /// nor loses an interval against `--timeline-ms 100`.
    fn new(window: Window, bucket: Duration) -> Self {
        let rounded = ((window.end - window.start).as_nanos() + 500) / 1000 * 1000;
        let buckets = usize::try_from(rounded.div_ceil(bucket.as_nanos())).unwrap_or(0);
        Self {
            window,
            bucket,
            msgs: vec![0; buckets.max(1)],
        }
    }

    /// Counts `msgs` in the interval of `at`, unless the window does not contain it.
    fn add(&mut self, at: Instant, msgs: u64) {
        if !self.window.contains(at) {
            return;
        }
        let index = usize::try_from((at - self.window.start).as_nanos() / self.bucket.as_nanos())
            .unwrap_or(usize::MAX)
            .min(self.msgs.len() - 1);
        self.msgs[index] += msgs;
    }
}

/// What one worker measured.
#[derive(Default)]
struct WorkerResult {
    latencies: Vec<Duration>,
    msgs: u64,
    errors: u64,
    slow: u64,
    timeline: Option<Timeline>,
    /// The first counted error, which `report_errors` prints.
    first_error: Option<String>,
}

/// Runs operations back to back until the measured window ends. An operation counts, and a failed
/// one as an error, when it finishes inside the window, whenever it started; failures that end
/// during the warmup are ignored. The messages of an operation that succeeds count when they moved
/// inside the window, whenever it finished. Every operation must end by the window's end plus
/// `DRAIN_GRACE`.
async fn run_worker(
    worker: &mut impl Operation,
    sampler: &WireSampler,
    index: usize,
    window: Window,
    options: WorkerOptions,
) -> WorkerResult {
    let mut result = WorkerResult {
        timeline: (!options.timeline.is_zero()).then(|| Timeline::new(window, options.timeline)),
        ..WorkerResult::default()
    };
    let drain = window.end + DRAIN_GRACE;
    let mut moments = Moments {
        delivered: Arc::clone(&sampler.delivered[index]),
        times: Vec::new(),
    };
    loop {
        let op_start = Instant::now();
        sampler.observe(op_start);
        if op_start >= window.end {
            return result;
        }
        moments.times.clear();
        let outcome = match timeout_at(drain, worker.run(&mut moments)).await {
            Ok(outcome) => outcome,
            Err(_) => Err("the call outlasted the window's drain grace".into()),
        };
        if let Ok(msgs) = outcome
            && moments.times.is_empty()
        {
            // Before the end is read, so that an operation that ends in the window is delivered
            // before the end sample.
            sampler.delivered[index].fetch_add(msgs, Ordering::Relaxed);
        }
        let op_end = Instant::now();
        let in_window = window.contains(op_end);
        let msgs = match outcome {
            Ok(msgs) => msgs,
            Err(err) => {
                if in_window {
                    if result.errors == 0 {
                        result.first_error = Some(crate::error_chain(err.as_ref()));
                    }
                    result.errors += 1;
                }
                let backoff = op_end + ERROR_BACKOFF;
                if backoff >= drain {
                    return result;
                }
                sleep_until(backoff).await;
                continue;
            }
        };
        if in_window {
            let latency = op_end - op_start;
            result.latencies.push(latency);
            if !options.slow.is_zero() && latency > options.slow {
                result.slow += 1;
            }
        }
        if moments.times.is_empty() {
            if in_window {
                result.msgs += msgs;
                if let Some(timeline) = &mut result.timeline {
                    timeline.add(op_end, msgs);
                }
            }
        } else {
            for &at in &moments.times {
                if window.contains(at) {
                    result.msgs += 1;
                    if let Some(timeline) = &mut result.timeline {
                        timeline.add(at, 1);
                    }
                }
            }
        }
    }
}

/// Prints the first failed call of every worker that had one, so the log of a run that reports
/// errors says why.
fn report_errors(results: &[WorkerResult]) {
    for (index, result) in results.iter().enumerate() {
        if let Some(err) = &result.first_error {
            eprintln!(
                "worker {index}: {} call(s) failed, first: {err}",
                result.errors
            );
        }
    }
}

/// The error of a run in which no operation completed and no message moved inside the measured
/// window, and none failed.
const STARVED: &str = "no operation completed inside the measured window";

#[allow(clippy::cast_precision_loss)]
fn summarize(
    config: &Config,
    results: &[WorkerResult],
    wire: WireSample,
    unix_window_start: SystemTime,
) -> Result<BenchResult, BoxError> {
    let mut latencies: Vec<Duration> = Vec::new();
    let (mut msgs, mut errors, mut slow) = (0_u64, 0_u64, 0_u64);
    let mut timeline: Option<Vec<u64>> = None;
    for result in results {
        latencies.extend_from_slice(&result.latencies);
        msgs += result.msgs;
        errors += result.errors;
        slow += result.slow;
        if let Some(worker) = &result.timeline {
            let total = timeline.get_or_insert_with(|| vec![0; worker.msgs.len()]);
            for (sum, count) in total.iter_mut().zip(&worker.msgs) {
                *sum += count;
            }
        }
    }
    if latencies.is_empty() && msgs == 0 && errors == 0 {
        return Err(STARVED.into());
    }
    latencies.sort_unstable();
    let seconds = config.duration.as_secs_f64();
    let ops = u64::try_from(latencies.len())?;
    let msgs_per_sec = msgs as f64 / seconds;
    // A sampler starved until the window had passed sees no message; the window's are then the
    // only count there is.
    let wire_msgs = if wire.msgs == 0 { msgs } else { wire.msgs };
    Ok(BenchResult {
        scenario: config.scenario.clone(),
        transport: config.transport.clone(),
        size: config.size,
        metadata_size: config.metadata_size,
        concurrency: config.concurrency,
        duration_s: seconds,
        ops,
        msgs,
        errors,
        ops_per_sec: ops as f64 / seconds,
        msgs_per_sec,
        bytes_per_sec: msgs_per_sec * config.size as f64,
        latency_us: (!latencies.is_empty()).then(|| LatencySummary {
            p50: percentile(&latencies, 0.50),
            p90: percentile(&latencies, 0.90),
            p99: percentile(&latencies, 0.99),
            p999: percentile(&latencies, 0.999),
        }),
        wire_bytes_per_msg: (wire_msgs > 0).then(|| wire.bytes as f64 / wire_msgs as f64),
        payload: config.payload.clone(),
        compression: config.compression.clone(),
        slow: (!config.slow.is_zero()).then_some(slow),
        timeline: timeline.map(|msgs| TimelineResult {
            start_unix_us: unix_window_start
                .duration_since(UNIX_EPOCH)
                .map_or(0, |at| u64::try_from(at.as_micros()).unwrap_or(u64::MAX)),
            bucket_ms: config.timeline.as_millis(),
            msgs,
        }),
    })
}

/// The nearest-rank percentile of `sorted`, in microseconds.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn percentile(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p * sorted.len() as f64).ceil() as usize).saturating_sub(1);
    sorted[rank.min(sorted.len() - 1)].as_nanos() as f64 / 1000.0
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::{Instant, sleep};

    use super::{
        BoxError, Moments, Operation, Timeline, Window, WireSampler, WorkerOptions, percentile,
        run_worker,
    };
    use crate::wire::WireCounter;

    /// A worker whose operations each take `took` and then do what the script says next.
    struct Scripted {
        took: Duration,
        script: VecDeque<Result<u64, &'static str>>,
        // Messages of each operation, moved one by one at these offsets into it.
        streamed: Vec<Duration>,
    }

    impl Operation for Scripted {
        async fn run(&mut self, moments: &mut Moments) -> Result<u64, BoxError> {
            let start = Instant::now();
            for &offset in &self.streamed {
                tokio::time::sleep_until(start + offset).await;
                moments.moved();
            }
            tokio::time::sleep_until(start + self.took).await;
            match self.script.pop_front().unwrap_or(Ok(1)) {
                Ok(msgs) => Ok(msgs),
                Err(err) => Err(err.into()),
            }
        }
    }

    fn window_after(warmup: Duration, duration: Duration) -> Window {
        let start = Instant::now() + warmup;
        Window {
            start,
            end: start + duration,
        }
    }

    fn sampler(window: Window) -> WireSampler {
        WireSampler::new(Arc::new(WireCounter::default()), 1, window)
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_first_error_in_the_window_and_ignores_the_warmup() {
        let window = window_after(Duration::from_millis(10), Duration::from_millis(100));
        let mut worker = Scripted {
            took: Duration::from_millis(4),
            // The first two end in the warmup.
            script: VecDeque::from([Err("warm"), Err("warm"), Ok(1), Err("first"), Err("second")]),
            streamed: Vec::new(),
        };
        let result = run_worker(
            &mut worker,
            &sampler(window),
            0,
            window,
            WorkerOptions::default(),
        )
        .await;
        assert_eq!(result.errors, 2);
        assert_eq!(result.first_error.as_deref(), Some("first"));
    }

    #[tokio::test(start_paused = true)]
    async fn counts_slow_operations_and_timeline_messages() {
        let window = window_after(Duration::ZERO, Duration::from_millis(100));
        let mut worker = Scripted {
            took: Duration::from_millis(10),
            script: VecDeque::new(),
            streamed: Vec::new(),
        };
        let options = WorkerOptions {
            slow: Duration::from_millis(5),
            timeline: Duration::from_millis(50),
        };
        let result = run_worker(&mut worker, &sampler(window), 0, window, options).await;
        // Operations end at 10, 20, ... 90 ms inside the window; the one ending at 100 is outside.
        assert_eq!(result.latencies.len(), 9);
        assert_eq!(result.msgs, 9);
        assert_eq!(result.slow, 9);
        assert_eq!(result.timeline.unwrap().msgs, vec![4, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn counts_the_messages_of_calls_longer_than_the_window() {
        let window = window_after(Duration::from_millis(10), Duration::from_millis(20));
        // One call from 0 to 50 ms, whose messages move every 10 ms.
        let mut worker = Scripted {
            took: Duration::from_millis(50),
            script: VecDeque::new(),
            streamed: (0..5).map(|i| Duration::from_millis(i * 10)).collect(),
        };
        let result = run_worker(
            &mut worker,
            &sampler(window),
            0,
            window,
            WorkerOptions::default(),
        )
        .await;
        // The call ends outside the window, but its messages at 10 and 20 ms moved inside it.
        assert!(result.latencies.is_empty());
        assert_eq!(result.msgs, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn wire_sampler_takes_what_changed_between_the_boundaries() {
        let window = window_after(Duration::from_millis(10), Duration::from_millis(10));
        let sampler = sampler(window);
        sampler.delivered[0].fetch_add(3, std::sync::atomic::Ordering::Relaxed);
        sampler.observe(Instant::now());
        sleep(Duration::from_millis(10)).await;
        sampler.observe(Instant::now());
        sampler.delivered[0].fetch_add(4, std::sync::atomic::Ordering::Relaxed);
        sleep(Duration::from_millis(10)).await;
        sampler.observe(Instant::now());
        sampler.delivered[0].fetch_add(5, std::sync::atomic::Ordering::Relaxed);
        sampler.observe(Instant::now());
        assert_eq!(sampler.sample().msgs, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn timeline_has_a_bucket_per_interval_of_the_rounded_window() {
        let window = window_after(Duration::ZERO, Duration::from_secs_f64(0.3));
        let timeline = Timeline::new(window, Duration::from_millis(100));
        assert_eq!(timeline.msgs.len(), 3);
        let window = window_after(Duration::ZERO, Duration::from_millis(250));
        assert_eq!(
            Timeline::new(window, Duration::from_millis(100)).msgs.len(),
            3
        );
    }

    #[test]
    fn percentile_is_the_nearest_rank() {
        let sorted: Vec<_> = (1..=100).map(Duration::from_micros).collect();
        assert!((percentile(&sorted, 0.5) - 50.0).abs() < f64::EPSILON);
        assert!((percentile(&sorted, 0.99) - 99.0).abs() < f64::EPSILON);
        assert!((percentile(&sorted, 0.999) - 100.0).abs() < f64::EPSILON);
        assert!((percentile(&[], 0.5)).abs() < f64::EPSILON);
    }
}
