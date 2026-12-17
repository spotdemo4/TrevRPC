//! The `bench` subcommand: a load client for the contract in `bench/README.md`.
//!
//! Workers are tasks that share one channel and keep one call or stream in flight each. They
//! run for a warmup period and then a measured window. An operation counts when it finishes inside
//! the window, whenever it started; the messages of one that succeeds count when they moved inside
//! it, whenever it finished. The client prints one JSON line with the throughput and latency
//! percentiles. The live scenarios keep one call per worker for the whole run and measure the
//! staleness of its newest frame instead; see `live`.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::future::join_all;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use trevrpc::client::{
    BidirectionalCall, CallOptions, Channel, ClientStreamingCall, RequestCheck,
    StreamingRpcTransport, TransportKind,
};
use trevrpc::wire::MAX_METADATA_VALUE_LEN;
use trevrpc::{Error, Metadata, Priority};

use crate::live::{self, WallWindow};
use crate::proto::{
    CompressedEchoClient, EchoClient, EchoRequest, EchoResponse, LiveRequest, LiveShed,
    UnreliableEchoClient,
};
use crate::records::{Records, WORKER_SEED};
use crate::validation::{ClientValidation, Validation, bench_request};
use crate::{BoxError, Flags, connect};

/// The trailing metadata key that counts the requests the server received.
const RECEIVED_METADATA_KEY: &str = "interop-received";

/// The request metadata key `--metadata-size` fills.
const PAD_METADATA_KEY: &str = "bench-pad";

/// How many distinct error messages the stderr breakdown lists.
const ERROR_BREAKDOWN_LEN: usize = 5;

/// How long past the end of the window an operation may run before it counts as failed, so a
/// hung call cannot stall the run.
const STRAGGLER_GRACE: Duration = Duration::from_secs(10);

/// How long closing the channels may wait for their connections to drain. quinn keeps a closed
/// connection for three probe timeouts to resend its close, and over a link whose queue held
/// packets for seconds, the round-trip estimate makes that longer than the run itself: the report
/// is measured by then, and the server learns of the close from the first copy that gets through.
const CLOSE_GRACE: Duration = Duration::from_secs(2);

/// The longest `--pause`: a day, far longer than any window, as every bench client takes it.
const MAX_PAUSE: Duration = Duration::from_hours(24);

/// How long a worker pauses after a failed operation, so that it does not spin on a dead
/// connection.
const ERROR_BACKOFF: Duration = Duration::from_millis(1);

/// How long after its send a paced message's echo may arrive and still count as delivered. A
/// later echo is too late for real-time traffic, so it counts as lost.
const PACED_DEADLINE: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Unary,
    ServerStream,
    ClientStream,
    Bidi,
    /// One request asks for `messages` responses, which may travel as datagrams.
    UnreliableServerStream,
    /// `messages` requests, which may travel as datagrams, ask for nothing back.
    UnreliableClientStream,
    /// Requests that each ask for one echo, sent at `--rate` per second on one stream.
    Paced,
    /// `Paced` on a method whose requests and echoes may travel as datagrams.
    UnreliablePaced,
    /// `Paced` next to a bulk call on every connection, at the default priority as the paced
    /// calls are.
    PacedBulk,
    /// `PacedBulk` with the bulk call at urgency 7, incremental.
    PacedBackground,
    /// Bursts of `messages` echoes, each asked for by one request on a stream that stays open and
    /// idle for `--pause` between them.
    BurstStream,
    /// `Unary` on the `ValidationBench` method of `--validation`.
    ValidationUnary,
    /// `ClientStream` on the `ValidationBench` method of `--validation`.
    ValidationClientStream,
    /// `LiveBench.Frames` for the whole run, measuring the staleness of the newest frame.
    Live,
    /// `Live` on `LiveBench.DroppableFrames`.
    LiveDroppable,
    /// `LiveDroppable` with video-shaped frames: groups of pictures, superseding only the groups
    /// before a keyframe.
    LiveVideo,
    /// `LiveVideo`, also shedding layer 1 before every delta frame.
    LiveVideoLayers,
    /// `LiveVideoLayers`, with the keyframes at urgency 0.
    LiveVideoUrgent,
}

impl Scenario {
    fn parse(name: &str) -> Result<Self, BoxError> {
        match name {
            "unary" => Ok(Self::Unary),
            "server-stream" => Ok(Self::ServerStream),
            "client-stream" => Ok(Self::ClientStream),
            "bidi" => Ok(Self::Bidi),
            "unreliable-server-stream" => Ok(Self::UnreliableServerStream),
            "unreliable-client-stream" => Ok(Self::UnreliableClientStream),
            "paced" => Ok(Self::Paced),
            "unreliable-paced" => Ok(Self::UnreliablePaced),
            "paced-bulk" => Ok(Self::PacedBulk),
            "paced-background" => Ok(Self::PacedBackground),
            "burst-stream" => Ok(Self::BurstStream),
            "validation-unary" => Ok(Self::ValidationUnary),
            "validation-client-stream" => Ok(Self::ValidationClientStream),
            "live" => Ok(Self::Live),
            "live-droppable" => Ok(Self::LiveDroppable),
            "live-video" => Ok(Self::LiveVideo),
            "live-video-layers" => Ok(Self::LiveVideoLayers),
            "live-video-urgent" => Ok(Self::LiveVideoUrgent),
            other => Err(format!("unknown --scenario {other:?}").into()),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Unary => "unary",
            Self::ServerStream => "server-stream",
            Self::ClientStream => "client-stream",
            Self::Bidi => "bidi",
            Self::UnreliableServerStream => "unreliable-server-stream",
            Self::UnreliableClientStream => "unreliable-client-stream",
            Self::Paced => "paced",
            Self::UnreliablePaced => "unreliable-paced",
            Self::PacedBulk => "paced-bulk",
            Self::PacedBackground => "paced-background",
            Self::BurstStream => "burst-stream",
            Self::ValidationUnary => "validation-unary",
            Self::ValidationClientStream => "validation-client-stream",
            Self::Live => "live",
            Self::LiveDroppable => "live-droppable",
            Self::LiveVideo => "live-video",
            Self::LiveVideoLayers => "live-video-layers",
            Self::LiveVideoUrgent => "live-video-urgent",
        }
    }

    /// Whether the scenario sends at `--rate` on a schedule.
    const fn paced(self) -> bool {
        matches!(
            self,
            Self::Paced | Self::UnreliablePaced | Self::PacedBulk | Self::PacedBackground
        )
    }

    /// Whether the scenario sends bursts separated by `--pause`.
    const fn burst(self) -> bool {
        matches!(self, Self::BurstStream)
    }

    /// Whether a bulk call runs on every connection next to the paced workers.
    const fn bulk(self) -> bool {
        matches!(self, Self::PacedBulk | Self::PacedBackground)
    }

    /// The priority of the bulk call, or `None` for the default, which the paced calls have too.
    const fn bulk_priority(self) -> Option<Priority> {
        match self {
            Self::PacedBackground => Some(Priority::new(7, true)),
            _ => None,
        }
    }

    /// Whether the scenario keeps one call of `LiveBench` per worker and measures staleness.
    const fn live(self) -> bool {
        matches!(self, Self::Live | Self::LiveDroppable) || self.video()
    }

    /// Whether the scenario is one of the live ones whose frames are video-shaped.
    const fn video(self) -> bool {
        matches!(
            self,
            Self::LiveVideo | Self::LiveVideoLayers | Self::LiveVideoUrgent
        )
    }

    /// Fails when `size` is a video scenario's and its keyframes, `live::KEYFRAME_SCALE` times as
    /// large, are above the limit of a frame.
    fn check_keyframe_size(self, size: usize) -> Result<(), BoxError> {
        if self.video() && size.saturating_mul(live::KEYFRAME_SCALE) > live::MAX_PAYLOAD {
            return Err(format!(
                "--size {size} is above {} for --scenario {}, whose keyframes are {} times as large",
                live::MAX_PAYLOAD.checked_div(live::KEYFRAME_SCALE).unwrap_or(0),
                self.name(),
                live::KEYFRAME_SCALE
            )
            .into());
        }
        Ok(())
    }

    /// Whether the scenario calls `LiveBench.DroppableFrames` rather than `Frames`.
    const fn droppable(self) -> bool {
        matches!(self, Self::LiveDroppable) || self.video()
    }

    /// Whether the scenario calls `ValidationBench`.
    const fn validated(self) -> bool {
        matches!(self, Self::ValidationUnary | Self::ValidationClientStream)
    }
}

/// What `EchoRequest.message` holds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Payload {
    /// `size` times the letter `x`, the same in every request.
    Repeat,
    /// A new `records` message for every request.
    Records,
}

impl Payload {
    fn parse(name: &str) -> Result<Self, BoxError> {
        match name {
            "repeat" => Ok(Self::Repeat),
            "records" => Ok(Self::Records),
            other => Err(format!("unknown --payload {other:?}, want repeat or records").into()),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Repeat => "repeat",
            Self::Records => "records",
        }
    }
}

/// How messages are compressed; see the "Compression" section of `bench/README.md`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CompressionMode {
    None,
    /// Each message on its own, with the `--dictionary` dictionary.
    Dictionary,
    /// Each streamed direction with one context, through `CompressedEcho`, and field compression
    /// with servers that take it.
    Stream,
    /// Stream compression with zstd alone: field compression off.
    StreamZstd,
    /// Stream compression starting from the `--dictionary` dictionary.
    StreamDictionary,
}

impl CompressionMode {
    fn parse(name: &str) -> Result<Self, BoxError> {
        match name {
            "none" => Ok(Self::None),
            "dictionary" => Ok(Self::Dictionary),
            "stream" => Ok(Self::Stream),
            "stream-zstd" => Ok(Self::StreamZstd),
            "stream-dictionary" => Ok(Self::StreamDictionary),
            other => Err(format!(
                "unknown --compression {other:?}, want none, dictionary, stream, stream-zstd or \
                 stream-dictionary"
            )
            .into()),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Dictionary => "dictionary",
            Self::Stream => "stream",
            Self::StreamZstd => "stream-zstd",
            Self::StreamDictionary => "stream-dictionary",
        }
    }

    const fn uses_dictionary(self) -> bool {
        matches!(self, Self::Dictionary | Self::StreamDictionary)
    }

    /// Whether the calls go to `CompressedEcho`, whose streaming methods allow stream compression
    /// and whose `Unary` allows compression without a dictionary.
    const fn streams(self) -> bool {
        matches!(
            self,
            Self::Stream | Self::StreamZstd | Self::StreamDictionary
        )
    }

    /// Whether the mode runs `scenario`: no mode runs `server-stream`, whose responses repeat one
    /// message, or the datagram scenarios.
    const fn runs(self, scenario: Scenario) -> bool {
        match self {
            Self::None => true,
            Self::Dictionary | Self::Stream | Self::StreamZstd | Self::StreamDictionary => {
                matches!(
                    scenario,
                    Scenario::Unary | Scenario::ClientStream | Scenario::Bidi
                )
            }
        }
    }
}

/// What one operation moved.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Outcome {
    /// The application messages that were delivered.
    messages: u64,
    /// The messages that were sent but not delivered, for the unreliable scenarios.
    lost: u64,
}

impl Outcome {
    /// An operation that moved `messages` reliably.
    const fn delivered(messages: u64) -> Self {
        Self { messages, lost: 0 }
    }

    /// An operation that sent `sent` unreliable messages, `delivered` of which arrived.
    const fn unreliable(sent: u64, delivered: u64) -> Self {
        Self {
            messages: delivered,
            lost: sent.saturating_sub(delivered),
        }
    }
}

struct Params {
    scenario: Scenario,
    size: usize,
    /// Bytes of the `bench-pad` request metadata value on every call; no metadata when zero.
    metadata_size: usize,
    /// Whether the `bench-pad` entry is connection metadata rather than each call's.
    connection_metadata: bool,
    concurrency: usize,
    /// How many channels the workers spread over.
    connections: usize,
    duration: Duration,
    warmup: Duration,
    messages: usize,
    /// The messages per second of a paced worker.
    rate: f64,
    /// The time between them: one over `rate`.
    interval: Duration,
    /// How long a `burst-stream` worker leaves its stream idle after each burst.
    pause: Duration,
    payload: Payload,
    compression: CompressionMode,
    /// The rules of the requests of the validation scenarios.
    validation: Validation,
    /// Whether the validation scenarios check each request against those rules before sending it.
    client_validation: ClientValidation,
    /// The latency above which a counted operation (or paced message) is slow, with `--slow-us`.
    slow: Option<Duration>,
    /// The width of a bucket of the delivery timeline, with `--timeline-ms`.
    timeline: Option<Duration>,
}

impl Params {
    fn parse(flags: &Flags) -> Result<Self, BoxError> {
        let scenario = Scenario::parse(flags.require("scenario")?)?;
        let payload = Payload::parse(flags.get("payload").unwrap_or("repeat"))?;
        let compression = CompressionMode::parse(flags.get("compression").unwrap_or("none"))?;
        if !compression.runs(scenario) {
            return Err(format!(
                "--compression {} does not run --scenario {}",
                compression.name(),
                scenario.name()
            )
            .into());
        }
        if scenario.live() && payload != Payload::Repeat {
            return Err(format!(
                "--payload {} does not run --scenario {}",
                payload.name(),
                scenario.name()
            )
            .into());
        }
        if compression.uses_dictionary() != flags.get("dictionary").is_some() {
            return Err(
                "--dictionary is required by, and only used with, --compression dictionary and stream-dictionary"
                    .into(),
            );
        }
        let (validation, client_validation) = validation_flags(flags, scenario)?;
        let size = number(flags, "size", 64)?;
        if scenario.live() && (size > live::MAX_PAYLOAD || u32::try_from(size).is_err()) {
            return Err(format!(
                "--size {size} exceeds the {}-byte limit of a frame",
                live::MAX_PAYLOAD
            )
            .into());
        }
        scenario.check_keyframe_size(size)?;
        let metadata_size = number(flags, "metadata-size", 0)?;
        if metadata_size > MAX_METADATA_VALUE_LEN {
            return Err(format!(
                "--metadata-size {metadata_size} exceeds the {MAX_METADATA_VALUE_LEN}-byte metadata value limit"
            )
            .into());
        }
        let connection_metadata = match flags.get("metadata-scope").unwrap_or("call") {
            "call" => false,
            "connection" => true,
            other => return Err(format!("unknown --metadata-scope {other:?}").into()),
        };
        let concurrency = number(flags, "concurrency", 1)?;
        let messages = number(flags, "messages", 100)?;
        if concurrency == 0 || messages == 0 {
            return Err("--concurrency and --messages must be positive".into());
        }
        let connections = number(flags, "connections", 1)?;
        if connections == 0 || connections > concurrency {
            return Err("--connections must be between 1 and --concurrency".into());
        }
        let rate = flags.get("rate").map_or(Ok(100.0), |value| {
            value
                .parse::<f64>()
                .map_err(|_| format!("invalid --rate {value:?}"))
        })?;
        let interval = Duration::try_from_secs_f64(rate.recip())
            .ok()
            .filter(|interval| rate > 0.0 && !interval.is_zero())
            .ok_or_else(|| format!("--rate {rate} must be positive and at most 10^9"))?;
        let pause = pause(flags)?;
        let duration = seconds(flags, "duration", 5.0)?;
        if duration.is_zero() {
            return Err("--duration must be positive".into());
        }
        let slow = number(flags, "slow-us", 0)?;
        let slow = (slow > 0).then(|| Duration::from_micros(count_of(slow)));
        let timeline = number(flags, "timeline-ms", 0)?;
        let timeline = (timeline > 0).then(|| Duration::from_millis(count_of(timeline)));
        Ok(Self {
            scenario,
            size,
            metadata_size,
            connection_metadata,
            concurrency,
            connections,
            duration,
            warmup: seconds(flags, "warmup", 1.0)?,
            messages,
            rate,
            interval,
            pause,
            payload,
            compression,
            validation,
            client_validation,
            slow,
            timeline,
        })
    }
}

impl Params {
    /// The options of every call: streams stay open for the whole run and the loop bounds every
    /// operation itself, so nothing times out or runs out of messages, and the calls carry the
    /// padding metadata.
    fn call_options(&self) -> CallOptions {
        let options = CallOptions::new()
            .without_timeout()
            .with_max_response_messages(None)
            .with_max_response_stream_body_size(None)
            .with_stream_idle_timeout(None);
        if self.metadata_size == 0 || self.connection_metadata {
            options
        } else {
            options.with_metadata(PAD_METADATA_KEY, vec![b'x'; self.metadata_size])
        }
    }

    /// The request of the live scenarios' calls. The video scenarios ask for a keyframe a second,
    /// `live::KEYFRAME_SCALE` times as large as a delta frame: `live-video` supersedes only the
    /// groups before each keyframe, `live-video-layers` sheds layer 1 before each delta frame
    /// too, and `live-video-urgent` also sends keyframes at urgency 0.
    fn live_request(&self) -> LiveRequest {
        let request = LiveRequest {
            size: u32::try_from(self.size).unwrap_or(u32::MAX),
            rate: self.rate,
            ..LiveRequest::default()
        };
        if !self.scenario.video() {
            return request;
        }
        LiveRequest {
            gop: live::video_gop(self.rate),
            keyframe_size: u32::try_from(self.size.saturating_mul(live::KEYFRAME_SCALE))
                .unwrap_or(u32::MAX),
            shed: if self.scenario == Scenario::LiveVideo {
                LiveShed::Keyframes
            } else {
                LiveShed::Layers
            }
            .into(),
            keyframe_urgency: (self.scenario == Scenario::LiveVideoUrgent).then_some(0),
            ..request
        }
    }

    /// The mean payload of the scenario's messages: `--size`, but for the video scenarios, whose
    /// keyframes are larger, the mean over a group of pictures.
    fn mean_frame_size(&self) -> f64 {
        let size = count(u64::try_from(self.size).unwrap_or(u64::MAX));
        if !self.scenario.video() {
            return size;
        }
        let gop = f64::from(live::video_gop(self.rate));
        size * (gop - 1.0 + count(u64::try_from(live::KEYFRAME_SCALE).unwrap_or(1))) / gop
    }

    /// The channel's connection metadata: the `bench-pad` entry when it is connection metadata.
    fn connection_metadata(&self) -> Metadata {
        if self.metadata_size == 0 || !self.connection_metadata {
            Metadata::new()
        } else {
            Metadata::from([(PAD_METADATA_KEY.to_owned(), vec![b'x'; self.metadata_size])])
        }
    }
}

/// The rule set and the client-side checking of the requests of the validation scenarios, which
/// no other scenario takes.
fn validation_flags(
    flags: &Flags,
    scenario: Scenario,
) -> Result<(Validation, ClientValidation), BoxError> {
    let validation = Validation::parse(flags.get("validation").unwrap_or("none"))?;
    if validation != Validation::None && !scenario.validated() {
        return Err(format!(
            "--validation {} runs the validation scenarios only",
            validation.name()
        )
        .into());
    }
    let client_validation =
        ClientValidation::parse(flags.get("client-validation").unwrap_or("off"))?;
    if client_validation.is_on() && !scenario.validated() {
        return Err(format!(
            "--client-validation {} runs the validation scenarios only",
            client_validation.name()
        )
        .into());
    }
    Ok((validation, client_validation))
}

fn number(flags: &Flags, name: &str, default: usize) -> Result<usize, BoxError> {
    flags.get(name).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|_| format!("invalid --{name} {value:?}").into())
    })
}

/// `--pause`, from 0 to `MAX_PAUSE`.
fn pause(flags: &Flags) -> Result<Duration, BoxError> {
    let pause = seconds(flags, "pause", 1.0)?;
    if pause > MAX_PAUSE {
        return Err(format!(
            "--pause must be between 0 and {} seconds",
            MAX_PAUSE.as_secs()
        )
        .into());
    }
    Ok(pause)
}

fn seconds(flags: &Flags, name: &str, default: f64) -> Result<Duration, BoxError> {
    let value = match flags.get(name) {
        Some(value) => value
            .parse::<f64>()
            .map_err(|_| format!("invalid --{name} {value:?}"))?,
        None => default,
    };
    Duration::try_from_secs_f64(value).map_err(|_| format!("invalid --{name} {value}").into())
}

/// The transport a run measures and how to read its connection statistics.
/// The channels the workers spread over, `--connections` of them, connected as `--transport`
/// asks, each with its own endpoint.
struct Link {
    channels: Vec<(Channel, quinn::Endpoint)>,
    /// The transport the channels connected over, which outlives closing them.
    transport: TransportKind,
}

impl Link {
    /// Connects over `--transport` with the `--dictionary` compression, if any, and the
    /// connection metadata of `params`.
    async fn connect(flags: &Flags, params: &Params) -> Result<Self, BoxError> {
        match flags.get("transport").unwrap_or("quic") {
            "quic" | "tcp" => {}
            other => return Err(format!("unknown --transport {other:?}, want quic or tcp").into()),
        }
        let mut channels = Vec::with_capacity(params.connections);
        for _ in 0..params.connections {
            channels.push(
                connect::channel_with(flags, |config| {
                    let config = config
                        .with_connection_metadata(params.connection_metadata())
                        .with_field_compression(params.compression != CompressionMode::StreamZstd);
                    // The bulk call must share its connection with the paced calls.
                    if params.scenario.bulk() {
                        config.with_max_quic_connections(1)
                    } else {
                        config
                    }
                })
                .await?,
            );
        }
        let transport = channels
            .first()
            .and_then(|(channel, _)| channel.transport())
            .ok_or("the channel lost its connection before the run")?;
        Ok(Self {
            channels,
            transport,
        })
    }

    const fn name(&self) -> &'static str {
        self.transport.as_str()
    }

    /// Bytes the channel's connections have sent and received so far, where the stack exposes
    /// them: the UDP payload of its QUIC connections. The `QMux` session hides its TCP stream.
    fn wire_bytes(&self) -> Option<u64> {
        if self.transport != TransportKind::Quic {
            return None;
        }
        Some(
            self.channels
                .iter()
                .flat_map(|(channel, _)| channel.quic_connections())
                .map(|connection| {
                    let stats = connection.stats();
                    stats.udp_tx.bytes.saturating_add(stats.udp_rx.bytes)
                })
                .sum(),
        )
    }

    /// The channels, for the workers to take in turn.
    fn transports(&self) -> Vec<Channel> {
        self.channels
            .iter()
            .map(|(channel, _)| channel.clone())
            .collect()
    }

    /// Closes every channel and waits up to `CLOSE_GRACE` for their connections to drain.
    async fn close(&self) {
        for (channel, _) in &self.channels {
            channel.close();
        }
        if !drain(
            self.channels.iter().map(|(_, endpoint)| endpoint),
            CLOSE_GRACE,
        )
        .await
        {
            eprintln!(
                "closing: the connections did not drain within {}s",
                CLOSE_GRACE.as_secs()
            );
        }
    }
}

/// Waits up to `grace` for every connection of the endpoints to drain, and says whether they did.
async fn drain<'a>(
    endpoints: impl IntoIterator<Item = &'a quinn::Endpoint>,
    grace: Duration,
) -> bool {
    let drained = join_all(endpoints.into_iter().map(quinn::Endpoint::wait_idle));
    tokio::time::timeout(grace, drained).await.is_ok()
}

/// The measured window, as instants.
#[derive(Clone, Copy)]
struct Window {
    start: Instant,
    end: Instant,
}

impl Window {
    /// Whether `at` is inside the window, which includes its start and not its end.
    fn contains(self, at: Instant) -> bool {
        at >= self.start && at < self.end
    }

    /// How much of the span from `from` to `to` lies inside the window.
    fn overlap(self, from: Instant, to: Instant) -> Duration {
        to.min(self.end)
            .saturating_duration_since(from.max(self.start))
    }

    /// When an operation still running counts as hung.
    fn straggler_deadline(self) -> Instant {
        self.end.checked_add(STRAGGLER_GRACE).unwrap_or(self.end)
    }
}

/// The messages delivered in each interval of the measured window.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Timeline {
    /// When the window starts, in microseconds since the Unix epoch by the wall clock.
    start_unix_us: u64,
    start: Instant,
    end: Instant,
    bucket: Duration,
    /// The messages delivered in each interval of `bucket` from `start`.
    buckets: Vec<u64>,
}

impl Timeline {
    /// How many buckets of `bucket` cover `duration`, the last one partly if they do not divide it.
    fn buckets_for(duration: Duration, bucket: Duration) -> usize {
        duration
            .as_nanos()
            .div_ceil(bucket.as_nanos().max(1))
            .try_into()
            .unwrap_or(usize::MAX)
    }

    /// A timeline of the whole `window`, which starts `start_unix_us` microseconds after the epoch.
    fn new(window: Window, start_unix_us: u64, bucket: Duration) -> Self {
        let duration = window.end.saturating_duration_since(window.start);
        Self {
            start_unix_us,
            start: window.start,
            end: window.end,
            bucket,
            buckets: vec![0; Self::buckets_for(duration, bucket)],
        }
    }

    /// Counts `messages` delivered at `at`, unless that is outside the window.
    fn record(&mut self, at: Instant, messages: u64) {
        if at < self.start || at >= self.end {
            return;
        }
        let index = at
            .saturating_duration_since(self.start)
            .as_nanos()
            .checked_div(self.bucket.as_nanos())
            .and_then(|index| usize::try_from(index).ok());
        if let Some(count) = index.and_then(|index| self.buckets.get_mut(index)) {
            *count = count.saturating_add(messages);
        }
    }

    /// Adds the counts of another worker's timeline of the same window.
    fn absorb(&mut self, other: &Self) {
        for (count, more) in self.buckets.iter_mut().zip(&other.buckets) {
            *count = count.saturating_add(*more);
        }
    }

    fn json(&self) -> String {
        let msgs: Vec<String> = self.buckets.iter().map(u64::to_string).collect();
        format!(
            r#"{{"start_unix_us":{},"bucket_ms":{},"msgs":[{}]}}"#,
            self.start_unix_us,
            self.bucket.as_millis(),
            msgs.join(",")
        )
    }
}

/// Microseconds from the Unix epoch to `at` by the wall clock.
fn unix_micros(at: SystemTime) -> Result<u64, BoxError> {
    let since_epoch = at
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "the wall clock is before the Unix epoch")?;
    Ok(u64::try_from(since_epoch.as_micros())?)
}

#[derive(Default)]
struct WorkerResult {
    latencies: Vec<Duration>,
    /// For the video scenarios, how long after it was due each keyframe due inside the window
    /// arrived, counting one that never arrived at the end of its call, a lower bound.
    keyframes: Vec<Duration>,
    /// For the video scenarios, how many of those keyframes never arrived.
    keyframes_lost: u64,
    /// How many of the counted operations, or paced messages delivered in time, took longer than
    /// `--slow-us`.
    slow: u64,
    /// The messages this worker delivered in each interval of the window, with `--timeline-ms`.
    timeline: Option<Timeline>,
    /// The messages of successful operations that moved inside the window.
    messages: u64,
    /// The messages the measured operations lost.
    lost: u64,
    /// The bursts of `burst-stream` that finished inside the window, whose `latencies` are one per
    /// echo, not per burst.
    operations: u64,
    /// The time the successful bursts of `burst-stream` spent inside the window.
    busy: Duration,
    /// Failures by message, reported on stderr to explain a non-zero error count.
    errors: BTreeMap<String, u64>,
}

impl WorkerResult {
    /// Counts an operation that ran from `started` to `finished`: the operation itself if it
    /// finished inside the window, whenever it started, and if it succeeded, its messages that
    /// moved inside the window, at `moments` if it noted them one by one and otherwise at
    /// `finished`. A failure is the message it failed with.
    fn count(
        &mut self,
        window: Window,
        started: Instant,
        finished: Instant,
        outcome: Result<Outcome, String>,
        moments: &[Instant],
        slow: Option<Duration>,
    ) {
        let measured = window.contains(finished);
        let moved = match outcome {
            Ok(moved) => moved,
            Err(message) => {
                self.fail(window, finished, message);
                return;
            }
        };
        if measured {
            let latency = finished.duration_since(started);
            if slow.is_some_and(|slow| latency > slow) {
                self.slow = self.slow.saturating_add(1);
            }
            self.latencies.push(latency);
            self.lost = self.lost.saturating_add(moved.lost);
        }
        if moments.is_empty() {
            if measured {
                self.messages = self.messages.saturating_add(moved.messages);
                if let Some(timeline) = self.timeline.as_mut() {
                    timeline.record(finished, moved.messages);
                }
            }
            return;
        }
        self.count_moments(window, moments);
    }

    /// Counts the messages that moved at `moments` inside the window.
    fn count_moments(&mut self, window: Window, moments: &[Instant]) {
        for &at in moments.iter().filter(|&&at| window.contains(at)) {
            self.messages = self.messages.saturating_add(1);
            if let Some(timeline) = self.timeline.as_mut() {
                timeline.record(at, 1);
            }
        }
    }

    /// Counts a failure `message` that happened at `at`, if that is inside the window.
    fn fail(&mut self, window: Window, at: Instant, message: String) {
        if window.contains(at) {
            let count = self.errors.entry(message).or_default();
            *count = count.saturating_add(1);
        }
    }

    /// Counts a burst of `burst-stream` that ran from `began` to `finished`, with the echoes that
    /// arrived at `moments`. A failure is the message it failed with. A success adds the echoes
    /// that arrived inside the window, and the part of the burst inside it to the busy time; if it
    /// also finished inside, it is an operation, and each echo's latency, from `began` to its
    /// arrival, is a sample.
    fn count_burst(
        &mut self,
        window: Window,
        began: Instant,
        finished: Instant,
        outcome: Result<(), String>,
        moments: &[Instant],
        slow: Option<Duration>,
    ) {
        if let Err(message) = outcome {
            self.fail(window, finished, message);
            return;
        }
        self.count_moments(window, moments);
        self.busy = self.busy.saturating_add(window.overlap(began, finished));
        if !window.contains(finished) {
            return;
        }
        self.operations = self.operations.saturating_add(1);
        for &at in moments {
            let latency = at.saturating_duration_since(began);
            if slow.is_some_and(|slow| latency > slow) {
                self.slow = self.slow.saturating_add(1);
            }
            self.latencies.push(latency);
        }
    }
}

/// When each message of a worker's running operation moved: a stream's response when it was
/// received, a request when its send returned. An operation that carries one message, or learns
/// how many it delivered only when it ends, notes none, and its messages move when it finishes.
struct Moments {
    /// The instants of the running operation, cleared before each one, so a worker reuses one
    /// buffer.
    times: Vec<Instant>,
    /// The worker's `delivered`.
    delivered: Arc<AtomicU64>,
}

impl Moments {
    fn new(delivered: Arc<AtomicU64>) -> Self {
        Self {
            times: Vec::new(),
            delivered,
        }
    }

    /// Notes that a message moved now.
    fn moved(&mut self) {
        // Delivered before the time is read, so that a message that moves in the window is
        // delivered before the end sample.
        self.delivered.fetch_add(1, Ordering::Relaxed);
        self.times.push(Instant::now());
    }
}

/// The bytes the client's connections carried between two instants, and the messages delivered
/// between the same two instants.
struct WireSample {
    bytes: u64,
    delivered: u64,
}

/// Where a worker's request messages come from.
enum Messages {
    /// The same message every time.
    Repeat(String),
    /// A new `records` message of `size` bytes every time.
    Records { records: Records, size: usize },
}

impl Messages {
    fn new(payload: Payload, size: usize, worker: usize) -> Self {
        match payload {
            Payload::Repeat => Self::Repeat("x".repeat(size)),
            Payload::Records => Self::Records {
                records: Records::new(
                    WORKER_SEED.wrapping_add(u64::try_from(worker).unwrap_or(u64::MAX)),
                ),
                size,
            },
        }
    }

    fn next(&mut self) -> String {
        match self {
            Self::Repeat(message) => message.clone(),
            Self::Records { records, size } => records.message(*size),
        }
    }
}

/// One load worker: its clients and, for `bidi`, the stream it keeps open.
struct Worker<T> {
    /// The channel the clients share, on which the validation scenarios call `ValidationBench` by
    /// method path.
    transport: T,
    validation: Validation,
    /// Checks the requests of the validation scenarios before they are sent, with
    /// `--client-validation on`.
    request_check: Option<RequestCheck>,
    client: EchoClient<T>,
    unreliable: UnreliableEchoClient<T>,
    /// The `CompressedEcho` client, which the stream compression modes call instead of `client`.
    compressed: CompressedEchoClient<T>,
    streams: bool,
    scenario: Scenario,
    messages_source: Messages,
    options: CallOptions,
    messages: usize,
    interval: Duration,
    /// How long a `burst-stream` worker leaves its stream idle after each burst.
    pause: Duration,
    bidi: Option<BidirectionalCall<EchoRequest, EchoResponse>>,
    /// The latency above which a counted operation is slow, with `--slow-us`.
    slow: Option<Duration>,
    /// The timeline this worker fills in, until it moves into its result.
    timeline: Option<Timeline>,
    /// The messages that have moved so far, whether or not their operations succeeded, or its
    /// paced echoes that arrived in time, in the window or not, which the wire-byte sampling reads
    /// at the same instants as the wire bytes. A message counts once it has moved, by when its
    /// bytes have, whenever it was scheduled or its operation started.
    delivered: Arc<AtomicU64>,
    /// When the messages of the running operation moved, sharing `delivered`.
    moments: Moments,
}

impl<T> Worker<T>
where
    T: StreamingRpcTransport + Clone,
{
    /// The worker number `index` of the run `params` describes, on `transport`.
    fn new(
        params: &Params,
        transport: &T,
        index: usize,
        request_check: Option<RequestCheck>,
        timeline: Option<Timeline>,
        delivered: &Arc<AtomicU64>,
    ) -> Self {
        Self {
            transport: transport.clone(),
            validation: params.validation,
            request_check,
            client: EchoClient::new(transport.clone()),
            unreliable: UnreliableEchoClient::new(transport.clone()),
            compressed: CompressedEchoClient::new(transport.clone()),
            streams: params.compression.streams(),
            scenario: params.scenario,
            messages_source: Messages::new(params.payload, params.size, index),
            options: params.call_options(),
            messages: params.messages,
            interval: params.interval,
            pause: params.pause,
            bidi: None,
            slow: params.slow,
            timeline,
            delivered: Arc::clone(delivered),
            moments: Moments::new(Arc::clone(delivered)),
        }
    }

    /// The next request: a new message, with nothing else set.
    fn request(&mut self) -> EchoRequest {
        EchoRequest {
            message: self.messages_source.next(),
            ..EchoRequest::default()
        }
    }

    /// Runs one operation of the scenario.
    async fn operation(&mut self) -> Result<Outcome, Error> {
        match self.scenario {
            Scenario::Unary => {
                let request = self.request();
                let call = if self.streams {
                    self.compressed.unary(&request)
                } else {
                    self.client.unary(&request)
                };
                call.options(|_| self.options.clone()).await?;
                Ok(Outcome::delivered(1))
            }
            Scenario::ServerStream => self.server_stream().await,
            Scenario::ClientStream => self.client_stream().await,
            Scenario::Bidi => self.bidi().await,
            Scenario::UnreliableServerStream => self.unreliable_server_stream().await,
            Scenario::UnreliableClientStream => self.unreliable_client_stream().await,
            Scenario::ValidationUnary => {
                let request = bench_request(self.messages_source.next());
                trevrpc::client::unary::<_, _, EchoResponse, _>(
                    &self.transport,
                    self.validation.unary_path(),
                    &request,
                    self.options.clone(),
                    trevrpc::codec::Prost,
                )
                .request_check(self.request_check.clone())
                .await?;
                Ok(Outcome::delivered(1))
            }
            Scenario::ValidationClientStream => self.validation_client_stream().await,
            Scenario::Paced
            | Scenario::UnreliablePaced
            | Scenario::PacedBulk
            | Scenario::PacedBackground
            | Scenario::BurstStream
            | Scenario::Live
            | Scenario::LiveDroppable
            | Scenario::LiveVideo
            | Scenario::LiveVideoLayers
            | Scenario::LiveVideoUrgent => Err(Error::from(trevrpc::Status::internal(
                "the paced, burst and live scenarios run on a schedule, not in operations",
            ))),
        }
    }

    // `&mut self` because the bidi call makes `Worker` not `Sync`, and a shared reference held
    // across an await would make the spawned worker not `Send`.
    async fn server_stream(&mut self) -> Result<Outcome, Error> {
        use futures_util::StreamExt as _;

        let request = EchoRequest {
            count: u32::try_from(self.messages).unwrap_or(u32::MAX),
            ..self.request()
        };
        let mut responses = self
            .client
            .server_stream(&request)
            .options(|_| self.options.clone())
            .await?;
        let mut received = 0_usize;
        while let Some(response) = responses.next().await {
            response?;
            received = received.saturating_add(1);
            self.moments.moved();
        }
        short_stream_check(received, self.messages)?;
        Ok(Outcome::delivered(count_of(received)))
    }

    // `&mut self`: see `server_stream`.
    async fn client_stream(&mut self) -> Result<Outcome, Error> {
        let call = if self.streams {
            self.compressed.client_stream()
        } else {
            self.client.client_stream()
        }
        .options(|_| self.options.clone())
        .await?;
        self.send_client_stream(call, Self::request).await
    }

    // `&mut self`: see `server_stream`.
    async fn validation_client_stream(&mut self) -> Result<Outcome, Error> {
        let call = trevrpc::client::client_streaming(
            &self.transport,
            self.validation.client_stream_path(),
            self.options.clone(),
            trevrpc::codec::Prost,
        )
        .request_check(self.request_check.clone())
        .await?;
        self.send_client_stream(call, |worker| bench_request(worker.messages_source.next()))
            .await
    }

    /// Sends `messages` requests that `request` builds on a client stream, then checks that the
    /// response counts them.
    async fn send_client_stream<Req>(
        &mut self,
        call: ClientStreamingCall<Req, EchoResponse>,
        request: impl Fn(&mut Self) -> Req,
    ) -> Result<Outcome, Error>
    where
        Req: prost::Message + Send + 'static,
    {
        for _ in 0..self.messages {
            call.send(request(self)).await?;
            self.moments.moved();
        }
        let response = call.close_and_recv().await?;
        short_stream_check(
            usize::try_from(response.index).unwrap_or(usize::MAX),
            self.messages,
        )?;
        Ok(Outcome::delivered(count_of(self.messages)))
    }

    /// One request asks for `messages` responses; the operation ends with the status, and the
    /// responses that did not arrive are lost.
    // `&mut self`: see `server_stream`.
    async fn unreliable_server_stream(&mut self) -> Result<Outcome, Error> {
        use futures_util::StreamExt as _;

        let (sender, mut responses) = self
            .unreliable
            .bidi()
            .options(|_| self.options.clone())
            .await?
            .split();
        let wanted = u32::try_from(self.messages).unwrap_or(u32::MAX);
        sender
            .send(EchoRequest {
                count: wanted,
                ..self.request()
            })
            .await?;
        sender.finish()?;
        let mut delivered = 0_u64;
        while let Some(response) = responses.next().await {
            response?;
            delivered = delivered.saturating_add(1);
            self.moments.moved();
        }
        Ok(Outcome::unreliable(u64::from(wanted), delivered))
    }

    /// `messages` requests ask for no responses; the server counts the ones that arrived, and
    /// the rest are lost.
    // `&mut self`: see `server_stream`.
    async fn unreliable_client_stream(&mut self) -> Result<Outcome, Error> {
        use futures_util::StreamExt as _;

        let (sender, mut responses) = self
            .unreliable
            .bidi()
            .options(|_| self.options.clone())
            .await?
            .split();
        for _ in 0..self.messages {
            let request = self.request();
            sender.send(request).await?;
        }
        sender.finish()?;
        while let Some(response) = responses.next().await {
            response?;
        }
        let received = responses
            .terminal_metadata()
            .and_then(|metadata| metadata.get(RECEIVED_METADATA_KEY))
            .and_then(|value| std::str::from_utf8(value).ok())
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| {
                Error::from(trevrpc::Status::internal(format!(
                    "the status has no {RECEIVED_METADATA_KEY} metadata"
                )))
            })?;
        Ok(Outcome::unreliable(count_of(self.messages), received))
    }

    /// Opens an `UnreliableEcho.Bidi` stream for `unreliable-paced`, or an `Echo.Bidi` stream for
    /// the other paced scenarios, and sends the messages of `schedule` from `next`
    /// on, recording their echoes and counting those in time as delivered, until the schedule ends
    /// or the stream fails. `next` is left at the first message not sent.
    async fn paced_stream(
        &mut self,
        schedule: &mut Schedule,
        next: &mut usize,
    ) -> Result<(), Error> {
        use futures_util::StreamExt as _;

        let call = if self.scenario == Scenario::UnreliablePaced {
            self.unreliable
                .bidi()
                .options(|_| self.options.clone())
                .await?
        } else {
            self.client.bidi().options(|_| self.options.clone()).await?
        };
        let (sender, mut responses) = call.split();
        let Schedule {
            base,
            sent,
            rtts,
            timeline,
        } = schedule;
        let (base, interval, sent) = (*base, self.interval, &*sent);
        let messages = &mut self.messages_source;
        let delivered = &*self.delivered;
        let sending = async {
            while let Some(sent_at) = sent.get(*next) {
                tokio::time::sleep_until(scheduled(base, interval, *next)).await;
                let request = EchoRequest {
                    message: paced_message(*next, &messages.next()),
                    count: 1,
                    ..EchoRequest::default()
                };
                sent_at.store(since(base), Ordering::Relaxed);
                sender.send(request).await?;
                *next = next.saturating_add(1);
            }
            sender.finish()
        };
        let receiving = async {
            while let Some(response) = responses.next().await {
                let response = response?;
                let arrived = since(base);
                let (rtt, sent_at) = paced_sequence(&response.message)
                    .and_then(|sequence| rtts.get_mut(sequence).zip(sent.get(sequence)))
                    .map(|(rtt, sent_at)| (rtt, sent_at.load(Ordering::Relaxed)))
                    .filter(|&(_, sent_at)| sent_at != UNSENT)
                    .ok_or_else(|| {
                        Error::from(trevrpc::Status::internal(
                            "an echo carries no message number that was sent",
                        ))
                    })?;
                if record_echo(rtt, sent_at, arrived, delivered)
                    && let Some(timeline) = timeline.as_mut()
                    && let Some(at) = base.checked_add(Duration::from_nanos(arrived))
                {
                    timeline.record(at, 1);
                }
            }
            Ok(())
        };
        tokio::try_join!(sending, receiving).map(drop)
    }

    async fn bidi(&mut self) -> Result<Outcome, Error> {
        let request = self.request();
        let call = match &mut self.bidi {
            Some(call) => call,
            empty @ None => {
                let call = if self.streams {
                    self.compressed.bidi()
                } else {
                    self.client.bidi()
                };
                empty.insert(call.options(|_| self.options.clone()).await?)
            }
        };
        let sent = call.send(request).await;
        let result = match sent {
            Ok(()) => call.recv().await.and_then(|response| {
                response.map(drop).ok_or_else(|| {
                    Error::from(trevrpc::Status::unavailable("bidi stream ended early"))
                })
            }),
            Err(error) => Err(error),
        };
        if result.is_err() {
            // A failed stream is gone; the next operation opens a fresh one.
            self.bidi = None;
        }
        result.map(|()| Outcome::delivered(1))
    }
}

/// What a paced worker knows of its messages, one scheduled every `interval` from
/// `base`.
struct Schedule {
    base: Instant,
    /// When each message was sent, in nanoseconds after `base`, or `UNSENT`. The sending half of
    /// the stream writes it and the receiving half reads it.
    sent: Vec<AtomicU64>,
    /// How long after its send each message was echoed, if it was.
    rtts: Vec<Option<Duration>>,
    /// The timeline the echoes that arrive in time count in.
    timeline: Option<Timeline>,
}

/// The send time of a message not sent.
const UNSENT: u64 = u64::MAX;

/// Records the echo of a message sent `sent_at` and echoed `arrived` nanoseconds after the
/// schedule's base in its `rtt`, unless an earlier echo already was, and counts it in `delivered`
/// if it arrived within `PACED_DEADLINE` of the send. Returns whether it counted.
fn record_echo(
    rtt: &mut Option<Duration>,
    sent_at: u64,
    arrived: u64,
    delivered: &AtomicU64,
) -> bool {
    if rtt.is_some() {
        return false;
    }
    let echoed = Duration::from_nanos(arrived.saturating_sub(sent_at));
    *rtt = Some(echoed);
    let in_time = echoed <= PACED_DEADLINE;
    if in_time {
        delivered.fetch_add(1, Ordering::Relaxed);
    }
    in_time
}

/// Nanoseconds from `base` to now.
fn since(base: Instant) -> u64 {
    u64::try_from(base.elapsed().as_nanos()).unwrap_or(UNSENT.saturating_sub(1))
}

/// When message `sequence` of a schedule that starts at `base` is sent.
fn scheduled(base: Instant, interval: Duration, sequence: usize) -> Instant {
    let offset = interval.saturating_mul(u32::try_from(sequence).unwrap_or(u32::MAX));
    base.checked_add(offset).unwrap_or(base)
}

/// The request message of paced message number `sequence`: the number in decimal and
/// a space in place of the start of `payload`.
fn paced_message(sequence: usize, payload: &str) -> String {
    let mut message = format!("{sequence} ");
    if let Some(rest) = payload.get(message.len()..).filter(|rest| !rest.is_empty()) {
        message.push_str(rest);
    }
    message
}

/// The message number a paced echo carries.
fn paced_sequence(message: &str) -> Option<usize> {
    message.split_once(' ')?.0.parse().ok()
}

/// A message count as the 64-bit counter the report uses.
fn count_of(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

fn short_stream_check(got: usize, want: usize) -> Result<(), Error> {
    if got == want {
        Ok(())
    } else {
        Err(Error::from(trevrpc::Status::internal(format!(
            "stream carried {got} messages, want {want}"
        ))))
    }
}

/// Runs the worker's scenario from the start of the warmup to the end of the window.
async fn work<T>(worker: Worker<T>, window: Window) -> WorkerResult
where
    T: StreamingRpcTransport + Clone,
{
    if worker.scenario.paced() {
        paced(worker, window).await
    } else if worker.scenario.burst() {
        burst_stream(worker, window).await
    } else {
        operations(worker, window).await
    }
}

/// What a live worker needs.
struct LiveRun {
    /// Whether it calls `DroppableFrames` rather than `Frames`.
    droppable: bool,
    request: LiveRequest,
    options: CallOptions,
    slow: Option<Duration>,
    timeline: Option<Timeline>,
    /// The measured window by the wall clock, which the frames' stamps are on.
    wall_window: WallWindow,
}

/// Makes one call of `LiveBench` for the whole run and reads its frames until the window ends, then
/// cancels it. Afterwards it turns the arrivals into the staleness of the newest frame at every
/// millisecond of the window (the worker's `latencies`), the frames that arrived inside the window
/// (`messages`) and the frames due inside it that never did (`lost`). For video-shaped frames
/// (`gop`), a frame counts at the time it could be decoded, and a keyframe's latency is how long
/// after it was due it arrived, or for one that never did until its call ended
/// (`keyframes`, `keyframes_lost`). A call that fails counts an error, and a new one
/// replaces it.
async fn live_work<T>(transport: T, run: LiveRun, window: Window) -> WorkerResult
where
    T: StreamingRpcTransport + Clone,
{
    let LiveRun {
        droppable,
        request,
        options,
        slow,
        timeline,
        wall_window,
    } = run;
    let (rate, gop) = (request.rate, request.gop);
    let recording = live::record(
        transport,
        droppable,
        request,
        options,
        window.start,
        window.end,
    )
    .await;
    let calls = if gop == 0 {
        recording.calls
    } else {
        recording
            .calls
            .iter()
            .map(|call| live::decodable(call, gop))
            .collect()
    };
    let (keyframes, keyframes_lost) = if gop == 0 {
        (Vec::new(), 0)
    } else {
        live::keyframes(&calls, gop, wall_window, live::cutoff_us(wall_window), rate)
    };
    let analysis = live::analyze(&calls, wall_window, rate, slow);
    let mut timeline = timeline;
    if let Some(timeline) = timeline.as_mut() {
        for &arrived in &analysis.arrived {
            if let Some(at) = window.start.checked_add(arrived) {
                timeline.record(at, 1);
            }
        }
    }
    WorkerResult {
        latencies: analysis.staleness,
        keyframes,
        keyframes_lost,
        slow: analysis.slow,
        timeline,
        messages: count_of(analysis.arrived.len()),
        lost: analysis.lost,
        errors: recording.errors,
        ..WorkerResult::default()
    }
}

/// Sends a message that asks for one echo every `interval`, as real-time traffic does, and reads
/// the echoes as they arrive. Sending goes on past the window, so the echoes of its last messages
/// arrive under the same load. Each message scheduled inside the window is one operation:
/// delivered, with the time from its send to its echo, if the echo arrives within
/// `PACED_DEADLINE` of the send, and lost otherwise. Every echo that arrives in time, in the window
/// or not, counts in the worker's `delivered` as it arrives.
async fn paced<T>(mut worker: Worker<T>, window: Window) -> WorkerResult
where
    T: StreamingRpcTransport + Clone,
{
    let mut result = WorkerResult::default();
    let base = Instant::now();
    let stop = window.end.checked_add(PACED_DEADLINE).unwrap_or(window.end);
    let total = stop
        .saturating_duration_since(base)
        .as_nanos()
        .checked_div(worker.interval.as_nanos())
        .and_then(|count| usize::try_from(count).ok())
        .unwrap_or(0)
        .saturating_add(1);
    let mut schedule = Schedule {
        base,
        sent: (0..total).map(|_| AtomicU64::new(UNSENT)).collect(),
        rtts: vec![None; total],
        timeline: worker.timeline.take(),
    };
    let mut next = 0;
    while next < total {
        let streamed = timeout_at(
            window.straggler_deadline(),
            worker.paced_stream(&mut schedule, &mut next),
        )
        .await;
        let message = match streamed {
            Ok(Ok(())) => break,
            Ok(Err(error)) => error.to_string(),
            Err(_) => "stream timed out".to_owned(),
        };
        let failed = Instant::now();
        if failed >= window.start && failed <= window.end {
            let count = result.errors.entry(message).or_default();
            *count = count.saturating_add(1);
        }
        if failed >= window.straggler_deadline() {
            break;
        }
        sleep(ERROR_BACKOFF).await;
        // The messages whose time passed while the stream was down are lost, not sent late.
        let due = Instant::now()
            .saturating_duration_since(base)
            .as_nanos()
            .checked_div(worker.interval.as_nanos())
            .and_then(|count| usize::try_from(count).ok())
            .unwrap_or(0);
        next = next.max(due.saturating_add(1));
    }
    result.timeline = schedule.timeline;
    for (sequence, rtt) in schedule.rtts.into_iter().enumerate() {
        let rtt = rtt.filter(|rtt| *rtt <= PACED_DEADLINE);
        let sent = scheduled(base, worker.interval, sequence);
        if sent < window.start || sent >= window.end {
            continue;
        }
        match rtt {
            Some(rtt) => {
                result.latencies.push(rtt);
                result.messages = result.messages.saturating_add(1);
                if worker.slow.is_some_and(|slow| rtt > slow) {
                    result.slow = result.slow.saturating_add(1);
                }
            }
            None => result.lost = result.lost.saturating_add(1),
        }
    }
    result
}

/// Loops operations until the window ends, counting those that finish inside it and the messages
/// of successful ones that move inside it.
async fn operations<T>(mut worker: Worker<T>, window: Window) -> WorkerResult
where
    T: StreamingRpcTransport + Clone,
{
    let mut result = WorkerResult {
        timeline: worker.timeline.take(),
        ..WorkerResult::default()
    };
    loop {
        let started = Instant::now();
        if started >= window.end {
            return result;
        }
        worker.moments.times.clear();
        let outcome = timeout_at(window.straggler_deadline(), worker.operation()).await;
        let outcome = match outcome {
            Ok(Ok(moved)) => {
                if worker.moments.times.is_empty() {
                    // Before finished is read, so that an operation that ends in the window is
                    // delivered before the end sample.
                    worker
                        .delivered
                        .fetch_add(moved.messages, Ordering::Relaxed);
                }
                Ok(moved)
            }
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err("operation timed out".to_owned()),
        };
        let finished = Instant::now();
        let failed = outcome.is_err();
        result.count(
            window,
            started,
            finished,
            outcome,
            &worker.moments.times,
            worker.slow,
        );
        if failed {
            worker.bidi = None;
            // Do not spin on a dead connection.
            sleep(ERROR_BACKOFF).await;
        }
    }
}

/// The stream of a `burst-stream` worker, which a test replaces.
trait BurstStream: Send {
    fn send(&mut self, request: EchoRequest) -> impl Future<Output = Result<(), Error>> + Send;
    fn recv(&mut self) -> impl Future<Output = Result<Option<EchoResponse>, Error>> + Send;
}

impl BurstStream for BidirectionalCall<EchoRequest, EchoResponse> {
    fn send(&mut self, request: EchoRequest) -> impl Future<Output = Result<(), Error>> + Send {
        Self::send(self, request)
    }

    fn recv(&mut self) -> impl Future<Output = Result<Option<EchoResponse>, Error>> + Send {
        Self::recv(self)
    }
}

/// What a `burst-stream` worker needs besides its stream.
struct BurstRun {
    messages_source: Messages,
    /// The echoes of a burst.
    count: usize,
    /// How long the stream stays idle after a burst.
    pause: Duration,
    slow: Option<Duration>,
    timeline: Option<Timeline>,
    /// The worker's `delivered`, and when each echo of the running burst arrived.
    moments: Moments,
}

/// Runs a `burst-stream` worker on its `Echo.Bidi` stream.
async fn burst_stream<T>(worker: Worker<T>, window: Window) -> WorkerResult
where
    T: StreamingRpcTransport + Clone,
{
    let Worker {
        client,
        options,
        messages_source,
        messages,
        pause,
        slow,
        timeline,
        moments,
        ..
    } = worker;
    let run = BurstRun {
        messages_source,
        count: messages,
        pause,
        slow,
        timeline,
        moments,
    };
    burst_work(
        move || {
            let (client, options) = (client.clone(), options.clone());
            async move { client.bidi().options(|_| options.clone()).await }
        },
        run,
        window,
    )
    .await
}

/// Keeps one stream that `open` makes and sends bursts on it until the window ends: one request,
/// `{message, count: messages}`, asks for the whole burst, which the worker reads, and then the
/// stream stays idle for `pause`, or until the window ends if that comes first. The stream is
/// opened before a burst begins, so a burst is timed from its request. Each burst is one
/// operation, from its request to its last echo, counted when it finishes inside the window; its
/// echoes count in `messages` when they arrive there, and each has a latency from the request to
/// its arrival. Only the time in bursts counts towards `msgs_per_sec`: the part of each successful
/// burst inside the window adds to the worker's busy time. A failed burst counts one error, and
/// the worker opens a new stream.
async fn burst_work<S, O, F>(mut open: O, mut run: BurstRun, window: Window) -> WorkerResult
where
    S: BurstStream,
    O: FnMut() -> F + Send,
    F: Future<Output = Result<S, Error>> + Send,
{
    let mut result = WorkerResult {
        timeline: run.timeline.take(),
        ..WorkerResult::default()
    };
    let mut call: Option<S> = None;
    // The requests sent on the current stream, which number the echoes' indexes.
    let mut sent = 0_u32;
    let mut resting = false;
    loop {
        if resting {
            // A pause that would outlast the window ends with it.
            let wake = Instant::now()
                .checked_add(run.pause)
                .map_or(window.end, |wake| wake.min(window.end));
            sleep_until(wake).await;
        }
        resting = true;
        let stream = match &mut call {
            Some(stream) => stream,
            empty @ None => match within_straggler_deadline(window, open()).await {
                Ok(stream) => {
                    sent = 0;
                    empty.insert(stream)
                }
                Err(message) => {
                    let failed = Instant::now();
                    result.fail(window, failed, message);
                    if failed >= window.end {
                        return result;
                    }
                    sleep(ERROR_BACKOFF).await;
                    continue;
                }
            },
        };
        let began = Instant::now();
        if began >= window.end {
            return result;
        }
        run.moments.times.clear();
        let outcome = within_straggler_deadline(window, burst(stream, &mut run, sent)).await;
        sent = sent.saturating_add(1);
        let finished = Instant::now();
        let failed = outcome.is_err();
        result.count_burst(
            window,
            began,
            finished,
            outcome,
            &run.moments.times,
            run.slow,
        );
        if failed {
            // A failed stream is gone; the next burst opens a fresh one.
            call = None;
            sleep(ERROR_BACKOFF).await;
        }
    }
}

/// Sends burst number `index` of its stream, and reads its echoes, each of which must be of
/// the request, noting when it arrived.
async fn burst<S: BurstStream>(call: &mut S, run: &mut BurstRun, index: u32) -> Result<(), Error> {
    let message = run.messages_source.next();
    let length = message.len();
    call.send(EchoRequest {
        message,
        count: u32::try_from(run.count).unwrap_or(u32::MAX),
        ..EchoRequest::default()
    })
    .await?;
    for _ in 0..run.count {
        let response = call.recv().await?.ok_or_else(|| {
            Error::from(trevrpc::Status::unavailable(
                "the stream ended inside a burst",
            ))
        })?;
        if response.message.len() != length || response.index != index {
            return Err(Error::from(trevrpc::Status::internal(format!(
                "echo of request {} has {} bytes, want request {index} and {length} bytes",
                response.index,
                response.message.len()
            ))));
        }
        run.moments.moved();
    }
    Ok(())
}

/// Waits for `work`, which fails with its error's message, or with a timeout if it runs on past
/// the window's straggler deadline, so a hung stream cannot stall the run.
async fn within_straggler_deadline<R>(
    window: Window,
    work: impl Future<Output = Result<R, Error>>,
) -> Result<R, String> {
    match timeout_at(window.straggler_deadline(), work).await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => Err("operation timed out".to_owned()),
    }
}

/// Runs the workers and the wire-byte sampling over `transport`, and returns with them the
/// responses the bulk calls received, for the scenarios that run them.
#[allow(clippy::too_many_lines)]
async fn measure<T>(
    transports: Vec<T>,
    params: &Params,
    link: &Link,
) -> Result<(Vec<WorkerResult>, Option<WireSample>, Option<u64>), BoxError>
where
    T: StreamingRpcTransport + Clone,
{
    let now = Instant::now();
    let wall = SystemTime::now();
    let start = now
        .checked_add(params.warmup)
        .ok_or("--warmup is too long")?;
    let window = Window {
        start,
        end: start
            .checked_add(params.duration)
            .ok_or("--duration is too long")?,
    };
    let start_unix_us = (params.timeline.is_some() || params.scenario.live())
        .then(|| {
            wall.checked_add(params.warmup)
                .ok_or_else(|| BoxError::from("--warmup is too long"))
                .and_then(unix_micros)
        })
        .transpose()?;
    let delivered: Vec<Arc<AtomicU64>> = (0..params.concurrency)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let bulk = params.scenario.bulk().then(|| {
        let mut options = params.call_options();
        if let Some(priority) = params.scenario.bulk_priority() {
            options = options.with_priority(priority);
        }
        BulkCalls::spawn(&transports, &options)
    });
    let wall_window = start_unix_us
        .map(|start_us| -> Result<WallWindow, BoxError> {
            let window_us = i64::try_from(params.duration.as_micros())?;
            let start_us = i64::try_from(start_us)?;
            Ok(WallWindow {
                start_us,
                end_us: start_us.saturating_add(window_us),
            })
        })
        .transpose()?;
    // The workers share the compiled rules.
    let request_check = params
        .client_validation
        .is_on()
        .then(|| params.validation.request_check())
        .flatten();
    let workers: Vec<_> = (0..params.concurrency)
        .zip(transports.iter().cycle())
        .zip(&delivered)
        .map(|((index, transport), delivered)| {
            let timeline = params
                .timeline
                .zip(start_unix_us)
                .map(|(bucket, unix_us)| Timeline::new(window, unix_us, bucket));
            if let Some(wall_window) = wall_window.filter(|_| params.scenario.live()) {
                return tokio::spawn(live_work(
                    transport.clone(),
                    LiveRun {
                        droppable: params.scenario.droppable(),
                        request: params.live_request(),
                        options: params.call_options(),
                        slow: params.slow,
                        timeline,
                        wall_window,
                    },
                    window,
                ));
            }
            tokio::spawn(work(
                Worker::new(
                    params,
                    transport,
                    index,
                    request_check.clone(),
                    timeline,
                    delivered,
                ),
                window,
            ))
        })
        .collect();

    // The wire bytes are counted between when this task wakes at the start and at the end of the
    // window, which a busy machine delays, so the messages they are divided by are counted between
    // the same two instants rather than over the window.
    let delivered_so_far = || {
        delivered.iter().fold(0_u64, |total, count| {
            total.saturating_add(count.load(Ordering::Relaxed))
        })
    };
    // The bulk calls' bytes would count against the paced messages.
    let wire_bytes = || {
        link.wire_bytes()
            .filter(|_| bulk.is_none() && !params.scenario.live())
    };
    tokio::time::sleep_until(window.start).await;
    let before = wire_bytes().map(|bytes| (bytes, delivered_so_far()));
    tokio::time::sleep_until(window.end).await;
    let after = wire_bytes().map(|bytes| (bytes, delivered_so_far()));
    let wire = before.zip(after).map(
        |((bytes_before, delivered_before), (bytes_after, delivered_after))| WireSample {
            bytes: bytes_after.saturating_sub(bytes_before),
            delivered: delivered_after.saturating_sub(delivered_before),
        },
    );

    let mut results = Vec::with_capacity(workers.len());
    for worker in workers {
        results.push(worker.await?);
    }
    let bulk_msgs = bulk.as_ref().map(BulkCalls::received);
    Ok((results, wire, bulk_msgs))
}

/// The bulk calls of `paced-bulk` and `paced-background`, one per transport, and the responses
/// they received. Dropping it aborts them, so that none outlives `measure` however it returns.
struct BulkCalls {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    received: Arc<AtomicU64>,
}

impl BulkCalls {
    fn spawn<T>(transports: &[T], options: &CallOptions) -> Self
    where
        T: StreamingRpcTransport + Clone,
    {
        let received = Arc::new(AtomicU64::new(0));
        let tasks = transports
            .iter()
            .map(|transport| {
                tokio::spawn(run_bulk(
                    EchoClient::new(transport.clone()),
                    options.clone(),
                    Arc::clone(&received),
                ))
            })
            .collect();
        Self { tasks, received }
    }

    fn received(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }
}

impl Drop for BulkCalls {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// The size of each response of the bulk call of `paced-bulk` and `paced-background`.
const BULK_MESSAGE_SIZE: usize = 16 * 1024;
/// The responses the bulk call asks for: more than any run receives, so that the server always
/// has response data queued.
const BULK_MESSAGES: u32 = 1 << 20;

/// Keeps one bulk call running on `client` until aborted, reading its responses as fast as they
/// arrive, and opens another whenever one ends. It adds each response to `received`, which the
/// report gives as `bulk_msgs`, so that a run whose bulk call never moved fails instead of passing
/// for `paced`.
async fn run_bulk<T>(client: EchoClient<T>, options: CallOptions, received: Arc<AtomicU64>)
where
    T: StreamingRpcTransport + Clone,
{
    use futures_util::StreamExt as _;

    let request = EchoRequest {
        message: "b".repeat(BULK_MESSAGE_SIZE),
        count: BULK_MESSAGES,
        ..EchoRequest::default()
    };
    loop {
        let failed = match client
            .server_stream(&request)
            .options(|_| options.clone())
            .await
        {
            Ok(mut responses) => {
                let mut failed = false;
                while let Some(response) = responses.next().await {
                    if response.is_err() {
                        failed = true;
                        break;
                    }
                    received.fetch_add(1, Ordering::Relaxed);
                }
                failed
            }
            Err(_) => true,
        };
        if failed {
            // Do not spin on a dead connection.
            sleep(ERROR_BACKOFF).await;
        }
    }
}

/// Runs the load and prints the JSON report.
pub async fn run(flags: &Flags) -> Result<(), BoxError> {
    let params = Params::parse(flags)?;
    let link = Link::connect(flags, &params).await?;
    let measured = measure(link.transports(), &params, &link).await;
    link.close().await;
    let (results, wire, bulk_msgs) = measured?;

    let mut report = Report::new(&params, link.name(), results, wire)?;
    report.bulk_msgs = bulk_msgs;
    println!("{}", report.json());
    Ok(())
}

/// The failures of every worker counted by message, most frequent first.
fn error_breakdown(results: &[WorkerResult]) -> Vec<(&str, u64)> {
    let mut totals = BTreeMap::<&str, u64>::new();
    for (message, failures) in results.iter().flat_map(|result| &result.errors) {
        let total = totals.entry(message).or_default();
        *total = total.saturating_add(*failures);
    }
    let mut breakdown: Vec<_> = totals.into_iter().collect();
    breakdown.sort_by_key(|&(_, failures)| std::cmp::Reverse(failures));
    breakdown
}

struct Report {
    scenario: Scenario,
    /// Messages per second per worker, for the paced and live scenarios.
    rate: Option<f64>,
    payload: Payload,
    compression: CompressionMode,
    /// The rules the requests carried, for the validation scenarios.
    validation: Option<Validation>,
    /// Whether the requests were checked before they were sent, for the validation scenarios.
    client_validation: Option<ClientValidation>,
    transport: &'static str,
    size: usize,
    metadata_size: usize,
    connection_metadata: bool,
    concurrency: usize,
    connections: usize,
    duration: f64,
    ops: u64,
    msgs: u64,
    /// Messages sent but not delivered, for the unreliable scenarios.
    lost: u64,
    errors: u64,
    /// Sorted ascending.
    latencies: Vec<Duration>,
    /// For the video scenarios, sorted ascending: how long after it was due each keyframe due
    /// inside the window arrived, counting one that never arrived at the end of its call, a lower
    /// bound.
    keyframes: Vec<Duration>,
    /// For the video scenarios, how many of those keyframes never arrived.
    keyframes_lost: u64,
    /// The mean payload of a message in bytes, which `bytes_per_sec` counts.
    mean_frame_size: f64,
    /// The wire bytes and the messages to divide them by.
    wire: Option<(u64, u64)>,
    /// The operations or paced messages slower than `--slow-us`, if it is set.
    slow: Option<u64>,
    /// The messages delivered in each interval of the window, if `--timeline-ms` is set.
    timeline: Option<Timeline>,
    /// The responses the bulk calls received over the whole run, warmup included, for the
    /// scenarios that run them.
    bulk_msgs: Option<u64>,
    /// The pause between bursts, and the time the workers spent in bursts inside the window summed
    /// over them, for `burst-stream`.
    burst: Option<BurstReport>,
}

/// What only `burst-stream` reports.
struct BurstReport {
    pause: Duration,
    busy: Duration,
}

impl Report {
    fn new(
        params: &Params,
        transport: &'static str,
        results: Vec<WorkerResult>,
        wire: Option<WireSample>,
    ) -> Result<Self, BoxError> {
        let paced = params.scenario.paced();
        let breakdown = error_breakdown(&results);
        let errors = breakdown.iter().map(|&(_, failures)| failures).sum();
        if errors > 0 {
            eprintln!("bench: {errors} operations failed:");
            for (message, failures) in breakdown.into_iter().take(ERROR_BREAKDOWN_LEN) {
                eprintln!("bench:   {failures} x {message}");
            }
        }
        let msgs = results
            .iter()
            .fold(0_u64, |total, result| total.saturating_add(result.messages));
        let lost = results
            .iter()
            .fold(0_u64, |total, result| total.saturating_add(result.lost));
        // The wire bytes are divided by the messages delivered in the same interval. The live
        // scenarios report none.
        let wire = wire.filter(|_| !params.scenario.live()).map(|sample| {
            let wire_msgs = if sample.delivered > 0 {
                sample.delivered
            } else {
                // A sampler starved until the window had passed sees no message; the window's
                // are then the only count there is.
                msgs
            };
            (sample.bytes, wire_msgs)
        });
        let slow = params.slow.map(|_| {
            results
                .iter()
                .fold(0_u64, |total, result| total.saturating_add(result.slow))
        });
        let timeline = if params.timeline.is_some() {
            results
                .iter()
                .filter_map(|result| result.timeline.clone())
                .reduce(|mut total, timeline| {
                    total.absorb(&timeline);
                    total
                })
        } else {
            None
        };
        let burst = params.scenario.burst().then(|| BurstReport {
            pause: params.pause,
            busy: results.iter().fold(Duration::ZERO, |total, result| {
                total.saturating_add(result.busy)
            }),
        });
        let operations = results.iter().fold(0_u64, |total, result| {
            total.saturating_add(result.operations)
        });
        let (keyframes, keyframes_lost) = sorted_keyframes(params.scenario, &results);
        let mut latencies: Vec<Duration> = results
            .into_iter()
            .flat_map(|result| result.latencies)
            .collect();
        latencies.sort_unstable();
        // A live worker's samples are staleness, one per millisecond, not operations: its
        // operations are the frames it received. A burst's are one per echo, and its operations
        // the bursts that finished in the window.
        let ops = if params.scenario.live() {
            msgs
        } else if burst.is_some() {
            operations
        } else {
            u64::try_from(latencies.len())?
        };
        if latencies.is_empty() && msgs == 0 {
            return Err(
                format!("no operation completed in the measured window ({errors} failed)").into(),
            );
        }
        Ok(Self {
            scenario: params.scenario,
            rate: (paced || params.scenario.live()).then_some(params.rate),
            payload: params.payload,
            compression: params.compression,
            validation: params.scenario.validated().then_some(params.validation),
            client_validation: params
                .scenario
                .validated()
                .then_some(params.client_validation),
            transport,
            size: params.size,
            metadata_size: params.metadata_size,
            connection_metadata: params.connection_metadata,
            concurrency: params.concurrency,
            connections: params.connections,
            duration: params.duration.as_secs_f64(),
            ops,
            msgs,
            lost,
            errors,
            latencies,
            keyframes,
            keyframes_lost,
            mean_frame_size: params.mean_frame_size(),
            wire,
            slow,
            timeline,
            bulk_msgs: None,
            burst,
        })
    }

    /// The `{"p50":..,"p90":..,"p99":..,"p999":..}` of `sorted` latencies, in microseconds.
    fn percentiles(sorted: &[Duration]) -> String {
        format!(
            r#"{{"p50":{:.1},"p90":{:.1},"p99":{:.1},"p999":{:.1}}}"#,
            percentile(sorted, 500),
            percentile(sorted, 900),
            percentile(sorted, 990),
            percentile(sorted, 999),
        )
    }

    /// The messages per second: over the window, except for `burst-stream`, which counts only the
    /// time in bursts, the messages over each worker's mean busy time, a worker's rate within its
    /// bursts times the workers.
    fn msgs_per_sec(&self) -> f64 {
        let msgs = count(self.msgs);
        let Some(burst) = &self.burst else {
            return msgs / self.duration;
        };
        let busy = burst.busy.as_secs_f64();
        if busy > 0.0 {
            msgs / (busy / count(u64::try_from(self.concurrency).unwrap_or(u64::MAX)))
        } else {
            0.0
        }
    }

    fn json(&self) -> String {
        // No operation finished inside the window, though messages moved there: there is no
        // latency to report.
        let latency = if self.latencies.is_empty() {
            String::new()
        } else {
            format!(r#","latency_us":{}"#, Self::percentiles(&self.latencies))
        };
        // Only the video scenarios have keyframes, and a window may hold none: it reports the
        // count, 0, without their latencies.
        let keyframe = if !self.scenario.video() {
            String::new()
        } else if self.keyframes.is_empty() {
            format!(r#","keyframes":0,"keyframes_lost":{}"#, self.keyframes_lost)
        } else {
            format!(
                r#","keyframe_us":{},"keyframes":{},"keyframes_lost":{}"#,
                Self::percentiles(&self.keyframes),
                self.keyframes.len(),
                self.keyframes_lost
            )
        };
        let msgs_per_sec = self.msgs_per_sec();
        // Nothing delivered leaves no message to divide the wire bytes by.
        let wire = self
            .wire
            .filter(|&(_, wire_msgs)| wire_msgs > 0)
            .map_or_else(String::new, |(bytes, wire_msgs)| {
                format!(
                    r#","wire_bytes_per_msg":{:.1}"#,
                    count(bytes) / count(wire_msgs)
                )
            });
        let rate = self
            .rate
            .map_or_else(String::new, |rate| format!(r#","rate":{rate:?}"#));
        let validation = self.validation.map_or_else(String::new, |validation| {
            format!(r#","validation":"{}""#, validation.name())
        });
        let client_validation = self
            .client_validation
            .map_or_else(String::new, |client_validation| {
                format!(r#","client_validation":"{}""#, client_validation.name())
            });
        let slow = self
            .slow
            .map_or_else(String::new, |slow| format!(r#","slow":{slow}"#));
        let timeline = self.timeline.as_ref().map_or_else(String::new, |timeline| {
            format!(r#","timeline":{}"#, timeline.json())
        });
        let bulk_msgs = self
            .bulk_msgs
            .map_or_else(String::new, |bulk| format!(r#","bulk_msgs":{bulk}"#));
        let burst = self.burst.as_ref().map_or_else(String::new, |burst| {
            format!(
                r#","pause_s":{:?},"busy_s":{:?}"#,
                burst.pause.as_secs_f64(),
                burst.busy.as_secs_f64()
            )
        });
        format!(
            concat!(
                r#"{{"scenario":"{}","transport":"{}","size":{},"metadata_size":{},"metadata_scope":"{}","#,
                r#""concurrency":{},"connections":{},"duration_s":{:?},"#,
                r#""ops":{},"msgs":{},"errors":{},"ops_per_sec":{:.1},"msgs_per_sec":{:.1},"#,
                r#""bytes_per_sec":{:.1}{}{}{},"lost":{}{}{},"#,
                r#""payload":"{}","compression":"{}"{}{}{}{}{}}}"#,
            ),
            self.scenario.name(),
            self.transport,
            self.size,
            self.metadata_size,
            if self.connection_metadata {
                "connection"
            } else {
                "call"
            },
            self.concurrency,
            self.connections,
            self.duration,
            self.ops,
            self.msgs,
            self.errors,
            count(self.ops) / self.duration,
            msgs_per_sec,
            msgs_per_sec * self.mean_frame_size,
            latency,
            keyframe,
            wire,
            self.lost,
            rate,
            burst,
            self.payload.name(),
            self.compression.name(),
            validation,
            client_validation,
            slow,
            timeline,
            bulk_msgs,
        )
    }
}

/// The keyframe latencies of every worker of a video `scenario`, sorted ascending, and how many of
/// those keyframes never arrived, and none of either for any other.
fn sorted_keyframes(scenario: Scenario, results: &[WorkerResult]) -> (Vec<Duration>, u64) {
    let results = results.iter().filter(|_| scenario.video());
    let lost = results.clone().fold(0_u64, |total, result| {
        total.saturating_add(result.keyframes_lost)
    });
    let mut keyframes: Vec<Duration> = results
        .flat_map(|result| result.keyframes.iter().copied())
        .collect();
    keyframes.sort_unstable();
    (keyframes, lost)
}

/// The nearest-rank percentile `permille / 1000` of `sorted` latencies, in microseconds.
fn percentile(sorted: &[Duration], permille: usize) -> f64 {
    let rank = sorted
        .len()
        .saturating_mul(permille)
        .div_ceil(1000)
        .saturating_sub(1);
    sorted
        .get(rank)
        .or_else(|| sorted.last())
        .map_or(0.0, |latency| latency.as_secs_f64() * 1e6)
}

/// A count as a float for rates; precision loss above 2^53 is irrelevant here.
#[allow(clippy::as_conversions, clippy::cast_precision_loss)]
const fn count(value: u64) -> f64 {
    value as f64
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::time::Instant;

    use quinn::rustls::RootCertStore;
    use trevrpc::client::ChannelConfig;

    use trevrpc::Code;

    use super::{
        BurstRun, BurstStream, Messages, Moments, Outcome, PACED_DEADLINE, Params, Payload, Report,
        Timeline, Window, WireSample, Worker, WorkerResult, burst_work, drain, error_breakdown,
        record_echo,
    };
    use crate::live;
    use crate::proto::{EchoRequest, EchoResponse, LiveRequest, LiveShed, validation_bench_paths};
    use crate::validation::ClientValidation;
    use crate::validation_tests::RecordingTransport;
    use crate::{BoxError, Flags};

    /// A client endpoint whose one connection never drains: it is still trying to reach a socket
    /// that reads nothing, which the caller keeps open.
    fn undrained_endpoint() -> (quinn::Endpoint, quinn::Connecting, std::net::UdpSocket) {
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let remote = silent.local_addr().unwrap();
        let tls = trevrpc::crypto::client_config_builder()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth();
        let endpoint = crate::connect::client_endpoint(remote, &ChannelConfig::new(), tls).unwrap();
        let connecting = endpoint.connect(remote, "localhost").unwrap();
        (endpoint, connecting, silent)
    }

    #[tokio::test]
    async fn drain_gives_up_on_connections_that_do_not_drain_after_its_grace() {
        let (endpoint, _connecting, _silent) = undrained_endpoint();
        let started = std::time::Instant::now();

        assert!(!drain([&endpoint], Duration::from_millis(200)).await);
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(200) && waited < Duration::from_secs(5),
            "waited {waited:?}"
        );
    }

    #[tokio::test]
    async fn drain_returns_once_every_endpoint_is_idle() {
        let (busy, connecting, _silent) = undrained_endpoint();
        drop(connecting);
        busy.close(0u32.into(), b"");
        let idle = undrained_endpoint().0;
        idle.close(0u32.into(), b"");

        assert!(drain([&busy, &idle], Duration::from_secs(30)).await);
    }

    fn worker(errors: &[(&str, u64)]) -> WorkerResult {
        WorkerResult {
            errors: errors
                .iter()
                .map(|&(message, failures)| (message.to_owned(), failures))
                .collect(),
            ..WorkerResult::default()
        }
    }

    #[test]
    fn error_breakdown_sums_across_workers_and_sorts_by_count() {
        let results = [
            worker(&[("operation timed out", 1), ("flow control error", 5)]),
            worker(&[]),
            worker(&[("flow control error", 4), ("connection closed", 2)]),
        ];
        assert_eq!(
            error_breakdown(&results),
            [
                ("flow control error", 9),
                ("connection closed", 2),
                ("operation timed out", 1),
            ]
        );
    }

    /// The wire bytes are divided by the messages delivered between the sample's two instants, not
    /// by the window's: the sampler wakes late on a busy machine, so the two cover different
    /// intervals. The paced scenarios, whose window counts messages by when they were scheduled,
    /// divide the same way.
    #[test]
    fn wire_bytes_are_divided_by_the_messages_of_the_sampled_interval() {
        for scenario in ["unary", "paced", "unreliable-paced"] {
            let params =
                Params::parse(&Flags(HashMap::from([("scenario", scenario.to_owned())]))).unwrap();
            let results = || {
                vec![WorkerResult {
                    latencies: vec![Duration::from_millis(1)],
                    messages: 10,
                    ..WorkerResult::default()
                }]
            };
            let wire = WireSample {
                bytes: 1000,
                delivered: 4,
            };
            let json = Report::new(&params, "quic", results(), Some(wire))
                .unwrap()
                .json();
            assert!(
                json.contains(r#""wire_bytes_per_msg":250.0"#),
                "{scenario}: {json}"
            );

            // A sampler starved past the window saw no message: the window's count is the only
            // one.
            let starved = WireSample {
                bytes: 1000,
                delivered: 0,
            };
            let json = Report::new(&params, "quic", results(), Some(starved))
                .unwrap()
                .json();
            assert!(
                json.contains(r#""wire_bytes_per_msg":100.0"#),
                "{scenario}: {json}"
            );
        }
    }

    /// A paced echo counts as delivered when it arrives, for the wire-byte sampling to read, if it
    /// arrived in time and is the message's first.
    #[test]
    fn paced_echoes_count_as_delivered_when_they_arrive_in_time() {
        let deadline = u64::try_from(PACED_DEADLINE.as_nanos()).unwrap();
        let delivered = AtomicU64::new(0);

        let mut rtt = None;
        assert!(record_echo(&mut rtt, 1_000, 3_000, &delivered));
        assert_eq!(rtt, Some(Duration::from_nanos(2_000)));
        assert_eq!(delivered.load(Ordering::Relaxed), 1);

        // A second echo of the same message changes nothing.
        assert!(!record_echo(&mut rtt, 1_000, 5_000, &delivered));
        assert_eq!(rtt, Some(Duration::from_nanos(2_000)));
        assert_eq!(delivered.load(Ordering::Relaxed), 1);

        // An echo exactly at the deadline is in time; one after it is recorded but lost.
        let mut on_time = None;
        assert!(record_echo(&mut on_time, 0, deadline, &delivered));
        assert_eq!(delivered.load(Ordering::Relaxed), 2);
        let mut late = None;
        assert!(!record_echo(&mut late, 0, deadline + 1, &delivered));
        assert_eq!(late, Some(PACED_DEADLINE + Duration::from_nanos(1)));
        assert_eq!(delivered.load(Ordering::Relaxed), 2);
    }

    /// A worker of the validation scenario `scenario` over `transport`, with the flags `flags`
    /// and the client-side check `--client-validation on` gives it.
    fn validation_worker(
        transport: &Arc<RecordingTransport>,
        scenario: &str,
        flags: &[(&'static str, &str)],
    ) -> Worker<Arc<RecordingTransport>> {
        let mut flags = flags.to_vec();
        flags.push(("scenario", scenario));
        let params = params(&flags).unwrap();
        let request_check = params
            .client_validation
            .is_on()
            .then(|| params.validation.request_check())
            .flatten();
        Worker::new(
            &params,
            transport,
            0,
            request_check,
            None,
            &Arc::new(AtomicU64::new(0)),
        )
    }

    /// The message that breaks the length rule of `StandardBenchRequest` and `CelBenchRequest`.
    const TOO_LONG: &str = "1048577";

    #[tokio::test]
    async fn a_checking_client_rejects_a_unary_request_that_breaks_its_rules_without_sending_it() {
        for (validation, path) in [
            ("standard", validation_bench_paths::STANDARD_UNARY),
            ("cel", validation_bench_paths::CEL_UNARY),
        ] {
            let transport = Arc::new(RecordingTransport::default());
            let flags = [
                ("validation", validation),
                ("client-validation", "on"),
                ("size", TOO_LONG),
                ("payload", "repeat"),
            ];
            let mut worker = validation_worker(&transport, "validation-unary", &flags);
            let status = worker
                .operation()
                .await
                .err()
                .unwrap_or_else(|| panic!("{validation}: the request breaks its rules"))
                .into_status();
            assert_eq!(status.code(), Code::InvalidArgument, "{validation}");
            assert_eq!(transport.calls(), Vec::<String>::new(), "{validation}");

            // The same request without the check is left to the server, as are the requests
            // that keep their rules.
            let flags = [("validation", validation), ("size", TOO_LONG)];
            validation_worker(&transport, "validation-unary", &flags)
                .operation()
                .await
                .unwrap();
            let flags = [("validation", validation), ("client-validation", "on")];
            validation_worker(&transport, "validation-unary", &flags)
                .operation()
                .await
                .unwrap();
            assert_eq!(transport.calls(), [path, path], "{validation}");
        }
    }

    #[tokio::test]
    async fn a_checking_client_rejects_a_streamed_request_that_breaks_its_rules_without_sending_it()
    {
        let transport = Arc::new(RecordingTransport::default());
        let flags = [
            ("validation", "cel"),
            ("client-validation", "on"),
            ("size", TOO_LONG),
        ];
        let status = validation_worker(&transport, "validation-client-stream", &flags)
            .operation()
            .await
            .expect_err("the first request breaks its rules")
            .into_status();
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            transport.calls(),
            [validation_bench_paths::CEL_CLIENT_STREAM]
        );
        assert_eq!(transport.uploaded_count().await, 0);
    }

    #[test]
    fn client_validation_defaults_to_off_and_runs_the_validation_scenarios_only() {
        let off = params(&[]).unwrap();
        assert_eq!(off.client_validation, ClientValidation::Off);
        for scenario in ["validation-unary", "validation-client-stream"] {
            for (value, want) in [("off", ClientValidation::Off), ("on", ClientValidation::On)] {
                let params = params(&[("scenario", scenario), ("client-validation", value)]);
                assert_eq!(
                    params.unwrap().client_validation,
                    want,
                    "{scenario} {value}"
                );
            }
        }
        assert!(params(&[("client-validation", "off")]).is_ok());
        for scenario in ["unary", "client-stream", "paced", "live"] {
            assert!(
                params(&[("scenario", scenario), ("client-validation", "on")]).is_err(),
                "{scenario}"
            );
        }
        for value in ["", "ON", "true", "1"] {
            assert!(
                params(&[
                    ("scenario", "validation-unary"),
                    ("client-validation", value)
                ])
                .is_err(),
                "{value:?}"
            );
        }
    }

    /// Only the validation scenarios echo `client_validation`, next to `validation`.
    #[test]
    fn the_report_echoes_client_validation_for_the_validation_scenarios_only() {
        let report = |flags: &[(&'static str, &str)]| {
            let results = vec![WorkerResult {
                latencies: vec![Duration::from_millis(1)],
                messages: 1,
                ..WorkerResult::default()
            }];
            Report::new(&params(flags).unwrap(), "quic", results, None)
                .unwrap()
                .json()
        };
        for scenario in ["validation-unary", "validation-client-stream"] {
            let json = report(&[("scenario", scenario), ("validation", "cel")]);
            assert!(
                json.contains(r#","validation":"cel","client_validation":"off""#),
                "{json}"
            );
            let json = report(&[
                ("scenario", scenario),
                ("validation", "standard"),
                ("client-validation", "on"),
            ]);
            assert!(
                json.contains(r#","validation":"standard","client_validation":"on""#),
                "{json}"
            );
        }
        let json = report(&[]);
        assert!(!json.contains("validation"), "{json}");
    }

    fn params(flags: &[(&'static str, &str)]) -> Result<Params, BoxError> {
        let mut flags: HashMap<_, _> = flags
            .iter()
            .map(|&(name, value)| (name, value.to_owned()))
            .collect();
        flags
            .entry("scenario")
            .or_insert_with(|| "unary".to_owned());
        Params::parse(&Flags(flags))
    }

    #[test]
    fn the_video_scenarios_ask_for_a_keyframe_a_second_four_times_as_large() {
        for (scenario, shed, urgent) in [
            ("live-video", LiveShed::Keyframes, false),
            ("live-video-layers", LiveShed::Layers, false),
            ("live-video-urgent", LiveShed::Layers, true),
        ] {
            let params =
                params(&[("scenario", scenario), ("size", "16384"), ("rate", "60")]).unwrap();
            assert!(
                params.scenario.video() && params.scenario.live() && params.scenario.droppable()
            );
            let request = params.live_request();
            assert_eq!(
                (request.size, request.gop, request.keyframe_size),
                (16_384, 60, 65_536),
                "{scenario}"
            );
            assert_eq!(request.shed(), shed, "{scenario}");
            assert_eq!(request.keyframe_urgency, urgent.then_some(0), "{scenario}");
            // A group of 60 frames, one of them four times as large.
            assert!((params.mean_frame_size() - 16_384.0 * 63.0 / 60.0).abs() < 1e-9);
        }
        for scenario in ["live", "live-droppable"] {
            let params =
                params(&[("scenario", scenario), ("size", "16384"), ("rate", "60")]).unwrap();
            assert_eq!(
                params.live_request(),
                LiveRequest {
                    size: 16_384,
                    rate: 60.0,
                    ..LiveRequest::default()
                },
                "{scenario}: independent frames"
            );
            assert!((params.mean_frame_size() - 16_384.0).abs() < 1e-9);
        }
        assert_eq!(live::video_gop(0.5), 1);
        let slow = params(&[("scenario", "live-video"), ("size", "100"), ("rate", "0.5")]).unwrap();
        assert_eq!(slow.live_request().gop, 1);
    }

    #[test]
    fn the_video_scenarios_keep_their_keyframes_within_the_frame_limit() {
        let limit = live::MAX_PAYLOAD / live::KEYFRAME_SCALE;
        for scenario in ["live-video", "live-video-layers", "live-video-urgent"] {
            let size = limit.to_string();
            assert!(params(&[("scenario", scenario), ("size", &size)]).is_ok());
            let size = (limit + 1).to_string();
            assert!(params(&[("scenario", scenario), ("size", &size)]).is_err());
            assert!(params(&[("scenario", scenario), ("payload", "records")]).is_err());
            assert!(params(&[("scenario", scenario), ("compression", "stream")]).is_err());
        }
        // The other live scenarios take a frame of the limit.
        let size = live::MAX_PAYLOAD.to_string();
        assert!(params(&[("scenario", "live-droppable"), ("size", &size)]).is_ok());
    }

    /// Only the video scenarios report `keyframe_us`, when they have a keyframe, and the
    /// `keyframes` due and how many were `keyframes_lost`, and their `bytes_per_sec` counts the
    /// mean frame of a group of pictures.
    #[test]
    fn the_report_has_keyframe_latencies_for_the_video_scenarios_only() {
        let report = |scenario: &'static str| {
            let results = vec![WorkerResult {
                latencies: vec![Duration::from_millis(1)],
                keyframes: [4, 2, 8].map(Duration::from_millis).to_vec(),
                keyframes_lost: 1,
                messages: 20,
                ..WorkerResult::default()
            }];
            Report::new(
                &params(&[
                    ("scenario", scenario),
                    ("size", "1000"),
                    ("rate", "20"),
                    ("duration", "1"),
                ])
                .unwrap(),
                "quic",
                results,
                None,
            )
            .unwrap()
            .json()
        };
        let json = report("live-video-layers");
        assert!(
            json.contains(
                r#","keyframe_us":{"p50":4000.0,"p90":8000.0,"p99":8000.0,"p999":8000.0},"keyframes":3,"keyframes_lost":1"#
            ),
            "{json}"
        );
        // 20 messages a second, 23 frames' worth of bytes in each group of 20.
        assert!(json.contains(r#""bytes_per_sec":23000.0"#), "{json}");
        let json = report("live-droppable");
        assert!(!json.contains("keyframe"), "{json}");
        assert!(json.contains(r#""bytes_per_sec":20000.0"#), "{json}");
        // A video window without a keyframe reports none, and no keyframe lost.
        let results = vec![WorkerResult {
            latencies: vec![Duration::from_millis(1)],
            messages: 1,
            ..WorkerResult::default()
        }];
        let params = params(&[("scenario", "live-video")]).unwrap();
        let json = Report::new(&params, "quic", results, None).unwrap().json();
        assert!(!json.contains("keyframe_us"), "{json}");
        assert!(
            json.contains(r#","keyframes":0,"keyframes_lost":0"#),
            "{json}"
        );
    }

    /// A timeline of a window of `duration_ms` from `start`, in buckets of `bucket_ms`.
    fn timeline(start: Instant, duration_ms: u64, bucket_ms: u64) -> Timeline {
        let window = Window {
            start,
            end: start
                .checked_add(Duration::from_millis(duration_ms))
                .unwrap(),
        };
        Timeline::new(
            window,
            1_700_000_000_000_000,
            Duration::from_millis(bucket_ms),
        )
    }

    #[test]
    fn slow_and_timeline_flags_default_to_off_and_reject_unusable_values() {
        let off = params(&[]).unwrap();
        assert_eq!((off.slow, off.timeline), (None, None));
        let zero = params(&[("slow-us", "0"), ("timeline-ms", "0")]).unwrap();
        assert_eq!((zero.slow, zero.timeline), (None, None));
        let on = params(&[("slow-us", "1500"), ("timeline-ms", "50")]).unwrap();
        assert_eq!(on.slow, Some(Duration::from_micros(1500)));
        assert_eq!(on.timeline, Some(Duration::from_millis(50)));

        for (name, value) in [
            ("slow-us", "-1"),
            ("slow-us", "fast"),
            ("slow-us", "1.5"),
            ("timeline-ms", "-50"),
            ("timeline-ms", "often"),
        ] {
            assert!(params(&[(name, value)]).is_err(), "--{name} {value}");
        }
    }

    #[test]
    fn a_timeline_has_a_bucket_for_every_started_interval_of_the_window() {
        let start = Instant::now();
        assert_eq!(timeline(start, 5_000, 50).buckets.len(), 100);
        assert_eq!(timeline(start, 5_000, 1_000).buckets.len(), 5);
        // The last bucket is partial when the interval does not divide the window.
        assert_eq!(timeline(start, 5_000, 300).buckets.len(), 17);
        assert_eq!(timeline(start, 100, 1_000).buckets.len(), 1);
    }

    /// A completion counts in the bucket of its instant, whenever its operation started; one
    /// before the window or at or after its end does not count.
    #[test]
    fn a_timeline_counts_completions_in_the_bucket_of_their_instant() {
        let start = Instant::now() + Duration::from_secs(10);
        let at = |ms: u64| start + Duration::from_millis(ms);
        let mut timeline = timeline(start, 200, 50);
        timeline.record(start - Duration::from_millis(1), 7);
        timeline.record(at(0), 1);
        timeline.record(at(49), 2);
        timeline.record(at(50), 4);
        timeline.record(at(120), 8);
        timeline.record(at(199), 16);
        timeline.record(at(200), 32);
        timeline.record(at(5_000), 64);
        assert_eq!(timeline.buckets, [3, 4, 8, 16]);

        let mut other = super::Timeline {
            buckets: vec![1, 0, 0, 1],
            ..timeline.clone()
        };
        other.absorb(&timeline);
        assert_eq!(other.buckets, [4, 4, 8, 17]);
    }

    #[test]
    fn a_timeline_sums_across_workers_into_the_report() {
        let start = Instant::now() + Duration::from_secs(10);
        let params = params(&[("duration", "0.2"), ("timeline-ms", "50")]).unwrap();
        let results: Vec<_> = (0..3_u64)
            .map(|worker| {
                let mut timeline = timeline(start, 200, 50);
                timeline.record(start + Duration::from_millis(60), worker + 1);
                timeline.record(start + Duration::from_millis(160), 1);
                WorkerResult {
                    latencies: vec![Duration::from_millis(1)],
                    timeline: Some(timeline),
                    ..WorkerResult::default()
                }
            })
            .collect();
        let json = Report::new(&params, "quic", results, None).unwrap().json();
        assert!(
            json.ends_with(
                r#","timeline":{"start_unix_us":1700000000000000,"bucket_ms":50,"msgs":[0,6,0,3]}}"#
            ),
            "{json}"
        );
    }

    #[test]
    fn slow_counts_sum_across_workers_into_the_report() {
        let params = params(&[("slow-us", "1000")]).unwrap();
        let results: Vec<_> = [2, 0, 5]
            .into_iter()
            .map(|slow| WorkerResult {
                latencies: vec![Duration::from_millis(1)],
                slow,
                ..WorkerResult::default()
            })
            .collect();
        let json = Report::new(&params, "quic", results, None).unwrap().json();
        assert!(json.contains(r#","slow":7"#), "{json}");
        assert!(!json.contains("timeline"), "{json}");
    }

    #[test]
    fn slow_and_timeline_are_omitted_when_off() {
        let params = params(&[]).unwrap();
        let results = vec![WorkerResult {
            latencies: vec![Duration::from_millis(1)],
            // A worker that counted them anyway does not put them in the report.
            slow: 3,
            ..WorkerResult::default()
        }];
        let json = Report::new(&params, "quic", results, None).unwrap().json();
        assert!(!json.contains("slow"), "{json}");
        assert!(!json.contains("timeline"), "{json}");
        assert!(
            json.ends_with(r#""payload":"repeat","compression":"none"}"#),
            "{json}"
        );
    }

    /// The window from `from_ms` to `to_ms` after `base`.
    fn window(base: Instant, from_ms: u64, to_ms: u64) -> Window {
        Window {
            start: base.checked_add(Duration::from_millis(from_ms)).unwrap(),
            end: base.checked_add(Duration::from_millis(to_ms)).unwrap(),
        }
    }

    /// One operation straddles the window's start, two finish inside it around a failure, and one
    /// straddles its end: each counts if it finished inside, whenever it started, with its two
    /// messages at its finish.
    #[test]
    fn operations_count_when_they_finish_inside_the_window() {
        let base = Instant::now();
        let at = |ms: u64| base + Duration::from_millis(ms);
        let window = window(base, 50, 250);
        let mut result = WorkerResult {
            timeline: Some(timeline(window.start, 200, 100)),
            ..WorkerResult::default()
        };
        let ok = || Ok(Outcome::delivered(2));
        result.count(window, at(0), at(100), ok(), &[], None);
        result.count(window, at(100), at(130), ok(), &[], None);
        result.count(
            window,
            at(130),
            at(150),
            Err("scripted".to_owned()),
            &[],
            None,
        );
        result.count(window, at(151), at(201), ok(), &[], None);
        result.count(window, at(201), at(401), ok(), &[], None);

        assert_eq!(
            result.latencies,
            [100, 30, 50].map(Duration::from_millis).to_vec()
        );
        assert_eq!(result.messages, 6);
        assert_eq!(result.errors.get("scripted"), Some(&1));
        assert_eq!(result.timeline.unwrap().buckets, [4, 2]);
    }

    /// An operation that moves 100 messages over a second, more than the window holds, counts the
    /// 30 that moved inside it, though it finished after the window: the report has their rate and
    /// no latency.
    #[test]
    fn an_operation_longer_than_the_window_counts_the_messages_that_moved_inside_it() {
        let base = Instant::now();
        let window = window(base, 255, 555);
        let moments: Vec<Instant> = (1..=100)
            .map(|i| base + Duration::from_millis(i * 10))
            .collect();
        let mut result = WorkerResult {
            timeline: Some(timeline(window.start, 300, 100)),
            ..WorkerResult::default()
        };
        result.count(
            window,
            base,
            base + Duration::from_secs(1),
            Ok(Outcome::delivered(100)),
            &moments,
            None,
        );

        assert_eq!(result.latencies, Vec::<Duration>::new());
        assert_eq!(result.messages, 30);
        assert_eq!(result.timeline.as_ref().unwrap().buckets, [10, 10, 10]);
        let params = params(&[("scenario", "server-stream"), ("duration", "0.3")]).unwrap();
        let json = Report::new(&params, "quic", vec![result], None)
            .unwrap()
            .json();
        assert!(
            json.contains(
                r#""ops":0,"msgs":30,"errors":0,"ops_per_sec":0.0,"msgs_per_sec":100.0,"#
            ),
            "{json}"
        );
        assert!(!json.contains("latency_us"), "{json}");
    }

    /// The messages of an operation that failed do not count, though they moved inside the window.
    #[test]
    fn the_messages_of_a_failed_operation_do_not_count() {
        let base = Instant::now();
        let window = window(base, 0, 1_000);
        let moments: Vec<Instant> = (1..=10)
            .map(|i| base + Duration::from_millis(i * 10))
            .collect();
        let mut result = WorkerResult::default();
        result.count(
            window,
            base,
            base + Duration::from_millis(100),
            Err("scripted".to_owned()),
            &moments,
            None,
        );

        assert_eq!(result.messages, 0);
        assert_eq!(result.latencies, Vec::<Duration>::new());
        assert_eq!(result.errors.get("scripted"), Some(&1));
        let params = params(&[]).unwrap();
        let error = Report::new(&params, "quic", vec![result], None)
            .err()
            .unwrap()
            .to_string();
        assert_eq!(
            error,
            "no operation completed in the measured window (1 failed)"
        );
    }

    /// Each message noted counts as delivered at once, for the wire-byte sampling, whether or not
    /// its operation goes on to succeed.
    #[test]
    fn a_noted_message_counts_as_delivered_when_it_moves() {
        let delivered = Arc::new(AtomicU64::new(0));
        let mut moments = Moments::new(Arc::clone(&delivered));
        let before = Instant::now();
        moments.moved();
        moments.moved();
        assert_eq!(delivered.load(Ordering::Relaxed), 2);
        assert_eq!(moments.times.len(), 2);
        assert!(moments.times.iter().all(|&at| at >= before));
    }

    #[test]
    fn pause_defaults_to_a_second_and_rejects_unusable_values() {
        let default = params(&[("scenario", "burst-stream")]).unwrap();
        assert_eq!(default.pause, Duration::from_secs(1));
        for (value, pause) in [("0", Duration::ZERO), ("0.02", Duration::from_millis(20))] {
            let params = params(&[("scenario", "burst-stream"), ("pause", value)]).unwrap();
            assert_eq!(params.pause, pause, "--pause {value}");
        }

        let day = params(&[("scenario", "burst-stream"), ("pause", "86400")]).unwrap();
        assert_eq!(day.pause, Duration::from_hours(24));
        for value in [
            "-1", "-0.5", "nan", "inf", "+inf", "soon", "", "86400.5", "1e10",
        ] {
            assert!(
                params(&[("scenario", "burst-stream"), ("pause", value)]).is_err(),
                "--pause {value:?}"
            );
        }
        // No compression runs on burst-stream, as on server-stream.
        assert!(params(&[("scenario", "burst-stream"), ("compression", "stream")]).is_err());
    }

    /// A `burst-stream` stream that answers a request with its count of echoes, `step` apart on
    /// the clock, and counts how many were opened and dropped.
    struct FakeBurst {
        step: Duration,
        /// The request whose burst fails on its second echo.
        fail_request: Option<u32>,
        requests: u32,
        pending: VecDeque<EchoResponse>,
        dropped: Arc<AtomicUsize>,
    }

    impl BurstStream for FakeBurst {
        fn send(
            &mut self,
            request: EchoRequest,
        ) -> impl Future<Output = Result<(), trevrpc::Error>> + Send {
            for _ in 0..request.count {
                self.pending.push_back(EchoResponse {
                    message: request.message.clone(),
                    index: self.requests,
                });
            }
            self.requests = self.requests.saturating_add(1);
            std::future::ready(Ok(()))
        }

        async fn recv(&mut self) -> Result<Option<EchoResponse>, trevrpc::Error> {
            let Some(index) = self.pending.front().map(|response| response.index) else {
                return Ok(None);
            };
            tokio::time::sleep(self.step).await;
            if self.fail_request == Some(index) && self.pending.len() < 4 {
                return Err(trevrpc::Status::internal("scripted failure").into());
            }
            Ok(self.pending.pop_front())
        }
    }

    impl Drop for FakeBurst {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Bursts of 4 echoes 10 ms apart, with 100 ms pauses, over the window from 150 ms to 450 ms.
    /// The first burst, at 0 to 40 ms, is before the window; the second, at 140 to 180 ms,
    /// straddles its start; the third fails at its second echo, at 300 ms, and after the backoff
    /// and the pause the fourth runs on a new stream at 401 to 441 ms; the fifth would start
    /// after the window.
    #[tokio::test(start_paused = true)]
    async fn burst_worker_counts_only_the_time_in_bursts() {
        let base = Instant::now();
        let window = window(base, 150, 450);
        let (opened, dropped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let delivered = Arc::new(AtomicU64::new(0));
        let run = BurstRun {
            messages_source: Messages::new(Payload::Repeat, 64, 0),
            count: 4,
            pause: Duration::from_millis(100),
            slow: Some(Duration::from_millis(25)),
            timeline: Some(timeline(window.start, 300, 100)),
            moments: Moments::new(Arc::clone(&delivered)),
        };
        let open = {
            let (opened, dropped) = (Arc::clone(&opened), Arc::clone(&dropped));
            move || {
                // The first stream fails its third burst.
                let first = opened.fetch_add(1, Ordering::Relaxed) == 0;
                let stream = FakeBurst {
                    step: Duration::from_millis(10),
                    fail_request: first.then_some(2),
                    requests: 0,
                    pending: VecDeque::new(),
                    dropped: Arc::clone(&dropped),
                };
                async move { Ok(stream) }
            }
        };

        let result = burst_work(open, run, window).await;

        assert_eq!(
            (
                opened.load(Ordering::Relaxed),
                dropped.load(Ordering::Relaxed)
            ),
            (2, 2),
            "two streams, each closed"
        );
        let echoes = [10, 20, 30, 40].map(Duration::from_millis);
        assert_eq!(result.latencies, [echoes, echoes].concat());
        assert_eq!(result.operations, 2);
        assert_eq!(result.errors.values().sum::<u64>(), 1);
        assert_eq!(result.messages, 8);
        assert_eq!(result.busy, Duration::from_millis(70));
        // The echoes over 25 ms of the two bursts.
        assert_eq!(result.slow, 4);
        // Every echo but the failed burst's second counts as delivered, in the window or not, and
        // the timeline counts those of the window by their arrival.
        assert_eq!(delivered.load(Ordering::Relaxed), 13);
        assert_eq!(result.timeline.as_ref().unwrap().buckets, [4, 0, 4]);

        let params = params(&[
            ("scenario", "burst-stream"),
            ("pause", "0.1"),
            ("duration", "0.3"),
            ("size", "64"),
        ])
        .unwrap();
        let json = Report::new(&params, "quic", vec![result], None)
            .unwrap()
            .json();
        for field in [
            r#""ops":2,"msgs":8,"errors":1,"ops_per_sec":6.7,"msgs_per_sec":114.3,"#,
            r#""bytes_per_sec":7314.3"#,
            r#""pause_s":0.1,"busy_s":0.07,"payload""#,
        ] {
            assert!(json.contains(field), "{field} is not in {json}");
        }
        assert!(!json.contains(r#""rate""#), "{json}");
    }

    /// `msgs_per_sec` is the messages over each worker's mean busy time, and `busy_s` is their
    /// sum; no burst that finished in the window leaves no rate, and the other scenarios report
    /// neither field.
    #[test]
    fn burst_report_divides_the_messages_by_the_mean_busy_time_of_the_workers() {
        let worker = |busy_ms, messages, operations| WorkerResult {
            latencies: vec![Duration::from_millis(1); usize::try_from(messages).unwrap()],
            messages,
            operations,
            busy: Duration::from_millis(busy_ms),
            ..WorkerResult::default()
        };
        let burst = params(&[
            ("scenario", "burst-stream"),
            ("pause", "0.02"),
            ("concurrency", "2"),
            ("duration", "0.5"),
            ("size", "10"),
        ])
        .unwrap();
        let json = Report::new(
            &burst,
            "quic",
            vec![worker(50, 10, 1), worker(150, 30, 3)],
            None,
        )
        .unwrap()
        .json();
        // 40 messages over the 100 ms each worker is busy on average.
        for field in [
            r#""ops":4,"msgs":40,"errors":0,"ops_per_sec":8.0,"msgs_per_sec":400.0,"#,
            r#""bytes_per_sec":4000.0"#,
            r#""pause_s":0.02,"busy_s":0.2,"#,
        ] {
            assert!(json.contains(field), "{field} is not in {json}");
        }

        // Bursts that never finished in the window leave no latency or operation, but the echoes
        // that arrived there count, over the time they took.
        let error = Report::new(&burst, "quic", vec![worker(0, 0, 0)], None)
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            "no operation completed in the measured window (0 failed)"
        );
        let json = Report::new(
            &burst,
            "quic",
            vec![WorkerResult {
                messages: 3,
                ..WorkerResult::default()
            }],
            None,
        )
        .unwrap()
        .json();
        assert!(
            json.contains(r#""ops":0,"msgs":3,"errors":0,"ops_per_sec":0.0,"msgs_per_sec":0.0,"#)
                && json.contains(r#""busy_s":0.0,"#)
                && !json.contains("latency_us"),
            "{json}"
        );

        let unary = params(&[("pause", "0.02")]).unwrap();
        let json = Report::new(&unary, "quic", vec![worker(50, 10, 1)], None)
            .unwrap()
            .json();
        assert!(
            !json.contains("pause_s") && !json.contains("busy_s"),
            "{json}"
        );
    }
}
