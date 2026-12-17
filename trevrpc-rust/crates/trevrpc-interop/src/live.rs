//! The live frame scenarios of `bench/README.md` ("Live frames"): the `LiveBench` server's
//! schedule and the client's staleness measurement, which share the clock of the frames.
//!
//! The server sends frame `i` at `i / rate` seconds after its call started, and stamps it with
//! that time by its wall clock, `due_unix_us`. The client notes when each frame arrives by its
//! wall clock and, after the run, reads off how stale the newest frame it had was at every
//! millisecond of the measured window.

//!
//! The video scenarios ("Video frames") shape the frames like live video: groups of pictures, a
//! keyframe first, delta frames of two layers after it. The client counts a frame only once it can
//! be decoded, see [`decodable`].

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;
use tokio::time::{Instant, sleep, sleep_until};
use trevrpc::client::{CallOptions, StreamingRpcTransport};
use trevrpc::{BoxStream, MessageOptions, Status, SupersedeFilter};

use crate::proto::{Frame, LiveBenchClient, LiveRequest, LiveShed};

/// The most a frame's payload may hold: the message size limit of every runtime is 4 MiB.
pub(crate) const MAX_PAYLOAD: usize = 4 << 20;

/// The rates `LiveRequest.rate` may ask for, in frames per second, as in `live_bench.proto`.
pub(crate) const RATES: std::ops::RangeInclusive<f64> = 1e-3..=1e6;

/// How long past the end of the measured window a call stays open, so that the frames due at the
/// end of the window can still arrive before it is cancelled.
pub(crate) const GRACE: Duration = Duration::from_millis(500);

/// The interval between the staleness samples.
const SAMPLE_INTERVAL_US: i64 = 1_000;

/// Microseconds since the Unix epoch by the wall clock.
pub(crate) fn wall_clock_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_micros()).ok())
        .unwrap_or(0)
}

/// A frame index as a float, for the schedule's arithmetic; precision loss past 2^53 frames is
/// irrelevant.
#[allow(clippy::as_conversions, clippy::cast_precision_loss)]
const fn index_f64(index: u64) -> f64 {
    index as f64
}

/// Microseconds from the start of a call to the time frame `index` is due at `rate` frames per
/// second, rounded to the nearest. Saturates for schedules too long to count.
#[allow(clippy::as_conversions, clippy::cast_possible_truncation)]
pub(crate) fn due_offset_us(index: u64, rate: f64) -> i64 {
    // A float to integer `as` cast saturates.
    (index_f64(index) * 1e6 / rate).round() as i64
}

/// The first frame index that is due at `offset_us` after the start of a call, or later.
#[allow(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn first_due_at_or_after(offset_us: i64, rate: f64) -> u64 {
    if offset_us <= 0 {
        return 0;
    }
    // The estimate is within one of the answer; the rounding of `due_offset_us` settles it.
    let mut index = (index_f64(u64::try_from(offset_us).unwrap_or(0)) * rate / 1e6).ceil() as u64;
    while index > 0 && due_offset_us(index.saturating_sub(1), rate) >= offset_us {
        index = index.saturating_sub(1);
    }
    while due_offset_us(index, rate) < offset_us {
        index = index.saturating_add(1);
    }
    index
}

/// When the frames of one call are due, by the monotonic clock the server sleeps on and by its
/// wall clock, which the frames carry.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    start: Instant,
    start_unix_us: i64,
    rate: f64,
}

impl Schedule {
    /// A schedule of `rate` frames per second that starts now.
    ///
    /// # Errors
    ///
    /// Fails when `rate` is outside [`RATES`].
    pub(crate) fn start(rate: f64) -> Result<Self, Status> {
        Self::at(Instant::now(), wall_clock_us(), rate)
    }

    /// A schedule of `rate` frames per second that started at `start`, which was `start_unix_us`
    /// by the wall clock.
    ///
    /// # Errors
    ///
    /// Fails when `rate` is outside [`RATES`].
    pub(crate) fn at(start: Instant, start_unix_us: i64, rate: f64) -> Result<Self, Status> {
        if RATES.contains(&rate) {
            Ok(Self {
                start,
                start_unix_us,
                rate,
            })
        } else {
            Err(Status::invalid_argument(format!(
                "rate {rate} must be between {} and {} frames per second",
                RATES.start(),
                RATES.end()
            )))
        }
    }

    /// When frame `index` is due by the wall clock, in microseconds since the Unix epoch.
    pub(crate) fn due_unix_us(&self, index: u64) -> i64 {
        self.start_unix_us
            .saturating_add(due_offset_us(index, self.rate))
    }

    /// When frame `index` is due by the monotonic clock, or `None` when that is past the end of
    /// the clock.
    pub(crate) fn due(&self, index: u64) -> Option<Instant> {
        let offset = u64::try_from(due_offset_us(index, self.rate)).ok()?;
        self.start.checked_add(Duration::from_micros(offset))
    }
}

/// How many times as large as a delta frame (`--size`) a keyframe of the video scenarios is.
pub(crate) const KEYFRAME_SCALE: usize = 4;

/// The frames of a group of pictures of the video scenarios at `rate` frames per second: a
/// keyframe a second, and at least one frame.
#[allow(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
pub(crate) fn video_gop(rate: f64) -> u32 {
    // A float to integer `as` cast saturates.
    (rate.round() as u32).max(1)
}

/// The position of frame `index` in its group of `gop` frames; a `gop` of 0 puts every frame in a
/// group of its own.
fn position(index: u64, gop: u32) -> u64 {
    index.checked_rem(u64::from(gop)).unwrap_or(0)
}

/// The shape of a call's frames: the sizes of its payloads, and its groups of pictures. See
/// `LiveRequest.gop`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Layout {
    /// The frames of a group of pictures, or 0 for frames that stand on their own.
    pub(crate) gop: u32,
    /// The length of a delta frame's payload, or of every frame's for a `gop` of 0.
    pub(crate) size: usize,
    /// The length of a keyframe's payload, or 0 for `size`, when `gop` is set.
    pub(crate) keyframe_size: usize,
}

impl Layout {
    /// The layout `request` asks for, before it is checked.
    pub(crate) fn of(request: &LiveRequest) -> Self {
        let length = |size: u32| usize::try_from(size).unwrap_or(usize::MAX);
        Self {
            gop: request.gop,
            size: length(request.size),
            keyframe_size: length(request.keyframe_size),
        }
    }

    /// The layout of the call `request` asks for, unless a payload is above [`MAX_PAYLOAD`].
    ///
    /// # Errors
    ///
    /// Fails with `INVALID_ARGUMENT` when `size` or `keyframe_size` is.
    pub(crate) fn checked(request: &LiveRequest) -> Result<Self, Status> {
        let layout = Self::of(request);
        for (name, requested, length) in [
            ("size", request.size, layout.size),
            ("keyframe_size", request.keyframe_size, layout.keyframe_size),
        ] {
            if length > MAX_PAYLOAD {
                return Err(Status::invalid_argument(format!(
                    "{name} {requested} exceeds the {MAX_PAYLOAD}-byte limit"
                )));
            }
        }
        Ok(layout)
    }

    /// The length of frame `index`'s payload.
    pub(crate) fn frame_size(&self, index: u64) -> usize {
        if self.gop != 0 && self.keyframe_size != 0 && position(index, self.gop) == 0 {
            self.keyframe_size
        } else {
            self.size
        }
    }
}

/// Where a frame stands among the frames of a call: its group, its layer and whether it is the
/// keyframe that starts the group. See `LiveRequest.gop`. Frames that stand on their own have the
/// default shape.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Shape {
    pub(crate) group: u64,
    pub(crate) layer: u8,
    pub(crate) keyframe: bool,
}

/// The shape of frame `index` of a call whose groups of pictures have `gop` frames, or the default
/// shape for a `gop` of 0.
pub(crate) fn shape_of(index: u64, gop: u32) -> Shape {
    if gop == 0 {
        return Shape::default();
    }
    let position = position(index, gop);
    Shape {
        group: index.checked_div(u64::from(gop)).unwrap_or(0),
        layer: u8::from(position & 0b1 == 1),
        keyframe: position == 0,
    }
}

/// What `DroppableFrames` does right before a frame.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Plan {
    /// Whether to supersede the frames still being written: those `filters` select, or all of
    /// them without any.
    pub(crate) supersede: bool,
    pub(crate) filters: Vec<SupersedeFilter>,
    /// The frame's message options, or `None` for a call whose frames stand on their own.
    pub(crate) options: Option<MessageOptions>,
}

/// What `DroppableFrames` does right before the frame of `shape`: for frames that stand on their
/// own, supersede every frame still being written; for video-shaped ones, supersede the groups
/// before a keyframe's, and with `LIVE_SHED_LAYERS` layer 1 and above before a delta frame, and
/// send the frame with its group and layer, and a keyframe with `keyframe_urgency`, as message
/// options.
pub(crate) fn droppable_plan(request: &LiveRequest, shape: Shape) -> Plan {
    if request.gop == 0 {
        return Plan {
            supersede: true,
            filters: Vec::new(),
            options: None,
        };
    }
    let mut options = MessageOptions::new()
        .with_group(shape.group)
        .with_layer(shape.layer);
    let (supersede, filters) = if shape.keyframe {
        // Nothing of the older groups is worth sending after a keyframe.
        if let Some(urgency) = request.keyframe_urgency {
            options = options.with_urgency(u8::try_from(urgency).unwrap_or(u8::MAX));
        }
        (true, vec![SupersedeFilter::before_group(shape.group)])
    } else if request.shed() == LiveShed::Layers {
        (true, vec![SupersedeFilter::from_layer(1)])
    } else {
        (false, Vec::new())
    };
    Plan {
        supersede,
        filters,
        options: Some(options),
    }
}

/// The frames of a `LiveBench` call: frame `i` of the length `layout` says when it is due, and
/// every frame already due at once, in order, when the stream is behind. It calls `before_send`
/// with the frame's shape right before it yields each frame, which `DroppableFrames` uses to
/// supersede the frames still being written and to tag the frame. The stream never ends; the
/// client cancels the call.
///
/// The runtime asks for the next frame only once the previous one is written, so a write that
/// waits for flow control holds the later frames back.
pub(crate) fn frames<F>(schedule: Schedule, layout: Layout, before_send: F) -> BoxStream<Frame>
where
    F: Fn(Shape) + Send + 'static,
{
    // One buffer per length that every frame of it shares, as the Go and Erlang servers do.
    let delta = prost::bytes::Bytes::from(vec![b'x'; layout.size]);
    let keyframe = if layout.frame_size(0) == layout.size {
        delta.clone()
    } else {
        prost::bytes::Bytes::from(vec![b'x'; layout.keyframe_size])
    };
    Box::pin(futures_util::stream::unfold(
        (0_u64, before_send),
        move |(index, before_send)| {
            let shape = shape_of(index, layout.gop);
            let payload = if shape.keyframe {
                keyframe.clone()
            } else {
                delta.clone()
            };
            async move {
                match schedule.due(index) {
                    Some(due) => {
                        if Instant::now() < due {
                            sleep_until(due).await;
                        }
                    }
                    None => std::future::pending().await,
                }
                before_send(shape);
                let frame = Frame {
                    index,
                    due_unix_us: schedule.due_unix_us(index),
                    payload,
                };
                Some((Ok(frame), (index.saturating_add(1), before_send)))
            }
        },
    ))
}

/// A frame the client received.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Arrival {
    /// When it arrived, in microseconds since the Unix epoch by the wall clock.
    pub(crate) at_us: i64,
    pub(crate) index: u64,
    /// The frame's `due_unix_us`.
    pub(crate) due_us: i64,
}

/// One call of a worker and the frames it received.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Call {
    /// When the worker started it, in microseconds since the Unix epoch by the wall clock.
    pub(crate) started_us: i64,
    /// When it failed, if it did; a call that ran until the worker cancelled it has none.
    pub(crate) ended_us: Option<i64>,
    /// In the order they arrived.
    pub(crate) arrivals: Vec<Arrival>,
}

/// What one worker saw over the run.
#[derive(Debug, Default)]
pub(crate) struct Recording {
    pub(crate) calls: Vec<Call>,
    /// The failures that happened between `start` and `end` of [`record`], by message.
    pub(crate) errors: BTreeMap<String, u64>,
}

/// Calls `Frames`, or `DroppableFrames` for `droppable`, and notes every frame that arrives until
/// [`GRACE`] after `end`, the end of the measured window, so that the frames due at its end can
/// still arrive, then cancels the call. A call that fails counts one error if it did so between
/// `start` and `end`, and a new one replaces it.
pub(crate) async fn record<T>(
    transport: T,
    droppable: bool,
    request: LiveRequest,
    options: CallOptions,
    start: Instant,
    end: Instant,
) -> Recording
where
    T: StreamingRpcTransport + Clone,
{
    let client = LiveBenchClient::new(transport);
    let layout = Layout::of(&request);
    let stop = end.checked_add(GRACE).unwrap_or(end);
    let finished = sleep_until(stop);
    tokio::pin!(finished);
    let mut recording = Recording::default();
    while Instant::now() < stop {
        let mut call = Call {
            started_us: wall_clock_us(),
            ..Call::default()
        };
        let pending = if droppable {
            client.droppable_frames(&request)
        } else {
            client.frames(&request)
        };
        let failure = 'call: {
            let opened = tokio::select! {
                biased;
                () = &mut finished => None,
                opened = pending.options(|_| options.clone()) => Some(opened),
            };
            let mut responses = match opened {
                None => {
                    recording.calls.push(call);
                    return recording;
                }
                Some(Ok(responses)) => responses,
                Some(Err(error)) => break 'call error.to_string(),
            };
            loop {
                let next = tokio::select! {
                    biased;
                    () = &mut finished => None,
                    next = responses.next() => Some(next),
                };
                let at_us = wall_clock_us();
                match next {
                    // The window is over: dropping the stream cancels the call.
                    None => {
                        recording.calls.push(call);
                        return recording;
                    }
                    Some(Some(Ok(frame))) => {
                        let want = layout.frame_size(frame.index);
                        if frame.payload.len() != want {
                            break 'call format!(
                                "frame {} carries {} bytes, want {want}",
                                frame.index,
                                frame.payload.len()
                            );
                        }
                        call.arrivals.push(Arrival {
                            at_us,
                            index: frame.index,
                            due_us: frame.due_unix_us,
                        });
                    }
                    Some(Some(Err(error))) => break 'call error.to_string(),
                    Some(None) => break 'call "the frame stream ended".to_owned(),
                }
            }
        };
        call.ended_us = Some(wall_clock_us());
        recording.calls.push(call);
        let failed = Instant::now();
        if failed >= start && failed <= end {
            let count = recording.errors.entry(failure).or_default();
            *count = count.saturating_add(1);
        }
        // Do not spin on a dead connection.
        sleep(Duration::from_millis(1)).await;
    }
    recording
}

/// The measured window by the wall clock, in microseconds since the Unix epoch.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WallWindow {
    pub(crate) start_us: i64,
    pub(crate) end_us: i64,
}

impl WallWindow {
    /// Whether `at_us` is inside the window, which includes its start and not its end.
    const fn contains(self, at_us: i64) -> bool {
        at_us >= self.start_us && at_us < self.end_us
    }
}

/// What a worker's frames amount to over the window.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Analysis {
    /// The staleness of the newest frame at every millisecond of the window from the first one
    /// that had a frame.
    pub(crate) staleness: Vec<Duration>,
    /// How many of them exceed the slow threshold, if there is one.
    pub(crate) slow: u64,
    /// When each frame that arrived inside the window did, after the window's start.
    pub(crate) arrived: Vec<Duration>,
    /// The frames due inside the window that never arrived.
    pub(crate) lost: u64,
}

/// Reads the staleness, arrivals and losses of `calls` over `window`, for frames sent at `rate`
/// per second. `slow` is the staleness above which a sample counts as slow.
pub(crate) fn analyze(
    calls: &[Call],
    window: WallWindow,
    rate: f64,
    slow: Option<Duration>,
) -> Analysis {
    let mut arrivals: Vec<Arrival> = calls
        .iter()
        .flat_map(|call| call.arrivals.iter().copied())
        .collect();
    // Calls run one after the other, so this keeps the order unless clocks disagree.
    arrivals.sort_by_key(|arrival| arrival.at_us);

    let mut analysis = Analysis {
        arrived: arrivals
            .iter()
            .filter(|arrival| window.contains(arrival.at_us))
            .map(|arrival| micros(arrival.at_us.saturating_sub(window.start_us)))
            .collect(),
        lost: calls.iter().fold(0_u64, |lost, call| {
            lost.saturating_add(lost_in(call, window, rate))
        }),
        ..Analysis::default()
    };

    // A frame older than one already received changes nothing, hence the maximum.
    let mut newest_due: Option<i64> = None;
    let mut seen = arrivals.iter().peekable();
    let mut at_us = window.start_us;
    while at_us < window.end_us {
        while let Some(arrival) = seen.next_if(|arrival| arrival.at_us <= at_us) {
            newest_due = Some(newest_due.map_or(arrival.due_us, |due| due.max(arrival.due_us)));
        }
        if let Some(due) = newest_due {
            let staleness = micros(at_us.saturating_sub(due));
            if slow.is_some_and(|slow| staleness > slow) {
                analysis.slow = analysis.slow.saturating_add(1);
            }
            analysis.staleness.push(staleness);
        }
        at_us = at_us.saturating_add(SAMPLE_INTERVAL_US);
    }
    analysis
}

/// A non-negative number of microseconds.
fn micros(us: i64) -> Duration {
    Duration::from_micros(u64::try_from(us).unwrap_or(0))
}

/// The start of `call`'s schedule, in microseconds since the Unix epoch, and the indices
/// `[first, after)` of its frames due inside `window` while it was running.
///
/// The call's schedule starts at any arrived frame's `due_unix_us` less that frame's offset, or
/// where the client started it if no frame arrived. A call that failed owes only the frames due
/// before it did.
fn due_range(call: &Call, window: WallWindow, rate: f64) -> (i64, u64, u64) {
    let origin = call.arrivals.first().map_or(call.started_us, |first| {
        first
            .due_us
            .saturating_sub(due_offset_us(first.index, rate))
    });
    let until = call
        .ended_us
        .map_or(window.end_us, |ended| ended.min(window.end_us));
    let first = first_due_at_or_after(window.start_us.saturating_sub(origin), rate);
    let after = first_due_at_or_after(until.saturating_sub(origin), rate);
    (origin, first, after.max(first))
}

/// The frames of `call` that were due inside `window`, while it was running, and never arrived,
/// with the frames due as `due_range` says.
fn lost_in(call: &Call, window: WallWindow, rate: f64) -> u64 {
    let (_, first, after) = due_range(call, window, rate);
    let arrived = call
        .arrivals
        .iter()
        .filter(|arrival| arrival.index >= first && arrival.index < after)
        .count();
    after
        .saturating_sub(first)
        .saturating_sub(u64::try_from(arrived).unwrap_or(u64::MAX))
}

/// The arrivals of `call` whose frames can be decoded, for video-shaped frames in groups of
/// pictures of `gop` frames (see `LiveRequest.gop`), in the order they could be, each at the
/// time it could be: when it and every frame it depends on had arrived. A keyframe depends on
/// nothing, a layer 0 delta frame on the layer 0 frames before it in its group, back to the
/// keyframe, and a layer 1 one on those up to the layer 0 frame right before it. A frame whose
/// dependencies did not all arrive is left out.
pub(crate) fn decodable(call: &Call, gop: u32) -> Call {
    let gop = u64::from(gop.max(1));
    let mut first_arrival = BTreeMap::new();
    for arrival in &call.arrivals {
        first_arrival.entry(arrival.index).or_insert(arrival.at_us);
    }
    // Walk the frames that arrived in index order, group by group. The layer 0 frames, at the
    // even positions, form a chain: `next_even` is the position after the last of an unbroken
    // chain from the keyframe, and `newest` the latest arrival in it. A frame at position `p`
    // depends on every even position below it, which `next_even` reaches only if they all
    // arrived: `p` for an even position, `p + 1` for an odd one.
    let mut ready = HashMap::with_capacity(first_arrival.len());
    let (mut group, mut next_even, mut newest) = (u64::MAX, 0_u64, i64::MIN);
    for (&index, &at_us) in &first_arrival {
        let (this_group, position) = (
            index.checked_div(gop).unwrap_or(0),
            index.checked_rem(gop).unwrap_or(0),
        );
        if this_group != group {
            (group, next_even, newest) = (this_group, 0, i64::MIN);
        }
        let even = position & 0b1 == 0;
        if next_even != position.saturating_add(u64::from(!even)) {
            continue;
        }
        let at_us = at_us.max(newest);
        if even {
            next_even = next_even.saturating_add(2);
            newest = at_us;
        }
        ready.insert(index, at_us);
    }
    let mut arrivals: Vec<Arrival> = call
        .arrivals
        .iter()
        .filter_map(|arrival| {
            ready
                .get(&arrival.index)
                .map(|&at_us| Arrival { at_us, ..*arrival })
        })
        .collect();
    arrivals.sort_by_key(|arrival| arrival.at_us);
    Call {
        arrivals,
        ..call.clone()
    }
}

/// The time past the end of `window` at which `keyframes` counts a keyframe of the call that the
/// worker cancelled as never having arrived: the end of the call, [`GRACE`] after the window.
pub(crate) fn cutoff_us(window: WallWindow) -> i64 {
    let grace_us = i64::try_from(GRACE.as_micros()).unwrap_or(i64::MAX);
    window.end_us.saturating_add(grace_us)
}

/// How long after it was due each keyframe of groups of `gop` frames due inside `window` arrived,
/// from the decodable arrivals of `calls`, and how many of those keyframes never arrived. One that
/// never arrived counts at the end of its call less its due time, a lower bound: when the call
/// failed, or `cutoff_us` for the call the worker cancelled. The frames due are those of
/// `due_range`, in the order of `calls`.
pub(crate) fn keyframes(
    calls: &[Call],
    gop: u32,
    window: WallWindow,
    cutoff_us: i64,
    rate: f64,
) -> (Vec<Duration>, u64) {
    let gop = u64::from(gop.max(1));
    let mut latencies = Vec::new();
    let mut lost = 0_u64;
    for call in calls {
        let (origin, first, after) = due_range(call, window, rate);
        let mut arrived = HashMap::new();
        for arrival in &call.arrivals {
            if arrival.index.checked_rem(gop) == Some(0) {
                arrived.entry(arrival.index).or_insert(arrival.at_us);
            }
        }
        let ended_us = call.ended_us.unwrap_or(cutoff_us);
        let mut index = first.div_ceil(gop).saturating_mul(gop);
        while index < after {
            let due_us = origin.saturating_add(due_offset_us(index, rate));
            let at_us = arrived.get(&index).copied().unwrap_or_else(|| {
                lost = lost.saturating_add(1);
                ended_us
            });
            latencies.push(micros(at_us.saturating_sub(due_us)));
            index = index.saturating_add(gop);
        }
    }
    (latencies, lost)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    const MS: i64 = 1_000;

    fn arrival(at_ms: i64, index: u64, due_ms: i64) -> Arrival {
        Arrival {
            at_us: at_ms.saturating_mul(MS),
            index,
            due_us: due_ms.saturating_mul(MS),
        }
    }

    /// A window from `start_ms` to `end_ms` after the epoch.
    const fn window(start_ms: i64, end_ms: i64) -> WallWindow {
        WallWindow {
            start_us: start_ms.saturating_mul(MS),
            end_us: end_ms.saturating_mul(MS),
        }
    }

    fn call(arrivals: Vec<Arrival>) -> Call {
        Call {
            started_us: 0,
            ended_us: None,
            arrivals,
        }
    }

    fn ms(samples: &[Duration]) -> Vec<u128> {
        samples.iter().map(Duration::as_millis).collect()
    }

    /// The layout of frames that stand on their own, of `size` bytes.
    const fn plain(size: usize) -> Layout {
        Layout {
            gop: 0,
            size,
            keyframe_size: 0,
        }
    }

    #[test]
    fn due_offsets_follow_the_rate_and_round_to_the_nearest_microsecond() {
        assert_eq!(due_offset_us(0, 60.0), 0);
        assert_eq!(due_offset_us(1, 60.0), 16_667);
        assert_eq!(due_offset_us(60, 60.0), 1_000_000);
        assert_eq!(due_offset_us(3, 0.5), 6_000_000);
        assert_eq!(first_due_at_or_after(-5, 60.0), 0);
        assert_eq!(first_due_at_or_after(0, 60.0), 0);
        assert_eq!(first_due_at_or_after(1, 60.0), 1);
        assert_eq!(first_due_at_or_after(16_667, 60.0), 1);
        assert_eq!(first_due_at_or_after(16_668, 60.0), 2);
        assert_eq!(first_due_at_or_after(1_000_000, 60.0), 60);
    }

    #[test]
    fn a_schedule_rejects_rates_outside_the_range_of_the_contract() {
        let now = Instant::now();
        for rate in [
            0.0,
            -1.0,
            f64::NAN,
            f64::INFINITY,
            1e-300,
            9.99e-4,
            1.000_001e6,
            1e300,
        ] {
            assert_eq!(
                Schedule::at(now, 0, rate).unwrap_err().code(),
                trevrpc::Code::InvalidArgument,
                "{rate}"
            );
        }
        for rate in [1e-3, 0.5, 1e6] {
            assert!(Schedule::at(now, 0, rate).is_ok(), "{rate}");
        }
    }

    #[test]
    fn a_schedule_stamps_frames_with_their_due_time_by_the_wall_clock() {
        let schedule = Schedule::at(Instant::now(), 1_700_000_000_000_000, 100.0).unwrap();
        assert_eq!(schedule.due_unix_us(0), 1_700_000_000_000_000);
        assert_eq!(schedule.due_unix_us(1), 1_700_000_000_010_000);
        assert_eq!(schedule.due_unix_us(250), 1_700_000_002_500_000);
    }

    /// The time of the next frame, taken off the stream.
    async fn next(frames: &mut BoxStream<Frame>) -> (Frame, Instant) {
        let frame = frames.next().await.unwrap().unwrap();
        (frame, Instant::now())
    }

    #[tokio::test(start_paused = true)]
    async fn frames_come_out_when_they_are_due() {
        let start = Instant::now();
        let schedule = Schedule::at(start, 5_000_000, 10.0).unwrap();
        let mut frames = frames(schedule, plain(3), |_| {});
        for index in 0..4_u64 {
            let (frame, at) = next(&mut frames).await;
            assert_eq!(frame.index, index);
            assert_eq!(frame.payload.as_ref(), b"xxx");
            assert_eq!(
                frame.due_unix_us,
                5_000_000 + 100_000 * i64::try_from(index).unwrap()
            );
            assert_eq!(at, start + Duration::from_millis(100 * index));
        }
    }

    /// A stream behind its schedule yields the frames it owes at once, in order, each with its
    /// own due time, and then waits for the next one.
    #[tokio::test(start_paused = true)]
    async fn a_stream_behind_its_schedule_sends_the_frames_it_owes_at_once() {
        let late = Duration::from_millis(250);
        let start = Instant::now().checked_sub(late).unwrap();
        let schedule = Schedule::at(start, 0, 10.0).unwrap();
        let mut frames = frames(schedule, plain(1), |_| {});
        let now = Instant::now();
        for index in 0..=2_u64 {
            let (frame, at) = next(&mut frames).await;
            assert_eq!(frame.index, index);
            assert_eq!(frame.due_unix_us, 100_000 * i64::try_from(index).unwrap());
            assert_eq!(at, now, "frame {index} was due already");
        }
        let (frame, at) = next(&mut frames).await;
        assert_eq!(frame.index, 3);
        assert_eq!(at, start + Duration::from_millis(300));
    }

    /// `before_send` runs right before each frame comes out, which is where `DroppableFrames`
    /// supersedes the frames still being written.
    #[tokio::test(start_paused = true)]
    async fn before_send_runs_before_every_frame() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let schedule = Schedule::at(Instant::now(), 0, 100.0).unwrap();
        let mut frames = frames(schedule, plain(0), {
            let events = Arc::clone(&events);
            move |_| events.lock().unwrap().push("supersede".to_owned())
        });
        for index in 0..3_u64 {
            let frame = frames.next().await.unwrap().unwrap();
            events
                .lock()
                .unwrap()
                .push(format!("frame {}", frame.index));
            assert_eq!(frame.index, index);
        }
        assert_eq!(
            *events.lock().unwrap(),
            [
                "supersede",
                "frame 0",
                "supersede",
                "frame 1",
                "supersede",
                "frame 2"
            ]
        );
    }

    /// Frames arrive steadily at 10 ms intervals, 3 ms after they are due: the newest frame is 3
    /// to 12 ms stale, and each frame counts where it arrived.
    #[test]
    fn staleness_is_the_age_of_the_newest_frame_at_every_millisecond() {
        let arrivals = (0..5_i64)
            .map(|i| arrival(103 + 10 * i, u64::try_from(i).unwrap(), 100 + 10 * i))
            .collect();
        let analysis = analyze(&[call(arrivals)], window(100, 140), 100.0, None);

        // Nothing has arrived at 100, 101 and 102 ms.
        assert_eq!(analysis.staleness.len(), 37);
        assert_eq!(analysis.staleness.first(), Some(&Duration::from_millis(3)));
        assert_eq!(
            ms(&analysis.staleness[..11]),
            [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 3]
        );
        assert_eq!(analysis.staleness.last(), Some(&Duration::from_millis(9)));
        assert_eq!(analysis.arrived, [3, 13, 23, 33].map(Duration::from_millis));
        assert_eq!(analysis.lost, 0);
    }

    /// A loss shows as a ramp that lasts until a newer frame gets through, and a frame older than
    /// one received already, which a reliable stream delivers late, changes nothing.
    #[test]
    fn a_loss_is_a_ramp_that_a_late_old_frame_does_not_cut_short() {
        // Frames 0 and 1 arrive on time; frame 2 is held up and frames 3 and 4 arrive first;
        // frame 2 arrives last and is older than both.
        let arrivals = vec![
            arrival(0, 0, 0),
            arrival(10, 1, 10),
            arrival(40, 3, 30),
            arrival(41, 4, 40),
            arrival(45, 2, 20),
        ];
        let analysis = analyze(&[call(arrivals)], window(0, 50), 100.0, None);
        let staleness = ms(&analysis.staleness);
        assert_eq!(staleness.len(), 50);
        // 0..10: frame 0, 10..40: frame 1 growing to 29 ms, then frame 3 at 40, frame 4 at 41.
        assert_eq!(staleness[0], 0);
        assert_eq!(staleness[9], 9);
        assert_eq!(staleness[10], 0);
        assert_eq!(staleness[39], 29);
        assert_eq!(staleness[40], 10);
        assert_eq!(staleness[41], 1);
        // Frame 2's arrival at 45 ms leaves the newest frame 4.
        assert_eq!(staleness[45], 5);
        assert_eq!(staleness[49], 9);
        assert_eq!(analysis.lost, 0);
        assert_eq!(analysis.arrived.len(), 5);
    }

    #[test]
    fn slow_counts_the_samples_staler_than_the_threshold() {
        let arrivals = vec![arrival(0, 0, 0), arrival(10, 1, 10), arrival(40, 2, 20)];
        let slow = |threshold_ms| {
            analyze(
                &[call(arrivals.clone())],
                window(0, 50),
                100.0,
                Some(Duration::from_millis(threshold_ms)),
            )
            .slow
        };
        // Frame 1 (due at 10 ms) is 0 to 29 ms stale from 10 to 39 ms, and frame 2 (due at 20 ms)
        // 20 to 29 ms stale from 40 to 49 ms: 26 to 29 ms is slow for both.
        assert_eq!(slow(25), 4 + 4);
        assert_eq!(slow(1_000), 0);
        let none = analyze(&[call(arrivals)], window(0, 50), 100.0, None);
        assert_eq!(none.slow, 0);
    }

    /// Frames that arrived before the window count toward staleness, not toward the frames of the
    /// window; one that arrives after its end counts for neither.
    #[test]
    fn only_frames_inside_the_window_count_but_earlier_ones_set_the_staleness() {
        let arrivals = vec![
            arrival(90, 0, 90),
            arrival(105, 1, 100),
            arrival(130, 2, 120),
        ];
        let analysis = analyze(&[call(arrivals)], window(100, 130), 100.0, None);
        assert_eq!(analysis.staleness.len(), 30);
        assert_eq!(analysis.staleness.first(), Some(&Duration::from_millis(10)));
        assert_eq!(analysis.arrived, [Duration::from_millis(5)]);
    }

    /// A frame due inside the window that arrives after it, while the call is still open, is not
    /// lost and does not count as a frame of the window or in its staleness.
    #[test]
    fn a_frame_due_at_the_end_of_the_window_that_arrives_after_it_is_not_lost() {
        // Frames 0 to 4 are due at 0 to 40 ms; the window is 0 to 50 ms, frame 4 arrives at 55.
        let mut arrivals: Vec<_> = (0..4)
            .map(|i| arrival(10 * i + 2, u64::try_from(i).unwrap(), 10 * i))
            .collect();
        arrivals.push(arrival(55, 4, 40));
        let analysis = analyze(&[call(arrivals.clone())], window(0, 50), 100.0, None);
        assert_eq!(analysis.lost, 0);
        assert_eq!(analysis.arrived.len(), 4);
        // Samples from 2 ms: frame 3 is the newest until the end of the window.
        assert_eq!(analysis.staleness.len(), 48);
        assert_eq!(analysis.staleness.last(), Some(&Duration::from_millis(19)));
        // Without it, frame 4 was due in the window and never arrived.
        arrivals.pop();
        assert_eq!(
            analyze(&[call(arrivals)], window(0, 50), 100.0, None).lost,
            1
        );
    }

    #[test]
    fn no_frames_leave_no_samples() {
        let analysis = analyze(&[call(Vec::new())], window(0, 50), 100.0, None);
        assert_eq!(analysis.staleness, Vec::<Duration>::new());
        assert_eq!(analysis.arrived, Vec::<Duration>::new());
        // The call began at 0 and no frame came: the 5 frames due at 0..=40 ms are lost.
        assert_eq!(analysis.lost, 5);
        assert_eq!(
            analyze(&[], window(0, 50), 100.0, None),
            Analysis::default()
        );
    }

    /// Frames due inside the window that never arrived are lost, whichever ones they are.
    #[test]
    fn lost_counts_the_frames_due_in_the_window_that_never_arrived() {
        // 100 frames per second from 0: frame i is due at 10 i ms. The window is 100..200 ms,
        // frames 10..=19. Frames 12 and 17 and 19 never arrive; frame 5 is not in the window.
        let received = [5_u64, 10, 11, 13, 14, 15, 16, 18];
        let arrivals = received
            .iter()
            .map(|&index| {
                let due = i64::try_from(index).unwrap() * 10;
                arrival(due + 2, index, due)
            })
            .collect();
        let analysis = analyze(&[call(arrivals)], window(100, 200), 100.0, None);
        assert_eq!(analysis.lost, 3);
    }

    /// A call that failed is held to the frames due before it failed, and the call that replaces
    /// it to its own schedule.
    #[test]
    fn a_failed_call_loses_only_the_frames_due_while_it_ran() {
        let first = Call {
            started_us: 0,
            // Frames 10..=14 were due while it ran; it delivered 10 and 11.
            ended_us: Some(150 * MS),
            arrivals: vec![arrival(102, 10, 100), arrival(112, 11, 110)],
        };
        // The second call started at 160 ms: its frame 0 is due at 170 ms, frame 1 at 180 ms and
        // frame 2 at 190 ms. Only frame 0 arrives.
        let second = Call {
            started_us: 160 * MS,
            ended_us: None,
            arrivals: vec![arrival(171, 0, 170)],
        };
        let analysis = analyze(&[first, second], window(100, 200), 100.0, None);
        // First: 3 lost of 10..=14. Second: base is 170 ms, so frames 0..=2 are due in the window
        // and 2 are lost.
        assert_eq!(analysis.lost, 3 + 2);
        assert_eq!(analysis.arrived.len(), 3);
    }

    /// The staleness of the worker is the newest frame of any of its calls.
    #[test]
    fn a_worker_reads_the_newest_frame_across_its_calls() {
        let first = Call {
            started_us: 0,
            ended_us: Some(20 * MS),
            arrivals: vec![arrival(10, 0, 8)],
        };
        let second = Call {
            started_us: 25 * MS,
            ended_us: None,
            arrivals: vec![arrival(40, 0, 36)],
        };
        let analysis = analyze(&[first, second], window(10, 50), 100.0, None);
        let staleness = ms(&analysis.staleness);
        assert_eq!(staleness[0], 2);
        assert_eq!(staleness[29], 31);
        assert_eq!(staleness[30], 4);
        assert_eq!(staleness[39], 13);
    }

    fn video_request() -> LiveRequest {
        LiveRequest {
            size: 3,
            rate: 1e6,
            gop: 4,
            keyframe_size: 8,
            ..LiveRequest::default()
        }
    }

    #[test]
    fn video_frames_are_grouped_with_keyframes_first_and_odd_positions_on_layer_1() {
        let shape = |group, layer, keyframe| Shape {
            group,
            layer,
            keyframe,
        };
        for (index, gop, want) in [
            (0, 0, Shape::default()),
            (7, 0, Shape::default()),
            (0, 4, shape(0, 0, true)),
            (1, 4, shape(0, 1, false)),
            (2, 4, shape(0, 0, false)),
            (3, 4, shape(0, 1, false)),
            (4, 4, shape(1, 0, true)),
            (9, 4, shape(2, 1, false)),
            (5, 1, shape(5, 0, true)),
        ] {
            assert_eq!(
                shape_of(index, gop),
                want,
                "frame {index} of groups of {gop}"
            );
        }
    }

    #[test]
    fn a_group_of_pictures_is_a_keyframe_a_second_and_at_least_one_frame() {
        assert_eq!(video_gop(60.0), 60);
        assert_eq!(video_gop(59.6), 60);
        assert_eq!(video_gop(20.0), 20);
        assert_eq!(video_gop(0.5), 1);
        assert_eq!(video_gop(0.001), 1);
        assert_eq!(video_gop(1e6), 1_000_000);
    }

    #[tokio::test(start_paused = true)]
    async fn video_keyframes_take_their_own_size() {
        let layout = Layout::checked(&LiveRequest {
            gop: 2,
            ..video_request()
        })
        .unwrap();
        let schedule = Schedule::at(Instant::now(), 0, 1e6).unwrap();
        let mut frames = frames(schedule, layout, |_| {});
        for (index, want) in [8, 3, 8, 3].into_iter().enumerate() {
            let frame = frames.next().await.unwrap().unwrap();
            assert_eq!(frame.payload.len(), want, "frame {index}");
            assert_eq!(layout.frame_size(frame.index), want, "frame {index}");
        }
        // Without a gop, keyframe_size is ignored, and without a keyframe_size, a keyframe is as
        // large as the others.
        let layout = Layout::checked(&LiveRequest {
            gop: 0,
            ..video_request()
        })
        .unwrap();
        let mut frames = super::frames(schedule, layout, |_| {});
        assert_eq!(frames.next().await.unwrap().unwrap().payload.len(), 3);
        let layout = Layout::checked(&LiveRequest {
            keyframe_size: 0,
            ..video_request()
        })
        .unwrap();
        assert_eq!(layout.frame_size(0), 3);
    }

    #[test]
    fn a_payload_above_the_frame_limit_is_refused() {
        let too_large = u32::try_from(MAX_PAYLOAD).unwrap() + 1;
        for request in [
            LiveRequest {
                size: too_large,
                ..video_request()
            },
            LiveRequest {
                keyframe_size: too_large,
                ..video_request()
            },
            // Even without a gop, which ignores it.
            LiveRequest {
                gop: 0,
                keyframe_size: too_large,
                ..video_request()
            },
        ] {
            let status = Layout::checked(&request).unwrap_err();
            assert_eq!(status.code(), trevrpc::Code::InvalidArgument, "{request:?}");
        }
        let largest = u32::try_from(MAX_PAYLOAD).unwrap();
        assert!(
            Layout::checked(&LiveRequest {
                size: largest,
                keyframe_size: largest,
                ..video_request()
            })
            .is_ok()
        );
    }

    /// `before_send` is given the shape of each frame.
    #[tokio::test(start_paused = true)]
    async fn before_send_is_given_each_frames_shape() {
        let shapes = Arc::new(Mutex::new(Vec::new()));
        let schedule = Schedule::at(Instant::now(), 0, 1e6).unwrap();
        let layout = Layout::checked(&LiveRequest {
            gop: 2,
            ..video_request()
        })
        .unwrap();
        let mut frames = frames(schedule, layout, {
            let shapes = Arc::clone(&shapes);
            move |shape| shapes.lock().unwrap().push(shape)
        });
        for _ in 0..3 {
            frames.next().await.unwrap().unwrap();
        }
        assert_eq!(
            *shapes.lock().unwrap(),
            [(0, 0, true), (0, 1, false), (1, 0, true)].map(|(group, layer, keyframe)| Shape {
                group,
                layer,
                keyframe,
            })
        );
    }

    #[test]
    fn droppable_frames_supersede_and_tag_as_the_shed_mode_says() {
        let key = Shape {
            group: 3,
            keyframe: true,
            ..Shape::default()
        };
        let delta = Shape {
            group: 3,
            layer: 1,
            keyframe: false,
        };
        let tagged = MessageOptions::new().with_group(3);
        let layers = i32::from(LiveShed::Layers);
        let plan = |supersede, filters: Vec<SupersedeFilter>, options| Plan {
            supersede,
            filters,
            options,
        };
        let cases = [
            (
                "independent frames",
                LiveRequest::default(),
                Shape::default(),
                plan(true, vec![], None),
            ),
            (
                "keyframe",
                LiveRequest {
                    gop: 4,
                    ..LiveRequest::default()
                },
                key,
                plan(true, vec![SupersedeFilter::before_group(3)], Some(tagged)),
            ),
            (
                "delta, keyframes only",
                LiveRequest {
                    gop: 4,
                    ..LiveRequest::default()
                },
                delta,
                plan(false, vec![], Some(tagged.with_layer(1))),
            ),
            (
                "delta, layers",
                LiveRequest {
                    gop: 4,
                    shed: layers,
                    ..LiveRequest::default()
                },
                delta,
                plan(
                    true,
                    vec![SupersedeFilter::from_layer(1)],
                    Some(tagged.with_layer(1)),
                ),
            ),
            (
                "urgent keyframe",
                LiveRequest {
                    gop: 4,
                    shed: layers,
                    keyframe_urgency: Some(0),
                    ..LiveRequest::default()
                },
                key,
                plan(
                    true,
                    vec![SupersedeFilter::before_group(3)],
                    Some(tagged.with_urgency(0)),
                ),
            ),
            (
                "urgent delta",
                LiveRequest {
                    gop: 4,
                    keyframe_urgency: Some(0),
                    ..LiveRequest::default()
                },
                delta,
                plan(false, vec![], Some(tagged.with_layer(1))),
            ),
            (
                "urgency above the largest",
                LiveRequest {
                    gop: 4,
                    keyframe_urgency: Some(1_000),
                    ..LiveRequest::default()
                },
                key,
                plan(
                    true,
                    vec![SupersedeFilter::before_group(3)],
                    Some(tagged.with_urgency(7)),
                ),
            ),
        ];
        for (name, request, shape, want) in cases {
            assert_eq!(droppable_plan(&request, shape), want, "{name}");
        }
    }

    /// `(call, index, at)` of each arrival of `decodable`'s result, in order.
    fn decoded(calls: &[Call]) -> Vec<(usize, u64, i64)> {
        calls
            .iter()
            .enumerate()
            .flat_map(|(number, call)| {
                call.arrivals
                    .iter()
                    .map(move |arrival| (number, arrival.index, arrival.at_us / MS))
            })
            .collect()
    }

    /// Works through a call whose groups have four frames: keyframes at 0 and 4, layer 0 deltas
    /// at 2 and 6, layer 1 deltas at 1, 3, 5 and 7.
    #[test]
    fn video_frames_count_once_every_frame_they_depend_on_arrived() {
        let first = call(vec![
            // Frame 2 arrives before the keyframe it depends on: decodable when the keyframe
            // arrives at 5 ms, and frame 3, which depends on 2, too.
            arrival(4, 3, 3),
            arrival(4, 2, 2),
            arrival(5, 0, 0),
            arrival(6, 1, 1),
            // Frame 6 depends on 4, which never arrives: neither 6 nor 7 counts, and nor does 5.
            arrival(7, 5, 5),
            arrival(8, 6, 6),
            arrival(9, 7, 7),
        ]);
        // A frame of another call with the same index has a group of its own.
        let second = call(vec![arrival(10, 4, 4), arrival(11, 5, 5)]);

        let got = [decodable(&first, 4), decodable(&second, 4)];

        assert_eq!(
            decoded(&got),
            [
                (0, 3, 5),
                (0, 2, 5),
                (0, 0, 5),
                (0, 1, 6),
                (1, 4, 10),
                (1, 5, 11)
            ]
        );
        // Without a group of more than one frame, every frame stands on its own.
        assert_eq!(decodable(&first, 1).arrivals.len(), first.arrivals.len());
        assert_eq!(decodable(&first, 0).arrivals, first.arrivals);
        // The call itself is as it was.
        assert_eq!(got[0].started_us, first.started_us);
        assert_eq!(got[0].ended_us, first.ended_us);
    }

    /// The decodable time of a frame, as the definition says: the latest arrival of the frame
    /// and of the layer 0 frames before it in its group, or none if one is missing.
    fn decodable_by_definition(call: &Call, gop: u64) -> Vec<(u64, i64)> {
        let at = |index: u64| {
            call.arrivals
                .iter()
                .find(|arrival| arrival.index == index)
                .map(|arrival| arrival.at_us)
        };
        let mut frames: Vec<_> = call
            .arrivals
            .iter()
            .filter_map(|arrival| {
                let position = arrival.index.checked_rem(gop).unwrap();
                (0..position)
                    .step_by(2)
                    .map(|even| at(arrival.index.checked_sub(position)?.checked_add(even)?))
                    .try_fold(arrival.at_us, |ready, depends| Some(ready.max(depends?)))
                    .map(|ready| (arrival.index, ready))
            })
            .collect();
        frames.sort_by_key(|&(_, ready)| ready);
        frames
    }

    /// Frames missing and arriving out of order, in many shapes, give what the definition gives.
    #[test]
    fn decodable_agrees_with_the_definition_on_scrambled_arrivals() {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        for gop in [1_u32, 2, 3, 4, 5, 8] {
            for _ in 0..200 {
                let arrivals = (0..30_u64)
                    .filter(|_| random(4) != 0)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|index| arrival(i64::try_from(random(40)).unwrap(), index, 0))
                    .collect();
                let call = call(arrivals);
                let got: Vec<_> = decodable(&call, gop)
                    .arrivals
                    .iter()
                    .map(|arrival| (arrival.index, arrival.at_us / MS))
                    .collect();
                let want: Vec<_> = decodable_by_definition(&call, u64::from(gop))
                    .into_iter()
                    .map(|(index, ready)| (index, ready / MS))
                    .collect();
                // The order of frames that became decodable together is the order they arrived
                // in, which the definition's sort keeps too.
                assert_eq!(got, want, "gop {gop}, arrivals {:?}", call.arrivals);
            }
        }
    }

    /// Works out by hand the keyframes of groups of three frames at 100 frames per second in a
    /// window of 100 ms, as in `lost_counts_the_frames_due_in_the_window_that_never_arrived`. The
    /// first call's frames 2 to 6 are due in the window while it ran: keyframe 3 arrived 10 ms
    /// after it was due, and keyframe 6 never did, so it counts until the call failed at 45 ms,
    /// 5 ms after it was due. Its keyframe 12 arrived but was due after the window. The second
    /// call's frames 0 to 4 are due in the window: keyframe 0 arrived 5 ms after it was due, and
    /// keyframe 3, due at 80 ms, never did, so it counts until the cutoff at 130 ms. The third
    /// call started after the window.
    #[test]
    fn keyframes_count_the_keyframes_due_in_the_window_arrived_or_not() {
        let first = |index: u64| {
            let due = i64::try_from(index).unwrap() * 10;
            arrival(due - 10, index, due - 20)
        };
        let second = |index: u64| {
            let due = i64::try_from(index).unwrap() * 10;
            arrival(due + 55, index, due + 50)
        };
        let calls = [
            Call {
                started_us: -20 * MS,
                ended_us: Some(45 * MS),
                arrivals: [1, 3, 4, 5, 12].map(first).to_vec(),
            },
            Call {
                started_us: 50 * MS,
                ended_us: None,
                arrivals: [0, 1, 2].map(second).to_vec(),
            },
            Call {
                started_us: 150 * MS,
                ended_us: None,
                arrivals: vec![arrival(151, 0, 150)],
            },
        ];

        let (latencies, lost) = keyframes(&calls, 3, window(0, 100), 130 * MS, 100.0);

        assert_eq!(
            latencies,
            [10, 5, 5, 50].map(Duration::from_millis).to_vec()
        );
        assert_eq!(lost, 2);
        // The cutoff of a run is the end of the window and the grace after it.
        assert_eq!(cutoff_us(window(0, 100)), 600 * MS);
    }
}
