//! The live frame scenarios of `bench/README.md` ("Live frames"): the `LiveBench` server's
//! schedule and the client's staleness measurement, which share the clock of the frames.
//!
//! The server sends frame `i` at `i / rate` seconds after its call started, and stamps it with
//! that time by its wall clock, `due_unix_us`. The client notes when each frame arrives by its
//! wall clock and, after the run, reads off how stale the newest frame it had was at every
//! millisecond of the measured window.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;
use tokio::time::{Instant, sleep, sleep_until};
use trevrpc::client::{CallOptions, StreamingRpcTransport};
use trevrpc::{BoxStream, Status};

use crate::proto::{Frame, LiveBenchClient, LiveRequest};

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

/// The frames of a `LiveBench` call: frame `i` of `size` bytes when it is due, and every frame
/// already due at once, in order, when the stream is behind. It calls `before_send` right before
/// it yields each frame, which `DroppableFrames` uses to supersede the frames still being
/// written. The stream never ends; the client cancels the call.
///
/// The runtime asks for the next frame only once the previous one is written, so a write that
/// waits for flow control holds the later frames back.
pub(crate) fn frames<F>(schedule: Schedule, size: usize, before_send: F) -> BoxStream<Frame>
where
    F: Fn() + Send + 'static,
{
    // One buffer that every frame shares, as the Go and Erlang servers do.
    let payload = prost::bytes::Bytes::from(vec![b'x'; size]);
    Box::pin(futures_util::stream::unfold(
        (0_u64, before_send),
        move |(index, before_send)| {
            let payload = payload.clone();
            async move {
                match schedule.due(index) {
                    Some(due) => {
                        if Instant::now() < due {
                            sleep_until(due).await;
                        }
                    }
                    None => std::future::pending().await,
                }
                before_send();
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
    let size = usize::try_from(request.size).unwrap_or(usize::MAX);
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
                        if frame.payload.len() != size {
                            break 'call format!(
                                "frame {} carries {} bytes, want {size}",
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

/// The frames of `call` that were due inside `window`, while it was running, and never arrived.
///
/// The call's schedule starts at its first frame's `due_unix_us` less that frame's offset, or
/// where the client started it if no frame arrived.
fn lost_in(call: &Call, window: WallWindow, rate: f64) -> u64 {
    let base = call.arrivals.first().map_or(call.started_us, |first| {
        first
            .due_us
            .saturating_sub(due_offset_us(first.index, rate))
    });
    let until = call
        .ended_us
        .map_or(window.end_us, |ended| ended.min(window.end_us));
    let first = first_due_at_or_after(window.start_us.saturating_sub(base), rate);
    let after = first_due_at_or_after(until.saturating_sub(base), rate);
    let arrived = call
        .arrivals
        .iter()
        .filter(|arrival| arrival.index >= first && arrival.index < after)
        .count();
    after
        .saturating_sub(first)
        .saturating_sub(u64::try_from(arrived).unwrap_or(u64::MAX))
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
        let mut frames = frames(schedule, 3, || {});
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
        let mut frames = frames(schedule, 1, || {});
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
        let mut frames = frames(schedule, 0, {
            let events = Arc::clone(&events);
            move || events.lock().unwrap().push("supersede".to_owned())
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
}
