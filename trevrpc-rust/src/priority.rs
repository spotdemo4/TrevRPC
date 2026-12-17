//! Call priority: how a call ranks against the other calls on its connection.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};

use tokio::sync::Notify;

use crate::wire::RpcPriority;

/// How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
/// urgency and incremental parameters.
///
/// Urgency runs from 0, most urgent, to 7, least urgent. At one urgency, calls that are not
/// incremental go one at a time, in the order they were prioritised, ahead of the incremental
/// calls, which share what is left in turns. A call without a priority ranks as
/// [`Priority::DEFAULT`], urgency 3, incremental.
///
/// The client schedules its request stream by a call's priority and the server its response
/// stream; a handler can change its side with
/// [`RequestContext::set_priority`](crate::server::RequestContext::set_priority). Priority is
/// advisory: it orders the data a sender has queued, and never holds data back while the
/// connection has room.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Priority {
    urgency: u8,
    incremental: bool,
}

impl Priority {
    /// The priority of a call that sets none: urgency 3, incremental.
    pub const DEFAULT: Self = Self {
        urgency: 3,
        incremental: true,
    };
    /// The least urgent urgency. Larger values count as it.
    pub const MAX_URGENCY: u8 = 7;

    /// A priority of `urgency`, clamped to [`Priority::MAX_URGENCY`], that is `incremental` or
    /// not.
    #[must_use]
    pub const fn new(urgency: u8, incremental: bool) -> Self {
        let urgency = if urgency > Self::MAX_URGENCY {
            Self::MAX_URGENCY
        } else {
            urgency
        };
        Self {
            urgency,
            incremental,
        }
    }

    /// From 0, most urgent, to 7, least urgent.
    #[must_use]
    pub const fn urgency(self) -> u8 {
        self.urgency
    }

    /// Whether the call shares bandwidth with the other incremental calls of its urgency.
    #[must_use]
    pub const fn incremental(self) -> bool {
        self.incremental
    }
}

impl Default for Priority {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl From<RpcPriority> for Priority {
    /// Reads a received priority: an absent urgency is 3, and urgencies above 7 count as 7.
    fn from(wire: RpcPriority) -> Self {
        let urgency = wire.urgency.map_or(Self::DEFAULT.urgency, |urgency| {
            u8::try_from(urgency).unwrap_or(u8::MAX)
        });
        Self::new(urgency, wire.incremental)
    }
}

impl From<Priority> for RpcPriority {
    /// The priority as a sender writes it: urgency always, even when it is 3.
    fn from(priority: Priority) -> Self {
        Self {
            urgency: Some(u32::from(priority.urgency)),
            incremental: priority.incremental,
        }
    }
}

/// The width of one urgency's band of transport priorities.
const BAND: i32 = 1 << 24;
/// How many non-incremental calls a band orders before its sequence wraps.
const SPAN: u32 = BAND.unsigned_abs() - 1;

/// Maps call priorities onto a transport whose stream priority is one `i32`, sent highest first,
/// such as quinn and the runtime's `QMux`, which round-robin streams of equal priority. One per
/// connection and side.
///
/// An urgency is a band of `2^24` priorities, with urgency 3 at 0, the transports' default, so
/// that a stream left alone ranks as [`Priority::DEFAULT`]. Incremental calls take the bottom of
/// their band and share it. Each non-incremental call takes a priority above it that decreases
/// with every non-incremental call the connection prioritises, so they go one at a time in that
/// order; the sequence wraps after `2^24 - 1` of them.
#[derive(Debug, Default)]
pub(crate) struct PriorityOrder {
    sequence: AtomicU32,
}

impl PriorityOrder {
    /// The transport priority of a stream of priority `priority`.
    pub(crate) fn order(&self, priority: Priority) -> i32 {
        // The urgency is at most 7, so the band is from -4 to 3 bands: none of this overflows.
        let band = i32::from(Priority::DEFAULT.urgency)
            .wrapping_sub(i32::from(priority.urgency))
            .wrapping_mul(BAND);
        if priority.incremental {
            return band;
        }
        let n = self
            .sequence
            .fetch_add(1, Ordering::Relaxed)
            .checked_rem(SPAN)
            .unwrap_or(0);
        // n < SPAN, so the call takes from 1 to SPAN above its band's bottom.
        band.wrapping_add(i32::try_from(SPAN.wrapping_sub(n)).unwrap_or(1))
    }

    /// Whether `order`, a transport priority this mapping gave a call, is an incremental one: it
    /// is at the bottom of its band, where incremental calls share.
    pub(crate) const fn is_incremental(order: i32) -> bool {
        order.rem_euclid(BAND) == 0
    }
}

/// What the message streams of a call take their transport priority from: the transport priority
/// of the call's own stream, `None` for a call without one, and the mapping of the connection
/// that gave it.
///
/// A message without an urgency of its own takes the call's transport priority, as the call's
/// stream has it. One with an urgency takes that urgency with the call's incremental flag, an
/// incremental call when the call has no priority, mapped by the connection's [`PriorityOrder`]:
/// a non-incremental message goes after the earlier non-incremental streams of its urgency.
#[derive(Clone, Debug)]
pub(crate) struct StreamPriority {
    call: Option<i32>,
    order: Arc<PriorityOrder>,
}

impl StreamPriority {
    pub(crate) const fn new(call: Option<i32>, order: Arc<PriorityOrder>) -> Self {
        Self { call, order }
    }

    /// The transport priority of the stream of a message whose own urgency is `urgency`, and
    /// `None` for a stream left at the transport's default.
    pub(crate) fn of_message(&self, urgency: Option<u8>) -> Option<i32> {
        let Some(urgency) = urgency else {
            return self.call;
        };
        let incremental = self.call.is_none_or(PriorityOrder::is_incremental);
        Some(self.order.order(Priority::new(urgency, incremental)))
    }
}

/// A priority shared by the tasks of a call. The priority of a call's response is one, shared by
/// the handler's context and the client's `PRIORITY_UPDATE` frames, which may change it, and the
/// call, which gives it to the response stream before each write. The priority the client gave
/// the call is another.
#[derive(Clone, Debug)]
pub(crate) struct SharedPriority(Arc<AtomicU8>);

/// A [`SharedPriority`] with no priority, which leaves the stream at the transport's default.
const UNSET: u8 = 0;

impl SharedPriority {
    /// A response priority starting at `initial`, or at the transport's default.
    pub(crate) fn new(initial: Option<Priority>) -> Self {
        Self(Arc::new(AtomicU8::new(initial.map_or(UNSET, encode))))
    }

    /// Changes the priority.
    pub(crate) fn set(&self, priority: Priority) {
        self.0.store(encode(priority), Ordering::Relaxed);
    }

    /// The priority, or `None` for none.
    pub(crate) fn get(&self) -> Option<Priority> {
        decode(self.0.load(Ordering::Relaxed))
    }

    /// The priority if it differs from `applied`, the encoded priority the stream was last given,
    /// which it updates. A starting priority is a change from [`SharedPriority::unapplied`].
    pub(crate) fn changed(&self, applied: &mut u8) -> Option<Priority> {
        changed(&self.0, applied)
    }

    /// What a stream that was given no priority has applied.
    pub(crate) const fn unapplied() -> u8 {
        UNSET
    }
}

/// Where the `PRIORITY_UPDATE` frames of a call's request stream go: the priority the client gave
/// the call, which the handler reads, and the priority of the response, where the transport has
/// stream priorities. The latest change of the response's priority, the client's or the
/// handler's, wins.
#[derive(Clone, Debug)]
pub(crate) struct PriorityUpdates {
    pub(crate) client: SharedPriority,
    pub(crate) response: Option<SharedPriority>,
}

impl PriorityUpdates {
    /// Applies a priority the client sent.
    pub(crate) fn apply(&self, priority: Priority) {
        self.client.set(priority);
        if let Some(response) = &self.response {
            response.set(priority);
        }
    }
}

/// The priority changes a client makes to a running call, shared by the call's handles, which
/// make them, and the writer of its request stream, which sends the latest as a
/// `PRIORITY_UPDATE` frame. A change waits for the writer however often it is replaced: the
/// writer sends only the latest, and never blocks the handle that made it. Changes made after
/// the caller closed the request side are ignored, even while the writer still sends the
/// requests queued before.
#[derive(Clone, Debug, Default)]
pub(crate) struct PriorityChanges(Arc<Changes>);

#[derive(Debug, Default)]
struct Changes {
    /// The latest priority set, or [`UNSET`] before the first.
    latest: AtomicU8,
    /// Wakes the writer after a change.
    changed: Notify,
    /// The caller closed the request side, after which changes are ignored.
    closed: AtomicBool,
}

impl PriorityChanges {
    /// Changes the call's priority, unless the request side was closed.
    pub(crate) fn set(&self, priority: Priority) {
        if self.0.closed.load(Ordering::Relaxed) {
            return;
        }
        self.0.latest.store(encode(priority), Ordering::Relaxed);
        self.0.changed.notify_one();
    }

    /// Ignores the changes made from now on: the caller closed the request side.
    pub(crate) fn close(&self) {
        self.0.closed.store(true, Ordering::Relaxed);
    }
}

impl PartialEq for PriorityChanges {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for PriorityChanges {}

/// How the writer of a client call's request stream sends the call's [`PriorityChanges`]: each
/// goes out as a `PRIORITY_UPDATE` frame, and takes the transport priority it maps to on the
/// call's stream and on the request message streams opened after it.
#[derive(Debug)]
pub(crate) struct RequestPriority {
    changes: PriorityChanges,
    /// The encoded priority last sent, or [`UNSET`].
    sent: u8,
    order: Arc<PriorityOrder>,
}

impl RequestPriority {
    /// Sends the changes of `changes` made from now on, and the latest one made before, mapping
    /// them with `order`, the connection's.
    pub(crate) const fn new(changes: PriorityChanges, order: Arc<PriorityOrder>) -> Self {
        Self {
            changes,
            sent: UNSET,
            order,
        }
    }

    /// What the call's request message streams take their priorities from once the call's stream
    /// has the transport priority `order`.
    pub(crate) fn stream_priority(&self, order: i32) -> StreamPriority {
        StreamPriority::new(Some(order), Arc::clone(&self.order))
    }

    /// The latest change not sent yet, which the caller is about to send, with the transport
    /// priority it maps to.
    pub(crate) fn take(&mut self) -> Option<(Priority, i32)> {
        changed(&self.changes.0.latest, &mut self.sent)
            .map(|priority| (priority, self.order.order(priority)))
    }

    /// Resolves when there may be a change to [`take`](Self::take): at once if one was made since
    /// the last wait. It is cancel-safe.
    pub(crate) async fn changed(&self) {
        self.changes.0.changed.notified().await;
    }
}

/// The priority in `cell` if it differs from `applied`, which it updates.
fn changed(cell: &AtomicU8, applied: &mut u8) -> Option<Priority> {
    let current = cell.load(Ordering::Relaxed);
    if current == *applied {
        return None;
    }
    *applied = current;
    decode(current)
}

/// Encodes a priority in a byte that is never [`UNSET`].
fn encode(priority: Priority) -> u8 {
    0x80 | priority.urgency << 1 | u8::from(priority.incremental)
}

fn decode(encoded: u8) -> Option<Priority> {
    (encoded != UNSET).then(|| Priority::new((encoded >> 1) & 0x7, encoded & 1 == 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream_priority(call: Option<Priority>, order: &Arc<PriorityOrder>) -> StreamPriority {
        StreamPriority::new(
            call.map(|priority| order.order(priority)),
            Arc::clone(order),
        )
    }

    #[test]
    fn a_message_without_an_urgency_takes_the_calls_stream_priority() {
        let order = Arc::new(PriorityOrder::default());
        assert_eq!(stream_priority(None, &order).of_message(None), None);
        for call in [Priority::new(1, true), Priority::new(6, false)] {
            let given = order.order(call);
            let streams = StreamPriority::new(Some(given), Arc::clone(&order));
            assert_eq!(streams.of_message(None), Some(given));
        }
    }

    #[test]
    fn a_message_with_an_urgency_takes_it_with_the_calls_incremental_flag() {
        let order = Arc::new(PriorityOrder::default());
        let fresh = PriorityOrder::default();
        // A call without a priority ranks as incremental.
        assert_eq!(
            stream_priority(None, &order).of_message(Some(1)),
            Some(fresh.order(Priority::new(1, true)))
        );
        // An incremental call's message shares the bottom of its urgency's band.
        let incremental = stream_priority(Some(Priority::new(5, true)), &order);
        assert_eq!(
            incremental.of_message(Some(2)),
            Some(fresh.order(Priority::new(2, true)))
        );
        // A non-incremental call's message goes one at a time in its urgency's band, after the
        // streams of that urgency that came before it, and urgency 0 beats every urgency of the
        // call's above it.
        let serial = stream_priority(Some(Priority::new(5, false)), &order);
        let first = serial.of_message(Some(2)).expect("a priority");
        let second = serial.of_message(Some(2)).expect("a priority");
        assert!(second < first, "{second} is not after {first}");
        assert!(!PriorityOrder::is_incremental(first));
        assert!(first > fresh.order(Priority::new(2, true)));
        let keyframe = serial.of_message(Some(0)).expect("a priority");
        assert!(keyframe > serial.call.expect("a call priority"));
        // An urgency above 7 counts as 7.
        assert_eq!(
            incremental.of_message(Some(200)),
            Some(fresh.order(Priority::new(7, true)))
        );
    }

    #[test]
    fn only_the_bottom_of_a_band_is_incremental() {
        let order = PriorityOrder::default();
        for urgency in 0..=Priority::MAX_URGENCY {
            assert!(PriorityOrder::is_incremental(
                order.order(Priority::new(urgency, true))
            ));
            for _ in 0..3 {
                assert!(!PriorityOrder::is_incremental(
                    order.order(Priority::new(urgency, false))
                ));
            }
        }
    }

    #[test]
    fn a_response_priority_reports_each_change_once() {
        let mut applied = SharedPriority::unapplied();
        let unset = SharedPriority::new(None);
        assert_eq!(unset.changed(&mut applied), None);

        let priority = SharedPriority::new(Some(Priority::new(6, false)));
        assert_eq!(
            priority.changed(&mut applied),
            Some(Priority::new(6, false))
        );
        assert_eq!(priority.changed(&mut applied), None);
        priority.set(Priority::new(6, false));
        assert_eq!(
            priority.changed(&mut applied),
            None,
            "the same priority again"
        );
        priority.set(Priority::new(0, true));
        assert_eq!(priority.changed(&mut applied), Some(Priority::new(0, true)));
        for urgency in 0..=Priority::MAX_URGENCY {
            for incremental in [false, true] {
                let p = Priority::new(urgency, incremental);
                assert_eq!(decode(encode(p)), Some(p));
            }
        }
    }

    /// The writer takes each change once, the latest of those made since it last took one, with
    /// its transport priority, and changes after the request side closed are ignored.
    #[tokio::test]
    async fn a_request_priority_takes_the_latest_change_once() {
        let changes = PriorityChanges::default();
        let mut request = RequestPriority::new(changes.clone(), Arc::default());
        assert_eq!(request.take(), None);
        changes.set(Priority::new(6, true));
        changes.set(Priority::new(1, true));
        // A change made before the wait wakes it at once.
        request.changed().await;
        let order = PriorityOrder::default();
        assert_eq!(
            request.take(),
            Some((Priority::new(1, true), order.order(Priority::new(1, true))))
        );
        assert_eq!(request.take(), None);
        changes.close();
        changes.set(Priority::new(0, true));
        assert_eq!(request.take(), None, "changes after the close are ignored");
    }

    #[test]
    fn new_clamps_the_urgency() {
        assert_eq!(Priority::new(9, true), Priority::new(7, true));
        assert_eq!(Priority::new(0, false).urgency(), 0);
    }

    #[test]
    fn a_received_priority_reads_absent_urgency_as_three_and_clamps() {
        let read = |urgency, incremental| {
            Priority::from(RpcPriority {
                urgency,
                incremental,
            })
        };
        assert_eq!(read(None, false), Priority::new(3, false));
        assert_eq!(read(None, true), Priority::DEFAULT);
        assert_eq!(read(Some(0), false), Priority::new(0, false));
        assert_eq!(read(Some(200), true), Priority::new(7, true));
        assert_eq!(read(Some(u32::MAX), false), Priority::new(7, false));
    }

    #[test]
    fn a_sent_priority_always_carries_its_urgency() {
        assert_eq!(
            RpcPriority::from(Priority::DEFAULT),
            RpcPriority {
                urgency: Some(3),
                incremental: true
            }
        );
    }

    #[test]
    fn the_default_priority_is_the_transport_default() {
        assert_eq!(PriorityOrder::default().order(Priority::DEFAULT), 0);
    }

    #[test]
    fn urgency_bands_never_overlap() {
        let order = PriorityOrder::default();
        for urgency in 0..Priority::MAX_URGENCY {
            let less = urgency + 1;
            // The lowest of the more urgent band against the highest of the less urgent one.
            let low = order.order(Priority::new(urgency, true));
            let high = order.order(Priority::new(less, false));
            assert!(low > high, "urgency {urgency}: {low} <= {high}");
        }
    }

    #[test]
    fn non_incremental_calls_go_in_order_ahead_of_incremental_ones() {
        let order = PriorityOrder::default();
        let incremental = order.order(Priority::new(5, true));
        let first = order.order(Priority::new(5, false));
        let second = order.order(Priority::new(5, false));
        assert!(first > second && second > incremental);
    }

    #[test]
    fn the_non_incremental_sequence_wraps_within_the_band() {
        let order = PriorityOrder {
            sequence: AtomicU32::new(BAND.unsigned_abs() - 2),
        };
        let last = order.order(Priority::new(0, false));
        let wrapped = order.order(Priority::new(0, false));
        let band = 3 * BAND;
        assert_eq!(last, band + 1);
        assert_eq!(wrapped, band + BAND - 1);
        assert!(wrapped < 4 * BAND);
    }
}
