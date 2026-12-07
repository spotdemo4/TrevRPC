//! The order in which streams send.
//!
//! Streams are scheduled by an `i32` priority, higher first, as quinn schedules QUIC streams and as
//! [`PriorityOrder`](crate::priority::PriorityOrder) maps call priorities: a stream of a higher
//! priority always sends first, and the streams of one priority take turns of [`QUANTUM`] bytes.
//! Priority only orders the data that may be sent: a stream blocked on flow control lets the next
//! one send.

use std::cmp::Reverse;
use std::collections::{BTreeMap, VecDeque};

/// How much one stream sends before the others of its priority get a turn.
pub const QUANTUM: usize = 16 * 1024;

/// The streams that may have something to send, by priority.
#[derive(Debug, Default)]
pub struct SendQueue {
    levels: BTreeMap<Reverse<i32>, VecDeque<u64>>,
}

impl SendQueue {
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.levels.is_empty()
    }

    /// Queues stream `id` at the back of the streams of `priority`.
    pub fn push_back(&mut self, id: u64, priority: i32) {
        self.levels
            .entry(Reverse(priority))
            .or_default()
            .push_back(id);
    }

    /// Queues stream `id` at the front of the streams of `priority`, where it sends next.
    pub fn push_front(&mut self, id: u64, priority: i32) {
        self.levels
            .entry(Reverse(priority))
            .or_default()
            .push_front(id);
    }

    /// Takes stream `id` out of the streams of `priority`.
    pub fn remove(&mut self, id: u64, priority: i32) {
        if let Some(level) = self.levels.get_mut(&Reverse(priority)) {
            level.retain(|queued| *queued != id);
            if level.is_empty() {
                self.levels.remove(&Reverse(priority));
            }
        }
    }

    /// The priority that sends next, if any stream is queued.
    pub fn first_priority(&self) -> Option<i32> {
        self.levels.keys().next().map(|Reverse(priority)| *priority)
    }

    /// The priority after `priority` that has queued streams.
    pub fn next_priority(&self, priority: i32) -> Option<i32> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.levels
            .range((Excluded(Reverse(priority)), Unbounded))
            .next()
            .map(|(Reverse(priority), _)| *priority)
    }

    /// How many streams of `priority` are queued.
    pub fn len_at(&self, priority: i32) -> usize {
        self.levels.get(&Reverse(priority)).map_or(0, VecDeque::len)
    }

    /// Takes the stream that sends next at `priority`.
    pub fn pop_front(&mut self, priority: i32) -> Option<u64> {
        let level = self.levels.get_mut(&Reverse(priority))?;
        let id = level.pop_front();
        if level.is_empty() {
            self.levels.remove(&Reverse(priority));
        }
        id
    }

    /// Whether stream `id` is queued; for tests.
    #[cfg(test)]
    pub fn count(&self, id: u64) -> usize {
        self.levels
            .values()
            .flatten()
            .filter(|queued| **queued == id)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn higher_priorities_come_first() {
        let mut queue = SendQueue::default();
        queue.push_back(1, -5);
        queue.push_back(2, 7);
        queue.push_back(3, 0);
        assert_eq!(queue.first_priority(), Some(7));
        assert_eq!(queue.next_priority(7), Some(0));
        assert_eq!(queue.next_priority(0), Some(-5));
        assert_eq!(queue.next_priority(-5), None);
    }

    #[test]
    fn streams_of_one_priority_take_turns() {
        let mut queue = SendQueue::default();
        queue.push_back(1, 0);
        queue.push_back(2, 0);
        assert_eq!(queue.pop_front(0), Some(1));
        queue.push_back(1, 0);
        assert_eq!(queue.pop_front(0), Some(2));
        assert_eq!(queue.pop_front(0), Some(1));
        assert!(queue.is_empty());
    }

    #[test]
    fn removing_the_last_stream_drops_its_level() {
        let mut queue = SendQueue::default();
        queue.push_back(1, 3);
        queue.remove(1, 3);
        assert!(queue.is_empty());
        assert_eq!(queue.count(1), 0);
    }
}
