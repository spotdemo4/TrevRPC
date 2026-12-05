//! The cumulative limits of a streamed direction: how many messages, and how many bytes, a call
//! may still receive.
//!
//! A [`Tally`] counts what one task reads, which is every call's case until it has message
//! streams. The messages of a direction with [message streams](crate::message_flow) arrive on
//! many streams at once, each read by a task of its own, and all of them are charged to the
//! limits of the one call: [`Tally::share`] turns the counters into atomics that those tasks and
//! the call's own reader count into together.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::server::check_stream_message_body_limits;
use crate::{Error, Result, Status};

/// The error for a direction that went over its message limit.
pub(crate) fn too_many_messages(direction: &str, max: usize) -> Error {
    Error::from(Status::resource_exhausted(format!(
        "{direction} stream exceeded maximum of {max} messages"
    )))
}

/// The error for a direction that went over its body size limit.
pub(crate) fn body_too_large(direction: &str, max: usize) -> Error {
    Error::from(Status::resource_exhausted(format!(
        "{direction} stream exceeded maximum body size of {max} bytes"
    )))
}

#[derive(Debug, Default)]
struct SharedCounters {
    messages: AtomicUsize,
    body_size: AtomicUsize,
}

/// The one rule of the message limit: a direction that has taken `before` messages may take
/// another if it has fewer than `max`. `Err` carries the limit it went over.
#[inline]
pub(crate) fn count_within(before: usize, max: Option<usize>) -> std::result::Result<(), usize> {
    match max {
        Some(max) if before >= max => Err(max),
        _ => Ok(()),
    }
}

/// The one rule of the body size limit: a direction that has taken `total` bytes, the new ones
/// included, is within `max` if it is not over it. `Err` carries the limit it went over.
#[inline]
pub(crate) fn bytes_within(total: usize, max: Option<usize>) -> std::result::Result<(), usize> {
    match max {
        Some(max) if total > max => Err(max),
        _ => Ok(()),
    }
}

impl SharedCounters {
    /// Counts one more message. `Err` carries the message limit it went over.
    fn charge_count(&self, max: Option<usize>) -> std::result::Result<(), usize> {
        count_within(self.messages.fetch_add(1, Ordering::Relaxed), max)
    }

    /// Counts `len` more bytes. `Err` carries the body size limit it went over.
    fn charge_bytes(&self, max: Option<usize>, len: usize) -> std::result::Result<(), usize> {
        let before = self.body_size.fetch_add(len, Ordering::Relaxed);
        bytes_within(before.saturating_add(len), max)
    }
}

#[derive(Debug)]
enum Counters {
    Local { messages: usize, body_size: usize },
    Shared(Arc<SharedCounters>),
}

/// The messages and bytes a direction has taken so far, against its limits.
#[derive(Debug)]
pub(crate) struct Tally {
    max_messages: Option<usize>,
    max_body_size: Option<usize>,
    counters: Counters,
}

impl Tally {
    pub(crate) const fn new(max_messages: Option<usize>, max_body_size: Option<usize>) -> Self {
        Self {
            max_messages,
            max_body_size,
            counters: Counters::Local {
                messages: 0,
                body_size: 0,
            },
        }
    }

    /// Charges one message of `len` bytes: the message count first, then its size.
    pub(crate) fn charge_message(&mut self, direction: &'static str, len: usize) -> Result<()> {
        match &mut self.counters {
            Counters::Local {
                messages,
                body_size,
            } => check_stream_message_body_limits(
                direction,
                self.max_messages,
                self.max_body_size,
                messages,
                body_size,
                len,
            ),
            Counters::Shared(counters) => {
                counters
                    .charge_count(self.max_messages)
                    .map_err(|max| too_many_messages(direction, max))?;
                counters
                    .charge_bytes(self.max_body_size, len)
                    .map_err(|max| body_too_large(direction, max))
            }
        }
    }

    /// Charges `len` bytes that are no message, such as a skipped frame.
    pub(crate) fn charge_bytes(&mut self, direction: &'static str, len: usize) -> Result<()> {
        match &mut self.counters {
            Counters::Local { body_size, .. } => crate::server::check_stream_body_limit(
                direction,
                self.max_body_size,
                body_size,
                len,
            ),
            Counters::Shared(counters) => counters
                .charge_bytes(self.max_body_size, len)
                .map_err(|max| body_too_large(direction, max)),
        }
    }

    /// Makes the counters shared between tasks, keeping what is counted so far, and returns the
    /// handle the other tasks charge through. Sharing again returns another handle to the same
    /// counters.
    pub(crate) fn share(&mut self, direction: &'static str) -> SharedTally {
        let counters = match &self.counters {
            Counters::Shared(counters) => Arc::clone(counters),
            Counters::Local {
                messages,
                body_size,
            } => {
                let counters = Arc::new(SharedCounters {
                    messages: AtomicUsize::new(*messages),
                    body_size: AtomicUsize::new(*body_size),
                });
                self.counters = Counters::Shared(Arc::clone(&counters));
                counters
            }
        };
        SharedTally {
            direction,
            max_messages: self.max_messages,
            max_body_size: self.max_body_size,
            counters,
        }
    }
}

/// A direction's [`Tally`] as many tasks charge it.
#[derive(Clone, Debug)]
pub(crate) struct SharedTally {
    direction: &'static str,
    max_messages: Option<usize>,
    max_body_size: Option<usize>,
    counters: Arc<SharedCounters>,
}

impl SharedTally {
    /// A tally of its own, for a direction whose only reader charges it, such as a client's
    /// response message streams, whose messages the response stream counts again as it delivers
    /// them.
    pub(crate) fn new(
        direction: &'static str,
        max_messages: Option<usize>,
        max_body_size: Option<usize>,
    ) -> Self {
        Self {
            direction,
            max_messages,
            max_body_size,
            counters: Arc::default(),
        }
    }

    /// Counts one more message. `Err` carries the message limit it went over.
    pub(crate) fn charge_count(&self) -> std::result::Result<(), usize> {
        self.counters.charge_count(self.max_messages)
    }

    /// Counts `len` more bytes. `Err` carries the body size limit it went over.
    pub(crate) fn charge_bytes(&self, len: usize) -> std::result::Result<(), usize> {
        self.counters.charge_bytes(self.max_body_size, len)
    }

    /// Charges one message of `len` bytes, as [`Tally::charge_message`] does.
    #[cfg(test)]
    pub(crate) fn charge_message(&self, len: usize) -> Result<()> {
        self.charge_count()
            .map_err(|max| too_many_messages(self.direction, max))?;
        self.charge_bytes(len)
            .map_err(|max| body_too_large(self.direction, max))
    }

    /// The error for a message count over `max`.
    pub(crate) fn count_error(&self, max: usize) -> Error {
        too_many_messages(self.direction, max)
    }

    /// The error for a body size over `max`.
    pub(crate) fn bytes_error(&self, max: usize) -> Error {
        body_too_large(self.direction, max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_tally_counts_messages_then_bytes() {
        let mut tally = Tally::new(Some(2), Some(10));
        tally.charge_message("request", 4).expect("first");
        tally.charge_bytes("request", 3).expect("skipped frame");
        let error = tally
            .charge_message("request", 4)
            .expect_err("over the bytes");
        assert!(error.to_string().contains("maximum body size of 10 bytes"));
        let mut tally = Tally::new(Some(1), None);
        tally.charge_message("request", 1).expect("first");
        let error = tally
            .charge_message("request", 1)
            .expect_err("over the count");
        assert!(error.to_string().contains("maximum of 1 messages"));
    }

    #[test]
    fn sharing_keeps_the_counts_and_every_handle_charges_the_same_counters() {
        let mut tally = Tally::new(Some(3), Some(100));
        tally.charge_message("request", 40).expect("first");
        let shared = tally.share("request");
        let other = tally.share("request");
        shared.charge_message(40).expect("second");
        // 80 bytes and two messages are charged; the third message goes over the bytes.
        assert!(other.charge_message(40).is_err());
        // The call's own reader counts into the same counters.
        let mut tally_again = tally;
        assert!(tally_again.charge_message("request", 1).is_err());
    }

    #[test]
    fn limits_that_are_not_set_never_fail() {
        let mut tally = Tally::new(None, None);
        let shared = tally.share("response");
        for _ in 0..1000 {
            shared.charge_message(usize::MAX / 2000).expect("no limit");
        }
    }
}
