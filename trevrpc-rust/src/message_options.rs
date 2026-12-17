//! Options for the messages of a droppable or unreliable direction: the tags that a supersede
//! selects them by, and an urgency of their own.
//!
//! The options stay with the sender: nothing of them is sent, and the receiver sees only the
//! message streams that a supersede resets, as it always has.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::Priority;
use crate::sync::MutexExt as _;

/// The options of one message of a droppable or unreliable direction: a tag, its group and layer,
/// by which a supersede can abandon some of the unfinished messages instead of all of them (see
/// [`SupersedeFilter`]), and an urgency of its own. They stay with the sender and are never sent.
/// The default, which every message has unless it is given another, is group 0 and layer 0, with
/// the call's priority.
///
/// Set it with `send_with` on the call or the sender of a client call, and with
/// [`RequestContext::set_message_options`](crate::server::RequestContext::set_message_options)
/// in a handler. Options matter only to the messages that go on message streams: a message that
/// travels as a datagram, or on the call's stream, ignores them. The urgency matters only on
/// transports that schedule streams by priority.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub struct MessageOptions {
    group: u64,
    layer: u8,
    urgency: Option<u8>,
}

impl MessageOptions {
    /// The default options: group 0, layer 0, the call's priority.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            group: 0,
            layer: 0,
            urgency: None,
        }
    }

    /// Says which independently usable run of messages the message belongs to, such as a group
    /// of pictures, which begins with a keyframe that nothing before it is needed to decode.
    /// Groups are meant to increase: [`SupersedeFilter::before_group`] abandons the messages of
    /// the groups below one.
    #[must_use]
    pub const fn with_group(mut self, group: u64) -> Self {
        self.group = group;
        self
    }

    /// Says how much the other messages depend on the message: 0 for the base, which the others
    /// need, and higher for messages fewer others need, such as the frames of a temporal layer
    /// that no other frame refers to. [`SupersedeFilter::from_layer`] abandons the messages of a
    /// layer and above.
    #[must_use]
    pub const fn with_layer(mut self, layer: u8) -> Self {
        self.layer = layer;
        self
    }

    /// Gives the message's stream an urgency of its own instead of the call's, with the meaning of
    /// [`Priority::new`]'s: from 0, most urgent, to 7, and larger values count as 7. Use it for a
    /// message that should go ahead of what the call queued before it, such as a keyframe or an
    /// audio frame.
    ///
    /// The stream keeps the call's incremental flag (incremental for a call without a priority),
    /// so the messages of one urgency still take turns, or go one at a time, as the call's would.
    /// It keeps the urgency when the call's priority changes, by
    /// [`set_priority`](crate::client::RequestSender::set_priority) or
    /// [`RequestContext::set_priority`](crate::server::RequestContext::set_priority): only the
    /// messages without one follow the call. Without this the message takes the call's priority.
    #[must_use]
    pub const fn with_urgency(mut self, urgency: u8) -> Self {
        self.urgency = Some(if urgency > Priority::MAX_URGENCY {
            Priority::MAX_URGENCY
        } else {
            urgency
        });
        self
    }

    /// The group of the message.
    #[must_use]
    pub const fn group(&self) -> u64 {
        self.group
    }

    /// The layer of the message.
    #[must_use]
    pub const fn layer(&self) -> u8 {
        self.layer
    }

    /// The urgency of the message's own, and `None` for a message that takes the call's priority.
    #[must_use]
    pub const fn urgency(&self) -> Option<u8> {
        self.urgency
    }
}

/// Selects which unfinished messages a supersede abandons, by their [`MessageOptions`]. Make one
/// with [`SupersedeFilter::before_group`] or [`SupersedeFilter::from_layer`]. A supersede given
/// several abandons the messages that any of them selects, and one given none abandons every
/// unfinished message, whatever its tag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupersedeFilter(Kind);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    BeforeGroup(u64),
    FromLayer(u8),
}

impl SupersedeFilter {
    /// Selects the messages whose group is below `group`. Superseding with it right before the
    /// first message of a new group, such as a keyframe, abandons what is left of the older
    /// groups without touching the messages of `group`, or of later groups, that are still being
    /// written.
    ///
    /// Unlike the other filter, it lasts: the sender also drops every message of a group below
    /// `group` that it takes for a message stream afterwards, so the messages of older groups
    /// that the runtime has taken from the application ahead of the supersede, or that wait in a
    /// batch or in a buffer of the application's, do not go out after it either. A dropped
    /// message gets no stream and is not counted, and the send that handed it over succeeds as
    /// if it went out. A call that supersedes by group should therefore tag every message: an
    /// untagged one is group 0, which any `before_group` above 0 drops. The sender keeps the
    /// highest group it was given, so a later supersede with a lower one lowers nothing.
    #[must_use]
    pub const fn before_group(group: u64) -> Self {
        Self(Kind::BeforeGroup(group))
    }

    /// Selects the messages whose layer is `layer` or higher, in every group. Superseding with it
    /// sheds the messages that fewer others depend on and keeps the lower layers, such as the
    /// base layer of a video, decodable. `from_layer(0)` selects every message.
    #[must_use]
    pub const fn from_layer(layer: u8) -> Self {
        Self(Kind::FromLayer(layer))
    }

    /// Whether the filter selects a message sent with `options`.
    const fn selects(self, options: MessageOptions) -> bool {
        match self.0 {
            Kind::BeforeGroup(group) => options.group < group,
            Kind::FromLayer(layer) => options.layer >= layer,
        }
    }
}

/// Whether a supersede with `filters` abandons a message sent with `options`: any filter that
/// selects it does, and no filter selects every message.
pub(crate) fn selected(filters: &[SupersedeFilter], options: MessageOptions) -> bool {
    filters.is_empty() || filters.iter().any(|filter| filter.selects(options))
}

/// The highest group that `filters` abandon every message below, which the sender keeps
/// abandoning the messages below of: the largest [`SupersedeFilter::before_group`] among them, or
/// 0, which is below no group, if there is none.
pub(crate) fn group_floor(filters: &[SupersedeFilter]) -> u64 {
    filters
        .iter()
        .filter_map(|filter| match filter.0 {
            Kind::BeforeGroup(group) => Some(group),
            Kind::FromLayer(_) => None,
        })
        .max()
        .unwrap_or(0)
}

/// The options that the next message taken from a stream is sent with, set by whoever feeds the
/// stream and read right after the stream yields.
///
/// A client call's request stream sets them as it yields each message, which the writer of the
/// call reads in the same task right after. A handler sets them with
/// [`RequestContext::set_message_options`](crate::server::RequestContext::set_message_options)
/// before its response stream yields, which the call's writer reads right after, in the task that
/// polls the stream.
#[derive(Debug, Default)]
pub(crate) struct CurrentOptions {
    /// Whether any options were ever set, so that a call that never tags a message reads nothing
    /// else.
    set: AtomicBool,
    options: Mutex<MessageOptions>,
}

impl CurrentOptions {
    pub(crate) fn store(&self, options: MessageOptions) {
        // Untagged messages of a call that never tagged one leave it as it is.
        if !self.set.load(Ordering::Relaxed) {
            if options == MessageOptions::default() {
                return;
            }
            self.set.store(true, Ordering::Relaxed);
        }
        *self.options.lock_unpoisoned() = options;
    }

    pub(crate) fn load(&self) -> MessageOptions {
        if self.set.load(Ordering::Relaxed) {
            *self.options.lock_unpoisoned()
        } else {
            MessageOptions::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(group: u64, layer: u8) -> MessageOptions {
        MessageOptions::new().with_group(group).with_layer(layer)
    }

    #[test]
    fn no_filter_selects_everything() {
        assert!(selected(&[], MessageOptions::default()));
        assert!(selected(&[], options(9, 255)));
    }

    #[test]
    fn before_group_selects_the_lower_groups_only() {
        let filters = [SupersedeFilter::before_group(2)];
        assert!(selected(&filters, options(0, 0)));
        assert!(selected(&filters, options(1, 200)));
        assert!(!selected(&filters, options(2, 0)));
        assert!(!selected(&filters, options(3, 0)));
        // Nothing is below group 0.
        assert!(!selected(
            &[SupersedeFilter::before_group(0)],
            options(0, 0)
        ));
    }

    #[test]
    fn from_layer_selects_the_layer_and_above_in_every_group() {
        let filters = [SupersedeFilter::from_layer(1)];
        assert!(!selected(&filters, options(0, 0)));
        assert!(!selected(&filters, options(7, 0)));
        assert!(selected(&filters, options(0, 1)));
        assert!(selected(&filters, options(7, 2)));
        assert!(selected(
            &[SupersedeFilter::from_layer(0)],
            MessageOptions::default()
        ));
    }

    #[test]
    fn several_filters_select_the_union() {
        let filters = [
            SupersedeFilter::before_group(2),
            SupersedeFilter::from_layer(1),
        ];
        assert!(selected(&filters, options(1, 0)));
        assert!(selected(&filters, options(5, 1)));
        assert!(!selected(&filters, options(2, 0)));
    }

    #[test]
    fn the_group_floor_is_the_highest_before_group_and_nothing_else_sets_it() {
        assert_eq!(group_floor(&[]), 0);
        assert_eq!(group_floor(&[SupersedeFilter::from_layer(1)]), 0);
        assert_eq!(group_floor(&[SupersedeFilter::before_group(3)]), 3);
        assert_eq!(
            group_floor(&[
                SupersedeFilter::before_group(3),
                SupersedeFilter::from_layer(0),
                SupersedeFilter::before_group(7),
                SupersedeFilter::before_group(5),
            ]),
            7
        );
    }

    #[test]
    fn an_urgency_is_kept_clamped_and_absent_by_default() {
        assert_eq!(MessageOptions::default().urgency(), None);
        assert_eq!(MessageOptions::new().urgency(), None);
        for (given, kept) in [(0, 0), (3, 3), (7, 7), (8, 7), (255, 7)] {
            assert_eq!(
                MessageOptions::new().with_urgency(given).urgency(),
                Some(kept)
            );
        }
        // It is no tag: no filter looks at it.
        let urgent = MessageOptions::new().with_urgency(0);
        assert!(selected(&[SupersedeFilter::before_group(1)], urgent));
        assert!(!selected(&[SupersedeFilter::before_group(0)], urgent));
        assert_ne!(urgent, MessageOptions::default());
    }

    #[test]
    fn the_current_options_are_the_default_until_a_message_is_tagged() {
        let current = CurrentOptions::default();
        current.store(MessageOptions::default());
        assert_eq!(current.load(), MessageOptions::default());
        current.store(options(3, 2));
        assert_eq!(current.load(), options(3, 2));
        // Once set, the latest wins, the default included.
        current.store(MessageOptions::default());
        assert_eq!(current.load(), MessageOptions::default());
    }
}
