//// The options of the messages of a `schema.Droppable` or `schema.Unreliable`
//// direction, and the filters that `client.supersede_matching` and
//// `handler.supersede_matching` select them by. The options stay with the
//// sender and are never sent, and only matter to a message that goes on a
//// message stream.

import gleam/option.{type Option, None}

/// The options of one message: a tag, its group and layer, so that a
/// supersede can abandon some of the unfinished messages instead of all of
/// them (see `SupersedeFilter`), and an urgency of its own. Send a message
/// with them with `client.send_with` or `handler.send_with`; every other
/// message has group 0 and layer 0, and the call's priority.
pub type MessageOptions {
  MessageOptions(
    /// Which independently usable run of messages the message belongs to,
    /// such as a group of pictures, which begins with a keyframe that nothing
    /// before it is needed to decode: an unsigned 64-bit integer. Groups are
    /// meant to increase: `BeforeGroup` abandons the messages of the groups
    /// below one.
    group: Int,
    /// How much the other messages depend on the message, from 0 to 255: 0
    /// for the base, which the others need, and higher for messages fewer
    /// others need, such as the frames of a temporal layer that no other
    /// frame refers to. `FromLayer` abandons the messages of a layer and
    /// above.
    layer: Int,
    /// An urgency of its own for the message's stream, from 0, the most
    /// urgent, to 7 (larger values count as 7, as in a call's `Priority`),
    /// instead of the call's, such as a keyframe or an audio frame that
    /// should go ahead of the video frames the call queued before it. The
    /// stream keeps the call's incremental flag (incremental for a call
    /// without a priority), and keeps this urgency when the call's priority
    /// changes: only the messages without one follow the call. `None` takes
    /// the call's priority. A negative urgency is out of range, which
    /// `client.send_with` and `handler.send_with` reject. It matters only to
    /// a message that goes on a message stream, over a transport that
    /// schedules streams by priority.
    urgency: Option(Int),
  )
}

/// The options of a message sent without any: group 0, layer 0, and the
/// call's priority.
pub const default = MessageOptions(group: 0, layer: 0, urgency: None)

/// Selects which unfinished messages a supersede abandons, by their
/// `MessageOptions`. A supersede given several filters abandons the messages
/// that any of them selects, and one given none abandons every unfinished
/// message, whatever its tag.
pub type SupersedeFilter {
  /// Selects the messages whose group is below the given one. Superseding
  /// with it right before the first message of a new group, such as a
  /// keyframe, abandons what is left of the older groups without touching
  /// the messages of that group, or of later groups, that are still being
  /// written.
  ///
  /// Unlike the other filters, it lasts: the sender also drops every message
  /// of a group below the given one that it takes for a message stream
  /// afterwards, so the messages of older groups that the runtime had not
  /// handed to it yet when the call superseded, or that the application
  /// sends later, do not go out after it either. The send of a dropped
  /// message succeeds, as one that went out. A call that supersedes by group
  /// should therefore tag every message: an untagged one is group 0, which
  /// any `BeforeGroup` above 0 drops.
  BeforeGroup(Int)
  /// Selects the messages whose layer is the given one or higher, in every
  /// group. Superseding with it sheds the messages that fewer others depend
  /// on and keeps the lower layers, such as the base layer of a video,
  /// decodable. `FromLayer(0)` selects every message.
  FromLayer(Int)
}
