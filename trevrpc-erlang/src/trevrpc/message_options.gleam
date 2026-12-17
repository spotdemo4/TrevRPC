//// The tags of the messages of a `schema.Droppable` or `schema.Unreliable`
//// direction, and the filters that `client.supersede_matching` and
//// `handler.supersede_matching` select them by. A tag stays with the sender
//// and is never sent, and only matters to a message that goes on a message
//// stream.

/// Tags one message, so that a supersede can abandon some of the unfinished
/// messages instead of all of them; see `SupersedeFilter`. Send a message
/// with them with `client.send_with` or `handler.send_with`; every other
/// message has group 0 and layer 0.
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
  )
}

/// The options of a message sent without any: group 0 and layer 0.
pub const default = MessageOptions(group: 0, layer: 0)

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
