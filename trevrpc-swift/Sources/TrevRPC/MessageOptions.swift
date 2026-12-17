// The tags of the messages a call sends on message streams, and the filters a supersede selects
// them by. See Message Streams in the protocol specification.

/// Tags one request message of a droppable or unreliable direction, so that a supersede can abandon
/// some of the unfinished messages instead of all of them; see ``SupersedeFilter``. The tag stays
/// with the sender and is never sent. The default value, which every message has unless it is sent
/// with others, is group 0 and layer 0.
///
/// Send a message with options with `send(_:options:)` on a client-streaming or bidirectional call.
public struct MessageOptions: Sendable, Hashable {
    /// Says which independently usable run of messages the message belongs to, such as a group of
    /// pictures, which begins with a keyframe that nothing before it is needed to decode. Groups are
    /// meant to increase: ``SupersedeFilter/beforeGroup(_:)`` abandons the messages of the groups
    /// below one.
    public var group: UInt64
    /// Says how much the other messages depend on the message: 0 for the base, which the others
    /// need, and higher for messages fewer others need, such as the frames of a temporal layer that
    /// no other frame refers to. ``SupersedeFilter/fromLayer(_:)`` abandons the messages of a layer
    /// and above.
    public var layer: UInt8

    public init(group: UInt64 = 0, layer: UInt8 = 0) {
        self.group = group
        self.layer = layer
    }
}

/// Selects which unfinished request messages a supersede abandons, by their ``MessageOptions``. A
/// supersede given several abandons the messages that any of them selects, and one given none
/// abandons every unfinished message, whatever its tag.
public enum SupersedeFilter: Sendable, Hashable {
    /// Selects the messages whose group is below the given one. Superseding with it right before the
    /// first message of a new group, such as a keyframe, abandons what is left of the older groups
    /// without touching the messages of that group, or of later groups, that are still being written.
    case beforeGroup(UInt64)
    /// Selects the messages whose layer is the given one or higher, in every group. Superseding with
    /// it sheds the messages that fewer others depend on and keeps the lower layers, such as the base
    /// layer of a video, decodable. `.fromLayer(0)` selects every message.
    case fromLayer(UInt8)

    /// Whether a supersede with `filters` abandons a message sent with `options`: any filter that
    /// selects it does, and no filter selects every message.
    static func select(_ filters: [SupersedeFilter], _ options: MessageOptions) -> Bool {
        if filters.isEmpty { return true }
        return filters.contains { filter in
            switch filter {
            case .beforeGroup(let group): options.group < group
            case .fromLayer(let layer): options.layer >= layer
            }
        }
    }
}
