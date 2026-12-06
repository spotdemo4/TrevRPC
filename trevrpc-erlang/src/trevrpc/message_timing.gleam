//// When a response message arrived, for calls started with
//// `client.Options(message_timing: True)`. `client.recv_timed` returns it with
//// each message of such a call.

/// When a received response message arrived, and how many bytes it took on
/// the wire.
///
/// The times are in microseconds of the Erlang VM's monotonic clock, as
/// `erlang:monotonic_time(microsecond)` reads it, and only their differences,
/// and differences to other readings of that clock, mean anything. The
/// channel's process takes them as it routes the bytes the connection read,
/// one hop after the QUIC or QMux process that read them off the socket, so a
/// read that waited in that process's mailbox is stamped when the channel gets
/// to it.
///
/// A message that arrived as a datagram arrived at once, so its two times are
/// equal. A message on the call's stream is parsed when `recv_timed` asks for
/// it, but stamped when its bytes arrived: a caller that falls behind still
/// sees true arrival times. Messages on message streams (`Droppable`
/// responses, and `Unreliable` ones that do not fit a datagram) are timed by
/// the bytes of their own stream.
///
/// To estimate how fast the network delivers, divide `later_bytes` by the time
/// from `first_byte_at` to `last_byte_at`: the bytes of the first read may
/// have waited in a buffer, so they say nothing about how long they took to
/// arrive. A message that arrived in one read has no later bytes, and gives no
/// estimate.
pub type MessageTiming {
  MessageTiming(
    /// When the read that brought the first byte of the message's frame
    /// arrived.
    first_byte_at: Int,
    /// When the read that brought the last byte of the message's frame
    /// arrived.
    last_byte_at: Int,
    /// The size of the message's frame as it arrived, header included, and
    /// compressed if the message was. The prefix of a message stream and the
    /// flow ID of a datagram are not part of it.
    wire_size: Int,
    /// How many of the `wire_size` bytes arrived after the read that brought
    /// the first byte.
    later_bytes: Int,
  )
}
