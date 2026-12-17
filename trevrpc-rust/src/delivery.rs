//! How the messages of a streaming method are delivered: [`Delivery`] for one direction and
//! [`MethodDelivery`] for both.
//!
//! See "Delivery" in the protocol specification
//! (`Protocol-and-Wire-Format.md#delivery`). Generated code sets the delivery from the
//! `request_delivery` and `response_delivery` options of the schema.

use crate::RpcKind;

/// How the messages of one streaming direction travel.
///
/// Message streams and datagrams exist only on native QUIC and `WebTransport`; over every other
/// transport (`QMux`, HTTP/2, HTTP/3 request streams), and with a peer that does not implement
/// message streams, every message stays in order on the call's stream, whatever the delivery.
///
/// The variants are ordered by how little they promise: `Reliable < Droppable < Unreliable`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Delivery {
    /// Messages travel in order on the call's stream.
    #[default]
    Reliable,
    /// Each message travels on a unidirectional stream of its own, a message stream: reliable
    /// alone, but independent of the others, and the sender can abandon it once it has gone
    /// stale (see `supersede_requests` and `supersede_responses`, and their `_matching`
    /// variants, which abandon only the messages whose [`crate::MessageOptions`] a filter
    /// selects; [`crate::SupersedeFilter::before_group`] also drops the messages of the older
    /// groups sent afterwards). Messages can be dropped or reordered, but are never duplicated or
    /// corrupted.
    ///
    /// A direction is never stream-compressed (see [`crate::CompressStream`]): a
    /// stream-compression context needs ordered delivery. Its messages may still be compressed
    /// one by one. On a call that did not negotiate message streams, the messages travel in
    /// order on the call's stream.
    Droppable,
    /// Each message may travel in a datagram when it fits, and otherwise as with
    /// [`Delivery::Droppable`]: on a message stream, or on the call's stream where the call has
    /// none. Messages can be lost or reordered, but are never duplicated or corrupted.
    Unreliable,
}

impl Delivery {
    /// Returns whether messages travel in order on the call's stream, which stream compression
    /// needs.
    #[must_use]
    pub const fn is_reliable(self) -> bool {
        matches!(self, Self::Reliable)
    }

    /// Returns whether messages may travel in datagrams.
    #[must_use]
    pub const fn is_unreliable(self) -> bool {
        matches!(self, Self::Unreliable)
    }

    /// Returns the delivery of a `trevrpc.Delivery` enum value, or [`Delivery::Reliable`] for a
    /// value this runtime does not know.
    #[must_use]
    pub const fn from_proto(value: i32) -> Self {
        match value {
            1 => Self::Droppable,
            2 => Self::Unreliable,
            _ => Self::Reliable,
        }
    }
}

/// How the messages of a method's two streaming directions travel.
///
/// A direction that does not stream is always reliable: the delivery set for it is ignored; see
/// [`MethodDelivery::effective`]. A client sets this on its calls with
/// [`crate::client::CallOptions::with_delivery`] and a server on a route with
/// [`crate::server::RouteOptions::with_delivery`]; generated code does both from the
/// `trevrpc.method` option of the schema. A server always accepts request datagrams, so only its
/// `responses` delivery matters.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct MethodDelivery {
    /// The delivery of the messages the client streams.
    pub requests: Delivery,
    /// The delivery of the messages the server streams.
    pub responses: Delivery,
}

impl MethodDelivery {
    /// Both directions are reliable.
    pub const RELIABLE: Self = Self::new(Delivery::Reliable, Delivery::Reliable);
    /// Both directions are droppable.
    pub const DROPPABLE: Self = Self::new(Delivery::Droppable, Delivery::Droppable);
    /// Both directions are unreliable.
    pub const UNRELIABLE: Self = Self::new(Delivery::Unreliable, Delivery::Unreliable);
    /// The client's streamed requests are unreliable and the responses reliable.
    pub const UNRELIABLE_REQUESTS: Self = Self::new(Delivery::Unreliable, Delivery::Reliable);
    /// The server's streamed responses are unreliable and the requests reliable.
    pub const UNRELIABLE_RESPONSES: Self = Self::new(Delivery::Reliable, Delivery::Unreliable);

    /// Returns the delivery with these deliveries of the requests and the responses.
    #[must_use]
    pub const fn new(requests: Delivery, responses: Delivery) -> Self {
        Self {
            requests,
            responses,
        }
    }

    /// Returns whether either direction is unreliable.
    #[must_use]
    pub const fn any_unreliable(self) -> bool {
        self.requests.is_unreliable() || self.responses.is_unreliable()
    }

    /// Returns whether either direction is unreliable or droppable, so that a call needs a flow:
    /// the ID that ties its datagrams and message streams to it.
    #[must_use]
    pub const fn uses_flow(self) -> bool {
        !self.requests.is_reliable() || !self.responses.is_reliable()
    }

    /// Returns the least reliable delivery of each direction of `self` and `other`.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self {
            requests: less_reliable(self.requests, other.requests),
            responses: less_reliable(self.responses, other.responses),
        }
    }

    /// Makes the directions that do not stream messages for a call of `kind` reliable.
    #[must_use]
    pub const fn effective(self, kind: RpcKind) -> Self {
        Self {
            requests: if kind.streams_requests() {
                self.requests
            } else {
                Delivery::Reliable
            },
            responses: if kind.streams_responses() {
                self.responses
            } else {
                Delivery::Reliable
            },
        }
    }
}

/// Returns the less reliable of two deliveries.
const fn less_reliable(a: Delivery, b: Delivery) -> Delivery {
    match (a, b) {
        (Delivery::Unreliable, _) | (_, Delivery::Unreliable) => Delivery::Unreliable,
        (Delivery::Droppable, _) | (_, Delivery::Droppable) => Delivery::Droppable,
        (Delivery::Reliable, Delivery::Reliable) => Delivery::Reliable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_proto_values_are_reliable() {
        assert_eq!(Delivery::from_proto(0), Delivery::Reliable);
        assert_eq!(Delivery::from_proto(1), Delivery::Droppable);
        assert_eq!(Delivery::from_proto(2), Delivery::Unreliable);
        assert_eq!(Delivery::from_proto(3), Delivery::Reliable);
        assert_eq!(Delivery::from_proto(-1), Delivery::Reliable);
    }

    #[test]
    fn only_unreliable_directions_need_a_datagram_flow() {
        assert!(!MethodDelivery::RELIABLE.any_unreliable());
        assert!(!MethodDelivery::DROPPABLE.any_unreliable());
        assert!(MethodDelivery::UNRELIABLE_REQUESTS.any_unreliable());
        assert!(MethodDelivery::UNRELIABLE_RESPONSES.any_unreliable());
        assert!(MethodDelivery::UNRELIABLE.any_unreliable());
        assert!(MethodDelivery::new(Delivery::Droppable, Delivery::Unreliable).any_unreliable());
    }

    #[test]
    fn any_direction_that_is_not_reliable_needs_a_flow() {
        assert!(!MethodDelivery::RELIABLE.uses_flow());
        assert!(MethodDelivery::DROPPABLE.uses_flow());
        assert!(MethodDelivery::UNRELIABLE_REQUESTS.uses_flow());
        assert!(MethodDelivery::new(Delivery::Reliable, Delivery::Droppable).uses_flow());
    }

    #[test]
    fn only_reliable_directions_keep_stream_compression() {
        assert!(Delivery::Reliable.is_reliable());
        assert!(!Delivery::Droppable.is_reliable());
        assert!(!Delivery::Unreliable.is_reliable());
    }

    #[test]
    fn deliveries_only_count_for_directions_that_stream() {
        assert_eq!(
            MethodDelivery::UNRELIABLE.effective(RpcKind::ServerStreaming),
            MethodDelivery::UNRELIABLE_RESPONSES
        );
        assert_eq!(
            MethodDelivery::UNRELIABLE.effective(RpcKind::ClientStreaming),
            MethodDelivery::UNRELIABLE_REQUESTS
        );
        assert_eq!(
            MethodDelivery::DROPPABLE.effective(RpcKind::Unary),
            MethodDelivery::RELIABLE
        );
        assert_eq!(
            MethodDelivery::UNRELIABLE.effective(RpcKind::BidirectionalStreaming),
            MethodDelivery::UNRELIABLE
        );
    }

    #[test]
    fn union_keeps_the_least_reliable_delivery_of_each_direction() {
        assert_eq!(
            MethodDelivery::UNRELIABLE_REQUESTS.union(MethodDelivery::UNRELIABLE_RESPONSES),
            MethodDelivery::UNRELIABLE
        );
        assert_eq!(
            MethodDelivery::DROPPABLE.union(MethodDelivery::UNRELIABLE_REQUESTS),
            MethodDelivery::new(Delivery::Unreliable, Delivery::Droppable)
        );
        assert_eq!(
            MethodDelivery::UNRELIABLE.union(MethodDelivery::RELIABLE),
            MethodDelivery::UNRELIABLE
        );
    }
}
