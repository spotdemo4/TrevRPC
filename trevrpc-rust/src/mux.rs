//! Transport-neutral view of a connection that carries one RPC per bidirectional stream.
//!
//! Native QUIC and `QMux` connections both implement these traits, so the native `TrevRPC`
//! connection handler and stream adapters are written once.

use std::future::Future;
use std::net::SocketAddr;

use crate::connection_stats::StatsSource;
use crate::datagram::DatagramTransport;
use crate::framed::{FrameRead, FrameWrite};
use crate::message_flow::StreamLink;
use crate::request_pump::RequestTransportEvent;
use crate::{Error, Result, TransportKind};

/// Application error code for streams a client or server abandons.
pub const CANCELLED_STREAM_CODE: u32 = 1;

/// A multiplexed connection whose peer opens one bidirectional stream per RPC.
pub trait MuxConnection: Clone + Send + Sync + 'static {
    type SendStream: MuxSendStream;
    type RecvStream: MuxRecvStream;
    /// How the connection sends and receives datagrams, for connections that have them.
    type Datagrams: DatagramTransport;

    /// Accepts the next peer-initiated bidirectional stream, or `None` once the connection ends.
    fn accept_stream(
        &self,
    ) -> impl Future<Output = Option<(Self::SendStream, Self::RecvStream)>> + Send;

    /// Opens a bidirectional stream, waiting for the peer's stream limit.
    fn open_stream(
        &self,
    ) -> impl Future<Output = Result<(Self::SendStream, Self::RecvStream)>> + Send;

    /// Closes the connection with application code 0 and `reason`.
    fn close_connection(&self, reason: &'static [u8]);

    /// Resolves with the reason once the connection has ended.
    fn connection_lost(&self) -> impl Future<Output = Error> + Send;

    /// The client's address (see [`crate::server::RequestContext::remote_addr`]), or `None` when
    /// it is not known, as on the client side of a `QMux` connection.
    fn remote_addr(&self) -> Option<SocketAddr>;

    /// The transport the connection's calls travel over, which
    /// [`crate::server::RequestContext::transport`] reports.
    fn transport(&self) -> TransportKind;

    /// Where the connection's stats come from (see
    /// [`crate::server::RequestContext::connection_stats`]), or `None` when it has none.
    fn connection_stats(&self) -> Option<StatsSource>;

    /// The connection's datagrams, or `None` when the transport has none (`QMux` does not).
    ///
    /// Whether the peer accepts them is known only to the returned transport.
    fn datagrams(&self) -> Option<Self::Datagrams>;

    /// How the connection opens and accepts message streams, or `None` when the transport has
    /// none (`QMux` does not).
    fn message_streams(&self) -> Option<StreamLink> {
        None
    }
}

/// The sending half of a multiplexed stream.
pub trait MuxSendStream: FrameWrite + Send + 'static {
    /// Resolves `Ok` when the peer stops reading (`STOP_SENDING`), and with an error when the
    /// connection is lost first.
    fn peer_stopped(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Abandons the stream with `RESET_STREAM` and `code`.
    fn reset_stream(&mut self, code: u32);

    /// Ends the stream cleanly (FIN).
    fn finish_stream(&mut self) -> Result<()>;

    /// Sets the stream's priority, sent highest first, as a
    /// [`PriorityOrder`](crate::priority::PriorityOrder) maps call priorities. It applies to the
    /// data not yet sent.
    fn set_priority(&mut self, priority: i32);
}

/// The receiving half of a multiplexed stream.
pub trait MuxRecvStream: FrameRead + Send + 'static {
    /// Asks the peer to stop sending with `STOP_SENDING` and `code`.
    fn stop_stream(&mut self, code: u32);

    /// Resolves when the peer resets the stream, or never if it cannot tell.
    ///
    /// It must be cancel-safe and must leave unread data readable; see
    /// [`crate::request_pump::RequestPumpReader::backpressure_event`].
    fn peer_reset(&mut self) -> impl Future<Output = Option<RequestTransportEvent>> + Send;
}
