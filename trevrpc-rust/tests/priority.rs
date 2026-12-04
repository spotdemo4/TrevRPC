//! Call priority: the priority a client gives a call reaches the server's handler over native
//! QUIC and `QMux`, whose streams both take it, and the handler can change its response's.

use std::net::SocketAddr;
use std::time::Duration;

use crate::greeter;
use crate::support::{self, TestResult};
use trevrpc::client::{Channel, ChannelConfig, QmuxTransport};
use trevrpc::server::{RequestContext, Server};
use trevrpc::{Priority, Status};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Replies with the priority the request carries, after lowering its response's.
struct Greeter;

#[trevrpc::async_trait]
impl greeter::Greeter for Greeter {
    async fn say_hello(
        &self,
        context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<greeter::HelloReply, Status> {
        context.set_priority(Priority::new(7, false));
        Ok(greeter::HelloReply {
            message: format!("{:?}", context.request_priority()),
        })
    }

    async fn lots_of_replies(
        &self,
        _context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn lots_of_greetings(
        &self,
        _context: RequestContext,
        _requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn bidi_hello(
        &self,
        _context: RequestContext,
        _requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

/// What the handler reports for a call: the priority its request carries.
async fn reported<T>(
    client: &greeter::GreeterClient<T>,
    priority: Option<Priority>,
) -> TestResult<String>
where
    T: trevrpc::client::StreamingRpcTransport + Clone,
{
    let request = greeter::HelloRequest::default();
    let call = client.say_hello(&request);
    let reply = match priority {
        Some(priority) => call.priority(priority).await?,
        None => call.await?,
    };
    Ok(reply.message)
}

#[tokio::test]
async fn the_call_priority_reaches_the_handler_over_quic_and_qmux() -> TestResult {
    let mut server = Server::new();
    greeter::register_greeter(&mut server, Greeter);
    let server = support::serve(server, support::self_signed()?).await?;
    let priority = Priority::new(6, true);
    let expected = format!("{:?}", Some(priority));

    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let config = ChannelConfig::new();
    endpoint.set_default_client_config(
        config.quic_config(support::client_tls(&server.cert, &[trevrpc::ALPN])?)?,
    );
    let channel = within!(
        TEST_TIMEOUT,
        Channel::connect_with_config(endpoint, server.udp, "localhost", config),
    )??;
    let quic = greeter::GreeterClient::new(channel.clone());
    ensure_eq!(reported(&quic, Some(priority)).await?, expected);
    ensure_eq!(reported(&quic, None).await?, "None");
    channel.close();

    let transport = within!(
        TEST_TIMEOUT,
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        ),
    )??;
    let qmux = greeter::GreeterClient::new(transport.clone());
    ensure_eq!(reported(&qmux, Some(priority)).await?, expected);
    // A non-incremental call takes its own transport priority, which must not upset the next.
    ensure_eq!(
        reported(&qmux, Some(Priority::new(0, false))).await?,
        format!("{:?}", Some(Priority::new(0, false)))
    );
    transport.close();
    server.stop(TEST_TIMEOUT).await
}
