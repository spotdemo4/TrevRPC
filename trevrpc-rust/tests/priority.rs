//! Call priority: the priority a client gives a call reaches the server's handler over native
//! QUIC and `QMux`, whose streams both take it, and the handler can change its response's. A
//! client changes the priority of a running streaming call with `set_priority`, which reaches the
//! handler too (for a server-streaming call, one made with priority updates).

use std::net::SocketAddr;
use std::time::Duration;

use futures_util::StreamExt as _;

use crate::greeter;
use crate::support::{self, TestResult};
use trevrpc::client::{Channel, ChannelConfig, QmuxTransport, StreamingRpcTransport};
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

    /// Replies with the client's priority, then waits for the client to change it and replies
    /// with the new one, or fails if it does not change in time.
    async fn lots_of_replies(
        &self,
        context: RequestContext,
        _request: greeter::HelloRequest,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        let first = context.request_priority();
        let replies = futures_util::stream::unfold(Some(context), move |context| async move {
            let context = context?;
            let changed = changed_priority(&context, first)
                .await
                .map(reply)
                .map_err(trevrpc::Error::from);
            Some((changed, None))
        });
        Ok(Box::pin(
            futures_util::stream::iter([Ok(reply(first))]).chain(replies),
        ))
    }

    /// Replies with the client's priority once the requests have ended.
    async fn lots_of_greetings(
        &self,
        context: RequestContext,
        mut requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<greeter::HelloReply, Status> {
        while let Some(request) = requests.next().await {
            request?;
        }
        Ok(reply(context.request_priority()))
    }

    /// Replies to each request with the client's priority as of that request, and once the
    /// requests have ended with the client's priority then.
    async fn bidi_hello(
        &self,
        context: RequestContext,
        requests: trevrpc::BoxStream<greeter::HelloRequest>,
    ) -> Result<trevrpc::BoxStream<greeter::HelloReply>, Status> {
        let end = context.clone();
        let replies = requests.map(move |request| {
            request?;
            Ok(reply(context.request_priority()))
        });
        let last = futures_util::stream::once(async move { Ok(reply(end.request_priority())) });
        Ok(Box::pin(replies.chain(last)))
    }
}

fn reply(priority: Option<Priority>) -> greeter::HelloReply {
    greeter::HelloReply {
        message: format!("{priority:?}"),
    }
}

/// Waits until the client's priority differs from `before`, and returns it, or fails the call if
/// it does not within 5 s. The client's update reaches the context through an atomic, and the
/// library offers nothing public that signals a change of it, which is all a test outside the
/// crate can use, so the wait polls it.
async fn changed_priority(
    context: &RequestContext,
    before: Option<Priority>,
) -> Result<Option<Priority>, Status> {
    let changed = async {
        loop {
            let now = context.request_priority();
            if now != before {
                return now;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(TEST_TIMEOUT, changed)
        .await
        .map_err(|_| Status::deadline_exceeded("the client's priority change never arrived"))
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

/// The priorities that a client's `set_priority` changes reach the handler with, on each kind of
/// streaming call, over `client`'s transport. Changes after the request side was closed, and
/// after the call ended, do nothing.
async fn priority_changes_reach_the_handler<T>(client: &greeter::GreeterClient<T>) -> TestResult
where
    T: StreamingRpcTransport + Clone,
{
    let start = Priority::new(6, true);
    let changed = Priority::new(1, false);
    let request = greeter::HelloRequest::default();

    // Server streaming: a call made with priority updates holds its request stream open for the
    // change, and ends with OK once the response ends.
    let mut replies = within!(
        TEST_TIMEOUT,
        client
            .lots_of_replies(&request)
            .priority(start)
            .priority_updates()
    )??;
    let first = within!(TEST_TIMEOUT, replies.next())?;
    ensure_eq!(
        first.transpose()?.map(|reply| reply.message),
        Some(format!("{:?}", Some(start)))
    );
    replies.set_priority(changed);
    let second = within!(TEST_TIMEOUT, replies.next())?;
    ensure_eq!(
        second.transpose()?.map(|reply| reply.message),
        Some(format!("{:?}", Some(changed)))
    );
    ensure!(within!(TEST_TIMEOUT, replies.next())?.is_none());
    ensure!(replies.terminal_status().is_some_and(Status::is_ok));
    replies.set_priority(Priority::new(7, true));

    // Client streaming: the change goes out before the end of the requests; one after the close
    // is ignored.
    let mut greetings = within!(TEST_TIMEOUT, client.lots_of_greetings().priority(start))??;
    within!(TEST_TIMEOUT, greetings.send(request.clone()))??;
    greetings.set_priority(changed);
    within!(TEST_TIMEOUT, greetings.send(request.clone()))??;
    greetings.close_send()?;
    greetings.set_priority(Priority::new(7, true));
    let reply = within!(TEST_TIMEOUT, greetings.close_and_recv())??;
    ensure_eq!(reply.message, format!("{:?}", Some(changed)));

    // Bidirectional: the change goes out between the messages, in order with them, and one after
    // the close is ignored.
    let mut bidi = within!(TEST_TIMEOUT, client.bidi_hello().priority(start))??;
    within!(TEST_TIMEOUT, bidi.send(request.clone()))??;
    let first = within!(TEST_TIMEOUT, bidi.recv())??;
    ensure_eq!(
        first.map(|reply| reply.message),
        Some(format!("{:?}", Some(start)))
    );
    bidi.set_priority(changed);
    within!(TEST_TIMEOUT, bidi.send(request.clone()))??;
    let second = within!(TEST_TIMEOUT, bidi.recv())??;
    ensure_eq!(
        second.map(|reply| reply.message),
        Some(format!("{:?}", Some(changed)))
    );
    bidi.close_send()?;
    bidi.set_priority(Priority::new(7, true));
    let last = within!(TEST_TIMEOUT, bidi.recv())??;
    ensure_eq!(
        last.map(|reply| reply.message),
        Some(format!("{:?}", Some(changed)))
    );
    ensure!(within!(TEST_TIMEOUT, bidi.recv())??.is_none());
    ensure!(bidi.terminal_status().is_some_and(Status::is_ok));
    Ok(())
}

#[tokio::test]
async fn priority_changes_reach_the_handler_over_quic_and_qmux() -> TestResult {
    let mut server = Server::new();
    greeter::register_greeter(&mut server, Greeter);
    let server = support::serve(server, support::self_signed()?).await?;

    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let config = ChannelConfig::new();
    endpoint.set_default_client_config(
        config.quic_config(support::client_tls(&server.cert, &[trevrpc::ALPN])?)?,
    );
    let channel = within!(
        TEST_TIMEOUT,
        Channel::connect_with_config(endpoint, server.udp, "localhost", config),
    )??;
    priority_changes_reach_the_handler(&greeter::GreeterClient::new(channel.clone())).await?;
    channel.close();

    let transport = within!(
        TEST_TIMEOUT,
        QmuxTransport::connect(
            server.tcp,
            "localhost",
            support::client_tls(&server.cert, &[trevrpc::QMUX_ALPN])?,
        ),
    )??;
    priority_changes_reach_the_handler(&greeter::GreeterClient::new(transport.clone())).await?;
    transport.close();
    server.stop(TEST_TIMEOUT).await
}
