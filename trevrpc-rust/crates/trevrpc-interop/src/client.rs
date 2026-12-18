//! The `client` subcommand: runs every scenario in `interop/README.md` over native QUIC, `QMux`
//! over TLS, or QUIC with the TCP fallback.

use std::collections::HashSet;
use std::future::Future;
use std::io::Write as _;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{BoxFuture, try_join};
use trevrpc::client::{CallOptions, Channel, TransportKind};
use trevrpc::{Code, Error, MessageOptions, Metadata, Priority, SupersedeFilter};

use crate::proto::editions::EditionsEchoClient;
use crate::proto::validate::{FieldPathElement, Violations};
use crate::proto::{
    CompressedEchoClient, DroppableEchoClient, EarlyDataEchoClient, EchoClient, EchoRequest,
    EchoResponse, PlainMessage, RefusingEchoClient, UnreliableEchoClient, ValidatedEchoClient,
    ValidatedRequest,
};
use crate::{BoxError, Flags, connect, early_data, editions};

const DEADLINE: Duration = Duration::from_secs(10);
/// Backstop for a scenario that hangs despite the per-call deadline.
const SCENARIO_BACKSTOP: Duration = Duration::from_secs(15);

pub(crate) type Scenario = Result<(), String>;
type Echo = EchoClient<Channel>;
type UnreliableEcho = UnreliableEchoClient<Channel>;
type DroppableEcho = DroppableEchoClient<Channel>;
type CompressedEcho = CompressedEchoClient<Channel>;
type RefusingEcho = RefusingEchoClient<Channel>;
type ValidatedEcho = ValidatedEchoClient<Channel>;

/// Every scenario, in the order they run.
const SCENARIOS: [&str; 26] = [
    "unary",
    "unary-metadata",
    "unary-error",
    "unary-retry-delay",
    "unary-large",
    "client-stream",
    "server-stream",
    "server-stream-error",
    "bidi",
    "bidi-error",
    "unary-headers",
    "server-stream-headers",
    "unreliable",
    "droppable",
    "droppable-tagged",
    "compressed",
    "compressed-stream",
    "refused-stream",
    "compressed-plain",
    "connection-metadata",
    "validation",
    "transport",
    "priority",
    "priority-update",
    "editions",
    "early-data",
];

/// The scenarios `--scenarios` selects.
pub type Selection = HashSet<&'static str>;

/// Parses `--scenarios`, a comma-separated list of scenarios to run; the others are reported
/// as skipped. Without it every scenario runs (`None`).
///
/// # Errors
///
/// Returns an error for a name that is not a scenario.
pub fn selection(flags: &Flags) -> Result<Option<Selection>, BoxError> {
    let Some(list) = flags.get("scenarios") else {
        return Ok(None);
    };
    let mut selected = Selection::new();
    for name in list
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        let known = SCENARIOS
            .iter()
            .find(|scenario| **scenario == name)
            .ok_or_else(|| format!("unknown scenario {name:?} in --scenarios"))?;
        selected.insert(known);
    }
    Ok(Some(selected))
}

/// Runs the selected scenarios, or every scenario without a selection, and returns whether all
/// of those passed.
pub async fn run(flags: &Flags, selected: Option<&Selection>) -> Result<bool, BoxError> {
    let (channel, endpoint) = connect::channel(flags).await?;
    if let Some(expected) = flags.get("expect-transport") {
        let actual = channel.transport().map_or("none", TransportKind::as_str);
        if actual != expected {
            channel.close();
            return Err(format!("connected over {actual}, want {expected}").into());
        }
    }
    let client = EchoClient::new(channel.clone());
    let unreliable = UnreliableEchoClient::new(channel.clone());
    let droppable = DroppableEchoClient::new(channel.clone());
    let compressed = CompressedEchoClient::new(channel.clone());
    let refusing = RefusingEchoClient::new(channel.clone());

    let mut passed = true;
    let clients = Clients {
        echo: &client,
        unreliable: &unreliable,
        droppable: &droppable,
        compressed: &compressed,
        refusing: &refusing,
    };
    for (name, scenario) in scenarios(&clients, &channel) {
        passed &= report(name, scenario, selected).await;
    }
    passed &= report("connection-metadata", connection_metadata(flags), selected).await;
    let validated = ValidatedEchoClient::new(channel.clone());
    passed &= report("validation", validation(&validated), selected).await;
    passed &= report("transport", transport(&client, &channel), selected).await;
    passed &= report("priority", priority(&client), selected).await;
    passed &= report("priority-update", priority_update(&client), selected).await;
    let editions = EditionsEchoClient::new(channel.clone());
    passed &= report("editions", editions::scenario(&editions), selected).await;
    let early = EarlyDataEchoClient::new(channel.clone());
    passed &= report("early-data", early_data::scenario(flags, &early), selected).await;

    channel.close();
    endpoint.wait_idle().await;
    Ok(passed)
}

/// Runs a scenario and prints how it went, or prints that it was skipped when the selection
/// leaves it out.
async fn report(
    name: &str,
    scenario: impl Future<Output = Scenario>,
    selected: Option<&Selection>,
) -> bool {
    if selected.is_some_and(|selected| !selected.contains(name)) {
        let mut stdout = std::io::stdout().lock();
        let _ = writeln!(stdout, "skip {name}: not in --scenarios");
        let _ = stdout.flush();
        return true;
    }
    let outcome = tokio::time::timeout(SCENARIO_BACKSTOP, scenario)
        .await
        .unwrap_or_else(|_| Err("timed out".to_owned()));
    let mut stdout = std::io::stdout().lock();
    let passed = outcome.is_ok();
    let _ = match outcome {
        Ok(()) => writeln!(stdout, "ok {name}"),
        Err(reason) => writeln!(stdout, "fail {name}: {reason}"),
    };
    let _ = stdout.flush();
    passed
}

type Named<'a> = (&'static str, BoxFuture<'a, Scenario>);

/// The clients of the services the scenarios call, all on one channel.
struct Clients<'a> {
    echo: &'a Echo,
    unreliable: &'a UnreliableEcho,
    droppable: &'a DroppableEcho,
    compressed: &'a CompressedEcho,
    refusing: &'a RefusingEcho,
}

fn scenarios<'a>(clients: &Clients<'a>, channel: &'a Channel) -> Vec<Named<'a>> {
    let Clients {
        echo: client,
        unreliable: unreliable_client,
        droppable: droppable_client,
        compressed: compressed_client,
        refusing: refusing_client,
    } = *clients;
    vec![
        ("unary", Box::pin(unary(client))),
        ("unary-metadata", Box::pin(unary_metadata(client))),
        ("unary-error", Box::pin(unary_error(client))),
        ("unary-retry-delay", Box::pin(unary_retry_delay(client))),
        ("unary-large", Box::pin(unary_large(client))),
        ("client-stream", Box::pin(client_stream(client))),
        ("server-stream", Box::pin(server_stream(client))),
        ("server-stream-error", Box::pin(server_stream_error(client))),
        ("bidi", Box::pin(bidi(client))),
        ("bidi-error", Box::pin(bidi_error(client))),
        ("unary-headers", Box::pin(unary_headers(client))),
        (
            "server-stream-headers",
            Box::pin(server_stream_headers(client)),
        ),
        (
            "unreliable",
            Box::pin(unreliable(unreliable_client, channel)),
        ),
        (
            "droppable",
            Box::pin(droppable(droppable_client, channel, false)),
        ),
        (
            "droppable-tagged",
            Box::pin(droppable(droppable_client, channel, true)),
        ),
        ("compressed", Box::pin(compressed(client))),
        (
            "compressed-stream",
            Box::pin(compressed_stream(compressed_client)),
        ),
        (
            "refused-stream",
            Box::pin(refused_stream(compressed_client, refusing_client)),
        ),
        (
            "compressed-plain",
            Box::pin(compressed_plain(compressed_client)),
        ),
    ]
}

/// The `connection-metadata` scenario, on a channel of its own.
async fn connection_metadata(flags: &Flags) -> Scenario {
    let suffix =
        |value: &str| Metadata::from([("interop-suffix".to_owned(), value.as_bytes().to_vec())]);
    let (channel, endpoint) =
        connect::channel_with(flags, |config| config.with_connection_metadata(suffix("!")))
            .await
            .map_err(|error| format!("connect: {error}"))?;
    let client = EchoClient::new(channel.clone());
    let outcome = async {
        let call = |text: &str, want: &str, call_suffix: Option<&str>| {
            let mut options = options();
            if let Some(value) = call_suffix {
                options = options.with_metadata("interop-suffix", value.as_bytes().to_vec());
            }
            let client = &client;
            let (text, want) = (text.to_owned(), want.to_owned());
            async move {
                let response = client
                    .unary(&message(&text))
                    .options(|_| options)
                    .await
                    .map_err(|error| format!("{text}: {}", rpc(error)))?;
                expect_response(&response, &want, 0)
            }
        };
        for text in ["a", "b", "c"] {
            call(text, &format!("{text}!"), None).await?;
        }
        call("d", "d?", Some("?")).await?;
        channel
            .set_connection_metadata(suffix("#"))
            .map_err(|error| error.to_string())?;
        call("e", "e#", None).await
    }
    .await;
    channel.close();
    endpoint.wait_idle().await;
    outcome
}

/// The text of `compressed-plain`: the 315-byte `plain.records` golden message, twice over.
fn plain_text() -> String {
    let hex = include_str!("../../../../testdata/zstd-golden-vectors.txt")
        .lines()
        .find_map(|line| line.strip_prefix("plain.records.message = "))
        .unwrap_or_default();
    let bytes: Vec<u8> = hex
        .as_bytes()
        .chunks(2)
        .filter_map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect();
    String::from_utf8_lossy(&bytes).repeat(2)
}

/// Echoes a message that compresses on its own twice on `CompressedEcho.Plain`, which allows
/// compression without a dictionary: the first call's answer lets the second one's request travel
/// compressed.
async fn compressed_plain(client: &CompressedEcho) -> Scenario {
    let text = plain_text();
    let mut received = Vec::new();
    for _ in 0..2 {
        let response = client
            .plain(&PlainMessage { text: text.clone() })
            .options(|_| options())
            .with_response()
            .await
            .map_err(rpc)?;
        if response.message().text != text {
            return Err("the echoed text differs".to_owned());
        }
        received.push(counter(
            response.metadata(),
            "interop-plain-compressed-received",
        )?);
    }
    match received.as_slice() {
        [_, 1] => Ok(()),
        _ => Err(format!(
            "plain-compressed requests per call {received:?}, want the second to be 1"
        )),
    }
}

/// How many messages the `compressed-stream` scenario echoes.
const COMPRESSED_STREAM_MESSAGES: u32 = 8;
/// Clients compress optimistically from the third message, so the server receives that many
/// stream-compressed.
const OPTIMISTIC_STREAM_COMPRESSED: usize = 6;

/// Echoes messages that compress against each other on a `CompressedEcho` stream, one at a time,
/// then uploads them in one burst on a client-streaming call. Calls are optimistic, so both
/// compress from the third message without waiting for the server's answer. The stream also asks
/// for response headers, which a stream-compressed method's handler sends like any other.
async fn compressed_stream(client: &CompressedEcho) -> Scenario {
    let trailers = compressed_bidi(client, true).await?;
    expect_stream_compressed(&trailers, OPTIMISTIC_STREAM_COMPRESSED)?;
    expect_field_compressed(&trailers)?;
    if trailers.get("interop-trailer").map(Vec::as_slice) != Some(&b"h"[..]) {
        return Err(format!(
            "expected trailing metadata interop-trailer: h, got {trailers:?}"
        ));
    }
    let trailers = compressed_upload(client).await?;
    expect_stream_compressed(&trailers, OPTIMISTIC_STREAM_COMPRESSED)
}

/// Uploads to `RefusingEcho`, whose server refuses the optimistic call, so the client replays
/// it; then echoes on `CompressedEcho`, not optimistic after the refusal, whose answer makes the
/// client optimistic again for the upload that follows.
async fn refused_stream(compressed: &CompressedEcho, refusing: &RefusingEcho) -> Scenario {
    let response = refusing
        .client_stream()
        .options(|_| options())
        .send_all(futures_util::stream::iter(
            (0..COMPRESSED_STREAM_MESSAGES).map(|index| Ok(message(&compressed_message(index)))),
        ))
        .await
        .map_err(rpc)?;
    expect_response(
        &response,
        &all_compressed_messages(),
        COMPRESSED_STREAM_MESSAGES,
    )?;
    let trailers = compressed_bidi(compressed, false).await?;
    expect_stream_compressed(&trailers, 1)?;
    let trailers = compressed_upload(compressed).await?;
    expect_stream_compressed(&trailers, OPTIMISTIC_STREAM_COMPRESSED)
}

/// The `compressed-stream` messages, concatenated.
fn all_compressed_messages() -> String {
    (0..COMPRESSED_STREAM_MESSAGES)
        .map(compressed_message)
        .collect()
}

/// `CompressedEcho.Bidi` with the `compressed-stream` messages, awaiting each echo: returns the
/// trailing metadata. With `headers`, the call asks for response headers and checks them before
/// the first echo.
async fn compressed_bidi(client: &CompressedEcho, headers: bool) -> Result<Metadata, String> {
    let (sender, mut responses) = client
        .bidi()
        .options(|_| if headers { header_options() } else { options() })
        .await
        .map_err(rpc)?
        .split();
    for index in 0..COMPRESSED_STREAM_MESSAGES {
        sender
            .send(message(&compressed_message(index)))
            .await
            .map_err(rpc)?;
        if headers && index == 0 {
            let headers = responses.headers().await.map_err(rpc)?;
            expect_metadata(headers, "interop-header", "headers")?;
        }
        let response = responses
            .next()
            .await
            .ok_or("stream ended before the echo")?
            .map_err(rpc)?;
        expect_response(&response, &compressed_message(index), index)?;
    }
    sender.finish().map_err(rpc)?;
    if let Some(response) = responses.next().await {
        response.map_err(rpc)?;
        return Err("unexpected response after the echoes".to_owned());
    }
    responses
        .terminal_metadata()
        .cloned()
        .ok_or_else(|| "the stream ended without a terminal status".to_owned())
}

/// `CompressedEcho.ClientStream` with the `compressed-stream` messages, sent without waiting:
/// returns the trailing metadata.
async fn compressed_upload(client: &CompressedEcho) -> Result<Metadata, String> {
    let upload = client
        .client_stream()
        .options(|_| options())
        .await
        .map_err(rpc)?;
    for index in 0..COMPRESSED_STREAM_MESSAGES {
        upload
            .send(message(&compressed_message(index)))
            .await
            .map_err(rpc)?;
    }
    let response = upload.close_and_recv_with_response().await.map_err(rpc)?;
    expect_response(
        response.message(),
        &all_compressed_messages(),
        COMPRESSED_STREAM_MESSAGES,
    )?;
    Ok(response.metadata().clone())
}

/// Checks that the trailing metadata reports at least `least` requests that arrived
/// stream-compressed.
fn expect_stream_compressed(trailers: &Metadata, least: usize) -> Scenario {
    let received = counter(trailers, "interop-stream-compressed-received")?;
    if received < least {
        return Err(format!(
            "{received} requests arrived stream-compressed, want at least {least}"
        ));
    }
    Ok(())
}

/// How many of the bidirectional `compressed-stream` messages a server that implements field
/// compression receives field-compressed: every one after the first, which goes before the
/// server's answer.
const FIELD_COMPRESSED: usize = 7;

/// Checks that a server that reports field-compressed requests, as one that implements field
/// compression does, received the messages after its answer so: more than zstd alone, which
/// starts from the third message, could have compressed. Servers without it report nothing.
fn expect_field_compressed(trailers: &Metadata) -> Scenario {
    if trailers.get("interop-field-compressed-received").is_none() {
        return Ok(());
    }
    let received = counter(trailers, "interop-field-compressed-received")?;
    if received < FIELD_COMPRESSED {
        return Err(format!(
            "{received} requests arrived field-compressed, want at least {FIELD_COMPRESSED}"
        ));
    }
    Ok(())
}

/// The `index`-th message of the `compressed` scenario: like the documents the interop dictionary
/// was trained on, so it compresses.
fn compressed_message(index: u32) -> String {
    format!(
        r#"{{"service":"search","region":"us-east-1","status":404,"latency_ms":{}}}"#,
        index.saturating_add(100)
    )
}

/// Echoes messages that compress, in unary calls and on a bidirectional stream. With a
/// dictionary on both sides they travel as `ZSTD_MESSAGE` frames; without, as MESSAGE frames.
async fn compressed(client: &Echo) -> Scenario {
    for index in 0..2 {
        let response = client
            .unary(&message(&compressed_message(index)))
            .options(|_| options())
            .await
            .map_err(rpc)?;
        expect_response(&response, &compressed_message(index), 0)?;
    }
    let mut call = client.bidi().options(|_| options()).await.map_err(rpc)?;
    for index in 0..3 {
        call.send(message(&compressed_message(index)))
            .await
            .map_err(rpc)?;
    }
    call.close_send().map_err(rpc)?;
    for index in 0..3 {
        let response = call
            .recv()
            .await
            .map_err(rpc)?
            .ok_or("stream ended before the echo")?;
        expect_response(&response, &compressed_message(index), index)?;
    }
    match call.recv().await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err("unexpected response after the echoes".to_owned()),
        Err(error) => Err(rpc(error)),
    }
}

pub(crate) fn options() -> CallOptions {
    CallOptions::new().with_timeout(DEADLINE)
}

fn message(message: &str) -> EchoRequest {
    EchoRequest {
        message: message.to_owned(),
        ..EchoRequest::default()
    }
}

fn failing(code: Code, message: &str) -> EchoRequest {
    EchoRequest {
        fail_code: code.as_u32(),
        fail_message: message.to_owned(),
        ..EchoRequest::default()
    }
}

pub(crate) fn rpc(error: Error) -> String {
    let status = error.into_status();
    format!("rpc failed: {:?} {:?}", status.code(), status.message())
}

pub(crate) fn expect_response(actual: &EchoResponse, message: &str, index: u32) -> Scenario {
    if actual.message == message && actual.index == index {
        Ok(())
    } else {
        Err(format!(
            "expected ({message:?}, {index}), got ({:?}, {})",
            short(&actual.message),
            actual.index
        ))
    }
}

/// The `validation` scenario: `ValidatedEcho` calls that keep and break its standard and CEL
/// rules.
async fn validation(client: &ValidatedEcho) -> Scenario {
    let validated = |message: &str| ValidatedRequest {
        message: message.to_owned(),
    };
    let response = client
        .unary(&validated("hello"))
        .options(|_| options())
        .await
        .map_err(rpc)?;
    expect_response(&response, "hello", 0)?;
    let empty = client.unary(&validated("")).options(|_| options()).await;
    expect_violation("empty message", empty, "string.min_len", "message")?;
    let forbidden = client
        .unary(&validated("forbidden"))
        .options(|_| options())
        .await;
    expect_violation("forbidden message", forbidden, "message.not_forbidden", "")?;
    let call = client
        .client_stream()
        .options(|_| options())
        .await
        .map_err(rpc)?;
    // The server may fail the call before the second message is sent; the response reports it
    // either way.
    if call.send(validated("a")).await.is_ok() {
        let _ = call.send(validated("")).await;
    }
    let streamed = call.close_and_recv().await;
    expect_violation(
        "streamed empty message",
        streamed,
        "string.min_len",
        "message",
    )
}

/// The `transport` scenario: the server reports the transport it served the call over, in the
/// trailing metadata of a unary call that asks for it, and it is the one the channel connected
/// over.
async fn transport(client: &Echo, channel: &Channel) -> Scenario {
    let expected = channel
        .transport()
        .ok_or("the channel is not connected")?
        .as_str();
    let response = client
        .unary(&message("t"))
        .options(|_| options().with_metadata("interop-transport", b"1".to_vec()))
        .with_response()
        .await
        .map_err(rpc)?;
    expect_response(response.message(), "t", 0)?;
    let reported = response.metadata().get("interop-transport");
    if reported.map(Vec::as_slice) == Some(expected.as_bytes()) {
        Ok(())
    } else {
        Err(format!(
            "expected trailing metadata interop-transport: {expected}, got {:?}",
            response.metadata()
        ))
    }
}

/// The priority scenario: the server reads back the priority each call carries, and none for a
/// call without one.
async fn priority(client: &Echo) -> Scenario {
    let calls = [
        (Some(Priority::new(6, true)), "u=6, i"),
        (Some(Priority::new(1, false)), "u=1"),
        (None, "none"),
    ];
    for (priority, expected) in calls {
        let response = client
            .unary(&message("p"))
            .options(|_| {
                let options = options().with_metadata("interop-priority", b"1".to_vec());
                match priority {
                    Some(priority) => options.with_priority(priority),
                    None => options,
                }
            })
            .with_response()
            .await
            .map_err(rpc)?;
        expect_response(response.message(), "p", 0)?;
        let reported = response.metadata().get("interop-priority");
        if reported.map(Vec::as_slice) != Some(expected.as_bytes()) {
            return Err(format!(
                "expected trailing metadata interop-priority: {expected}, got {:?}",
                response.metadata()
            ));
        }
    }
    Ok(())
}

/// The `priority-update` scenario: the server reads back the priority changes a server-streaming
/// call, made with priority updates, and a bidirectional call send while they run.
async fn priority_update(client: &Echo) -> Scenario {
    let initial = Priority::new(6, true);
    let changed = Priority::new(1, false);
    let call_options = || {
        options()
            .with_priority(initial)
            .with_metadata("interop-priority-update", b"u=1".to_vec())
    };

    let mut responses = client
        .server_stream(&message("p"))
        .options(|_| call_options())
        .priority_updates()
        .await
        .map_err(|error| format!("server stream: {}", rpc(error)))?;
    for (index, expected) in [(0, "u=6, i"), (1, "u=1")] {
        if index == 1 {
            responses.set_priority(changed);
        }
        let response = responses
            .next()
            .await
            .ok_or_else(|| format!("server stream: ended before response {index}"))?
            .map_err(|error| format!("server stream: {}", rpc(error)))?;
        expect_response(&response, expected, index)
            .map_err(|error| format!("server stream: response {index}: {error}"))?;
    }
    match responses.next().await {
        None => {}
        Some(Ok(response)) => {
            return Err(format!(
                "server stream: unexpected third response ({:?}, {})",
                short(&response.message),
                response.index
            ));
        }
        Some(Err(error)) => return Err(format!("server stream: {}", rpc(error))),
    }

    let mut call = client
        .bidi()
        .options(|_| call_options())
        .await
        .map_err(|error| format!("bidi: {}", rpc(error)))?;
    for (index, (part, expected)) in [("a", "u=6, i"), ("b", "u=1")].into_iter().enumerate() {
        if index == 1 {
            call.set_priority(changed);
        }
        call.send(message(part))
            .await
            .map_err(|error| format!("bidi: send {part:?}: {}", rpc(error)))?;
        let response = call
            .recv()
            .await
            .map_err(|error| format!("bidi: {}", rpc(error)))?
            .ok_or_else(|| format!("bidi: ended before the answer to {part:?}"))?;
        let index = u32::try_from(index).map_err(|error| error.to_string())?;
        expect_response(&response, expected, index)
            .map_err(|error| format!("bidi: answer to {part:?}: {error}"))?;
    }
    call.close_send()
        .map_err(|error| format!("bidi: {}", rpc(error)))?;
    match call.recv().await {
        Ok(None) => Ok(()),
        Ok(Some(response)) => Err(format!(
            "bidi: unexpected response after closing the send side ({:?}, {})",
            short(&response.message),
            response.index
        )),
        Err(error) => Err(format!("bidi: {}", rpc(error))),
    }
}

/// Checks that `outcome` failed with `InvalidArgument` and a `buf.validate.Violations` detail
/// holding one violation of `rule`, on the field named `field`, or on the message itself when
/// `field` is empty.
pub(crate) fn expect_violation(
    what: &str,
    outcome: Result<EchoResponse, Error>,
    rule: &str,
    field: &str,
) -> Scenario {
    let status = match outcome {
        Ok(_) => return Err(format!("{what}: got success, want InvalidArgument")),
        Err(error) => error.into_status(),
    };
    if status.code() != Code::InvalidArgument {
        return Err(format!(
            "{what}: got {:?} {:?}, want InvalidArgument",
            status.code(),
            status.message()
        ));
    }
    let violations = status
        .find_detail(trevrpc_protovalidate::VIOLATIONS_TYPE)
        .ok_or_else(|| format!("{what}: no buf.validate.Violations detail in {status:?}"))?
        .decode::<Violations>(&trevrpc::codec::Prost)
        .map_err(|error| format!("{what}: buf.validate.Violations does not decode: {error}"))?;
    let [violation] = violations.violations.as_slice() else {
        return Err(format!("{what}: want one violation, got {violations:?}"));
    };
    let path = violation
        .field
        .iter()
        .flat_map(|path| &path.elements)
        .map(FieldPathElement::field_name)
        .collect::<Vec<_>>()
        .join(".");
    if violation.rule_id() == rule && path == field {
        Ok(())
    } else {
        Err(format!(
            "{what}: got rule {:?} on field {path:?}, want {rule:?} on {field:?}",
            violation.rule_id()
        ))
    }
}

fn expect_status(error: Error, code: Code, message: &str) -> Scenario {
    let status = error.into_status();
    if status.code() == code && status.message() == message {
        Ok(())
    } else {
        Err(format!(
            "expected {code:?} {message:?}, got {:?} {:?}",
            status.code(),
            status.message()
        ))
    }
}

/// Truncates long messages so a failure report stays readable.
fn short(message: &str) -> String {
    message.chars().take(64).collect()
}

async fn unary(client: &Echo) -> Scenario {
    let response = client
        .unary(&message("hello"))
        .options(|_| options())
        .await
        .map_err(rpc)?;
    expect_response(&response, "hello", 0)
}

async fn unary_metadata(client: &Echo) -> Scenario {
    let options = options().with_metadata("interop-suffix", b"!".to_vec());
    let response = client
        .unary(&message("hello"))
        .options(|_| options)
        .await
        .map_err(rpc)?;
    expect_response(&response, "hello!", 0)
}

async fn unary_error(client: &Echo) -> Scenario {
    match client
        .unary(&failing(Code::NotFound, "missing"))
        .options(|_| options())
        .await
    {
        Ok(_) => Err("expected NotFound, got a response".to_owned()),
        Err(error) => expect_status(error, Code::NotFound, "missing"),
    }
}

/// The `unary-retry-delay` scenario: a `ResourceExhausted` failure that carries a
/// `google.rpc.RetryInfo`, and one that does not.
async fn unary_retry_delay(client: &Echo) -> Scenario {
    let exhausted = client
        .unary(&failing(Code::ResourceExhausted, "slow down"))
        .options(|_| options())
        .await
        .err()
        .ok_or("expected ResourceExhausted, got a response")?;
    let delay = exhausted.retry_delay();
    expect_status(exhausted, Code::ResourceExhausted, "slow down")?;
    if delay != Some(Duration::from_millis(1500)) {
        return Err(format!("retry delay {delay:?}, want 1.5s"));
    }
    let missing = client
        .unary(&failing(Code::NotFound, "missing"))
        .options(|_| options())
        .await
        .err()
        .ok_or("expected NotFound, got a response")?;
    match missing.retry_delay() {
        None => Ok(()),
        delay => Err(format!("a NotFound failure has retry delay {delay:?}")),
    }
}

async fn unary_large(client: &Echo) -> Scenario {
    let large = "x".repeat(1 << 20);
    let response = client
        .unary(&message(&large))
        .options(|_| options())
        .await
        .map_err(rpc)?;
    if response.message == large && response.index == 0 {
        Ok(())
    } else {
        Err(format!(
            "large message was not echoed ({} bytes, index {})",
            response.message.len(),
            response.index
        ))
    }
}

async fn client_stream(client: &Echo) -> Scenario {
    let call = client
        .client_stream()
        .options(|_| options())
        .await
        .map_err(rpc)?;
    for part in ["a", "b", "c"] {
        call.send(message(part)).await.map_err(rpc)?;
    }
    let response = call.close_and_recv().await.map_err(rpc)?;
    expect_response(&response, "abc", 3)
}

async fn server_stream(client: &Echo) -> Scenario {
    let request = EchoRequest {
        count: 3,
        ..message("s")
    };
    let mut responses = client
        .server_stream(&request)
        .options(|_| options())
        .await
        .map_err(rpc)?;
    for index in 0..3 {
        let response = responses
            .next()
            .await
            .ok_or("stream ended early")?
            .map_err(rpc)?;
        expect_response(&response, "s", index)?;
    }
    match responses.next().await {
        None => Ok(()),
        Some(Ok(_)) => Err("stream yielded more than 3 responses".to_owned()),
        Some(Err(error)) => Err(rpc(error)),
    }
}

async fn server_stream_error(client: &Echo) -> Scenario {
    let request = EchoRequest {
        count: 2,
        fail_code: Code::FailedPrecondition.as_u32(),
        fail_message: "stop".to_owned(),
        ..message("s")
    };
    let mut responses = client
        .server_stream(&request)
        .options(|_| options())
        .await
        .map_err(rpc)?;
    for index in 0..2 {
        let response = responses
            .next()
            .await
            .ok_or("stream ended early")?
            .map_err(rpc)?;
        expect_response(&response, "s", index)?;
    }
    match responses.next().await {
        Some(Err(error)) => expect_status(error, Code::FailedPrecondition, "stop"),
        Some(Ok(_)) => Err("stream yielded more than 2 responses".to_owned()),
        None => Err("stream ended with OK, expected FailedPrecondition".to_owned()),
    }
}

async fn bidi(client: &Echo) -> Scenario {
    let mut call = client.bidi().options(|_| options()).await.map_err(rpc)?;
    for (index, part) in ["1", "2", "3"].into_iter().enumerate() {
        call.send(message(part)).await.map_err(rpc)?;
        let response = call
            .recv()
            .await
            .map_err(rpc)?
            .ok_or("stream ended before the echo")?;
        expect_response(
            &response,
            part,
            u32::try_from(index).map_err(|e| e.to_string())?,
        )?;
    }
    call.close_send().map_err(rpc)?;
    match call.recv().await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err("unexpected response after closing the send side".to_owned()),
        Err(error) => Err(rpc(error)),
    }
}

async fn bidi_error(client: &Echo) -> Scenario {
    let mut call = client.bidi().options(|_| options()).await.map_err(rpc)?;
    call.send(message("1")).await.map_err(rpc)?;
    let response = call
        .recv()
        .await
        .map_err(rpc)?
        .ok_or("stream ended before the echo")?;
    expect_response(&response, "1", 0)?;
    // The server may end the call before this send returns; the send then reports the same status.
    if let Err(error) = call.send(failing(Code::Aborted, "abort")).await {
        expect_status(error, Code::Aborted, "abort")?;
    }
    match call.recv().await {
        Err(error) => expect_status(error, Code::Aborted, "abort"),
        Ok(Some(_)) => Err("unexpected response to the failing request".to_owned()),
        Ok(None) => Err("stream ended with OK, expected Aborted".to_owned()),
    }
}

/// The request metadata that asks the server for response headers and trailing metadata.
fn header_options() -> CallOptions {
    options().with_metadata("interop-header", b"h".to_vec())
}

fn expect_metadata(actual: &Metadata, key: &str, what: &str) -> Scenario {
    let expected = Metadata::from([(key.to_owned(), b"h".to_vec())]);
    if actual == &expected {
        Ok(())
    } else {
        Err(format!("expected {what} {expected:?}, got {actual:?}"))
    }
}

async fn unary_headers(client: &Echo) -> Scenario {
    let response = client
        .unary(&message("hello"))
        .options(|_| header_options())
        .with_response()
        .await
        .map_err(rpc)?;
    expect_response(response.message(), "hello", 0)?;
    expect_metadata(response.headers(), "interop-header", "headers")?;
    expect_metadata(response.metadata(), "interop-trailer", "trailing metadata")
}

async fn server_stream_headers(client: &Echo) -> Scenario {
    let request = EchoRequest {
        count: 2,
        ..message("s")
    };
    let mut responses = client
        .server_stream(&request)
        .options(|_| header_options())
        .await
        .map_err(rpc)?;
    // The headers precede the first message.
    let headers = responses.headers().await.map_err(rpc)?;
    expect_metadata(headers, "interop-header", "headers")?;
    for index in 0..2 {
        let response = responses
            .next()
            .await
            .ok_or("stream ended early")?
            .map_err(rpc)?;
        expect_response(&response, "s", index)?;
    }
    match responses.next().await {
        None => {}
        Some(Ok(_)) => return Err("stream yielded more than 2 responses".to_owned()),
        Some(Err(error)) => return Err(rpc(error)),
    }
    let trailers = responses
        .terminal_metadata()
        .ok_or("the stream ended without a terminal status")?;
    expect_metadata(trailers, "interop-trailer", "trailing metadata")
}

/// The requests the `unreliable` scenario sends before the large one.
const UNRELIABLE_REQUESTS: usize = 50;
/// The size of the last request, too large for a datagram.
const UNRELIABLE_LARGE: usize = 4096;

/// `len` characters that zstd cannot shrink much: base64 digits drawn by a fixed xorshift
/// generator. A message of them stays too large for a datagram even when compression is on.
fn incompressible(len: usize) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            DIGITS
                .get(usize::try_from(state % 64).unwrap_or_default())
                .map_or('A', |&digit| char::from(digit))
        })
        .collect()
}

async fn unreliable(client: &UnreliableEcho, channel: &Channel) -> Scenario {
    let connection = channel.quic_connection();
    let datagrams_before = connection
        .as_ref()
        .map(|connection| connection.stats().frame_rx.datagram);

    let (sender, mut responses) = client
        .bidi()
        .options(|_| options())
        .await
        .map_err(rpc)?
        .split();
    let mut sent: Vec<String> = (0..UNRELIABLE_REQUESTS)
        .map(|index| index.to_string())
        .collect();
    sent.push(incompressible(UNRELIABLE_LARGE));

    // Every response is one that was sent, at most once.
    let mut unseen: HashSet<&str> = sent.iter().map(String::as_str).collect();
    let mut delivered = 0_usize;
    let mut large_echoed = false;
    let mut take = |response: EchoResponse| {
        if !unseen.remove(response.message.as_str()) {
            return Err(format!(
                "response {:?} was not sent or arrived twice",
                short(&response.message)
            ));
        }
        large_echoed |= response.message.len() == UNRELIABLE_LARGE;
        delivered = delivered.saturating_add(1);
        Ok(())
    };

    for (index, part) in sent.iter().enumerate() {
        if index == UNRELIABLE_REQUESTS {
            // The stream may overtake the datagrams still queued, and the server drops those
            // that arrive after the requests end: send the rest once one came back.
            let first = responses
                .next()
                .await
                .ok_or("the stream ended before the first response")?;
            take(first.map_err(rpc)?)?;
        }
        let request = EchoRequest {
            count: 1,
            ..message(part)
        };
        sender.send(request).await.map_err(rpc)?;
    }
    sender.finish().map_err(rpc)?;
    while let Some(response) = responses.next().await {
        take(response.map_err(rpc)?)?;
    }
    if !large_echoed {
        return Err("the 4096-byte echo is missing".to_owned());
    }

    let trailers = responses
        .terminal_metadata()
        .ok_or("the stream ended without a terminal status")?;
    let received = counter(trailers, "interop-received")?;
    let datagrams = counter(trailers, "interop-datagrams-received")?;
    let total = sent.len();
    if channel.transport() == Some(TransportKind::Qmux) {
        // No datagrams: everything travels on the stream, reliably.
        if delivered != total || received != total || datagrams != 0 {
            return Err(format!(
                "over QMux expected {total} responses, {total} requests received and 0 as datagrams, \
                 got {delivered}, {received} and {datagrams}"
            ));
        }
        return Ok(());
    }

    if !(1..=total).contains(&received) {
        return Err(format!(
            "interop-received was {received}, want between 1 and {total}"
        ));
    }
    if datagrams == 0 {
        return Err("no request arrived as a datagram".to_owned());
    }
    if let (Some(connection), Some(before)) = (connection, datagrams_before)
        && connection.stats().frame_rx.datagram <= before
    {
        return Err("the connection received no DATAGRAM frame from the server".to_owned());
    }
    Ok(())
}

/// The large requests the `droppable` scenario sends without waiting.
const DROPPABLE_REQUESTS: usize = 20;
/// The size of each of them.
const DROPPABLE_SIZE: usize = 16384;
/// The responses of the `droppable` scenario of one request: `(message, index)`.
type DroppableResponse = (String, u32);

/// The `droppable` scenario of `interop/README.md`, or `droppable-tagged` when `tagged` is set:
/// then the large requests are of group 1 and layer 1, a key of group 2 and urgency 0 follows
/// them, and both supersedes spare the key. A `late` request of group 1, sent after the client superseded the
/// groups before 2, never reaches a message stream: the client drops it.
#[allow(clippy::too_many_lines)]
async fn droppable(client: &DroppableEcho, channel: &Channel, tagged: bool) -> Scenario {
    let (sender, mut responses) = client
        .bidi()
        .options(|_| options())
        .await
        .map_err(rpc)?
        .split();

    // Every response that can arrive, and none did yet. The large messages are distinct, so that
    // a repeated response is told from a repeated request.
    let large: Vec<String> = (0..DROPPABLE_REQUESTS)
        .map(|index| {
            let text = incompressible(DROPPABLE_SIZE);
            format!("{index:02}{}", text.get(2..).unwrap_or_default())
        })
        .collect();
    // The key is as large as the requests that are superseded, and is never selected by either
    // supersede, so it must arrive.
    let key = format!(
        "{DROPPABLE_REQUESTS:02}{}",
        incompressible(DROPPABLE_SIZE).get(2..).unwrap_or_default()
    );
    let mut unseen: HashSet<DroppableResponse> = large
        .iter()
        .map(|message| (message.clone(), 0))
        .chain(tagged.then(|| (key.clone(), 0)))
        // Only on a transport without message streams, which is checked below.
        .chain(tagged.then(|| ("late".to_owned(), 0)))
        .chain((0..3).map(|index| ("last".to_owned(), index)))
        .chain([("first".to_owned(), 0)])
        .collect();
    let mut delivered = 0_usize;
    let mut take = |response: EchoResponse| {
        if !unseen.remove(&(response.message.clone(), response.index)) {
            return Err(format!(
                "response ({:?}, {}) was not sent or arrived twice",
                short(&response.message),
                response.index
            ));
        }
        delivered = delivered.saturating_add(1);
        Ok(())
    };

    // The first response proves that the server accepted message streams, so that the requests
    // after it travel on them.
    sender
        .send(EchoRequest {
            count: 1,
            ..message("first")
        })
        .await
        .map_err(rpc)?;
    let first = responses
        .next()
        .await
        .ok_or("the stream ended before the first response")?;
    take(first.map_err(rpc)?)?;

    // Read the responses while the requests are sent, so that neither side waits for the other
    // on a transport with a single stream per call.
    let send = async {
        if !tagged {
            for part in &large {
                let request = EchoRequest {
                    count: 1,
                    ..message(part)
                };
                sender.send(request).await.map_err(rpc)?;
            }
            sender.supersede_requests();
            sender
                .send(EchoRequest {
                    count: 3,
                    supersede: true,
                    ..message("last")
                })
                .await
                .map_err(rpc)?;
            return sender.finish().map_err(rpc);
        }
        let stale = MessageOptions::new().with_group(1).with_layer(1);
        for part in &large {
            let request = EchoRequest {
                count: 1,
                group: 1,
                layer: 1,
                ..message(part)
            };
            sender.send_with(request, stale).await.map_err(rpc)?;
        }
        let current = MessageOptions::new().with_group(2);
        // The key goes ahead of the call's other messages, with an urgency of its own, and asks
        // the server to send its response the same way.
        let request = EchoRequest {
            count: 1,
            group: 2,
            urgency: Some(0),
            ..message(&key)
        };
        sender
            .send_with(request, current.with_urgency(0))
            .await
            .map_err(rpc)?;
        sender.supersede_requests_matching(&[SupersedeFilter::before_group(2)]);
        // Sent after the supersede, but of a group below 2: the client drops it where it would go
        // on a message stream.
        let late = EchoRequest {
            count: 1,
            group: 1,
            layer: 1,
            ..message("late")
        };
        sender.send_with(late, stale).await.map_err(rpc)?;
        let last = EchoRequest {
            count: 3,
            group: 2,
            supersede: true,
            supersede_from_layer: 1,
            ..message("last")
        };
        sender.send_with(last, current).await.map_err(rpc)?;
        sender.finish().map_err(rpc)
    };
    let receive = async {
        while let Some(response) = responses.next().await {
            take(response.map_err(rpc)?)?;
        }
        Ok::<_, String>(())
    };
    try_join(send, receive).await?;

    // The server sends these after the supersede that could drop the others, and `first` was
    // awaited.
    for (message, index) in [("first", 0), ("last", 0), ("last", 1), ("last", 2)] {
        if unseen.contains(&(message.to_owned(), index)) {
            return Err(format!("the response ({message:?}, {index}) is missing"));
        }
    }
    // Neither supersede selects the key.
    if tagged && unseen.contains(&(key.clone(), 0)) {
        return Err("the key's response, which neither supersede selects, is missing".to_owned());
    }

    let trailers = responses
        .terminal_metadata()
        .ok_or("the stream ended without a terminal status")?;
    let received = counter(trailers, "interop-received")?;
    let streams = counter(trailers, "interop-message-streams-received")?;
    // The key and the late request count too where they arrive.
    let total = DROPPABLE_REQUESTS
        .saturating_add(2)
        .saturating_add(if tagged { 2 } else { 0 });
    let reliable = channel.transport() == Some(TransportKind::Qmux);
    if tagged {
        let late = !unseen.contains(&("late".to_owned(), 0));
        if late != reliable {
            return Err(format!(
                "the late request's response arrived = {late}, want {reliable}: it is of a group \
                 superseded before it was sent"
            ));
        }
    }
    if reliable {
        // No message streams: everything travels on the call's stream, reliably.
        let responses = total.saturating_add(2);
        if delivered != responses || received != total || streams != 0 {
            return Err(format!(
                "over QMux expected {responses} responses, {total} requests received and 0 on \
                 message streams, got {delivered}, {received} and {streams}"
            ));
        }
        return Ok(());
    }

    // The server received at least `first`, `last` and, tagged, the key; and the late request
    // never leaves the client.
    let least = if tagged { 3 } else { 2 };
    let total = if tagged {
        total.saturating_sub(1)
    } else {
        total
    };
    if !(least..=total).contains(&received) {
        return Err(format!(
            "interop-received was {received}, want between {least} and {total}"
        ));
    }
    if streams == 0 {
        return Err("no request arrived on a message stream".to_owned());
    }
    Ok(())
}

/// A decimal counter in trailing metadata.
fn counter(metadata: &Metadata, key: &str) -> Result<usize, String> {
    let value = metadata
        .get(key)
        .ok_or_else(|| format!("trailing metadata has no {key}"))?;
    std::str::from_utf8(value)
        .ok()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| format!("trailing metadata {key} is not a decimal number"))
}

#[cfg(test)]
mod selection_tests {
    use std::collections::HashMap;

    use super::{SCENARIOS, Selection, selection};
    use crate::Flags;

    fn flags(scenarios: Option<&str>) -> Flags {
        let mut map = HashMap::new();
        if let Some(list) = scenarios {
            map.insert("scenarios", list.to_owned());
        }
        Flags(map)
    }

    #[test]
    fn without_the_flag_every_scenario_runs() {
        assert!(selection(&flags(None)).unwrap().is_none());
    }

    #[test]
    fn selects_the_named_scenarios() {
        let selected = selection(&flags(Some("unary, bidi,,"))).unwrap().unwrap();
        assert_eq!(selected, Selection::from(["unary", "bidi"]));
    }

    #[test]
    fn rejects_unknown_names() {
        let error = selection(&flags(Some("unary,nope"))).unwrap_err();
        assert!(error.to_string().contains("\"nope\""), "{error}");
    }

    #[test]
    fn every_scenario_can_be_selected() {
        let all = SCENARIOS.join(",");
        assert_eq!(
            selection(&flags(Some(&all))).unwrap().unwrap().len(),
            SCENARIOS.len()
        );
    }
}
