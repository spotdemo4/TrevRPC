"""The Python interop client: runs the scenarios of interop/README.md against a server, and with
`bench`, one cell of the load benchmark of bench/README.md (see trevrpc_bench.py).

    trevrpc_interop.py client --addr <host:port> --ca <cert.pem> [--server-name localhost]
                              [--transport quic|tcp|auto] [--tcp-addr <host:port>]
                              [--expect-transport quic|qmux] [--dictionary <file>]
                              [--scenarios <name,...>] [--early-addr <host:port>]

Prints `ok <name>`, `fail <name>: <reason>` or `skip <name>: <reason>` for each scenario, and exits
0 only if every scenario it ran passed. `--transport` maps to the channel's transport policy: QUIC
only, QMux over TLS only (`tcp`), or QUIC with a QMux fallback (`auto`).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

import trevrpc
import trevrpc_bench
from aioquic import tls
from gen.buf.validate.validate_pb import Violations
from gen.compressed_pb import PlainMessage
from gen.compressed_trevrpc import CompressedEchoClient, RefusingEchoClient
from gen.early_data_trevrpc import EarlyDataEchoClient
from gen.editions_pb import (
    ClosedLevel,
    EditionsPoint,
    EditionsRequest,
    EditionsResponse,
    OpenLevel,
)
from gen.editions_trevrpc import EditionsEchoClient
from gen.interop_pb import EchoRequest, EchoResponse
from gen.interop_trevrpc import EchoClient
from gen.unreliable_trevrpc import DroppableEchoClient, UnreliableEchoClient
from gen.validated_pb import ValidatedRequest
from gen.validated_trevrpc import ValidatedEchoClient
from trevrpc import Code, ResponseStream, TrevRpcError, before_group

# The message types the interop dictionary compresses.
INTEROP_MESSAGE_TYPES = ("trevrpc.interop.v1.EchoRequest", "trevrpc.interop.v1.EchoResponse")

STREAM_COMPRESSED_RECEIVED = "interop-stream-compressed-received"
FIELD_COMPRESSED_RECEIVED = "interop-field-compressed-received"
PLAIN_COMPRESSED_RECEIVED = "interop-plain-compressed-received"
EARLY_DATA = "interop-early-data"

SESSION_TICKET_TIMEOUT = 5.0
"""How long the early-data scenario waits for the session ticket of its first connection, which
arrives after the handshake, in seconds."""


@dataclass(frozen=True)
class Clients:
    channel: trevrpc.Channel
    new_channel: Callable[..., trevrpc.Channel]
    """Opens another channel with the same settings and these options, to `address` if given."""
    echo: EchoClient
    compressed: CompressedEchoClient
    refusing: RefusingEchoClient
    unreliable: UnreliableEchoClient
    droppable: DroppableEchoClient
    validated: ValidatedEchoClient
    editions: EditionsEchoClient
    early_data: EarlyDataEchoClient
    early_addr: str | None
    """The relay's address for the early-data scenario, or None to run it on `channel`."""


class ScenarioError(Exception):
    pass


def expect(expected: object, actual: object, what: str) -> None:
    if expected != actual:
        raise ScenarioError(f"{what}: expected {expected!r}, got {actual!r}")


def expect_response(response: object, message: str, index: int) -> None:
    expect(message, getattr(response, "message", None), "message")
    expect(index, getattr(response, "index", None), "index")


async def expect_status(call: Awaitable[object], code: Code, message: str) -> TrevRpcError:
    try:
        result = await call
    except TrevRpcError as error:
        expect((code, message), (error.code, error.message), "status")
        return error
    raise ScenarioError(f"expected {code.name} {message!r}, got {result!r}")


async def unary(echo: EchoClient) -> None:
    expect_response(await echo.unary(EchoRequest(message="hello")), "hello", 0)


async def unary_metadata(echo: EchoClient) -> None:
    response = await echo.unary(EchoRequest(message="hello"), metadata={"interop-suffix": "!"})
    expect_response(response, "hello!", 0)


async def unary_error(echo: EchoClient) -> None:
    await expect_status(
        echo.unary(EchoRequest(fail_code=5, fail_message="missing")), Code.NOT_FOUND, "missing"
    )


async def unary_retry_delay(echo: EchoClient) -> None:
    exhausted = await expect_status(
        echo.unary(EchoRequest(fail_code=8, fail_message="slow down")),
        Code.RESOURCE_EXHAUSTED,
        "slow down",
    )
    expect(1.5, exhausted.retry_delay, "retry delay")
    missing = await expect_status(
        echo.unary(EchoRequest(fail_code=5, fail_message="missing")), Code.NOT_FOUND, "missing"
    )
    expect(None, missing.retry_delay, "retry delay")


async def unary_large(echo: EchoClient) -> None:
    large = "x" * 1048576
    expect_response(await echo.unary(EchoRequest(message=large)), large, 0)


async def client_stream(echo: EchoClient) -> None:
    call = echo.client_stream()
    for message in ("a", "b", "c"):
        await call.send(EchoRequest(message=message))
    expect_response(await call.close_and_recv(), "abc", 3)


async def server_stream(echo: EchoClient) -> None:
    async with echo.server_stream(EchoRequest(message="s", count=3)) as stream:
        responses = [(r.message, r.index) async for r in stream]
    expect([("s", 0), ("s", 1), ("s", 2)], responses, "responses")


async def server_stream_error(echo: EchoClient) -> None:
    request = EchoRequest(message="s", count=2, fail_code=9, fail_message="stop")
    responses: list[tuple[str, int]] = []

    async def read() -> None:
        async with echo.server_stream(request) as stream:
            async for response in stream:
                responses.append((response.message, response.index))

    await expect_status(read(), Code.FAILED_PRECONDITION, "stop")
    expect([("s", 0), ("s", 1)], responses, "responses")


async def bidi(echo: EchoClient) -> None:
    async with echo.bidi() as call:
        for index, message in enumerate(("1", "2", "3")):
            await call.send(EchoRequest(message=message))
            response = await call.recv()
            if response is None:
                raise ScenarioError(f"responses ended before the echo of {message!r}")
            expect_response(response, message, index)
        await call.close_send()
        expect(None, await call.recv(), "end of the responses")


async def bidi_error(echo: EchoClient) -> None:
    async with echo.bidi() as call:
        await call.send(EchoRequest(message="1"))
        response = await call.recv()
        if response is None:
            raise ScenarioError("responses ended before the first echo")
        expect_response(response, "1", 0)
        try:
            await call.send(EchoRequest(fail_code=10, fail_message="abort"))
        except TrevRpcError as error:
            # The server can end the call before the second send.
            expect((Code.ABORTED, "abort"), (error.code, error.message), "send status")
        await expect_status(call.recv(), Code.ABORTED, "abort")


async def unary_headers(echo: EchoClient) -> None:
    headers: list[trevrpc.Metadata] = []
    trailers: list[trevrpc.Metadata] = []
    response = await echo.unary(
        EchoRequest(message="hello"),
        metadata={"interop-header": "h"},
        on_response_headers=headers.append,
        on_response_metadata=trailers.append,
    )
    expect_response(response, "hello", 0)
    expect([{"interop-header": b"h"}], headers, "headers")
    expect([{"interop-trailer": b"h"}], trailers, "trailers")


async def server_stream_headers(echo: EchoClient) -> None:
    trailers: list[trevrpc.Metadata] = []
    request = EchoRequest(message="s", count=2)
    async with echo.server_stream(
        request, metadata={"interop-header": "h"}, on_response_metadata=trailers.append
    ) as stream:
        expect({"interop-header": b"h"}, await stream.headers(), "headers")
        responses = [(r.message, r.index) async for r in stream]
    expect([("s", 0), ("s", 1)], responses, "responses")
    expect([{"interop-trailer": b"h"}], trailers, "trailers")


# Compression scenarios


# The message of the plain.records compression golden vector: a JSON record that compresses without
# a dictionary.
PLAIN_RECORD = (
    '{"service":"search","region":"us-east-1","status":200,"latency_ms":118,"path":"/v1/search",'
    '"query":"wireless headphones","results":[{"id":"p-1001","title":"Wireless headphones",'
    '"price":59.99},{"id":"p-1002","title":"Wireless earbuds","price":39.99},{"id":"p-1003",'
    '"title":"Wireless headphones pro","price":129.99}]}'
)

COMPRESSED_MESSAGES = 3
COMPRESSED_STREAM_MESSAGES = 8
OPTIMISTIC_STREAM_COMPRESSED = COMPRESSED_STREAM_MESSAGES - 2
"""The compressed-stream messages a server receives stream-compressed from an optimistic client:
the third and every later one."""
FIELD_COMPRESSED = COMPRESSED_STREAM_MESSAGES - 1
"""The compressed-stream bidi messages a server that implements field compression receives
field-compressed: every one after the first, which goes before the server's answer."""


def compressed_message(i: int) -> str:
    """Like the documents the interop dictionary was trained on, so it compresses."""
    return f'{{"service":"search","region":"us-east-1","status":404,"latency_ms":{100 + i}}}'


def metadata_count(metadata: trevrpc.Metadata, key: str) -> int:
    value = metadata.get(key)
    if value is None or not value.isdigit():
        raise ScenarioError(f"trailing metadata {key} = {value!r}, want a count")
    return int(value)


async def compressed(clients: Clients) -> None:
    """Messages that compress, in unary calls and on a bidirectional stream: with the interop
    dictionary on both sides they travel as ZSTD_MESSAGE frames."""
    for i in range(2):
        response = await clients.echo.unary(EchoRequest(message=compressed_message(i)))
        expect(compressed_message(i), response.message, f"unary {i}")
    async with clients.echo.bidi() as call:
        for i in range(COMPRESSED_MESSAGES):
            await call.send(EchoRequest(message=compressed_message(i)))
        await call.close_send()
        for i in range(COMPRESSED_MESSAGES):
            response = await call.recv()
            if response is None:
                raise ScenarioError(f"responses ended before response {i}")
            expect_response(response, compressed_message(i), i)
        expect(None, await call.recv(), "end of the responses")


async def compressed_bidi(clients: Clients, min_compressed: int, min_fields: int) -> None:
    """The compressed-stream messages echoed one at a time, with response headers read before the
    first echo; the server must have received at least `min_compressed` stream-compressed and, if
    it reports field-compressed ones, at least `min_fields` of those."""
    async with clients.compressed.bidi(metadata={"interop-header": "h"}) as call:
        for i in range(COMPRESSED_STREAM_MESSAGES):
            await call.send(EchoRequest(message=compressed_message(i)))
            if i == 0:
                expect({"interop-header": b"h"}, await call.headers(), "headers")
            response = await call.recv()
            if response is None:
                raise ScenarioError(f"responses ended before response {i}")
            expect_response(response, compressed_message(i), i)
        await call.close_send()
        expect(None, await call.recv(), "end of the responses")
        status = await call.status()
    expect(b"h", status.metadata.get("interop-trailer"), "trailing metadata interop-trailer")
    received = metadata_count(status.metadata, STREAM_COMPRESSED_RECEIVED)
    if received < min_compressed:
        raise ScenarioError(
            f"{STREAM_COMPRESSED_RECEIVED} = {received}: expected at least {min_compressed} "
            "requests to arrive stream-compressed"
        )
    # Servers without the report, which have no field compression, are not checked: more than
    # zstd alone, which starts from the third message, could have compressed.
    if FIELD_COMPRESSED_RECEIVED in status.metadata:
        fields = metadata_count(status.metadata, FIELD_COMPRESSED_RECEIVED)
        if fields < min_fields:
            raise ScenarioError(
                f"{FIELD_COMPRESSED_RECEIVED} = {fields}: expected at least {min_fields} "
                "requests to arrive field-compressed"
            )


async def compressed_client_stream(
    start: Callable[..., trevrpc.ClientStreamingCall[EchoRequest, EchoResponse]],
    min_compressed: int,
) -> None:
    """The compressed-stream messages sent at once, their concatenation echoed, each received once;
    with `min_compressed` above zero, at least that many arrived stream-compressed."""
    trailers: list[trevrpc.Metadata] = []
    async with start(on_response_metadata=trailers.append) as call:
        for i in range(COMPRESSED_STREAM_MESSAGES):
            await call.send(EchoRequest(message=compressed_message(i)))
        response = await call.close_and_recv()
    want = "".join(compressed_message(i) for i in range(COMPRESSED_STREAM_MESSAGES))
    expect_response(response, want, COMPRESSED_STREAM_MESSAGES)
    if min_compressed:
        received = metadata_count(trailers[0], STREAM_COMPRESSED_RECEIVED)
        if received < min_compressed:
            raise ScenarioError(
                f"{STREAM_COMPRESSED_RECEIVED} = {received}: expected at least {min_compressed} "
                "requests to arrive stream-compressed"
            )


async def compressed_stream(clients: Clients) -> None:
    """Optimistic stream compression: the server receives the third message and every later one
    stream-compressed, without the client waiting for its answer, and a server that implements field
    compression receives every message after the first field-compressed."""
    try:
        await compressed_bidi(clients, OPTIMISTIC_STREAM_COMPRESSED, FIELD_COMPRESSED)
    except ScenarioError as error:
        raise ScenarioError(f"bidi: {error}") from None
    try:
        await compressed_client_stream(
            clients.compressed.client_stream, OPTIMISTIC_STREAM_COMPRESSED
        )
    except ScenarioError as error:
        raise ScenarioError(f"client stream: {error}") from None


async def refused_stream(clients: Clients) -> None:
    """The server refuses an optimistic call, which the client replays; the next call waits for its
    answer, which makes the one after it optimistic again."""
    try:
        await compressed_client_stream(clients.refusing.client_stream, 0)
    except ScenarioError as error:
        raise ScenarioError(f"refused client stream: {error}") from None
    try:
        await compressed_bidi(clients, 1, 0)
    except ScenarioError as error:
        raise ScenarioError(f"bidi: {error}") from None
    try:
        await compressed_client_stream(
            clients.compressed.client_stream, OPTIMISTIC_STREAM_COMPRESSED
        )
    except ScenarioError as error:
        raise ScenarioError(f"client stream: {error}") from None


async def compressed_plain(clients: Clients) -> None:
    """A record that compresses without a dictionary, twice: the first call's answer lets the
    second compress its request."""
    text = PLAIN_RECORD * 2
    for call in range(2):
        trailers: list[trevrpc.Metadata] = []
        response = await clients.compressed.plain(
            PlainMessage(text=text), on_response_metadata=trailers.append
        )
        expect(text, response.text, f"call {call} echo")
        received = trailers[0].get(PLAIN_COMPRESSED_RECEIVED)
        expect(True, received in (b"0", b"1"), f"call {call} {PLAIN_COMPRESSED_RECEIVED}")
        if call == 1:
            expect(b"1", received, f"call {call} {PLAIN_COMPRESSED_RECEIVED}")


UNRELIABLE_REQUESTS = 50
UNRELIABLE_LARGE_SIZE = 4096
"""Too large for a datagram, compressed or not."""


def incompressible(n: int) -> str:
    """Base64 digits from the same xorshift generator as the other clients'."""
    digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    state = 0x9E3779B97F4A7C15
    mask = (1 << 64) - 1
    out: list[str] = []
    for _ in range(n):
        state ^= (state << 13) & mask
        state ^= state >> 7
        state ^= (state << 17) & mask
        out.append(digits[state % 64])
    return "".join(out)


async def unreliable(clients: Clients) -> None:
    """Small messages that may travel as datagrams both ways, and one too large for a datagram."""
    large = incompressible(UNRELIABLE_LARGE_SIZE)
    messages = [str(i) for i in range(UNRELIABLE_REQUESTS)] + [large]
    pending = set(messages)
    responses = 0
    async with clients.unreliable.bidi() as call:

        async def recv() -> bool:
            nonlocal responses
            response = await call.recv()
            if response is None:
                return False
            if response.message not in pending or response.index != 0:
                raise ScenarioError(
                    f"unexpected or repeated response ({response.message[:32]!r}, {response.index})"
                )
            pending.discard(response.message)
            responses += 1
            return True

        for message in messages[:UNRELIABLE_REQUESTS]:
            await call.send(EchoRequest(message=message, count=1))
        # The stream may overtake the datagrams still queued, and the server drops those that
        # arrive after the requests end: send the rest once one came back.
        if not await recv():
            raise ScenarioError("the stream ended before the first response")
        await call.send(EchoRequest(message=large, count=1))
        await call.close_send()
        while await recv():
            pass
        status = await call.status()
    if large in pending:
        raise ScenarioError("the 4096-byte echo, which cannot be a datagram, is missing")
    received = metadata_count(status.metadata, "interop-received")
    datagrams = metadata_count(status.metadata, "interop-datagrams-received")
    total = len(messages)
    if clients.channel.transport != "quic":
        expect(
            (total, total, 0), (responses, received, datagrams), "responses, received, datagrams"
        )
        return
    if not 1 <= received <= total or datagrams < 1:
        raise ScenarioError(
            f"on QUIC: interop-received = {received}, interop-datagrams-received = {datagrams}; "
            f"want 1..{total} and at least 1"
        )
    connection = clients.channel._connection
    if getattr(connection, "datagrams_received", 0) == 0:
        raise ScenarioError(
            "the connection received no DATAGRAM frames, so the server sent no response as a "
            "datagram"
        )


DROPPABLE_REQUESTS = 20
DROPPABLE_LARGE_SIZE = 16384


async def droppable(clients: Clients) -> None:
    """Twenty large requests sent without waiting, then superseded, then a last one that has the
    server supersede the large responses it is still writing. Which large messages are dropped
    depends on timing: every response must be one that was sent, at most once, and "first" and
    "last", which nothing supersedes, must be there."""
    await droppable_scenario(clients, tagged=False)


async def droppable_tagged(clients: Clients) -> None:
    """`droppable` with message options: the large requests are of group 1 and layer 1, a key of
    group 2 follows them, and both supersedes spare the key, which must arrive. Neither proves
    that a supersede drops anything, but that one by tag spares what it does not select. A "late"
    request of group 1, sent after the client superseded the groups below 2, is dropped by the
    client wherever it would go on a message stream, so it must not arrive there."""
    await droppable_scenario(clients, tagged=True)


async def droppable_scenario(clients: Clients, *, tagged: bool) -> None:
    # Distinct messages of the full size, so that a repeated response is told from a repeated
    # request.
    digits = incompressible(DROPPABLE_LARGE_SIZE)[2:]
    larges = [f"{i:02d}{digits}" for i in range(DROPPABLE_REQUESTS)]
    key = f"{DROPPABLE_REQUESTS:02d}{digits}"
    # first, last, and with tags the key and the late request.
    requests = DROPPABLE_REQUESTS + 2 + (2 if tagged else 0)
    counts: dict[tuple[str, int], int] = {}

    async with clients.droppable.bidi() as call:

        async def recv() -> bool:
            response = await call.recv()
            if response is None:
                return False
            counts[response.message, response.index] = (
                counts.get((response.message, response.index), 0) + 1
            )
            return True

        await call.send(EchoRequest(message="first", count=1))
        if not await recv():
            raise ScenarioError("the stream ended before the first response")
        if tagged:
            for large in larges:
                await call.send(
                    EchoRequest(message=large, count=1, group=1, layer=1), group=1, layer=1
                )
            # The key has an urgency of its own, and asks the server to answer with one.
            await call.send(
                EchoRequest(message=key, count=1, group=2, urgency=0), group=2, urgency=0
            )
            call.supersede_requests(before_group(2))
            # Of a group the client just superseded, so it drops it where it has message streams.
            await call.send(
                EchoRequest(message="late", count=1, group=1, layer=1), group=1, layer=1
            )
            last = EchoRequest(
                message="last", count=3, group=2, supersede=True, supersede_from_layer=1
            )
            await call.send(last, group=2)
        else:
            for large in larges:
                await call.send(EchoRequest(message=large, count=1))
            call.supersede_requests()
            await call.send(EchoRequest(message="last", count=3, supersede=True))
        await call.close_send()
        while await recv():
            pass
        status = await call.status()

    # Neither supersede selects the key, which is of group 2 and layer 0, on either side.
    always = [("first", 0), ("last", 0), ("last", 1), ("last", 2)]
    if tagged:
        always.append((key, 0))
    sent = {*always, *((large, 0) for large in larges)}
    if tagged:
        sent.add(("late", 0))
    for (message, index), times in counts.items():
        if times > 1 or (message, index) not in sent:
            raise ScenarioError(
                f"unexpected or repeated response ({message[:32]!r}, {index}) x{times}"
            )
    if missing := [
        (message[:32], index) for message, index in always if (message, index) not in counts
    ]:
        raise ScenarioError(f"responses missing: {missing}")
    reliable = clients.channel.transport != "quic"
    if tagged and (("late", 0) in counts) != reliable:
        raise ScenarioError(
            f"on {clients.channel.transport}: the late request's response arrived = "
            f"{('late', 0) in counts}, want {reliable}: it is of a group superseded before it "
            "was sent"
        )
    received = metadata_count(status.metadata, "interop-received")
    streams = metadata_count(status.metadata, "interop-message-streams-received")
    responses = sum(counts.values())
    if clients.channel.transport != "quic":
        expect(
            (requests + 2, requests, 0),
            (responses, received, streams),
            "responses, received, message streams",
        )
        return
    # The late request never leaves the client.
    most = requests - (1 if tagged else 0)
    least = most - DROPPABLE_REQUESTS
    if not least <= received <= most or streams < 1:
        raise ScenarioError(
            f"on QUIC: interop-received = {received}, interop-message-streams-received = "
            f"{streams}; want {least}..{most} and at least 1"
        )


async def connection_metadata(clients: Clients) -> None:
    """The server merges the channel's connection metadata into every call, the later calls
    referring to the set it confirmed, and the call's own entry wins."""
    async with clients.new_channel(connection_metadata={"interop-suffix": "!"}) as channel:
        echo = EchoClient(channel)

        async def call(message: str, want: str, **options: object) -> None:
            response = await echo.unary(EchoRequest(message=message), **options)  # pyrefly: ignore[bad-argument-type]
            expect_response(response, want, 0)

        for message in ("a", "b", "c"):
            await call(message, message + "!")
        await call("d", "d?", metadata={"interop-suffix": "?"})
        channel.set_connection_metadata({"interop-suffix": "#"})
        await call("e", "e#")


async def validation(clients: Clients) -> None:
    """ValidatedEcho calls that keep and break its standard and CEL rules. The client does not
    check them itself: the server's violations are what the scenario reads."""
    validated = clients.validated
    expect_response(await validated.unary(ValidatedRequest(message="hello")), "hello", 0)
    await expect_violation(
        "empty message", validated.unary(ValidatedRequest(message="")), "string.min_len", "message"
    )
    await expect_violation(
        "forbidden message",
        validated.unary(ValidatedRequest(message="forbidden")),
        "message.not_forbidden",
        "",
    )

    async def stream() -> object:
        async with validated.client_stream() as call:
            # The server may fail the call before the second message is sent; the response
            # reports it either way.
            try:
                await call.send(ValidatedRequest(message="a"))
                await call.send(ValidatedRequest(message=""))
            except TrevRpcError:
                pass
            return await call.close_and_recv()

    await expect_violation("streamed empty message", stream(), "string.min_len", "message")


async def expect_violation(what: str, call: Awaitable[object], rule: str, field: str) -> None:
    """Checks that `call` fails with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail
    holding one violation of `rule`, on the field path `field`, or on the message itself when
    `field` is empty."""
    try:
        result = await call
    except TrevRpcError as error:
        if error.code != Code.INVALID_ARGUMENT:
            raise ScenarioError(
                f"{what}: got status {error.code.name} {error.message!r}, want INVALID_ARGUMENT"
            ) from None
        details = error.find_details(Violations)
        if not details:
            raise ScenarioError(
                f"{what}: no buf.validate.Violations detail in {error.details!r}"
            ) from None
        violations = [v for detail in details for v in detail.violations]
        if len(violations) != 1:
            raise ScenarioError(f"{what}: got {len(violations)} violations, want 1") from None
        violation = violations[0]
        path = ".".join(e.field_name for e in violation.field.elements) if violation.field else ""
        expect((rule, field), (violation.rule_id, path), f"{what}: rule and field")
        return
    raise ScenarioError(f"{what}: got {result!r}, want INVALID_ARGUMENT")


async def transport(clients: Clients) -> None:
    """The server names the transport the call arrived over, which must be the one the channel
    reports."""
    trailers: list[trevrpc.Metadata] = []
    response = await clients.echo.unary(
        EchoRequest(message="t"),
        metadata={"interop-transport": "1"},
        on_response_metadata=trailers.append,
    )
    expect_response(response, "t", 0)
    transport = clients.channel.transport
    expect([{"interop-transport": str(transport).encode()}], trailers, "trailers")


async def priority(clients: Clients) -> None:
    """The server reads back the priority each call carries, and none for a call without one."""
    calls: list[tuple[trevrpc.Priority | None, str]] = [
        (trevrpc.Priority(urgency=6, incremental=True), "u=6, i"),
        (trevrpc.Priority(urgency=1), "u=1"),
        (None, "none"),
    ]
    for call_priority, want in calls:
        trailers: list[trevrpc.Metadata] = []
        metadata = {"interop-priority": "1"}
        if call_priority is None:
            response = await clients.echo.unary(
                EchoRequest(message="p"), metadata=metadata, on_response_metadata=trailers.append
            )
        else:
            response = await clients.echo.unary(
                EchoRequest(message="p"),
                metadata=metadata,
                on_response_metadata=trailers.append,
                priority=call_priority,
            )
        expect_response(response, "p", 0)
        expect([{"interop-priority": want.encode()}], trailers, "trailers")


async def expect_priority_response(
    responses: ResponseStream[EchoResponse], what: str, message: str, index: int
) -> None:
    """The next response is `(message, index)`."""
    response = await responses.recv()
    if response is None:
        raise ScenarioError(f"{what}: responses ended before ({message!r}, {index})")
    expect((message, index), (response.message, response.index), f"{what}: response {index}")


async def priority_update(clients: Clients) -> None:
    """The server reads back each call's latest priority, which a priority update changes: a
    server-streaming call's with the request FIN held back, and a bidirectional call's in order
    with its requests."""
    initial = trevrpc.Priority(urgency=6, incremental=True)
    updated = trevrpc.Priority(urgency=1)
    metadata = {"interop-priority-update": "u=1"}

    async with clients.echo.server_stream(
        EchoRequest(), metadata=metadata, priority=initial, priority_updates=True
    ) as stream:
        await expect_priority_response(stream, "server stream", "u=6, i", 0)
        stream.set_priority(updated)
        await expect_priority_response(stream, "server stream", "u=1", 1)
        expect(None, await stream.recv(), "server stream: end of the responses")

    async with clients.echo.bidi(metadata=metadata, priority=initial) as call:
        await call.send(EchoRequest(message="a"))
        await expect_priority_response(call, "bidi", "u=6, i", 0)
        call.set_priority(updated)
        await call.send(EchoRequest(message="b"))
        await expect_priority_response(call, "bidi", "u=1", 1)
        await call.close_send()
        expect(None, await call.recv(), "bidi: end of the responses")


def points(response: EditionsResponse) -> list[tuple[int, int]]:
    return [(point.x, point.y) for point in response.points]


async def editions(clients: Clients) -> None:
    """A call that sets every field of an edition 2024 file's messages, and one that sets none:
    the server answers with what it decoded, transformed as interop/README.md says, and presence
    only where the request had it."""
    request = EditionsRequest(
        text="",
        count=41,
        point=EditionsPoint(x=-1, y=2),
        packed=[1, 2, 300],
        expanded=[4, 5, 70000],
        open_level=OpenLevel.HIGH,
        closed_level=ClosedLevel.HIGH,
        points=[EditionsPoint(x=1, y=2), EditionsPoint(x=3, y=4)],
    )
    response = await clients.editions.unary(request)
    expect(True, response.text_present, "full request: text_present")
    expect((True, ""), (response.has_field("text"), response.text), "full request: text")
    expect(42, response.count, "full request: count")
    expect(True, response.has_field("point"), "full request: point present")
    expect(
        (2, -1),
        (response.point.x, response.point.y) if response.point is not None else None,
        "full request: point",
    )
    expect([4, 5, 70000], list(response.packed), "full request: packed")
    expect([1, 2, 300], list(response.expanded), "full request: expanded")
    expect(
        (True, OpenLevel.HIGH),
        (response.has_field("open_level"), response.open_level),
        "full request: open_level",
    )
    expect(
        (True, ClosedLevel.HIGH),
        (response.has_field("closed_level"), response.closed_level),
        "full request: closed_level",
    )
    expect([(3, 4), (1, 2)], points(response), "full request: points")

    response = await clients.editions.unary(EditionsRequest())
    expect(False, response.text_present, "empty request: text_present")
    expect(False, response.has_field("text"), "empty request: text present")
    expect("", response.text, "empty request: text")
    expect(1, response.count, "empty request: count")
    expect(False, response.has_field("point"), "empty request: point present")
    expect([], list(response.packed), "empty request: packed")
    expect([], list(response.expanded), "empty request: expanded")
    expect(False, response.has_field("open_level"), "empty request: open_level present")
    expect(False, response.has_field("closed_level"), "empty request: closed_level present")
    expect([], points(response), "empty request: points")


class SessionStore:
    """The session ticket a channel's QUIC connection got, for the next channel to resume. A
    channel keeps its newest ticket itself, privately, and the runtime has no store to share
    between channels, so this takes it from the channel the way tests/test_early_data.py does."""

    def __init__(self) -> None:
        self.ticket: tls.SessionTicket | None = None
        self.received = asyncio.Event()

    def keep_from(self, channel: trevrpc.Channel) -> None:
        """Makes `channel` hand every session ticket it gets to this store."""

        def keep(ticket: tls.SessionTicket) -> None:
            self.ticket = ticket
            self.received.set()

        channel._keep_session_ticket = keep  # type: ignore[method-assign]  # pyrefly: ignore

    def resume(self, channel: trevrpc.Channel) -> None:
        """Makes `channel`'s first QUIC connection resume the stored session."""
        channel._session_ticket = self.ticket


async def call_early_data(client: EarlyDataEchoClient, message: str, early: str) -> None:
    """Calls EarlyDataEcho.Unary and expects its echo and the trailing metadata
    `{interop-early-data: early}`."""
    trailers: list[trevrpc.Metadata] = []
    response = await client.unary(
        EchoRequest(message=message), on_response_metadata=trailers.append
    )
    expect_response(response, message, 0)
    expect([{EARLY_DATA: early.encode()}], trailers, "trailers")


async def early_data(clients: Clients) -> None:
    """Without an early address, a call on the scenarios' channel, which sends no early data, that
    the server says did not run from it. With one, a call on a QUIC channel that has no session
    yet, then, once its session ticket is in, a call at once on a second channel that resumes
    that session, which the server says ran from early data: the relay in front of the address
    holds back the server's first flight, so the handshake cannot complete before the call goes
    out."""
    if clients.early_addr is None:
        await call_early_data(clients.early_data, "late", "0")
        return
    store = SessionStore()
    try:
        async with clients.new_channel(
            clients.early_addr, transport="quic", early_data=True
        ) as channel:
            store.keep_from(channel)
            await call_early_data(EarlyDataEchoClient(channel), "prime", "0")
            try:
                async with asyncio.timeout(SESSION_TICKET_TIMEOUT):
                    await store.received.wait()
            except TimeoutError:
                raise ScenarioError(
                    f"no session ticket within {SESSION_TICKET_TIMEOUT:g}s"
                ) from None
    except (ScenarioError, TrevRpcError) as error:
        raise ScenarioError(f"first connection: {error}") from None
    try:
        async with clients.new_channel(
            clients.early_addr, transport="quic", early_data=True
        ) as channel:
            store.resume(channel)
            await call_early_data(EarlyDataEchoClient(channel), "early", "1")
    except (ScenarioError, TrevRpcError) as error:
        raise ScenarioError(f"resumed connection: {error}") from None


def on_echo(
    scenario: Callable[[EchoClient], Awaitable[None]],
) -> Callable[[Clients], Awaitable[None]]:
    return lambda clients: scenario(clients.echo)


type Scenario = Callable[[Clients], Awaitable[None]] | str

# Every scenario of interop/README.md, in order; those this client cannot run yet name why.
SCENARIOS: dict[str, Scenario] = {
    "unary": on_echo(unary),
    "unary-metadata": on_echo(unary_metadata),
    "unary-error": on_echo(unary_error),
    "unary-retry-delay": on_echo(unary_retry_delay),
    "unary-large": on_echo(unary_large),
    "client-stream": on_echo(client_stream),
    "server-stream": on_echo(server_stream),
    "server-stream-error": on_echo(server_stream_error),
    "bidi": on_echo(bidi),
    "bidi-error": on_echo(bidi_error),
    "unary-headers": on_echo(unary_headers),
    "server-stream-headers": on_echo(server_stream_headers),
    "unreliable": unreliable,
    "droppable": droppable,
    "droppable-tagged": droppable_tagged,
    "compressed": compressed,
    "compressed-stream": compressed_stream,
    "refused-stream": refused_stream,
    "compressed-plain": compressed_plain,
    "connection-metadata": connection_metadata,
    "validation": validation,
    "transport": transport,
    "priority": priority,
    "priority-update": priority_update,
    "editions": editions,
    "early-data": early_data,
}

DEADLINE = 10.0


async def run(args: argparse.Namespace) -> int:
    selected: set[str] | None = None
    if args.scenarios is not None:
        selected = {name for name in args.scenarios.split(",") if name}
        if unknown := selected - SCENARIOS.keys():
            print(f"client: unknown scenarios: {', '.join(sorted(unknown))}", file=sys.stderr)
            return 2
    dictionaries = ()
    if args.dictionary is not None:
        data = Path(args.dictionary).read_bytes()
        dictionaries = (trevrpc.Dictionary(data, INTEROP_MESSAGE_TYPES),)

    def new_channel(address: str | None = None, **options: object) -> trevrpc.Channel:
        settings: dict[str, object] = {
            "transport": args.transport,
            "tcp_address": args.tcp_addr or args.addr,
        }
        settings.update(options)
        return trevrpc.Channel(
            address or args.addr,
            ca=args.ca,
            server_name=args.server_name,
            compression=trevrpc.Compression(dictionaries),
            **settings,  # pyrefly: ignore[bad-argument-type]
        )

    channel = new_channel()
    try:
        try:
            await channel.connect()
        except TrevRpcError as error:
            print(f"client: could not connect: {error}", file=sys.stderr)
            return 1
        if args.expect_transport is not None and args.expect_transport != channel.transport:
            print(
                f"client: connected over {channel.transport}, expected {args.expect_transport}",
                file=sys.stderr,
            )
            return 1
        clients = Clients(
            channel,
            new_channel,
            EchoClient(channel),
            CompressedEchoClient(channel),
            RefusingEchoClient(channel),
            UnreliableEchoClient(channel),
            DroppableEchoClient(channel),
            ValidatedEchoClient(channel),
            EditionsEchoClient(channel),
            EarlyDataEchoClient(channel),
            args.early_addr,
        )
        passed = True
        for name, scenario in SCENARIOS.items():
            if selected is not None and name not in selected:
                print(f"skip {name}: the server does not support it", flush=True)
            elif isinstance(scenario, str):
                print(f"skip {name}: {scenario}", flush=True)
            else:
                try:
                    async with asyncio.timeout(DEADLINE):
                        await scenario(clients)
                except TimeoutError:
                    passed = False
                    print(f"fail {name}: no result within {DEADLINE:g}s", flush=True)
                except (ScenarioError, TrevRpcError) as error:
                    passed = False
                    print(f"fail {name}: {error}", flush=True)
                else:
                    print(f"ok {name}", flush=True)
        return 0 if passed else 1
    finally:
        await channel.close()


def main() -> int:
    parser = argparse.ArgumentParser(prog="trevrpc-interop-python")
    commands = parser.add_subparsers(dest="command", required=True)
    client = commands.add_parser("client", help="run the interop scenarios against a server")
    client.add_argument("--addr", required=True)
    client.add_argument("--ca", required=True)
    client.add_argument("--server-name", default="localhost")
    client.add_argument("--transport", choices=("quic", "tcp", "auto"), default="quic")
    client.add_argument("--tcp-addr")
    client.add_argument("--expect-transport", choices=("quic", "qmux"))
    client.add_argument("--dictionary")
    client.add_argument("--scenarios")
    client.add_argument("--early-addr")
    trevrpc_bench.add_parser(commands)
    args = parser.parse_args()
    if args.command == "bench":
        return trevrpc_bench.main(args)
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
