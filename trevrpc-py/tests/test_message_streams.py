"""Message streams of droppable and unreliable methods against the test server's native QUIC side:
negotiation, sending and receiving them, `supersede_requests`, STREAM_COUNT, the streams a client
stops, and the limits that apply to them. The parts of the sender and intake on their own are in
`test_message_flow`.

Tests that need the client's request streams to stay unsent hold back what its connection sends
(`stalled`), instead of racing the event loop; the rest wait on what the test server saw, through
its `Signal`s."""

from __future__ import annotations

import asyncio
import contextlib
import unittest
from collections.abc import Generator
from typing import override
from unittest import mock

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Delivery, Method, MethodCompression, MethodKind, TrevRpcError
from trevrpc._frames import FrameType, encode_frame
from trevrpc._message_flow import (
    MESSAGE_STREAM_LIMIT,
    MessageStreamIntake,
    MessageStreamSender,
)
from trevrpc._quic import QuicTransport
from trevrpc._varint import encode_varint

from .clock import stepped_clock
from .server import HANG_GUARD, WAIT, ServerCall, TestServer, start_server


def method(
    kind: MethodKind,
    name: str,
    *,
    requests: Delivery = Delivery.DROPPABLE,
    responses: Delivery = Delivery.DROPPABLE,
    compression: MethodCompression = MethodCompression.UNSPECIFIED,
) -> Method[StringValue, StringValue]:
    return Method(
        f"/test.Echo/{name}",
        kind,
        StringValue,
        StringValue,
        request_delivery=requests,
        response_delivery=responses,
        compression=compression,
    )


DROPPABLE = method(MethodKind.BIDI_STREAMING, "Droppable")
UNRELIABLE = method(
    MethodKind.BIDI_STREAMING,
    "Unreliable",
    requests=Delivery.UNRELIABLE,
    responses=Delivery.UNRELIABLE,
)
SINK = method(MethodKind.CLIENT_STREAMING, "Sink", responses=Delivery.RELIABLE)
"""Droppable requests, answered with the requests joined once they ended."""
SCRIPTED = method(MethodKind.SERVER_STREAMING, "Scripted", requests=Delivery.RELIABLE)
"""Droppable responses, which the test's script sends."""
LARGE = "".join(chr(33 + (i * 7919) % 90) for i in range(4096))
"""Too large for a datagram."""


@contextlib.contextmanager
def stalled(connection: QuicTransport) -> Generator[None]:
    """Holds back everything the connection would send until the block ends: what the call writes
    meanwhile stays in aioquic, unsent."""

    def hold() -> None:
        connection._transmit_scheduled = False

    with mock.patch.object(connection, "_transmit", hold):
        yield
    connection._transmit()


@contextlib.contextmanager
def entered(owner: type, name: str) -> Generator[asyncio.Event]:
    """Sets the event once something calls the coroutine method `owner.name`, which still runs,
    until the block ends: what the test waits on to know a call is waiting there."""
    original = getattr(owner, name)
    waiting = asyncio.Event()

    async def spy(*args: object) -> None:
        waiting.set()
        await original(*args)

    with mock.patch.object(owner, name, spy):
        yield waiting


def prefix(call: ServerCall, flow: int | None = None, stream_type: int = 0) -> bytes:
    """The start of a message stream of the call's flow: its type and flow ID."""
    return encode_varint(stream_type) + encode_varint(call.flow if flow is None else flow)


class MessageStreamTest(unittest.IsolatedAsyncioTestCase):
    server: TestServer
    channel: trevrpc.Channel
    max_uni_streams: int | None = None

    @override
    async def asyncSetUp(self) -> None:
        self.server = await start_server(max_uni_streams=self.max_uni_streams)
        self.addCleanup(self.server.close)
        self.channel = self.new_channel()

    def new_channel(self, **options: object) -> trevrpc.Channel:
        channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.port}",
            ca=self.server.ca,
            server_name="localhost",
            transport="quic",
            **options,  # pyrefly: ignore[bad-argument-type]
        )
        self.addAsyncCleanup(channel.close)
        return channel

    def connection(self) -> QuicTransport:
        connection = self.channel._connection
        assert isinstance(connection, QuicTransport)
        return connection

    async def sink(self) -> trevrpc.ClientStreamingCall[StringValue, StringValue]:
        """A client-streaming call to `SINK`, once its ANSWER and HEADERS came."""
        call = self.channel.client_stream(SINK)
        self.addAsyncCleanup(call.aclose)
        await asyncio.wait_for(call.headers(), WAIT)
        return call

    async def echo(
        self,
        values: list[str],
        m: Method[StringValue, StringValue] = DROPPABLE,
        channel: trevrpc.Channel | None = None,
        *,
        answered: bool = True,
    ) -> tuple[list[str], trevrpc.Status]:
        """Sends `values`, reading each echo before the next send, then ends the requests. The
        test server sends HEADERS right after the ANSWER, so with `answered` the first request
        is sent once the client knows whether the server takes request message streams."""
        responses: list[str] = []
        async with (channel or self.channel).bidi_stream(m) as call:
            if answered:
                await asyncio.wait_for(call.headers(), WAIT)
            for value in values:
                await call.send(StringValue(value=value))
                response = await asyncio.wait_for(call.recv(), WAIT)
                assert response is not None
                responses.append(response.value)
            await call.close_send()
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
            return responses, await call.status()

    async def collect(self, call: trevrpc.ResponseStream[StringValue]) -> list[str]:
        return [message.value async for message in call]

    async def wait_stopped(self, *stream_ids: int) -> None:
        """Waits until the client stopped each stream, and checks it did so with code 1."""
        stopped = self.server.stopped_streams
        await self.server.changed.wait_until(lambda: all(i in stopped for i in stream_ids))
        self.assertEqual([stopped[i] for i in stream_ids], [1] * len(stream_ids))


class ReceiveTest(MessageStreamTest):
    async def test_responses_of_a_droppable_method_arrive_on_message_streams(self) -> None:
        values = [str(i) for i in range(5)]
        responses, status = await self.echo(values)
        self.assertCountEqual(responses, values)
        call = self.server.calls[0]
        self.assertTrue(call.message_streams)
        self.assertEqual(call.streams_sent, 5)
        self.assertEqual(call.datagrams_sent, 0)
        self.assertEqual(status.metadata["received"], b"5")

    async def test_a_server_stream_receives_its_messages_with_the_stream_count(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send_headers()
            for value in "abc":
                call.message_stream(call.message(value))
            call.send_status(stream_count=3)

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertCountEqual(await self.collect(call), ["a", "b", "c"])
        self.assertTrue(self.server.calls[0].message_streams)

    async def test_compressed_messages_travel_on_message_streams(self) -> None:
        compressed = method(
            MethodKind.BIDI_STREAMING, "Droppable", compression=MethodCompression.MESSAGE
        )
        channel = self.new_channel(compression=trevrpc.Compression())
        values: list[str] = ["x" * 1000, "y" * 1000]
        responses, _ = await self.echo(values, compressed, channel)
        self.assertCountEqual(responses, values)
        call = self.server.calls[0]
        self.assertEqual(call.response_frames, [FrameType.ZSTD_MESSAGE] * 2)
        self.assertEqual(call.streams_sent, 2)

    async def test_a_call_waits_for_the_streams_the_count_announced(self) -> None:
        release = asyncio.Event()

        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.send_status(stream_count=2)
            await release.wait()
            for value in "ab":
                call.message_stream(call.message(value))

        self.server.script = script
        clock = stepped_clock(self)
        with entered(MessageStreamIntake, "await_streams") as waiting:
            async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
                collected = asyncio.create_task(self.collect(call))
                # The client has the STATUS and waits: only the streams can end the responses.
                await asyncio.wait_for(waiting.wait(), WAIT)
                # Well past the datagram count's 10 ms, which a time limit here would end at, and
                # short of the connection's idle timeout.
                await clock.advance(5)
                self.assertFalse(collected.done())
                release.set()
                self.assertCountEqual(await asyncio.wait_for(collected, WAIT), ["a", "b"])
                await call.status()

    async def test_a_lost_connection_during_the_wait_fails_the_call(self) -> None:
        for how, code in (
            ("the server closes it", Code.UNAVAILABLE),
            ("the client", Code.CANCELLED),
        ):
            with self.subTest(how):
                await self.lose_the_connection_during_the_wait(code, how == "the client")

    async def lose_the_connection_during_the_wait(self, code: Code, by_client: bool) -> None:
        async def script(call: ServerCall) -> None:
            call.send_headers()
            # The counted stream never comes.
            call.send_status(stream_count=1)

        self.server.script = script
        channel = self.new_channel()
        with entered(MessageStreamIntake, "await_streams") as waiting:
            call = channel.server_stream(SCRIPTED, StringValue(value="go"))
            collected = asyncio.create_task(self.collect(call))
            await asyncio.wait_for(waiting.wait(), WAIT)
            self.assertFalse(collected.done())
            if by_client:
                await channel.close()
            else:
                (await self.server.call(len(self.server.calls) - 1)).drop()
            with self.assertRaises(TrevRpcError) as raised:
                await asyncio.wait_for(collected, WAIT)
        self.assertEqual(raised.exception.code, code)
        with self.assertRaises(TrevRpcError):
            await call.status()
        self.server.calls.clear()

    async def test_a_malformed_stream_during_the_wait_fails_the_call_with_internal(self) -> None:
        release = asyncio.Event()

        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.send_status(stream_count=1)
            await release.wait()
            frame = encode_frame(FrameType.MESSAGE, b"")
            call.open_stream(prefix(call) + frame + frame)

        self.server.script = script
        with entered(MessageStreamIntake, "await_streams") as waiting:
            async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
                collected = asyncio.create_task(self.collect(call))
                await asyncio.wait_for(waiting.wait(), WAIT)
                release.set()
                with self.assertRaises(TrevRpcError) as raised:
                    await asyncio.wait_for(collected, WAIT)
        self.assertEqual(raised.exception.code, Code.INTERNAL)

    async def test_a_reset_stream_is_dropped_and_the_call_goes_on(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send_headers()
            partial = call.open_stream(
                prefix(call) + encode_frame(FrameType.MESSAGE, b"lost")[:3], False
            )
            call.reset_stream(partial, 7)
            call.message_stream(call.message("kept"))
            call.send_status(stream_count=1)

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await self.collect(call), ["kept"])

    async def test_a_stream_ending_before_its_flow_id_is_ignored(self) -> None:
        sent: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            # The type and half of a two-byte flow ID, then FIN.
            sent.append(call.open_stream(b"\x00\x40"))
            call.message_stream(call.message("kept"))
            call.send_status(stream_count=1)

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await self.collect(call), ["kept"])
        self.assertNotIn(sent[0], self.server.stopped_streams)

    async def test_more_streams_than_the_servers_credit_all_arrive(self) -> None:
        # The server may have 128 open at once: the rest wait for the client to return credit as
        # its call takes the messages.
        total = 300

        async def script(call: ServerCall) -> None:
            call.send_headers()
            for i in range(total):
                call.message_stream(call.message(str(i)))
            call.send_status(stream_count=total)

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            values = await asyncio.wait_for(self.collect(call), HANG_GUARD)
        self.assertCountEqual(values, [str(i) for i in range(total)])

    async def test_a_message_of_the_largest_frame_fits_the_servers_window(self) -> None:
        # The windows follow the channel's frame size: this message is the largest it takes.
        channel = self.new_channel(max_frame_size=64 * 1024)
        value = "x" * (64 * 1024 - 4)
        responses, _ = await self.echo([value], DROPPABLE, channel)
        self.assertEqual(responses, [value])
        self.assertEqual(self.server.calls[0].streams_sent, 1)
        self.assertEqual(self.server.calls[0].stream_requests, 1)

    async def test_a_stream_of_skipped_frames_longer_than_its_window_arrives(self) -> None:
        # The server's window on the stream is one frame and its header, 1 KiB here, which the
        # skipped frames fill many times over.
        channel = self.new_channel(max_frame_size=1000)
        unknown = encode_varint(0x21) + encode_varint(500) + b"x" * 500

        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.open_stream(prefix(call) + unknown * 40 + call.message("kept"))
            call.send_status(stream_count=1)

        self.server.script = script
        async with channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await asyncio.wait_for(self.collect(call), WAIT), ["kept"])

    async def test_a_frame_over_the_calls_limit_fails_it_before_its_payload_arrives(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send_headers()
            # A frame of 1000 bytes declared, ten of them sent, and no FIN.
            header = encode_varint(FrameType.MESSAGE) + encode_varint(1000)
            call.open_stream(prefix(call) + header + b"x" * 10, False)

        self.server.script = script
        async with self.channel.server_stream(
            SCRIPTED, StringValue(value="go"), max_frame_size=100
        ) as call:
            with self.assertRaises(TrevRpcError) as raised:
                await asyncio.wait_for(self.collect(call), WAIT)
        self.assertEqual(raised.exception.code, Code.RESOURCE_EXHAUSTED)


class StopTest(MessageStreamTest):
    async def test_streams_that_belong_to_no_call_are_stopped_and_ignored(self) -> None:
        stopped: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            half_a_frame = encode_frame(FrameType.MESSAGE, b"unfinished")[:4]
            for head in (
                prefix(call, stream_type=7),  # an unknown type
                prefix(call, stream_type=0x1F * 2 + 0x21),  # grease
                prefix(call, flow=0),
                prefix(call, flow=call.flow + 40),  # an unknown flow
            ):
                stopped.append(call.open_stream(head + half_a_frame, False))
            call.message_stream(call.message("kept"))
            call.send_status(stream_count=1)

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await self.collect(call), ["kept"])
        await self.wait_stopped(*stopped)

    async def test_a_stream_for_an_ended_flow_is_stopped(self) -> None:
        release = asyncio.Event()
        late: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.send_status()
            await release.wait()
            late.append(
                call.open_stream(prefix(call) + encode_frame(FrameType.MESSAGE, b"x")[:3], False)
            )

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await self.collect(call), [])
        release.set()
        await self.server.changed.wait_until(lambda: bool(late))
        await self.wait_stopped(late[0])

    async def test_a_stream_for_a_direction_that_does_not_stream_is_stopped(self) -> None:
        stopped: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            stopped.append(call.open_stream(prefix(call) + call.message("x")[:3], False))
            call.send(call.message("done"))
            call.send_status()

        self.server.script = script
        # Its requests are droppable, so it has a flow, but its response is a single message.
        scripted = method(MethodKind.CLIENT_STREAMING, "Scripted", responses=Delivery.RELIABLE)
        async with self.channel.client_stream(scripted) as call:
            await call.send(StringValue(value="go"))
            reply = await call.close_and_recv()
        self.assertEqual(reply.value, "done")
        await self.wait_stopped(*stopped)

    async def test_a_stream_still_being_read_when_the_responses_end_is_stopped(self) -> None:
        stalled_streams: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            # The start of a message that never finishes.
            stalled_streams.append(
                call.open_stream(
                    prefix(call) + encode_frame(FrameType.MESSAGE, b"x" * 50)[:10], False
                )
            )
            call.send_status()

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            self.assertEqual(await self.collect(call), [])
        await self.wait_stopped(*stalled_streams)

    async def test_streams_of_a_call_that_failed_are_stopped(self) -> None:
        stopped: list[int] = []

        async def script(call: ServerCall) -> None:
            call.send_headers()
            frame = encode_frame(FrameType.MESSAGE, b"")
            call.open_stream(prefix(call) + frame + frame)
            stopped.append(call.open_stream(prefix(call) + frame[:1], False))

        self.server.script = script
        async with self.channel.server_stream(SCRIPTED, StringValue(value="go")) as call:
            with self.assertRaises(TrevRpcError):
                await asyncio.wait_for(self.collect(call), WAIT)
        await self.server.changed.wait_until(lambda: bool(stopped))
        await self.wait_stopped(*stopped)


class SendTest(MessageStreamTest):
    async def test_requests_use_message_streams_once_the_answer_accepted_them(self) -> None:
        gate = asyncio.Event()
        self.server.answer_gate = gate
        async with self.channel.bidi_stream(DROPPABLE) as call:
            # Before the ANSWER, requests stay on the call's stream.
            await call.send(StringValue(value="before"))
            server_call = await self.server.call()
            await self.server.changed.wait_until(lambda: server_call.values == ["before"])
            self.assertEqual(server_call.stream_requests, 0)
            gate.set()
            await asyncio.wait_for(call.headers(), WAIT)
            await call.send(StringValue(value="after"))
            await call.close_send()
            responses = await asyncio.wait_for(self.collect(call), WAIT)
        self.assertCountEqual(responses, ["before", "after"])
        self.assertEqual(server_call.stream_requests, 1)
        self.assertEqual(server_call.client_stream_count, 1)
        self.assertEqual(server_call.message_streams, True)

    async def test_requests_stay_on_the_stream_when_the_server_does_not_answer_them(self) -> None:
        self.server.message_streams = False
        responses, _ = await self.echo(["a", "b"])
        self.assertEqual(responses, ["a", "b"])
        call = self.server.calls[0]
        self.assertEqual((call.stream_requests, call.client_stream_count), (0, 0))
        self.assertEqual(call.values, ["a", "b"])

    async def test_unreliable_requests_too_large_for_a_datagram_use_a_message_stream(self) -> None:
        async with self.channel.bidi_stream(UNRELIABLE) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            for value in ("small", LARGE):
                await call.send(StringValue(value=value))
                response = await asyncio.wait_for(call.recv(), WAIT)
                assert response is not None
                self.assertEqual(response.value, value)
            await call.close_send()
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        server_call = self.server.calls[0]
        self.assertEqual((server_call.datagram_requests, server_call.stream_requests), (1, 1))
        self.assertEqual((server_call.client_count, server_call.client_stream_count), (1, 1))
        # The large response went the same way.
        self.assertEqual((server_call.datagrams_sent, server_call.streams_sent), (1, 1))

    async def test_a_message_too_large_for_a_datagram_keeps_its_tag_on_the_stream(self) -> None:
        async with self.channel.bidi_stream(UNRELIABLE) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            call.supersede_requests(trevrpc.before_group(2))
            # Of an older group: dropped when it falls back to a message stream, and `send()`
            # still succeeds. The small ones are datagrams, which tags do not affect.
            await call.send(StringValue(value=LARGE), group=1)
            await call.send(StringValue(value="small"), group=1)
            response = await asyncio.wait_for(call.recv(), WAIT)
            assert response is not None
            self.assertEqual(response.value, "small")
            await call.send(StringValue(value=LARGE + "!"), group=2)
            response = await asyncio.wait_for(call.recv(), WAIT)
            assert response is not None
            self.assertEqual(response.value, LARGE + "!")
            await call.close_send()
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        server_call = self.server.calls[0]
        self.assertEqual((server_call.datagram_requests, server_call.stream_requests), (1, 1))
        self.assertEqual((server_call.client_count, server_call.client_stream_count), (1, 1))

    async def test_a_message_sent_in_a_datagram_is_not_a_message_stream(self) -> None:
        async with self.channel.bidi_stream(UNRELIABLE) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            await call.send(StringValue(value="small"))
            await asyncio.wait_for(call.recv(), WAIT)
            await call.close_send()
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
        self.assertEqual(self.server.calls[0].client_stream_count, 0)

    async def test_the_sixteenth_stream_is_the_last_open_at_once(self) -> None:
        total = MESSAGE_STREAM_LIMIT + 1
        async with self.channel.client_stream(SINK) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            with entered(MessageStreamSender, "wait") as waiting:
                with stalled(self.connection()):
                    for i in range(MESSAGE_STREAM_LIMIT):
                        await call.send(StringValue(value=str(i)))
                    last = asyncio.create_task(
                        call.send(StringValue(value=str(MESSAGE_STREAM_LIMIT)))
                    )
                    # The seventeenth message waits for a stream, and does not go on the call's.
                    await asyncio.wait_for(waiting.wait(), WAIT)
                    self.assertFalse(last.done())
                await asyncio.wait_for(last, WAIT)
            reply = await call.close_and_recv()
        self.assertEqual(reply.value, ",".join(str(i) for i in range(total)))
        server_call = self.server.calls[0]
        self.assertEqual(
            (server_call.stream_requests, server_call.client_stream_count), (total, total)
        )

    async def test_sending_waits_for_the_servers_stream_credit(self) -> None:
        # The server lets the client have one stream open: the next message goes once the
        # server's call took the first, and its credit came back.
        server = await start_server(max_uni_streams=1)
        self.addCleanup(server.close)
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.port}", ca=server.ca, server_name="localhost", transport="quic"
        )
        self.addAsyncCleanup(channel.close)
        async with channel.client_stream(SINK) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            for value in "abc":
                await asyncio.wait_for(call.send(StringValue(value=value)), WAIT)
            reply = await call.close_and_recv()
        self.assertEqual(reply.value, "a,b,c")
        self.assertEqual(server.calls[0].stream_requests, 3)

    async def test_requests_stay_on_the_stream_over_qmux(self) -> None:
        channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.tcp_port}",
            ca=self.server.ca,
            server_name="localhost",
            transport="tcp",
        )
        self.addAsyncCleanup(channel.close)
        responses, _ = await self.echo(["a", "b"], DROPPABLE, channel)
        self.assertEqual(responses, ["a", "b"])
        call = self.server.calls[0]
        self.assertEqual((call.flow, call.message_streams), (0, False))
        self.assertEqual((call.stream_requests, call.streams_sent), (0, 0))

    async def test_reliable_methods_do_not_ask_for_message_streams(self) -> None:
        reliable = method(
            MethodKind.BIDI_STREAMING,
            "Bidi",
            requests=Delivery.RELIABLE,
            responses=Delivery.RELIABLE,
        )
        await self.echo(["a"], reliable, answered=False)
        call = self.server.calls[0]
        self.assertEqual((call.flow, call.message_streams), (0, False))

    async def test_a_send_waiting_for_credit_ends_with_the_deadline(self) -> None:
        server = await start_server(max_uni_streams=0)
        self.addCleanup(server.close)
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.port}", ca=server.ca, server_name="localhost", transport="quic"
        )
        self.addAsyncCleanup(channel.close)
        async with channel.client_stream(SINK, timeout=0.5) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            with self.assertRaises(TrevRpcError) as raised:
                await asyncio.wait_for(call.send(StringValue(value="a")), HANG_GUARD)
        self.assertEqual(raised.exception.code, Code.DEADLINE_EXCEEDED)
        # It never went on the call's stream.
        await server.changed.wait_until(lambda: len(server.calls) == 1)
        self.assertEqual(server.calls[0].values, [])

    async def test_a_cancelled_call_resets_the_streams_that_were_not_sent(self) -> None:
        async with self.channel.client_stream(SINK) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            with stalled(self.connection()):
                for value in "ab":
                    await call.send(StringValue(value=value))
                await call.aclose()
        await self.server.changed.wait_until(lambda: len(self.server.reset_streams) == 2)
        self.assertEqual(sorted(self.server.reset_streams.values()), [1, 1])


class StoppedStreamTest(MessageStreamTest):
    """Request message streams that the server stops (STOP_SENDING) before their data went out."""

    def count_stops(self, total: int) -> asyncio.Event:
        """An event set once the client has dealt with `total` stopped streams."""
        done = asyncio.Event()
        stopped = 0
        stop = MessageStreamSender._stopped

        def spy(sender: MessageStreamSender, stream_id: int) -> None:
            nonlocal stopped
            stop(sender, stream_id)
            stopped += 1
            if stopped >= total:
                done.set()

        self.enterContext(mock.patch.object(MessageStreamSender, "_stopped", spy))
        return done

    async def test_a_stopped_stream_is_dropped_and_not_counted(self) -> None:
        call = await self.sink()
        stopped = self.count_stops(1)
        with stalled(self.connection()):
            await call.send(StringValue(value="a"))
            await call.send(StringValue(value="b"))
            self.server.stop_client_stream(2)
            await asyncio.wait_for(stopped.wait(), WAIT)
        reply = await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(reply.value, "b")
        server_call = self.server.calls[0]
        # The count leaves the stopped stream out, so the server does not wait for it.
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (1, 1))
        # aioquic answered the STOP_SENDING with a RESET_STREAM, which copies its code.
        await self.server.changed.wait_until(lambda: self.server.reset_streams.get(2) == 1)
        self.assertNotIn(6, self.server.reset_streams)

    async def test_more_stopped_streams_than_the_limit_do_not_block_later_sends(self) -> None:
        call = await self.sink()
        total = MESSAGE_STREAM_LIMIT + 4
        stopped = self.count_stops(MESSAGE_STREAM_LIMIT)
        with stalled(self.connection()):
            for i in range(MESSAGE_STREAM_LIMIT):
                await call.send(StringValue(value=str(i)))
            for i in range(MESSAGE_STREAM_LIMIT):
                self.server.stop_client_stream(2 + 4 * i)
            await asyncio.wait_for(stopped.wait(), WAIT)
            # Every slot is free again: these do not wait for a stream to finish.
            for i in range(MESSAGE_STREAM_LIMIT, total):
                await asyncio.wait_for(call.send(StringValue(value=str(i))), WAIT)
        reply = await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(reply.value, ",".join(str(i) for i in range(MESSAGE_STREAM_LIMIT, total)))
        self.assertEqual(self.server.calls[0].client_stream_count, total - MESSAGE_STREAM_LIMIT)


class SupersedeTest(MessageStreamTest):
    async def test_it_resets_the_streams_still_being_written_and_keeps_the_newest(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            for value in ("a", "b", "c"):
                await call.send(StringValue(value=value))
            call.supersede_requests()
            await call.send(StringValue(value="newest"))
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "newest")
        server_call = self.server.calls[0]
        # The count is exact: only the stream that was not abandoned.
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (1, 1))
        await self.server.changed.wait_until(lambda: len(self.server.reset_streams) == 3)
        self.assertEqual(self.server.reset_streams, {2: 1, 6: 1, 10: 1})

    async def test_a_stream_whose_end_went_out_is_never_reset(self) -> None:
        call = await self.sink()
        server_call = await self.server.call()
        for value in ("a", "b"):
            await call.send(StringValue(value=value))
        await self.server.changed.wait_until(lambda: server_call.values == ["a", "b"])
        call.supersede_requests()
        await call.send(StringValue(value="c"))
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "a,b,c")
        self.assertEqual(server_call.client_stream_count, 3)
        self.assertEqual(self.server.reset_streams, {})

    async def test_it_drops_the_messages_waiting_for_a_stream_credit(self) -> None:
        server = await start_server(max_uni_streams=1)
        self.addCleanup(server.close)
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.port}", ca=server.ca, server_name="localhost", transport="quic"
        )
        self.addAsyncCleanup(channel.close)
        call = channel.client_stream(SINK)
        self.addAsyncCleanup(call.aclose)
        await asyncio.wait_for(call.headers(), WAIT)
        connection = channel._connection
        assert isinstance(connection, QuicTransport)
        with entered(MessageStreamSender, "wait") as waiting, stalled(connection):
            # The first message takes the server's only stream, which then cannot go out; the
            # second waits for credit.
            await call.send(StringValue(value="a"))
            second = asyncio.create_task(call.send(StringValue(value="b")))
            await asyncio.wait_for(waiting.wait(), WAIT)
            call.supersede_requests()
            # `send()` returns: the message was dropped, not an error.
            await asyncio.wait_for(second, WAIT)
        # The reset stream gives the server's credit back, for the newest message.
        await asyncio.wait_for(call.send(StringValue(value="newest")), WAIT)
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "newest")
        self.assertEqual(server.calls[0].client_stream_count, 1)
        await server.changed.wait_until(lambda: server.reset_streams == {2: 1})

    async def test_it_drops_a_message_that_waited_for_the_send_lock(self) -> None:
        call = await self.sink()
        with entered(MessageStreamSender, "wait") as waiting, stalled(self.connection()):
            for i in range(MESSAGE_STREAM_LIMIT):
                await call.send(StringValue(value=str(i)))
            # The 17th holds the send lock, waiting for a stream, and the 18th queues behind it.
            held = asyncio.create_task(call.send(StringValue(value="held")))
            queued = asyncio.create_task(call.send(StringValue(value="queued")))
            await asyncio.wait_for(waiting.wait(), WAIT)
            call.supersede_requests()
            await asyncio.wait_for(asyncio.gather(held, queued), WAIT)
            # Sent after the call, so it is not affected.
            await asyncio.wait_for(call.send(StringValue(value="newest")), WAIT)
        reply = await call.close_and_recv()
        self.assertEqual(reply.value, "newest")

    async def sent_values(
        self, call: trevrpc.ClientStreamingCall[StringValue, StringValue]
    ) -> list[str]:
        """The requests the server read, once the call is closed, in no particular order."""
        reply = await asyncio.wait_for(call.close_and_recv(), WAIT)
        return sorted(reply.value.split(","))

    async def test_superseding_before_a_group_keeps_the_messages_of_newer_groups(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="old1"), group=1)
            await call.send(StringValue(value="old2"), group=1)
            await call.send(StringValue(value="key"), group=2)
            call.supersede_requests(trevrpc.before_group(2))
            await call.send(StringValue(value="next"), group=2)
        self.assertEqual(await self.sent_values(call), ["key", "next"])
        server_call = self.server.calls[0]
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (2, 2))
        await self.server.changed.wait_until(lambda: len(self.server.reset_streams) == 2)
        self.assertEqual(self.server.reset_streams, {2: 1, 6: 1})

    async def test_superseding_from_a_layer_keeps_the_lower_layers(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="base1"), group=1)
            await call.send(StringValue(value="shed1"), group=1, layer=1)
            await call.send(StringValue(value="base2"), group=2)
            await call.send(StringValue(value="shed2"), group=2, layer=2)
            call.supersede_requests(trevrpc.from_layer(1))
        self.assertEqual(await self.sent_values(call), ["base1", "base2"])
        server_call = self.server.calls[0]
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (2, 2))
        await self.server.changed.wait_until(lambda: len(self.server.reset_streams) == 2)
        self.assertEqual(self.server.reset_streams, {6: 1, 14: 1})

    async def test_several_filters_abandon_what_any_of_them_selects(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="older"), group=1)
            await call.send(StringValue(value="shed"), group=3, layer=1)
            await call.send(StringValue(value="kept"), group=3)
            call.supersede_requests(trevrpc.before_group(2), trevrpc.from_layer(1))
        self.assertEqual(await self.sent_values(call), ["kept"])
        self.assertEqual(self.server.calls[0].client_stream_count, 1)

    async def test_without_a_filter_it_abandons_every_message_whatever_its_tag(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="a"), group=7, layer=3)
            await call.send(StringValue(value="b"))
            call.supersede_requests()
            await call.send(StringValue(value="newest"), group=1)
        self.assertEqual(await self.sent_values(call), ["newest"])
        self.assertEqual(self.server.calls[0].client_stream_count, 1)

    async def test_a_filter_that_selects_nothing_abandons_nothing(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="a"), group=2)
            await call.send(StringValue(value="b"), group=3, layer=1)
            call.supersede_requests(trevrpc.before_group(2), trevrpc.from_layer(2))
        self.assertEqual(await self.sent_values(call), ["a", "b"])
        self.assertEqual(self.server.reset_streams, {})

    async def test_it_drops_only_the_waiting_messages_a_filter_selects(self) -> None:
        call = await self.sink()
        with entered(MessageStreamSender, "wait") as waiting, stalled(self.connection()):
            for i in range(MESSAGE_STREAM_LIMIT):
                await call.send(StringValue(value=str(i)), group=2)
            # The 17th holds the send lock, waiting for a stream, and the 18th queues behind it.
            held = asyncio.create_task(call.send(StringValue(value="held"), group=1))
            queued = asyncio.create_task(call.send(StringValue(value="queued"), group=2))
            await asyncio.wait_for(waiting.wait(), WAIT)
            call.supersede_requests(trevrpc.before_group(2))
            # The older message is dropped: its `send()` returns while every stream is still open.
            await asyncio.wait_for(held, WAIT)
            self.assertFalse(queued.done())
        await asyncio.wait_for(queued, WAIT)
        values = await self.sent_values(call)
        self.assertEqual(values, sorted([*map(str, range(MESSAGE_STREAM_LIMIT)), "queued"]))

    async def test_it_drops_a_message_queued_for_the_send_lock_by_its_tag(self) -> None:
        call = await self.sink()
        with entered(MessageStreamSender, "wait") as waiting, stalled(self.connection()):
            for i in range(MESSAGE_STREAM_LIMIT):
                await call.send(StringValue(value=str(i)), group=2)
            held = asyncio.create_task(call.send(StringValue(value="held"), group=2))
            queued = asyncio.create_task(call.send(StringValue(value="queued"), group=1))
            await asyncio.wait_for(waiting.wait(), WAIT)
            call.supersede_requests(trevrpc.before_group(2))
            # The queued message is dropped once it gets the lock; the held one is not selected.
            self.assertFalse(held.done())
        await asyncio.wait_for(asyncio.gather(held, queued), WAIT)
        values = await self.sent_values(call)
        self.assertEqual(values, sorted([*map(str, range(MESSAGE_STREAM_LIMIT)), "held"]))

    async def test_before_group_also_drops_the_older_groups_sent_after_it(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="old"), group=1)
            call.supersede_requests(trevrpc.before_group(5))
            # Below the floor: `send()` succeeds, and nothing goes out.
            await call.send(StringValue(value="late"), group=1)
            await call.send(StringValue(value="untagged"))
            await call.send(StringValue(value="newer"), group=5)
        self.assertEqual(await self.sent_values(call), ["newer"])
        self.assertEqual(self.server.calls[0].client_stream_count, 1)

    async def test_a_supersede_without_before_group_does_not_affect_later_messages(self) -> None:
        call = await self.sink()
        with stalled(self.connection()):
            await call.send(StringValue(value="old"), group=1)
            call.supersede_requests(trevrpc.from_layer(1))
            await call.send(StringValue(value="late"), group=1)
        self.assertEqual(await self.sent_values(call), ["late", "old"])

    async def test_the_bidirectional_call_takes_tags_and_filters(self) -> None:
        async with self.channel.bidi_stream(DROPPABLE) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            with stalled(self.connection()):
                await call.send(StringValue(value="old"), group=1)
                await call.send(StringValue(value="key"), group=2)
                call.supersede_requests(trevrpc.before_group(2))
            await call.close_send()
            self.assertEqual(await asyncio.wait_for(self.collect(call), WAIT), ["key"])
        server_call = self.server.calls[0]
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (1, 1))

    async def test_a_tag_out_of_range_is_refused_before_anything_is_sent(self) -> None:
        call = await self.sink()
        for options in ({"group": -1}, {"group": 2**64}, {"layer": 256}, {"layer": -1}):
            with self.assertRaises(ValueError):
                await call.send(StringValue(value="x"), **options)
        with self.assertRaises(ValueError):
            trevrpc.before_group(-1)
        with self.assertRaises(ValueError):
            trevrpc.from_layer(256)
        await call.send(StringValue(value="ok"), group=2**64 - 1, layer=255)
        self.assertEqual(await self.sent_values(call), ["ok"])

    async def test_an_urgency_is_validated_and_the_message_still_goes_on_its_stream(self) -> None:
        call = await self.sink()
        for urgency in (-1, -100):
            with self.assertRaises(ValueError):
                await call.send(StringValue(value="x"), urgency=urgency)
        for bad in (1.5, "1", True):
            with self.assertRaises(TypeError):
                await call.send(StringValue(value="x"), urgency=bad)  # pyrefly: ignore[bad-argument-type]
        # Accepted, and without effect on aioquic: 0 to 7, larger counts as 7, group and layer
        # still select what a supersede abandons.
        for urgency in (0, 3, 7, 200):
            await call.send(StringValue(value=str(urgency)), urgency=urgency)
        await call.send(StringValue(value="tagged"), group=2, layer=1, urgency=0)
        self.assertEqual(await self.sent_values(call), ["0", "200", "3", "7", "tagged"])

    async def test_it_does_nothing_before_the_answer(self) -> None:
        gate = asyncio.Event()
        self.server.answer_gate = gate
        call = self.channel.bidi_stream(DROPPABLE)
        self.addAsyncCleanup(call.aclose)
        await call.send(StringValue(value="a"))
        call.supersede_requests()
        await call.send(StringValue(value="b"))
        server_call = await self.server.call()
        await self.server.changed.wait_until(lambda: server_call.values == ["a", "b"])
        gate.set()
        await call.close_send()
        self.assertCountEqual(await asyncio.wait_for(self.collect(call), WAIT), ["a", "b"])

    async def test_it_does_nothing_on_the_call_stream_and_over_qmux(self) -> None:
        for m, channel in (
            (
                method(MethodKind.CLIENT_STREAMING, "ClientStream", requests=Delivery.RELIABLE),
                self.channel,
            ),
            (method(MethodKind.CLIENT_STREAMING, "ClientStream"), self.new_tcp_channel()),
        ):
            call = channel.client_stream(m)
            await call.send(StringValue(value="a"))
            call.supersede_requests()
            await call.send(StringValue(value="b"))
            reply = await call.close_and_recv()
            self.assertEqual(reply.value, "ab")

    def new_tcp_channel(self) -> trevrpc.Channel:
        channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.tcp_port}",
            ca=self.server.ca,
            server_name="localhost",
            transport="tcp",
        )
        self.addAsyncCleanup(channel.close)
        return channel

    async def test_the_bidirectional_call_supersedes_too(self) -> None:
        async with self.channel.bidi_stream(DROPPABLE) as call:
            await asyncio.wait_for(call.headers(), WAIT)
            with stalled(self.connection()):
                await call.send(StringValue(value="old"))
                call.supersede_requests()
                await call.send(StringValue(value="new"))
            await call.close_send()
            self.assertEqual(await asyncio.wait_for(self.collect(call), WAIT), ["new"])
        server_call = self.server.calls[0]
        self.assertEqual((server_call.stream_requests, server_call.client_stream_count), (1, 1))


if __name__ == "__main__":
    unittest.main()
