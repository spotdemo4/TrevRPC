"""Compressed messages end to end against the test server, which records each message's frame
type: dictionary negotiation, compression without a dictionary, stream compression, optimistic
calls and their replay, the memory budget, and malformed compressed responses."""

from __future__ import annotations

import asyncio
import base64
import random
import unittest
from collections.abc import Awaitable, Callable
from typing import override
from unittest import mock

import trevrpc
from protobuf._file_registry import create_file_registry
from protobuf.wkt.google.protobuf.descriptor_pb import (
    DescriptorProto,
    FieldDescriptorProto,
    FieldOptions,
    FileDescriptorProto,
)
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Method, MethodCompression, MethodKind, TrevRpcError
from trevrpc import _compression as compression_module
from trevrpc._compression import (
    DECODER_COST,
    ENCODER_COST,
    FIELD_PROBE_EVERY,
    FIELD_RESERVATION_STEP,
    CallCompression,
    ConnectionCompression,
    FieldGate,
    FieldSender,
    StreamBudget,
    _redacted,
)
from trevrpc._fields import DECODER_MEMORY as FIELD_DECODER_MEMORY
from trevrpc._fields import FieldDecoder
from trevrpc._frames import FrameType
from trevrpc._qmux import QMuxSession
from trevrpc._stream import Stream
from trevrpc._wire import RpcAnswer, RpcPriority, StreamCompression
from trevrpc._zstd import load_dictionary

from .server import WAIT, TestServer, start_server
from .test_fields import length_delimited
from .test_zstd import D1, b

M, Z, S = FrameType.MESSAGE, FrameType.ZSTD_MESSAGE, FrameType.ZSTD_STREAM_MESSAGE
F, ZF = FrameType.FIELD_MESSAGE, FrameType.ZSTD_FIELD_MESSAGE
TYPE = "google.protobuf.StringValue"


def method(
    name: str, kind: MethodKind, compression: MethodCompression = MethodCompression.UNSPECIFIED
) -> Method[StringValue, StringValue]:
    return Method(f"/test.Echo/{name}", kind, StringValue, StringValue, compression=compression)


UNARY = method("Unary", MethodKind.UNARY)
PLAIN_UNARY = method("Unary", MethodKind.UNARY, MethodCompression.MESSAGE)
STREAM_BIDI = method("Bidi", MethodKind.BIDI_STREAMING, MethodCompression.STREAM)
STREAM_CLIENT = method("ClientStream", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
STREAM_SERVER = method("ServerStream", MethodKind.SERVER_STREAMING, MethodCompression.STREAM)
REFUSE = method("Refuse", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
STOP_REFUSE = method("StopRefuse", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
ANSWER_LATER = method("AnswerLater", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
NO_ANSWER = method("NoAnswer", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
BOUNDED_ECHO = method("BoundedEcho", MethodKind.BIDI_STREAMING, MethodCompression.STREAM)
REFUSE_LATER = method("RefuseLater", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
ANSWER_EARLY = method("AnswerEarly", MethodKind.BIDI_STREAMING, MethodCompression.STREAM)
ANSWER_EARLY_CLIENT = method("AnswerEarly", MethodKind.CLIENT_STREAMING, MethodCompression.STREAM)
STOP_EARLY = method("StopEarly", MethodKind.BIDI_STREAMING, MethodCompression.STREAM)


def record(i: int) -> str:
    """Like the documents dict.d1 was trained on."""
    return f'{{"service":"search","region":"us-east-1","status":404,"latency_ms":{100 + i}}}'


LARGE = b("plain.records.message").decode() * 2


class CompressionTest(unittest.IsolatedAsyncioTestCase):
    server: TestServer
    channel: trevrpc.Channel
    server_dictionaries = (D1,)
    client_dictionaries: tuple[trevrpc.Dictionary, ...] = (
        trevrpc.Dictionary(b("dict.d1.dictionary"), (TYPE,)),
    )
    server_fields = False
    """Whether the server takes field compression."""
    server_zstd_fields = False
    """Whether the server zstd-compresses its field-compressed responses."""

    @override
    async def asyncSetUp(self) -> None:
        self.server = await start_server(
            dictionaries=self.server_dictionaries,
            field_compression=self.server_fields,
            zstd_fields=self.server_zstd_fields,
        )
        self.addCleanup(self.server.close)
        self.channel = self.new_channel()

    def new_channel(self, **options: object) -> trevrpc.Channel:
        settings: dict[str, object] = {
            "ca": self.server.ca,
            "server_name": "localhost",
            "transport": "quic",
            "compression": trevrpc.Compression(self.client_dictionaries),
        }
        settings.update(options)
        channel = trevrpc.Channel(f"127.0.0.1:{self.server.port}", **settings)  # pyrefly: ignore[bad-argument-type]
        self.addAsyncCleanup(channel.close)
        return channel

    async def echo_stream(
        self, channel: trevrpc.Channel, m: Method[StringValue, StringValue], count: int
    ) -> None:
        async with channel.bidi_stream(m) as call:
            for i in range(count):
                await call.send(StringValue(value=record(i)))
                response = await call.recv()
                assert response is not None
                self.assertEqual(response.value, record(i))
            await call.close_send()
            self.assertIsNone(await call.recv())

    async def client_stream(
        self, channel: trevrpc.Channel, m: Method[StringValue, StringValue], count: int
    ) -> None:
        call = channel.client_stream(m)
        for i in range(count):
            await call.send(StringValue(value=record(i)))
        response = await call.close_and_recv()
        self.assertEqual(response.value, "".join(record(i) for i in range(count)))


class DictionaryTest(CompressionTest):
    async def test_requests_compress_once_the_connection_is_answered(self) -> None:
        for i in range(2):
            reply = await self.channel.unary(UNARY, StringValue(value=record(i)))
            self.assertEqual(reply.value, record(i))
        first, second = self.server.calls
        self.assertEqual(first.query, [(0, b""), (1, b("dict.d1.fingerprint"))])
        self.assertEqual(first.accept, [1])
        self.assertEqual(first.request_frames, [M])
        # Responses use the response type's dictionary from the first call, which the answer
        # confirms in the same call.
        self.assertEqual(first.response_frames, [Z])
        self.assertEqual(second.query, [])
        self.assertEqual(second.request_frames, [Z])
        self.assertEqual(second.response_frames, [Z])

    async def test_a_dictionary_for_another_type_is_not_used(self) -> None:
        channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.port}",
            ca=self.server.ca,
            server_name="localhost",
            compression=trevrpc.Compression(
                (trevrpc.Dictionary(b("dict.d1.dictionary"), ("example.Other",)),)
            ),
        )
        self.addAsyncCleanup(channel.close)
        for i in range(2):
            await channel.unary(UNARY, StringValue(value=record(i)))
        self.assertEqual([c.accept for c in self.server.calls], [[], []])
        self.assertEqual([c.request_frames for c in self.server.calls], [[M], [M]])


class FingerprintMismatchTest(CompressionTest):
    # The server's dictionary 1 differs in its last content byte, so its fingerprint differs.
    data = bytearray(b("dict.d1.dictionary"))
    data[-1] ^= 1
    server_dictionaries = (load_dictionary(bytes(data)),)

    async def test_a_reused_id_disables_the_dictionary(self) -> None:
        for i in range(2):
            reply = await self.channel.unary(UNARY, StringValue(value=record(i)))
            self.assertEqual(reply.value, record(i))
        first, second = self.server.calls
        self.assertEqual(first.response_frames, [M])
        self.assertEqual(second.accept, [])
        self.assertEqual(second.request_frames, [M])


class PlainTest(CompressionTest):
    client_dictionaries = ()

    async def test_large_messages_compress_on_methods_that_allow_it(self) -> None:
        for _ in range(2):
            reply = await self.channel.unary(PLAIN_UNARY, StringValue(value=LARGE))
            self.assertEqual(reply.value, LARGE)
        await self.channel.unary(PLAIN_UNARY, StringValue(value=record(0)))
        first, second, small = self.server.calls
        self.assertEqual(first.query, [(0, b"")])
        self.assertEqual(first.accept, [0])
        self.assertEqual((first.request_frames, first.response_frames), ([M], [Z]))
        self.assertEqual((second.request_frames, second.response_frames), ([Z], [Z]))
        # Under 256 bytes, nothing compresses without a dictionary.
        self.assertEqual((small.request_frames, small.response_frames), ([M], [M]))

    async def test_methods_without_the_option_neither_offer_nor_compress(self) -> None:
        for _ in range(2):
            await self.channel.unary(UNARY, StringValue(value=LARGE))
        for call in self.server.calls:
            self.assertEqual((call.query, call.accept), ([], []))
            self.assertEqual((call.request_frames, call.response_frames), ([M], [M]))

    async def test_without_zstd_nothing_is_offered(self) -> None:
        with mock.patch.object(compression_module, "AVAILABLE", False):
            channel = self.new_channel(compression=trevrpc.Compression())
        self.assertFalse(channel.compression.available)
        for _ in range(2):
            await channel.unary(PLAIN_UNARY, StringValue(value=LARGE))
        await self.echo_stream(channel, STREAM_BIDI, 3)
        for call in self.server.calls:
            self.assertEqual((call.query, call.accept, call.stream_compression), ([], [], 0))
            self.assertEqual(set(call.request_frames), {M})

    def test_redacted_types_are_excluded(self) -> None:
        string, message = FieldDescriptorProto.Type.STRING, FieldDescriptorProto.Type.MESSAGE
        optional, repeated = (
            FieldDescriptorProto.Label.OPTIONAL,
            FieldDescriptorProto.Label.REPEATED,
        )
        registry = create_file_registry(
            FileDescriptorProto(
                name="redact.proto",
                package="test",
                syntax="proto3",
                message_type=[
                    DescriptorProto(
                        name="Secret",
                        field=[
                            FieldDescriptorProto(
                                name="token",
                                number=1,
                                type=string,
                                label=optional,
                                options=FieldOptions(debug_redact=True),
                            )
                        ],
                    ),
                    DescriptorProto(
                        name="Outer",
                        field=[
                            FieldDescriptorProto(
                                name="secrets",
                                number=1,
                                type=message,
                                label=repeated,
                                type_name=".test.Secret",
                            ),
                            FieldDescriptorProto(
                                name="next",
                                number=2,
                                type=message,
                                label=optional,
                                type_name=".test.Outer",
                            ),
                        ],
                    ),
                ],
            ),
            lambda name: None,
        )
        for name in ("test.Secret", "test.Outer"):
            message_desc = registry.message(name)
            assert message_desc is not None
            self.assertTrue(_redacted(message_desc), name)
        self.assertFalse(_redacted(StringValue.desc()))


class StreamTest(CompressionTest):
    client_dictionaries = ()

    async def test_optimistic_requests_and_streamed_responses(self) -> None:
        await self.echo_stream(self.channel, STREAM_BIDI, 6)
        call = self.server.calls[0]
        self.assertEqual(call.stream_compression, StreamCompression.OPTIMISTIC)
        # From each direction's third message. The call offers field compression, which a server
        # that has none leaves unanswered.
        self.assertTrue(call.field_compression)
        self.assertEqual(call.request_frames, [M, M, S, S, S, S])
        self.assertEqual(call.response_frames, [M, M, S, S, S, S])

    async def test_server_streamed_responses(self) -> None:
        async with self.channel.server_stream(STREAM_SERVER, StringValue(value="10")) as stream:
            values = [r.value async for r in stream]
        self.assertEqual(values, [str(i) for i in range(10)])
        call = self.server.calls[0]
        # The request does not stream, so the call is not optimistic.
        self.assertEqual(call.stream_compression, StreamCompression.ENABLED)
        self.assertEqual(call.response_frames, [M, M] + [S] * 8)

    async def test_a_refused_call_is_replayed_and_optimism_returns_after_an_answer(self) -> None:
        await self.client_stream(self.channel, REFUSE, 8)
        refused, replay = self.server.calls
        self.assertTrue(refused.refused)
        self.assertEqual(refused.stream_compression, StreamCompression.OPTIMISTIC)
        self.assertEqual(replay.stream_compression, StreamCompression.ENABLED)
        # Each request once, none stream-compressed: the server never answered the replay.
        self.assertEqual(replay.request_frames, [M] * 8)
        # The next call waits for its answer before compressing...
        await self.echo_stream(self.channel, STREAM_BIDI, 4)
        waiting = self.server.calls[2]
        self.assertEqual(waiting.stream_compression, StreamCompression.ENABLED)
        self.assertIn(S, waiting.request_frames)
        # ...which makes the one after it optimistic again.
        await self.client_stream(self.channel, STREAM_CLIENT, 8)
        optimistic = self.server.calls[3]
        self.assertEqual(optimistic.stream_compression, StreamCompression.OPTIMISTIC)
        self.assertEqual(optimistic.request_frames, [M, M] + [S] * 6)

    async def test_a_send_without_room_for_its_copy_waits_for_the_answer(self) -> None:
        payload = "x" * (64 * 1024)
        call = self.channel.client_stream(ANSWER_LATER)

        async def send_all() -> None:
            for _ in range(24):
                await call.send(StringValue(value=payload))

        sending = asyncio.create_task(send_all())
        server_call = await self.server.call()
        # 1 MiB of copies holds 15 such requests.
        await self.server.changed.wait_until(lambda: len(server_call.request_frames) >= 15)
        self.assertFalse(sending.done())
        self.assertEqual(len(server_call.request_frames), 15)
        self.server.answer_later.set()
        await asyncio.wait_for(sending, WAIT)
        response = await call.close_and_recv()
        self.assertEqual(len(response.value), 24 * len(payload))

    async def test_an_optimistic_response_must_start_with_an_answer(self) -> None:
        call = self.channel.client_stream(NO_ANSWER)
        await call.send(StringValue(value="a"))
        with self.assertRaises(TrevRpcError) as caught:
            await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(caught.exception.code, Code.INTERNAL)


class ReplayTest(CompressionTest):
    client_dictionaries = ()

    def patch_open_stream(
        self, channel: trevrpc.Channel, on_replay: Callable[[], Awaitable[None]]
    ) -> mock._patch[object]:
        """Runs `on_replay` when the call's second stream, its replay's, is opened."""
        open_stream = channel.open_stream
        opened = 0

        async def wrapped(
            max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
        ) -> Stream:
            nonlocal opened
            opened += 1
            if opened == 2:
                await on_replay()
            return await open_stream(max_frame_size, priority, early=early)

        return mock.patch.object(channel, "open_stream", wrapped)

    async def test_the_replay_keeps_the_call_priority(self) -> None:
        """The replay's REQUEST carries the call's priority, and its stream opens with it."""
        priorities: list[RpcPriority | None] = []
        open_stream = self.channel.open_stream

        async def recorded(
            max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
        ) -> Stream:
            priorities.append(priority)
            return await open_stream(max_frame_size, priority, early=early)

        with mock.patch.object(self.channel, "open_stream", recorded):
            call = self.channel.client_stream(REFUSE, priority=trevrpc.Priority(1))
            for i in range(3):
                await call.send(StringValue(value=record(i)))
            await call.close_and_recv()
        refused, replay = self.server.calls
        self.assertTrue(refused.refused)
        self.assertEqual([refused.priority, replay.priority], [(1, False), (1, False)])
        self.assertEqual(priorities, [RpcPriority(1, False), RpcPriority(1, False)])

    async def test_the_replay_carries_the_time_left_of_the_deadline(self) -> None:
        call = self.channel.client_stream(REFUSE, timeout=WAIT)
        for i in range(3):
            await call.send(StringValue(value=record(i)))
        await call.close_and_recv()
        refused, replay = self.server.calls
        self.assertGreater(refused.timeout_nanos, 0)
        self.assertLess(replay.timeout_nanos, refused.timeout_nanos)

    async def test_a_replay_never_moves_to_another_connection(self) -> None:
        channel = self.channel

        async def reconnect() -> None:
            connection = channel._connection
            assert connection is not None
            connection.close()

        with self.patch_open_stream(channel, reconnect):
            call = channel.client_stream(REFUSE)
            await call.send(StringValue(value=record(0)))
            with self.assertRaises(TrevRpcError) as caught:
                await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(caught.exception.code, Code.UNAVAILABLE, caught.exception)
        # The refused call only: nothing was replayed on the new connection.
        self.assertEqual(len(self.server.calls), 1)

    async def test_cancelling_during_the_replay_wakes_waiting_sends(self) -> None:
        entered, release = asyncio.Event(), asyncio.Event()
        self.addCleanup(release.set)

        async def stall() -> None:
            entered.set()
            await release.wait()

        with self.patch_open_stream(self.channel, stall):
            call = self.channel.client_stream(REFUSE)
            await call.send(StringValue(value=record(0)))
            await asyncio.wait_for(entered.wait(), WAIT)
            # Runs until it waits for the replay.
            sending = asyncio.create_task(call.send(StringValue(value=record(1))), eager_start=True)
            self.assertFalse(sending.done())
            await call.aclose()
            with self.assertRaises(TrevRpcError) as caught:
                await asyncio.wait_for(sending, WAIT)
        self.assertEqual(caught.exception.code, Code.CANCELLED)

    async def test_a_send_blocked_on_the_refused_stream_succeeds_through_the_replay(self) -> None:
        server = await start_server(qmux_stream_window=16 * 1024)
        self.addCleanup(server.close)
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.tcp_port}", ca=server.ca, server_name="localhost", transport="tcp"
        )
        self.addAsyncCleanup(channel.close)
        blocked = asyncio.Event()
        write = QMuxSession.write

        def watched(session: QMuxSession, stream: Stream, data: bytes, end: bool) -> bool:
            room = write(session, stream, data, end)
            if not room and session._client:
                blocked.set()
            return room

        generator = random.Random(2)
        values = [base64.b64encode(generator.randbytes(6 * 1024)).decode() for _ in range(40)]
        call = channel.client_stream(REFUSE_LATER)

        async def send_all() -> None:
            for value in values:
                await call.send(StringValue(value=value))

        with mock.patch.object(QMuxSession, "write", watched):
            sending = asyncio.create_task(send_all())
            # The server reads nothing, so a send waits on the refused stream...
            await asyncio.wait_for(blocked.wait(), WAIT)
            self.assertFalse(sending.done())
            # ...when the refusal arrives.
            server.refuse_now.set()
            await asyncio.wait_for(sending, WAIT)
        response = await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(response.value, "".join(values))
        refused, replay = server.calls
        self.assertTrue(refused.refused)
        self.assertEqual(len(replay.request_frames), len(values))

    async def test_a_send_stopped_before_the_refusal_succeeds_through_the_replay(self) -> None:
        """A server that refuses a call may stop its request stream too, and the STOP_SENDING can
        arrive first: a send that sees it waits for the refusal, and the replay carries it."""
        values = [StringValue(value=record(i)) for i in range(4)]
        on_stop_sending = Stream.on_stop_sending
        stopped = asyncio.Event()

        def watched(stream: Stream, code: int) -> None:
            on_stop_sending(stream, code)
            stopped.set()

        lanes: tuple[tuple[trevrpc.TransportPolicy, int], ...] = (
            ("quic", self.server.port),
            ("tcp", self.server.tcp_port),
        )
        for transport, port in lanes:
            with (
                self.subTest(transport=transport),
                mock.patch.object(Stream, "on_stop_sending", watched),
            ):
                self.server.refuse_now.clear()
                stopped.clear()
                calls = len(self.server.calls)
                channel = trevrpc.Channel(
                    f"127.0.0.1:{port}",
                    ca=self.server.ca,
                    server_name="localhost",
                    transport=transport,
                )
                self.addAsyncCleanup(channel.close)
                call = channel.client_stream(STOP_REFUSE)
                await call.send(values[0])
                await asyncio.wait_for(stopped.wait(), WAIT)
                # Runs until its write fails and it waits for the refusal.
                sending = asyncio.create_task(call.send(values[1]), eager_start=True)
                self.assertFalse(sending.done())
                self.server.refuse_now.set()
                await asyncio.wait_for(sending, WAIT)
                for value in values[2:]:
                    await call.send(value)
                response = await asyncio.wait_for(call.close_and_recv(), WAIT)
                self.assertEqual(response.value, "".join(v.value for v in values))
                refused, replay = self.server.calls[calls:]
                self.assertTrue(refused.refused)
                self.assertEqual(replay.stream_compression, StreamCompression.ENABLED)
                self.assertEqual(replay.request_frames, [M] * len(values))

    async def early_channel(self) -> trevrpc.Channel:
        server = await start_server(qmux_stream_window=16 * 1024)
        self.addCleanup(server.close)
        server.refuse_after = 20
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.tcp_port}", ca=server.ca, server_name="localhost", transport="tcp"
        )
        self.addAsyncCleanup(channel.close)
        return channel

    @staticmethod
    def early_values() -> list[StringValue]:
        """More than the server's window, which it stops reading after the replay's first."""
        generator = random.Random(3)
        return [
            StringValue(value=base64.b64encode(generator.randbytes(6 * 1024)).decode())
            for _ in range(20)
        ]

    async def test_a_response_before_the_replay_is_written_is_kept(self) -> None:
        channel = await self.early_channel()
        async with channel.bidi_stream(ANSWER_EARLY) as call:
            for value in self.early_values():
                await call.send(value)
            # The request stream is still open, so the replay's write fails when the call ends.
            await asyncio.wait_for(call.status(), WAIT)
            task = call._bidi._replay_task
            assert task is not None
            await asyncio.wait({task}, timeout=WAIT)
            response = await asyncio.wait_for(call.recv(), WAIT)
            assert response is not None
            self.assertEqual(response.value, "early")
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))

    async def test_a_replay_stopped_by_the_server_reports_its_status(self) -> None:
        channel = await self.early_channel()
        async with channel.bidi_stream(STOP_EARLY) as call:
            for value in self.early_values():
                await call.send(value)
            with self.assertRaises(TrevRpcError) as caught:
                await asyncio.wait_for(call.recv(), WAIT)
        self.assertEqual(
            (caught.exception.code, caught.exception.message), (Code.FAILED_PRECONDITION, "stopped")
        )

    async def test_a_finished_call_abandons_its_replay(self) -> None:
        channel = await self.early_channel()
        call = channel.client_stream(ANSWER_EARLY_CLIENT)
        for value in self.early_values():
            await call.send(value)
        # Closed first: the replay's write carries the end of the request stream.
        response = await asyncio.wait_for(call.close_and_recv(), WAIT)
        self.assertEqual(response.value, "early")
        task = call._call._replay_task
        assert task is not None
        await asyncio.wait({task}, timeout=WAIT)
        self.assertTrue(task.done())

    async def test_the_replay_is_written_while_responses_are_read(self) -> None:
        """A server that echoes, and stops reading requests while its echoes are not read, takes
        a replay larger than its request window only if the client reads meanwhile."""
        server = await start_server(qmux_stream_window=16 * 1024)
        self.addCleanup(server.close)
        server.refuse_after = 100
        channel = trevrpc.Channel(
            f"127.0.0.1:{server.tcp_port}",
            ca=server.ca,
            server_name="localhost",
            transport="tcp",
            max_frame_size=8 * 1024,
        )
        self.addAsyncCleanup(channel.close)
        # Incompressible and all different, so that the echoes fill the client's window even
        # stream-compressed.
        generator = random.Random(1)
        values = [base64.b64encode(generator.randbytes(1500)).decode() for _ in range(100)]
        responses: list[str] = []
        async with channel.bidi_stream(BOUNDED_ECHO) as call:

            async def read() -> None:
                while (response := await call.recv()) is not None:
                    responses.append(response.value)

            reader = asyncio.create_task(read())
            for value in values:
                await call.send(StringValue(value=value))
            await asyncio.wait_for(call.close_send(), WAIT)
            await asyncio.wait_for(reader, WAIT)
        self.assertEqual(responses, values)
        refused, replay = server.calls
        self.assertTrue(refused.refused)
        self.assertEqual(len(replay.request_frames), 100)


class BudgetTest(CompressionTest):
    client_dictionaries = ()

    async def test_the_budget_is_released(self) -> None:
        await self.echo_stream(self.channel, STREAM_BIDI, 5)
        await self.client_stream(self.channel, REFUSE, 4)
        budget = self.channel.stream_budget
        assert budget is not None
        self.assertEqual(budget.used, 0)

    async def test_without_room_to_decode_a_call_offers_nothing(self) -> None:
        channel = self.new_channel(stream_compression_memory=DECODER_COST - 1)
        await self.echo_stream(channel, STREAM_BIDI, 4)
        call = self.server.calls[0]
        self.assertEqual(call.stream_compression, StreamCompression.NONE)
        self.assertNotIn(S, call.request_frames + call.response_frames)

    async def test_without_room_to_compress_requests_go_per_message(self) -> None:
        channel = self.new_channel(stream_compression_memory=ENCODER_COST - 1)
        await self.echo_stream(channel, STREAM_BIDI, 4)
        call = self.server.calls[0]
        # Room for the response decoder only: not optimistic, and no compressing context.
        self.assertEqual(call.stream_compression, StreamCompression.ENABLED)
        self.assertNotIn(S, call.request_frames)
        self.assertEqual(call.response_frames, [M, M, S, S])

    async def test_a_negative_budget_turns_stream_compression_off(self) -> None:
        channel = self.new_channel(stream_compression_memory=-1)
        self.assertIsNone(channel.stream_budget)
        await self.echo_stream(channel, STREAM_BIDI, 4)
        self.assertEqual(self.server.calls[0].stream_compression, StreamCompression.NONE)


class FieldTest(CompressionTest):
    """Field compression end to end, against a server that has it."""

    client_dictionaries = ()
    server_fields = True

    async def test_responses_from_the_first_message_and_requests_once_answered(self) -> None:
        await self.echo_stream(self.channel, STREAM_BIDI, 8)
        call = self.server.calls[0]
        self.assertTrue(call.field_compression)
        self.assertEqual(call.stream_compression, StreamCompression.OPTIMISTIC)
        frames = call.request_frames
        # The first request goes before the server's answer. The third starts the zstd context,
        # which the gate lets compress the field message; after that zstd compresses while it
        # saves bytes.
        self.assertEqual(frames[:3], [M, F, ZF])
        self.assertLessEqual(set(frames[3:]), {F, ZF})
        self.assertEqual(call.response_frames, [F] * 8)

    async def test_zstd_compresses_field_messages_where_both_sides_enabled_it(self) -> None:
        self.server.zstd_fields = True
        await self.echo_stream(self.channel, STREAM_BIDI, 8)
        call = self.server.calls[0]
        self.assertEqual(call.response_frames, [F, F] + [ZF] * 6)

    async def test_a_feed_is_field_compressed_from_its_first_message(self) -> None:
        async with self.channel.server_stream(STREAM_SERVER, StringValue(value="10")) as stream:
            values = [r.value async for r in stream]
        self.assertEqual(values, [str(i) for i in range(10)])
        call = self.server.calls[0]
        self.assertTrue(call.field_compression)
        self.assertEqual(call.request_frames, [M])
        self.assertEqual(call.response_frames, [F] * 10)

    async def test_an_upload_is_field_compressed_once_answered(self) -> None:
        learned = asyncio.Event()
        learn = CallCompression.learn

        def watched(compression: CallCompression, answer: RpcAnswer) -> None:
            learn(compression, answer)
            learned.set()

        with mock.patch.object(CallCompression, "learn", watched):
            call = self.channel.client_stream(STREAM_CLIENT)
            await call.send(StringValue(value=record(0)))
            # The ANSWER comes at dispatch; the call learns it before the next request goes.
            await asyncio.wait_for(learned.wait(), WAIT)
        for i in range(1, 6):
            await call.send(StringValue(value=record(i)))
        response = await call.close_and_recv()
        self.assertEqual(response.value, "".join(record(i) for i in range(6)))
        frames = self.server.calls[0].request_frames
        self.assertEqual(frames[0], M)
        self.assertEqual(frames[1], F)
        self.assertLessEqual(set(frames[2:]), {F, ZF})

    async def test_field_compression_can_be_turned_off(self) -> None:
        channel = self.new_channel(field_compression=False)
        await self.echo_stream(channel, STREAM_BIDI, 6)
        call = self.server.calls[0]
        self.assertFalse(call.field_compression)
        self.assertEqual(call.request_frames, [M, M, S, S, S, S])
        self.assertEqual(call.response_frames, [M, M, S, S, S, S])

    async def test_without_zstd_only_field_compression_is_offered(self) -> None:
        with mock.patch.object(compression_module, "AVAILABLE", False):
            channel = self.new_channel(compression=trevrpc.Compression())
        self.assertFalse(channel.compression.available)
        await self.echo_stream(channel, STREAM_BIDI, 6)
        call = self.server.calls[0]
        self.assertEqual(call.stream_compression, StreamCompression.NONE)
        self.assertTrue(call.field_compression)
        self.assertEqual(call.request_frames, [M] + [F] * 5)
        self.assertEqual(call.response_frames, [F] * 6)

    async def test_methods_without_stream_compression_do_not_offer_it(self) -> None:
        await self.channel.unary(PLAIN_UNARY, StringValue(value=LARGE))
        async with self.channel.bidi_stream(method("Bidi", MethodKind.BIDI_STREAMING)) as call:
            await call.send(StringValue(value="a"))
            await call.recv()
        for call in self.server.calls:
            self.assertFalse(call.field_compression)
            self.assertNotIn(F, call.response_frames)

    async def test_a_refused_call_is_replayed_with_the_offer(self) -> None:
        await self.client_stream(self.channel, REFUSE, 8)
        refused, replay = self.server.calls
        self.assertTrue(refused.refused)
        self.assertTrue(refused.field_compression)
        self.assertTrue(replay.field_compression)
        self.assertEqual(replay.stream_compression, StreamCompression.ENABLED)
        # The server never answered the replay, so nothing was field-compressed.
        self.assertEqual(replay.request_frames, [M] * 8)

    async def test_the_budget_is_released(self) -> None:
        await self.echo_stream(self.channel, STREAM_BIDI, 6)
        await self.client_stream(self.channel, STREAM_CLIENT, 4)
        await self.client_stream(self.channel, REFUSE, 4)
        async with self.channel.server_stream(STREAM_SERVER, StringValue(value="5")) as stream:
            self.assertEqual(len([r async for r in stream]), 5)
        budget = self.channel.stream_budget
        assert budget is not None
        self.assertEqual(budget.used, 0)

    async def test_without_room_for_the_field_decoder_nothing_is_offered(self) -> None:
        channel = self.new_channel(
            stream_compression_memory=DECODER_COST + FIELD_DECODER_MEMORY - 1
        )
        await self.echo_stream(channel, STREAM_BIDI, 5)
        call = self.server.calls[0]
        self.assertFalse(call.field_compression)
        self.assertNotIn(F, call.request_frames + call.response_frames)
        self.assertIn(S, call.response_frames)

    async def test_without_room_for_the_field_sender_the_call_still_decodes(self) -> None:
        memory = DECODER_COST + FIELD_DECODER_MEMORY + FIELD_RESERVATION_STEP - 1
        channel = self.new_channel(stream_compression_memory=memory)
        await self.echo_stream(channel, STREAM_BIDI, 5)
        call = self.server.calls[0]
        self.assertTrue(call.field_compression)
        self.assertNotIn(F, call.request_frames)
        self.assertEqual(call.response_frames, [F] * 5)

    async def test_a_field_message_the_call_did_not_enable_is_internal(self) -> None:
        m = method("UnaskedField", MethodKind.SERVER_STREAMING, MethodCompression.MESSAGE)
        with self.assertRaises(TrevRpcError) as caught:
            async with self.channel.server_stream(m, StringValue(value="a")) as stream:
                await asyncio.wait_for(stream.recv(), WAIT)
        self.assertEqual(caught.exception.code, Code.INTERNAL, caught.exception)


class FieldServerlessTest(CompressionTest):
    """A server without field compression leaves the offer unanswered."""

    client_dictionaries = ()

    async def test_the_call_stream_compresses_with_zstd_alone(self) -> None:
        await self.echo_stream(self.channel, STREAM_BIDI, 6)
        call = self.server.calls[0]
        self.assertTrue(call.field_compression)
        self.assertEqual(call.request_frames, [M, M, S, S, S, S])
        self.assertEqual(call.response_frames, [M, M, S, S, S, S])


def call_compression(
    m: Method[StringValue, StringValue],
    *,
    memory: int = 64 * 1024 * 1024,
    fields: bool = True,
    pessimistic: bool = True,
    max_frame_size: int = 4 * 1024 * 1024,
    budget: StreamBudget | None = None,
) -> CallCompression:
    """A call's compression of `m`, not optimistic unless asked."""
    budget = budget or StreamBudget(memory, fields=fields)
    connection = ConnectionCompression(pessimistic=pessimistic)
    return CallCompression(
        trevrpc.Compression(), connection, budget, m, max_frame_size=max_frame_size
    )


ANSWER_FIELDS = RpcAnswer((), False, 0, False, field_compression=True)
ANSWER_BOTH = RpcAnswer((), True, 0, False, field_compression=True)


class LevelTest(unittest.TestCase):
    def test_level_0_compresses_as_level_1(self) -> None:
        """Level 0 means 1, as in the other runtimes, not libzstd's default of 3."""
        message = b("ok.multi_segment.message")

        def payloads(level: int) -> tuple[bytes | None, bytes | None]:
            config = trevrpc.Compression(
                (trevrpc.Dictionary(b("dict.d1.dictionary")),), level=level
            )
            assert config._plain is not None
            return config._plain.compress(message), config._compressors[D1.id].compress(message)

        self.assertEqual(trevrpc.Compression(level=0).level, 1)
        self.assertEqual(payloads(0), payloads(1))
        # The message tells the two levels apart, with a dictionary and without.
        for zero, three in zip(payloads(0), payloads(3), strict=True):
            self.assertNotEqual(zero, three)


class OfferTest(unittest.TestCase):
    """What a call offers, decodes and encodes, with room for it and without."""

    def assert_call(
        self,
        call: CallCompression,
        *,
        offers: bool,
        decodes: bool,
        encodes: bool,
        zstd_responses: bool = True,
        zstd_requests: bool = True,
    ) -> None:
        self.assertEqual(call.field_compression, offers, "offered")
        self.assertEqual(call._response_fields, decodes, "decodes")
        self.assertEqual(call._field_sender is not None, encodes, "encodes")
        self.assertEqual(call._response_stream, zstd_responses, "zstd responses")
        self.assertEqual(call._request_stream_allowed, zstd_requests, "zstd requests")
        call.close()

    def test_a_reliable_bidirectional_call(self) -> None:
        call = call_compression(STREAM_BIDI)
        self.assertEqual(call.stream_compression, StreamCompression.ENABLED)
        self.assert_call(call, offers=True, decodes=True, encodes=True)

    def test_field_compression_off(self) -> None:
        self.assert_call(
            call_compression(STREAM_BIDI, fields=False), offers=False, decodes=False, encodes=False
        )

    def test_droppable_requests_are_not_encoded(self) -> None:
        m = Method(
            "/t/Bidi",
            MethodKind.BIDI_STREAMING,
            StringValue,
            StringValue,
            request_delivery=trevrpc.Delivery.DROPPABLE,
            compression=MethodCompression.STREAM,
        )
        self.assert_call(
            call_compression(m), offers=True, decodes=True, encodes=False, zstd_requests=False
        )

    def test_a_call_whose_responses_cannot_be_decoded_offers_nothing(self) -> None:
        """The server's route may send them field-compressed whatever this side leaves out."""
        for delivery in (trevrpc.Delivery.DROPPABLE, trevrpc.Delivery.UNRELIABLE):
            m = Method(
                "/t/Bidi",
                MethodKind.BIDI_STREAMING,
                StringValue,
                StringValue,
                response_delivery=delivery,
                compression=MethodCompression.STREAM,
            )
            with self.subTest(delivery=delivery):
                self.assert_call(
                    call_compression(m),
                    offers=False,
                    decodes=False,
                    encodes=False,
                    zstd_responses=False,
                )

    def test_an_upload_offers_for_its_requests(self) -> None:
        m = Method(
            "/t/Upload",
            MethodKind.CLIENT_STREAMING,
            StringValue,
            StringValue,
            response_delivery=trevrpc.Delivery.DROPPABLE,
            compression=MethodCompression.STREAM,
        )
        for call in (call_compression(STREAM_CLIENT), call_compression(m)):
            self.assert_call(call, offers=True, decodes=False, encodes=True, zstd_responses=False)

    def test_a_feed_offers_for_its_responses(self) -> None:
        self.assert_call(
            call_compression(STREAM_SERVER),
            offers=True,
            decodes=True,
            encodes=False,
            zstd_requests=False,
        )

    def test_calls_that_do_not_stream_offer_nothing(self) -> None:
        for m in (UNARY, PLAIN_UNARY, method("Unary", MethodKind.UNARY, MethodCompression.STREAM)):
            call = call_compression(m)
            self.assertEqual(call.stream_compression, StreamCompression.NONE)
            self.assert_call(
                call,
                offers=False,
                decodes=False,
                encodes=False,
                zstd_responses=False,
                zstd_requests=False,
            )

    def test_without_room_for_the_zstd_decoder_a_call_offers_nothing(self) -> None:
        call = call_compression(STREAM_BIDI, memory=DECODER_COST - 1)
        self.assertEqual(call.stream_compression, StreamCompression.NONE)
        self.assert_call(
            call,
            offers=False,
            decodes=False,
            encodes=False,
            zstd_responses=False,
            zstd_requests=False,
        )

    def test_without_room_for_the_field_decoder_it_offers_zstd_alone(self) -> None:
        self.assert_call(
            call_compression(STREAM_BIDI, memory=DECODER_COST + FIELD_DECODER_MEMORY - 1),
            offers=False,
            decodes=False,
            encodes=False,
        )

    def test_without_room_for_the_field_sender_it_still_decodes(self) -> None:
        memory = DECODER_COST + FIELD_DECODER_MEMORY + FIELD_RESERVATION_STEP - 1
        self.assert_call(
            call_compression(STREAM_BIDI, memory=memory), offers=True, decodes=True, encodes=False
        )

    def test_without_room_for_the_field_sender_of_an_upload_it_offers_nothing(self) -> None:
        self.assert_call(
            call_compression(STREAM_CLIENT, memory=FIELD_RESERVATION_STEP - 1),
            offers=False,
            decodes=False,
            encodes=False,
            zstd_responses=False,
        )

    def test_without_zstd_the_call_offers_field_compression_alone(self) -> None:
        with mock.patch.object(compression_module, "AVAILABLE", False):
            config = trevrpc.Compression()
        for m, decodes, encodes in (
            (STREAM_BIDI, True, True),
            (STREAM_CLIENT, False, True),
            (STREAM_SERVER, True, False),
        ):
            budget = StreamBudget(64 * 1024 * 1024)
            call = CallCompression(config, ConnectionCompression(), budget, m)
            with self.subTest(kind=m.kind):
                self.assertEqual(call.stream_compression, StreamCompression.NONE)
                self.assertFalse(call.optimistic)
                self.assert_call(
                    call,
                    offers=True,
                    decodes=decodes,
                    encodes=encodes,
                    zstd_responses=False,
                    zstd_requests=False,
                )
                self.assertEqual(budget.used, 0)

    def test_without_zstd_or_field_compression_nothing_is_offered(self) -> None:
        with mock.patch.object(compression_module, "AVAILABLE", False):
            config = trevrpc.Compression()
        budget = StreamBudget(64 * 1024 * 1024, fields=False)
        call = CallCompression(config, ConnectionCompression(), budget, STREAM_BIDI)
        self.assertEqual(call.stream_compression, StreamCompression.NONE)
        self.assert_call(
            call,
            offers=False,
            decodes=False,
            encodes=False,
            zstd_responses=False,
            zstd_requests=False,
        )
        self.assertEqual(budget.used, 0)

    def test_the_budget_is_given_back(self) -> None:
        budget = StreamBudget(64 * 1024 * 1024)
        calls = [call_compression(m, budget=budget) for m in (STREAM_BIDI, STREAM_CLIENT)]
        self.assertGreater(budget.used, 0)
        for call in calls:
            call.close()
            call.close()
        self.assertEqual(budget.used, 0)

    def test_an_answer_enables_what_it_says(self) -> None:
        call = call_compression(STREAM_BIDI)
        self.assertFalse(call._fields_enabled or call._requests_enabled)
        call.learn(ANSWER_FIELDS)
        self.assertTrue(call._fields_enabled)
        self.assertFalse(call._requests_enabled)
        call.learn(ANSWER_BOTH)
        self.assertTrue(call._requests_enabled)
        call.close()
        # A call that has nothing to encode ignores it.
        call = call_compression(STREAM_SERVER)
        call.learn(ANSWER_BOTH)
        self.assertFalse(call._fields_enabled)
        call.close()


class FieldFramesTest(unittest.TestCase):
    """What a call's request direction sends, decoded by the other end of a call."""

    def exchange(
        self,
        sender: CallCompression,
        receiver: CallCompression,
        messages: list[bytes],
        *,
        answer_at: int = 0,
        answer: RpcAnswer = ANSWER_BOTH,
    ) -> list[int]:
        """The frame types of `messages`, once the `answer_at`th has been sent, each decoded."""
        from trevrpc._frames import FrameReader

        types: list[int] = []
        for i, message in enumerate(messages):
            if i == answer_at:
                sender.learn(answer)
            reader = FrameReader()
            reader.feed(sender.encode(message))
            frame = reader.next()
            assert frame is not None
            types.append(frame[0])
            self.assertEqual(receiver.decode(*frame, 1 << 20), message, f"message {i}")
        return types

    def test_per_message_before_the_answer_field_messages_after_it(self) -> None:
        budget = StreamBudget(64 * 1024 * 1024)
        sender = call_compression(STREAM_BIDI, budget=budget)
        receiver = call_compression(STREAM_BIDI, budget=budget)
        messages = [StringValue(value=record(i)).to_binary() for i in range(8)]
        types = self.exchange(sender, receiver, messages, answer_at=2)
        # Two before the answer, whose first message starts the zstd context, which stays on
        # while it pays.
        self.assertEqual(types[:3], [M, M, ZF])
        self.assertLessEqual(set(types[3:]), {F, ZF})
        # Each end holds the decoders of its responses and a field sender's first step; the
        # sender's zstd context is the only one that started.
        ends = DECODER_COST + FIELD_DECODER_MEMORY + FIELD_RESERVATION_STEP
        self.assertEqual(budget.used, 2 * ends + ENCODER_COST)
        sender.close()
        receiver.close()
        self.assertEqual(budget.used, 0)

    def test_requests_are_never_field_compressed_before_an_answer_that_says_so(self) -> None:
        for answer in (None, RpcAnswer((), True, 0, False)):
            with self.subTest(answer=answer):
                sender = call_compression(STREAM_BIDI, pessimistic=False)
                self.assertTrue(sender.optimistic)
                messages = [StringValue(value=record(i)).to_binary() for i in range(6)]
                frames = [sender.encode(m)[0] for m in messages[:2]]
                if answer is not None:
                    sender.learn(answer)
                frames += [sender.encode(m)[0] for m in messages[2:]]
                self.assertNotIn(F, frames)
                self.assertNotIn(ZF, frames)
                self.assertEqual(frames, [M, M, S, S, S, S])
                sender.close()

    def test_zstd_is_only_used_where_it_was_negotiated(self) -> None:
        for answer, allowed in ((ANSWER_FIELDS, {M, F}), (ANSWER_BOTH, {M, F, ZF})):
            sender = call_compression(STREAM_BIDI)
            receiver = call_compression(STREAM_BIDI)
            messages = [StringValue(value=record(i)).to_binary() for i in range(8)]
            types = self.exchange(sender, receiver, messages, answer=answer)
            self.assertLessEqual(set(types), allowed)
            if answer is ANSWER_FIELDS:
                self.assertEqual(set(types), {F})
            sender.close()
            receiver.close()

    def test_a_message_the_encoder_declines_goes_another_way_and_leaves_the_state(self) -> None:
        sender = call_compression(STREAM_BIDI)
        receiver = call_compression(STREAM_BIDI)
        # An unknown field with a varint longer than necessary cannot be reproduced.
        messages = [
            StringValue(value=record(0)).to_binary(),
            b"\x08\x81\x00",
            StringValue(value=record(1)).to_binary(),
        ]
        types = self.exchange(sender, receiver, messages, answer=ANSWER_FIELDS)
        self.assertEqual(types, [F, M, F])
        sender.close()
        receiver.close()

    def test_a_payload_past_the_frame_size_stops_field_compression(self) -> None:
        sender = call_compression(STREAM_BIDI, max_frame_size=4)
        receiver = call_compression(STREAM_BIDI)
        messages = [StringValue(value="x" * (3 + i)).to_binary() for i in range(3)]
        types = self.exchange(sender, receiver, messages, answer=ANSWER_FIELDS)
        self.assertEqual(types, [M, M, M])
        assert sender._field_sender is not None
        self.assertTrue(sender._field_sender.stopped)
        sender.close()
        receiver.close()

    def test_a_refused_call_starts_over(self) -> None:
        sender = call_compression(STREAM_BIDI, pessimistic=False)
        sender.learn(ANSWER_FIELDS)
        sender.keep(b"x")
        field_sender = sender._field_sender
        assert field_sender is not None
        field_sender.encoder.encode(StringValue(value="a").to_binary())
        sender._field_decoder = FieldDecoder()
        before = field_sender.encoder
        self.assertEqual(sender.refused(), [b"x"])
        self.assertIsNot(field_sender.encoder, before)
        self.assertEqual(field_sender.encoder.held, 0)
        self.assertFalse(sender._fields_enabled)
        self.assertIsNone(sender._field_decoder)
        self.assertTrue(sender.field_compression)
        # The replay offers again, and waits for its answer like any call.
        frame = FieldFramesTest.frame_types(sender, [StringValue(value="b").to_binary()])
        self.assertEqual(frame, [M])
        sender.learn(ANSWER_FIELDS)
        self.assertEqual(FieldFramesTest.frame_types(sender, [b"\x0a\x01c"]), [F])
        sender.close()

    @staticmethod
    def frame_types(call: CallCompression, messages: list[bytes]) -> list[int]:
        return [call.encode(m)[0] for m in messages]


class DecodingFieldFramesTest(unittest.TestCase):
    def test_a_call_that_did_not_enable_field_messages_refuses_them(self) -> None:
        call = call_compression(STREAM_CLIENT)
        for frame_type in (F, ZF):
            with self.subTest(frame_type=frame_type), self.assertRaises(TrevRpcError) as caught:
                call.decode(frame_type, b"\x00\x00", 1 << 20)
            self.assertEqual(caught.exception.code, Code.INTERNAL)
        call.close()

    def test_zstd_field_messages_need_zstd_stream_compression(self) -> None:
        with mock.patch.object(compression_module, "AVAILABLE", False):
            config = trevrpc.Compression()
        call = CallCompression(config, ConnectionCompression(), StreamBudget(1 << 26), STREAM_BIDI)
        with self.assertRaises(TrevRpcError) as caught:
            call.decode(ZF, b"\x00\x00", 1 << 20)
        self.assertEqual(caught.exception.code, Code.INTERNAL)
        call.close()

    def test_a_message_past_the_limit_is_resource_exhausted(self) -> None:
        from trevrpc._fields import FieldEncoder

        message = StringValue(value="z" * 100).to_binary()
        payload = FieldEncoder().encode(message)
        assert payload is not None
        call = call_compression(STREAM_BIDI)
        with self.assertRaises(TrevRpcError) as caught:
            call.decode(F, payload, len(message) - 1)
        self.assertEqual(caught.exception.code, Code.RESOURCE_EXHAUSTED)
        call.close()

    def test_an_invalid_payload_is_internal(self) -> None:
        call = call_compression(STREAM_BIDI)
        with self.assertRaises(TrevRpcError) as caught:
            call.decode(F, b"\x0c", 1 << 20)
        self.assertEqual(caught.exception.code, Code.INTERNAL)
        call.close()


class FieldSenderTest(unittest.TestCase):
    def test_the_gate_tries_zstd_again_every_32_messages(self) -> None:
        gate = FieldGate()
        self.assertTrue(gate.compress())
        # Zstd that makes messages larger turns it off, and a probe tries it again.
        while gate.savings > 0:
            gate.record(100, 104)
        skipped = 0
        while not gate.compress():
            skipped += 1
        self.assertEqual(skipped, FIELD_PROBE_EVERY)
        # Savings turn it on, and it stays on while they last.
        gate.record(100, 20)
        for _ in range(10):
            self.assertTrue(gate.compress())
            gate.record(100, 20)

    def test_the_gate_decays_by_an_eighth_toward_zero(self) -> None:
        gate = FieldGate()
        gate.savings = -9
        gate.record(10, 10)
        self.assertEqual(gate.savings, -8)
        gate.savings = 9
        gate.record(10, 10)
        self.assertEqual(gate.savings, 8)

    def test_a_sender_reserves_what_its_state_holds_in_steps(self) -> None:
        # Sixteen string fields of random values: their tables grow past the first step, which a
        # budget of 40 KiB has no room to follow with a second.
        rng = random.Random(9)

        def random_message() -> bytes:
            return b"".join(length_delimited(field, rng.randbytes(60)) for field in range(1, 17))

        for name, limit, stops in (("cannot grow", 40 << 10, True), ("can grow", 1 << 20, False)):
            with self.subTest(name):
                budget = StreamBudget(limit)
                sender = FieldSender.attach(budget, 4 * 1024 * 1024)
                assert sender is not None
                self.assertEqual(budget.used, FIELD_RESERVATION_STEP)
                results: list[bytes | None] = []
                for _ in range(200):
                    results.append(sender.encode(random_message()))
                    # The reservation covers the state, in whole steps, while the sender runs; it
                    # does not shrink when the state does.
                    if not sender.stopped:
                        self.assertGreaterEqual(budget.used, sender.encoder.held)
                        self.assertEqual(budget.used % FIELD_RESERVATION_STEP, 0)
                self.assertIsNotNone(results[0])
                if stops:
                    stopped = results.index(None)
                    self.assertTrue(all(r is None for r in results[stopped:]))
                    # The message that outgrew the budget still went out; a stopped sender holds
                    # nothing of the budget.
                    self.assertTrue(sender.stopped)
                    self.assertEqual(budget.used, 0)
                else:
                    self.assertNotIn(None, results)
                    self.assertGreater(budget.used, FIELD_RESERVATION_STEP)
                sender.release()
                self.assertEqual(budget.used, 0)

    def test_a_sender_needs_room_for_its_first_step(self) -> None:
        budget = StreamBudget(FIELD_RESERVATION_STEP - 1)
        self.assertIsNone(FieldSender.attach(budget, 1 << 20))
        self.assertEqual(budget.used, 0)


class MalformedTest(CompressionTest):
    async def expect_code(self, name: str, kind: MethodKind, code: Code) -> None:
        m = method(name, kind, MethodCompression.MESSAGE)
        with self.assertRaises(TrevRpcError) as caught:
            if kind == MethodKind.UNARY:
                await asyncio.wait_for(self.channel.unary(m, StringValue(value="a")), WAIT)
            else:
                async with self.channel.server_stream(m, StringValue(value="a")) as stream:
                    await asyncio.wait_for(stream.recv(), WAIT)
        self.assertEqual(caught.exception.code, code, caught.exception)

    async def test_an_invalid_compressed_response_is_internal(self) -> None:
        await self.expect_code("BadZstd", MethodKind.UNARY, Code.INTERNAL)

    async def test_a_compressed_response_too_large_is_resource_exhausted(self) -> None:
        await self.expect_code("TooLarge", MethodKind.UNARY, Code.RESOURCE_EXHAUSTED)

    async def test_a_stream_compressed_response_not_enabled_is_internal(self) -> None:
        await self.expect_code("UnaskedStream", MethodKind.SERVER_STREAMING, Code.INTERNAL)


if __name__ == "__main__":
    unittest.main()
