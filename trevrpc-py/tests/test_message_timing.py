"""Per-message arrival timing (`message_timing=True`): the log of reads, the stream's frame
arrivals, and calls against the test server's scripted responses, over native QUIC and QMux.

A message that came in two reads is told apart from one that came in one by the time between the
reads, which a stepped clock sets exactly: the script waits until the client stamped the first read,
moves the clock, and sends the rest."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import unittest
from collections.abc import Awaitable, Callable
from typing import ClassVar
from unittest import mock

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Delivery, MessageTiming, Method, MethodCompression, MethodKind
from trevrpc._arrival import Arrival, ArrivalLog, datagram_arrival, timing
from trevrpc._datagram import DatagramFlow
from trevrpc._frames import FrameType, encode_frame
from trevrpc._message_stream import (
    MessageStreamReader,
    ReceivedMessageStream,
    encode_message_stream,
)
from trevrpc._stream import Stream
from trevrpc._varint import encode_varint

from .clock import stepped_clock
from .server import (
    WAIT,
    ServerCall,
    Signal,
    TestServer,
    _headers_frame,  # pyright: ignore[reportPrivateUsage]
    _status_frame,  # pyright: ignore[reportPrivateUsage]
    start_server,
)

PAUSE = 0.5
"""How far the stepped clock moves between the two reads of a message."""


def method(
    kind: MethodKind = MethodKind.SERVER_STREAMING,
    name: str = "Scripted",
    *,
    responses: Delivery = Delivery.RELIABLE,
    compression: MethodCompression = MethodCompression.UNSPECIFIED,
) -> Method[StringValue, StringValue]:
    return Method(
        f"/test.Echo/{name}",
        kind,
        StringValue,
        StringValue,
        request_delivery=Delivery.RELIABLE,
        response_delivery=responses,
        compression=compression,
    )


ON_STREAM = method()
DROPPABLE = method(responses=Delivery.DROPPABLE)
UNRELIABLE = method(responses=Delivery.UNRELIABLE)
UNARY = method(MethodKind.UNARY, "Unary")
CLIENT_STREAM = method(MethodKind.CLIENT_STREAMING, "ClientStream")
BOUNDED_ECHO = method(
    MethodKind.BIDI_STREAMING, "BoundedEcho", compression=MethodCompression.STREAM
)
UNKNOWN = encode_frame(0x21, b"unknown")
"""A frame of a type nobody knows, which readers skip."""


class Reads:
    """What the logs of reads recorded, and a wait for the client to have stamped a read."""

    def __init__(self, test: unittest.TestCase) -> None:
        self.sizes: list[int] = []
        self.logs: list[ArrivalLog] = []
        self.changed = Signal()
        original = ArrivalLog.add

        def add(log: ArrivalLog, size: int, at: float) -> None:
            original(log, size, at)
            if log not in self.logs:
                self.logs.append(log)
            self.sizes.append(size)
            self.changed.notify()

        test.enterContext(mock.patch.object(ArrivalLog, "add", add))

    async def stamped(self, size: int) -> None:
        """Waits until a stream's reads add up to `size` bytes."""
        await self.changed.wait_until(lambda: any(log.received >= size for log in self.logs))


class Timed:
    """The response messages of a call with when each arrived."""

    def __init__(self, items: list[tuple[StringValue, MessageTiming | None]]) -> None:
        self.items = items

    def values(self) -> list[str]:
        return [message.value for message, _ in self.items]

    def timing(self, index: int = 0) -> MessageTiming:
        timed = self.items[index][1]
        assert timed is not None
        return timed


class TimingTest(unittest.IsolatedAsyncioTestCase):
    transport: ClassVar[str] = "quic"
    server: TestServer
    channel: trevrpc.Channel

    async def asyncSetUp(self) -> None:
        self.server = await start_server()
        self.addCleanup(self.server.close)
        port = self.server.port if self.transport == "quic" else self.server.tcp_port
        self.channel = trevrpc.Channel(
            f"127.0.0.1:{port}",
            ca=self.server.ca,
            server_name="localhost",
            transport=self.transport,  # pyright: ignore[reportArgumentType]
        )
        self.addAsyncCleanup(self.channel.close)
        self.reads = Reads(self)

    def script(self, script: Callable[[ServerCall], Awaitable[None]]) -> None:
        self.server.script = script

    async def collect(
        self, m: Method[StringValue, StringValue] = ON_STREAM, **options: object
    ) -> Timed:
        """The messages of a scripted server-streaming call with their timing, then its status."""
        async with self.channel.server_stream(
            m,
            StringValue(value="go"),
            **options,  # pyright: ignore[reportArgumentType]
        ) as call:
            items = [item async for item in call.timed()]
            await asyncio.wait_for(call.status(), WAIT)
        return Timed(items)


class StreamTimingTest(TimingTest):
    """The messages of the call's stream."""

    async def test_a_message_in_two_reads_spans_the_time_between_them(self) -> None:
        clock = stepped_clock(self)
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="x" * 200).to_binary())
        first = 50
        head = UNKNOWN + _headers_frame({}) + frame[:first]

        async def script(call: ServerCall) -> None:
            call.send(head)
            await self.reads.stamped(len(head))
            await clock.advance(PAUSE)
            call.send(frame[first:] + _status_frame(), end=True)

        self.script(script)
        timed = await self.collect(message_timing=True)
        self.assertEqual(timed.values(), ["x" * 200])
        # The unknown frame and the HEADERS are no part of the message.
        result = timed.timing()
        self.assertEqual(result.wire_size, len(frame))
        self.assertEqual(result.later_bytes, len(frame) - first)
        self.assertGreaterEqual(result.last_byte_at - result.first_byte_at, PAUSE)

    async def test_the_message_after_it_starts_in_the_read_that_ends_it(self) -> None:
        clock = stepped_clock(self)
        one = encode_frame(FrameType.MESSAGE, StringValue(value="a" * 100).to_binary())
        two = encode_frame(FrameType.MESSAGE, StringValue(value="b" * 100).to_binary())
        first = 30
        head = _headers_frame({}) + one[:first]

        async def script(call: ServerCall) -> None:
            call.send(head)
            await self.reads.stamped(len(head))
            await clock.advance(PAUSE)
            call.send(one[first:] + two + _status_frame(), end=True)

        self.script(script)
        timed = await self.collect(message_timing=True)
        self.assertEqual(timed.values(), ["a" * 100, "b" * 100])
        self.assertEqual(timed.timing(0).later_bytes, len(one) - first)
        self.assertGreaterEqual(timed.timing(0).last_byte_at - timed.timing(0).first_byte_at, PAUSE)
        # The second came whole with the end of the first: one read.
        second = timed.timing(1)
        self.assertEqual(second.first_byte_at, second.last_byte_at)
        self.assertEqual((second.wire_size, second.later_bytes), (len(two), 0))
        self.assertEqual(second.first_byte_at, timed.timing(0).last_byte_at)

    async def test_a_message_that_arrived_in_one_read_has_equal_times(self) -> None:
        frames = [encode_frame(FrameType.MESSAGE, StringValue(value=v).to_binary()) for v in "ab"]

        async def script(call: ServerCall) -> None:
            call.send(_headers_frame({}) + UNKNOWN + b"".join(frames) + _status_frame(), end=True)

        self.script(script)
        timed = await self.collect(message_timing=True)
        self.assertEqual(timed.values(), ["a", "b"])
        for index, frame in enumerate(frames):
            result = timed.timing(index)
            self.assertEqual(result.first_byte_at, result.last_byte_at)
            self.assertEqual((result.wire_size, result.later_bytes), (len(frame), 0))

    async def test_times_are_on_the_event_loops_clock(self) -> None:
        loop = asyncio.get_running_loop()

        async def script(call: ServerCall) -> None:
            call.send(
                _headers_frame({}) + call.message("a") + _status_frame(),
                end=True,
            )

        self.script(script)
        before = loop.time()
        timed = await self.collect(message_timing=True)
        after = loop.time()
        result = timed.timing()
        self.assertTrue(before <= result.first_byte_at <= result.last_byte_at <= after)

    async def test_a_call_without_the_option_has_no_timing(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send(_headers_frame({}) + call.message("a") + call.message("b"))
            call.send(_status_frame(), end=True)

        self.script(script)
        timed = await self.collect()
        self.assertEqual(
            timed.items, [(StringValue(value="a"), None), (StringValue(value="b"), None)]
        )
        # Nothing was stamped: the clock was not read for the call.
        self.assertEqual(self.reads.sizes, [])

    async def test_the_plain_receive_is_unchanged_on_a_timed_call(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send(_headers_frame({}) + call.message("a") + _status_frame(), end=True)

        self.script(script)
        async with self.channel.server_stream(
            ON_STREAM, StringValue(value="go"), message_timing=True
        ) as call:
            self.assertEqual(await asyncio.wait_for(call.recv(), WAIT), StringValue(value="a"))
            self.assertIsNone(await asyncio.wait_for(call.recv(), WAIT))
            self.assertIsNone(await asyncio.wait_for(call.recv_timed(), WAIT))

    async def test_the_option_has_no_effect_on_unary_and_client_streaming_calls(self) -> None:
        reply = await self.channel.unary(UNARY, StringValue(value="u"), message_timing=True)
        self.assertEqual(reply.value, "u")
        call = self.channel.client_stream(CLIENT_STREAM, message_timing=True)
        await call.send(StringValue(value="c"))
        self.assertEqual((await call.close_and_recv()).value, "c")
        self.assertFalse(call._call._timed)
        self.assertEqual(self.reads.sizes, [])

    async def test_a_compressed_message_is_sized_as_it_arrived(self) -> None:
        compressed = method(compression=MethodCompression.MESSAGE)
        self.channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.port if self.transport == 'quic' else self.server.tcp_port}",
            ca=self.server.ca,
            server_name="localhost",
            transport=self.transport,  # pyright: ignore[reportArgumentType]
            compression=trevrpc.Compression(),
        )
        self.addAsyncCleanup(self.channel.close)
        sent: list[int] = []

        async def script(call: ServerCall) -> None:
            frame = call.message("y" * 4000)
            sent.append(len(frame))
            call.send(_headers_frame({}) + frame + _status_frame(), end=True)

        self.script(script)
        timed = await self.collect(compressed, message_timing=True)
        self.assertEqual(timed.values(), ["y" * 4000])
        self.assertEqual(timed.timing().wire_size, sent[0])
        self.assertLess(sent[0], 4000)


class QMuxStreamTimingTest(StreamTimingTest):
    transport = "tcp"


class DatagramTimingTest(TimingTest):
    async def test_a_datagram_message_arrives_at_once(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="d").to_binary())

        async def script(call: ServerCall) -> None:
            call.send_headers()
            assert call.wire is not None
            self.assertTrue(call.wire.send_datagram(frame))
            call.send_status(datagram_count=1)

        self.script(script)
        timed = await self.collect(UNRELIABLE, message_timing=True)
        self.assertEqual(timed.values(), ["d"])
        result = timed.timing()
        self.assertEqual(result.first_byte_at, result.last_byte_at)
        # The flow ID is no part of it.
        self.assertEqual((result.wire_size, result.later_bytes), (len(frame), 0))

    async def test_a_held_datagram_keeps_when_it_arrived(self) -> None:
        clock = stepped_clock(self)
        loop = asyncio.get_running_loop()
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="d").to_binary())
        seen = Signal()
        arrived: list[float] = []
        on_datagram = DatagramFlow.on_datagram

        def spy(flow: DatagramFlow, payload: bytes) -> None:
            on_datagram(flow, payload)
            arrived.append(loop.time())
            seen.notify()

        async def script(call: ServerCall) -> None:
            assert call.wire is not None
            # Before the HEADERS: the call holds it.
            self.assertTrue(call.wire.send_datagram(frame))
            await seen.wait_until(lambda: bool(arrived))
            await clock.advance(PAUSE)
            call.send_headers()
            call.send_status(datagram_count=1)

        self.script(script)
        with mock.patch.object(DatagramFlow, "on_datagram", spy):
            timed = await self.collect(UNRELIABLE, message_timing=True)
        result = timed.timing()
        self.assertEqual(result.first_byte_at, result.last_byte_at)
        self.assertLessEqual(result.first_byte_at, arrived[0])
        # Delivery came a pause later, which is not when the datagram arrived.
        self.assertLess(result.first_byte_at, arrived[0] + PAUSE)
        self.assertEqual((result.wire_size, result.later_bytes), (len(frame), 0))

    async def test_a_call_without_the_option_has_no_timing_for_datagrams(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="d").to_binary())

        async def script(call: ServerCall) -> None:
            call.send_headers()
            assert call.wire is not None
            self.assertTrue(call.wire.send_datagram(frame))
            call.send_status(datagram_count=1)

        self.script(script)
        timed = await self.collect(UNRELIABLE)
        self.assertEqual(timed.items, [(StringValue(value="d"), None)])


class MessageStreamTimingTest(TimingTest):
    async def test_a_message_stream_in_one_read_has_equal_times(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="m").to_binary())

        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.message_stream(frame)
            call.send_status(stream_count=1)

        self.script(script)
        timed = await self.collect(DROPPABLE, message_timing=True)
        self.assertEqual(timed.values(), ["m"])
        result = timed.timing()
        self.assertEqual(result.first_byte_at, result.last_byte_at)
        # The stream type and flow ID are no part of it.
        self.assertEqual((result.wire_size, result.later_bytes), (len(frame), 0))

    async def test_a_message_stream_in_two_reads_spans_the_time_between_them(self) -> None:
        clock = stepped_clock(self)
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="x" * 200).to_binary())
        first = 60

        async def script(call: ServerCall) -> None:
            data = encode_message_stream(call.flow, frame)
            cut = len(data) - len(frame) + first
            call.send_headers()
            stream_id = call.open_stream(data[:cut], end=False)
            call.streams_sent += 1
            await self.reads.stamped(cut)
            await clock.advance(PAUSE)
            call.write_stream(stream_id, data[cut:], end=True)
            call.send_status(stream_count=1)

        self.script(script)
        timed = await self.collect(DROPPABLE, message_timing=True)
        self.assertEqual(timed.values(), ["x" * 200])
        result = timed.timing()
        self.assertEqual((result.wire_size, result.later_bytes), (len(frame), len(frame) - first))
        self.assertGreaterEqual(result.last_byte_at - result.first_byte_at, PAUSE)

    async def test_the_start_of_a_stream_that_arrives_in_pieces_is_no_part_of_the_message(
        self,
    ) -> None:
        clock = stepped_clock(self)
        frame = encode_frame(FrameType.MESSAGE, StringValue(value="z" * 20).to_binary())

        async def script(call: ServerCall) -> None:
            data = encode_message_stream(call.flow, frame)
            call.send_headers()
            # Only the stream type: the call does not know the stream's flow yet.
            stream_id = call.open_stream(data[:1], end=False)
            call.streams_sent += 1
            await clock.advance(PAUSE)
            call.write_stream(stream_id, data[1:], end=True)
            call.send_status(stream_count=1)

        self.script(script)
        timed = await self.collect(DROPPABLE, message_timing=True)
        result = timed.timing()
        self.assertEqual(result.first_byte_at, result.last_byte_at)
        self.assertEqual((result.wire_size, result.later_bytes), (len(frame), 0))

    async def test_a_call_without_the_option_has_no_timing_for_message_streams(self) -> None:
        async def script(call: ServerCall) -> None:
            call.send_headers()
            call.message_stream(call.message("m"))
            call.send_status(stream_count=1)

        self.script(script)
        timed = await self.collect(DROPPABLE)
        self.assertEqual(timed.items, [(StringValue(value="m"), None)])
        self.assertEqual(self.reads.sizes, [])


class ReplayTimingTest(TimingTest):
    async def test_a_replayed_call_keeps_timing_its_messages(self) -> None:
        self.server.refuse_after = 3
        channel = trevrpc.Channel(
            f"127.0.0.1:{self.server.port}",
            ca=self.server.ca,
            server_name="localhost",
            transport="quic",
            compression=trevrpc.Compression(),
        )
        self.addAsyncCleanup(channel.close)
        values = [f"value {i}" for i in range(6)]
        timed: list[tuple[StringValue, MessageTiming | None]] = []
        async with channel.bidi_stream(BOUNDED_ECHO, message_timing=True) as call:

            async def read() -> None:
                async for item in call.timed():
                    timed.append(item)

            reader = asyncio.create_task(read())
            for value in values:
                await call.send(StringValue(value=value))
            await asyncio.wait_for(call.close_send(), WAIT)
            await asyncio.wait_for(reader, WAIT)
        refused, _ = self.server.calls
        self.assertTrue(refused.refused)
        self.assertEqual([message.value for message, _ in timed], values)
        for _, result in timed:
            assert result is not None
            self.assertGreater(result.wire_size, 0)
            self.assertLessEqual(result.first_byte_at, result.last_byte_at)


class ArrivalLogTest(unittest.TestCase):
    def test_reads_of_one_batch_are_one_read(self) -> None:
        log = ArrivalLog()
        for size in (10, 20, 30):
            log.add(size, 1.0)
        log.add(0, 5.0)
        log.add(40, 2.0)
        self.assertEqual(log.received, 100)
        # The frame spans the first batch and a part of the second.
        self.assertEqual(log.frame(0, 70), (1.0, 2.0, 70, 10))
        self.assertEqual(log.frame(0, 60), (1.0, 1.0, 60, 0))

    def test_a_frame_starts_in_the_read_that_brought_its_first_byte(self) -> None:
        log = ArrivalLog()
        log.add(10, 1.0)
        log.add(10, 2.0)
        log.add(10, 3.0)
        # A frame of an earlier read ends where the next one starts: its first byte is the first
        # of the next read.
        self.assertEqual(log.frame(0, 10), (1.0, 1.0, 10, 0))
        self.assertEqual(log.frame(10, 25), (2.0, 3.0, 15, 5))
        self.assertEqual(log.frame(25, 30), (3.0, 3.0, 5, 0))

    def test_a_read_that_spans_frames_is_the_arrival_of_each(self) -> None:
        log = ArrivalLog()
        log.add(100, 1.0)
        log.add(100, 2.0)
        self.assertEqual(log.frame(0, 40), (1.0, 1.0, 40, 0))
        self.assertEqual(log.frame(40, 140), (1.0, 2.0, 100, 40))
        self.assertEqual(log.frame(140, 200), (2.0, 2.0, 60, 0))

    def test_timing_and_datagram_arrival(self) -> None:
        self.assertIsNone(timing(None))
        arrival: Arrival = datagram_arrival(7.0, 12)
        self.assertEqual(timing(arrival), MessageTiming(7.0, 7.0, 12, 0))


class StreamArrivalTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.transport = mock.Mock()
        self.now = 0.0
        self.transport.arrival_time.side_effect = lambda: self.now
        self.stream = Stream(self.transport, 0, 1 << 20)

    def feed(self, data: bytes, at: float) -> None:
        self.now = at
        self.stream.on_data(data, False)

    async def test_frames_are_resolved_from_the_reads_that_brought_them(self) -> None:
        self.stream.record_arrivals()
        header = encode_frame(FrameType.HEADERS, b"")
        message = encode_frame(FrameType.MESSAGE, b"m" * 50)
        other = encode_frame(FrameType.MESSAGE, b"o" * 20)
        data = UNKNOWN + header + message + other
        # The reader is behind: every read arrived before it parsed anything.
        self.feed(data[:20], 1.0)
        self.feed(data[20 : len(UNKNOWN) + len(header) + 10], 2.0)
        self.feed(data[len(UNKNOWN) + len(header) + 10 : -5], 3.0)
        self.feed(data[-5:], 4.0)
        self.assertEqual(await self.stream.read_frame(), (FrameType.HEADERS, b""))
        self.assertEqual(await self.stream.read_frame(), (FrameType.MESSAGE, b"m" * 50))
        # The first read ends 9 bytes into the message, and the third brings its last byte.
        self.assertEqual(self.stream.frame_arrival(), (1.0, 3.0, len(message), len(message) - 9))
        self.assertEqual(await self.stream.read_frame(), (FrameType.MESSAGE, b"o" * 20))
        self.assertEqual(self.stream.frame_arrival(), (3.0, 4.0, len(other), 5))

    async def test_a_stream_that_does_not_record_stamps_nothing(self) -> None:
        self.feed(encode_frame(FrameType.MESSAGE, b"m"), 1.0)
        await self.stream.read_frame()
        self.assertIsNone(self.stream.frame_arrival())
        self.transport.arrival_time.assert_not_called()


class MessageStreamReaderArrivalTest(unittest.TestCase):
    def test_the_prefix_and_unknown_frames_are_no_part_of_the_message(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"m" * 30)
        data = encode_message_stream(5, UNKNOWN + frame)
        log = ArrivalLog()
        reader = MessageStreamReader(arrivals=log)
        cut = len(data) - len(frame) + 12
        log.add(cut, 1.0)
        self.assertIsNone(reader.feed(data[:cut]))
        log.add(len(data) - cut, 2.0)
        self.assertIsNone(reader.feed(data[cut:]))
        result = reader.finish()
        assert isinstance(result, ReceivedMessageStream)
        self.assertEqual(result.arrival, (1.0, 2.0, len(frame), len(frame) - 12))

    def test_a_reader_without_a_log_reports_no_arrival(self) -> None:
        data = encode_message_stream(5, encode_frame(FrameType.MESSAGE, b"m"))
        result = MessageStreamReader().feed(data)
        self.assertIsNone(result)
        reader = MessageStreamReader()
        reader.feed(data)
        finished = reader.finish()
        assert isinstance(finished, ReceivedMessageStream)
        self.assertIsNone(finished.arrival)
        self.assertEqual(encode_varint(5), data[1:2])
