"""Priority updates as a call writes them: the exact writes of `set_priority()` on a fake transport
that holds writes back as flow control does, and the QMux send queue that a change reorders."""

from __future__ import annotations

import asyncio
import unittest
from collections.abc import Callable
from typing import Literal, override
from unittest import mock

from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Method, MethodCompression, MethodKind, Priority, TrevRpcError
from trevrpc._call import CallOptions, _StreamingCall
from trevrpc._compression import Compression, ConnectionCompression, StreamBudget
from trevrpc._connection_metadata import ConnectionMetadataSource, ConnectionMetadataState
from trevrpc._datagram import DatagramReceiver
from trevrpc._frames import FrameReader, FrameType, encode_frame
from trevrpc._qmux import _SendQueue, _StreamState
from trevrpc._stream import Stream
from trevrpc._validator import MessageValidator
from trevrpc._wire import RpcPriority, read_fields

from .server import REFUSAL, Signal, _status_frame
from .test_quic import BIDI, CLIENT_STREAM, SERVER_STREAM, s


def _frames(data: bytes) -> list[tuple[int, bytes]]:
    reader = FrameReader()
    reader.feed(data)
    frames: list[tuple[int, bytes]] = []
    while (frame := reader.next()) is not None:
        frames.append(frame)
    assert not reader.buffered
    return frames


def _update(urgency: int, incremental: bool = False) -> tuple[int, bytes]:
    return (FrameType.PRIORITY_UPDATE, RpcPriority(urgency, incremental).encode())


def _message(value: str) -> tuple[int, bytes]:
    return (FrameType.MESSAGE, s(value).to_binary())


def _request_priority(payload: bytes) -> RpcPriority | None:
    """The priority field of a REQUEST's payload."""
    for number, _, value in read_fields(payload):
        if number == 10 and isinstance(value, bytes):
            return RpcPriority.decode(value)
    return None


class FakeTransport:
    """A connection with one stream that records what is written on it. While `room` is unset a
    write waits, as on flow control, until `drain()`."""

    def __init__(self) -> None:
        self.compression = ConnectionCompression()
        self.connection_metadata = ConnectionMetadataState()
        self.message_streams = False
        self.room = True
        self.writes: list[tuple[list[tuple[int, bytes]], bool]] = []
        """Each write's frames, and whether it ended the stream."""
        self.stream_writes: dict[int, list[tuple[list[tuple[int, bytes]], bool]]] = {}
        """The writes of each stream, by its ID."""
        self.priorities: list[RpcPriority] = []
        self.prioritized: list[tuple[int, RpcPriority]] = []
        """Each stream rescheduled, by its ID, and its new priority."""
        self.ended: list[str] = []
        """How the send side was reset: `reset` or `abort`."""
        self.changed = Signal()
        self.stream: Stream | None = None

    def drain(self) -> None:
        self.room = True
        assert self.stream is not None
        self.stream.on_drained()

    def arrival_time(self) -> float:
        return 0.0

    def open_flow(self, receiver: DatagramReceiver) -> int | None:
        return None

    def send_datagram(self, data: bytes) -> bool:
        return False

    def close_flow(self, flow_id: int) -> None:
        pass

    def write_message_stream(
        self,
        data: bytes,
        on_sent: Callable[[int], None],
        on_stopped: Callable[[int], None],
        priority: RpcPriority | None = None,
    ) -> int | None:
        return None

    def prioritize_message_stream(self, stream_id: int, priority: RpcPriority) -> None:
        pass

    def reset_message_stream(self, stream_id: int) -> bool:
        return False

    def wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        pass

    def cancel_wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        pass

    def stop_uni_stream(self, stream_id: int) -> None:
        pass

    def release_uni_stream(self, stream_id: int) -> None:
        pass

    def consume_uni_stream(self, stream_id: int) -> None:
        pass

    def write(self, stream: Stream, data: bytes, end: bool) -> bool:
        self.writes.append((_frames(data), end))
        self.stream_writes.setdefault(stream.id, []).append((_frames(data), end))
        self.changed.notify()
        return self.room

    def prioritize(self, stream: Stream, priority: RpcPriority) -> None:
        self.priorities.append(priority)
        self.prioritized.append((stream.id, priority))

    def release(self, stream: Stream, size: int) -> None:
        pass

    def reset_send(self, stream: Stream) -> None:
        self.ended.append("reset")
        self.changed.notify()

    def abort(self, stream: Stream, *, reset: bool, stop: bool) -> None:
        self.ended.append("abort")
        self.changed.notify()

    def finished(self, stream: Stream) -> None:
        pass


class FakeChannel:
    max_frame_size = 1 << 20
    stream_budget: StreamBudget | None = None
    validator: MessageValidator | None = None

    def __init__(self) -> None:
        self.compression = Compression()
        self.connection_metadata = ConnectionMetadataSource()
        self.transport = FakeTransport()
        self.opened_with: list[RpcPriority | None] = []
        self.hold_opens = False
        """Set to hold each open while `opens_released` is unset, after saying so in `opening`."""
        self.opening = 0
        self.opens_released = asyncio.Event()

    async def open_stream(
        self, max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
    ) -> Stream:
        if self.hold_opens:
            self.opening += 1
            self.transport.changed.notify()
            await self.opens_released.wait()
        stream = Stream(self.transport, 4 * len(self.opened_with), max_frame_size)
        self.opened_with.append(priority)
        self.transport.stream = stream
        self.transport.changed.notify()
        return stream


class WatchedLock(asyncio.Lock):
    """A lock that counts the acquisitions that had to wait for it, and says when one starts."""

    def __init__(self, changed: Signal) -> None:
        super().__init__()
        self.waited = 0
        self._changed = changed

    @override
    async def acquire(self) -> Literal[True]:
        if self.locked():
            self.waited += 1
            self._changed.notify()
        return await super().acquire()


class WritesTest(unittest.IsolatedAsyncioTestCase):
    @override
    async def asyncSetUp(self) -> None:
        self.channel = FakeChannel()
        self.transport = self.channel.transport

    async def start(
        self, kind: str, first: StringValue | None = None, **options: bool
    ) -> _StreamingCall[StringValue, StringValue]:
        method = {"bidi": BIDI, "client": CLIENT_STREAM, "server": SERVER_STREAM}[kind]
        call = _StreamingCall(self.channel, method, CallOptions(**options), first)  # pyrefly: ignore[bad-argument-type]
        await call._stream_ready()
        return call

    async def written(self, count: int) -> None:
        await self.transport.changed.wait_until(lambda: len(self.transport.writes) >= count)

    def respond(self, call: _StreamingCall[StringValue, StringValue], data: bytes) -> None:
        stream = call._stream
        assert stream is not None
        stream.on_data(data, True)

    async def test_a_change_before_the_request_goes_right_after_it(self) -> None:
        call = _StreamingCall(self.channel, BIDI, {}, None)
        call.set_priority(Priority(2, incremental=True))
        await call._stream_ready()
        # The stream is opened with it, and the server told right after the REQUEST.
        self.assertEqual(self.channel.opened_with, [RpcPriority(2, True)])
        [(frames, end)] = self.transport.writes
        self.assertEqual([f[0] for f in frames], [FrameType.REQUEST, FrameType.PRIORITY_UPDATE])
        self.assertEqual(frames[1], _update(2, True))
        self.assertFalse(end)
        call.cancel()

    async def test_changes_while_a_write_waits_go_out_as_the_latest_once_it_is_done(self) -> None:
        call = await self.start("bidi")
        self.transport.room = False
        send = asyncio.create_task(call.send(s("a")))
        await self.written(2)
        call.set_priority(Priority(1))
        call.set_priority(Priority(4, incremental=True))
        call.set_priority(Priority(6))
        # The stream sends by each at once; the server hears of the latest only.
        self.assertEqual(
            self.transport.priorities,
            [RpcPriority(1, False), RpcPriority(4, True), RpcPriority(6, False)],
        )
        await asyncio.sleep(0)
        self.assertEqual(len(self.transport.writes), 2)
        self.transport.drain()
        await send
        await self.written(3)
        await call.send(s("b"))
        self.assertEqual(
            self.transport.writes[1:],
            [([_message("a")], False), ([_update(6)], False), ([_message("b")], False)],
        )
        call.cancel()

    async def test_a_change_goes_out_ahead_of_the_request_sent_after_it(self) -> None:
        call = await self.start("client")
        call.set_priority(Priority(3))
        await call.send(s("a"))
        await asyncio.sleep(0)
        self.assertEqual(self.transport.writes[1:], [([_update(3), _message("a")], False)])
        call.cancel()

    async def test_a_change_before_the_close_goes_ahead_of_the_end_and_later_ones_do_nothing(
        self,
    ) -> None:
        call = await self.start("client")
        await call.send(s("a"))
        call.set_priority(Priority(5))
        await call.close_send()
        call.set_priority(Priority(0))
        await asyncio.sleep(0)
        self.assertEqual(
            self.transport.writes[1:], [([_message("a")], False), ([_update(5)], True)]
        )
        self.assertEqual(self.transport.priorities, [RpcPriority(5, False)])
        call.cancel()

    async def test_a_server_streaming_call_without_the_option_ends_its_requests_with_its_message(
        self,
    ) -> None:
        call = await self.start("server", s("x"))
        call.set_priority(Priority(1))
        await asyncio.sleep(0)
        [(frames, end)] = self.transport.writes
        self.assertEqual([f[0] for f in frames], [FrameType.REQUEST, FrameType.MESSAGE])
        self.assertTrue(end)
        self.assertEqual(self.transport.priorities, [])
        self.respond(call, _status_frame())
        self.assertIsNone(await call.recv())

    async def test_a_held_server_streaming_call_ends_its_requests_after_the_status(self) -> None:
        call = await self.start("server", s("x"), priority_updates=True)
        [(frames, end)] = self.transport.writes
        self.assertEqual([f[0] for f in frames], [FrameType.REQUEST, FrameType.MESSAGE])
        self.assertFalse(end)
        call.set_priority(Priority(0, incremental=True))
        await self.written(2)
        self.assertEqual(self.transport.writes[1], ([_update(0, True)], False))
        self.respond(call, encode_frame(FrameType.MESSAGE, s("y").to_binary()) + _status_frame())
        self.assertEqual(await call.recv(), s("y"))
        self.assertIsNone(await call.recv())
        self.assertEqual(self.transport.writes[2:], [([], True)])
        self.assertEqual(self.transport.ended, [])
        call.set_priority(Priority(7))
        await asyncio.sleep(0)
        self.assertEqual(len(self.transport.writes), 3)

    async def test_a_held_end_follows_an_update_still_waiting_on_flow_control(self) -> None:
        call = await self.start("server", s("x"), priority_updates=True)
        self.transport.room = False
        call.set_priority(Priority(2))
        await self.written(2)
        self.respond(call, _status_frame())
        self.assertIsNone(await call.recv())
        self.assertEqual(self.transport.writes[1:], [([_update(2)], False), ([], True)])
        self.assertEqual(self.transport.ended, [])
        self.transport.drain()

    async def test_a_held_request_side_the_server_stopped_ends_without_an_error(self) -> None:
        call = await self.start("server", s("x"), priority_updates=True)
        stream = call._stream
        assert stream is not None
        stream.on_stop_sending(0)
        call.set_priority(Priority(1))
        self.respond(call, _status_frame())
        self.assertIsNone(await call.recv())
        self.assertEqual(len(self.transport.writes), 1)
        self.assertEqual(self.transport.ended, [])

    async def test_a_cancelled_held_call_resets_its_request_side(self) -> None:
        call = await self.start("server", s("x"), priority_updates=True)
        call.cancel()
        self.assertEqual(self.transport.ended, ["abort"])
        self.assertEqual(len(self.transport.writes), 1)
        with self.assertRaises(TrevRpcError) as caught:
            await call.recv()
        self.assertEqual(caught.exception.code, Code.CANCELLED)
        call.set_priority(Priority(1))
        self.assertEqual(self.transport.priorities, [])

    async def test_a_failed_held_call_resets_its_request_side(self) -> None:
        call = await self.start("server", s("x"), priority_updates=True)
        stream = call._stream
        assert stream is not None
        stream.on_data(b"", True)
        with self.assertRaises(TrevRpcError) as caught:
            await call.recv()
        self.assertEqual(caught.exception.code, Code.INTERNAL)
        self.assertEqual(self.transport.ended, ["abort"])
        self.assertEqual(len(self.transport.writes), 1)


class SendQueueTest(unittest.TestCase):
    def test_a_change_moves_a_queued_stream(self) -> None:
        queue = _SendQueue()
        first, second, third = (_StreamState(mock.Mock(), 0, 0) for _ in range(3))
        for state in (first, second, third):
            queue.push(state)
        queue.reprioritize(second, RpcPriority(1, False))
        queue.reprioritize(first, RpcPriority(1, False))
        self.assertEqual(list(queue.queued()), [second, first, third])
        # A stream given its priority again goes after the others of its urgency.
        queue.reprioritize(second, RpcPriority(1, False))
        self.assertEqual(list(queue.queued()), [first, second, third])
        queue.reprioritize(first, RpcPriority(5, True))
        self.assertEqual(list(queue.queued()), [second, third, first])
        self.assertEqual(len(queue.shared[3]) + len(queue.shared[5]), 2)

    def test_a_change_to_a_stream_that_is_not_queued_applies_when_it_is(self) -> None:
        queue = _SendQueue()
        state = _StreamState(mock.Mock(), 0, 0)
        queue.reprioritize(state, RpcPriority(0, False))
        self.assertFalse(state.ready)
        queue.push(state)
        self.assertEqual(queue.sequential[0], [state])


STREAM_BIDI = Method(
    "/test.Echo/Bidi",
    MethodKind.BIDI_STREAMING,
    StringValue,
    StringValue,
    compression=MethodCompression.STREAM,
)


@unittest.skipUnless(Compression().available, "needs zstd")
class ReplayTest(unittest.IsolatedAsyncioTestCase):
    """A change made while a refused optimistic call is replayed, as a writer holding the refused
    stream waits for the request stream: the replay's stream must end up with it."""

    @override
    async def asyncSetUp(self) -> None:
        self.channel = FakeChannel()
        # Room for an optimistic call's decoders, field state and compressing context.
        self.channel.stream_budget = StreamBudget(2 << 20)
        self.transport = self.channel.transport

    async def start(
        self, **options: Priority
    ) -> tuple[_StreamingCall[StringValue, StringValue], WatchedLock]:
        call = _StreamingCall(self.channel, STREAM_BIDI, CallOptions(**options), None)  # pyrefly: ignore[bad-argument-type]
        lock = WatchedLock(self.transport.changed)
        call._write_lock = lock
        await call._stream_ready()
        compression = call._compression
        assert compression is not None and compression.optimistic
        return call, lock

    async def refuse(self, call: _StreamingCall[StringValue, StringValue]) -> None:
        """Refuses the call on its first stream, and waits until the replay's REQUEST is built."""
        stream = call._stream
        assert stream is not None and stream.id == 0
        stream.on_data(REFUSAL, False)
        # The replay's REQUEST is built as its stream opens, before the response reader waits
        # again, which is when this wakes.
        await self.transport.changed.wait_until(lambda: len(self.channel.opened_with) == 2)
        self.assertEqual(call._request.priority, RpcPriority(1, False))

    def replay_priority(self) -> RpcPriority | None:
        """The priority the server holds from the replay's stream: its REQUEST's, then each
        PRIORITY_UPDATE's after it."""
        priority: RpcPriority | None = None
        for frames, _ in self.transport.stream_writes[4]:
            for frame_type, payload in frames:
                if frame_type == FrameType.REQUEST:
                    priority = _request_priority(payload)
                elif frame_type == FrameType.PRIORITY_UPDATE:
                    priority = RpcPriority.decode(payload)
        return priority

    async def test_a_held_flush_leaves_a_change_made_during_the_replay_to_it(self) -> None:
        call, lock = await self.start()
        await lock.acquire()
        # The update's writer fetches the first stream and waits for the request stream...
        call.set_priority(Priority(1))
        await self.transport.changed.wait_until(lambda: lock.waited == 1)
        # ...when the call is refused, and replayed with that priority...
        await self.refuse(call)
        # ...and the caller changes it again before either writes.
        call.set_priority(Priority(2))
        lock.release()
        await call._stream_ready()
        flush = call._flush_task
        if flush is not None:
            await flush
        self.assertEqual(self.replay_priority(), RpcPriority(2, False))
        self.assertEqual(self.transport.stream_writes.get(0, [])[1:], [])
        call.cancel()

    async def test_a_held_send_leaves_a_change_made_during_the_replay_to_it(self) -> None:
        call, lock = await self.start(priority=Priority(1))
        await lock.acquire()
        # A send fetches the first stream and waits for the request stream...
        send = asyncio.create_task(call.send(s("a")))
        await self.transport.changed.wait_until(lambda: lock.waited == 1)
        # ...when the call is refused, and replayed with the call's priority...
        await self.refuse(call)
        # ...and the caller changes it before either writes.
        call.set_priority(Priority(2))
        lock.release()
        await send
        await call._stream_ready()
        flush = call._flush_task
        if flush is not None:
            await flush
        self.assertEqual(self.replay_priority(), RpcPriority(2, False))
        # The replay carries the request too.
        [(frames, _)] = self.transport.stream_writes[4]
        self.assertIn(_message("a"), frames)
        self.assertEqual(self.transport.stream_writes.get(0, [])[1:], [])
        call.cancel()

    async def test_a_change_made_while_the_replay_opens_its_stream_reschedules_it(self) -> None:
        call, _ = await self.start(priority=Priority(1))
        self.channel.hold_opens = True
        stream = call._stream
        assert stream is not None
        stream.on_data(REFUSAL, False)
        # The replay's stream is being opened, with the call's priority...
        await self.transport.changed.wait_until(lambda: self.channel.opening == 1)
        # ...when the caller changes it, which finds only the refused stream.
        call.set_priority(Priority(2))
        self.channel.opens_released.set()
        await call._stream_ready()
        self.assertEqual(self.channel.opened_with[1], RpcPriority(1, False))
        # The replay's stream takes the change as the call takes it.
        self.assertIn((4, RpcPriority(2, False)), self.transport.prioritized)
        call.cancel()

    async def test_a_change_made_while_the_first_stream_opens_reschedules_it(self) -> None:
        self.channel.hold_opens = True
        call = _StreamingCall(self.channel, STREAM_BIDI, CallOptions(priority=Priority(1)), None)
        await self.transport.changed.wait_until(lambda: self.channel.opening == 1)
        call.set_priority(Priority(2))
        self.channel.opens_released.set()
        await call._stream_ready()
        self.assertEqual(self.channel.opened_with[0], RpcPriority(1, False))
        self.assertIn((0, RpcPriority(2, False)), self.transport.prioritized)
        call.cancel()
