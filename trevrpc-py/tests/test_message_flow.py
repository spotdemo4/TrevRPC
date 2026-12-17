"""The call-side parts of message streams on their own, against fakes of their connection: the
sender of request message streams (`MessageStreamSender`), the intake of response message streams
(`MessageStreamIntake`), and what the connection (`_CreditConnection`, `QuicTransport`) does for
them. The end-to-end tests are in `test_message_streams`."""

from __future__ import annotations

import asyncio
import socket
import unittest
from collections.abc import Callable
from typing import override
from unittest import mock

from aioquic._buffer import Buffer
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.packet import QuicStreamFrame
from trevrpc import Code, TrevRpcError
from trevrpc._arrival import Arrival
from trevrpc._datagram import DatagramFlow
from trevrpc._frames import FrameType, encode_frame
from trevrpc._message_flow import (
    MESSAGE_STREAM_LIMIT,
    MessageStreamIntake,
    MessageStreamSender,
)
from trevrpc._message_options import MessageOptions, before_group, from_layer
from trevrpc._message_stream import encode_message_stream, message_stream_flow
from trevrpc._quic import QuicTransport, _CreditConnection
from trevrpc._varint import encode_varint
from trevrpc._wire import RpcPriority

from .clock import stepped_clock

FLOW = 3


def message_stream(value: bytes, flow: int = FLOW) -> bytes:
    """A whole message stream carrying a MESSAGE with `value`."""
    return encode_message_stream(flow, encode_frame(FrameType.MESSAGE, value))


class FakeWriter:
    """The connection a sender writes to, which tests tell when a stream's end went out."""

    def __init__(self) -> None:
        self.credit = True
        self.written: list[bytes] = []
        self.unsent: dict[int, tuple[Callable[[int], None], Callable[[int], None]]] = {}
        self.resets: list[int] = []
        self.wakeups: list[Callable[[], None]] = []
        self.cancelled: list[Callable[[], None]] = []
        self.priorities: dict[int, RpcPriority | None] = {}
        """The priority each stream sends by, by its ID."""
        self._next = 2

    def write_message_stream(
        self,
        data: bytes,
        on_sent: Callable[[int], None],
        on_stopped: Callable[[int], None],
        priority: RpcPriority | None = None,
    ) -> int | None:
        if not self.credit:
            return None
        stream_id, self._next = self._next, self._next + 4
        self.written.append(data)
        self.unsent[stream_id] = (on_sent, on_stopped)
        self.priorities[stream_id] = priority
        return stream_id

    def prioritize_message_stream(self, stream_id: int, priority: RpcPriority) -> None:
        self.priorities[stream_id] = priority

    def reset_message_stream(self, stream_id: int) -> bool:
        if stream_id not in self.unsent:
            return False
        del self.unsent[stream_id]
        self.resets.append(stream_id)
        return True

    def wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        self.wakeups.append(wake)

    def cancel_wake_on_stream_credit(self, wake: Callable[[], None]) -> None:
        self.cancelled.append(wake)

    def sent(self, stream_id: int) -> None:
        """The stream's end went out."""
        self.unsent.pop(stream_id)[0](stream_id)

    def stopped(self, stream_id: int) -> None:
        """The peer stopped the stream before its end went out."""
        self.unsent.pop(stream_id)[1](stream_id)


class SenderTest(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        self.writer = FakeWriter()
        self.sender = MessageStreamSender(self.writer)
        self.sender.enable()

    def test_a_message_goes_on_a_stream_of_its_own(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"hello")
        self.assertTrue(self.sender.try_send(FLOW, frame))
        self.assertEqual(self.writer.written, [encode_message_stream(FLOW, frame)])

    def test_the_sender_is_disabled_until_the_answer_enables_it(self) -> None:
        sender = MessageStreamSender(self.writer)
        self.assertFalse(sender.enabled)
        sender.enable()
        self.assertTrue(sender.enabled)

    def test_a_call_has_at_most_sixteen_streams_open(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(MESSAGE_STREAM_LIMIT):
            self.assertTrue(self.sender.try_send(FLOW, frame))
        self.assertFalse(self.sender.try_send(FLOW, frame))
        self.assertEqual(len(self.writer.written), MESSAGE_STREAM_LIMIT)
        # A stream whose end went out is no longer open.
        self.writer.sent(2)
        self.assertTrue(self.sender.try_send(FLOW, frame))

    def test_a_stream_the_connection_cannot_open_waits_for_credit(self) -> None:
        self.writer.credit = False
        self.assertFalse(self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x")))
        self.assertEqual(self.writer.written, [])

    async def test_a_wait_ends_when_a_stream_finishes(self) -> None:
        for _ in range(MESSAGE_STREAM_LIMIT):
            self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        waiting = asyncio.create_task(self.sender.wait(), eager_start=True)
        self.assertFalse(waiting.done())
        self.writer.sent(2)
        await asyncio.wait_for(waiting, 5)

    async def test_a_wait_ends_when_the_connection_grants_credit(self) -> None:
        self.writer.credit = False
        waiting = asyncio.create_task(self.sender.wait(), eager_start=True)
        self.assertFalse(waiting.done())
        # The connection calls what the wait registered.
        for wake in self.writer.wakeups:
            wake()
        await asyncio.wait_for(waiting, 5)

    async def test_a_wait_does_not_leave_its_wakeup_with_the_connection(self) -> None:
        for _ in range(MESSAGE_STREAM_LIMIT):
            self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        waiting = asyncio.create_task(self.sender.wait(), eager_start=True)
        self.assertEqual(self.writer.cancelled, [])
        # It ends because a stream went out, not because credit came.
        self.writer.sent(2)
        await asyncio.wait_for(waiting, 5)
        self.assertEqual(self.writer.cancelled, self.writer.wakeups)
        self.assertEqual(len(self.writer.cancelled), 1)

    async def test_a_wait_ended_by_the_calls_end_does_not_leave_its_wakeup_either(self) -> None:
        waiting = asyncio.create_task(self.sender.wait(), eager_start=True)
        self.sender.abandon()
        await asyncio.wait_for(waiting, 5)
        self.assertEqual(len(self.writer.cancelled), 1)

    def test_a_stopped_stream_is_dropped_and_not_counted(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(2):
            self.sender.try_send(FLOW, frame)
        self.writer.stopped(2)
        self.writer.sent(6)
        self.assertEqual(self.sender.finished, 1)
        self.assertEqual(self.sender.end(), encode_frame(FrameType.STREAM_COUNT, encode_varint(1)))

    def test_a_stopped_stream_leaves_no_trace_in_the_count(self) -> None:
        self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        self.writer.stopped(2)
        self.assertEqual(self.sender.end(), b"")
        # It is not reset again, nor reported once more.
        self.sender.abandon()
        self.assertEqual(self.writer.resets, [])

    async def test_stopped_streams_free_their_places(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(MESSAGE_STREAM_LIMIT):
            self.sender.try_send(FLOW, frame)
        self.assertFalse(self.sender.try_send(FLOW, frame))
        waiting = asyncio.create_task(self.sender.wait(), eager_start=True)
        self.assertFalse(waiting.done())
        self.writer.stopped(2)
        await asyncio.wait_for(waiting, 5)
        self.assertTrue(self.sender.try_send(FLOW, frame))
        for stream_id in range(6, 6 + 4 * (MESSAGE_STREAM_LIMIT - 1), 4):
            self.writer.stopped(stream_id)
        for _ in range(MESSAGE_STREAM_LIMIT - 1):
            self.assertTrue(self.sender.try_send(FLOW, frame))

    def test_supersede_resets_the_streams_that_have_not_gone_out(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(3):
            self.sender.try_send(FLOW, frame)
        self.writer.sent(2)
        self.sender.supersede()
        # Only the two streams whose end had not gone out.
        self.assertEqual(self.writer.resets, [6, 10])
        # The sender goes on: later messages are not affected.
        self.assertTrue(self.sender.try_send(FLOW, frame))
        self.assertEqual(self.writer.resets, [6, 10])

    def test_a_stream_whose_end_goes_out_during_supersede_is_counted(self) -> None:
        self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        # The connection finds the end went out since its last look, and says so instead.

        def went_out(stream_id: int) -> bool:
            self.writer.sent(stream_id)
            return False

        with mock.patch.object(self.writer, "reset_message_stream", went_out):
            self.sender.supersede()
        count = self.sender.end()
        self.assertEqual(count, encode_frame(FrameType.STREAM_COUNT, encode_varint(1)))

    def test_supersede_does_nothing_without_message_streams(self) -> None:
        sender = MessageStreamSender(self.writer)
        message = sender.register()
        sender.supersede()
        self.assertFalse(message.dropped)
        self.assertEqual(self.writer.resets, [])

    def tagged(self, *options: MessageOptions) -> list[int]:
        """Opens a stream for each of `options`, and returns their IDs."""
        frame = encode_frame(FrameType.MESSAGE, b"x")
        before = len(self.writer.written)
        for tag in options:
            self.assertTrue(self.sender.try_send(FLOW, frame, tag))
        return [2 + 4 * i for i in range(before, before + len(options))]

    def test_superseding_before_a_group_spares_that_group_and_later_ones(self) -> None:
        old, new, newer = self.tagged(MessageOptions(1), MessageOptions(2), MessageOptions(3))
        self.sender.supersede([before_group(2)])
        self.assertEqual(self.writer.resets, [old])
        self.assertEqual(self.sender.end(), encode_frame(FrameType.STREAM_COUNT, encode_varint(2)))
        self.assertNotIn(old, self.writer.unsent)
        self.assertIn(new, self.writer.unsent)
        self.assertIn(newer, self.writer.unsent)

    def test_superseding_from_a_layer_spares_the_lower_layers_of_every_group(self) -> None:
        ids = self.tagged(
            MessageOptions(1, 0), MessageOptions(1, 1), MessageOptions(2, 0), MessageOptions(2, 2)
        )
        self.sender.supersede([from_layer(1)])
        self.assertEqual(self.writer.resets, [ids[1], ids[3]])

    def test_from_layer_zero_selects_every_message(self) -> None:
        ids = self.tagged(MessageOptions(1, 0), MessageOptions(2, 3), MessageOptions())
        self.sender.supersede([from_layer(0)])
        self.assertEqual(self.writer.resets, ids)

    def test_several_filters_select_the_union(self) -> None:
        ids = self.tagged(
            MessageOptions(1, 0),  # before group 2
            MessageOptions(2, 1),  # from layer 1
            MessageOptions(2, 0),  # neither
            MessageOptions(3, 0),  # neither
        )
        self.sender.supersede([before_group(2), from_layer(1)])
        self.assertEqual(self.writer.resets, ids[:2])

    def test_no_filter_selects_every_message_whatever_its_tag(self) -> None:
        ids = self.tagged(MessageOptions(9, 9), MessageOptions())
        self.sender.supersede()
        self.assertEqual(self.writer.resets, ids)

    def test_a_pending_message_is_dropped_only_when_a_filter_selects_it(self) -> None:
        old = self.sender.register(MessageOptions(1, 0))
        new = self.sender.register(MessageOptions(2, 0))
        shed = self.sender.register(MessageOptions(2, 1))
        self.sender.supersede([before_group(2), from_layer(1)])
        self.assertEqual((old.dropped, new.dropped, shed.dropped), (True, False, True))
        # A message that is released is not marked by a later supersede.
        self.sender.release(new)
        self.sender.supersede()
        self.assertFalse(new.dropped)

    def test_a_pending_message_registered_after_a_supersede_is_not_dropped(self) -> None:
        self.sender.supersede()
        self.assertFalse(self.sender.register().dropped)

    def test_a_message_of_an_older_group_taken_after_before_group_is_dropped(self) -> None:
        self.sender.supersede([before_group(3)])
        frame = encode_frame(FrameType.MESSAGE, b"x")
        # Reported as sent, but no stream is opened and nothing counts.
        for tag in (MessageOptions(2), MessageOptions(2, 1), MessageOptions()):
            self.assertTrue(self.sender.try_send(FLOW, frame, tag))
        self.assertEqual(self.writer.written, [])
        self.assertEqual(self.sender.end(), b"")

    def test_groups_at_or_above_the_floor_go_out(self) -> None:
        self.sender.supersede([before_group(3)])
        self.tagged(MessageOptions(3), MessageOptions(4, 2), MessageOptions(2**64 - 1))
        self.assertEqual(len(self.writer.written), 3)
        self.assertEqual(self.sender.end(), encode_frame(FrameType.STREAM_COUNT, encode_varint(3)))

    def test_a_lower_before_group_does_not_lower_the_floor(self) -> None:
        self.sender.supersede([before_group(3)])
        self.sender.supersede([before_group(1)])
        self.sender.supersede([before_group(2), from_layer(5)])
        frame = encode_frame(FrameType.MESSAGE, b"x")
        self.assertTrue(self.sender.try_send(FLOW, frame, MessageOptions(2)))
        self.assertEqual(self.writer.written, [])

    def test_the_other_supersedes_set_no_floor(self) -> None:
        self.sender.supersede()
        self.sender.supersede([from_layer(1)])
        self.sender.supersede([before_group(0)])
        self.tagged(MessageOptions(), MessageOptions(0, 3), MessageOptions(1))
        self.assertEqual(len(self.writer.written), 3)

    def test_the_floor_is_not_set_where_the_sender_is_disabled(self) -> None:
        sender = MessageStreamSender(self.writer)
        sender.supersede([before_group(9)])
        sender.enable()
        self.assertTrue(sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x")))
        self.assertEqual(len(self.writer.written), 1)

    def test_a_message_waiting_for_a_stream_is_dropped_when_the_floor_rises_past_it(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(MESSAGE_STREAM_LIMIT):
            self.assertTrue(self.sender.try_send(FLOW, frame, MessageOptions(2)))
        waiting = MessageOptions(1)
        self.assertFalse(self.sender.try_send(FLOW, frame, waiting))
        # The supersede resets nothing of group 2 and frees no slot: the message is dropped by
        # the floor alone, where it would otherwise go on waiting.
        self.sender.supersede([before_group(2)])
        self.assertEqual(self.writer.resets, [])
        self.assertTrue(self.sender.try_send(FLOW, frame, waiting))
        self.assertEqual(len(self.writer.written), MESSAGE_STREAM_LIMIT)

    def test_a_message_waiting_for_credit_is_dropped_when_the_floor_rises_past_it(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        self.writer.credit = False
        self.assertFalse(self.sender.try_send(FLOW, frame, MessageOptions(1)))
        self.sender.supersede([before_group(2)])
        # Credit has still not come, yet the message is gone.
        self.assertTrue(self.sender.try_send(FLOW, frame, MessageOptions(1)))
        self.assertEqual(self.writer.written, [])
        self.assertFalse(self.sender.try_send(FLOW, frame, MessageOptions(2)))

    def test_a_pending_message_below_the_floor_is_dropped_as_before(self) -> None:
        old = self.sender.register(MessageOptions(1))
        self.sender.supersede([before_group(2)])
        self.assertTrue(old.dropped)

    def test_stream_count_counts_the_streams_that_were_not_abandoned(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        for _ in range(4):
            self.sender.try_send(FLOW, frame)
        self.writer.sent(2)
        self.sender.supersede()
        self.sender.try_send(FLOW, frame)
        # One stream finished before the supersede, and one is open after it.
        self.writer.sent(self.writer._next - 4)
        self.assertEqual(self.sender.end(), encode_frame(FrameType.STREAM_COUNT, encode_varint(2)))

    def test_open_streams_count_once_the_direction_ends_and_are_never_reset_then(self) -> None:
        self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        self.assertEqual(self.sender.end(), encode_frame(FrameType.STREAM_COUNT, encode_varint(1)))
        self.assertFalse(self.sender.enabled)
        self.sender.supersede()
        self.assertEqual(self.writer.resets, [])
        # Their ends going out afterwards changes nothing.
        self.writer.sent(2)
        self.assertEqual(self.sender.finished, 1)

    def test_no_stream_count_without_streams(self) -> None:
        self.assertEqual(self.sender.end(), b"")

    def test_an_abandoned_sender_resets_what_is_open(self) -> None:
        self.sender.try_send(FLOW, encode_frame(FrameType.MESSAGE, b"x"))
        self.sender.abandon()
        self.assertEqual(self.writer.resets, [2])
        self.assertFalse(self.sender.enabled)

    def test_streams_take_the_calls_priority_or_their_messages_urgency(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        sender = MessageStreamSender(self.writer, RpcPriority(5, False))
        sender.enable()
        sender.try_send(FLOW, frame)
        sender.try_send(FLOW, frame, MessageOptions(urgency=1))
        # Without a call priority there is none to give, unless the message has an urgency of its
        # own, which it takes as an incremental call's.
        self.sender.try_send(FLOW, frame)
        self.sender.try_send(FLOW, frame, MessageOptions(urgency=1))
        self.assertEqual(
            list(self.writer.priorities.values()),
            [RpcPriority(5, False), RpcPriority(1, False), None, RpcPriority(1, True)],
        )

    def test_a_priority_change_moves_the_open_streams_without_an_urgency_of_their_own(
        self,
    ) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        self.sender.try_send(FLOW, frame)
        self.sender.try_send(FLOW, frame, MessageOptions(urgency=1))
        self.sender.try_send(FLOW, frame)
        self.writer.sent(10)
        self.sender.prioritize(RpcPriority(6, False))
        self.sender.try_send(FLOW, frame)
        self.assertEqual(
            self.writer.priorities,
            {
                2: RpcPriority(6, False),
                6: RpcPriority(1, True),
                # Its end went out: it is out of the sender's reach.
                10: None,
                14: RpcPriority(6, False),
            },
        )


class FakeControl:
    """The connection an intake stops and releases streams on."""

    def __init__(self) -> None:
        self.stopped: list[int] = []
        self.released: list[int] = []
        self.consumed: list[int] = []
        self.now = 0.0
        """What `arrival_time` returns: when the read being handled returned."""

    def arrival_time(self) -> float:
        return self.now

    def stop_uni_stream(self, stream_id: int) -> None:
        self.stopped.append(stream_id)

    def release_uni_stream(self, stream_id: int) -> None:
        self.released.append(stream_id)

    def consume_uni_stream(self, stream_id: int) -> None:
        self.consumed.append(stream_id)


class IntakeTest(unittest.IsolatedAsyncioTestCase):
    @override
    def setUp(self) -> None:
        self.control = FakeControl()
        self.delivered: list[tuple[int, bytes]] = []
        self.failures: list[TrevRpcError] = []
        self.room = True
        self.intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=lambda frame_type, payload, arrival: self.delivered.append(
                (frame_type, payload)
            ),
            has_room=lambda: self.room,
            fail=self.failures.append,
        )
        self.intake.open()

    def values(self) -> list[bytes]:
        return [payload for _, payload in self.delivered]

    def test_a_stream_is_delivered_once_it_ends(self) -> None:
        data = message_stream(b"hello")
        self.intake.on_data(3, data[:4], False)
        self.assertEqual(self.delivered, [])
        self.intake.on_data(3, data[4:], True)
        self.assertEqual(self.delivered, [(FrameType.MESSAGE, b"hello")])
        self.assertEqual(self.intake.counted, 1)
        # The connection lets the peer open another stream once the call has the message.
        self.assertEqual(self.control.released, [3])

    def test_the_window_of_a_stream_being_read_follows_what_was_read(self) -> None:
        data = message_stream(b"hello")
        self.intake.on_data(3, data[:4], False)
        self.intake.on_data(3, data[4:6], False)
        self.assertEqual(self.control.consumed, [3, 3])
        # A stream that ended needs no more credit.
        self.intake.on_data(3, data[6:], True)
        self.assertEqual(self.control.consumed, [3, 3])

    def test_a_stream_that_waits_for_a_place_keeps_its_window(self) -> None:
        self.room = False
        for i in range(MESSAGE_STREAM_LIMIT):
            self.intake.on_data(3 + 4 * i, message_stream(b"x"), True)
        self.intake.on_data(99, message_stream(b"late")[:3], False)
        self.assertEqual(self.control.consumed, [])
        self.room = True
        self.intake.drain()
        # Read now, it gets its window back, as far as it arrived.
        self.assertEqual(self.control.consumed, [99])

    def test_a_timed_intake_hands_over_the_arrival_of_each_message_frame(self) -> None:
        arrivals: list[Arrival | None] = []
        intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=lambda frame_type, payload, arrival: arrivals.append(arrival),
            has_room=lambda: self.room,
            fail=self.failures.append,
            timed=True,
        )
        intake.open()
        frame = encode_frame(FrameType.MESSAGE, b"hello")
        data = message_stream(b"hello")
        prefix = len(data) - len(frame)
        # The prefix and a part of the frame come first, the rest of it later.
        self.control.now = 1.0
        intake.on_data(3, data[: prefix + 3], False)
        self.control.now = 2.0
        intake.on_data(3, data[prefix + 3 :], True)
        self.assertEqual(arrivals, [(1.0, 2.0, len(frame), len(frame) - 3)])

    def test_a_parked_stream_keeps_when_its_bytes_arrived(self) -> None:
        arrivals: list[Arrival | None] = []
        intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=lambda frame_type, payload, arrival: arrivals.append(arrival),
            has_room=lambda: self.room,
            fail=self.failures.append,
            timed=True,
        )
        intake.open()
        self.room = False
        for i in range(MESSAGE_STREAM_LIMIT):
            intake.on_data(3 + 4 * i, message_stream(b"x"), True)
        frame = encode_frame(FrameType.MESSAGE, b"late")
        data = message_stream(b"late")
        self.control.now = 5.0
        intake.on_data(99, data[:-2], False)
        self.control.now = 6.0
        intake.on_data(99, data[-2:], True)
        # The place comes much later, which changes nothing about when the bytes arrived.
        self.control.now = 100.0
        self.room = True
        intake.drain()
        self.assertEqual(arrivals[-1], (5.0, 6.0, len(frame), 2))

    def test_an_intake_that_is_not_timed_records_nothing(self) -> None:
        arrivals: list[Arrival | None] = []
        intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=lambda frame_type, payload, arrival: arrivals.append(arrival),
            has_room=lambda: True,
            fail=self.failures.append,
        )
        intake.open()
        with mock.patch.object(self.control, "arrival_time", side_effect=AssertionError):
            intake.on_data(3, message_stream(b"hello"), True)
        self.assertEqual(arrivals, [None])

    def test_a_slow_stream_does_not_hold_up_another(self) -> None:
        slow, quick = message_stream(b"slow"), message_stream(b"quick")
        self.intake.on_data(3, slow[:3], False)
        self.intake.on_data(7, quick, True)
        self.assertEqual(self.values(), [b"quick"])
        self.intake.on_data(3, slow[3:], True)
        self.assertEqual(self.values(), [b"quick", b"slow"])

    def test_messages_wait_for_the_responses_headers(self) -> None:
        intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=lambda frame_type, payload, arrival: self.delivered.append(
                (frame_type, payload)
            ),
            has_room=lambda: True,
            fail=self.failures.append,
        )
        intake.on_data(3, message_stream(b"early"), True)
        self.assertEqual(self.delivered, [])
        self.assertEqual(intake.counted, 0)
        intake.open()
        self.assertEqual(self.values(), [b"early"])

    def test_a_call_without_room_stops_taking_messages_and_resumes(self) -> None:
        self.room = False
        self.intake.on_data(3, message_stream(b"a"), True)
        self.intake.on_data(7, message_stream(b"b"), True)
        self.assertEqual(self.delivered, [])
        # Nothing is released, so the connection keeps the peer from opening more streams.
        self.assertEqual(self.control.released, [])
        self.room = True
        self.intake.drain()
        self.assertEqual(self.values(), [b"a", b"b"])
        self.assertEqual(self.control.released, [3, 7])

    def test_at_most_sixteen_streams_are_read_at_a_time(self) -> None:
        self.room = False
        ids = [3 + 4 * i for i in range(MESSAGE_STREAM_LIMIT + 4)]
        for stream_id in ids:
            self.intake.on_data(stream_id, message_stream(str(stream_id).encode()), True)
        # Sixteen completed and wait; the rest arrived but were not read.
        self.assertEqual(len(self.intake._ready), MESSAGE_STREAM_LIMIT)
        self.assertEqual(list(self.intake._parked), ids[MESSAGE_STREAM_LIMIT:])
        self.assertEqual(self.control.stopped, [])
        # Taking messages reads the parked streams, in the order they arrived.
        self.room = True
        self.intake.drain()
        self.assertEqual(self.values(), [str(stream_id).encode() for stream_id in ids])
        self.assertEqual(self.intake.counted, len(ids))

    def test_a_parked_stream_keeps_what_arrived_of_it(self) -> None:
        self.room = False
        for i in range(MESSAGE_STREAM_LIMIT):
            self.intake.on_data(3 + 4 * i, message_stream(b"x"), True)
        late = message_stream(b"late")
        self.intake.on_data(99, late[:3], False)
        self.intake.on_data(99, late[3:], True)
        self.room = True
        self.intake.drain()
        self.assertEqual(self.values()[-1], b"late")

    def test_a_malformed_stream_fails_the_call_with_internal(self) -> None:
        frame = encode_frame(FrameType.MESSAGE, b"x")
        self.intake.on_data(3, encode_message_stream(FLOW, frame + frame), True)
        self.assertEqual([e.code for e in self.failures], [Code.INTERNAL])
        # It is stopped, if it did not end, and released.
        self.assertEqual(self.control.stopped, [3])

    def test_a_stream_without_a_message_fails_the_call(self) -> None:
        self.intake.on_data(3, encode_varint(0) + encode_varint(FLOW), True)
        self.assertEqual([e.code for e in self.failures], [Code.INTERNAL])

    def test_a_frame_over_the_limit_fails_before_its_payload_arrives(self) -> None:
        header = encode_varint(0) + encode_varint(FLOW) + encode_varint(0) + encode_varint(1025)
        self.intake.on_data(3, header + b"x" * 10, False)
        self.assertEqual([e.code for e in self.failures], [Code.RESOURCE_EXHAUSTED])
        self.assertEqual(self.control.stopped, [3])

    def test_a_message_the_call_rejects_fails_it(self) -> None:
        def reject(frame_type: int, payload: bytes, arrival: Arrival | None) -> None:
            raise TrevRpcError(Code.INTERNAL, "bad message")

        intake = MessageStreamIntake(
            self.control,
            max_frame_size=1024,
            deliver=reject,
            has_room=lambda: True,
            fail=self.failures.append,
        )
        intake.open()
        intake.on_data(3, message_stream(b"x"), True)
        self.assertEqual(
            [(e.code, e.message) for e in self.failures], [(Code.INTERNAL, "bad message")]
        )

    def test_a_reset_stream_is_dropped_silently(self) -> None:
        data = message_stream(b"hello")
        self.intake.on_data(3, data[:5], False)
        self.intake.on_reset(3)
        self.assertEqual((self.delivered, self.failures), ([], []))
        self.assertEqual(self.control.released, [3])
        # Its place is free, and the call goes on.
        self.intake.on_data(7, message_stream(b"next"), True)
        self.assertEqual(self.values(), [b"next"])

    def test_a_reset_of_an_unknown_stream_is_ignored(self) -> None:
        self.intake.on_reset(3)
        self.assertEqual(self.control.released, [])

    async def test_the_wait_for_announced_streams_has_no_time_limit_and_ends_on_the_count(
        self,
    ) -> None:
        clock = stepped_clock(self)
        waiting = asyncio.create_task(self.intake.await_streams(2), eager_start=True)
        self.intake.on_data(3, message_stream(b"a"), True)
        # An hour passes: a wait with any time limit, such as the datagram count's 10 ms, is over.
        await clock.advance(3600)
        self.assertFalse(waiting.done())
        self.intake.on_data(7, message_stream(b"b"), True)
        await asyncio.wait_for(waiting, 5)

    async def test_a_wait_for_streams_that_already_arrived_ends_at_once(self) -> None:
        self.intake.on_data(3, message_stream(b"a"), True)
        await asyncio.wait_for(self.intake.await_streams(1), 5)
        await asyncio.wait_for(self.intake.await_streams(0), 5)

    async def test_the_wait_counts_streams_when_they_are_delivered(self) -> None:
        # A stream whose message waits for room is not counted: the responses may not end
        # before the call has its message.
        self.room = False
        waiting = asyncio.create_task(self.intake.await_streams(1), eager_start=True)
        self.intake.on_data(3, message_stream(b"a"), True)
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        self.room = True
        self.intake.drain()
        await asyncio.wait_for(waiting, 5)

    async def test_the_connection_ending_fails_the_wait_with_its_error(self) -> None:
        error = TrevRpcError(Code.UNAVAILABLE, "gone")
        waiting = asyncio.create_task(self.intake.await_streams(2), eager_start=True)
        self.intake.on_data(3, message_stream(b"a"), True)
        self.intake.end(error)
        with self.assertRaises(TrevRpcError) as raised:
            await asyncio.wait_for(waiting, 5)
        self.assertIs(raised.exception, error)

    async def test_a_wait_that_starts_after_the_connection_ended_fails_at_once(self) -> None:
        error = TrevRpcError(Code.UNAVAILABLE, "gone")
        self.intake.end(error)
        with self.assertRaises(TrevRpcError) as raised:
            await asyncio.wait_for(self.intake.await_streams(1), 5)
        self.assertIs(raised.exception, error)
        # Streams that were all counted have nothing missing, whatever happened to the connection.
        await self.intake.await_streams(0)

    async def test_the_direction_ending_without_an_error_returns_from_the_wait(self) -> None:
        self.intake.end()
        await asyncio.wait_for(self.intake.await_streams(1), 5)

    async def test_ending_the_direction_ends_the_wait(self) -> None:
        waiting = asyncio.create_task(self.intake.await_streams(5), eager_start=True)
        self.intake.end()
        await asyncio.wait_for(waiting, 5)

    def test_ending_the_direction_stops_the_streams_still_being_read(self) -> None:
        self.room = False
        self.intake.on_data(3, message_stream(b"complete"), True)
        self.intake.on_data(7, message_stream(b"partial")[:4], False)
        for i in range(MESSAGE_STREAM_LIMIT):
            self.intake.on_data(11 + 4 * i, message_stream(b"x"), False)
        self.intake.end()
        self.assertFalse(self.intake.accepts())
        # The partial and the parked ones are stopped, the complete one is only released.
        stopped = set(self.control.stopped)
        self.assertIn(7, stopped)
        self.assertIn(11 + 4 * (MESSAGE_STREAM_LIMIT - 1), stopped)
        self.assertNotIn(3, stopped)
        self.assertIn(3, self.control.released)
        # Nothing is delivered afterwards.
        self.room = True
        self.intake.drain()
        self.assertEqual(self.delivered, [])

    def test_message_stream_flow(self) -> None:
        self.assertEqual(message_stream_flow(b"\x00\x05rest"), 5)
        self.assertIsNone(message_stream_flow(b""))
        self.assertIsNone(message_stream_flow(b"\x00"))
        self.assertIsNone(message_stream_flow(b"\x00\x40"))
        # Another type, grease included, and flow 0.
        for head in (b"\x07\x05", encode_varint(0x1F * 2 + 0x21) + b"\x05", b"\x00\x00"):
            self.assertEqual(type(message_stream_flow(head)).__name__, "IgnoredStream")


class CreditConnectionTest(unittest.TestCase):
    """What `_CreditConnection` does for message streams."""

    @override
    def setUp(self) -> None:
        self.quic = _CreditConnection(
            configuration=QuicConfiguration(is_client=True, max_stream_data=1000),
            stream_window=1000,
        )

    def end_stream(self, stream_id: int) -> None:
        """Delivers a whole one-byte stream of the server's."""
        stream = self.quic._get_or_create_stream(0, stream_id)
        stream.receiver.handle_frame(QuicStreamFrame(data=b"x", offset=0, fin=True))

    def test_a_pinned_stream_that_ended_keeps_its_credit_until_unpinned(self) -> None:
        limit = self.quic._local_max_streams_uni
        initial = limit.value
        self.end_stream(3)
        self.quic.pin(3)
        self.quic._ready_streams()
        self.assertIn(3, self.quic._streams)
        self.assertEqual(limit.value, initial)
        self.quic.unpin(3)
        self.quic._ready_streams()
        self.assertNotIn(3, self.quic._streams)
        self.assertEqual(limit.value, initial + 1)

    def test_an_unpinned_stream_that_ended_returns_its_credit_at_once(self) -> None:
        limit = self.quic._local_max_streams_uni
        initial = limit.value
        self.end_stream(3)
        self.quic._ready_streams()
        self.assertEqual(limit.value, initial + 1)

    def test_the_server_grants_a_window_for_a_whole_frame(self) -> None:
        stream = self.quic._get_or_create_stream(0, 3)
        self.assertEqual(stream.max_stream_data_local, 1000)

    def test_credit_for_streams_to_open_follows_the_servers_limit(self) -> None:
        raised: list[None] = []
        self.quic.on_uni_credit = lambda: raised.append(None)
        self.assertFalse(self.quic.has_uni_credit())

        def grant(limit: int) -> None:
            buffer = Buffer(capacity=8)
            buffer.push_uint_var(limit)
            buffer.seek(0)
            self.quic._handle_max_streams_uni_frame(mock.Mock(), 0x13, buffer)

        grant(2)
        self.assertEqual(len(raised), 1)
        self.assertTrue(self.quic.has_uni_credit())
        # aioquic counts a stream as opened when data is written to it.
        for _ in range(2):
            stream_id = self.quic.get_next_available_stream_id(is_unidirectional=True)
            self.quic.send_stream_data(stream_id, b"x", end_stream=True)
        self.assertFalse(self.quic.has_uni_credit())
        # A limit that is not higher is not a grant.
        grant(2)
        self.assertEqual(len(raised), 1)
        grant(3)
        self.assertEqual(len(raised), 2)
        self.assertTrue(self.quic.has_uni_credit())


class UniStreamRoutingTest(unittest.IsolatedAsyncioTestCase):
    """How `QuicTransport` hands the server's unidirectional streams to calls: by flow ID, with
    unknown ones stopped and the credit of the streams a call has not taken held back."""

    @override
    async def asyncSetUp(self) -> None:
        peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        peer.bind(("127.0.0.1", 0))
        self.addCleanup(peer.close)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.connect(peer.getsockname())
        self.transport = QuicTransport(
            QuicConfiguration(is_client=True, max_stream_data=1000),
            sock,
            peer.getsockname(),
            max_frame_size=1000 - 16,
        )
        self.addCleanup(self.transport._close_socket)
        self.quic = self.transport._quic
        self.delivered: list[bytes] = []
        self.room = True
        self.failures: list[TrevRpcError] = []
        flow = DatagramFlow(
            self.transport,
            send=False,
            receive=True,
            decode=lambda frame_type, payload: payload,
            deliver=lambda payloads, arrivals: None,
        )
        flow.streams = MessageStreamIntake(
            self.transport,
            max_frame_size=1000 - 16,
            deliver=lambda frame_type, payload, arrival: self.delivered.append(payload),
            has_room=lambda: self.room,
            fail=self.failures.append,
        )
        flow_id = self.transport.open_flow(flow)
        assert flow_id is not None
        self.flow = flow.id = flow_id
        flow.streams.open()
        self.offsets: dict[int, int] = {}

    def arrive(self, stream_id: int, data: bytes, end: bool = True) -> None:
        """What aioquic does for data of the server's stream: the receiver takes it, and the
        transport hears of it."""
        stream = self.quic._streams.get(stream_id) or self.quic._get_or_create_stream(0, stream_id)
        offset = self.offsets.get(stream_id, 0)
        self.offsets[stream_id] = offset + len(data)
        stream.receiver.handle_frame(QuicStreamFrame(data=data, offset=offset, fin=end))
        self.transport._on_uni_data(stream_id, data, end)

    def test_a_stream_is_given_to_the_call_of_its_flow(self) -> None:
        self.arrive(3, message_stream(b"hello", self.flow))
        self.assertEqual(self.delivered, [b"hello"])

    def test_a_stream_whose_start_arrives_in_pieces_does_not_hold_up_another(self) -> None:
        slow = message_stream(b"slow", self.flow)
        # The type, then the flow ID, which the stream has not reached.
        self.arrive(3, slow[:1], False)
        self.arrive(7, message_stream(b"quick", self.flow))
        self.assertEqual(self.delivered, [b"quick"])
        self.arrive(3, slow[1:], True)
        self.assertEqual(self.delivered, [b"quick", b"slow"])

    def test_streams_that_belong_to_no_call_are_stopped(self) -> None:
        unknown = [
            ("an unknown type", encode_varint(7) + encode_varint(self.flow)),
            ("grease", encode_varint(0x1F * 2 + 0x21) + encode_varint(self.flow)),
            ("flow 0", encode_varint(0) + encode_varint(0)),
            ("an unknown flow", encode_varint(0) + encode_varint(self.flow + 5)),
        ]
        for index, (name, head) in enumerate(unknown):
            stream_id = 3 + 4 * index
            with self.subTest(name):
                self.arrive(stream_id, head + b"rest", False)
                stream = self.quic._streams[stream_id]
                self.assertTrue(stream.receiver.stop_pending)
                self.assertEqual(stream.receiver._stop_error_code, 1)
                self.assertNotIn(stream_id, self.quic._pinned)
                # What still arrives is ignored.
                self.arrive(stream_id, b"more", False)
        self.assertEqual((self.delivered, self.failures), ([], []))

    def test_a_stream_ending_before_its_flow_id_is_ignored_without_a_stop(self) -> None:
        self.arrive(3, b"\x00\x40", True)
        self.assertFalse(self.quic._streams[3].receiver.stop_pending)
        self.assertNotIn(3, self.quic._pinned)
        self.assertEqual(self.transport._uni, {})

    def test_a_stream_for_a_call_that_ended_is_stopped(self) -> None:
        self.transport.close_flow(self.flow)
        self.arrive(3, message_stream(b"late", self.flow), False)
        self.assertTrue(self.quic._streams[3].receiver.stop_pending)
        self.assertEqual(self.delivered, [])

    def test_the_stream_of_an_intake_that_ended_is_stopped(self) -> None:
        flow = self.transport._flows[self.flow]
        assert flow.streams is not None
        flow.streams.end()
        self.arrive(3, message_stream(b"late", self.flow), False)
        self.assertTrue(self.quic._streams[3].receiver.stop_pending)

    def test_the_call_stops_a_stream_it_is_reading_and_its_data_is_ignored(self) -> None:
        data = message_stream(b"never ends", self.flow)
        self.arrive(3, data[:6], False)
        flow = self.transport._flows[self.flow]
        assert flow.streams is not None
        flow.streams.end()
        self.assertTrue(self.quic._streams[3].receiver.stop_pending)
        self.arrive(3, data[6:], True)
        self.assertEqual(self.delivered, [])
        self.assertNotIn(3, self.transport._stopped_uni)

    def test_a_reset_stream_is_dropped_and_its_credit_released(self) -> None:
        data = message_stream(b"hello", self.flow)
        self.arrive(3, data[:5], False)
        self.assertIn(3, self.quic._pinned)
        self.transport._on_uni_reset(3)
        self.assertNotIn(3, self.quic._pinned)
        self.assertEqual((self.delivered, self.failures), ([], []))

    def test_the_credit_of_streams_the_call_has_not_taken_is_held_back(self) -> None:
        limit = self.quic._local_max_streams_uni
        initial = limit.value
        self.room = False
        count = 40
        for i in range(count):
            self.arrive(3 + 4 * i, message_stream(b"x", self.flow))
        # Sixteen are complete and waiting, the others arrived and wait to be read: the server
        # has no credit for more streams in their place.
        self.quic._ready_streams()
        self.assertEqual(limit.value, initial)
        self.assertEqual(len(self.quic._pinned), count)
        self.assertEqual(self.delivered, [])
        self.room = True
        flow = self.transport._flows[self.flow]
        assert flow.streams is not None
        flow.streams.drain()
        self.assertEqual(len(self.delivered), count)
        self.quic._ready_streams()
        self.assertEqual(limit.value, initial + count)
        self.assertEqual(self.quic._pinned, set())

    async def test_the_connection_ending_fails_the_calls_waiting_for_streams(self) -> None:
        flow = self.transport._flows[self.flow]
        assert flow.streams is not None
        error = TrevRpcError(Code.UNAVAILABLE, "connection closed")
        waiting = asyncio.create_task(flow.streams.await_streams(1), eager_start=True)
        self.assertFalse(waiting.done())
        self.transport._terminated(error)
        with self.assertRaises(TrevRpcError) as raised:
            await asyncio.wait_for(waiting, 5)
        self.assertIs(raised.exception, error)
        # A call that starts waiting afterwards fails too, and later streams are not taken.
        with self.assertRaises(TrevRpcError):
            await asyncio.wait_for(flow.streams.await_streams(1), 5)
        self.assertFalse(flow.streams.accepts())

    def test_a_stream_the_server_never_finishes_holds_only_its_own_credit(self) -> None:
        limit = self.quic._local_max_streams_uni
        initial = limit.value
        self.arrive(3, message_stream(b"x", self.flow)[:4], False)
        self.arrive(7, message_stream(b"y", self.flow))
        self.quic._ready_streams()
        self.assertEqual(limit.value, initial + 1)


class UniStreamWriteTest(unittest.IsolatedAsyncioTestCase):
    """How `QuicTransport` opens the client's message streams, against aioquic's own state."""

    @override
    async def asyncSetUp(self) -> None:
        peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        peer.bind(("127.0.0.1", 0))
        self.addCleanup(peer.close)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.connect(peer.getsockname())
        self.transport = QuicTransport(
            QuicConfiguration(is_client=True), sock, peer.getsockname(), max_frame_size=1024
        )
        self.addCleanup(self.transport._close_socket)
        # The connection is not connected, so it has no timer to schedule.
        self.enterContext(mock.patch.object(self.transport, "_schedule_timer"))
        self.quic = self.transport._quic
        self.quic._remote_max_streams_uni = 2
        self.sent: list[int] = []
        self.stopped: list[int] = []

    def stop_sending(self, stream_id: int, code: int = 1) -> None:
        """The server's STOP_SENDING frame reaching aioquic."""
        buffer = Buffer(capacity=16)
        buffer.push_uint_var(stream_id)
        buffer.push_uint_var(code)
        buffer.seek(0)
        self.quic._handle_stop_sending_frame(mock.Mock(), 0x05, buffer)

    def test_a_stream_sends_by_its_priority_until_its_end_went_out(self) -> None:
        stream_id = self.transport.write_message_stream(
            b"a", self.sent.append, self.stopped.append, RpcPriority(1, False)
        )
        assert stream_id is not None
        self.assertEqual(
            (self.quic._ranks[stream_id].urgency, self.quic._ranks[stream_id].incremental),
            (1, False),
        )
        self.transport.prioritize_message_stream(stream_id, RpcPriority(5, True))
        self.assertEqual(self.quic._ranks[stream_id].urgency, 5)
        sender = self.quic._streams[stream_id].sender
        sender.highest_offset = sender._buffer_stop
        self.transport._transmit()
        self.assertEqual(self.sent, [stream_id])
        # Out of the sender's reach once its end went out.
        self.transport.prioritize_message_stream(stream_id, RpcPriority(0, False))
        self.assertEqual(self.quic._ranks[stream_id].urgency, 5)

    def test_streams_open_only_with_the_servers_credit(self) -> None:
        self.assertEqual(
            self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append), 2
        )
        self.assertEqual(
            self.transport.write_message_stream(b"b", self.sent.append, self.stopped.append), 6
        )
        # aioquic would queue a third without limit.
        self.assertIsNone(
            self.transport.write_message_stream(b"c", self.sent.append, self.stopped.append)
        )
        self.assertNotIn(10, self.quic._streams)

    def test_a_stream_is_reset_while_its_end_has_not_gone_out(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        self.assertTrue(self.transport.reset_message_stream(stream_id))
        self.assertTrue(self.quic._streams[stream_id].sender.reset_pending)
        self.assertEqual(self.quic._streams[stream_id].sender._reset_error_code, 1)
        self.assertEqual(self.sent, [])

    def test_a_stream_whose_end_went_out_is_not_reset(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        sender = self.quic._streams[stream_id].sender
        sender.highest_offset = sender._buffer_stop
        self.assertFalse(self.transport.reset_message_stream(stream_id))
        self.assertFalse(sender.reset_pending)
        # It reported that it went out, once.
        self.assertEqual(self.sent, [stream_id])
        self.assertFalse(self.transport.reset_message_stream(stream_id))
        self.assertEqual(self.sent, [stream_id])

    def test_a_stopped_stream_is_reported_and_aioquic_resets_it(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        sender = self.quic._streams[stream_id].sender
        self.stop_sending(stream_id, 7)
        # aioquic sends no event for it, since the stream was written with its end: this is the
        # only place that learns of the stop, and of the RESET_STREAM that answers it.
        self.assertEqual(self.quic.next_event(), None)
        self.assertTrue(sender.reset_pending)
        self.assertEqual(sender._reset_error_code, 7)
        self.assertEqual((self.stopped, self.sent), ([stream_id], []))
        self.assertEqual(self.transport._unsent_streams, {})
        # Once aioquic forgets it, it is not taken for a stream that went out.
        del self.quic._streams[stream_id]
        self.transport._transmit()
        self.assertEqual((self.stopped, self.sent), ([stream_id], []))
        self.assertFalse(self.transport.reset_message_stream(stream_id))

    def test_a_stop_after_the_end_went_out_leaves_the_stream_counted_once(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        sender = self.quic._streams[stream_id].sender
        sender.highest_offset = sender._buffer_stop
        self.transport._transmit()
        self.assertEqual(self.sent, [stream_id])
        self.stop_sending(stream_id)
        self.assertEqual((self.stopped, self.sent), ([], [stream_id]))

    def test_a_stop_before_the_transmit_noticed_the_end_went_out_counts_the_stream(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        sender = self.quic._streams[stream_id].sender
        sender.highest_offset = sender._buffer_stop
        self.stop_sending(stream_id)
        self.assertEqual((self.stopped, self.sent), ([], [stream_id]))
        self.transport._transmit()
        self.assertEqual(self.sent, [stream_id])

    def test_a_stop_after_our_own_reset_is_not_reported(self) -> None:
        stream_id = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        assert stream_id is not None
        self.assertTrue(self.transport.reset_message_stream(stream_id))
        self.stop_sending(stream_id)
        self.assertEqual((self.stopped, self.sent), ([], []))

    def test_the_transmit_reports_the_streams_whose_end_went_out(self) -> None:
        first = self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)
        second = self.transport.write_message_stream(b"b", self.sent.append, self.stopped.append)
        assert first is not None and second is not None
        sender = self.quic._streams[first].sender
        sender.highest_offset = sender._buffer_stop
        self.transport._transmit()
        self.assertEqual(self.sent, [first])
        self.assertEqual(list(self.transport._unsent_streams), [second])

    def test_a_wakeup_can_be_forgotten(self) -> None:
        woken: list[str] = []

        def wake() -> None:
            woken.append("woke")

        self.transport.wake_on_stream_credit(wake)
        self.transport.cancel_wake_on_stream_credit(wake)
        # Forgetting what is not there is fine.
        self.transport.cancel_wake_on_stream_credit(wake)
        self.transport._on_uni_credit()
        self.assertEqual(woken, [])
        self.assertEqual(self.transport._credit_wakeups, set())

    def test_credit_wakeups_are_called_once_on_a_grant_and_when_the_connection_ends(self) -> None:
        woken: list[str] = []
        self.transport.wake_on_stream_credit(lambda: woken.append("grant"))
        self.transport._on_uni_credit()
        self.assertEqual(woken, ["grant"])
        self.transport._on_uni_credit()
        self.assertEqual(woken, ["grant"])
        self.transport.wake_on_stream_credit(lambda: woken.append("ended"))
        self.transport._terminated(TrevRpcError(Code.UNAVAILABLE, "gone"))
        self.assertEqual(woken, ["grant", "ended"])
        with self.assertRaises(TrevRpcError):
            self.transport.write_message_stream(b"a", self.sent.append, self.stopped.append)


if __name__ == "__main__":
    unittest.main()
