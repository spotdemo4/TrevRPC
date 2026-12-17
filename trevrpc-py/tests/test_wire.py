"""Frames and control messages against testdata/wire-golden-vectors.txt."""

from __future__ import annotations

import os
import unittest
from pathlib import Path

from trevrpc._frames import FrameReader, FrameType, encode_frame, encode_priority_update_frame
from trevrpc._message_stream import (
    IgnoredStream,
    InvalidMessageStream,
    MessageStreamReader,
    MessageStreamResult,
    OverLimitMessageStream,
    ReceivedMessageStream,
    decode_message_stream,
    encode_message_stream,
)
from trevrpc._metadata import normalize_metadata, validate_metadata
from trevrpc._status import Code, StatusDetail, TrevRpcError
from trevrpc._varint import MAX_VARINT, decode_varint, encode_varint, varint_len
from trevrpc._wire import (
    ConnectionMetadata,
    RpcAnswer,
    RpcHeaders,
    RpcKind,
    RpcPriority,
    RpcRequest,
    RpcStatus,
    StreamCompression,
    WireError,
    read_fields,
)


def _golden() -> dict[str, bytes]:
    path = os.environ.get("TREVRPC_WIRE_GOLDEN") or str(
        Path(__file__).resolve().parents[2] / "testdata" / "wire-golden-vectors.txt"
    )
    vectors: dict[str, bytes] = {}
    for line in Path(path).read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        name, _, value = line.partition("=")
        value = value.strip()
        name = name.strip()
        if name.endswith((".frames", ".messages", ".flow", ".charge")):
            vectors[name] = value.encode()
        else:
            vectors[name] = bytes.fromhex(value)
    return vectors


GOLDEN = _golden()


def _is_frame_stream(name: str) -> bool:
    """Whether `name` is a `stream.*.stream` entry: a call's frames, not a message stream."""
    return name.startswith("stream.") and name.endswith(".stream")


class VarintTest(unittest.TestCase):
    def test_round_trips_every_length(self) -> None:
        for value in (0, 63, 64, 16383, 16384, (1 << 30) - 1, 1 << 30, MAX_VARINT):
            data = encode_varint(value)
            self.assertEqual(len(data), varint_len(value))
            self.assertEqual(decode_varint(data, 0), (value, len(data)))

    def test_accepts_non_minimal_encodings(self) -> None:
        self.assertEqual(decode_varint(bytes.fromhex("4001"), 0), (1, 2))
        self.assertEqual(decode_varint(bytes.fromhex("c000000000000001"), 0), (1, 8))

    def test_reports_truncation(self) -> None:
        self.assertIsNone(decode_varint(b"", 0))
        self.assertIsNone(decode_varint(bytes.fromhex("80"), 0))

    def test_rejects_out_of_range(self) -> None:
        with self.assertRaises(ValueError):
            encode_varint(MAX_VARINT + 1)
        with self.assertRaises(ValueError):
            encode_varint(-1)


class GoldenEncodingTest(unittest.TestCase):
    def check(self, name: str, frame_type: int, payload: bytes) -> None:
        self.assertEqual(payload.hex(), GOLDEN[f"{name}.payload"].hex(), name)
        self.assertEqual(
            encode_frame(frame_type, payload).hex(), GOLDEN[f"{name}.frame"].hex(), name
        )

    def test_requests(self) -> None:
        self.check("request.unary", 1, RpcRequest("/svc/m").encode())
        self.check(
            "request.bidi_timeout",
            1,
            RpcRequest("/svc/m", kind=RpcKind.BIDI_STREAMING, timeout_nanos=123456).encode(),
        )
        self.check("request.metadata", 1, RpcRequest("/svc/m", {"authorization": b"ok"}).encode())
        self.check(
            "request.datagram_flow",
            1,
            RpcRequest("/svc/m", kind=RpcKind.BIDI_STREAMING, datagram_flow=1).encode(),
        )
        self.check(
            "request.message_streams",
            1,
            RpcRequest(
                "/svc/m", kind=RpcKind.SERVER_STREAMING, datagram_flow=1, message_streams=True
            ).encode(),
        )
        self.check(
            "request.connection_metadata_offer",
            1,
            RpcRequest(
                "/svc/m", connection_metadata=ConnectionMetadata(1, {"authorization": b"ok"})
            ).encode(),
        )
        self.check(
            "request.connection_metadata_reference",
            1,
            RpcRequest("/svc/m", {"x-a": b"1"}, connection_metadata=ConnectionMetadata(1)).encode(),
        )
        self.check(
            "request.priority",
            1,
            RpcRequest(
                "/svc/m", kind=RpcKind.SERVER_STREAMING, priority=RpcPriority(6, incremental=True)
            ).encode(),
        )
        self.check(
            "request.priority_urgent", 1, RpcRequest("/svc/m", priority=RpcPriority(0)).encode()
        )

    def test_counts(self) -> None:
        for name, frame_type in (
            ("datagram_count", FrameType.DATAGRAM_COUNT),
            ("stream_count", FrameType.STREAM_COUNT),
        ):
            self.check(f"{name}.one", frame_type, encode_varint(1))
            self.check(f"{name}.large", frame_type, encode_varint(300))

    def test_priority_updates(self) -> None:
        for name, priority in (
            ("priority_update.background", RpcPriority(6, incremental=True)),
            ("priority_update.urgent", RpcPriority(0)),
        ):
            self.check(name, FrameType.PRIORITY_UPDATE, priority.encode())
            self.assertEqual(
                encode_priority_update_frame(priority).hex(), GOLDEN[f"{name}.frame"].hex(), name
            )

    def test_messages(self) -> None:
        self.check("message.hi", 0, b"hi")
        self.check("message.empty", 0, b"")

    def test_grease(self) -> None:
        self.check("grease.two_byte_type", 0x40, bytes.fromhex("000102"))


class FieldCompressionFieldsTest(unittest.TestCase):
    """The field_compression fields of REQUEST (12) and ANSWER (5), pinned by their bytes."""

    REQUEST = bytes.fromhex("0a062f7376632f6d40016001")
    ANSWER = bytes.fromhex("10012801")

    def test_the_request_field(self) -> None:
        request = RpcRequest(
            "/svc/m", stream_compression=StreamCompression.ENABLED, field_compression=True
        )
        self.assertEqual(request.encode(), self.REQUEST)
        self.assertEqual(
            encode_frame(FrameType.REQUEST, self.REQUEST),
            bytes((1, len(self.REQUEST))) + self.REQUEST,
        )
        # Without the field the REQUEST is what it was.
        plain = RpcRequest("/svc/m", stream_compression=StreamCompression.ENABLED)
        self.assertEqual(plain.encode(), self.REQUEST[:-2])
        self.assertEqual(
            [(n, v) for n, _, v in read_fields(self.REQUEST)],
            [(1, b"/svc/m"), (8, 1), (12, 1)],
        )

    def test_the_answer_field(self) -> None:
        answer = RpcAnswer.decode(self.ANSWER)
        self.assertTrue(answer.field_compression)
        self.assertTrue(answer.stream_compression)
        self.assertFalse(RpcAnswer.decode(self.ANSWER[:2]).field_compression)
        self.assertFalse(RpcAnswer.decode(b"").field_compression)

    def test_the_frame_types(self) -> None:
        self.assertEqual((FrameType.FIELD_MESSAGE, FrameType.ZSTD_FIELD_MESSAGE), (0x0A, 0x0B))
        reader = FrameReader()
        reader.feed(encode_frame(FrameType.FIELD_MESSAGE, b"a") + encode_frame(0x0B, b"b"))
        self.assertEqual(reader.next(), (FrameType.FIELD_MESSAGE, b"a"))
        self.assertEqual(reader.next(), (FrameType.ZSTD_FIELD_MESSAGE, b"b"))


class GoldenDecodingTest(unittest.TestCase):
    def test_headers(self) -> None:
        self.assertEqual(
            RpcHeaders.decode(GOLDEN["headers.metadata.payload"]).metadata, {"x-a": b"1"}
        )
        self.assertEqual(RpcHeaders.decode(GOLDEN["headers.empty.payload"]).metadata, {})

    def test_answers(self) -> None:
        self.assertEqual(
            RpcAnswer.decode(GOLDEN["answer.connection_metadata.payload"]).connection_metadata, 1
        )
        empty = RpcAnswer.decode(GOLDEN["answer.empty.payload"])
        self.assertEqual((empty.dictionaries, empty.stream_compression), ((), False))
        self.assertFalse(empty.message_streams)
        streams = RpcAnswer.decode(GOLDEN["answer.message_streams.payload"])
        self.assertTrue(streams.message_streams)
        self.assertEqual((streams.dictionaries, streams.connection_metadata), ((), 0))

    def test_priority_updates(self) -> None:
        for name, priority in (
            ("priority_update.background", RpcPriority(6, incremental=True)),
            ("priority_update.urgent", RpcPriority(0)),
        ):
            reader = FrameReader()
            reader.feed(GOLDEN[f"{name}.frame"])
            frame = reader.next()
            assert frame is not None, name
            self.assertEqual(frame[0], FrameType.PRIORITY_UPDATE, name)
            self.assertEqual(RpcPriority.decode(frame[1]), priority, name)

    def test_priorities_read_as_rfc_9218_says(self) -> None:
        # An absent urgency is 3, urgencies above 7 count as 7, and an absent incremental is
        # false.
        self.assertEqual(RpcPriority.decode(b""), RpcPriority(3))
        self.assertEqual(RpcPriority.decode(bytes.fromhex("1001")), RpcPriority(3, True))
        self.assertEqual(RpcPriority.decode(bytes.fromhex("0808")), RpcPriority(7))
        self.assertEqual(RpcPriority.decode(bytes.fromhex("08ffffffff0f")), RpcPriority(7))
        with self.assertRaises(WireError):
            RpcPriority.decode(bytes.fromhex("0a00"))

    def test_statuses(self) -> None:
        ok = RpcStatus.decode(GOLDEN["status.ok.payload"])
        self.assertEqual((ok.code, ok.message, ok.metadata), (0, "", {}))
        unavailable = RpcStatus.decode(GOLDEN["status.unavailable.payload"])
        self.assertEqual((unavailable.code, unavailable.message), (14, "down"))
        metadata = RpcStatus.decode(GOLDEN["status.metadata.payload"])
        self.assertEqual(
            (metadata.code, metadata.message, metadata.metadata), (9, "stop", {"x-t": b"2"})
        )
        details = RpcStatus.decode(GOLDEN["status.details.payload"])
        self.assertEqual((details.code, details.message), (3, "bad"))
        self.assertEqual(details.details, (StatusDetail("x.Y", bytes.fromhex("0801")),))

    def test_streams_yield_their_known_frames_at_every_split(self) -> None:
        names = sorted(n.removesuffix(".stream") for n in GOLDEN if _is_frame_stream(n))
        self.assertTrue(names)
        for name in names:
            stream = GOLDEN[f"{name}.stream"]
            expected = [
                (int(t), bytes.fromhex(p))
                for t, _, p in (
                    f.partition(":") for f in GOLDEN[f"{name}.frames"].decode().split(",")
                )
            ]
            for split in range(len(stream) + 1):
                reader = FrameReader()
                frames: list[tuple[int, bytes]] = []
                for piece in (stream[:split], stream[split:]):
                    reader.feed(piece)
                    while (frame := reader.next()) is not None:
                        frames.append(frame)
                self.assertEqual(frames, expected, f"{name} split at {split}")
                self.assertEqual(reader.consumed, len(stream), name)

    def test_streams_byte_by_byte(self) -> None:
        stream = GOLDEN["stream.unknown_frames.stream"]
        reader = FrameReader()
        frames: list[tuple[int, bytes]] = []
        for byte in stream:
            reader.feed(bytes((byte,)))
            while (frame := reader.next()) is not None:
                frames.append(frame)
        self.assertEqual([t for t, _ in frames], [2, 0, 3])

    def test_is_ready_whenever_it_could_read_byte_by_byte(self) -> None:
        names = sorted(n for n in GOLDEN if _is_frame_stream(n))
        for name in names:
            stream = GOLDEN[name]
            reader = FrameReader()
            for index, byte in enumerate(stream):
                reader.feed(bytes((byte,)))
                ready, consumed = reader.ready, reader.consumed
                if reader.next() is not None:
                    while reader.next() is not None:
                        pass
                self.assertTrue(
                    ready or reader.consumed == consumed, f"{name}: not ready at byte {index}"
                )
            self.assertEqual(reader.consumed, len(stream), name)

    def test_waits_for_the_rest_of_a_frame_spread_over_datagrams(self) -> None:
        reader = FrameReader()
        reader.feed(encode_frame(0, b"a"))
        self.assertEqual(reader.next(), (0, b"a"))
        frame = encode_frame(0, b"x" * 4096)
        pieces = [frame[i : i + 1200] for i in range(0, len(frame), 1200)]
        readiness: list[bool] = []
        for piece in pieces:
            # Reading the first frame left its bytes behind, which the first feed drops.
            reader.feed(piece)
            readiness.append(reader.ready)
            if not reader.ready:
                continue
            if (read := reader.next()) is not None:
                self.assertEqual(read, (0, b"x" * 4096))
        # Ready for the header, which `next` reads to learn the frame's length, then only once
        # the frame is whole.
        self.assertEqual(readiness, [True, False, False, True])
        self.assertEqual(reader.consumed, len(encode_frame(0, b"a")) + len(frame))


def _message_stream_names() -> list[str]:
    return sorted({n.rpartition(".")[0] for n in GOLDEN if n.startswith("message_stream.")})


def _decode_in_pieces(stream: bytes, split: int, budget: int | None = None) -> MessageStreamResult:
    reader = MessageStreamReader(budget=budget)
    result = reader.feed(stream[:split])
    if result is None:
        result = reader.feed(stream[split:])
    return reader.finish() if result is None else result


class MessageStreamTest(unittest.TestCase):
    """Every `message_stream.*` entry is a sender's stream, a received one, an invalid one or an
    ignored one."""

    @staticmethod
    def flow(name: str) -> int:
        return int(GOLDEN[f"{name}.flow"].decode(), 16)

    @staticmethod
    def charge(name: str) -> int:
        return int(GOLDEN[f"{name}.charge"].decode(), 16)

    def test_encodes_what_a_sender_writes(self) -> None:
        names = [n for n in _message_stream_names() if f"{n}.stream" in GOLDEN]
        self.assertTrue(names)
        for name in names:
            frame = encode_frame(FrameType.MESSAGE, GOLDEN[f"{name}.message"])
            self.assertEqual(
                encode_message_stream(self.flow(name), frame).hex(),
                GOLDEN[f"{name}.stream"].hex(),
                name,
            )

    def test_decodes_what_a_sender_writes_and_a_receiver_accepts_at_every_split(self) -> None:
        names = [n for n in _message_stream_names() if f"{n}.flow" in GOLDEN]
        for name in names:
            expected = ReceivedMessageStream(
                self.flow(name), 0, GOLDEN[f"{name}.message"], self.charge(name)
            )
            streams = [
                GOLDEN[key] for key in (f"{name}.stream", f"{name}.received") if key in GOLDEN
            ]
            self.assertTrue(streams, name)
            for stream in streams:
                self.assertEqual(decode_message_stream(stream), expected, name)
                for split in range(len(stream) + 1):
                    self.assertEqual(_decode_in_pieces(stream, split), expected, f"{name} {split}")
                reader = MessageStreamReader()
                for byte in stream:
                    self.assertIsNone(reader.feed(bytes((byte,))), name)
                self.assertEqual(reader.finish(), expected, name)
                self.assertEqual(reader.flow, expected.flow, name)

    def test_charges_what_the_golden_vectors_say_against_a_budget_at_every_split(self) -> None:
        names = [n for n in _message_stream_names() if f"{n}.flow" in GOLDEN]
        self.assertTrue(names)
        for name in names:
            charge = self.charge(name)
            expected = ReceivedMessageStream(self.flow(name), 0, GOLDEN[f"{name}.message"], charge)
            streams = [
                GOLDEN[key] for key in (f"{name}.stream", f"{name}.received") if key in GOLDEN
            ]
            for stream in streams:
                self.assertEqual(decode_message_stream(stream, budget=charge), expected, name)
                if charge:
                    self.assertIsInstance(
                        decode_message_stream(stream, budget=charge - 1), OverLimitMessageStream
                    )
                for split in range(len(stream) + 1):
                    self.assertEqual(
                        _decode_in_pieces(stream, split, charge), expected, f"{name} {split}"
                    )
                    if charge:
                        self.assertIsInstance(
                            _decode_in_pieces(stream, split, charge - 1),
                            OverLimitMessageStream,
                            f"{name} {split}",
                        )

    def test_rejects_invalid_streams_at_every_split(self) -> None:
        names = [n for n in _message_stream_names() if f"{n}.invalid" in GOLDEN]
        self.assertTrue(names)
        for name in names:
            stream = GOLDEN[f"{name}.invalid"]
            for split in range(len(stream) + 1):
                result = _decode_in_pieces(stream, split)
                self.assertIsInstance(result, InvalidMessageStream, f"{name} {split}")

    def test_ignores_streams_that_belong_to_no_call_at_every_split(self) -> None:
        names = [n for n in _message_stream_names() if f"{n}.ignored" in GOLDEN]
        self.assertTrue(names)
        for name in names:
            stream = GOLDEN[f"{name}.ignored"]
            for split in range(len(stream) + 1):
                self.assertEqual(
                    _decode_in_pieces(stream, split), IgnoredStream(), f"{name} {split}"
                )

    def test_every_entry_has_exactly_one_kind(self) -> None:
        kinds = ("stream", "received", "invalid", "ignored")
        for name in _message_stream_names():
            present = [kind for kind in kinds if f"{name}.{kind}" in GOLDEN]
            if present == ["stream"] or present == ["received"]:
                self.assertIn(f"{name}.flow", GOLDEN, name)
                self.assertIn(f"{name}.charge", GOLDEN, name)
                self.assertIn(f"{name}.message", GOLDEN, name)
            else:
                self.assertIn(present, (["invalid"], ["ignored"]), name)
                self.assertNotIn(f"{name}.flow", GOLDEN, name)
        self.assertEqual(
            {k.rpartition(".")[2] for k in GOLDEN if k.startswith("message_stream.")},
            {"flow", "message", "charge", *kinds},
        )

    def test_a_priority_update_makes_the_stream_invalid(self) -> None:
        update = encode_priority_update_frame(RpcPriority(0))
        message = encode_frame(FrameType.MESSAGE, b"hi")
        for frames in (update + message, message + update):
            self.assertIsInstance(
                decode_message_stream(encode_message_stream(1, frames)), InvalidMessageStream
            )

    def test_a_zstd_message_carries_the_message(self) -> None:
        stream = encode_message_stream(3, encode_frame(FrameType.ZSTD_MESSAGE, b"zz"))
        self.assertEqual(
            decode_message_stream(stream),
            ReceivedMessageStream(3, FrameType.ZSTD_MESSAGE, b"zz", 0),
        )

    def test_a_message_that_needs_the_calls_earlier_ones_makes_the_stream_invalid(self) -> None:
        for frame_type in (
            FrameType.ZSTD_STREAM_MESSAGE,
            FrameType.FIELD_MESSAGE,
            FrameType.ZSTD_FIELD_MESSAGE,
        ):
            stream = encode_message_stream(3, encode_frame(frame_type, b"zz"))
            with self.subTest(frame_type=frame_type.name):
                self.assertIsInstance(decode_message_stream(stream), InvalidMessageStream)

    def test_a_compressed_message_is_not_charged(self) -> None:
        stream = encode_message_stream(
            3, encode_frame(0x21, b"x") + encode_frame(FrameType.ZSTD_MESSAGE, b"z" * 100)
        )
        # Only the unknown frame's header and payload count; the decompressor charges the rest.
        self.assertEqual(
            decode_message_stream(stream, budget=3),
            ReceivedMessageStream(3, FrameType.ZSTD_MESSAGE, b"z" * 100, 3),
        )
        self.assertIsInstance(decode_message_stream(stream, budget=2), OverLimitMessageStream)

    def test_decides_as_early_as_the_bytes_allow(self) -> None:
        reader = MessageStreamReader()
        self.assertIsNone(reader.flow)
        self.assertIsNone(reader.feed(bytes.fromhex("00")))
        self.assertIsNone(reader.flow)
        self.assertIsNone(reader.feed(bytes.fromhex("4001")))
        self.assertEqual(reader.flow, 1)
        # A second message is known from its header, before FIN, and decides the stream.
        self.assertIsNone(reader.feed(bytes.fromhex("000161")))
        invalid = reader.feed(bytes.fromhex("000162"))
        self.assertIsInstance(invalid, InvalidMessageStream)
        self.assertIs(reader.result, invalid)
        # Later bytes and the end do not change it.
        self.assertIs(reader.feed(b"more"), invalid)
        self.assertIs(reader.finish(), invalid)

        unknown = MessageStreamReader()
        self.assertEqual(unknown.feed(bytes.fromhex("2101")), IgnoredStream())
        self.assertIsNone(unknown.flow)

    def test_an_empty_stream_is_ignored(self) -> None:
        self.assertEqual(decode_message_stream(b""), IgnoredStream())

    def test_an_oversized_frame_is_refused_from_its_header(self) -> None:
        for header in ("00", "21"):
            with self.subTest(frame_type=header):
                reader = MessageStreamReader(max_frame_size=4)
                result = reader.feed(bytes.fromhex(f"0001{header}05"))
                self.assertIsInstance(result, OverLimitMessageStream)
                self.assertIs(reader.finish(), result)

    def test_charges_a_frame_from_its_header_before_its_payload_arrives(self) -> None:
        # A message of 100 bytes against a budget of 99, and an unknown frame of 100 bytes
        # against 102: its three-byte header counts.
        for header, budget in (("004064", 99), ("214064", 102)):
            with self.subTest(header=header):
                reader = MessageStreamReader(budget=budget)
                self.assertIsInstance(
                    reader.feed(bytes.fromhex("0001" + header)), OverLimitMessageStream
                )
        for header, budget in (("004064", 100), ("214064", 103)):
            reader = MessageStreamReader(budget=budget)
            self.assertIsNone(reader.feed(bytes.fromhex("0001" + header)))

    def test_many_small_unknown_frames_exhaust_the_budget(self) -> None:
        frame = encode_frame(0x21, b"x")
        message = encode_frame(FrameType.MESSAGE, b"hi")
        count = 1000
        stream = encode_message_stream(1, frame * count + message)
        cost = len(frame) * count + 2
        self.assertEqual(
            decode_message_stream(stream, budget=cost),
            ReceivedMessageStream(1, FrameType.MESSAGE, b"hi", cost),
        )
        self.assertIsInstance(
            decode_message_stream(stream, budget=cost - 1), OverLimitMessageStream
        )
        # The budget runs out in the middle of the stream, not only at its end, however the
        # bytes arrive.
        reader = MessageStreamReader(budget=len(frame) * 10)
        results = [reader.feed(bytes((byte,))) for byte in stream]
        self.assertIsInstance(results[-1], OverLimitMessageStream)
        self.assertIs(reader.result, results[-1])
        first = next(i for i, r in enumerate(results) if r is not None)
        self.assertLess(first, len(frame) * 12)

    def test_skips_unknown_frames_without_holding_them(self) -> None:
        reader = MessageStreamReader()
        self.assertIsNone(reader.feed(bytes.fromhex("0001") + encode_frame(0x21, b"")[:1]))
        self.assertIsNone(reader.feed(bytes.fromhex("8000ffff")))
        for _ in range(100):
            self.assertIsNone(reader.feed(b"\x00" * 600))
        # The frame's payload was skipped as it arrived.
        self.assertLess(len(reader._buffer), 16)


class FrameLimitTest(unittest.TestCase):
    def test_rejects_an_oversized_frame_from_its_header(self) -> None:
        reader = FrameReader(max_frame_size=4)
        reader.feed(bytes.fromhex("0005"))
        # Its payload can never arrive within the stream window, so a reader must wake for it.
        self.assertTrue(reader.ready)
        with self.assertRaises(TrevRpcError) as caught:
            reader.next()
        self.assertEqual(caught.exception.code, Code.RESOURCE_EXHAUSTED)

    def test_counts_unknown_frames_against_the_limit(self) -> None:
        reader = FrameReader(max_frame_size=4)
        reader.feed(bytes.fromhex("2105"))
        with self.assertRaises(TrevRpcError):
            reader.next()


class ControlMessageTest(unittest.TestCase):
    def test_skips_unknown_fields_of_every_wire_type(self) -> None:
        # field 9 varint, field 10 fixed64, field 11 bytes, field 12 fixed32, field 13 group,
        # then code 5.
        data = bytes.fromhex(
            "4801" + "51" + "00" * 8 + "5a0161" + "65" + "00" * 4 + "6b0801" + "6c"
        ) + bytes.fromhex("0805")
        self.assertEqual(RpcStatus.decode(data).code, 5)

    def test_rejects_truncated_messages(self) -> None:
        with self.assertRaises(WireError):
            RpcStatus.decode(bytes.fromhex("1205"))
        with self.assertRaises(WireError):
            list(read_fields(bytes.fromhex("08")))

    def test_rejects_invalid_utf8_strings(self) -> None:
        with self.assertRaises(WireError):
            RpcStatus.decode(bytes.fromhex("1201ff"))

    def test_last_map_entry_wins(self) -> None:
        data = bytes.fromhex("0a080a03782d611201310a080a03782d61120132")
        self.assertEqual(RpcHeaders.decode(data).metadata, {"x-a": b"2"})


class MetadataTest(unittest.TestCase):
    def test_normalizes_keys_and_values(self) -> None:
        self.assertEqual(normalize_metadata({"X-A": "1", "b": b"2"}), {"x-a": b"1", "b": b"2"})

    def test_rejects_invalid_metadata(self) -> None:
        for metadata in (
            {"": "x"},
            {"a b": "x"},
            {"trevrpc-x": "x"},
            {"k" * 129: "x"},
            {"k": "v" * 8193},
            {f"k{i}": "v" for i in range(65)},
            {f"k{i}": "v" * 8000 for i in range(9)},
        ):
            with self.assertRaises(TrevRpcError) as caught:
                normalize_metadata(metadata)
            self.assertEqual(caught.exception.code, Code.INVALID_ARGUMENT)

    def test_validates_received_metadata_with_the_given_code(self) -> None:
        with self.assertRaises(TrevRpcError) as caught:
            validate_metadata({"Bad": b""}, Code.INTERNAL)
        self.assertEqual(caught.exception.code, Code.INTERNAL)


class RetryDelayTest(unittest.TestCase):
    @staticmethod
    def retry_info(duration: bytes) -> StatusDetail:
        return StatusDetail("google.rpc.RetryInfo", b"\x0a" + bytes((len(duration),)) + duration)

    def test_reads_the_delay(self) -> None:
        # Duration{seconds: 1, nanos: 500000000}
        error = TrevRpcError(
            8, "slow down", details=[self.retry_info(bytes.fromhex("08011080cab5ee01"))]
        )
        self.assertEqual(error.retry_delay, 1.5)

    def test_ignores_negative_and_malformed_delays(self) -> None:
        negative = self.retry_info(bytes.fromhex("08ffffffffffffffffff01"))
        malformed = StatusDetail("google.rpc.RetryInfo", bytes.fromhex("0a05"))
        for detail in (negative, malformed):
            self.assertIsNone(TrevRpcError(8, details=[detail]).retry_delay)
        self.assertIsNone(TrevRpcError(8).retry_delay)

    def test_maps_unknown_codes_to_unknown(self) -> None:
        self.assertEqual(TrevRpcError(99).code, Code.UNKNOWN)


if __name__ == "__main__":
    unittest.main()
