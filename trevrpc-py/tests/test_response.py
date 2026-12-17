"""The response stream's grammar, which a client enforces on the frames of a call's response:
`[ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT] [STREAM_COUNT] STATUS`, in which PRIORITY_UPDATE
has no place."""

from __future__ import annotations

import unittest

from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Method, MethodKind, TrevRpcError
from trevrpc._call import _Response
from trevrpc._compression import CallCompression, Compression, ConnectionCompression
from trevrpc._connection_metadata import CallConnectionMetadata, ConnectionMetadataSource
from trevrpc._frames import FrameType
from trevrpc._varint import encode_varint

METHOD = Method("/test.Echo/Bidi", MethodKind.BIDI_STREAMING, StringValue, StringValue)
HEADERS = (FrameType.HEADERS, b"")
ANSWER = (FrameType.ANSWER, bytes.fromhex("2001"))
MESSAGE = (FrameType.MESSAGE, b"")
STATUS = (FrameType.STATUS, b"")
DATAGRAM_COUNT = (FrameType.DATAGRAM_COUNT, encode_varint(2))
STREAM_COUNT = (FrameType.STREAM_COUNT, encode_varint(1))
PRIORITY_UPDATE = (FrameType.PRIORITY_UPDATE, bytes.fromhex("0800"))


def response() -> _Response:
    return _Response(
        METHOD.kind,
        {},
        CallCompression(Compression(), ConnectionCompression(), None, METHOD),
        1024,
        CallConnectionMetadata(ConnectionMetadataSource()),
    )


def feed(*frames: tuple[int, bytes]) -> _Response:
    """Feeds the frames to a new response, stopping at the first one the grammar refuses."""
    parsed = response()
    for frame_type, payload in frames:
        parsed.handle(frame_type, payload)
    return parsed


class ResponseGrammarTest(unittest.TestCase):
    def assert_protocol_error(self, *frames: tuple[int, bytes]) -> None:
        with self.assertRaises(TrevRpcError) as caught:
            feed(*frames)
        self.assertEqual(caught.exception.code, Code.INTERNAL)

    def test_accepts_the_stream_count_right_before_status(self) -> None:
        parsed = feed(ANSWER, HEADERS, MESSAGE, STREAM_COUNT, STATUS)
        self.assertIsNotNone(parsed.status)
        self.assertEqual(parsed.messages, 1)
        self.assertEqual(parsed.datagram_count, 0)

    def test_accepts_it_after_the_datagram_count(self) -> None:
        parsed = feed(HEADERS, MESSAGE, DATAGRAM_COUNT, STREAM_COUNT, STATUS)
        self.assertIsNotNone(parsed.status)
        self.assertEqual(parsed.datagram_count, 2)

    def test_accepts_any_valid_encoding_of_the_count(self) -> None:
        feed(HEADERS, (FrameType.STREAM_COUNT, bytes.fromhex("4003")), STATUS)

    def test_accepts_the_count_without_headers_or_messages(self) -> None:
        feed(STREAM_COUNT, STATUS)

    def test_refuses_a_second_stream_count(self) -> None:
        self.assert_protocol_error(HEADERS, STREAM_COUNT, STREAM_COUNT, STATUS)

    def test_refuses_any_other_frame_after_it(self) -> None:
        for frame in (
            MESSAGE,
            (FrameType.ZSTD_MESSAGE, b""),
            (FrameType.ZSTD_STREAM_MESSAGE, b""),
            (FrameType.FIELD_MESSAGE, b""),
            (FrameType.ZSTD_FIELD_MESSAGE, b""),
            HEADERS,
            ANSWER,
            DATAGRAM_COUNT,
        ):
            with self.subTest(frame_type=frame[0]):
                self.assert_protocol_error(HEADERS, MESSAGE, STREAM_COUNT, frame)
                self.assert_protocol_error(STREAM_COUNT, frame)

    def test_refuses_a_payload_that_is_not_one_varint(self) -> None:
        for payload in (b"", bytes.fromhex("40"), bytes.fromhex("0101"), bytes.fromhex("01ff")):
            with self.subTest(payload=payload.hex()):
                self.assert_protocol_error(HEADERS, (FrameType.STREAM_COUNT, payload), STATUS)
                self.assert_protocol_error(HEADERS, (FrameType.DATAGRAM_COUNT, payload), STATUS)

    def test_refuses_any_frame_but_the_stream_count_after_the_datagram_count(self) -> None:
        for frame in (
            MESSAGE,
            (FrameType.ZSTD_MESSAGE, b""),
            (FrameType.ZSTD_STREAM_MESSAGE, b""),
            (FrameType.FIELD_MESSAGE, b""),
            (FrameType.ZSTD_FIELD_MESSAGE, b""),
            HEADERS,
            ANSWER,
            DATAGRAM_COUNT,
        ):
            with self.subTest(frame_type=frame[0]):
                self.assert_protocol_error(HEADERS, DATAGRAM_COUNT, frame)
                self.assert_protocol_error(DATAGRAM_COUNT, frame)

    def test_refuses_a_priority_update_anywhere(self) -> None:
        for before in (
            (),
            (ANSWER,),
            (HEADERS,),
            (HEADERS, MESSAGE),
            (DATAGRAM_COUNT,),
            (STREAM_COUNT,),
        ):
            with self.subTest(before=[frame_type for frame_type, _ in before]):
                self.assert_protocol_error(*before, PRIORITY_UPDATE, STATUS)


if __name__ == "__main__":
    unittest.main()
