"""`Stream` on its own, fed by a fake transport."""

from __future__ import annotations

import asyncio
import unittest
from typing import override
from unittest import mock

from trevrpc import Code, TrevRpcError
from trevrpc._frames import encode_frame
from trevrpc._stream import Stream


class ReaderWakeTest(unittest.IsolatedAsyncioTestCase):
    @override
    async def asyncSetUp(self) -> None:
        self.transport = mock.Mock()
        self.stream = Stream(self.transport, 0, 1 << 20)
        self.read = asyncio.create_task(self.stream.read_frame())
        await asyncio.sleep(0)
        self.assertIsNotNone(self.stream._readable)

    @override
    async def asyncTearDown(self) -> None:
        self.read.cancel()

    async def test_a_frame_spread_over_datagrams_wakes_its_reader_once_whole(self) -> None:
        frame = encode_frame(0, b"x" * 4096)
        pieces = [frame[i : i + 1200] for i in range(0, len(frame), 1200)]
        readable = self.stream._readable
        assert readable is not None
        # The first piece holds the header, which the woken reader reads to learn the length.
        self.stream.on_data(pieces[0], False)
        self.assertTrue(readable.done())
        await asyncio.sleep(0)
        readable = self.stream._readable
        assert readable is not None
        for piece in pieces[1:-1]:
            self.stream.on_data(piece, False)
            self.assertFalse(readable.done())
        self.stream.on_data(pieces[-1], False)
        self.assertEqual(await self.read, (0, b"x" * 4096))
        self.transport.release.assert_called_once_with(self.stream, len(frame))

    async def test_the_end_of_the_stream_wakes_its_reader_mid_frame(self) -> None:
        frame = encode_frame(0, b"x" * 4096)
        self.stream.on_data(frame[:1200], False)
        await asyncio.sleep(0)
        self.stream.on_data(frame[1200:2400], True)
        with self.assertRaisesRegex(TrevRpcError, "middle of a frame") as caught:
            await self.read
        self.assertEqual(caught.exception.code, Code.INTERNAL)
