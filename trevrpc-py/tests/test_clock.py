"""`SteppedClock`, which the tests of untimed waits rely on."""

from __future__ import annotations

import asyncio
import unittest

from .clock import SteppedClock, stepped_clock


class SteppedClockTest(unittest.IsolatedAsyncioTestCase):
    async def test_advancing_fires_the_timers_that_are_due_and_no_others(self) -> None:
        clock = stepped_clock(self)
        loop = asyncio.get_running_loop()
        fired: list[str] = []
        loop.call_later(10, fired.append, "soon")
        loop.call_later(3600, fired.append, "late")
        await clock.advance(1)
        self.assertEqual(fired, [])
        await clock.advance(10)
        self.assertEqual(fired, ["soon"])
        await clock.advance(3600)
        self.assertEqual(fired, ["soon", "late"])

    async def test_a_time_limit_expires_when_the_clock_passes_it(self) -> None:
        clock = stepped_clock(self)
        waiting = asyncio.create_task(asyncio.wait_for(asyncio.Event().wait(), 5))
        await asyncio.sleep(0)
        await clock.advance(4)
        self.assertFalse(waiting.done())
        await clock.advance(2)
        with self.assertRaises(TimeoutError):
            await waiting

    async def test_the_clock_still_runs_and_is_restored(self) -> None:
        loop = asyncio.get_running_loop()
        # Cleanups run last in first out, so this one sees the loop after the clock is gone.
        self.addCleanup(lambda: self.assertNotIsInstance(loop.time, SteppedClock))
        clock = stepped_clock(self)
        self.assertIsInstance(loop.time, SteppedClock)
        before = loop.time()
        await clock.advance(100)
        self.assertGreaterEqual(loop.time() - before, 100)
        self.assertEqual(clock.offset, 100)


if __name__ == "__main__":
    unittest.main()
