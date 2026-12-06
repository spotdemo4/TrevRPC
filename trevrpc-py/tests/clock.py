"""A clock for tests that must pass time without waiting for it: timers of the event loop fire
when the test says, however loaded the machine is, and a wait that has a time limit shows."""

from __future__ import annotations

import asyncio
import unittest
from unittest import mock

TURNS = 10
"""Turns of the event loop `advance` gives timers to fire and what they wake to run."""


class SteppedClock:
    """The event loop's clock, moved forward by `advance` as well as by the time that passes."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._now = loop.time
        self.offset = 0.0
        """How far the clock was advanced, in seconds."""

    def __call__(self) -> float:
        return self._now() + self.offset

    async def advance(self, seconds: float) -> None:
        """Moves the clock forward, and lets the loop fire the timers that are due and run what
        they woke. Timers aioquic keeps move with it, so keep to a few seconds with a connection
        open: it closes after its idle timeout."""
        self.offset += seconds
        for _ in range(TURNS):
            await asyncio.sleep(0)


def stepped_clock(test: unittest.TestCase) -> SteppedClock:
    """Puts a `SteppedClock` in the running event loop until the test ends."""
    loop = asyncio.get_running_loop()
    clock = SteppedClock(loop)
    patcher = mock.patch.object(loop, "time", clock)
    patcher.start()
    test.addCleanup(patcher.stop)
    return clock
