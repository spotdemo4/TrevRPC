"""The priority updates of a client call: the PRIORITY_UPDATE frames that change a running call's
priority, sent on its request stream in order with its other writes (see "Priority Updates" in the
wire format)."""

from __future__ import annotations

from ._frames import encode_priority_update_frame
from ._wire import RpcPriority


class PriorityUpdates:
    """When a call's priority updates may be written, and the one waiting to be.

    A change never waits on the network: it records the latest priority as pending, and whoever
    writes the request stream next writes it, ahead of its own data. Changes made while a write
    waits on flow control replace the pending one, so the frame that goes out carries the latest.
    """

    __slots__ = ("_closed", "_ended", "_open", "_pending")

    def __init__(self, enabled: bool) -> None:
        self._pending: RpcPriority | None = None
        self._open = False
        """Set once the REQUEST was written: updates go after it."""
        self._closed = not enabled
        """Set once the caller ended the requests: changes are refused from then on, and the
        pending one still goes out ahead of the end."""
        self._ended = False
        """Set once the request side ended, or is about to: nothing is written any more."""

    def set(self, priority: RpcPriority) -> bool:
        """Records a change; returns whether the call takes it."""
        if self._closed or self._ended:
            return False
        self._pending = priority
        return True

    def opened(self) -> None:
        """Records that the REQUEST is being written: what `take` returns now goes after it."""
        self._open = True

    @property
    def writable(self) -> bool:
        """Whether a change waits that may be written now."""
        return self._pending is not None and self._open and not self._ended

    def take(self) -> bytes:
        """The PRIORITY_UPDATE frame of the pending change, which the caller writes now, or
        nothing when no change waits or none may be written."""
        if not self.writable:
            return b""
        priority, self._pending = self._pending, None
        assert priority is not None
        return encode_priority_update_frame(priority)

    def drop(self) -> None:
        """Forgets the pending change, which a replayed REQUEST carries instead."""
        self._pending = None

    def close(self) -> None:
        """Refuses later changes, as the caller ends the requests."""
        self._closed = True

    def end(self) -> None:
        """Ends the updates without writing the pending one: the request side ends or was
        aborted."""
        self._ended = True
        self._pending = None
