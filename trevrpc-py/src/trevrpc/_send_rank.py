"""Where a stream ranks when the client's transports choose which stream sends next, with the
meaning of RFC 9218's urgency and incremental parameters, as Go's QMux sender and quic-go schedule
them: a more urgent stream always sends first, and at one urgency the streams that are not
incremental send one at a time, in the order they were given their priority, ahead of the
incremental ones, which take turns. QMux's `_SendQueue` and QUIC's `_CreditConnection` both rank
their streams so.
"""

from __future__ import annotations

from dataclasses import dataclass

from ._wire import RpcPriority

URGENCIES = 8
"""The urgencies, 0 (the most urgent) to 7."""


@dataclass(frozen=True, slots=True)
class SendRank:
    """A stream's place in its transport's send order."""

    urgency: int
    incremental: bool
    order: int
    """Where the stream ranks among the non-incremental streams of its urgency: the lower, the
    sooner. 0 for an incremental stream."""


DEFAULT_RANK = SendRank(3, True, 0)
"""The rank of a stream whose call has no priority: urgency 3, incremental."""


class SendRanks:
    """Gives streams their ranks, numbering the non-incremental ones in the order they were given
    their priority, so that a stream given a priority later goes after those given one before."""

    __slots__ = ("_order",)

    def __init__(self) -> None:
        self._order = 0

    def rank(self, priority: RpcPriority) -> SendRank:
        """The rank of a stream given `priority` now."""
        urgency = min(priority.urgency, URGENCIES - 1)
        if priority.incremental:
            return SendRank(urgency, True, 0)
        self._order += 1
        return SendRank(urgency, False, self._order)


def message_priority(call: RpcPriority | None, urgency: int | None) -> RpcPriority | None:
    """The priority of a message stream: its call's, `None` for a call without one, unless the
    message has an urgency of its own, which it then takes with the call's incremental flag
    (incremental for a call without a priority), as in Go and Rust."""
    if urgency is None:
        return call
    return RpcPriority(urgency, call is None or call.incremental)
