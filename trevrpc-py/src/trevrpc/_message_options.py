"""Options for the messages of a droppable or unreliable direction, and the filters selecting them.

The options (`MessageOptions`) stay with the sender and are never sent: the receiver only sees the
streams a supersede resets, as it does without them. A supersede given filters
(`SupersedeFilter`) abandons the unfinished messages that any of them selects instead of all of
them.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

MAX_GROUP = 2**64 - 1
"""The highest group: groups are unsigned 64-bit integers, like the other runtimes'."""

MAX_LAYER = 255
"""The highest layer: layers are unsigned bytes, like the other runtimes'."""

MAX_URGENCY = 7
"""The least urgent urgency, RFC 9218's: 0 is the most urgent. Larger ones count as this."""


def _check(name: str, value: int, maximum: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not {type(value).__name__}")
    if not 0 <= value <= maximum:
        raise ValueError(f"{name} must be in 0..{maximum}, not {value}")


def _urgency(value: object) -> int:
    """A message's urgency as the stream takes it: the rules of a call `Priority`'s urgency, a
    non-negative integer that is made 7 when larger. Raises `TypeError` for a value that is not an
    int, and `ValueError` for a negative one."""
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"urgency must be an int, not {type(value).__name__}")
    if value < 0:
        raise ValueError(f"urgency must be in 0..{MAX_URGENCY}, not {value}")
    return min(value, MAX_URGENCY)


@dataclass(frozen=True, slots=True)
class MessageOptions:
    """The options of one message of a droppable or unreliable direction: a tag, its group and
    layer, by which a supersede can abandon some of the unfinished messages instead of all of
    them (see `SupersedeFilter`), and an urgency of its own. They stay with the sender and are
    never sent. A message that has none is group 0 and layer 0, with the call's priority.

    Set them with the `group`, `layer` and `urgency` arguments of a call's `send()`. The type is a
    dataclass so that more per-message options can join it without changing how a message is sent.
    """

    group: int = 0
    """Which independently usable run of messages the message belongs to, such as a group of
    pictures, which begins with a keyframe that nothing before it is needed to decode. Groups are
    meant to increase: `before_group` abandons the messages of the groups below one. An unsigned
    64-bit integer."""

    layer: int = 0
    """How much the other messages depend on the message: 0 for the base, which the others need,
    and higher for messages fewer others need, such as the frames of a temporal layer that no
    other frame refers to. `from_layer` abandons the messages of a layer and above. 0 to 255."""

    urgency: int | None = None
    """The urgency of the message's own stream, with the meaning of a call `Priority`'s (0, the
    most urgent, to 7; a larger value is made 7, and a negative or non-integer one raises), such
    as a keyframe or an audio frame that should go ahead of the video frames queued before it.
    `None` takes the call's priority. A message that has one keeps it when the call's priority
    changes, and takes the call's incremental flag (incremental for a call without a priority).

    aioquic has no stream priorities, so it has no effect on message streams here: the value is
    validated and carried with the message, and a transport that ranks streams would use it."""

    def __post_init__(self) -> None:
        _check("group", self.group, MAX_GROUP)
        _check("layer", self.layer, MAX_LAYER)
        if self.urgency is not None:
            object.__setattr__(self, "urgency", _urgency(self.urgency))


UNTAGGED = MessageOptions()
"""The options of a message that was given none, shared so that sending one allocates nothing."""


def message_options(group: int = 0, layer: int = 0, urgency: int | None = None) -> MessageOptions:
    """The options for a `send()` given `group`, `layer` and `urgency`, which raises `ValueError`
    for ones out of range. A message without options gets the shared `UNTAGGED`, so it costs no
    more than before."""
    if group == 0 and layer == 0 and urgency is None and type(group) is int and type(layer) is int:
        return UNTAGGED
    return MessageOptions(group, layer, urgency)


@dataclass(frozen=True, slots=True)
class SupersedeFilter:
    """Selects which unfinished messages a supersede abandons, by their `MessageOptions`. Make one
    with `before_group` or `from_layer`. A supersede given several abandons the messages that any
    of them selects, and one given none abandons every unfinished message, whatever its tag."""

    kind: Literal["before_group", "from_layer"]
    value: int

    def selects(self, options: MessageOptions) -> bool:
        """Whether the filter selects a message sent with `options`."""
        if self.kind == "before_group":
            return options.group < self.value
        return options.layer >= self.value


def before_group(group: int) -> SupersedeFilter:
    """Selects the messages whose group is below `group`. Superseding with it right before the
    first message of a new group, such as a keyframe, abandons what is left of the older groups
    without touching the messages of `group`, or of later groups, that are still being written.

    Unlike `from_layer`, it lasts: the sender also drops every message of a group below `group`
    that it takes for a message stream afterwards, such as one sent after the supersede or one
    that the application held back in a buffer of its own, and the `send()` that handed it over
    succeeds as if it went out. A call that supersedes by group should therefore tag every
    message: an untagged one is group 0, which any `before_group` above 0 drops."""
    _check("group", group, MAX_GROUP)
    return SupersedeFilter("before_group", group)


def from_layer(layer: int) -> SupersedeFilter:
    """Selects the messages whose layer is `layer` or higher, in every group. Superseding with it
    sheds the messages that fewer others depend on and keeps the lower layers, such as the base
    layer of a video, decodable. `from_layer(0)` selects every message."""
    _check("layer", layer, MAX_LAYER)
    return SupersedeFilter("from_layer", layer)


def supersede_group_floor(filters: Sequence[SupersedeFilter]) -> int:
    """The highest group below which `filters` abandon every message, which the sender keeps
    abandoning messages below (see `before_group`), or 0 for filters without a `before_group`."""
    return max((f.value for f in filters if f.kind == "before_group"), default=0)


def supersede_selects(filters: Sequence[SupersedeFilter], options: MessageOptions) -> bool:
    """Whether a supersede with `filters` abandons a message sent with `options`: any filter that
    selects it does, and no filter selects every message."""
    if not filters:
        return True
    return any(f.selects(options) for f in filters)
