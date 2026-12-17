"""Tags for the messages of a droppable or unreliable direction, and the filters that select them.

A tag (`MessageOptions`) stays with the sender and is never sent: the receiver only sees the
streams a supersede resets, as it does without tags. A supersede given filters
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


def _check(name: str, value: int, maximum: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not {type(value).__name__}")
    if not 0 <= value <= maximum:
        raise ValueError(f"{name} must be in 0..{maximum}, not {value}")


@dataclass(frozen=True, slots=True)
class MessageOptions:
    """Tags one message of a droppable or unreliable direction, so that a supersede can abandon
    some of the unfinished messages instead of all of them; see `SupersedeFilter`. The tag stays
    with the sender and is never sent. A message that has none is group 0 and layer 0.

    Set it with the `group` and `layer` arguments of a call's `send()`. The type is a dataclass so
    that more per-message options can join it without changing how a message is sent.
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

    def __post_init__(self) -> None:
        _check("group", self.group, MAX_GROUP)
        _check("layer", self.layer, MAX_LAYER)


UNTAGGED = MessageOptions()
"""The options of a message that was given none, shared so that sending one allocates nothing."""


def message_options(group: int = 0, layer: int = 0) -> MessageOptions:
    """The options for a `send()` given `group` and `layer`, which raises `ValueError` for ones out
    of range. An untagged message gets the shared `UNTAGGED`, so it costs no more than before."""
    if group == 0 and layer == 0 and type(group) is int and type(layer) is int:
        return UNTAGGED
    return MessageOptions(group, layer)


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
