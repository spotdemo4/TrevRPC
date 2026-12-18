"""Method descriptors, which generated clients pass to the channel."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum

from protobuf import Message

from ._wire import RpcKind

MethodKind = RpcKind
"""How many messages a method takes and returns: unary, client, server or bidi streaming."""


class MethodCompression(IntEnum):
    """How a method's messages may be compressed without a dictionary, from its
    `(trevrpc.method).compression` option: per message (`MESSAGE`), or also against the call's
    earlier messages (`STREAM`)."""

    UNSPECIFIED = 0
    MESSAGE = 1
    STREAM = 2


class Delivery(IntEnum):
    """How the messages of a streamed direction travel, from the method's
    `(trevrpc.method).request_delivery` and `response_delivery` options: in order on the call's
    stream (`RELIABLE`), each on a stream of its own that the sender may abandon (`DROPPABLE`), or
    in datagrams where they fit (`UNRELIABLE`). See
    [Delivery](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#delivery).

    On native QUIC the client sends and accepts the messages of a `DROPPABLE` direction on message
    streams, and those of an `UNRELIABLE` one that do not travel as datagrams; elsewhere, and
    until the server accepts message streams, they go on the call's stream, as `RELIABLE` ones do.
    Neither is stream-compressed or field-compressed."""

    RELIABLE = 0
    DROPPABLE = 1
    UNRELIABLE = 2


@dataclass(frozen=True, slots=True)
class Priority:
    """How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
    urgency and incremental parameters. At one urgency, calls that are not incremental go one at a
    time, in the order they started, ahead of the incremental calls, which share what is left in
    turns. A call without a priority ranks as urgency 3, incremental.

    The client schedules its request stream and its message streams by it, and sends it to the
    server, which schedules the response stream by it."""

    urgency: int = 3
    """From 0, most urgent, to 7, least urgent; larger values count as 7."""
    incremental: bool = False
    """Whether the call's messages are useful as they arrive, so it shares bandwidth with the
    incremental calls of its urgency. False by default, as in RFC 9218."""


@dataclass(frozen=True, slots=True)
class Method[Req: Message, Resp: Message]:
    """A method of a service: its path, kind, message types and `(trevrpc.method)` options."""

    path: str
    """`/<package>.<Service>/<Method>`."""
    kind: MethodKind
    request: type[Req]
    response: type[Resp]
    request_delivery: Delivery = Delivery.RELIABLE
    response_delivery: Delivery = Delivery.RELIABLE
    compression: MethodCompression = MethodCompression.UNSPECIFIED
    priority: Priority | None = None
    """The default priority of the method's calls, which the `priority` call option overrides."""
    early_data: bool = False
    """Whether the method's unary and server-streaming calls may go as 0-RTT early data on a
    channel with the `early_data` option, which anyone on the path can replay and which is not
    forward secret (`(trevrpc.method).early_data`)."""
