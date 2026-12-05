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

    This version sends and accepts the messages of a `DROPPABLE` direction on the call's stream, as
    it does `RELIABLE` ones, but does not stream-compress them."""

    RELIABLE = 0
    DROPPABLE = 1
    UNRELIABLE = 2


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
