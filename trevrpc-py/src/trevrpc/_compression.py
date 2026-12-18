"""Compressed messages: configuration, per-connection negotiation, and each call's choices.

- **Dictionaries** (`Compression`, `Dictionary`) are negotiated per connection: calls query them
  until the connection's first answer, which is its shared set (`ConnectionCompression`).
- **Compression without a dictionary** is the dictionary with ID 0, on methods whose schema sets
  `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, for messages of 256 bytes or more.
- **Stream compression** compresses each streamed direction of a `COMPRESSION_STREAM` method with
  one context, from its third message, within the channel's memory budget (`StreamBudget`).
  Requests are compressed optimistically, before the server's answer, unless the server refused an
  optimistic call on the connection and no call has been answered since.
- **Field compression** encodes the messages of those directions field by field against the
  direction's earlier messages (`_fields`), within the same budget, and needs no zstd. Responses
  are field-compressed from the first message, when the REQUEST offered it; requests never before
  the server's ANSWER says it decodes them. With zstd stream compression negotiated too, a
  direction's field-compressed messages are zstd-compressed while that saves bytes.

`CallCompression` makes one call's choices: the REQUEST's negotiation fields, each request
message's frame, the decoding of response messages, and the copies an optimistic call keeps.
"""

from __future__ import annotations

import functools
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Literal

from protobuf import DescMessage, Message

from ._fields import DECODER_MEMORY as FIELD_DECODER_MEMORY
from ._fields import FieldDecoder, FieldEncoder
from ._frames import DEFAULT_MAX_FRAME_SIZE, FrameType, encode_frame
from ._method import Delivery, Method, MethodCompression, MethodKind
from ._status import Code, TrevRpcError
from ._wire import DictionaryInfo, RpcAnswer, StreamCompression
from ._zstd import (
    AVAILABLE,
    CompressionError,
    LoadedDictionary,
    MessageCompressor,
    StreamCompressor,
    StreamDecompressor,
    decompress_message,
    load_dictionary,
)

PLAIN_MIN_SIZE = 256
"""Messages compress without a dictionary from this size."""

STREAM_START = 3
"""A direction's compressing context starts with its third message, so short streams cost
nothing."""

ENCODER_COST = 585 * 1024
"""The budget a compressing context reserves: libzstd's estimate at a 64 KiB window."""

DECODER_COST = 350 * 1024
"""The budget a decompressing context reserves."""

MAX_OPTIMISTIC_COPIES = 1024 * 1024
"""The most request bytes an optimistic call keeps until the server's answer."""

FIELD_RESERVATION_STEP = 32 * 1024
"""The steps in which a field sender reserves memory for what its state holds."""

FIELD_PROBE_EVERY = 32
"""A gated direction tries zstd again after this many messages without it."""

DEFAULT_STREAM_COMPRESSION_MEMORY = 64 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Dictionary:
    """A zstd dictionary, as `zstd --train` writes them, and the protobuf message types it
    compresses, by full name. One without message types is offered and accepted, but this peer
    compresses nothing with it."""

    data: bytes
    messages: Sequence[str] = ()


class Compression:
    """Compression settings for a channel: dictionaries and the zstd level.

    Compression without a dictionary and stream compression need no settings; the level applies to
    them too. `level` is 1 by default, and 0 means 1, as in the other runtimes, not libzstd's
    default of 3. Raises `ValueError` for an invalid dictionary, an ID used twice, or a message
    type in two dictionaries.
    """

    __slots__ = ("_by_id", "_by_type", "_compressors", "_plain", "_query", "level")

    def __init__(self, dictionaries: Iterable[Dictionary] = (), *, level: int = 1) -> None:
        if level == 0:
            level = 1
        self.level = level
        self._by_id: dict[int, LoadedDictionary] = {}
        self._by_type: dict[str, LoadedDictionary] = {}
        self._compressors: dict[int, MessageCompressor] = {}
        for dictionary in dictionaries:
            loaded = load_dictionary(dictionary.data)
            if loaded.id in self._by_id:
                raise ValueError(f"compression dictionaries share ID {loaded.id}")
            self._by_id[loaded.id] = loaded
            self._compressors[loaded.id] = MessageCompressor(loaded, level)
            for message in dictionary.messages:
                if message in self._by_type:
                    raise ValueError(f"message type {message} is in two compression dictionaries")
                self._by_type[message] = loaded
        self._plain = MessageCompressor(None, level) if AVAILABLE else None
        self._query: tuple[DictionaryInfo, ...] = (
            DictionaryInfo(0),
            *(DictionaryInfo(d.id, d.fingerprint) for d in self._by_id.values()),
        )

    @property
    def available(self) -> bool:
        """Whether this Python has zstd (`compression.zstd`); without it, nothing compresses."""
        return self._plain is not None


class StreamBudget:
    """The memory a channel's calls may hold for stream compression: contexts, field compression
    state and the copies of optimistic calls."""

    __slots__ = ("fields", "limit", "used")

    def __init__(self, limit: int, *, fields: bool = True) -> None:
        self.limit = limit
        self.used = 0
        self.fields = fields
        """Whether calls within the budget may use field compression as well as zstd."""

    def reserve(self, size: int) -> bool:
        if self.used + size > self.limit:
            return False
        self.used += size
        return True

    def release(self, size: int) -> None:
        self.used -= size


@dataclass(slots=True)
class ConnectionCompression:
    """What a connection has negotiated."""

    shared: dict[int, LoadedDictionary | None] | None = None
    """The dictionaries the server confirmed, with 0 (`None`) for compression without one; `None`
    until a call is answered."""
    pessimistic: bool = False
    """The server refused an optimistic call, and no call has been answered with stream
    compression since: calls wait for the answer before stream-compressing requests."""


@functools.cache
def _redacted(message: DescMessage) -> bool:
    """Whether a message type contains a field marked `debug_redact`, directly or in a nested
    message. Such types neither compress without a dictionary nor stream-compress."""
    seen: set[str] = set()

    def walk(desc: DescMessage) -> bool:
        if desc.type_name in seen:
            return False
        seen.add(desc.type_name)
        for f in desc.fields:
            options = f.proto.options
            if options is not None and options.debug_redact:
                return True
            value = f.value
            nested = getattr(value, "message", None) or getattr(value, "element", None)
            if nested is None:
                nested = getattr(value, "value", None)
            if isinstance(nested, DescMessage) and walk(nested):
                return True
        return False

    return walk(message)


@dataclass(slots=True)
class _Kept:
    payload: bytes


class FieldGate:
    """Decides whether zstd is worth running on a direction's field-compressed messages: a decaying
    average of the bytes it saved on the recent messages it compressed, and a probe every so often
    while it is off. The choice travels as the frame type, so it costs no bytes, and messages sent
    without zstd never enter its context."""

    __slots__ = ("savings", "skipped")

    def __init__(self) -> None:
        self.savings = 16
        """The bytes saved per message, in sixteenths, decaying by an eighth per compressed
        message."""
        self.skipped = 0

    def compress(self) -> bool:
        """Whether the next message should be compressed with zstd."""
        if self.savings > 0 or self.skipped >= FIELD_PROBE_EVERY:
            self.skipped = 0
            return True
        self.skipped += 1
        return False

    def record(self, plain: int, compressed: int) -> None:
        """Counts a message of `plain` bytes that zstd made `compressed` bytes."""
        # The division truncates toward zero, as the other runtimes' do.
        decay = self.savings // 8 if self.savings >= 0 else -(-self.savings // 8)
        self.savings = self.savings - decay + (plain - compressed) * 2


class FieldSender:
    """Field compression of one direction of a call, from its sender's side, within the channel's
    budget: it reserves memory in steps as the encoder's state grows, up to what it holds, and
    gives it all back when the direction stops or ends."""

    __slots__ = ("_budget", "encoder", "gate", "max_frame", "reserved", "stopped")

    def __init__(self, budget: StreamBudget, max_frame: int) -> None:
        self._budget = budget
        self.encoder = FieldEncoder()
        self.gate = FieldGate()
        self.max_frame = max_frame
        """The largest payload the receiver takes."""
        self.reserved = FIELD_RESERVATION_STEP
        """What the sender holds of the budget."""
        self.stopped = False
        """Set once the direction sends no more field-compressed messages: a payload came out too
        large to send, so the encoder's state has a message the receiver never sees, or the budget
        could not grow to cover what the state holds."""

    @classmethod
    def attach(cls, budget: StreamBudget, max_frame: int) -> FieldSender | None:
        """A sender within `budget`, or `None` when the budget has no room for its first step."""
        if not budget.reserve(FIELD_RESERVATION_STEP):
            return None
        return cls(budget, max_frame)

    def encode(self, message: bytes) -> bytes | None:
        """The FIELD_MESSAGE payload of `message`, or `None` when the direction sends it another
        way: the direction stopped, the encoder declines the message, or its payload is larger than
        the receiver takes, which stops the direction."""
        if self.stopped or self.encoder.broken:
            return None
        payload = self.encoder.encode(message)
        if payload is None:
            return None
        if len(payload) > self.max_frame:
            # The receiver would refuse the frame, and has not seen the message, so the direction
            # sends no more field-compressed messages.
            self.stop()
            return None
        # Grows the reservation to cover what the encoder's state holds, or stops the direction
        # when the budget cannot: this message still goes out, and the ones after it in other
        # frames.
        while self.reserved < self.encoder.held:
            if not self._budget.reserve(FIELD_RESERVATION_STEP):
                self.stop()
                break
            self.reserved += FIELD_RESERVATION_STEP
        return payload

    def stop(self) -> None:
        """Stops field compression for the rest of the direction, freeing the encoder's state and
        its reservation."""
        self.stopped = True
        self.encoder = FieldEncoder()
        self.release()

    def reset(self) -> None:
        """Starts the direction over, for a replayed call that has sent nothing field-compressed."""
        self.encoder = FieldEncoder()
        self.gate = FieldGate()

    def release(self) -> None:
        """Gives back what the sender holds of the budget."""
        self._budget.release(self.reserved)
        self.reserved = 0


class CallCompression:
    """The compression of one call on one connection."""

    __slots__ = (
        "_accept",
        "_budget",
        "_config",
        "_connection",
        "_copies",
        "_decoder_reserved",
        "_encoder",
        "_encoder_reserved",
        "_field_decoder",
        "_field_decoder_reserved",
        "_field_sender",
        "_fields_enabled",
        "_inflater",
        "_plain_requests",
        "_queried",
        "_request_dictionary",
        "_request_stream_allowed",
        "_requests_enabled",
        "_response_fields",
        "_response_stream",
        "_sent",
        "_stopped",
        "dictionary_query",
        "field_compression",
        "kept",
        "optimistic",
        "settled",
        "stream_compression",
    )

    def __init__(
        self,
        config: Compression,
        connection: ConnectionCompression,
        budget: StreamBudget | None,
        method: Method[Message, Message],
        *,
        datagrams: bool = False,
        max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
    ) -> None:
        self._config = config
        self._connection = connection
        self._budget = budget
        available = config.available
        request_type, response_type = method.request.desc(), method.response.desc()
        allows_plain = method.compression >= MethodCompression.MESSAGE
        streams = method.compression == MethodCompression.STREAM
        self._plain_requests = available and allows_plain and not _redacted(request_type)
        plain_responses = available and allows_plain and not _redacted(response_type)
        shared = connection.shared

        # The dictionaries to ask about, until the connection has an answer.
        query: tuple[DictionaryInfo, ...] = ()
        if available and shared is None and (config._by_id or self._plain_requests):
            query = config._query
        self.dictionary_query = query
        self._queried = bool(query)

        # Responses may use the response type's dictionary, unless the answer left it out, and no
        # dictionary where the method allows it.
        accept: dict[int, LoadedDictionary | None] = {}
        response_dictionary = config._by_type.get(response_type.type_name) if available else None
        if response_dictionary is not None and (shared is None or response_dictionary.id in shared):
            accept[response_dictionary.id] = response_dictionary
        if plain_responses:
            accept[0] = None
        self._accept = accept

        request_dictionary = config._by_type.get(request_type.type_name) if available else None
        self._request_dictionary = request_dictionary

        # Stream and field compression, of the directions that stream and are delivered reliably:
        # the messages of droppable and unreliable directions never use the call's contexts.
        kind = method.kind
        request_streams = kind in (MethodKind.CLIENT_STREAMING, MethodKind.BIDI_STREAMING)
        response_streams = kind in (MethodKind.SERVER_STREAMING, MethodKind.BIDI_STREAMING)
        allowed = streams and budget is not None
        request_direction = (
            allowed
            and request_streams
            and method.request_delivery is Delivery.RELIABLE
            and not _redacted(request_type)
        )
        response_direction = (
            allowed
            and response_streams
            and method.response_delivery is Delivery.RELIABLE
            and not _redacted(response_type)
        )
        # The offer says the call decodes field-compressed responses, so a call whose responses
        # stream offers field compression only with a decoder that takes them.
        fields = (
            budget is not None
            and budget.fields
            and (request_direction or response_direction)
            and (response_direction or not response_streams)
        )
        self._request_stream_allowed = available and request_direction
        response_stream_allowed = available and response_direction
        self._decoder_reserved = False
        self._field_decoder_reserved = False
        if response_direction:
            assert budget is not None
            if response_stream_allowed and not budget.reserve(DECODER_COST):
                # Without room to decode responses, the call offers nothing.
                decodes = False
            else:
                self._decoder_reserved = response_stream_allowed
                if fields:
                    if budget.reserve(FIELD_DECODER_MEMORY):
                        self._field_decoder_reserved = True
                    else:
                        fields = False
                decodes = self._decoder_reserved or self._field_decoder_reserved
            if not decodes:
                request_direction = response_stream_allowed = fields = False
                self._request_stream_allowed = False
        self.stream_compression = StreamCompression.NONE
        if self._request_stream_allowed or response_stream_allowed:
            self.stream_compression = StreamCompression.ENABLED
        self._response_stream = response_stream_allowed
        self._response_fields = self._field_decoder_reserved
        self._field_sender: FieldSender | None = None
        if fields and request_direction:
            assert budget is not None
            self._field_sender = FieldSender.attach(budget, max_frame_size)
            if self._field_sender is None and not self._response_fields:
                fields = False
        self.field_compression = fields
        """Whether the REQUEST offers field compression."""
        self._fields_enabled = False
        """Whether the server's ANSWER enabled field-compressed requests."""
        self._field_decoder: FieldDecoder | None = None
        self._inflater: StreamDecompressor | None = None
        self._encoder: StreamCompressor | None = None
        self._encoder_reserved = False
        self._stopped = False
        self._sent = 0
        self._requests_enabled = False

        # Optimistic: stream-compress requests from the start, when the budget has room for a
        # compressing context and the server has not refused optimism on the connection.
        # A call with a datagram flow is not: its replay would need a flow of its own.
        self.optimistic = (
            self._request_stream_allowed
            and not datagrams
            and not connection.pessimistic
            and budget is not None
            and budget.used + ENCODER_COST <= budget.limit
        )
        if self.optimistic:
            self.stream_compression = StreamCompression.OPTIMISTIC
            self._requests_enabled = True
        self.kept: list[_Kept] = []
        self._copies = 0
        self.settled = not self.optimistic
        """Whether an optimistic call has been accepted or refused; always true otherwise."""

    @property
    def connection(self) -> ConnectionCompression:
        """The negotiation state of the connection the call was negotiated on."""
        return self._connection

    @property
    def accept_dictionaries(self) -> tuple[int, ...]:
        return tuple(self._accept)

    # Requests

    def encode(self, payload: bytes) -> bytes:
        """A request message's frame: stream-compressed once the direction's context runs,
        compressed with the shared dictionary of its type or, from 256 bytes, without one where
        that is shared and allowed, when that makes it shorter, and a MESSAGE otherwise."""
        self._sent += 1
        sender = self._field_sender
        if sender is not None and self._fields_enabled:
            fields = sender.encode(payload)
            if fields is not None:
                return self._encode_fields(sender, fields)
        self._start_encoder_if_due()
        if self._encoder is not None:
            return encode_frame(FrameType.ZSTD_STREAM_MESSAGE, self._encoder.compress(payload))
        return self.encode_message(payload)

    def _encode_fields(self, sender: FieldSender, fields: bytes) -> bytes:
        """A field-compressed request's frame: a ZSTD_FIELD_MESSAGE while the direction's zstd
        context runs and pays, else a FIELD_MESSAGE."""
        if sender.gate.compress():
            self._start_encoder_if_due()
            if self._encoder is not None:
                chunk = self._encoder.compress(fields)
                sender.gate.record(len(fields), len(chunk))
                return encode_frame(FrameType.ZSTD_FIELD_MESSAGE, chunk)
        return encode_frame(FrameType.FIELD_MESSAGE, fields)

    def _start_encoder_if_due(self) -> None:
        """Starts the direction's zstd context at the first message it compresses with it."""
        if (
            self._requests_enabled
            and not self._stopped
            and self._encoder is None
            and self._sent >= STREAM_START
        ):
            self._start_encoder()

    def encode_message(self, payload: bytes) -> bytes:
        """A request message's frame without the stream context."""
        shared = self._connection.shared
        if shared is not None:
            dictionary = self._request_dictionary
            compressor: MessageCompressor | None = None
            if dictionary is not None and dictionary.id in shared:
                compressor = self._config._compressors[dictionary.id]
            elif self._plain_requests and 0 in shared and len(payload) >= PLAIN_MIN_SIZE:
                compressor = self._config._plain
            if compressor is not None:
                compressed = compressor.compress(payload)
                if compressed is not None:
                    return encode_frame(FrameType.ZSTD_MESSAGE, compressed)
        return encode_frame(FrameType.MESSAGE, payload)

    def _start_encoder(self) -> None:
        budget = self._budget
        if budget is None or not budget.reserve(ENCODER_COST):
            # No room: the direction stays per-message for the rest of the call.
            self._stopped = True
            return
        self._encoder_reserved = True
        shared = self._connection.shared
        dictionary = self._request_dictionary
        seed = (
            dictionary
            if shared is not None and dictionary is not None and dictionary.id in shared
            else None
        )
        self._encoder = StreamCompressor(seed, self._config.level)

    # Optimistic copies

    def keep(self, payload: bytes) -> bool:
        """Keeps a request of an undecided optimistic call for its replay; `False` when the call's
        cap or the budget has no room, and the send must wait for the answer."""
        size = len(payload)
        if self._copies + size > MAX_OPTIMISTIC_COPIES:
            return False
        budget = self._budget
        if budget is None or not budget.reserve(size):
            return False
        self._copies += size
        self.kept.append(_Kept(payload))
        return True

    def settle(self) -> None:
        """The optimistic call was accepted, or ended: its copies go."""
        self.settled = True
        self._release_copies()

    def _release_copies(self) -> None:
        if self._copies and self._budget is not None:
            self._budget.release(self._copies)
        self._copies = 0
        self.kept = []

    def refused(self) -> list[bytes]:
        """The server refused the optimistic call: the connection stops being optimistic, and
        this returns the kept requests, which the replay sends per message. The replay waits for
        its answer before stream-compressing."""
        self._connection.pessimistic = True
        kept = [k.payload for k in self.kept]
        self._release_copies()
        self.settled = True
        self.optimistic = False
        self.stream_compression = StreamCompression.ENABLED
        self._close_encoder()
        self._requests_enabled = False
        self._stopped = False
        self._sent = len(kept)
        self._inflater = None
        # Nothing was field-compressed: the replay offers again, and starts both directions over.
        if self._field_sender is not None:
            self._field_sender.reset()
        self._fields_enabled = False
        self._field_decoder = None
        return kept

    # Responses

    def learn(self, answer: RpcAnswer) -> None:
        """Takes the call's ANSWER: the connection's shared dictionaries, when the call queried
        them, and whether requests may be stream-compressed or field-compressed."""
        connection = self._connection
        if self._queried and connection.shared is None:
            config = self._config
            shared: dict[int, LoadedDictionary | None] = {}
            for info in answer.dictionaries:
                if info.id == 0:
                    if not info.fingerprint:
                        shared[0] = None
                    continue
                dictionary = config._by_id.get(info.id)
                if dictionary is not None and dictionary.fingerprint == info.fingerprint:
                    shared[info.id] = dictionary
            connection.shared = shared
            # Dictionaries the answer left out are not shared.
            self._accept = {i: d for i, d in self._accept.items() if i == 0 or i in shared}
        if answer.stream_compression and self._request_stream_allowed:
            self._requests_enabled = True
            connection.pessimistic = False
        if answer.field_compression and self._field_sender is not None:
            self._fields_enabled = True

    def decode(self, frame_type: int, payload: bytes, max_size: int) -> bytes:
        """A response message's payload, decompressed. Raises `INTERNAL` for one that cannot be
        accepted, and `RESOURCE_EXHAUSTED` for one larger than the limit."""
        if frame_type == FrameType.MESSAGE:
            return payload
        try:
            if frame_type == FrameType.ZSTD_MESSAGE:
                if not self._accept:
                    raise CompressionError("invalid", "compressed message on a call accepting none")
                return decompress_message(payload, self._lookup, max_size)
            if frame_type in (FrameType.FIELD_MESSAGE, FrameType.ZSTD_FIELD_MESSAGE):
                return self._decode_fields(frame_type, payload, max_size)
            if not self._response_stream:
                raise CompressionError(
                    "invalid", "stream-compressed message on a call that did not enable it"
                )
            if self._inflater is None:
                self._inflater = StreamDecompressor(self._lookup)
            return self._inflater.decompress(payload, max_size)
        except CompressionError as error:
            code = Code.RESOURCE_EXHAUSTED if error.kind == "too_large" else Code.INTERNAL
            raise TrevRpcError(code, f"response message: {error.reason}") from None

    def _decode_fields(self, frame_type: int, payload: bytes, max_size: int) -> bytes:
        """A FIELD_MESSAGE's message, or a ZSTD_FIELD_MESSAGE's: its zstd chunk, as of a
        ZSTD_STREAM_MESSAGE, holds the field payload."""
        if not self._response_fields:
            raise CompressionError(
                "invalid", "field-compressed message on a call that did not enable it"
            )
        if frame_type == FrameType.ZSTD_FIELD_MESSAGE:
            if not self._response_stream:
                raise CompressionError(
                    "invalid", "stream-compressed message on a call that did not enable it"
                )
            if self._inflater is None:
                self._inflater = StreamDecompressor(self._lookup)
            payload = self._inflater.decompress(payload, max_size)
        decoder = self._field_decoder
        if decoder is None:
            decoder = self._field_decoder = FieldDecoder()
        return decoder.decode(payload, max_size)

    def _lookup(self, dictionary_id: int) -> LoadedDictionary | Literal[False] | None:
        if dictionary_id in self._accept:
            return self._accept[dictionary_id]
        return False

    # Ending

    def close(self) -> None:
        """Releases what the call holds of the budget."""
        self._release_copies()
        self._close_encoder()
        if self._decoder_reserved and self._budget is not None:
            self._budget.release(DECODER_COST)
            self._decoder_reserved = False
        if self._field_decoder_reserved and self._budget is not None:
            self._budget.release(FIELD_DECODER_MEMORY)
            self._field_decoder_reserved = False
        if self._field_sender is not None:
            self._field_sender.release()
        self._inflater = None
        self._field_decoder = None

    def _close_encoder(self) -> None:
        if self._encoder_reserved and self._budget is not None:
            self._budget.release(ENCODER_COST)
        self._encoder_reserved = False
        self._encoder = None
