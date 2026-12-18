"""Channels: a connection to one server, which generated clients make calls on."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Any, Literal, Protocol, Self, TypedDict, Unpack

from aioquic import tls
from protobuf import Message

from ._call import (
    BidiStreamingCall,
    CallOptions,
    ClientStreamingCall,
    ResponseStream,
    _StreamingCall,
    unary_call,
)
from ._compression import DEFAULT_STREAM_COMPRESSION_MEMORY, Compression, StreamBudget
from ._connection_metadata import ConnectionMetadataSource
from ._connection_stats import ConnectionStats
from ._frames import DEFAULT_MAX_FRAME_SIZE
from ._metadata import MetadataInput
from ._method import Method, MethodKind
from ._qmux import QMuxSession
from ._quic import QuicTransport
from ._status import Code, TrevRpcError
from ._stream import Stream
from ._validator import MessageValidator, Validator
from ._wire import RpcPriority

type Transport = Literal["quic", "qmux"]
"""The transport a channel's connection uses: native QUIC, or QMux over TLS."""

type TransportPolicy = Literal["auto", "quic", "tcp"]
"""Which transports a channel uses: QUIC with a QMux over TLS fallback, or either alone."""

DEFAULT_CONNECT_TIMEOUT = 10.0
DEFAULT_IDLE_TIMEOUT = 30.0
DEFAULT_FALLBACK_DELAY = 0.3
DEFAULT_REPROBE_INTERVAL = 300.0


class _Connection(Protocol):
    """A connection a channel makes calls on: a QUIC connection or a QMux session."""

    @property
    def kind(self) -> Transport: ...

    @property
    def is_open(self) -> bool: ...

    def connection_stats(self) -> ConnectionStats: ...

    @property
    def closed(self) -> asyncio.Future[None]: ...

    def close(self) -> None: ...

    async def open_stream(
        self, max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
    ) -> Stream: ...


class ChannelOptions(TypedDict, total=False):
    """How a channel connects, passed to `Channel` and `connect` as keyword arguments."""

    server_name: str
    """The name to verify the server's certificate against; the host by default."""
    ca: str
    """A PEM file of the certificates to trust instead of the system's."""
    cadata: bytes
    """PEM or DER certificates to trust instead of the system's."""
    verify: bool
    """Whether to verify the server's certificate at all; `True` by default."""
    max_frame_size: int
    """Largest frame accepted or sent, in bytes; 4 MiB by default."""
    connect_timeout: float
    """How long a connection attempt may take, in seconds; 10 by default."""
    idle_timeout: float
    """How long the connection may stay silent before it closes, in seconds; 30 by default."""
    tcp_user_timeout: float
    """How long data sent on the QMux over TLS connection may stay unacknowledged before the kernel
    drops it, in seconds (`TCP_USER_TIMEOUT` on Linux, `TCP_RXT_CONNDROPTIME` on macOS; elsewhere
    it is not set), so that a server that vanishes is noticed: QMux restarts its idle timeout on
    every record sent. `idle_timeout` by default; 0 leaves it to the kernel."""
    transport: TransportPolicy
    """`auto` (the default) connects over QUIC and falls back to QMux over TLS on the server's
    TCP listener when QUIC does not connect within `fallback_delay`; `quic` and `tcp` use one
    transport only."""
    tcp_address: str
    """The `host:port` of the server's TCP listener; the channel's address by default."""
    fallback_delay: float
    """How long QUIC may take to connect, in seconds, before QMux over TLS races it; 0.3 by
    default. A QUIC attempt that fails starts the race at once."""
    reprobe_interval: float
    """How long reconnects keep using QMux over TLS after it won a race, in seconds, before QUIC
    is tried again; 300 by default."""
    compression: Compression
    """Dictionaries to compress messages with, and the zstd level (1 by default; 0 means 1).
    Compression without a dictionary and stream compression, on the methods whose schema allows
    them, need no settings."""
    connection_metadata: MetadataInput
    """Request metadata for every call of the channel, such as a bearer token. Each connection
    carries it until the server confirms it stored it, and calls refer to it after that. A call's
    own metadata wins for a key both have. `Channel.set_connection_metadata()` replaces it."""
    stream_compression_memory: int
    """The memory, in bytes, that stream compression may hold for the channel's calls: about 350
    KiB for a direction it decodes and 585 KiB for one it compresses, and the requests an
    optimistic call keeps until the server answers, up to 1 MiB per call; field compression holds
    about 246 KiB for a direction it decodes and, for one it encodes, what its state holds, in
    steps of 32 KiB. Calls beyond it compress per message. 64 MiB by default; a negative value
    turns stream compression and field compression off."""
    field_compression: bool
    """Whether calls may also encode the messages of a stream-compressed direction field by field
    against its earlier messages, which needs no zstd and shares the stream compression memory;
    `True` by default."""
    early_data: bool
    """Whether a QUIC connection that resumes a session sends calls as 0-RTT early data, a round
    trip before its handshake completes, when the server accepts it; `False` by default. Anyone on
    the path can replay early data, so only the calls of methods with the `early_data` method
    option go early, and only unary and server-streaming ones without datagram messages, message
    streams or priority updates; the others wait for the handshake. A resumed connection counts
    as ready once it can send early, so it skips the race with QMux over TLS; when its handshake
    does not complete within `connect_timeout`, it fails with its calls, and the next connection
    starts afresh, without the session, racing QMux. When the server rejects early data, aioquic
    sends it again
    once the handshake completes: the server never saw it. Early data is not forward secret, and
    that includes the connection metadata. QMux over TLS never sends early data."""
    validator: Validator
    """Checks every request message before it is sent, such as
    `trevrpc.protovalidate.RequestValidator()` for `buf.validate` rules. A request it rejects is not
    sent: a unary or server-streaming call fails, and `send()` of a client-streaming or
    bidirectional call raises while the call goes on. None by default."""


def parse_address(address: str) -> tuple[str, int]:
    """Splits `host:port` or `[ipv6]:port`."""
    host, sep, port = address.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise TrevRpcError(Code.INVALID_ARGUMENT, f"address {address!r} is not host:port")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    elif ":" in host:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"address {address!r}: put an IPv6 host in brackets"
        )
    return host, int(port)


class Channel:
    """A connection to one server, opened when first needed and again after it fails: native QUIC,
    with QMux over TLS as the fallback for networks that block UDP. A call never moves between
    connections: one that was running when its connection failed fails too.

    Generated clients take a channel; its `unary`, `server_stream`, `client_stream` and
    `bidi_stream` methods are what they call. Use it as an `async with` block, or call `close()`.
    """

    def __init__(self, address: str, /, **options: Unpack[ChannelOptions]) -> None:
        """Creates a channel to `address`, the server's `host:port`; it connects at the first
        call. See `ChannelOptions` for the options."""
        self._host, self._port = parse_address(address)
        self._server_name = options.get("server_name") or self._host
        self._ca = options.get("ca")
        self._cadata = options.get("cadata")
        self._verify = options.get("verify", True)
        self.max_frame_size = options.get("max_frame_size", DEFAULT_MAX_FRAME_SIZE)
        self._connect_timeout = options.get("connect_timeout", DEFAULT_CONNECT_TIMEOUT)
        self._idle_timeout = options.get("idle_timeout", DEFAULT_IDLE_TIMEOUT)
        tcp_user_timeout = options.get("tcp_user_timeout")
        if tcp_user_timeout is not None and not (
            math.isfinite(tcp_user_timeout) and tcp_user_timeout >= 0
        ):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT,
                f"tcp_user_timeout {tcp_user_timeout!r} is not a number of seconds",
            )
        self._tcp_user_timeout = (
            self._idle_timeout if tcp_user_timeout is None else tcp_user_timeout
        )
        self._policy = options.get("transport", "auto")
        if self._policy not in ("auto", "quic", "tcp"):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, f"transport {self._policy!r} is not auto, quic or tcp"
            )
        tcp_address = options.get("tcp_address")
        self._tcp_host, self._tcp_port = (
            parse_address(tcp_address) if tcp_address else (self._host, self._port)
        )
        self._fallback_delay = options.get("fallback_delay", DEFAULT_FALLBACK_DELAY)
        self._reprobe_interval = options.get("reprobe_interval", DEFAULT_REPROBE_INTERVAL)
        self.compression = options.get("compression") or Compression()
        memory = options.get("stream_compression_memory", 0) or DEFAULT_STREAM_COMPRESSION_MEMORY
        self.stream_budget = (
            StreamBudget(memory, fields=options.get("field_compression", True))
            if memory > 0
            else None
        )
        self.connection_metadata = ConnectionMetadataSource(options.get("connection_metadata"))
        validator = options.get("validator")
        self.validator = MessageValidator(validator) if validator is not None else None
        self._early_data = options.get("early_data", False)
        self._session_ticket: tls.SessionTicket | None = None
        """The newest session ticket a QUIC connection got, which the next one resumes, once."""
        self._quic_failed_at: float | None = None
        """When QMux last won a race, while reconnects skip QUIC."""
        self._connection: _Connection | None = None
        self._dialing: asyncio.Task[_Connection] | None = None
        self._closed = False

    @property
    def transport(self) -> Transport | None:
        """The transport of the current connection, or `None` while there is none."""
        connection = self._connection
        return connection.kind if connection is not None and connection.is_open else None

    def connection_stats(self) -> ConnectionStats | None:
        """A snapshot of the stats of the current connection, read now: its round-trip time,
        congestion window and loss, as the client sees them (see `ConnectionStats`), or `None`
        while there is none. It reads a few attributes, or makes one getsockopt call over QMux, so
        it is cheap enough to call for every message."""
        connection = self._connection
        if connection is None or not connection.is_open:
            return None
        return connection.connection_stats()

    def set_connection_metadata(self, metadata: MetadataInput | None) -> None:
        """Replaces the channel's connection metadata, for example when a token is refreshed;
        empty metadata removes it. Calls that start afterwards carry the new set, which each
        connection offers until its server confirms it, and calls in flight keep theirs. Raises an
        `INVALID_ARGUMENT` `TrevRpcError` for metadata that breaks the limits of request
        metadata."""
        self.connection_metadata.set(metadata)

    async def connect(self) -> None:
        """Connects now instead of at the first call; raises an `UNAVAILABLE` `TrevRpcError` if
        the server cannot be reached."""
        await self._connected()

    async def close(self) -> None:
        """Closes the connection; calls still running fail with `CANCELLED`."""
        self._closed = True
        if self._dialing is not None:
            self._dialing.cancel()
            self._dialing = None
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def _connected(self) -> _Connection:
        if self._closed:
            raise TrevRpcError(Code.CANCELLED, "channel closed")
        connection = self._connection
        if connection is not None and connection.is_open:
            return connection
        if self._dialing is None:
            self._dialing = asyncio.get_running_loop().create_task(self._dial())
        dialing = self._dialing
        try:
            return await asyncio.shield(dialing)
        finally:
            if self._dialing is dialing and dialing.done():
                self._dialing = None

    async def _dial(self) -> _Connection:
        loop = asyncio.get_running_loop()
        if self._policy == "quic":
            connection = await self._attempt(self._dial_quic, self._host, self._port)
        elif self._policy == "tcp" or (
            self._quic_failed_at is not None
            and loop.time() - self._quic_failed_at < self._reprobe_interval
        ):
            connection = await self._attempt(self._dial_qmux, self._tcp_host, self._tcp_port)
        else:
            connection = await self._race()
            self._quic_failed_at = loop.time() if connection.kind == "qmux" else None
        if self._closed:
            connection.close()
            raise TrevRpcError(Code.CANCELLED, "channel closed")
        self._connection = connection
        return connection

    async def _race(self) -> _Connection:
        """Connects over QUIC and, when it has not connected within the fallback delay or has
        failed, over QMux over TLS at the same time. The first to connect wins and the other is
        closed."""
        loop = asyncio.get_running_loop()
        quic = loop.create_task(self._attempt(self._dial_quic, self._host, self._port))
        qmux: asyncio.Task[_Connection] | None = None
        pending: set[asyncio.Task[_Connection]] = {quic}
        errors: list[str] = []
        try:
            done, _ = await asyncio.wait(pending, timeout=self._fallback_delay)
            while True:
                for task in done:
                    pending.discard(task)
                    error = task.exception()
                    if error is None:
                        return task.result()
                    errors.append(str(error))
                if qmux is None:
                    qmux = loop.create_task(
                        self._attempt(self._dial_qmux, self._tcp_host, self._tcp_port)
                    )
                    pending.add(qmux)
                if not pending:
                    raise TrevRpcError(
                        Code.UNAVAILABLE, "transport unavailable: " + "; ".join(errors)
                    )
                done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in pending:
                task.cancel()
                task.add_done_callback(_close_abandoned)

    async def _attempt(
        self, dial: Callable[[str, int], Awaitable[_Connection]], host: str, port: int
    ) -> _Connection:
        """One connection attempt, bounded by the connect timeout."""
        try:
            async with asyncio.timeout(self._connect_timeout):
                return await dial(host, port)
        except TimeoutError:
            raise TrevRpcError(
                Code.UNAVAILABLE,
                f"transport unavailable: no connection to {host}:{port} within "
                f"{self._connect_timeout:g}s",
            ) from None
        except TrevRpcError:
            raise
        except OSError as error:
            raise TrevRpcError(Code.UNAVAILABLE, f"transport unavailable: {error}") from error

    async def _dial_quic(self, host: str, port: int) -> _Connection:
        # A ticket resumes one connection: the server sends the next ones new tickets.
        ticket, self._session_ticket = self._session_ticket, None
        return await QuicTransport.connect(
            host,
            port,
            server_name=self._server_name,
            cafile=self._ca,
            cadata=self._cadata,
            verify=self._verify,
            max_frame_size=self.max_frame_size,
            idle_timeout=self._idle_timeout,
            session_ticket=ticket,
            session_ticket_handler=self._keep_session_ticket,
            early_data=self._early_data,
            handshake_timeout=self._connect_timeout,
        )

    def _keep_session_ticket(self, ticket: tls.SessionTicket) -> None:
        self._session_ticket = ticket

    async def _dial_qmux(self, host: str, port: int) -> _Connection:
        return await QMuxSession.connect(
            host,
            port,
            server_name=self._server_name,
            cafile=self._ca,
            cadata=self._cadata,
            verify=self._verify,
            max_frame_size=self.max_frame_size,
            idle_timeout=self._idle_timeout,
            tcp_user_timeout=self._tcp_user_timeout,
        )

    async def open_stream(
        self, max_frame_size: int, priority: RpcPriority | None = None, *, early: bool = False
    ) -> Stream:
        """Opens a stream for a call of `priority` on the current connection. A connection that
        sends early data opens it before its handshake completes only for a call that may go as
        early data (`early`)."""
        connection = await self._connected()
        return await connection.open_stream(max_frame_size, priority, early=early)

    # Calls, which generated clients make

    async def unary[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], request: Req, /, **options: Unpack[CallOptions]
    ) -> Resp:
        """Sends one request and returns the response."""
        _check_kind(method, MethodKind.UNARY)
        return await unary_call(self, method, request, options)

    def server_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], request: Req, /, **options: Unpack[CallOptions]
    ) -> ResponseStream[Resp]:
        """Sends one request and returns the stream of responses."""
        _check_kind(method, MethodKind.SERVER_STREAMING)
        return ResponseStream(_StreamingCall(self, method, options, request))

    def client_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], /, **options: Unpack[CallOptions]
    ) -> ClientStreamingCall[Req, Resp]:
        """Starts a call that sends a stream of requests and receives one response."""
        _check_kind(method, MethodKind.CLIENT_STREAMING)
        return ClientStreamingCall(_StreamingCall(self, method, options, None))

    def bidi_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], /, **options: Unpack[CallOptions]
    ) -> BidiStreamingCall[Req, Resp]:
        """Starts a call that sends and receives streams of messages."""
        _check_kind(method, MethodKind.BIDI_STREAMING)
        return BidiStreamingCall(_StreamingCall(self, method, options, None))


def _close_abandoned(task: asyncio.Task[_Connection]) -> None:
    """Closes what a losing attempt connected after the race was decided."""
    if not task.cancelled() and task.exception() is None:
        task.result().close()


def _check_kind(method: Method[Any, Any], kind: MethodKind) -> None:
    if method.kind != kind:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"{method.path} is {method.kind.name}, not {kind.name}"
        )


async def connect(address: str, /, **options: Unpack[ChannelOptions]) -> Channel:
    """Creates a channel to `address` and connects it; see `ChannelOptions` for the options."""
    channel = Channel(address, **options)
    try:
        await channel.connect()
    except BaseException:
        await channel.close()
        raise
    return channel
