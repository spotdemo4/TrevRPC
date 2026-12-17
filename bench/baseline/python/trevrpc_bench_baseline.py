"""trevrpc-bench-baseline-python: the grpcio and connect-py baselines of TrevRPC's load benchmarks.

`bench --transport grpc|connect` is a load client with the flags and JSON line of the Go
baseline's (see README.md), over grpcio's asyncio API or connect-py's async client, each with its
library's defaults. It has no server: like TrevRPC's Python client, it runs against the Go
baseline's.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import socket
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from pathlib import Path
from typing import cast

import grpc
from connectrpc.compression import Compression
from connectrpc.compression.gzip import GzipCompression
from connectrpc.compression.zstd import ZstdCompression
from gen import interop_pb2, interop_pb2_grpc
from gen.interop_connect import EchoClient
from gen.interop_pb import EchoRequest, EchoResponse
from pyqwest import Client, HTTPTransport

from bench import (
    CONNECT_TIMEOUT,
    PAD_KEY,
    PROGRAM,
    ZSTD_LEVEL,
    BenchError,
    Config,
    Response,
    Transport,
    parse_args,
    run_bench,
)

USAGE = f"usage: {PROGRAM} bench [flags]"
# grpcio's compression of each --compression mode; the channel compresses every request with it,
# and the Go server answers with the request's.
GRPC_COMPRESSIONS = {"none": grpc.Compression.NoCompression, "gzip": grpc.Compression.Gzip}


type GrpcBidiCall = grpc.aio.StreamStreamCall[interop_pb2.EchoRequest, interop_pb2.EchoResponse]


class GrpcBidi:
    def __init__(self, call: GrpcBidiCall) -> None:
        self.call: GrpcBidiCall = call

    async def receive(self) -> Response | None:
        response = await self.call.read()
        if response is grpc.aio.EOF:
            return None
        return cast(Response, response)

    async def cancel(self) -> None:
        _ = self.call.cancel()


class GrpcTransport:
    """grpcio's asyncio channel, which multiplexes every call over one HTTP/2 connection."""

    def __init__(self, channel: grpc.aio.Channel, metadata: tuple[tuple[str, str], ...] | None):
        self.channel: grpc.aio.Channel = channel
        self.stub: interop_pb2_grpc.EchoStub = interop_pb2_grpc.EchoStub(channel)
        self.metadata: tuple[tuple[str, str], ...] | None = metadata

    def request(self, message: str, count: int = 0) -> object:
        return interop_pb2.EchoRequest(message=message, count=count)

    async def unary(self, request: object) -> Response:
        return cast(Response, await self.stub.Unary(request, metadata=self.metadata))

    def server_stream(self, request: object) -> AsyncIterator[Response]:
        return aiter(self.stub.ServerStream(request, metadata=self.metadata))

    async def client_stream(self, requests: AsyncIterator[object]) -> Response:
        return cast(Response, await self.stub.ClientStream(requests, metadata=self.metadata))

    def bidi(self, requests: AsyncIterator[object]) -> GrpcBidi:
        return GrpcBidi(self.stub.Bidi(requests, metadata=self.metadata))

    async def close(self) -> None:
        await self.channel.close()


async def dial_grpc(config: Config, ca: bytes) -> GrpcTransport:
    """Connects grpcio's channel, with its defaults but the TLS server name, and waits until its
    connection is established. Like the Go baseline, it says it could not connect when the
    connection fails, which run.py runs a cell again on."""
    channel = grpc.aio.secure_channel(
        config.addr,
        grpc.ssl_channel_credentials(root_certificates=ca),
        options=[("grpc.ssl_target_name_override", config.server_name)],
        compression=GRPC_COMPRESSIONS[config.compression],
    )
    ready = grpc.ChannelConnectivity.READY
    failed = (grpc.ChannelConnectivity.TRANSIENT_FAILURE, grpc.ChannelConnectivity.SHUTDOWN)
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            while (state := channel.get_state(try_to_connect=True)) != ready:
                if state in failed:
                    raise BenchError(f"could not connect to {config.addr}: {state.name}")
                await channel.wait_for_state_change(state)
    except BaseException as exc:
        await channel.close()
        if isinstance(exc, TimeoutError):
            raise BenchError(f"could not connect to {config.addr}: timed out") from exc
        raise
    pad = (((PAD_KEY, "x" * config.metadata_size),)) if config.metadata_size else None
    return GrpcTransport(channel, pad)


class ConnectBidi:
    def __init__(self, responses: AsyncIterator[EchoResponse]) -> None:
        self.responses: AsyncIterator[EchoResponse] = responses

    async def receive(self) -> Response | None:
        try:
            return await anext(self.responses)
        except StopAsyncIteration:
            return None

    async def cancel(self) -> None:
        if isinstance(self.responses, AsyncGenerator):
            await self.responses.aclose()


class ConnectTransport:
    """connect-py's async client on the Connect protocol, over pyqwest's HTTP client, which
    negotiates HTTP/2 with ALPN and multiplexes every call over one connection."""

    def __init__(
        self, client: EchoClient, http: HTTPTransport, headers: dict[str, str] | None
    ) -> None:
        self.client: EchoClient = client
        self.http: HTTPTransport = http
        self.headers: dict[str, str] | None = headers

    def request(self, message: str, count: int = 0) -> object:
        return EchoRequest(message=message, count=count)

    async def unary(self, request: object) -> Response:
        return await self.client.unary(cast(EchoRequest, request), headers=self.headers)

    def server_stream(self, request: object) -> AsyncIterator[Response]:
        return self.client.server_stream(cast(EchoRequest, request), headers=self.headers)

    async def client_stream(self, requests: AsyncIterator[object]) -> Response:
        stream = cast(AsyncIterator[EchoRequest], requests)
        return await self.client.client_stream(stream, headers=self.headers)

    def bidi(self, requests: AsyncIterator[object]) -> ConnectBidi:
        stream = cast(AsyncIterator[EchoRequest], requests)
        return ConnectBidi(self.client.bidi(stream, headers=self.headers))

    async def close(self) -> None:
        await self.client.close()
        await self.http.aclose()


def connect_compression(mode: str) -> Compression | None:
    match mode:
        case "gzip":
            return GzipCompression()
        case "zstd":
            return ZstdCompression(level=ZSTD_LEVEL)
        case _:
            return None


async def dial_connect(config: Config, ca: bytes) -> ConnectTransport:
    """Connects connect-py's client, with its defaults but the CA, the TLS server name and the
    compression, and makes one call, which establishes the connection the workers share.
    Without --compression it compresses nothing: connect-py otherwise gzips every request and
    accepts gzipped responses, which the Go server would then send."""
    host, _, port = config.addr.rpartition(":")
    host = host.strip("[]")
    overrides: dict[str, list[str]] = {}
    if host != config.server_name:
        try:
            _ = ipaddress.ip_address(host)
            overrides[config.server_name] = [host]
        except ValueError:
            infos = socket.getaddrinfo(host, int(port), type=socket.SOCK_STREAM)
            overrides[config.server_name] = [str(info[4][0]) for info in infos]
    http = HTTPTransport(
        tls_ca_cert=ca, dns_overrides=overrides or None, connect_timeout=CONNECT_TIMEOUT
    )
    compression = connect_compression(config.compression)
    client = EchoClient(
        f"https://{config.server_name}:{port}",
        http_client=Client(http),
        accept_compression=() if compression is None else (compression,),
        send_compression=compression,
    )
    headers: dict[str, str] | None = None
    if config.metadata_size:
        headers = {PAD_KEY: "x" * config.metadata_size}
    transport = ConnectTransport(client, http, headers)
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            _ = await client.unary(EchoRequest())
    except Exception as exc:
        await transport.close()
        raise BenchError(f"could not connect to {config.addr}: {exc!r}") from exc
    return transport


async def dial(config: Config) -> Transport:
    ca = Path(config.ca).read_bytes()
    if config.transport == "connect":
        return await dial_connect(config, ca)
    return await dial_grpc(config, ca)


def main(argv: Sequence[str]) -> int:
    if not argv or argv[0] != "bench":
        print(USAGE, file=sys.stderr)
        return 1
    config = parse_args(argv[1:])
    try:
        line = asyncio.run(run_bench(config, dial))
    except (BenchError, OSError) as exc:
        print(f"{PROGRAM}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(line, separators=(",", ":")), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
