# Go Guide

The Go runtime serves native QUIC, HTTP/3 and WebTransport on one UDP port and every [TCP fallback](TCP-Fallback.md) on one TCP port, and its native QUIC clients fall back to QMux over TLS when UDP is blocked. It is pure Go, built on [quic-go](https://github.com/quic-go/quic-go), [webtransport-go](https://github.com/quic-go/webtransport-go), and [coder/websocket](https://github.com/coder/websocket), with an in-tree QMux implementation, the [`qmux`](#packages) module, which is published on its own for applications other than TrevRPC.

| Role   | Protocols                                                                                                                                                                                                                                      |
| ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Client | Native QUIC (ALPN `trevrpc/1`), falling back to QMux over TLS (ALPN `qmux-02.trevrpc-1`) when UDP is blocked. Browsers and Android use their own runtimes.                                                                                     |
| Server | Native QUIC and QMux over TLS always. Ordinary HTTP (`POST /trevrpc`, over HTTP/3 and HTTP/2) and browser sessions (WebTransport and QMux over WebSocket, at `/trevrpc`) when enabled in `ServerOptions`. See [TCP Fallback](TCP-Fallback.md). |

The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; see [Releases](Current-Limitations.md#releases).

## Packages

| Package                                                                                                                  | Install                                                                       | Purpose                                                                                                        |
| ------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| [`trev.zip/llc/trevrpc/trevrpc-go`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go)                                  | `go get trev.zip/llc/trevrpc/trevrpc-go`                                      | Client and server runtime                                                                                      |
| [`…/trevrpc-go/cmd/protoc-gen-trevrpc-go`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go) | `go install trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go@latest` | `protoc` plugin: service interfaces, clients and registration functions                                        |
| [`…/trevrpc-go/qmux`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go/qmux)                                           | `go get trev.zip/llc/trevrpc/trevrpc-go/qmux`                                 | Standalone [QMux](TCP-Fallback.md) (draft-ietf-quic-qmux-02): QUIC streams and datagrams over TLS or WebSocket |
| [`…/trevrpc-go/ratelimit`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go/ratelimit)                                 | part of the runtime module                                                    | [Rate-limit interceptor](#rate-limiting)                                                                       |
| [`…/trevrpc-go/oteltrevrpc`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go/oteltrevrpc)                             | `go get trev.zip/llc/trevrpc/trevrpc-go/oteltrevrpc`                          | [OpenTelemetry](#opentelemetry) metrics and tracing                                                            |
| [`…/trevrpc-go/protovalidatetrevrpc`](https://pkg.go.dev/trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc)           | `go get trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc`                 | [protovalidate](#request-validation) request validation                                                        |

The `trevrpc-go` Nix package provides the plugin: `nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-go`. Complete examples live in [`trevrpc-go/examples`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-go/examples) (`greeter_server` and `greeter_client`).

## Generated Code

`protoc-gen-trevrpc-go` generates, for each service:

- A `{Service}Server` interface.
- A `{Service}Client` with typed methods taking variadic `trevrpc.CallOption`s, created by `New{Service}Client(transport, defaultOptions...)`.
- `Register{Service}Server(*trevrpc.Server, impl)`.
- A `{Service}_{Method}_FullMethodName` constant per method, holding its full path `/package.Service/Method`.

Each RPC has exactly one client method, whatever the shape:

| Shape            | Client method                                                                  |
| ---------------- | ------------------------------------------------------------------------------ |
| Unary            | `(ctx, *Req, ...CallOption) (*Res, error)`                                     |
| Client streaming | `(ctx, ...CallOption) (trevrpc.ClientStreamingCall[*Req, *Res], error)`        |
| Server streaming | `(ctx, *Req, ...CallOption) (trevrpc.ServerStreamingCall[*Res], error)`        |
| Bidirectional    | `(ctx, ...CallOption) (trevrpc.BidirectionalStreamingCall[*Req, *Res], error)` |

To send an existing sequence of requests on a streaming call, loop over `Send`. See [Response metadata](#response-metadata) for reading metadata from responses.

Server methods take and return plain messages; response metadata is set through the context (see below):

| Shape            | Server method                                                                         |
| ---------------- | ------------------------------------------------------------------------------------- |
| Unary            | `(context.Context, *Req) (*Res, error)`                                               |
| Client streaming | `(context.Context, trevrpc.MessageStream[*Req]) (*Res, error)`                        |
| Server streaming | `(context.Context, *Req) (trevrpc.MessageStream[*Res], error)`                        |
| Bidirectional    | `(context.Context, trevrpc.MessageStream[*Req]) (trevrpc.MessageStream[*Res], error)` |

### Method paths

Generated code calls the generic functions `trevrpc.Unary`, `ServerStreaming`, `ClientStreaming` and `BidirectionalStreaming` on the client and `trevrpc.RegisterUnary`, `RegisterServerStreaming`, `RegisterClientStreaming` and `RegisterBidirectionalStreaming` on the server, and you can call them directly. Each identifies the method by its full path, `/package.Service/Method`, such as the generated constant `greeter.Greeter_SayHello_FullMethodName`:

```go
reply, err := trevrpc.Unary(ctx, channel, "/example.greeter.Greeter/SayHello",
	&greeter.HelloRequest{Name: "TrevRPC"}, func() *greeter.HelloReply { return &greeter.HelloReply{} })

trevrpc.RegisterUnary(server, "/example.greeter.Greeter/SayHello",
	func() *greeter.HelloRequest { return &greeter.HelloRequest{} },
	func(ctx context.Context, r *greeter.HelloRequest) (*greeter.HelloReply, error) { /* ... */ })
```

`Register*` panics if the path is not exactly `/<service>/<method>` with both parts non-empty. The server answers a request whose path is malformed with `InvalidArgument`, and a well-formed path without a handler with `Unimplemented`.

## Server

```go
type greeterService struct{}

func (greeterService) SayHello(ctx context.Context, r *greeter.HelloRequest) (*greeter.HelloReply, error) {
	// Optional trailing metadata, sent with the final status.
	if err := trevrpc.SetResponseMetadata(ctx, "greeting-language", []byte("en")); err != nil {
		return nil, err
	}
	return &greeter.HelloReply{Message: "hello, " + r.Name}, nil
}

// LotsOfReplies returns any stream whose Recv yields replies and then io.EOF.
func (greeterService) LotsOfReplies(_ context.Context, r *greeter.HelloRequest) (trevrpc.MessageStream[*greeter.HelloReply], error) {
	return trevrpc.StreamOf(
		&greeter.HelloReply{Message: "hello, " + r.Name},
		&greeter.HelloReply{Message: "welcome to TrevRPC"},
	), nil
}

func (greeterService) LotsOfGreetings(_ context.Context, requests trevrpc.MessageStream[*greeter.HelloRequest]) (*greeter.HelloReply, error) {
	var names []string
	for request, err := range trevrpc.Messages(requests) {
		if err != nil {
			return nil, err
		}
		names = append(names, request.Name)
	}
	return &greeter.HelloReply{Message: "hello, " + strings.Join(names, ", ")}, nil
}

// BidiHello returns a stream whose Recv reads from requests; see examples/greeter_server.
```

Streaming handlers return any `trevrpc.MessageStream`; `trevrpc.StreamOf(replies...)` and `trevrpc.StreamFromSeq(seq)` build one (see [Streams](#streams)). Handlers set response metadata through their context. `trevrpc.SetResponseHeader(ctx, key, value)` adds a response header, sent before the first response message as soon as the handler returns. `trevrpc.SetResponseMetadata(ctx, key, value)` adds trailing metadata, sent with the final OK status: when a unary or client-streaming handler returns, or when a streaming handler's response stream ends, so the stream may still set it before its `Recv` returns `io.EOF`. Keys are normalized with `trevrpc.NormalizeMetadataKey` and validated; setting a header after the handler has returned, or metadata after the final status, fails. A failed call sends the `Metadata` of its `*trevrpc.Status` instead.

Configure and start the server:

```go
server := trevrpc.NewServer()
options := server.Options()
options.EnableHTTP = true          // POST /trevrpc over HTTP/3 and HTTP/2, for Android / Cronet
options.EnableWebTransport = true  // /trevrpc, for browsers: WebTransport and QMux over WebSocket
// Pages served by this server, and a development server's.
options.WebTransportAdmission = trevrpc.SameOriginAdmission("http://localhost:3000")
server.SetOptions(options)
server.SetAuthorizer(trevrpc.BearerAuthorizer(token))
greeter.RegisterGreeterServer(server, greeterService{})

listener, err := trevrpc.Listen("0.0.0.0:50051", server, trevrpc.ListenOptions{
	TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}},
})
if err != nil {
	return err
}
defer listener.Close()
return listener.Serve(ctx) // nil after ctx is cancelled and handlers drain
```

- `Listen` binds one UDP socket, and by default one TCP socket, and freezes the server's configuration. Mutating a `Server` after first use panics (`ErrServerFrozen`).
- `ListenOptions.TLSConfig` must provide a certificate. It is cloned and `NextProtos` is set from the enabled protocols (for both the UDP and the TCP listener). `ListenOptions.QUICConfig` is optional; flow-control windows and stream limits are capped by the server limits, and 0-RTT is accepted only with `ListenOptions.EarlyData` (see [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt)).
- For local development, `trevrpc.NewDevelopmentCertificate(hosts...)` generates a rotating self-signed certificate that browsers trust by hash: set it as `ServerOptions.DevelopmentCertificate` (leave `ListenOptions.TLSConfig` nil): `Listen` presents it, and the server publishes its hashes at `HTTPPath + "/certificate-hashes"` over every HTTP version it serves, which the browser client fetches with `fetchServerCertificateHashes: true`. Without one, that path answers 404 rather than reaching `HTTPFallback`. As an `http.Handler`, the certificate answers the same hashes elsewhere. See [Development certificates](WebTransport.md#development-certificates).
- Cancelling the context passed to `Serve`, or calling `Close`, cancels in-flight RPCs and waits up to `GracefulShutdownTimeout` for handlers to return. Within that bound, an HTTP/2 connection can hold shutdown for a second after its RPCs end: net/http sends GOAWAY and waits that long for the client to close the connection. Cronet closes it at once; other clients, such as Go's, may not.
- The contexts of handlers, interceptors and authorizers carry the values of the context passed to `Serve`, such as a logger, but not its cancellation.
- Handlers can read request details with `trevrpc.HandlerContextFromContext(ctx)` and `trevrpc.RequestMetadataFromContext(ctx)`. The metadata map is the call's own, but values that came from [connection metadata](Protocol-and-Wire-Format.md#connection-metadata) are shared with the connection's other calls, so that they are not copied for every call: replace such a value instead of changing its bytes in place, or change a copy from `Metadata.Clone()`.
- To call a handler directly, as a unit test does, `trevrpc.NewHandlerContext(ctx, trevrpc.HandlerContext{FullMethod: "/example.auth.Auth/Logout", Metadata: trevrpc.Metadata{"authorization": []byte("Bearer abc")}})` returns a context that carries that call: `HandlerContextFromContext` and `RequestMetadataFromContext` return it, with the metadata keys normalized and the values copied, and `FullMethod` derived from `Service` and `Method` or the other way round. `SetResponseHeader` and `SetResponseMetadata` record into it, and `trevrpc.ResponseHeadersFromContext(ctx)` and `trevrpc.ResponseMetadataFromContext(ctx)` return copies of what was set. On a served call they return what the handler set too, also after it has been sent, so an interceptor's finish function can read them.
- A handler's context ends with its call: it is canceled when the call's deadline passes, the client cancels, or the server shuts down, and otherwise when the handler is done with it: when a unary handler returns, and when a streaming call's response ends, before the server closes the handler's response stream. Work a handler leaves behind that watches `ctx` stops then.
- An `Authorizer` receives the `HandlerContext` (`FullMethod` such as `/example.greeter.Greeter/SayHello`, its `Service` and `Method` parts, kind, the method's `MethodDescriptor`, request metadata, `RemoteAddr`, `Transport` and `EarlyData`) before route lookup; it does not see the request body. It runs again when a client replays a call the server refused for [optimistic stream compression](Protocol-and-Wire-Format.md#optimistic-stream-compression), so it must have no side effects.
- `Authorize(ctx, info)` returns the context the call continues with, and an error when the call is not authorized. The context must be `ctx` or derive from it, as an interceptor's must (an authorizer with nothing to pass on returns `ctx`), and it is ignored when the error is not nil. An authorizer can pass on what it verified, such as the user a session lookup found, to interceptors and the handler without a second lookup. A replayed call is authorized again, and its handler gets the context of that second authorization.
- `AuthorizerFunc` adapts a function to an `Authorizer`, and `ChainAuthorizers(a, b, ...)` runs several in order, passing each authorizer's context on to the next and returning the first error. `BearerAuthorizer(token)` accepts one fixed token; for tokens that vary, such as per-user sessions, `BearerToken(info.Metadata)` parses `authorization: Bearer <token>` (RFC 6750: a case-insensitive scheme, then one or more spaces, then a `b64token`) and returns `Unauthenticated` with "missing bearer token" or "malformed bearer token" otherwise. A client builds that metadata with `trevrpc.BearerMetadata(token)` (see [Connection metadata](#connection-metadata)).

```go
type userKey struct{}

server.SetAuthorizer(trevrpc.AuthorizerFunc(func(ctx context.Context, info trevrpc.HandlerContext) (context.Context, error) {
	token, err := trevrpc.BearerToken(info.Metadata)
	if err != nil {
		return nil, err
	}
	user, err := sessions.Lookup(ctx, token) // a *trevrpc.Status, such as trevrpc.Unauthenticated
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, userKey{}, user), nil
}))
// In a handler: user := ctx.Value(userKey{}).(*User)
```

- `SetInterceptors` installs `Interceptor`s that run in order around every handler, after authorization, route lookup and stream compression negotiation, so once per handler invocation. `Intercept(ctx, info)` returns the context the handler gets (derived from `ctx`), a function the server calls once with the call's `RPCFinished` when it ends (a streaming call when its response stream ends), or nil, and an error that ends the call instead of the handler. The finish functions run innermost first. Interceptors suit per-call tracing spans, logging, and [rate limits](#rate-limiting); they do not see messages. The call's deadline applies to them as to the handler, and `InterceptorFunc` adapts a function.

```go
server.SetInterceptors(trevrpc.InterceptorFunc(func(ctx context.Context, info trevrpc.HandlerContext) (context.Context, func(trevrpc.RPCFinished), error) {
	ctx, span := tracer.Start(ctx, info.FullMethod)
	return ctx, func(finished trevrpc.RPCFinished) {
		span.SetAttributes(attribute.String("rpc.code", finished.Code.String()))
		if finished.Err != nil {
			slog.ErrorContext(ctx, "request error", "method", info.FullMethod, "code", finished.Code, "error", finished.Err)
		}
		span.End()
	}, nil
}))
```

- `RPCFinished.Err` is the error the call ended with, nil when it succeeded: what the handler, an interceptor, the authorizer or a request or response stream returned, or the error of a panic, as the server saw it. It is the cause _before_ redaction (see [Statuses and Errors](#statuses-and-errors)): a caller whose handler failed with a database error is told `Internal: internal server error`, and `Err` is the database error. It stays on the server and is never sent, so log it or record it on a span, but do not return it. The same event reaches `Metrics.RPCFinished`, so a metrics implementation can use it too, but it should not label measurements with it. A call the server ends for another reason, such as an unknown method or a deadline, has a `*Status` as `Err`.
- A call is reported to the finish functions and `Metrics.RPCFinished` once its response was written. A response that could not be written is reported as `Cancelled`, `DeadlineExceeded` or `ResourceExhausted` with the write error as `Err`, not as the handler's result. Response writes are bounded by the call's deadline plus 500 ms, so a client that stops reading cannot hold the call and its slots past it. A response message, HEADERS or ANSWER over the frame limit ends the call with a `ResourceExhausted` STATUS and an `invalid_response` diagnostic. A request stream that failed returns the same error from every later `Recv`, never `io.EOF`.
- `HandlerContext.MethodDescriptor` is the protobuf `protoreflect.MethodDescriptor` of the method, so authorizers, interceptors and handlers read per-method policy from the options the application defines on its methods, instead of keeping lists of full method names that the server and the clients must agree on. The generated `Register…Server` functions pass it with `trevrpc.RouteMethodDescriptor`, looked up once at registration in the file descriptor that `protoc-gen-go` embeds (registering panics if a descriptor does not describe the route's method). It is nil for a route registered by hand without that option and for a method the server does not have. An authorizer runs before the route lookup, which keeps callers from probing which methods exist, and gets the descriptor when the method exists and nil otherwise, so it treats an unknown method like any other call that needs a session and the caller's answer does not change. A "public method" option replaces a list of methods that need no session:

```proto
extend google.protobuf.MethodOptions { bool public = 50001; }

service AuthService {
  rpc Login(LoginRequest) returns (LoginResponse) { option (auth.v1.public) = true; }
  rpc Logout(LogoutRequest) returns (LogoutResponse);
}
```

```go
server.SetAuthorizer(trevrpc.AuthorizerFunc(func(ctx context.Context, info trevrpc.HandlerContext) (context.Context, error) {
	if info.MethodDescriptor != nil {
		if public, _ := proto.GetExtension(info.MethodDescriptor.Options(), authv1.E_Public).(bool); public {
			return ctx, nil
		}
	}
	token, err := trevrpc.BearerToken(info.Metadata)
	if err != nil {
		return nil, err
	}
	return ctx, sessions.Verify(ctx, token)
}))
```

- `HandlerContext.RemoteAddr` is the client's `netip.AddrPort`: the UDP source address of a QUIC connection or the TCP peer address, unless it is a [trusted proxy](Operations-Limits-and-Security.md#client-addresses), whose PROXY header then names the client. IPv4 clients have IPv4 addresses on every transport, so the value works as a rate-limiting key.
- `HandlerContext.Transport` is the `trevrpc.TransportKind` the call arrived over: `TransportQUIC`, `TransportQMux`, `TransportHTTP3`, `TransportHTTP2`, `TransportWebTransport`, or `TransportWebSocket` (`"quic"`, `"qmux"`, `"http3"`, `"http2"`, `"webtransport"`, `"websocket"`). `Transport.TCPFallback()` reports whether it is one of the [TCP fallbacks](TCP-Fallback.md) (QMux over TLS, HTTP/2, or QMux over WebSocket).
- `HandlerContext.EarlyData` reports whether the call runs from [0-RTT early data](Connection-Lifecycle.md#tls-resumption-and-0-rtt), before the handshake of its connection completed, so that anyone on the path could have replayed it, from any source address: only the calls of routes with `RouteEarlyData` on a listener with `ListenOptions.EarlyData` run so, and every other call waits for the handshake.
- `HandlerContext.ConnectionStats()` reads a snapshot of the [stats of the call's connection](Connection-Lifecycle.md#connection-stats): its round-trip time, congestion window, and bytes and packets sent and lost. Each field is a method that also reports whether the transport knows it, as in `if rtt, ok := info.ConnectionStats().SmoothedRTT(); ok { ... }`. A context that `NewHandlerContext` built reports only its `Transport`.

### Admission

`HTTPAdmission` and `WebTransportAdmission` are `func(trevrpc.AdmissionRequest) bool`. `AdmissionRequest` has `Header` (a copy), `Path`, `Method`, `Authority`, `Origin`, `Secure`, `Proto`, and `RemoteAddr` (as `HandlerContext.RemoteAddr`). `Proto` is the HTTP version (`HTTP/3.0`, `HTTP/2.0`, or `HTTP/1.1`), and `Method` is `POST` for HTTP RPCs, `CONNECT` for WebTransport, and `GET` for a WebSocket upgrade.

- HTTP requests (HTTP/3 and HTTP/2) are admitted when `HTTPAdmission` is nil.
- **Browser sessions are rejected when `WebTransportAdmission` is nil.** That covers WebTransport and QMux over WebSocket. Set it whenever `EnableWebTransport` is true.
- `trevrpc.SameOriginAdmission(allowedOrigins...)` suits a server that serves its own web app. It admits requests without an `Origin` (not from a web page), pages from the server's own origin (`https://` and the request's `Authority`, or `http://` when the request is not `Secure`), and the listed origins, such as `http://localhost:3000` for a development server. Origins compare as browsers serialize them: case-insensitively, with a default port equal to none; the opaque origin `null` is never admitted. It panics on an allowed origin that is not `scheme://host[:port]`.

See [HTTP/3 and HTTP/2](HTTP3.md), [WebTransport](WebTransport.md), and [TCP Fallback](TCP-Fallback.md).

### Server options

`trevrpc.DefaultServerOptions()` lists the defaults; zero values fall back to them. See [Operations, Limits, and Security](Operations-Limits-and-Security.md#server-defaults) for the table.

| Field                                                                                    | Purpose                                                                                                                                                 |
| ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MaxFrameSize`, `MaxStreamMessages`, `MaxStreamBodySize`                                 | Frame and stream size limits (the stream limits are off unless positive)                                                                                |
| `MaxConcurrentConnections`, `MaxConcurrentStreamsPerConnection`, `MaxConcurrentRequests` | Concurrency limits                                                                                                                                      |
| `AddressValidationRate`, `ValidateAllAddresses`                                          | Retry connection attempts from unvalidated addresses above a rate per second, or always ([details](Operations-Limits-and-Security.md#client-addresses)) |
| `MaxConcurrentAdmissionCallbacks`                                                        | Bounds concurrent admission callbacks                                                                                                                   |
| `GracefulShutdownTimeout`, `InitialRequestTimeout`, `ConnectionIdleTimeout`              | Timeouts; the matching `Disable...` booleans turn them off                                                                                              |
| `StreamIdleTimeout`                                                                      | Ends a stream quiet for longer, when positive (off by default)                                                                                          |
| `EnableHTTP`, `HTTPPath`, `HTTPAdmission`                                                | Ordinary HTTP over HTTP/3 and HTTP/2 (path defaults to `/trevrpc`)                                                                                      |
| `EnableWebTransport`, `WebTransportAdmission`                                            | Browser sessions: WebTransport and QMux over WebSocket (served at `HTTPPath`)                                                                           |
| `HTTPFallback`                                                                           | An `http.Handler` for every other HTTP request ([details](HTTP3.md#serving-other-http-content))                                                         |
| `DisableMisdirectedRequestCheck`                                                         | Serves HTTP requests for another name than their connection's SNI instead of answering `421` ([details](HTTP3.md#misdirected-requests))                 |

### TCP listener

`Listen` also binds a TCP socket on the same host and the same port number as the UDP socket (with port `0` it retries until a port is free for both). It serves QMux over TLS always, HTTP/2 when `EnableHTTP` is set, and QMux over WebSocket when `EnableWebTransport` is set, dispatched on the TLS ALPN. `HTTPFallback` adds both HTTP/2 and HTTP/1.1. See [TCP Fallback](TCP-Fallback.md).

| `ListenOptions` field | Meaning                                                                                                                                                                                                                                                                                                                                          |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TCPAddr`             | TCP listen address; defaults to the listen host and the UDP port number                                                                                                                                                                                                                                                                          |
| `DisableTCP`          | Serve QUIC only                                                                                                                                                                                                                                                                                                                                  |
| `TLSHandshakeTimeout` | Bounds the TLS handshake on TCP and the QMux handshake or request headers after it (default 10 s)                                                                                                                                                                                                                                                |
| `TCPUserTimeout`      | How long data sent on a TCP connection may stay unacknowledged before the kernel drops the connection (`TCP_USER_TIMEOUT`, Linux only), so that a client that vanishes is let go; defaults to `ConnectionIdleTimeout`, and `DisableTCPUserTimeout` turns it off. MPTCP sockets refuse the option, so the listener uses plain TCP while it is set |
| `TrustedTCPProxies`   | `[]netip.Prefix` of TCP load balancers that send a PROXY v1 or v2 header ([details](Operations-Limits-and-Security.md#client-addresses))                                                                                                                                                                                                         |
| `TrustedUDPProxies`   | `[]netip.Prefix` of UDP load balancers that put a PROXY v2 header on every datagram ([details](Operations-Limits-and-Security.md#client-addresses))                                                                                                                                                                                              |
| `AltSvcPort`          | UDP port that HTTP/2 and HTTP/1.1 responses advertise in `Alt-Svc`; defaults to the UDP socket's port. Set it behind a proxy or NAT                                                                                                                                                                                                              |

`Listener.TCPAddr()` returns the TCP address, or nil when TCP is disabled. The TCP listener shares the connection limit, request limit, and graceful shutdown with the QUIC endpoint.

### Certificates from ACME

[`autocert`](https://pkg.go.dev/golang.org/x/crypto/acme/autocert) gets certificates from Let's Encrypt and answers the TLS-ALPN-01 challenge on the TCP listener. Pass its `TLSConfig()`, which lists `acme-tls/1`:

```go
manager := &autocert.Manager{
	Prompt:     autocert.AcceptTOS,
	HostPolicy: autocert.HostWhitelist("api.example.com"),
	Cache:      autocert.DirCache("/var/lib/trevrpc/acme"),
}
// UDP and TCP port 443: the certificate authority validates over TCP on 443.
listener, err := trevrpc.Listen(":443", server, trevrpc.ListenOptions{
	TLSConfig: manager.TLSConfig(),
})
```

`autocert` gets a certificate during the first handshake for a name, over QUIC or TCP, which waits for it. See [Certificates from ACME](Operations-Limits-and-Security.md#certificates-from-acme) for what the deployment needs.

## Client

```go
channel, err := trevrpc.Dial(ctx, "localhost:50051", trevrpc.DialOptions{
	TLSConfig: &tls.Config{RootCAs: roots, ServerName: "localhost"},
})
if err != nil {
	return err
}
defer channel.Close()

client := greeter.NewGreeterClient(channel, trevrpc.WithTimeout(5*time.Second))

// Unary
reply, err := client.SayHello(ctx, &greeter.HelloRequest{Name: "TrevRPC"})

// Server streaming
replies, err := client.LotsOfReplies(ctx, &greeter.HelloRequest{Name: "TrevRPC"})
for reply, err := range trevrpc.Messages(replies) {
	if err != nil {
		return err
	}
	fmt.Println(reply.Message)
}

// Client streaming
call, err := client.LotsOfGreetings(ctx)
call.Send(&greeter.HelloRequest{Name: "Alice"})
call.Send(&greeter.HelloRequest{Name: "Bob"})
reply, err = call.CloseAndRecv()

// Bidirectional streaming
bidi, err := client.BidiHello(ctx)
bidi.Send(&greeter.HelloRequest{Name: "Alice"})
r, err := bidi.Recv() // io.EOF after the final OK status
bidi.CloseSend()
bidi.Close()
```

Errors are omitted above for brevity.

If the server ends a client-streaming or bidirectional call while the client is still uploading, the next `Send` (and any `Send` blocked on flow control) returns promptly: with the server's status as the error when it is not `OK`, or `io.EOF` when the server finished successfully without reading every request. `CloseAndRecv` and `Recv` report the same outcome.

`Dial` returns a `*trevrpc.Channel` (a `trevrpc.Transport`). `DialOptions`:

| Field                | Meaning                                                                                                                                                                                                                        |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TLSConfig`          | Verifies the server; may supply a client certificate. Cloned; `NextProtos` is set per transport (`trevrpc/1` for QUIC, `qmux-02.trevrpc-1` for QMux). `ServerName` defaults to the dial host.                                  |
| `QUICConfig`         | Optional quic-go tuning such as `MaxIdleTimeout` and `KeepAlivePeriod`. Cloned; flow-control windows are capped to the frame size; 0-RTT is used only with `EarlyData`.                                                        |
| `MaxFrameSize`       | Largest frame in bytes (default 4 MiB).                                                                                                                                                                                        |
| `Transport`          | `TransportAuto` (default: QUIC with QMux over TLS as the fallback), `TransportQUICOnly`, or `TransportTCPOnly`.                                                                                                                |
| `TCPAddr`            | `host:port` of the server's TCP listener; defaults to the dial address.                                                                                                                                                        |
| `FallbackDelay`      | How long QUIC may take before QMux is tried in parallel (default 300 ms). QMux starts immediately if QUIC fails.                                                                                                               |
| `ReprobeInterval`    | After QMux won, how long reconnects keep using it before QUIC is tried again (default 5 minutes).                                                                                                                              |
| `TCPUserTimeout`     | How long data sent on the QMux connection may stay unacknowledged before the kernel drops it (`TCP_USER_TIMEOUT`, Linux only), so that a server that vanishes is noticed (default 30 s); `DisableTCPUserTimeout` turns it off. |
| `OnEvent`            | Receives `ChannelEvent`s (`Ready`, `Disconnected`, `ReconnectFailed`, `Closed`) asynchronously from a bounded queue; `ChannelEvent.Transport` is set on `Ready`.                                                               |
| `ConnectionMetadata` | Request metadata every call carries, sent once per connection; see [Connection metadata](#connection-metadata).                                                                                                                |
| `EarlyData`          | Sends calls of methods with the `early_data` method option as 0-RTT early data on resumed QUIC connections; see [TLS Resumption and 0-RTT](Connection-Lifecycle.md#tls-resumption-and-0-rtt).                                  |

The context passed to `Dial` bounds only the initial dial. The channel then reconnects with backoff; see [Connection Lifecycle](Connection-Lifecycle.md). Useful channel methods: `State()`, `Generation()`, `Ready()`, `WaitUntilReady(ctx)`, `Transport()`, `Close()`.

With `TransportAuto`, QUIC starts first and QMux over TLS starts after `FallbackDelay` or immediately if QUIC fails; the first connection to be ready wins and the other is closed. `Channel.Transport()` returns `trevrpc.TransportQUIC` (`"quic"`) or `trevrpc.TransportQMux` (`"qmux"`), or `""` while the channel is not ready; `Channel.Transport().TCPFallback()` is true on QMux. `Channel.ConnectionStats()` reads a snapshot of the [stats of the current connection](Connection-Lifecycle.md#connection-stats) as the client sees them, with the same `(value, ok)` methods as a handler's, or an empty snapshot while the channel is not ready. If QMux won, reconnects use it directly until `ReprobeInterval` has passed since QUIC was lost, then race again. QUIC and TCP keep separate TLS session caches. See [TCP Fallback](TCP-Fallback.md).

### Call options

Pass `trevrpc.CallOption`s to `NewGreeterClient` (defaults for every call) or to individual methods (per-call overrides).

| Option                         | Meaning                                                                                       |
| ------------------------------ | --------------------------------------------------------------------------------------------- |
| `WithTimeout(d)`               | Call deadline, also sent to the server. The earlier of this and the context deadline applies. |
| `WithMetadata(key, value)`     | Adds request metadata; repeat it for more entries.                                            |
| `WithMetadataEntries(md)`      | Adds every entry of `md` as request metadata, such as trace context a propagator injected.    |
| `WithMaxFrameSize(n)`          | Maximum encoded size of each response message (default 4 MiB).                                |
| `WithPriority(u, incremental)` | The call's [priority](#call-priority) against the connection's other calls.                   |
| `CaptureResponseHeaders(&md)`  | Stores the response headers of a unary or client-streaming call; see below.                   |
| `CaptureResponseMetadata(&md)` | Stores the trailing metadata of a unary or client-streaming call; see below.                  |

The client enforces no response message-count, cumulative-size, or idle limit. Bound a call with a deadline (`WithTimeout` or a context deadline); the frame size limit still applies to every message.

### Connection metadata

Metadata that every call carries, such as a bearer token, can be set once on the channel as [connection metadata](Protocol-and-Wire-Format.md#connection-metadata). Each connection sends it in full in its first calls, until the server confirms that it stored it, and refers to it by ID after that. The server merges it into each call's metadata before validation and authorization; a call's own `WithMetadata` entry wins for a key both have.

```go
authorization, err := trevrpc.BearerMetadata(token)
if err != nil {
	return err // InvalidArgument: the token is not a b64token
}
channel, err := trevrpc.Dial(ctx, addr, trevrpc.DialOptions{
	TLSConfig:          tlsConfig,
	ConnectionMetadata: authorization,
})
// Later, for the calls that start from now on; nil removes it.
refreshedAuthorization, err := trevrpc.BearerMetadata(refreshed)
if err != nil {
	return err
}
err = channel.SetConnectionMetadata(refreshedAuthorization)
```

`trevrpc.BearerMetadata(token)` builds the `authorization` metadata of a bearer token for these and for `WithMetadataEntries`, matching what `BearerToken` parses on the server. It returns an `InvalidArgument` status for a token that is not an RFC 6750 `b64token` (ASCII letters, digits and `-._~+/`, then any number of `=`), such as an empty one or one with whitespace, so that a client bug is not mistaken for an expired session, which a server reports as `Unauthenticated`.

Calls in flight keep the set they started with. Keys are normalized and validated like call metadata, and invalid metadata fails `Dial` or `SetConnectionMetadata`. A changed set, and every new connection after a reconnect, start by sending it in full again.

### Response metadata

Servers can send metadata in two places: headers, before the first response message, and trailing metadata, with the final status. Unary and client-streaming calls return the response message directly. To read the headers or trailing metadata, pass `CaptureResponseHeaders` or `CaptureResponseMetadata`; they are filled in before the call returns (for client streaming, before `CloseAndRecv` returns) and left untouched when the call fails. A `ClientStreamingCall` also has `Headers()`, which waits for the headers, the first message or the final status without consuming the response, and returns while the requests are still being sent when the handler sends headers before reading them all:

```go
var headers, md trevrpc.Metadata
reply, err := client.SayHello(ctx, request,
	trevrpc.CaptureResponseHeaders(&headers),
	trevrpc.CaptureResponseMetadata(&md))
language := md["greeting-language"]
```

Streams that return responses report metadata on the stream itself. `ServerStreaming` calls return a `trevrpc.ServerStreamingCall` and bidirectional calls a `BidirectionalStreamingCall`. Both have `Headers()`, which waits for the headers, the first message or the final status and returns the headers (empty when the server sent none) without consuming a message, and `TerminalStatus()`, available once the stream has ended, whose `Status.Metadata` holds the trailing metadata:

```go
headers, err := replies.Headers()
for reply, err := range trevrpc.Messages(replies) { ... }
if status, ok := replies.TerminalStatus(); ok {
	fmt.Println(status.Code, status.Metadata["greeting-language"])
}
```

A response stream ends once and keeps reporting how. `Recv` returns `io.EOF` only after the server's OK status or `Close`; after a failure, every later `Recv` returns that failure again. If the call failed or was closed before its first frame, `Headers()` returns the failure as well. A `Close` while the stream waits for its end after the final status keeps that status, which `TerminalStatus()` then reports.

The metadata of a failed call is on the returned `*trevrpc.Status` (`trevrpc.StatusFromError(err).Metadata`).

### Delivery

A method chooses how the messages of each streamed direction travel with the `request_delivery` and `response_delivery` fields of the `trevrpc.method` option, for example `option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE, response_delivery: DELIVERY_UNRELIABLE}`; see [Delivery](Protocol-and-Wire-Format.md#delivery). `DELIVERY_UNSPECIFIED` is the default and keeps the messages in order on the call's stream. `DELIVERY_UNRELIABLE` lets each message travel as a QUIC datagram (see [Datagram Messages](Protocol-and-Wire-Format.md#datagram-messages)), so messages can be lost or reordered. `DELIVERY_DROPPABLE` sends each message on a unidirectional stream of its own, a [message stream](Protocol-and-Wire-Format.md#message-streams), which the sender can abandon once the message is stale (see [Message streams](#message-streams)); a message of an unreliable direction that does not fit a datagram goes on one too. A droppable direction is not [stream-compressed](Compression.md#stream-compression), as an unreliable one is not, but its messages are still compressed per message. Get [`trevrpc/options.proto`](Getting-Started.md#schema-options) from `buf.build/trevrpc/trevrpc` or put TrevRPC's `proto/` directory on the include path (`protoc -I path/to/TrevRPC/proto ...`). Do not generate Go code for it: the generated code imports `trev.zip/llc/trevrpc/trevrpc-go/trevrpcpb` for the option.

The generator rejects a delivery other than `DELIVERY_UNSPECIFIED` for a direction its method does not stream, and treats a value it does not know as `DELIVERY_UNSPECIFIED`. Generated clients and `Register{Service}Server` apply the schema's deliveries for you. Hand-written code uses the same options, with a `trevrpc.MethodDelivery` that holds a `trevrpc.Delivery` (`DeliveryReliable`, `DeliveryDroppable` or `DeliveryUnreliable`) for each direction:

```go
call, err := trevrpc.BidirectionalStreaming[*Req, *Res](ctx, transport, method, newRes,
	trevrpc.WithDelivery(trevrpc.MethodDelivery{Requests: trevrpc.DeliveryUnreliable, Responses: trevrpc.DeliveryUnreliable}))

trevrpc.RegisterBidirectionalStreaming(server, method, newReq, handler,
	trevrpc.RouteDelivery(trevrpc.MethodDelivery{Responses: trevrpc.DeliveryUnreliable}))
```

The client opens a flow when a direction is `DeliveryUnreliable` or `DeliveryDroppable`, on native QUIC connections: datagrams need a server that supports them, message streams only unidirectional stream credit, which the runtime grants by default (`quic.Config.MaxIncomingUniStreams` of a custom `QUICConfig` can lower it, or refuse message streams with -1). Over QMux, HTTP/3 and HTTP/2 everything stays reliable on the stream. Servers always accept request datagrams and request message streams, so on the server only `Responses` matters. Messages that do not fit a datagram travel on a message stream, or on the call's stream when the call has none. A direction that sent datagrams ends with a count of them, and the receiving call waits up to 10 ms for any still on their way before it ends (see [Datagram Count](Protocol-and-Wire-Format.md#datagram-count)). In a handler, `HandlerContext.RequestDatagrams()` (through `trevrpc.HandlerContextFromContext`) reports how many request messages arrived as datagrams.

### Message streams

On a call with a flow, each message of a droppable direction, and each message of an unreliable direction that did not travel as a datagram, goes on a [message stream](Protocol-and-Wire-Format.md#message-streams): a unidirectional QUIC (or WebTransport) stream that carries the call's flow ID and one message, written and finished together. Message streams are reliable on their own, independent of the call's other messages, and can arrive in another order. They are used on native QUIC and WebTransport only, and only once the peer takes them: the client asks for them in its REQUEST, the server answers at dispatch when the client asked and the method's requests stream, and until that ANSWER arrives the client's request messages stay on the call's stream. The server flushes HEADERS before its first message stream and opens none after STATUS. A call has at most 16 message streams per direction being written at a time, and waits for a free one, or for the peer's stream credit, instead of falling back to the call's stream; the wait ends with the call's context. Message streams take the call's priority, on native QUIC (WebTransport has none in Go). Among themselves, quic-go sends the streams of an incremental call round-robin and those of a non-incremental call oldest first, so the runtime does not order them further.

A direction that ended message streams with FIN ends with a STREAM_COUNT, and the receiving call waits, with no time limit, until it has read that many before it ends (see [Stream Count](Protocol-and-Wire-Format.md#stream-count)). Received message streams are read one goroutine each, at most 16 per call at a time: a call that does not take its messages leaves the rest unread, so QUIC flow control slows the sender down and nothing is dropped. They count toward the same message, frame size and body limits as messages on the call's stream, and a stream that breaks the protocol fails the call (`InvalidArgument` on a server, `Internal` on a client). In a handler, `HandlerContext.RequestMessageStreams()` reports how many request messages arrived on message streams.

An application that has a newer message supersedes the older ones with:

```go
// In a handler, for the response messages already on message streams:
trevrpc.SupersedeResponses(ctx)

// On a client call, for its request messages:
call.SupersedeRequests() // ClientStreamingCall and BidirectionalStreamingCall
```

Both reset (QUIC `RESET_STREAM`, code 1) every message stream of the direction that the runtime is still writing, and leave them out of the STREAM_COUNT. They affect only the messages the runtime already put on message streams, never the ones the handler or `Send` hands over afterwards, and they do nothing on calls without message streams. quic-go does not report when the peer acknowledged a stream, so a message is not reset once QUIC has sent all of it but at most its last packet, or queued the whole of a message that fits in one packet: QUIC keeps retransmitting what of it is lost, and the peer gets it. A larger message that waits behind the congestion window can still be reset. In return, the STREAM_COUNT always matches the streams the receiver can read in full, so the receiving call never ends before the newest message.

A message can carry `MessageOptions`, a `Group` and a `Layer`, which stay with the sender and let a supersede abandon only some of the unfinished messages: `trevrpc.BeforeGroup(g)` selects the messages of the groups below `g`, and `trevrpc.FromLayer(l)` those of layer `l` and above, in every group. A supersede given several filters abandons what any of them selects, and one given none abandons every message, whatever its tag. Messages are group 0 and layer 0 unless they are given others. `BeforeGroup`, unlike `FromLayer`, lasts: the sender also drops every message of a group below `g` that it takes for a message stream afterwards, whether the runtime had already taken it from the application before the supersede or it is sent later, so a call that supersedes by group should tag every message (an untagged one is group 0). A later supersede before a lower group does not lower it.

```go
// A client call tags each request as it sends it:
call.SendWithOptions(frame, trevrpc.MessageOptions{Group: gop, Layer: 1})
call.SupersedeRequests(trevrpc.BeforeGroup(gop)) // what is left of the older groups

// A handler sets the options of the responses its stream yields from then on:
trevrpc.SetMessageOptions(ctx, trevrpc.MessageOptions{Group: gop, Layer: layer})
trevrpc.SupersedeResponses(ctx, trevrpc.FromLayer(1)) // shed all but the base layer
```

`MessageOptions.Priority`, made with `trevrpc.MessageUrgency(u)`, gives a message an urgency of its own, from 0 to 7, which its message stream takes instead of the call's, with the call's incremental flag (incremental for a call without a priority), such as a keyframe that should go ahead of the delta frames the call queued before it. A message without one follows the call's priority, and one with it keeps it when the call's priority changes, by `SetPriority` or `SetResponsePriority`. It has no effect over WebTransport, whose Go implementation has no stream priorities.

The runtime reads a handler's options right after its stream yields a message, on the goroutine that reads the stream, so a stream made with `StreamFromSeq` that sets them right before it yields tags exactly that message. A stream that produces its messages on another goroutine, such as one that reads a channel, has no such order.

### Call priority

A call's [priority](Protocol-and-Wire-Format.md#priority) ranks it against the other calls on its connection, with the meaning of RFC 9218's urgency (0, most urgent, to 7; larger values count as 7) and incremental flag. At one urgency, calls that are not incremental go one at a time ahead of the incremental ones, which share what is left in turns. A call without one ranks as urgency 3, incremental, so a bulk call at a lower urgency stops taking bandwidth from the interactive calls beside it:

```proto
rpc Upload(stream Chunk) returns (UploadResult) {
  option (trevrpc.method) = {priority: {urgency: 6}};
}
```

Generated clients and `Register{Service}Server` pass the schema's default (`WithPriority`, `RoutePriority`), and a call can override it with `WithPriority(urgency, incremental)`. The client schedules its request stream by it, and the server its response stream, falling back to the route's default when the request carries none. In a handler, `trevrpc.RequestPriority(ctx)` returns the client's urgency and incremental flag, with `ok` false when the client gave none, and `trevrpc.SetResponsePriority(ctx, urgency, incremental)` changes the response's, for the response data not yet sent. A streaming call changes its priority while it runs with `SetPriority(urgency, incremental)` on its call handle: the client reschedules its own request stream at once and sends the server a [priority update](Protocol-and-Wire-Format.md#priority-updates), which the server applies to the response as it reads it. `RequestPriority` then returns the latest, and the latest change of the response's priority wins, the client's or the handler's. `SetPriority` never blocks: changes made while the request stream is busy go out as one, the latest, once it is free. A client-streaming or bidirectional call takes changes until `CloseSend`. A server-streaming call takes them only if it was started with `WithPriorityUpdates()`: it then holds its request side open for them and finishes it when the response ends, which costs an open stream, and on the Go server a goroutine that reads the rest of the request stream while the call runs. Servers of TrevRPC 1.14 and earlier wait for that end before they run the call, so leave the option off against them. Without it, `SetPriority` on a server-streaming call does nothing. Unary calls have no `SetPriority`.

Native QUIC (quic-go's stream priorities) and QMux (the in-tree sender) honour it on both sides. On the Go server, the ordinary HTTP/3 mapping applies the client's RFC 9218 `Priority` header instead and `SetResponsePriority` has no effect there, and WebTransport ignores it; see [Current Limitations](Current-Limitations.md#call-priority).

### Compressed messages

`DialOptions.Compression` and `ServerOptions.Compression` let messages travel compressed with zstd dictionaries trained on them; see [Compression](Compression.md). The runtime picks each message's dictionary by its protobuf type. Binaries built with cgo compress with libzstd, and those built without it (or with the `trevrpc_purego` build tag) with `klauspost/compress`; see [Compression](Compression.md#go).

Methods marked `COMPRESSION_STREAM` in the schema also use [stream compression](Compression.md#stream-compression), which needs no configuration: the generated code passes `WithStreamCompression` on calls and `RouteStreamCompression` on routes. `ServerOptions.StreamCompressionMemory` and `DialOptions.StreamCompressionMemory` bound the memory its contexts hold (0 means the default, negative turns it off), and `HandlerContext.StreamCompressedRequests()` counts a call's requests that arrived stream-compressed. Clients compress requests [optimistically](Protocol-and-Wire-Format.md#optimistic-stream-compression), except on calls with a datagram flow, and replay a call the server refuses, which needs nothing from the caller but runs the server's authorizer again, so authorizers must be free of side effects; the client's budget also holds the requests a call keeps until the server accepts it.

Methods marked `COMPRESSION_MESSAGE` (or `COMPRESSION_STREAM`) also [compress messages without a dictionary](Compression.md#compression-without-a-dictionary), with nothing to configure: the generated code passes `WithPlainCompression` on calls and `RoutePlainCompression` on routes (`RegisterUnary` takes route options too), and `HandlerContext.PlainCompressedRequests()` counts a call's requests that arrived that way. Clients offer it on a connection's calls until the server answers, and servers accept it on every route.

### Message arrival timing

`RecvTimed()` on a server-streaming or bidirectional call started with `trevrpc.WithMessageTiming()` is `Recv` that also returns a `trevrpc.MessageTiming`: when the first and last bytes of the message arrived (`FirstByteAt`, `LastByteAt`, `time.Time` values with a monotonic reading), the size of its frame on the wire (`WireSize`), and how many of those bytes came after the read that brought the first one (`LaterBytes`). `LaterBytes` divided by `LastByteAt.Sub(FirstByteAt)` estimates how fast the network delivers; see [Message Arrival Timing](Connection-Lifecycle.md#message-arrival-timing) for when the times follow the network closely. A call without the option records nothing, and its `RecvTimed` returns the zero `MessageTiming`.

```go
replies, err := client.LotsOfReplies(ctx, request, trevrpc.WithMessageTiming())
// ...
reply, timing, err := replies.RecvTimed()
if took := timing.LastByteAt.Sub(timing.FirstByteAt); err == nil && timing.LaterBytes > 0 && took > 0 {
	reportRate(float64(timing.LaterBytes) / took.Seconds()) // bytes per second
}
```

## Streams

```go
type MessageStream[T any] interface {
	Recv() (T, error) // io.EOF when the stream is complete
	Close() error
}
```

`trevrpc.Messages(stream)` returns an iterator that closes the stream when iteration ends, including on early `break`. Use `Recv` and `Close` directly to interleave sends and receives or to observe close errors. Closing a response stream before it ends cancels the call.

Two helpers build the response stream of a server-streaming or bidirectional handler:

- `trevrpc.StreamOf(items...)` yields fixed messages.
- `trevrpc.StreamFromSeq(seq)` adapts an `iter.Seq2[T, error]`, pulling each value when the server reads the next response, so a handler can produce responses lazily, such as rows from a query. A value yielded with an error ends the call with that error. When the call ends early, `Close` stops the sequence (its `yield` returns false), so its deferred cleanup runs exactly once however the stream ends. `Close` cannot interrupt the sequence while it computes a value, so the sequence should watch the handler's context, which is done when the call is cancelled or times out.

```go
func (s *service) List(ctx context.Context, r *pb.ListRequest) (trevrpc.MessageStream[*pb.Row], error) {
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	return trevrpc.StreamFromSeq(func(yield func(*pb.Row, error) bool) {
		defer rows.Close()
		for rows.Next() {
			row, err := scanRow(rows)
			if !yield(row, err) || err != nil {
				return
			}
		}
		if err := rows.Err(); err != nil {
			yield(nil, err)
		}
	}), nil
}
```

## Statuses and Errors

Errors are `*trevrpc.Status`, which implements `error`. Handlers return a `*Status` to choose a code; any other error becomes `Internal`.

```go
return nil, trevrpc.NotFound("no such user")
```

An `Internal` status never carries its message to the caller: the server answers every error that is not a `*Status` of another code, and every `*Status` with code `Internal`, with `Internal` and the message `internal server error`, and reports the original error. So `trevrpc.Internal("could not load user")` does not tell the caller, or the logs, anything beyond what the message says. Return the error that failed, with context, and let the server redact it:

```go
user, err := store.User(ctx, id)
if err != nil {
	return nil, fmt.Errorf("load user: %w", err)
}
```

The original error is `RPCFinished.Err`, for the finish function of an [interceptor](#server) to log or record, and `ServerDiagnostic.Err` of the `internal_error` diagnostic. A diagnostic about a call (a handler or interceptor panic, an `internal_error`, an `invalid_response`) also carries `ServerDiagnostic.Context`, the context the call's last interceptor returned, which `LogDiagnostics` logs with, so an `slog` handler that adds trace IDs from the context ties the record to the call. The context is usually done by the time a diagnostic is delivered: read its values, do not rely on its deadline.

Every code has a constructor named after it (`InvalidArgument`, `NotFound`, `PermissionDenied`, `Unauthenticated`, and so on), and `trevrpc.NewStatus(code, message)` takes the code as a value. `trevrpc.StatusFromError(err)` recovers a status on the client.

A status can carry [details](Protocol-and-Wire-Format.md#status-message): protobuf messages that describe the failure in more depth. `trevrpc.NewDetail(message)` encodes one, `status.WithDetails(details...)` attaches them, and `status.FindDetail(&message)` decodes the first detail of the message's type on the client, reporting whether there was one.

```go
detail, err := trevrpc.NewDetail(&errdetails.ErrorInfo{Reason: "OUT_OF_STOCK", Domain: "shop.example"})
if err != nil {
	return nil, err
}
return nil, trevrpc.FailedPrecondition("sold out").WithDetails(detail)

// On the client:
var info errdetails.ErrorInfo
if found, err := trevrpc.StatusFromError(err).FindDetail(&info); found && err == nil {
	// ...
}
```

The standard `google.rpc.RetryInfo` detail, which tells a client when to retry, needs no googleapis dependency: `status.WithRetryDelay(delay)` attaches it (replacing any `RetryInfo` the status had and keeping its other details), `trevrpc.RetryInfoDetail(delay)` makes the detail for a status built by hand, and `trevrpc.RetryDelay(err)` (or `status.RetryDelay()`) reads the delay of the first well-formed one from an error on the client, reporting whether there was one. The [rate-limit interceptor](#rate-limiting) sends it.

```go
return nil, trevrpc.Unavailable("busy").WithRetryDelay(5 * time.Second)

// On the client:
if delay, ok := trevrpc.RetryDelay(err); ok {
	time.Sleep(delay) // or show "try again in 5 s"
}
```

## Rate Limiting

The package `trev.zip/llc/trevrpc/trevrpc-go/ratelimit` (part of the main module, standard library only) is an `Interceptor` that limits calls with a token bucket for each method and client; [Operations, Limits, and Security](Operations-Limits-and-Security.md#rate-limiting) explains what it limits and why it is an interceptor. A `Policy{Requests, Window}` is a bucket of `Requests` tokens that refills at `Requests` per `Window`:

```go
limiter := ratelimit.New(ratelimit.Options{
	// Policies are by full method name.
	Policies: map[string]ratelimit.Policy{
		"/example.auth.Auth/Login": {Requests: 5, Window: time.Minute},
	},
	// Every other method; nil leaves them unlimited.
	Default: &ratelimit.Policy{Requests: 100, Window: time.Second},
})
server.SetInterceptors(limiter)
```

- Each method has a bucket of its own for every client, even when methods share a policy. A client starts with a full bucket, so it may burst `Requests` calls.
- The client is `HandlerContext.RemoteAddr`: IPv4 addresses (and IPv4-mapped IPv6 addresses) singly, IPv6 addresses grouped by their first `IPv6Prefix` bits (default 64). `RemoteAddr` is the real client behind a proxy only once `ListenOptions.TrustedTCPProxies` or `TrustedUDPProxies` is set up; otherwise every client behind the proxy shares one bucket. Calls whose address is not known (the zero `AddrPort`) share one bucket per method. `Key` replaces the address with your own key, such as the user an authorizer verified or an API key from the metadata, and `IPv6Prefix` is then unused.
- At most `MaxBuckets` buckets (default 10,000) are kept; when they are used up, the one used longest ago is replaced. The table is split into shards with a lock each, a call to a method without a policy costs one map lookup, and a call with a bucket allocates nothing. There is no background goroutine to start or stop.
- A call that finds its bucket empty fails with `ResourceExhausted`, without running the handler or later interceptors, and a `google.rpc.RetryInfo` detail holding the time until one token is available, rounded up to a millisecond. Clients read it with `trevrpc.RetryDelay(err)`. Put the limiter before interceptors whose work a rejected call should not cost, or after a tracing interceptor that should see the rejection.
- `Now` injects a clock for tests. `New` panics on invalid options, such as a policy with no requests or a method name that is not `/<service>/<method>`.

## Request Validation

`server.SetValidator(v)` installs a `trevrpc.Validator`, which checks every request message of the routes registered with `Register*` after it is decoded and before the handler sees it. The separate module `trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc` implements it with [protovalidate](https://github.com/bufbuild/protovalidate), so TrevRPC itself does not depend on protovalidate or CEL:

```go
// nil uses protovalidate.GlobalValidator; pass a protovalidate.Validator to configure one.
server.SetValidator(protovalidatetrevrpc.New(nil))
```

- A request that breaks its [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules fails with `InvalidArgument` and a `buf.validate.Violations` detail, which clients decode field by field. The detail lists at most `protovalidatetrevrpc.MaxDetailViolations` (100) violations, and the message names the first and counts the rest. On a streaming route, the request message that breaks them fails the `Recv` that returned it, as a message that does not decode does.
- The validator is bound to each route when the server's configuration is frozen. Routes whose request type has no rules, directly or in a message it holds, keep the handler they had and pay nothing. protovalidatetrevrpc compiles the rules of the others then: a rule that cannot compile makes `Listen` fail, and its route fails every call with `Internal` rather than skip validation. A rule that only fails to evaluate for some values, such as a division by a field that is 0 by default, fails only the requests it cannot evaluate, with `Internal`.
- `Validator.ValidateFunc(desc)` returns the function that checks a request type's messages, or nil when they need no checking. A function that returns a `*Status` fails the call with it; any other error fails it with `InvalidArgument`.
- A check costs several times what decoding the request does: about 3 µs per message for a typical request with standard rules and 5 µs with CEL rules too, which takes a third or more off the throughput of streams of small messages. See [Request validation](Benchmarks.md#request-validation) in the benchmarks.

### Checking requests before sending them

`DialOptions.Validator` takes the same `trevrpc.Validator`, and the channel's clients then check every request message against its rules before they encode it, with no round trip:

```go
channel, err := trevrpc.Dial(ctx, addr, trevrpc.DialOptions{
	Validator: protovalidatetrevrpc.New(nil),
})
```

- A request that breaks its rules fails with the status the server would send, `InvalidArgument` with the `buf.validate.Violations` detail, and the server never sees it. That covers the request of a unary or server-streaming call, and each message of a client-streaming or bidirectional call: its `Send` returns the status without sending the message, and the call stays open for the next one.
- The rules of each request type compile once per channel, and a type without rules costs a map lookup. A rule that cannot compile fails the requests of that type with `Internal`, and one that only fails to evaluate for some values fails just those requests. Without a validator, calls pay nothing.
- Checking on the client saves a round trip, but servers should still check requests: other clients can skip it. The [Rust](Rust-Guide.md#request-validation), [JavaScript](JavaScript-Guide.md#request-validation), [Python](Python-Guide.md#request-validation) and [Kotlin](Kotlin-Guide.md#request-validation) clients can check requests too.

### Checking a message in tests

`trevrpc.NewMessageValidator(v)` checks single messages with a `Validator` as the server checks a request, and returns the `*Status` the call would fail with, or nil. It compiles the rules of each message type once, so build one and share it. `protovalidatetrevrpc.Validate(msg)` does the same with `protovalidate.GlobalValidator`, so a handler test can assert that the server rejects a request without starting one:

```go
err := protovalidatetrevrpc.Validate(&pb.AddRequest{})
status := trevrpc.StatusFromError(err)
if status.Code != trevrpc.CodeInvalidArgument {
	t.Fatalf("got %v, want InvalidArgument", err)
}
violations := &validate.Violations{}
if found, err := status.FindDetail(violations); !found || err != nil { /* ... */ }
```

A type without rules is never invalid, so a test that asserts a request is invalid also catches missing rules.

## Observability

- `server.SetMetrics(m)` installs a `trevrpc.Metrics` with `RPCStarted` and `RPCFinished` callbacks. They run inline on the RPC task and must not block. Their events also cover calls rejected before a handler runs, such as by the authorizer, which runs before route lookup; `Registered` is false when `Service` and `Method` do not name a registered method, and are only what the client sent, so metrics should not use them as labels then. `Transport` is the [transport](TCP-Fallback.md#which-transport-is-in-use) the call arrived over, a `TransportKind` with six values, which suits a label.
- `server.SetDiagnostics(fn)` installs a bounded, asynchronous `func(trevrpc.ServerDiagnostic)` for local failures such as handler panics, admission denials, TLS handshake failures on TCP, and browser session events (`session_connect`, `session_admission`, `session_upgrade`, `session_upgrade_success`, `session_closed`). Request bodies and metadata are never included.
- `trevrpc.LogDiagnostics(logger)` is a diagnostics handler that logs each diagnostic to a `*slog.Logger` (`slog.Default()` when nil), with the message `trevrpc: <phase>` and the diagnostic's set fields as attributes, using `ServerDiagnostic.Context` as the log context when the diagnostic is about a call (`context.Background()` otherwise), at the level `ServerDiagnosticPhase.Level()` recommends: error for panics, internal errors, invalid responses and incomplete shutdowns; warn for handlers still running after their call ended and invalid PROXY headers from trusted proxies; info when such a handler finally returns; and debug for session and connection events and TLS handshake failures, which clients cause.

```go
server.SetDiagnostics(trevrpc.LogDiagnostics(logger))
```

### OpenTelemetry

The separate module `trev.zip/llc/trevrpc/trevrpc-go/oteltrevrpc` instruments servers and clients with OpenTelemetry, following its semantic conventions for RPC with `rpc.system.name` `trevrpc`, so TrevRPC itself does not depend on OpenTelemetry:

- `oteltrevrpc.NewMetrics()` is a `trevrpc.Metrics` that records `rpc.server.call.duration` and the `rpc.server.request.size` and `rpc.server.response.size` histograms of body sizes for every call, by `rpc.method` (`_OTHER` for unregistered methods), `rpc.response.status_code` (such as `NOT_FOUND`), and the call's transport: `network.transport` (`quic` over QUIC, HTTP/3 and WebTransport, `tcp` over the [TCP fallbacks](TCP-Fallback.md)) and `trevrpc.transport` (`oteltrevrpc.TransportKey`, the `trevrpc.TransportKind`, such as `http2`).
- `oteltrevrpc.NewInterceptor()` traces each call a handler serves in a server span named after the method, which the handler's context carries, with the same transport attributes. It extracts the client's trace context from request metadata, but only continues it with `WithTrustRemote()`; otherwise, as suits a public API, the span starts a new trace that links to the client's span, and the client's baggage is dropped. Calls with `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE` or `DATA_LOSS` get an error status, and the error the call ended with (`RPCFinished.Err`, before redaction) is recorded on the span as an exception event, so the trace says why a call failed that the caller only saw as `internal server error`.
- `oteltrevrpc.Propagate(ctx)` is a call option that sends the trace context and baggage of `ctx` as request metadata. Go clients have no interceptors, so each call passes it.

```go
metrics, err := oteltrevrpc.NewMetrics()
if err != nil {
	return err
}
server.SetMetrics(metrics)
server.SetInterceptors(oteltrevrpc.NewInterceptor(), /* ... */)

reply, err := client.SayHello(ctx, request, oteltrevrpc.Propagate(ctx))
```

Each uses the global meter provider, tracer provider and propagator unless `WithMeterProvider`, `WithTracerProvider` or `WithPropagator` sets one. The global propagator propagates nothing until `otel.SetTextMapPropagator` sets one, such as `propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})`.

## Development

See [Development](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-go/README.md#development) in `trevrpc-go/README.md` and [Local Development](Local-Development.md).
