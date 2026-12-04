//// OpenTelemetry for TrevRPC servers and clients, following the semantic
//// conventions for RPC with `rpc.system.name` `trevrpc`.
////
//// ```gleam
//// let assert Ok(Nil) = opentelemetry.attach_metrics()
//// server.Config(
////   ..config,
////   telemetry: True,
////   // First, so that its span covers the interceptors after it.
////   interceptors: [opentelemetry.interceptor(opentelemetry.options())],
//// )
////
//// // On clients, and in handlers that call other servers:
//// greeter.say_hello(channel, request, opentelemetry.propagate(client.options()))
//// ```
////
//// Each uses the global tracer provider, meter provider and propagator of
//// the OpenTelemetry SDK, which an application starts and configures with
//// the `opentelemetry` and `opentelemetry_experimental` Erlang packages.
//// Spans and measurements have the attributes `network.transport` (`quic`
//// for QUIC, HTTP/3 and WebTransport calls, `tcp` for the TCP fallbacks)
//// and `trevrpc.transport` (the name of the call's `transport.Transport`,
//// such as `qmux`). See `trevrpc_opentelemetry` for all of their attributes.

import trevrpc/client
import trevrpc/metadata.{type Metadata}
import trevrpc/server.{type Interceptor}

pub type Options {
  Options(
    /// Whether the interceptor continues the trace a client propagated:
    /// each server span is then a child of the client's span, and the
    /// handler's context carries the client's baggage. Otherwise, as suits
    /// a public API, a server span links to the client's span instead, and
    /// the client's baggage is dropped, so clients cannot choose the trace
    /// a server records its work in, or its sampling.
    trust_remote: Bool,
  )
}

/// Options that do not trust the client's trace context.
pub fn options() -> Options {
  Options(trust_remote: False)
}

/// An interceptor that traces each call a handler serves in a server span,
/// which is the current span of the call's process, so that the spans the
/// handler starts, and the calls it makes with `propagate`, belong to it.
/// The span ends with the call, with its status code, and an error status
/// when the code means the server failed. Calls the server rejects before
/// handlers run have no span; the metrics record them.
@external(erlang, "trevrpc_opentelemetry_gleam_ffi", "interceptor")
pub fn interceptor(options: Options) -> Interceptor

/// Records the duration and body sizes of every call that a server in this
/// node with `telemetry: True` handles, including the calls it rejects
/// before a handler runs, as `rpc.server.call.duration`,
/// `rpc.server.request.size` and `rpc.server.response.size`. It creates the
/// instruments with the global meter, so call it once the metrics SDK has
/// started. `Error(Nil)` means the metrics are attached already.
@external(erlang, "trevrpc_opentelemetry_gleam_ffi", "attach_metrics")
pub fn attach_metrics() -> Result(Nil, Nil)

/// Stops recording the metrics `attach_metrics` records.
@external(erlang, "trevrpc_opentelemetry_gleam_ffi", "detach_metrics")
pub fn detach_metrics() -> Nil

/// Adds the trace context of the current process's context, and its
/// baggage, to a call's metadata, so that a server whose interceptor
/// trusts it continues the trace.
pub fn propagate(options: client.Options) -> client.Options {
  client.Options(..options, metadata: inject(options.metadata))
}

@external(erlang, "trevrpc_opentelemetry_gleam_ffi", "inject")
fn inject(metadata: Metadata) -> Metadata
