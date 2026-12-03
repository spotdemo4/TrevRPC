import gleam/dict
import gleeunit
import trevrpc/client
import trevrpc/metadata
import trevrpc/opentelemetry

pub fn main() -> Nil {
  gleeunit.main()
}

/// Starts the SDKs as the Erlang tests do.
@external(erlang, "trevrpc_opentelemetry_tests", "setup")
fn setup() -> Nil

/// Runs `body` in a span of its own, with `user=alice` baggage.
@external(erlang, "trevrpc_opentelemetry_test_ffi", "in_span")
fn in_span(body: fn() -> a) -> a

pub fn propagate_test() {
  setup()
  let options =
    client.Options(
      ..client.options(),
      metadata: metadata.from_list([#("x-kept", "yes")]),
    )
  let propagated = in_span(fn() { opentelemetry.propagate(options) })
  assert metadata.get(propagated.metadata, "x-kept") == Ok("yes")
  assert metadata.get(propagated.metadata, "baggage") == Ok("user=alice")
  let assert Ok(_) = metadata.get(propagated.metadata, "traceparent")
  assert dict.size(propagated.metadata) == 3
}

pub fn metrics_test() {
  setup()
  assert opentelemetry.attach_metrics() == Ok(Nil)
  assert opentelemetry.attach_metrics() == Error(Nil)
  opentelemetry.detach_metrics()
  assert opentelemetry.attach_metrics() == Ok(Nil)
  opentelemetry.detach_metrics()
}

pub fn interceptor_test() {
  // The Erlang tests check what it does; this that it has the
  // server's type.
  let _ = opentelemetry.interceptor(opentelemetry.options())
  let _ = opentelemetry.interceptor(opentelemetry.Options(trust_remote: True))
  Nil
}
