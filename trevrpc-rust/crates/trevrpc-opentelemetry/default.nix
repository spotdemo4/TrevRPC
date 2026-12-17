# The crate's source, which the rust release job publishes; trevrpc-rust builds it.
{ crateSource }:
crateSource {
  pname = "trevrpc-rust-otel";
  version = "1.13.2";
  directory = ./.;
  # The trevrpc-rust workspace.
  fileset = ../..;
  description = "OpenTelemetry metrics and tracing for TrevRPC servers and clients";
}
