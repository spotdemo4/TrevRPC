# TrevRPC schema options

Options for [TrevRPC](https://trev.zip/llc/TrevRPC), a protobuf RPC framework over QUIC, HTTP/3, and WebTransport.

`trevrpc/options.proto` defines `(trevrpc.method)`. It sets how the streamed requests and responses of a method travel (`request_delivery` and `response_delivery`): in order on the call's stream (`DELIVERY_UNSPECIFIED`, the default), each on a QUIC or WebTransport stream of its own that the sender can abandon once it has gone stale (`DELIVERY_DROPPABLE`), or in datagrams where they fit (`DELIVERY_UNRELIABLE`; see [Delivery](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#delivery)). It also sets how a method's messages may be compressed without a dictionary (`compression`): one at a time (`COMPRESSION_MESSAGE`; see [Compression Without a Dictionary](https://trev.zip/llc/TrevRPC/wiki/Compression#compression-without-a-dictionary)), or also with one zstd context per call on a streaming method (`COMPRESSION_STREAM`; see [Stream Compression](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#stream-compression)), gives a method's calls a default priority against the other calls on their connection (`priority`, with RFC 9218's urgency and incremental; see [Priority](https://trev.zip/llc/TrevRPC/wiki/Protocol-and-Wire-Format#priority)), and lets a unary or server-streaming method's calls run from 0-RTT early data, which can be replayed and is not forward secret (`early_data`; see [TLS Resumption and 0-RTT](https://trev.zip/llc/TrevRPC/wiki/Connection-Lifecycle#tls-resumption-and-0-rtt)):

```proto
import "trevrpc/options.proto";

service Telemetry {
  rpc Track(stream Position) returns (stream Position) {
    option (trevrpc.method) = {request_delivery: DELIVERY_UNRELIABLE, response_delivery: DELIVERY_UNRELIABLE};
  }
  rpc Subscribe(SubscribeRequest) returns (stream MetricSample) {
    option (trevrpc.method) = {compression: COMPRESSION_STREAM};
  }
  rpc GetReport(GetReportRequest) returns (Report) {
    option (trevrpc.method) = {compression: COMPRESSION_MESSAGE};
  }
  rpc UploadLogs(stream LogBatch) returns (UploadResult) {
    option (trevrpc.method) = {priority: {urgency: 6}};
  }
  rpc GetConfig(GetConfigRequest) returns (Config) {
    option (trevrpc.method) = {early_data: true};
  }
}
```

Add the module to your `buf.yaml` and run `buf dep update`:

```yaml
version: v2
deps:
  - buf.build/trevrpc/trevrpc
```

Each release labels the module with its version tag and moves `main`, the label unpinned deps resolve, to it. Pin a release with `buf.build/trevrpc/trevrpc:<version>`.

Go code for these options ships in `trev.zip/llc/trevrpc/trevrpc-go/trevrpcpb`, so Go users generate only their own files. See the [Getting Started](https://trev.zip/llc/TrevRPC/wiki/Getting-Started) guide for `buf.gen.yaml` examples with the TrevRPC generators.
