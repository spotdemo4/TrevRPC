# The grpc-swift baseline's checks, which the flake names trevrpc-bench-baseline-swift-<name>.
{
  jq,
  openssl,
  protobuf,
  self,
  stdenv,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  package = packages.trevrpc-bench-baseline-swift;
in
{
  # The tests, on the package's source and dependency artifacts.
  test = {
    src = package;
    script = package.testCommands;
  };

  # The Echo bindings are what generate.sh generates from interop.proto with the package's
  # protoc-gen-swift and protoc-gen-grpc-swift-2.
  generated = {
    root = ../../..;
    files = [
      ../../../interop/proto/interop.proto
      ./generate.sh
      ./Sources/BaselineBench/gen
    ];
    packages = [
      protobuf
      package
    ];
    script = ''
      bash bench/baseline/swift/generate.sh "$TMPDIR/gen"
      diff -ru bench/baseline/swift/Sources/BaselineBench/gen "$TMPDIR/gen"
    '';
  };

  # Every scenario, briefly, against the Go baseline's gRPC server, as bench/run.py runs the
  # client: one JSON line with what each measured, and no failed call. A run that measured nothing
  # or did not connect runs again up to twice, as run.py runs it.
  smoke = {
    packages = [
      jq
      openssl
      package
      packages.trevrpc-bench-baseline-go
    ];
    script = ''
      openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 \
        -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
        -keyout key.pem -out cert.pem 2>/dev/null
      # The server prints its ports once it accepts, so its first line says it is ready, and an
      # end of file before it that it failed to start.
      mkfifo stdin ports
      trevrpc-bench-baseline-go server --cert cert.pem --key key.pem < stdin > ports 2> server.log &
      exec 3> stdin 4< ports
      if ! IFS= read -r -t 30 line <&4; then
        cat server.log >&2
        echo "the Go baseline server did not report its ports" >&2
        exit 1
      fi
      port=$(jq -r .grpc <<< "$line")

      bench() {
        for attempt in 0 1 2; do
          if trevrpc-bench-baseline-swift bench --addr "127.0.0.1:$port" --ca cert.pem \
            --duration 0.5 --warmup 0.2 "$@" > result.json 2> bench.log; then
            cat result.json
            return
          fi
          cat bench.log >&2
          if ! grep -q 'no operation completed\|could not connect' bench.log; then
            exit 1
          fi
          echo "attempt $attempt measured nothing, again" >&2
        done
        exit 1
      }

      for scenario in unary server-stream client-stream bidi; do
        bench --scenario "$scenario" --concurrency 4 --messages 10
        jq -e --arg scenario "$scenario" '.scenario == $scenario and .transport == "grpc"
          and .errors == 0 and .ops > 0 and .msgs >= .ops and .wire_bytes_per_msg > 0
          and .latency_us.p50 > 0 and .payload == "repeat" and .compression == "none"' result.json
      done

      bench --scenario bidi --concurrency 4 --size 1024 --payload records --compression gzip \
        --metadata-size 100 --slow-us 1000000 --timeline-ms 100
      jq -e '.errors == 0 and .ops > 0 and .compression == "gzip" and .metadata_size == 100
        and .slow == 0 and .timeline.bucket_ms == 100 and (.timeline.msgs | length) == 5
        and .wire_bytes_per_msg < 1500' result.json

      exec 3>&-
      wait
    '';
  };
}
