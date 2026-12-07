# The packaged interop matrix. Unlike the Erlang packages' builds and checks (see
# trevrpc-erlang/scope.nix), its Erlang VMs keep the default schedulers, so that it runs the
# defaults that follow the schedulers online, such as the server's QUIC listeners and the channel's
# connection pool, as a production VM does.
{
  runCommand,
  trevrpc-interop,
}:
runCommand "trevrpc-interop-check"
  {
    nativeBuildInputs = [ trevrpc-interop ];
    __darwinAllowLocalNetworking = true;
  }
  ''
    export HOME=$TMPDIR
    trevrpc-interop --out "$out"
  ''
