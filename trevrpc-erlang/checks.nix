# The Erlang runtime's and the Gleam binding's checks, which the flake names trevrpc-erlang-<name>.
{
  beamMinimal29Packages,
  callPackage,
  erlangBuildEnv,
  erlfmt,
  gdb,
  lib,
  pkgs,
  protobuf,
  python3,
  runCommandCC,
  stdenv,
  self,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};
  # trevrpc/options.proto, which the Elixir fixture's proto imports.
  trevrpcProto = ../proto;
  # A library that lets any process of the same user trace a process that preloads it, as
  # prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY) does, so that the hex tarball watchdog's gdb can
  # attach to the Erlang VMs gleam export hex-tarball starts where Yama's ptrace_scope is 1, which
  # allows a process to trace only its descendants. Linux only, as are Yama and prctl.
  ptracer =
    if stdenv.hostPlatform.isLinux then
      runCommandCC "hex-tarball-ptracer" { } ''
        mkdir -p "$out/lib"
        cc -shared -fPIC -O2 -x c -o "$out/lib/libptracer.so" - <<'EOF'
        #include <sys/prctl.h>
        __attribute__((constructor)) static void ptracer_any(void) {
          prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
        }
        EOF
      ''
    else
      null;
  # The library the hex tarball checks' exports run with preloaded, or "" where there is none.
  watchdogPreload = lib.optionalString (ptracer != null) "${ptracer}/lib/libptracer.so";
  hexTarball = callPackage ./hex-tarball.nix { inherit watchdogPreload; };
  # The tests of a rebar3 package, with its xref, Dialyzer and ELP runs (see ./rebar3-checks.nix),
  # on the package's source. Checks of their own, so that what needs only the built applications,
  # such as the interop matrix, doesn't wait for them.
  test = package: {
    src = package;
    script = package.testScript;
  };
in
{
  test = test packages.trevrpc-erlang;
  qmux-test = test packages.trevrpc-erlang-qmux;
  protovalidate-test = test packages.trevrpc-erlang-protovalidate;
  # The interop executable's application.
  interop-test = {
    src = packages.trevrpc-erlang-interop.app;
    script = packages.trevrpc-erlang-interop.testScript;
  };

  lint = {
    src = packages.trevrpc-erlang;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  qmux-lint = {
    src = packages.trevrpc-erlang-qmux;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # The generated bindings in src/generated are left as generated.
  interop-lint = {
    root = ./interop;
    files = [
      ./interop/rebar.config
      ./interop/src
    ];
    packages = [ erlfmt ];
    env = erlangBuildEnv;
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src
    '';
  };

  otel-lint = {
    src = packages.trevrpc-erlang-otel;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check src/*.erl test/*.erl
      gleam format --check src test
    '';
    # The package's dialyzer run, which needs what its tests built.
    postCheck = "";
  };

  autocert-lint = {
    src = packages.trevrpc-erlang-autocert;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check src/*.erl test/*.erl
      gleam format --check src test
    '';
    # The package's dialyzer run, which needs what its tests built.
    postCheck = "";
  };

  protovalidate-lint = {
    src = packages.trevrpc-erlang-protovalidate;
    packages = [
      erlfmt
      pkgs.gleam
    ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
      gleam format --check src test
    '';
  };

  # trevrpc_protovalidate as Gleam builds and publishes it: the binding's tests.
  protovalidate-gleam = packages.trevrpc-erlang-protovalidate.gleam;

  # The interop bindings are what protoc-gen-trevrpc-erlang generates from interop/proto.
  interop-generated = {
    root = ../.;
    files = [
      ../interop/proto
      ../proto
      ./interop/generate.sh
      ./interop/src/generated
    ];
    packages = [
      protobuf
      packages.trevrpc-erlang
    ];
    env = erlangBuildEnv;
    script = ''
      PROTOC_GEN_TREVRPC_ERLANG=$(command -v protoc-gen-trevrpc-erlang) \
        bash trevrpc-erlang/interop/generate.sh "$TMPDIR/generated"
      diff -ru trevrpc-erlang/interop/src/generated "$TMPDIR/generated"
    '';
  };

  # trevrpc as Gleam builds and publishes it: the binding's tests, a Gleam server and client on
  # loopback.
  gleam = packages.trevrpc-erlang.gleam;

  # Every package flake-release publishes with Gleam, as gleam export hex-tarball builds it before
  # publishing: for production, without the dev dependencies the tests have.
  hex-tarball = hexTarball packages.trevrpc-erlang.gleam;
  otel-hex-tarball = hexTarball packages.trevrpc-erlang-otel;
  protovalidate-hex-tarball = hexTarball packages.trevrpc-erlang-protovalidate.gleam;
  autocert-hex-tarball = hexTarball packages.trevrpc-erlang-autocert;

  # The hex tarball watchdog's report reads the threads, the CPU use, the gdb stacks and the crash
  # dump of the Erlang/OTP the checks build with: a process blocked in a call shows with its name,
  # current function and stack; the one dirty I/O scheduler, held by the open of a FIFO that has no
  # writer, shows the process it runs, its thread's stack shows the open, and a process queued
  # behind it shows in the dirty I/O run queue; the scheduler a process that never stops runs on
  # uses CPU; the 4 idle dirty CPU schedulers share a line, and so do their threads. A command that
  # stalls, run as the hex tarball checks run gleam export hex-tarball, fails the build, and the
  # report has its VM's stacks.
  hex-tarball-watchdog = {
    root = ./.;
    files = [ ./hex-tarball-watchdog.sh ];
    packages = [
      beamMinimal29Packages.erlang
    ]
    ++ lib.optional (watchdogPreload != "") gdb;
    # The first VM sets its schedulers on its command line, which ERL_AFLAGS comes before, with the
    # number online too, which +S 4 alone would leave at ERL_AFLAGS's.
    env = erlangBuildEnv;
    script = ''
      source hex-tarball-watchdog.sh
      watchdogPreload=${watchdogPreload}
      export ERL_CRASH_DUMP=$TMPDIR/erl_crash.dump FIFO=$TMPDIR/fifo READY=$TMPDIR/ready
      mkfifo "$FIFO"
      LD_PRELOAD=$watchdogPreload erl -noshell +S 4:4 +SDcpu 4:4 +SDio 1 -eval '
        Until = fun Until(Done) ->
          case Done() of
            true -> ok;
            false -> timer:sleep(10), Until(Done)
          end
        end,
        % The dirty I/O run queue, last in both lists: the processes it has, running or not,
        % and the ones waiting in it.
        DirtyIo = fun() ->
          {lists:last(erlang:statistics(active_tasks_all)),
           lists:last(erlang:statistics(run_queue_lengths_all))}
        end,
        Silent = spawn(fun() -> receive after infinity -> ok end end),
        Waiter = spawn(fun() -> gen_server:call(Silent, never_answered, infinity) end),
        register(watchdog_test, Waiter),
        Until(fun() -> erlang:process_info(Waiter, status) =:= {status, waiting} end),
        register(spinner, spawn(fun Spin() -> Spin() end)),
        % Loaded now: once the dirty I/O scheduler is held, loading a module waits for it.
        timer:sleep(0),
        os:cmd("true"),
        Blocked = spawn(fun() -> prim_file:read_file(os:getenv("FIFO")) end),
        register(blocked, Blocked),
        % Only Blocked, on the dirty I/O scheduler.
        Until(fun() -> DirtyIo() =:= {1, 0} end),
        Queued = spawn(fun() -> prim_file:get_cwd() end),
        register(queued, Queued),
        % Queued too, waiting behind Blocked.
        Until(fun() -> DirtyIo() =:= {2, 1} end),
        % Not with file, which waits for the dirty I/O scheduler too.
        os:cmd("touch \"$READY\""),
        receive after infinity -> ok end' &
      erl=$!
      for ((i = 0; i < 600; i++)); do
        [ -e "$READY" ] && break
        sleep 0.1
      done
      threads=$(watchdogThreads "$erl")
      busy=$(watchdogBusyThreads 2 "$erl")
      stacks=$(watchdogBacktraces "$erl")
      report=$(watchdogDumpErlang "$erl")
      wait "$erl" || true
      echo "$threads"
      echo "$busy"
      echo "$stacks"
      echo "$report"
      grep -E "^ +$erl erts_sched_[0-9]+ [RS], [0-9]+% of a CPU$" <<<"$busy"
      ${lib.optionalString (watchdogPreload != "") ''
        grep -E '^ +1 erts_dios 1: .*efile_open < read_file_nif < ' <<<"$stacks"
      ''}
      grep -E '^ +1 erts_dios ' <<<"$threads"
      grep -E '^ +4 erts_dcpus ' <<<"$threads"
      grep -E '^ +dirty_cpu_scheduler 5-8: ' <<<"$report"
      # The normal schedulers' lines, one of them running erl_signal_server, list each of 1-4 once.
      normal=$(grep -oE '^ +scheduler [0-9,-]+:' <<<"$report" | sed -E 's/^ +scheduler //; s/:$//' |
        tr ',' '\n' | awk -F- '{ for (i = $1; i <= ($2 == "" ? $1 : $2); i++) print i }' |
        sort -n | tr '\n' ' ')
      [ "$normal" = "1 2 3 4 " ]
      grep -E 'watchdog_test, queue 0: gen:do_call/4 \+ [0-9]+ < gen_server:call/3' <<<"$report"
      blocked=$(grep -oE '<[0-9.]+> Running blocked, queue 0: unknown function < prim_file:read_file/1 .*\| DIRTY_RUNNING\]$' <<<"$report")
      grep -E "dirty_io_scheduler [0-9]+: running ''${blocked%% *}$" <<<"$report"
      grep -E 'dirty_io_run_queue: normal 1,' <<<"$report"
      grep -E 'Scheduled queued, queue 0: unknown function < prim_file:get_cwd/0 .*\| IN_RUNQ \| DIRTY_IO_PROC\]$' <<<"$report"

      # runWithWatchdog exits the shell when the command stalls.
      stalled=0
      (runWithWatchdog 5 "$TMPDIR/stall.log" erl -noshell -eval 'receive after infinity -> ok end') \
        >"$TMPDIR/stall.out" 2>&1 || stalled=$?
      cat "$TMPDIR/stall.out"
      [ "$stalled" -ne 0 ]
      grep -E ' stalled; the build fails$' "$TMPDIR/stall.out"
      grep -E '^  Stacks of [0-9]+.s threads, from gdb:$' "$TMPDIR/stall.out"
      ${lib.optionalString (watchdogPreload != "") ''
        grep -E '^ +[0-9]+ erts_sched [0-9,-]+: .* < scheduler_wait < erts_schedule' "$TMPDIR/stall.out"
        # Not with !, whose inverted status errexit ignores.
        if grep -iE 'ptrace|not permitted' "$TMPDIR/stall.out"; then
          exit 1
        fi
      ''}
    '';
  };

  # The Gleam code protoc-gen-trevrpc-gleam generates compiles, every value survives gpb, and
  # protoc reads the bytes.
  protoc-gen-gleam = callPackage ./protoc-gen-trevrpc-gleam/test/gleam {
    protocGen = packages.trevrpc-erlang.protocGenGleam;
  };

  # The Elixir code protoc-gen-trevrpc-elixir generates compiles, and an Elixir server and client
  # call each other through it.
  protoc-gen-elixir = callPackage ./protoc-gen-trevrpc-elixir/test/elixir {
    inherit (packages) trevrpc-erlang;
    inherit trevrpcProto;
    protocGen = packages.trevrpc-erlang.protocGenElixir;
  };

  elixir-lint = {
    root = ./protoc-gen-trevrpc-elixir/test/elixir;
    files = [
      ./protoc-gen-trevrpc-elixir/test/elixir/mix.exs
      ./protoc-gen-trevrpc-elixir/test/elixir/test
    ];
    packages = [ beamMinimal29Packages.elixir ];
    env = erlangBuildEnv;
    script = ''
      HOME=$(mktemp -d) mix format --check-formatted mix.exs 'test/**/*.exs'
    '';
  };

  gleam-lint = {
    root = ../.;
    files = [
      ./src
      ./test
      ./protoc-gen-trevrpc-gleam/test/gleam/test
    ];
    # pkgs.gleam, as gleam is the check above
    packages = [ pkgs.gleam ];
    script = ''
      gleam format --check trevrpc-erlang/src trevrpc-erlang/test \
        trevrpc-erlang/protoc-gen-trevrpc-gleam/test/gleam/test
    '';
  };

  protoc-gen-gleam-lint = {
    src = packages.trevrpc-erlang.protocGenGleam;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  # trevrpc's rebar3 files are what sync-erlang-deps makes of gleam.toml and manifest.toml.
  deps = {
    root = ../.;
    files = [
      ./erlang_deps.py
      ./gleam.toml
      ./manifest.toml
      ./rebar.config
      ./rebar.lock
      ./interop/rebar.lock
      ./protovalidate/gleam.toml
      ./protovalidate/manifest.toml
      ./protovalidate/rebar.config
      ./protovalidate/rebar.lock
      ./protoc-gen-trevrpc-erlang/rebar.config
      ./protoc-gen-trevrpc-erlang/rebar.lock
      ./protoc-gen-trevrpc-gleam/rebar.config
      ./protoc-gen-trevrpc-gleam/rebar.lock
      ./protoc-gen-trevrpc-elixir/rebar.config
      ./protoc-gen-trevrpc-elixir/rebar.lock
    ];
    packages = [ python3 ];
    script = ''
      python3 -I trevrpc-erlang/erlang_deps.py check
    '';
  };

  protoc-gen-elixir-lint = {
    src = packages.trevrpc-erlang.protocGenElixir;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl
    '';
  };

  protoc-gen-lint = {
    src = packages.trevrpc-erlang.protocGen;
    packages = [ erlfmt ];
    script = ''
      erlfmt --check rebar.config src/*.erl src/*.app.src test/*.erl test/support/*.erl
    '';
  };
}
