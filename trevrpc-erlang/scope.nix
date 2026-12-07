# The scope the flake calls the Erlang packages and their checks in, which runs every Erlang VM they
# start while they build or check with one scheduler: buildRebar3 and mkGleamPackage add
# erlangBuildEnv to what they build, and the derivations and checks that start a VM without them
# take erlangBuildEnv themselves. It is in the build environment only: what the packages install,
# such as the interop executable, runs with the VM's defaults. The interop matrix, which the flake
# checks outside this scope, keeps them too (see interop/check.nix).
#
# With more than one scheduler, a VM that contends on a lock, such as the atom table's while rebar3
# or Gleam compiles applications in parallel, or a concurrent ETS table's, slows down a hundredfold
# or stops for minutes when other processes keep the CPUs it runs on busy, as nix flake check's
# other builds do in CI (#862). One scheduler takes no such lock against another, and builds about
# 1.7 times slower on idle CPUs.
{
  lib,
  newScope,
  beamMinimal29Packages,
  mkGleamPackage,
}:
let
  erlangBuildEnv = {
    ERL_AFLAGS = "+S 1:1";
  };
  withErlangBuildEnv =
    drv:
    drv.overrideAttrs (previous: {
      env = (previous.env or { }) // erlangBuildEnv;
    });
in
lib.makeScope newScope (_: {
  inherit erlangBuildEnv;
  beamMinimal29Packages = beamMinimal29Packages.overrideScope (
    _: previous: { buildRebar3 = args: withErlangBuildEnv (previous.buildRebar3 args); }
  );
  mkGleamPackage = args: withErlangBuildEnv (mkGleamPackage args);
})
