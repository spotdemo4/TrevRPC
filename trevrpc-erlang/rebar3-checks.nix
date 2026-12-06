# The checks of one of the rebar3 projects: its rebar3 commands (EUnit, xref, Dialyzer) and ELP's
# lint, as `testScript`, which the project's test check runs on the package, so that what needs only
# the built application doesn't wait for them.
#
# Dialyzer's PLTs come from `plt`, a derivation of their own: building the PLTs of the OTP
# applications and the Hex packages takes most of a cold rebar3 dialyzer run. `plt` builds them
# from stubs that hold only the files that decide what the PLTs have (rebar.config, rebar.lock and
# the .app.src), of the project and of the projects of this repository it takes from _checkouts, so
# it only changes with those and with the locked Hex packages. Dialyzer keys a PLT by absolute
# path and checks each file's MD5, so `plt` unpacks the project where the package does, and the
# Hex packages it compiles in _build are the ones the check compiles (buildRebar3 compiles
# deterministically). rebar3 then only adds the projects of this repository.
{
  lib,
  beamMinimal29Packages,
  callPackage,
}:
let
  inherit (beamMinimal29Packages) buildRebar3;
  elpLint = callPackage ./elp-lint.nix { };

  # The files of a rebar3 project in `directory` that decide what its PLTs have.
  stubFiles =
    directory:
    lib.fileset.unions [
      (directory + "/rebar.config")
      (lib.fileset.maybeMissing (directory + "/rebar.lock"))
      (lib.fileset.fileFilter (file: lib.hasSuffix ".app.src" file.name) (directory + "/src"))
    ];
  stub =
    directory:
    lib.fileset.toSource {
      root = directory;
      fileset = stubFiles directory;
    };
in
{
  # The project's name.
  name,
  # The root of the package's source and the project's directory in it, which together say where
  # the project is unpacked.
  root,
  directory,
  # Shell commands that put the locked Hex packages in _checkouts (deps.nix's `checkouts`), if any.
  hexCheckouts ? "",
  # The projects of this repository that rebar3 takes from _checkouts, as { name, src, directory }:
  # the checkout's name, the source the check copies, and the project's directory here.
  pathCheckouts ? [ ],
  # The rebar3 commands, in order.
  commands ? [
    "eunit"
    "xref"
    "dialyzer"
  ],
}:
let
  # Shell commands that put every dependency in _checkouts, with sourceOf giving what to copy for
  # each of pathCheckouts.
  checkouts = sourceOf: ''
    mkdir -p _checkouts
    ${hexCheckouts}
    ${lib.concatMapStrings (
      checkout: "cp -R ${sourceOf checkout} _checkouts/${checkout.name}\n"
    ) pathCheckouts}
    chmod -R u+w _checkouts
  '';

  src = lib.fileset.toSource {
    inherit root;
    fileset = stubFiles directory;
  };
  subdirectory = lib.removePrefix "./" (lib.path.removePrefix root directory);

  plt = buildRebar3 {
    name = "${name}-dialyzer";
    version = "plt";
    inherit src;
    sourceRoot = src.name + lib.optionalString (subdirectory != ".") "/${subdirectory}";

    buildPhase = ''
      runHook preBuild
      export HOME=$(mktemp -d)
      ${checkouts (checkout: stub checkout.directory)}
      rebar3 dialyzer
      runHook postBuild
    '';

    installPhase = ''
      runHook preInstall
      install -Dm644 -t "$out/base" "$HOME"/.cache/rebar3/*_plt
      install -Dm644 -t "$out/project" _build/default/*_plt
      runHook postInstall
    '';
    dontFixup = true;
  };
in
{
  inherit plt;

  # For a check of the package: mkCheck has set HOME to a directory of its own.
  testScript = ''
    ${checkouts (checkout: checkout.src)}
    mkdir -p "$HOME/.cache/rebar3" _build/default
    install -m644 ${plt}/base/* "$HOME/.cache/rebar3/"
    install -m644 ${plt}/project/* _build/default/
    ${lib.concatMapStrings (command: "rebar3 ${command}\n") commands}
    ${lib.getExe elpLint} src test
  '';
}
