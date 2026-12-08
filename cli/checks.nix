# The CLI's checks, which the flake names trevrpc-cli-<name>.
{
  callPackage,
  clippy,
  rustfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-cli;
  wkt = callPackage ./wkt.nix { };
in
{
  test = {
    src = package;
    script = package.testCommands;
  };

  lint = {
    src = package;
    packages = [
      rustfmt
      clippy
    ];
    script = ''
      cargo fmt --check
      ${package.lintCommands}
    '';
  };

  # That the well-known types the binary carries are those the flake's protoc compiles.
  wkt = {
    root = ./.;
    files = ./proto/wkt.binpb;
    script = ''
      if ! cmp ${wkt} proto/wkt.binpb; then
        echo "cli/proto/wkt.binpb is out of date: run nix run .#sync-wkt" >&2
        exit 1
      fi
    '';
  };
}
