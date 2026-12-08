# The CLI's checks, which the flake names trevrpc-cli-<name>.
{
  clippy,
  rustfmt,
  stdenv,
  self,
}:
let
  package = self.packages.${stdenv.hostPlatform.system}.trevrpc-cli;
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
      cargo fmt --package trevrpc-cli --package libprotoc --check
      ${package.lintCommands}
    '';
  };
}
