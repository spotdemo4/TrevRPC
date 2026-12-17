# The website's checks, which the flake names trevrpc-web-<name>. The package runs the tests.
{
  pkgs,
  self,
}:
{
  lint = {
    src = self.packages.${pkgs.stdenv.hostPlatform.system}.trevrpc-web;
    packages = with pkgs; [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      oxlint --deny-warnings
    '';
  };
}
