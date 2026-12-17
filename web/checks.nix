# The website's checks, which the flake names trevrpc-web-<name>. The site's build runs the tests.
{
  lib,
  pkgs,
  self,
}:
let
  web = self.packages.${pkgs.stdenv.hostPlatform.system}.trevrpc-web;
in
{
  lint = {
    src = web.site;
    packages = with pkgs; [
      oxfmt
      oxlint
    ];
    script = ''
      oxfmt --check
      oxlint --deny-warnings
    '';
  };

  # That the site has a compressed copy of each file that needs one, and that trevrpc-web serves it
  # as web/README.md says: the copy the browser accepts, rather than one compressed on the fly, the
  # page revalidated on every visit and the assets kept for good, and /health.
  serve = {
    packages = [
      web
      pkgs.curl
      pkgs.python3
    ];
    script = ''
      site=${web.site}
      status=0
      while IFS= read -r -d "" path; do
        for encoding in gz br zst; do
          if [ ! -f "$path.$encoding" ]; then
            echo "$path has no .$encoding copy"
            status=1
          fi
        done
      done < <(find "$site" -type f -not \( ${
        lib.concatMapStringsSep " -o " (extension: "-name '*.${extension}'") (
          web.site.compressed
          ++ [
            "gz"
            "br"
            "zst"
          ]
        )
      } \) -print0)
      [ "$status" = 0 ] || exit 1

      port=$(python3 -I -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
      url="http://127.0.0.1:$port"
      SERVER_HOST=127.0.0.1 SERVER_PORT="$port" trevrpc-web &
      server=$!
      trap 'kill "$server"' EXIT
      for _ in $(seq 100); do
        curl --silent --fail --output /dev/null "$url/health" && break
        sleep 0.1
      done
      curl --silent --fail --output /dev/null "$url/health" || {
        echo "/health didn't answer 200"
        exit 1
      }

      # header <path> <name> <expected value> [<accepted encodings>]
      header() {
        local value
        value=$(curl --silent --fail --output /dev/null --dump-header - \
          --header "Accept-Encoding: $4" "$url$1" | tr -d '\r' | sed -n "s/^$2: //Ip")
        if [ "$value" != "$3" ]; then
          echo "$1 with Accept-Encoding '$4': $2 is '$value', not '$3'"
          exit 1
        fi
      }

      asset=$(cd "$site" && find assets -name '*.js' -print -quit)
      [ -n "$asset" ] || {
        echo "the site has no script in assets/"
        exit 1
      }

      header / cache-control no-cache
      header /index.html cache-control no-cache
      header "/$asset" cache-control "public, max-age=31536000, immutable"

      header "/$asset" content-encoding "" identity
      for encoding in gzip:gz br:br zstd:zst; do
        header "/$asset" content-encoding "''${encoding%:*}" "''${encoding%:*}"
        curl --silent --fail --header "Accept-Encoding: ''${encoding%:*}" "$url/$asset" |
          cmp - "$site/$asset.''${encoding#*:}" || {
          echo "/$asset with Accept-Encoding ''${encoding%:*} isn't the site's .''${encoding#*:} copy"
          exit 1
        }
      done
    '';
  };
}
