# elp-lint DIR...: ELP's lint of the Erlang package in the current directory, for its check phase once
# its dependencies are in place. Any diagnostic of warning severity or above fails, as an editor
# shows it; fully generated files (marked @generated) are skipped. ELP lints every Erlang file under
# the project, the dependencies in _checkouts included, so each of the package's own directories is
# linted by itself.
{ erlang-language-platform, writeShellApplication }:

writeShellApplication {
  name = "elp-lint";
  runtimeInputs = [ erlang-language-platform ];
  text = ''
    status=0
    for dir in "$@"; do
      if ! diagnostics=$(elp lint --no-connect --format json --severity warning --path "$dir"); then
        status=1
      fi
      if [ -n "$diagnostics" ]; then
        printf '%s\n' "$diagnostics"
        status=1
      fi
    done
    if [ "$status" -ne 0 ]; then
      echo "elp lint: fix the diagnostics above, or suppress one with a justified elp:ignore" >&2
    fi
    exit "$status"
  '';
}
