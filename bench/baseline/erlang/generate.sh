#!/usr/bin/env bash
# Regenerates src/generated/interop_pb.erl from interop/proto/interop.proto
# with gpb and the options grpcbox_plugin passes it, or writes it to the
# directory given instead. GPB_EBIN names gpb's ebin directory; without it,
# gpb is compiled from generate/rebar.lock with rebar3.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$here/../../..
out=${1:-$here/src/generated}

ebin=${GPB_EBIN:-}
if [ -z "$ebin" ]; then
	(cd "$here/generate" && rebar3 compile >&2)
	ebin=$here/generate/_build/default/lib/gpb/ebin
fi

mkdir -p "$out"
rm -f "$out/interop_pb.erl"
# grpcbox_plugin's gpb options (grpcbox_plugin_prv:compile_pb/4), with
# the module suffix its README configures.
erl -noshell -pa "$ebin" -eval '
[Proto, Include, Out] = init:get_plain_arguments(),
case gpb_compile:file(Proto, [
    {rename, {msg_name, snake_case}},
    {rename, {msg_fqname, base_name}},
    use_packages,
    maps,
    strings_as_binaries,
    {i, Include},
    {report_errors, false},
    {o, Out},
    {module_name_suffix, "_pb"}
]) of
    ok -> halt(0);
    {error, Reason} -> io:format(standard_error, "~ts~n", [gpb_compile:format_error(Reason)]), halt(1)
end.' -extra "$root/interop/proto/interop.proto" "$root/interop/proto" "$out"
