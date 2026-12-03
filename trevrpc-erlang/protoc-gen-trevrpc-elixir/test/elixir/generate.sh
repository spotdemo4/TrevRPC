#!/usr/bin/env bash
# Generates Elixir code from proto/ into gen/ with
# protoc-gen-trevrpc-elixir. PROTOC_GEN_TREVRPC_ELIXIR names the plugin;
# without it, it is built from ../.. with rebar3. TREVRPC_PROTO names the
# directory of trevrpc/options.proto, the repository's proto/ by default.
# buf/validate/validate.proto comes from the repository's interop/proto. The
# descriptor set protoc writes for validated.proto, gen/validated.binpb, is
# what the tests compare the generated module's with.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
cd "$here"

plugin=${PROTOC_GEN_TREVRPC_ELIXIR:-}
if [ -z "$plugin" ]; then
	(cd ../.. && rebar3 escriptize >&2)
	plugin=$here/../../_build/default/bin/protoc-gen-trevrpc-elixir
fi

rm -rf gen
mkdir -p gen
validate=$here/../../../../interop/proto
protoc --plugin=protoc-gen-trevrpc-elixir="$plugin" -I proto -I "${TREVRPC_PROTO:-$here/../../../../proto}" \
	-I "$validate" --trevrpc-elixir_out=module_prefix=Fixture.Rpc:gen \
	fixture/v1/greeter.proto fixture/v1/validated.proto
protoc -I proto -I "$validate" --include_imports --descriptor_set_out=gen/validated.binpb \
	fixture/v1/validated.proto
