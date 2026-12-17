#!/usr/bin/env bash
# Generates the Echo bindings from interop/proto/interop.proto, or $TREVRPC_INTEROP_PROTO's, into
# DIR/gen (by default gen/ next to this script, which git ignores) with each library's own
# generators: grpcio-tools' protoc with its Python and gRPC plugins for grpcio, on Google's protobuf
# runtime, and protoc-gen-py and protoc-gen-connectrpc for connect-py, on protobuf-py, its default.
# The generators come from the `generate` dependency group: PATH's python and plugins, or .venv's
# when PATH's python has no grpc_tools. The package generates the bindings when it builds, so they
# are never committed: the gRPC module checks that grpcio is at least the grpcio-tools that
# generated it, which every update of the two would otherwise have to regenerate.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
proto=${TREVRPC_INTEROP_PROTO:-$here/../../../interop/proto}
parent=${1:-$here}

python=python3
if ! "$python" -c 'import grpc_tools' 2>/dev/null; then
	python=$here/.venv/bin/python
fi
bin=$(dirname "$(command -v "$python")")

rm -rf "$parent/gen"
mkdir -p "$parent/gen"
touch "$parent/gen/__init__.py"
# grpcio's modules import each other by the proto's path, which the virtual path gen/interop.proto
# makes `from gen import interop_pb2`; connect-py's import each other relatively.
"$python" -m grpc_tools.protoc -I "gen=$proto" \
	--python_out="$parent" --pyi_out="$parent" --grpc_python_out="$parent" \
	gen/interop.proto
"$python" -m grpc_tools.protoc -I "$proto" \
	--plugin=protoc-gen-py="$bin/protoc-gen-py" --py_out="$parent/gen" \
	--plugin=protoc-gen-connectrpc="$bin/protoc-gen-connectrpc" --connectrpc_out="$parent/gen" \
	interop.proto
