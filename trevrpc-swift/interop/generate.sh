#!/usr/bin/env bash
# Regenerates the interop bindings in gen/ from interop/proto with protoc-gen-swift and
# protoc-gen-trevrpc-swift, and the plugin's own trevrpc/options.pb.swift from proto/. Given a
# directory, writes only the interop bindings, there. Both plugins come from PATH, or from the
# package's debug build (swift build --product protoc-gen-swift --product protoc-gen-trevrpc-swift)
# without them.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$here/../..
out=${1:-$here/gen}

if ! command -v protoc-gen-trevrpc-swift >/dev/null; then
	PATH=$here/../.build/debug:$PATH
fi

# Only what the plugins write goes: the directory may hold other files.
rm -rf "$out"
mkdir -p "$out"
protoc \
	-I "$root/interop/proto" \
	-I "$root/proto" \
	--swift_out="$out" \
	--trevrpc-swift_out="$out" \
	interop.proto compressed.proto unreliable.proto validated.proto live_bench.proto validation_bench.proto editions.proto early_data.proto \
	buf/validate/validate.proto

if [ $# -eq 0 ]; then
	protoc -I "$root/proto" --swift_out="$here/../Sources/protoc-gen-trevrpc-swift" trevrpc/options.proto
fi
