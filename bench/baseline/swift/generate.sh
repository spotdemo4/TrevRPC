#!/usr/bin/env bash
# Regenerates the Echo bindings in Sources/BaselineBench/gen from interop/proto/interop.proto with
# protoc-gen-swift and protoc-gen-grpc-swift-2, the generators of the swift-protobuf and
# grpc-swift-protobuf versions Package.resolved pins. Given a directory, writes them there instead.
# Both plugins come from PATH, or from the package's debug build (swift build --product
# protoc-gen-swift, then --product protoc-gen-grpc-swift-2) without them.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$here/../../..
out=${1:-$here/Sources/BaselineBench/gen}

if ! command -v protoc-gen-grpc-swift-2 >/dev/null; then
	PATH=$here/.build/debug:$PATH
fi

rm -rf "$out"
mkdir -p "$out"
# Internal visibility, as the executable is the only module that uses them, and the client only.
protoc \
	-I "$root/interop/proto" \
	--swift_out="$out" \
	--grpc-swift-2_out="$out" \
	--grpc-swift-2_opt=Server=false,Client=true \
	interop.proto
