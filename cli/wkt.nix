# The well-known types (google/protobuf/*.proto) as protoc compiles them, with their comments, which
# the code generator carries as cli/proto/wkt.binpb. protox can't parse current protobuf releases'
# descriptor.proto, and its own copies of the well-known types are older and have no comments, so
# the generator takes protoc's descriptors instead. `nix run .#sync-wkt` copies this into place, and
# the trevrpc-cli-wkt check fails when the checked-in copy differs.
{
  runCommand,
  protobuf,
}:
runCommand "trevrpc-cli-wkt.binpb" { nativeBuildInputs = [ protobuf ]; } ''
  cd ${protobuf}/include
  # In name order, so that the output only changes when protobuf does.
  files=$(find google/protobuf -name '*.proto' | LC_ALL=C sort)
  # shellcheck disable=SC2086
  protoc --include_imports --include_source_info --descriptor_set_out="$out" $files
''
