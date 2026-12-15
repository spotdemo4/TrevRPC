The protos `protoc-gen-trevrpc-js` is tested on, as `trevrpc` runs it, by `../js_generator.rs`,
which lists the options each directory runs with. `expected/` holds what each run generates, or the
error `trevrpc` prints.

- `shapes`: proto3 messages of every field type and label, nested, imported and well-known
  messages, wrapper and `Struct` fields, names that need escaping, and files of services or enums
  only.
- `options`: a few messages, on which each option runs.
- `legacy`: proto2 and editions files: groups, closed enums, required fields, defaults, and a
  message with a wrapper field, which protobuf-es reads and writes.
- `imports/app`: messages of imported files that aren't generated (`imports/vendor`, which its
  `trevrpc.toml` includes).
