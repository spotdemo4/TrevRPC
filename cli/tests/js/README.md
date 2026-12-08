The protos the JavaScript codec generator is tested on, by `../js_generator.rs`, which lists the
options each directory runs with. `expected/` holds what each run generates, or the error it
prints, as `protoc-gen-trevrpc-js`, the Node plugin the generator was ported from, generated them.

- `shapes`: proto3 messages of every field type and label, nested, imported and well-known
  messages, wrapper and `Struct` fields, names that need escaping, and files of services or enums
  only.
- `options`: a few messages, on which each option runs.
- `legacy`: proto2 and editions files, whose messages protobuf-es reads and writes.
- `imports/app`: messages of imported files that aren't generated (`imports/vendor`, which its
  `trevrpc.toml` includes).
