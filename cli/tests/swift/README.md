The protos the Swift client generator is tested on, by `../swift_generator.rs`, which lists the
options each directory runs with. `expected/` holds what each run generates, or the error it
prints, as `protoc-gen-trevrpc-swift`, the Swift plugin the generator was ported from, generated
them. The `mappings/*.txt` files are `ProtoPathModuleMappings` files, in protobuf text format.
