The protos `protoc-gen-trevrpc-swift` is tested on, as `trevrpc` runs it, by
`../swift_generator.rs`, which lists the options each directory runs with. `expected/` holds what
each run generates, or the error `trevrpc` prints. The `mappings/*.txt` files are
`ProtoPathModuleMappings` files, in protobuf text format.
