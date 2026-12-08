The protos `protoc-gen-trevrpc-erlang` is tested on, as `trevrpc` runs it, by
`../erlang_generator.rs`, which lists the options each directory runs with. `expected/` holds what
each run generates, or the error `trevrpc` prints, but for gpb's files, which are kept as their
first attribute alone: their names are the plugin's, their bodies gpb's.
