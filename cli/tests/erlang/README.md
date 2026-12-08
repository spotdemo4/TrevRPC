The protos the Erlang service generator is tested on, by `../erlang_generator.rs`, which lists the
options each directory runs with. `expected/` holds what each run generates, or the error it
prints, as `protoc-gen-trevrpc-erlang`, the plugin the generator was ported from, generates them,
but for gpb's message modules: the generator leaves those to the plugin, which `trevrpc` runs with
`messages_only` beside it, and the test checks the two together against the whole plugin.
