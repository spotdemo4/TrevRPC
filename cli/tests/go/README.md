The protos the Go service generator is tested on, by `../go_generator.rs`, which lists the options
each directory runs with. `expected/` holds what each run generates, or the error it prints, as
`protoc-gen-trevrpc-go`'s Go implementation generated them before it ran this generator as
WebAssembly.
