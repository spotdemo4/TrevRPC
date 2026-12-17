# libprotoc

`libprotoc` compiles protobuf schemas in-process with libprotoc, the library protoc is built on, so that a Rust program gets exactly what protoc would produce, editions included, without running protoc. `trevrpc`, the code generator of [TrevRPC](https://trev.zip/llc/TrevRPC), compiles with it. It is not a Google project: it links the libprotoc of the protobuf you build it with.

```sh
cargo add libprotoc
```

```rust
let output = libprotoc::Compiler::new()
    .include("proto")
    .source("generated.proto", generated_source)
    .compile(&["example/v1/greeter.proto"])?;
for diagnostic in output.diagnostics() {
    eprintln!("{}", output.describe(diagnostic)); // proto/example/v1/greeter.proto:3:1: ...
}
let files = output.into_files().map_err(|_| "the protos have errors")?;
std::fs::write("schema.binpb", files.descriptor_set())?;
```

- **The compiler.** A small C++ shim (`src/compile.cc`) sets up libprotoc's descriptor pool and makes the checks after parsing as protoc's command line does: those checks live outside protoc's library, so they are ported from it, with protobuf's BSD notice.
- **Files.** A `Compiler` reads each file from its include directories, in order, then its in-memory sources, then the well-known types (`google/protobuf/**/*.proto`) of the protobuf it links, whose sources it carries. `compile_with` takes a callback instead, for callers that find files their own way. Errors and warnings come back as data, and `Output::describe` prints them as protoc does, with the path each file was read from.
- **Output.** `FileSet::descriptor_set` is protoc's `--descriptor_set_out` with `--include_imports` and `--include_source_info`, byte for byte, and `retained_descriptor_set` keeps the source-retention options, as `--retain_options` does. `FileSet::code_generator_request` is the request protoc sends a code generator, and `FileSet::check_support` makes protoc's checks of what a generator's response declares: proto3 optional fields and editions.
- **The descriptors.** `descriptor::File` decodes the little the crate reads of a `FileDescriptorProto` (imports, the types it defines and refers to, the edition), so that files of any edition decode; `File::retained` and `File::stripped` keep every byte libprotoc encoded.

## Building

It needs protobuf 36 or later, found with pkg-config (`protobuf.pc`), with its headers, libprotoc and a C++20 compiler. Static targets link libprotoc, libprotobuf and Abseil statically. The `protobuf` packages of Nix, Homebrew and Arch Linux have them. Debian, Ubuntu, Fedora and Alpine ship an older protobuf, so build it from source there and point `PKG_CONFIG_PATH` at its `lib/pkgconfig`. The well-known types the crate carries are those of the protobuf it builds with. TrevRPC's Nix builds and dev shell have all of it.

## License

The crate is MIT, except `src/compile.cc`'s port of protoc's checks, which is BSD-3-Clause, as libprotoc and libprotobuf are (see `THIRD-PARTY-LICENSES`). Programs built with it also contain libprotoc and libprotobuf, and Abseil (Apache-2.0).
