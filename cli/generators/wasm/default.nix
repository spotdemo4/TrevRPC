{
  stdenv,
  rustPlatform,
  cargo,
  rustc,
  lld,
  binaryen,
  # The code generator's source, a workspace this crate belongs to.
  src,
  lockFile,
}:
# The Go service generator as WebAssembly: $out/trevrpc-go.wasm, which protoc-gen-trevrpc-go embeds
# from trevrpc-go/cmd/protoc-gen-trevrpc-go/trevrpc-go.wasm. `nix run .#sync-go-wasm` copies it
# there, and the trevrpc-cli-go-wasm check fails until the copy matches, so the module must come
# out byte for byte the same on every machine: the paths its panic messages carry are remapped to
# fixed ones. Both use the x86_64-linux build on every system, as nixpkgs builds Rust's standard
# library for WebAssembly on each platform with crate hashes of its own, which the module's symbols
# and type IDs carry. Its size is optimized for, as Go modules download it with the runtime.
stdenv.mkDerivation {
  pname = "trevrpc-go-wasm";
  version = "0.0.0";

  inherit src;
  sourceRoot = "${src.name}/cli";

  cargoDeps = rustPlatform.importCargoLock { inherit lockFile; };

  nativeBuildInputs = [
    rustPlatform.cargoSetupHook
    cargo
    rustc
    lld
    binaryen
  ];

  env = {
    CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_LINKER = "${lld}/bin/wasm-ld";
    CARGO_PROFILE_RELEASE_OPT_LEVEL = "s";
    CARGO_PROFILE_RELEASE_LTO = "fat";
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "1";
    CARGO_PROFILE_RELEASE_PANIC = "abort";
    CARGO_PROFILE_RELEASE_STRIP = "true";
  };

  buildPhase = ''
    runHook preBuild
    # The sources and the vendored crates are under the build directory, whose path differs
    # between machines.
    export RUSTFLAGS="--remap-path-prefix=$NIX_BUILD_TOP=/trevrpc"
    cargo build --offline --release --package trevrpc-go-wasm --target wasm32-unknown-unknown
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
      --enable-mutable-globals --enable-multivalue --enable-reference-types \
      --strip-debug --strip-producers \
      target/wasm32-unknown-unknown/release/trevrpc_go_wasm.wasm -o "$out/trevrpc-go.wasm"
    for path in "$NIX_BUILD_TOP" "$NIX_STORE"; do
      if grep -aqF "$path/" "$out/trevrpc-go.wasm"; then
        echo "trevrpc-go.wasm holds a path under $path, which differs between machines" >&2
        exit 1
      fi
    done
    runHook postInstall
  '';

  meta.description = "The Go service generator as the WebAssembly module protoc-gen-trevrpc-go runs";
}
