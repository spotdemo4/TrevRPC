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
  # The language whose generator the module runs: the crate's feature of that name, such as go.
  language,
}:
# A generator as WebAssembly: $out/trevrpc-<language>.wasm, which the language's plugin embeds and
# runs. The paths its panic messages carry are remapped to fixed ones, so that it comes out byte for
# byte the same on every machine that builds it for the same system.
#
# Where a package manager fetches the plugin's source, the module is committed beside it, as
# trevrpc-go/cmd/protoc-gen-trevrpc-go/trevrpc-go.wasm is: `nix run .#sync-wasm` copies it there,
# and the trevrpc-cli-wasm check fails until the copy matches. Both use the x86_64-linux build on
# every system, as nixpkgs builds Rust's standard library for WebAssembly on each platform with
# crate hashes of its own, which the module's symbols and type IDs carry. Elsewhere, as in the npm
# package of protoc-gen-trevrpc-js and the jar of protoc-gen-trevrpc-kotlin, the build embeds the
# module. Its size is optimized for, as the
# plugin's users download it.
stdenv.mkDerivation {
  pname = "trevrpc-${language}-wasm";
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
    cargo build --offline --release --package trevrpc-generators-wasm \
      --features ${language} --target wasm32-unknown-unknown
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    module="$out/trevrpc-${language}.wasm"
    wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
      --enable-mutable-globals --enable-multivalue --enable-reference-types \
      --strip-debug --strip-producers \
      target/wasm32-unknown-unknown/release/trevrpc_generators_wasm.wasm -o "$module"
    for path in "$NIX_BUILD_TOP" "$NIX_STORE"; do
      if grep -aqF "$path/" "$module"; then
        echo "trevrpc-${language}.wasm holds a path under $path, which differs between machines" >&2
        exit 1
      fi
    done
    runHook postInstall
  '';

  meta.description = "The ${language} generator as the WebAssembly module protoc-gen-trevrpc-${language} runs";
}
