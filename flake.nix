{
  description = "Protobuf over QUIC, HTTP/3 & WebTransport";

  nixConfig = {
    extra-substituters = [
      "https://nix.trev.zip"
    ];
    extra-trusted-public-keys = [
      "trev:I39N/EsnHkvfmsbx8RUW+ia5dOzojTQNCTzKYij1chU="
    ];
  };

  inputs = {
    systems.url = "github:spotdemo4/systems";
    nixpkgs.url = "github:nixos/nixpkgs/nixpkgs-unstable";
    trevpkgs = {
      url = "github:spotdemo4/trevpkgs";
      inputs.systems.follows = "systems";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    gomod2nix = {
      url = "github:nix-community/gomod2nix";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.flake-utils.inputs.systems.follows = "systems";
    };
  };

  outputs =
    {
      self,
      trevpkgs,
      gomod2nix,
      ...
    }:
    trevpkgs.libs.mkFlake (
      system: pkgs:
      let
        # The Erlang packages' and checks' scope, whose builds and checks run the VM with one
        # scheduler (see trevrpc-erlang/scope.nix).
        erlang = pkgs.callPackage ./trevrpc-erlang/scope.nix { };
      in
      {

        # nix develop [#...]
        devShells = {
          default = pkgs.mkShell {
            shellHook = ''
              ${pkgs.trev.shellhook.ref}
              for chromium in "$PLAYWRIGHT_BROWSERS_PATH"/chromium-*/chrome-linux*/chrome; do
                export TREVRPC_BROWSER_CHROMIUM="$chromium"
                break
              done
              for firefox in "$PLAYWRIGHT_BROWSERS_PATH"/firefox-*/firefox/firefox; do
                export TREVRPC_BROWSER_FIREFOX="$firefox"
                break
              done
            '';
            env = {
              GOTOOLCHAIN = "local";
              RUST_SRC_PATH = pkgs.rustPlatform.rustLibSrc;
              PLAYWRIGHT_BROWSERS_PATH = "${pkgs.playwright-driver.browsers}";
              # The libzstd module that `npm run build` embeds in @trevrpc/zstd.
              TREVRPC_ZSTD_WASM = "${self.packages.${system}.trevrpc-js-zstd.wasm}/libzstd.wasm";
            };
            packages = with pkgs; [
              # rust
              rustc
              cargo
              rust-analyzer
              rustfmt
              clippy
              cargo-audit
              pkg-config # finds protobuf's libprotoc for the code generator (cli/libprotoc/build.rs)

              # go
              trev.go-latest
              gopls
              gotools
              golangci-lint
              protobuf
              trev.benchstat

              # javascript
              nodejs_26
              playwright-driver.browsers
              oxlint
              typescript

              # kotlin / android
              jdk25
              gradle_9
              self.packages.${system}.trevrpc-kotlin.androidSdk
              trev.kotlin-lsp
              ktlint

              # python
              python3
              ruff
              pyrefly
              uv

              # swift: swift, swiftpm, swift-format, and sourcekit-lsp with the clangd it needs to
              # load a package
              swift-toolchain

              # erlang / gleam
              beamMinimal29Packages.erlang
              beamMinimal29Packages.rebar3
              erlfmt
              erlang-language-platform
              gleam

              vscode-json-languageserver # json
              yaml-language-server # yaml
              tombi # toml
              oxfmt # format

              # nix
              nixd
              nixfmt
              statix
              deadnix

              # protobuf
              buf

              # acme (the TLS-ALPN-01 tests)
              pebble

              # util
              treefmt
              trev.bumper
              gomod2nix.packages.${system}.default
              jq
              openssl
            ];
          };

          bump = pkgs.mkShell {
            packages = with pkgs; [
              trev.bumper
            ];
          };

          # The Android interop harness and every server, for the android workflow. The shell is
          # only offered where the harness builds.
          android = pkgs.mkShell {
            packages = with self.packages.${system}; [
              trevrpc-kotlin.interopAndroid
              trevrpc-erlang-interop
              trevrpc-go-interop
              trevrpc-rust
            ];
            meta.platforms = self.packages.${system}.trevrpc-kotlin.interopAndroid.meta.platforms;
          };

          # The interop runner and every server, for the safari and ios workflows on macOS. Without
          # a C compiler, so that Xcode builds the Swift client: a stdenv with one points
          # DEVELOPER_DIR and SDKROOT at nixpkgs' macOS SDK and puts its own xcrun on the PATH.
          interop = pkgs.mkShellNoCC {
            packages = [
              pkgs.jq
            ]
            ++ (with self.packages.${system}; [
              trevrpc-erlang-interop
              trevrpc-go-interop
              trevrpc-interop
              trevrpc-rust
            ]);
          };

          release = pkgs.mkShell {
            packages = with pkgs; [
              trev.flake-release
              # git subtree, which splits trevrpc-swift out for its GitHub mirror, and ssh, which
              # pushes it there
              git
              openssh
              # protobuf
              buf
              # rust
              rustc
              cargo
              # protoc, for the build script of prost-protovalidate-types, which cargo publish runs
              # when it verifies trevrpc-protovalidate, and libprotoc, which libprotoc's build script
              # finds with pkg-config when it verifies that crate
              protobuf
              pkg-config
              # go
              trev.go-latest
              # javascript
              nodejs_26
              # kotlin
              jdk25
              gradle_9
              python3
              # python: flake-release builds and uploads the distributions with uv
              uv
              # erlang and gleam: gleam publishes trevrpc on the runtime's Erlang/OTP 29, builds its
              # rebar3 dependencies with rebar3, and runs escript
              beamMinimal29Packages.erlang
              beamMinimal29Packages.rebar3
              gleam
            ];
          };

          # git, which pushes wiki/ to the project wiki, for the wiki workflow
          wiki = pkgs.mkShellNoCC {
            packages = with pkgs; [
              git
            ];
          };

          update = pkgs.mkShell {
            packages = with pkgs; [
              trev.renovate
              # rust
              rustc
              cargo
              # go
              trev.go-latest
              gomod2nix.packages.${system}.default
              # javascript
              nodejs_26
              # kotlin
              jdk25
              gradle_9
              # gleam: the gleam manager updates trevrpc-erlang/manifest.toml with it
              gleam
              # python: the pep621 manager updates the uv.lock files with uv
              uv
              python314
            ];
          };

          vulnerable = pkgs.mkShell {
            packages = with pkgs; [
              # rust
              cargo-audit
              # go
              trev.go-latest
              govulncheck
              # javascript
              nodejs_26
              # kotlin and swift
              osv-scanner
              # python
              uv
              # erlang, elixir and gleam: go_over clones its advisory database with git
              trev.go-over
              git
              # nix
              flake-checker
              # actions
              zizmor
            ];
          };
        };

        # nix run [#...]
        apps = pkgs.trev.libs.mkApps {
          # The Go modules' go.sum and gomod2nix.toml files, and the generated code they commit.
          # Renovate runs it after updating Go modules. The generators are tool dependencies pinned
          # in go.mod, so an update can change their output, which each package's
          # TestGeneratedCodeMatchesProto fails on until -update rewrites it.
          update-go-deps = {
            packages = [
              pkgs.trev.go-latest
              pkgs.protobuf
              gomod2nix.packages.${system}.default
            ];
            script = ''
              for module in trevrpc-go trevrpc-go/qmux trevrpc-go/oteltrevrpc trevrpc-go/protovalidatetrevrpc trevrpc-go/cmd/trevrpc-interop bench/baseline/go; do
                go -C "$module" mod tidy
                gomod2nix generate --with-deps --dir "$module"
              done

              go -C trevrpc-go test ./trevrpcpb -run '^TestGeneratedCodeMatchesProto$' -update
              go -C trevrpc-go/cmd/trevrpc-interop test ./interoppb -run '^TestGeneratedCodeMatchesProto$' -update
              go -C bench/baseline/go test ./echopb -run '^TestGeneratedCodeMatchesProto$' -update
            '';
          };

          update-kotlin-deps = {
            packages = with pkgs; [
              jdk25
            ];
            script = ''
              export ANDROID_HOME=${self.packages.${system}.trevrpc-kotlin.androidSdk}/libexec/android-sdk
              export ANDROID_SDK_ROOT=$ANDROID_HOME
              trevrpc-kotlin/gradlew \
                --project-dir trevrpc-kotlin \
                --no-configuration-cache \
                --refresh-dependencies \
                --write-locks \
                --write-verification-metadata sha256 \
                -PtrevrpcAndroidInterop=true \
                updateGradleDependencyState

              update_script=$(nix build .#trevrpc-kotlin.interopAndroidApks.mitmCache.updateScript --no-link --print-out-paths)
              USE_BWRAP=0 "$update_script"
            '';
          };

          # trevrpc's rebar3 files, from gleam.toml and manifest.toml (see the script), and the
          # interop bindings, which gpb generates. Renovate runs it after updating them, with
          # NAME@VERSION for the package it updated, which it first moves to VERSION in every
          # manifest.toml with gleam. The plugin is built from the files the sync just wrote, so an
          # update of gpb, which changes its output, rewrites the bindings that the
          # trevrpc-erlang-interop-generated check holds to it.
          sync-erlang-deps = {
            packages = with pkgs; [
              python3
              gleam
              protobuf
            ];
            # The tarballs it downloads from repo.hex.pm need CA certificates, which a runner may not
            # point Python at.
            script = ''
              export SSL_CERT_FILE="''${SSL_CERT_FILE:-${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt}"
              python3 -I trevrpc-erlang/erlang_deps.py sync "$@"

              plugin=$(nix build --no-link --print-out-paths .#trevrpc-erlang.protocGen)
              PROTOC_GEN_TREVRPC_ERLANG="$plugin/bin/protoc-gen-trevrpc-erlang" \
                bash trevrpc-erlang/interop/generate.sh
            '';
          };

          # trevrpc-swift's Package.resolved, resolved again from Package.swift. Renovate edits only
          # the pins of the packages it updates, so it runs this afterwards to resolve their
          # dependencies. With --update, as lock file maintenance runs it, every pin moves to the
          # newest version Package.swift allows. The Nix package fetches each pin by its commit, so
          # there is no hash to refresh.
          #
          # It does the same for the Swift baseline of the load benchmarks, and regenerates its
          # committed bindings with the generators of the versions it resolved, whose output its
          # generated check compares against.
          update-swift-deps = {
            packages = with pkgs; [
              git
              protobuf
              swift
              swiftpm
            ];
            script = ''
              case "''${1-}" in
                "") command=resolve ;;
                --update) command=update ;;
                *)
                  echo "usage: update-swift-deps [--update]" >&2
                  exit 1
                  ;;
              esac

              scratch=$(mktemp -d)
              trap 'rm -rf -- "$scratch"' EXIT
              swift package --package-path trevrpc-swift --scratch-path "$scratch/trevrpc" "$command"

              baseline=bench/baseline/swift
              swift package --package-path "$baseline" --scratch-path "$scratch/baseline" "$command"
              for plugin in protoc-gen-swift protoc-gen-grpc-swift-2; do
                swift build --package-path "$baseline" --scratch-path "$scratch/baseline" --product "$plugin"
              done
              PATH="$scratch/baseline/debug:$PATH" "$baseline/generate.sh"
            '';
          };

          sync-playwright = {
            packages = [ pkgs.nodejs_26 ];
            script = ''
              export PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1
              npm install \
                --prefix trevrpc-js \
                --package-lock-only \
                --ignore-scripts \
                --no-audit \
                --no-fund \
                --save-dev \
                --save-exact \
                "playwright@${pkgs.playwright-driver.version}"
            '';
          };

        };

        # nix build [#...]
        packages =
          let
            wireGolden = ./testdata/wire-golden-vectors.txt;
            qmuxGolden = ./testdata/qmux-golden-vectors.txt;
            zstdGolden = ./testdata/zstd-golden-vectors.txt;
            fieldsGolden = ./testdata/fields-golden-vectors.txt;
            interopProto = ./interop/proto;
            interopHarness = ./interop/harness.py;
            trevrpcProto = ./proto;
            licenseFile = ./LICENSE;
            # The sources of the crates the rust release job publishes (see nix/crate-source.nix).
            crateSource = pkgs.callPackage ./nix/crate-source.nix { inherit licenseFile; };
          in
          {
            # go
            trevrpc-go = pkgs.callPackage ./trevrpc-go {
              inherit
                wireGolden
                zstdGolden
                fieldsGolden
                trevrpcProto
                ;
            };
            trevrpc-go-qmux = pkgs.callPackage ./trevrpc-go/qmux {
              inherit qmuxGolden;
            };
            trevrpc-go-otel = pkgs.callPackage ./trevrpc-go/oteltrevrpc { };
            trevrpc-go-protovalidate = pkgs.callPackage ./trevrpc-go/protovalidatetrevrpc { };
            # The Go interop and load benchmark executable, a module of its own so that the
            # TrevRPC module does not depend on protovalidate.
            trevrpc-go-interop = pkgs.callPackage ./trevrpc-go/cmd/trevrpc-interop {
              inherit
                zstdGolden
                interopProto
                trevrpcProto
                ;
            };

            # rust
            trevrpc-rust = pkgs.callPackage ./trevrpc-rust {
              inherit
                wireGolden
                qmuxGolden
                zstdGolden
                fieldsGolden
                interopProto
                trevrpcProto
                licenseFile
                ;
            };
            trevrpc-rust-otel = pkgs.callPackage ./trevrpc-rust/crates/trevrpc-opentelemetry {
              inherit crateSource;
            };
            trevrpc-rust-protovalidate = pkgs.callPackage ./trevrpc-rust/crates/trevrpc-protovalidate {
              inherit crateSource;
            };
            # The source of the protoc-gen-trevrpc-rust crate, which the release publishes to
            # crates.io; the trevrpc-rust package builds the executable.
            trevrpc-rust-protoc-gen = pkgs.callPackage ./trevrpc-rust/crates/protoc-gen-trevrpc-rust {
              inherit crateSource;
            };

            # erlang
            trevrpc-erlang = erlang.callPackage ./trevrpc-erlang {
              inherit
                wireGolden
                zstdGolden
                fieldsGolden
                trevrpcProto
                ;
              qmux = self.packages.${system}.trevrpc-erlang-qmux;
            };
            trevrpc-erlang-qmux = erlang.callPackage ./trevrpc-erlang/qmux {
              inherit qmuxGolden;
            };
            trevrpc-erlang-otel = erlang.callPackage ./trevrpc-erlang/opentelemetry { };
            trevrpc-erlang-autocert = erlang.callPackage ./trevrpc-erlang/autocert { };
            trevrpc-erlang-protovalidate = erlang.callPackage ./trevrpc-erlang/protovalidate {
              inherit (self.packages.${system}) trevrpc-erlang;
              qmux = self.packages.${system}.trevrpc-erlang-qmux;
            };
            trevrpc-erlang-interop = erlang.callPackage ./trevrpc-erlang/interop {
              inherit (self.packages.${system})
                trevrpc-erlang
                trevrpc-erlang-protovalidate
                ;
              qmux = self.packages.${system}.trevrpc-erlang-qmux;
            };
            # The sources of the protoc plugins' Hex packages, which the release publishes: the
            # Erlang and Elixir plugins with rebar3, which `mix escript.install hex` installs, and
            # the Gleam plugin with Gleam, which Gleam projects run with `gleam run -m`. The
            # trevrpc-erlang package builds and tests the plugins.
            trevrpc-erlang-protoc-gen-erlang = erlang.callPackage ./trevrpc-erlang/hex-source.nix { } {
              pname = "trevrpc-erlang-protoc-gen-erlang";
              inherit (self.packages.${system}.trevrpc-erlang.protocGen) version;
              directory = ./trevrpc-erlang/protoc-gen-trevrpc-erlang;
              description = "protoc plugin generating Erlang code for TrevRPC services";
            };
            trevrpc-erlang-protoc-gen-gleam = erlang.callPackage ./trevrpc-erlang/hex-source.nix { } {
              pname = "trevrpc-erlang-protoc-gen-gleam";
              inherit (self.packages.${system}.trevrpc-erlang.protocGenGleam) version;
              directory = ./trevrpc-erlang/protoc-gen-trevrpc-gleam;
              dependencies = [ ./trevrpc-erlang/protoc-gen-trevrpc-erlang ];
              description = "protoc plugin generating Gleam code for TrevRPC services";
            };
            trevrpc-erlang-protoc-gen-elixir = erlang.callPackage ./trevrpc-erlang/hex-source.nix { } {
              pname = "trevrpc-erlang-protoc-gen-elixir";
              inherit (self.packages.${system}.trevrpc-erlang.protocGenElixir) version;
              directory = ./trevrpc-erlang/protoc-gen-trevrpc-elixir;
              dependencies = [ ./trevrpc-erlang/protoc-gen-trevrpc-erlang ];
              description = "protoc plugin generating Elixir code for TrevRPC services";
            };

            # javascript
            trevrpc-js = pkgs.callPackage ./trevrpc-js {
              inherit (self.packages.${system})
                trevrpc-js-qmux
                trevrpc-js-zstd
                ;
              inherit
                wireGolden
                zstdGolden
                fieldsGolden
                interopProto
                trevrpcProto
                ;
            };
            trevrpc-js-qmux = pkgs.callPackage ./trevrpc-js/qmux {
              inherit qmuxGolden;
            };
            trevrpc-js-zstd = pkgs.callPackage ./trevrpc-js/zstd {
              inherit zstdGolden;
            };
            trevrpc-js-effect = pkgs.callPackage ./trevrpc-js/effect {
              inherit (self.packages.${system}) trevrpc-js;
            };
            trevrpc-js-protovalidate = pkgs.callPackage ./trevrpc-js/protovalidate {
              inherit (self.packages.${system}) trevrpc-js;
              inherit interopProto;
            };

            # kotlin / android
            trevrpc-kotlin = pkgs.callPackage ./trevrpc-kotlin {
              inherit
                wireGolden
                zstdGolden
                fieldsGolden
                interopProto
                interopHarness
                trevrpcProto
                licenseFile
                ;
            };

            # python
            trevrpc-py = pkgs.callPackage ./trevrpc-py {
              inherit
                wireGolden
                qmuxGolden
                zstdGolden
                fieldsGolden
                ;
            };
            trevrpc-py-interop = pkgs.callPackage ./trevrpc-py/interop {
              inherit (self.packages.${system}) trevrpc-py;
            };

            # swift
            trevrpc-swift = pkgs.callPackage ./trevrpc-swift {
              inherit
                wireGolden
                qmuxGolden
                zstdGolden
                fieldsGolden
                ;
            };

            # code generator
            # nix run .#trevrpc-cli -- generate ...: the code generator; see cli/README.md. Its static
            # executable is trevrpc-cli.x86_64-unknown-linux-musl (or aarch64-unknown-linux-musl).
            trevrpc-cli = pkgs.callPackage ./cli {
              inherit
                interopProto
                trevrpcProto
                licenseFile
                ;
            };
            # The source of the libprotoc crate, which the release publishes to crates.io; trevrpc-cli
            # builds and tests it.
            trevrpc-cli-libprotoc = pkgs.callPackage ./cli/libprotoc {
              inherit crateSource;
            };

            # interop
            # nix run .#trevrpc-interop: the interop matrix; see interop/README.md.
            trevrpc-interop = pkgs.callPackage ./interop {
              inherit (self.packages.${system})
                trevrpc-erlang-interop
                trevrpc-go-interop
                trevrpc-js
                trevrpc-py-interop
                trevrpc-rust
                trevrpc-swift
                ;
            };

            # bench
            # nix run .#trevrpc-bench: the load benchmarks; see bench/README.md.
            trevrpc-bench = pkgs.callPackage ./bench {
              inherit (self.packages.${system})
                trevrpc-bench-baseline-go
                trevrpc-bench-baseline-python
                trevrpc-bench-baseline-rust
                trevrpc-bench-baseline-swift
                trevrpc-go-interop
                trevrpc-js
                trevrpc-py-interop
                trevrpc-rust
                trevrpc-swift
                ;
            };
            # nix run .#trevrpc-bench-micro: the Go and Rust microbenchmarks, from the checkout.
            trevrpc-bench-micro = pkgs.callPackage ./bench/micro.nix { };
            # Each runtime's stock gRPC and Connect libraries, which the load benchmarks compare
            # TrevRPC with; see bench/baseline/README.md.
            trevrpc-bench-baseline-go = pkgs.callPackage ./bench/baseline/go {
              inherit interopProto;
            };
            trevrpc-bench-baseline-rust = pkgs.callPackage ./bench/baseline/rust {
              inherit interopProto;
            };
            trevrpc-bench-baseline-erlang = erlang.callPackage ./bench/baseline/erlang {
              inherit interopProto;
            };
            trevrpc-bench-baseline-python = pkgs.callPackage ./bench/baseline/python {
              inherit interopProto;
            };
            trevrpc-bench-baseline-swift = pkgs.callPackage ./bench/baseline/swift {
              inherit interopProto;
            };

            # web
            # nix run .#trevrpc-web: the website, a static site in web/, with the server that serves
            # it; its files alone are trevrpc-web.site.
            trevrpc-web = pkgs.callPackage ./web { };
          };

        # nix build .#images.<system>.trevrpc-web: the website's container image (see web/README.md).
        images = {
          trevrpc-web = pkgs.trev.libs.mkImage {
            src = self.packages.${system}.trevrpc-web;
            config.ExposedPorts."${toString self.packages.${system}.trevrpc-web.port}/tcp" = { };
          };
        };

        # nix fmt
        formatter = pkgs.treefmt.withConfig {
          configFile = ./treefmt.toml;
          runtimeInputs = with pkgs; [
            rustfmt
            golangci-lint
            trev.go-latest
            nixfmt
            oxfmt
            ktlint
            ruff
            buf
            erlfmt
            gleam
            swift-format
          ];
        };

        # nix flake check, which also builds every package as the check package_<name>
        checks =
          let
            packages = self.packages.${system};

            # A directory's checks.nix, whose checks are named after the group: lint in the
            # trevrpc-go group is trevrpc-go-lint.
            callChecks = path: pkgs.trev.libs.callChecks path { inherit self; };
          in
          pkgs.trev.libs.mkChecks {
            trevrpc-erlang = pkgs.trev.libs.callChecks ./trevrpc-erlang {
              inherit self;
              inherit (erlang) beamMinimal29Packages callPackage erlangBuildEnv;
            };
            trevrpc-go = callChecks ./trevrpc-go;
            trevrpc-js = callChecks ./trevrpc-js;
            trevrpc-kotlin = callChecks ./trevrpc-kotlin;
            trevrpc-py = callChecks ./trevrpc-py;
            trevrpc-rust = callChecks ./trevrpc-rust;
            trevrpc-swift = callChecks ./trevrpc-swift;
            trevrpc-bench-baseline-go = callChecks ./bench/baseline/go;
            trevrpc-bench-baseline-rust = callChecks ./bench/baseline/rust;
            trevrpc-bench-baseline-erlang = callChecks ./bench/baseline/erlang;
            trevrpc-bench-baseline-python = callChecks ./bench/baseline/python;
            trevrpc-bench-baseline-swift = callChecks ./bench/baseline/swift;
            trevrpc-cli = callChecks ./cli;
            trevrpc-web = callChecks ./web;

            bench = pkgs.callPackage ./bench/check.nix {
              inherit (packages) trevrpc-bench;
            };
            interop = pkgs.callPackage ./interop/check.nix {
              inherit (packages) trevrpc-interop;
            };

            protobuf-lint = {
              root = ./proto;
              filter = file: file.hasExt "proto" || file.hasExt "yaml" || file.hasExt "md";
              packages = with pkgs; [
                buf
              ];
              script = ''
                export BUF_CACHE_DIR=$(mktemp -d)
                buf lint
                buf format --diff --exit-code
                buf build -o /dev/null
              '';
            };

            nix = {
              root = ./.;
              filter = file: file.hasExt "nix";
              packages = with pkgs; [
                nixfmt
                statix
                deadnix
              ];
              script = ''
                nixfmt --check "$file"
                statix check "$file"
                deadnix --fail "$file"
              '';
            };

            shell-lint = {
              root = ./.;
              filter = file: file.hasExt "sh";
              packages = with pkgs; [
                shellcheck
              ];
              script = ''
                shellcheck --external-sources "$file"
              '';
            };

            python-lint = {
              root = ./.;
              filter = file: file.hasExt "py";
              include = [
                ./pyproject.toml
                ./bench/pyrefly.toml
                ./trevrpc-kotlin/interop-android/pyrefly.toml
              ];
              packages = with pkgs; [
                ruff
                pyrefly
              ];
              # bench/ and trevrpc-kotlin/interop-android/ have their own configs, which pyrefly
              # uses for the files it is given. The Python baseline imports grpcio, connect-py and
              # code it generates, which only its own package has, so its typecheck check checks it.
              script = ''
                ruff check
                ruff format --check
                pyrefly check --min-severity warn
                pyrefly check --min-severity warn --project-excludes 'bench/baseline/python/**' \
                  bench trevrpc-kotlin/interop-android
              '';
            };

            # The unit tests of the interop and bench runners, which interop/runner.nix packages, of
            # sync-erlang-deps, and of scripts/.
            python-test = {
              root = ./.;
              files = [
                ./interop
                ./bench
                ./trevrpc-erlang
                ./scripts
                # The bench tests check that the tables skip what the Android client refuses.
                ./trevrpc-kotlin/interop-android/bench.py
              ];
              filter = file: file.hasExt "py";
              # The interop runner takes its compression dictionary from these, erlang_deps's tests
              # render the runtime's locks, and the bench tests read the Android client's scenarios.
              include = [
                ./trevrpc-kotlin/interop-android/src/main/kotlin/zip/trev/trevrpc/interop/bench/BenchConfig.kt
                ./testdata/zstd-golden-vectors.txt
                ./trevrpc-erlang/rebar.lock
                ./trevrpc-erlang/interop/rebar.lock
                ./trevrpc-erlang/protovalidate/rebar.lock
              ];
              # The harness makes certificates with openssl, and the bench tests train the benchmark
              # dictionary with zstd and build the emulated link in namespaces with unshare and tc.
              packages =
                with pkgs;
                [
                  python3
                  openssl
                  zstd
                ]
                ++ lib.optionals stdenv.hostPlatform.isLinux [
                  util-linux
                  iproute2
                ];
              script = ''
                python3 -I -m unittest discover -s interop
                python3 -I -m unittest discover -s bench
                python3 -I -m unittest discover -s trevrpc-erlang
                python3 -I -m unittest discover -s scripts
              '';
            };

            # That Zed and VS Code open the files .gitattributes marks generated or vendored read-only.
            read-only-files = {
              root = ./.;
              files = [
                ./.gitattributes
                ./.zed/settings.json
                ./.vscode/settings.json
                ./scripts/check_read_only_files.py
              ];
              packages = with pkgs; [
                python3
              ];
              script = ''
                python3 -I scripts/check_read_only_files.py
              '';
            };

            actions-gh = {
              root = ./.github/workflows;
              filter = file: file.hasExt "yaml";
              packages = with pkgs; [
                action-validator
                zizmor
              ];
              script = ''
                action-validator "$file"
                zizmor --offline "$file"
              '';
            };

            actions-fj = {
              root = ./.forgejo/workflows;
              filter = file: file.hasExt "yaml";
              packages = with pkgs; [
                forgejo-runner
                zizmor
              ];
              script = ''
                forgejo-runner validate --workflow --path "$file"
                zizmor --offline "$file"
              '';
            };

            renovate-fj = {
              root = ./.forgejo;
              files = ./.forgejo/renovate.jsonc;
              packages = with pkgs; [
                trev.renovate
              ];
              script = ''
                renovate-config-validator renovate.jsonc
              '';
            };

            config = {
              root = ./.;
              filter =
                file:
                file.hasExt "json"
                || file.hasExt "jsonc"
                || file.hasExt "yaml"
                || file.hasExt "toml"
                || file.hasExt "md";
              packages = with pkgs; [
                oxfmt
              ];
              script = ''
                oxfmt --check
              '';
            };
          };
      }
    );
}
