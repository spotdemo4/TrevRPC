{
  androidenv,
  callPackage,
  gnugrep,
  gradle-packages,
  jdk25,
  lib,
  licenseFile,
  makeWrapper,
  protobuf,
  python3,
  openssl,
  runtimeShell,
  stdenvNoCC,
  interopHarness,
  interopProto,
  trevrpcProto,
  wireGolden,
  zstdGolden,
  fieldsGolden,
}:
let
  # The files outside trevrpc-kotlin/ that the Gradle build reads: the license it packages, the
  # golden vectors core's tests and the interop app load, and the protos it generates code from.
  # The interop app's update script runs core's tests as well, so both packages take this set.
  sharedSources = lib.fileset.unions [
    licenseFile
    wireGolden
    zstdGolden
    fieldsGolden
    interopHarness
    interopProto
    trevrpcProto
  ];

  gradleWrapperLines = lib.splitString "\n" (
    builtins.readFile ./gradle/wrapper/gradle-wrapper.properties
  );
  readGradleWrapperProperty =
    name:
    let
      prefix = "${name}=";
      values = map (line: lib.removePrefix prefix line) (
        builtins.filter (lib.hasPrefix prefix) gradleWrapperLines
      );
    in
    if builtins.length values == 1 then
      builtins.head values
    else
      throw "expected exactly one ${name} in gradle-wrapper.properties";
  gradleDistributionUrl = lib.replaceStrings [ "\\:" ] [ ":" ] (
    readGradleWrapperProperty "distributionUrl"
  );
  gradleVersionMatch = builtins.match "https://services[.]gradle[.]org/distributions/gradle-(9[.][0-9]+[.][0-9]+)-bin[.]zip" gradleDistributionUrl;
  gradleVersion =
    if gradleVersionMatch == null then
      throw "gradle-wrapper.properties must use an official Gradle 9 binary distribution"
    else
      builtins.head gradleVersionMatch;
  gradleDistributionSha256 = readGradleWrapperProperty "distributionSha256Sum";
  gradleHash =
    if builtins.match "[0-9a-f]{64}" gradleDistributionSha256 == null then
      throw "distributionSha256Sum in gradle-wrapper.properties must be a lowercase SHA-256 hash"
    else
      builtins.convertHash {
        hash = gradleDistributionSha256;
        hashAlgo = "sha256";
        toHashFormat = "sri";
      };
  gradle9 =
    (gradle-packages.mkGradle {
      version = gradleVersion;
      hash = gradleHash;
      defaultJava = jdk25;
    }).wrapped;

  # SDK for compiling the Android interop app, for the dev shell and for
  # `nix run .#update-kotlin-deps`: the platform and build tools the Gradle build needs. The app has
  # no native code, so it leaves out CMake, which androidenv adds by default on x86_64.
  androidSdk =
    (androidenv.composeAndroidPackages {
      platformVersions = [ "37.0" ];
      buildToolsVersions = [ "37.0.0" ];
      includeCmake = false;
    }).androidsdk;

  # SDK that the interop runner boots its emulator from: adb, avdmanager, the emulator and the one
  # system image run.py uses (DEFAULT_SYSTEM_IMAGE). androidenv adds a system image for every
  # platform version, so this lists only the image's. Each image unpacks to about 8 GB without
  # printing anything, which `nix flake check` would redo after every nixpkgs update, so only the
  # runner (and so only the android workflow) depends on this SDK.
  androidEmulatorSdk =
    (androidenv.composeAndroidPackages {
      platformVersions = [ "33" ];
      buildToolsVersions = [ ];
      includeCmake = false;
      includeEmulator = true;
      # 37.2.13 segfaults (exit -11) in SwiftShader rendering around the CA-install reboots.
      emulatorVersion = "37.2.12";
      includeSystemImages = true;
      systemImageTypes = [ "google_apis" ];
      abiVersions = [ "x86_64" ];
    }).androidsdk;

  # The interop app and its instrumented test, which the flake check builds.
  interopAndroidApks = callPackage ./interop-android {
    inherit androidSdk sharedSources;
    gradle_9 = gradle9;
  };

  # The runner, which installs the APKs on an emulator. The emulator needs KVM and an x86_64 host;
  # meta.platforms restricts it to x86_64-linux.
  interopAndroid = callPackage ./interop-android/runner.nix {
    inherit androidEmulatorSdk interopAndroidApks;
  };

  # The load benchmark's Android client, which runs on a device that adb reaches.
  benchAndroid = callPackage ./interop-android/bench.nix {
    inherit interopAndroidApks;
  };

  # The same client, which can also boot an emulator for bench/run.py --android-emulator. Like
  # the runner, it brings the emulator SDK and its system image, so the flake check leaves it out.
  benchAndroidEmulator = callPackage ./interop-android/bench.nix {
    inherit androidEmulatorSdk interopAndroidApks;
  };
in
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-kotlin";
  version = "1.14.1";
  passthru = {
    inherit
      androidEmulatorSdk
      androidSdk
      benchAndroid
      benchAndroidEmulator
      interopAndroid
      interopAndroidApks
      ;
    # zip.trev.trevrpc:protovalidate and zip.trev.trevrpc:protovalidate-javalite, which this build
    # builds and tests, at their own versions, for flake-release to publish from their directories.
    protovalidate = callPackage ./protovalidate { trevrpc-kotlin = final.finalPackage; };
    protovalidate-javalite = callPackage ./protovalidate-javalite {
      trevrpc-kotlin = final.finalPackage;
    };
  };

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      sharedSources
      # The flake's checks of the package, which the build doesn't read.
      (lib.fileset.difference ./. ./checks.nix)
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-kotlin";

  nativeBuildInputs = [
    gradle9
    jdk25
    makeWrapper
    openssl
    protobuf
    python3
  ];

  mitmCache = gradle9.fetchDeps {
    pkg = final.finalPackage;
    data = ./gradle/deps.json;
    bwrapFlags = ''--ro-bind "$PWD" "$PWD" --dir /bin --symlink ${runtimeShell} /bin/sh'';
  };
  __darwinAllowLocalNetworking = true;

  # Both caches start empty in every build, and Dokka's tasks discard the configuration cache.
  gradleFlags = [
    "-Dorg.gradle.java.home=${jdk25.home}"
    "--no-build-cache"
    "--no-configuration-cache"
  ];
  # One Gradle run builds, tests and verifies: each run starts a JVM and configures the build from
  # nothing, and a second run would also stage the Maven repository again.
  gradleBuildTask = [
    "stageMavenRepository"
    ":protoc-gen-trevrpc-kotlin:installDist"
    "check"
    "verifyStagedMavenRepository"
  ];
  gradleUpdateScript = ''
    runHook preBuild
    gradle --no-configuration-cache --write-locks \
      updateGradleDependencyState \
      stageMavenRepository \
      :core:test \
      :transport-cronet:test \
      :protoc-gen-trevrpc-kotlin:test \
      :protovalidate:test \
      :protovalidate-javalite:test
  '';

  # The Gradle tests and checks ran with the build; the check phase only runs the Python tests.
  doCheck = true;
  dontUseGradleCheck = true;
  # The Android interop runner is plain Python; its host-side logic is tested here so it is
  # covered on every platform, not only where the emulator can run.
  postCheck = ''
    python3 -I -m unittest discover -s interop-android
  '';

  installPhase = ''
    runHook preInstall
    mkdir -p $out/bin $out/share/java $out/share/maven $out/share/trevrpc-kotlin
    cp -R build/staging-repository/. $out/share/maven/
    for module in core transport-cronet; do
      cp build/staging-repository/zip/trev/trevrpc/$module/${final.version}/$module-${final.version}.jar \
        $out/share/java/
    done
    cp -R protoc-gen-trevrpc-kotlin/build/install/protoc-gen-trevrpc-kotlin \
      $out/share/trevrpc-kotlin/protoc-gen-trevrpc-kotlin
    makeWrapper \
      $out/share/trevrpc-kotlin/protoc-gen-trevrpc-kotlin/bin/protoc-gen-trevrpc-kotlin \
      $out/bin/protoc-gen-trevrpc-kotlin \
      --set JAVA_HOME ${jdk25.home} \
      --prefix PATH : ${lib.makeBinPath [ jdk25 ]}
    runHook postInstall
  '';

  doInstallCheck = true;
  nativeInstallCheckInputs = [ gnugrep ];
  installCheckPhase = ''
    runHook preInstallCheck
    if find "$out" \( -iname '*grpc*' -o -iname '*tonic*' -o -iname '*netty*' \) -print -quit \
      | grep -q .; then
      echo "Kotlin package contains a gRPC, Tonic, or Netty artifact" >&2
      exit 1
    fi
    test -f "$out/share/java/core-${final.version}.jar"
    test -f "$out/share/java/transport-cronet-${final.version}.jar"
    test -d "$out/share/maven/zip/trev/trevrpc/protovalidate/${final.passthru.protovalidate.version}"
    test -d "$out/share/maven/zip/trev/trevrpc/protovalidate-javalite/${final.passthru.protovalidate-javalite.version}"
    test -x "$out/bin/protoc-gen-trevrpc-kotlin"
    runHook postInstallCheck
  '';

  meta = {
    license = lib.licenses.mit;
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryBytecode
    ];
    mainProgram = "protoc-gen-trevrpc-kotlin";
    description = "Kotlin TrevRPC client runtime, Cronet HTTP/3 transport, and protobuf generator";
    homepage = "https://trev.zip/llc/TrevRPC";
    downloadPage = "https://trev.zip/llc/TrevRPC/releases";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-kotlin/v${final.version}";
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
})
