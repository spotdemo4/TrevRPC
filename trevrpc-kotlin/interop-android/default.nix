{
  androidSdk,
  gradle_9,
  interopHarness,
  interopProto,
  jdk25,
  # The generator module protoc-gen-trevrpc-kotlin compiles and runs (see ../default.nix).
  kotlinWasm,
  lib,
  licenseFile,
  openssl,
  protobuf,
  python3,
  runtimeShell,
  stdenvNoCC,
  trevrpcProto,
  wireGolden,
  zstdGolden,
}:
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-kotlin-interop-android-apks";
  version = "1.14.1";

  src = lib.fileset.toSource {
    root = ../../.;
    fileset = lib.fileset.unions [
      licenseFile
      wireGolden
      zstdGolden
      interopHarness
      interopProto
      trevrpcProto
      ../.
    ];
  };
  sourceRoot = "${final.src.name}/trevrpc-kotlin";

  nativeBuildInputs = [
    androidSdk
    gradle_9
    jdk25
    openssl
    protobuf
    python3
  ];

  env.TREVRPC_KOTLIN_WASM = "${kotlinWasm}/trevrpc-kotlin.wasm";

  # Shares the dependency state with the parent package: the update script resolves every module.
  mitmCache = gradle_9.fetchDeps {
    pkg = final.finalPackage;
    data = ../gradle/deps.json;
    bwrapFlags = ''--ro-bind "$PWD" "$PWD" --dir /bin --symlink ${runtimeShell} /bin/sh'';
  };

  gradleFlags = [
    "-Dorg.gradle.java.home=${jdk25.home}"
    "-Dorg.gradle.project.android.aapt2FromMavenOverride=${androidSdk}/libexec/android-sdk/build-tools/37.0.0/aapt2"
    "-PtrevrpcAndroidInterop=true"
  ];
  # The release and zstd builds are minified with R8 to check the shrinker rules core ships for
  # zstd-jni, with and without it; neither is installed. The host tests cover the load benchmark's
  # measuring.
  gradleBuildTask = [
    ":interop-android:assembleDebug"
    ":interop-android:assembleDebugAndroidTest"
    ":interop-android:assembleRelease"
    ":interop-android:verifyZstdShrinking"
    ":interop-android:testDebugUnitTest"
  ];
  gradleUpdateScript = ''
    runHook preBuild
    export ANDROID_HOME=${androidSdk}/libexec/android-sdk
    export ANDROID_SDK_ROOT=$ANDROID_HOME
    gradle --no-configuration-cache --write-locks \
      -PtrevrpcAndroidInterop=true \
      updateGradleDependencyState \
      stageMavenRepository \
      :core:test \
      :transport-cronet:test \
      :protoc-gen-trevrpc-kotlin:test \
      :interop-android:assembleDebug \
      :interop-android:assembleDebugAndroidTest \
      :interop-android:assembleRelease \
      :interop-android:verifyZstdShrinking \
      :interop-android:testDebugUnitTest
  '';

  preBuild = ''
    export ANDROID_HOME=${androidSdk}/libexec/android-sdk
    export ANDROID_SDK_ROOT=$ANDROID_HOME
  '';

  # run.py and bench.py stay next to the APKs: the runner package wraps run.py with the emulator
  # SDK, and the bench package wraps bench.py with adb.
  installPhase = ''
    runHook preInstall
    share=$out/share/trevrpc-kotlin/interop-android
    mkdir -p "$share"
    cp interop-android/build/outputs/apk/debug/interop-android-debug.apk "$share/app.apk"
    cp interop-android/build/outputs/apk/androidTest/debug/interop-android-debug-androidTest.apk \
      "$share/test.apk"
    cp interop-android/run.py interop-android/bench.py "$share/"
    # run.py imports the shared harness from ../../interop, as in the checkout.
    install -Dm644 ../interop/harness.py $out/share/interop/harness.py
    runHook postInstall
  '';

  # The app's host tests run with the build above, its other tests are instrumented and need an
  # emulator, and the parent package already runs every other host test, so the Gradle check is
  # skipped. doCheck stays on so this is the same derivation as the flake check, and the android
  # workflow and the flake check share one cached build.
  doCheck = true;
  dontUseGradleCheck = true;

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    test -f $out/share/trevrpc-kotlin/interop-android/app.apk
    test -f $out/share/trevrpc-kotlin/interop-android/test.apk
    python3 -I $out/share/trevrpc-kotlin/interop-android/run.py --help >/dev/null
    python3 -I $out/share/trevrpc-kotlin/interop-android/bench.py --help >/dev/null
    runHook postInstallCheck
  '';

  meta = {
    description = "TrevRPC Android interop app and instrumented test APKs";
    license = lib.licenses.mit;
    # aapt2 comes from the SDK's build tools, and the runner that installs the APKs needs an x86_64
    # emulator.
    platforms = [ "x86_64-linux" ];
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryBytecode
      binaryNativeCode
    ];
  };
})
