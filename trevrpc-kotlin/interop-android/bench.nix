# The load benchmark's Android client: bench.py from the APK package, with adb and the APKs it
# installs. Without `androidEmulatorSdk` it runs cells on a phone or an emulator that adb already
# reaches, so unlike the interop runner it needs no emulator SDK. With it, its `emulator`
# subcommand also boots an emulator for bench/run.py --android-emulator, with the SDK's adb,
# emulator and system image, and openssl to trust the runner's certificate.
{
  android-tools,
  androidEmulatorSdk ? null,
  interopAndroidApks,
  lib,
  makeWrapper,
  openssl,
  python3,
  stdenvNoCC,
}:
let
  share = "${interopAndroidApks}/share/trevrpc-kotlin/interop-android";
  emulator = androidEmulatorSdk != null;
  sdkRoot = "${androidEmulatorSdk}/libexec/android-sdk";
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-kotlin-bench-android" + lib.optionalString emulator "-emulator";
  inherit (interopAndroidApks) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];

  installPhase = ''
    runHook preInstall
    makeWrapper ${python3}/bin/python3 $out/bin/trevrpc-bench-android \
      --add-flags "-I ${share}/bench.py" \
      --add-flags "--app-apk ${share}/app.apk" \
      --add-flags "--test-apk ${share}/test.apk" \
      ${
        if emulator then
          ''
            --set ANDROID_HOME ${sdkRoot} \
            --set ANDROID_SDK_ROOT ${sdkRoot} \
            --prefix PATH : ${
              lib.makeBinPath [
                androidEmulatorSdk
                openssl
              ]
            }''
        else
          "--prefix PATH : ${lib.makeBinPath [ android-tools ]}"
      }
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    $out/bin/trevrpc-bench-android --help >/dev/null
    runHook postInstallCheck
  '';

  meta = {
    description =
      "Runs TrevRPC load-benchmark cells from an Android device over Cronet"
      + lib.optionalString emulator ", and boots emulators for them";
    license = lib.licenses.mit;
    inherit (interopAndroidApks.meta) platforms;
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryNativeCode
    ];
    mainProgram = "trevrpc-bench-android";
  };
}
