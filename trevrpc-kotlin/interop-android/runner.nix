# The Android interop runner: run.py from the APK package, with the emulator SDK and the APKs it
# installs. Building it builds the emulator SDK and its system image, so the flake check builds only
# the APKs, and the android workflow builds this.
{
  androidEmulatorSdk,
  interopAndroidApks,
  lib,
  makeWrapper,
  openssl,
  python3,
  stdenvNoCC,
}:
let
  share = "${interopAndroidApks}/share/trevrpc-kotlin/interop-android";
  sdkRoot = "${androidEmulatorSdk}/libexec/android-sdk";
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-kotlin-interop-android";
  inherit (interopAndroidApks) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];

  installPhase = ''
    runHook preInstall
    makeWrapper ${python3}/bin/python3 $out/bin/trevrpc-interop-android \
      --add-flags "-I ${share}/run.py" \
      --add-flags "--app-apk ${share}/app.apk" \
      --add-flags "--test-apk ${share}/test.apk" \
      --set ANDROID_HOME ${sdkRoot} \
      --set ANDROID_SDK_ROOT ${sdkRoot} \
      --prefix PATH : ${
        lib.makeBinPath [
          androidEmulatorSdk
          openssl
        ]
      }
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    $out/bin/trevrpc-interop-android --help >/dev/null
    runHook postInstallCheck
  '';

  meta = {
    description = "Runs the TrevRPC interop scenarios from an Android emulator over Cronet HTTP/3";
    license = lib.licenses.mit;
    # The emulator needs KVM and an x86_64 host.
    platforms = [ "x86_64-linux" ];
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryNativeCode
    ];
    mainProgram = "trevrpc-interop-android";
  };
}
