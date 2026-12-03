# The load benchmark's Android client: bench.py from the APK package, with adb and the APKs it
# installs. It runs cells on a phone or an emulator that adb already reaches, so unlike the interop
# runner it needs no emulator SDK.
{
  android-tools,
  interopAndroidApks,
  lib,
  makeWrapper,
  python3,
  stdenvNoCC,
}:
let
  share = "${interopAndroidApks}/share/trevrpc-kotlin/interop-android";
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-kotlin-bench-android";
  inherit (interopAndroidApks) version;

  dontUnpack = true;
  nativeBuildInputs = [ makeWrapper ];

  installPhase = ''
    runHook preInstall
    makeWrapper ${python3}/bin/python3 $out/bin/trevrpc-bench-android \
      --add-flags "-I ${share}/bench.py" \
      --add-flags "--app-apk ${share}/app.apk" \
      --add-flags "--test-apk ${share}/test.apk" \
      --prefix PATH : ${lib.makeBinPath [ android-tools ]}
    runHook postInstall
  '';

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    $out/bin/trevrpc-bench-android --help >/dev/null
    runHook postInstallCheck
  '';

  meta = {
    description = "Runs TrevRPC load-benchmark cells from an Android device over Cronet";
    license = lib.licenses.mit;
    inherit (interopAndroidApks.meta) platforms;
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryNativeCode
    ];
    mainProgram = "trevrpc-bench-android";
  };
}
