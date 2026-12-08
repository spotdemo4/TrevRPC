# zip.trev.trevrpc:protovalidate, which keeps a version of its own. The trevrpc-kotlin build builds,
# tests and stages it with the other modules; this package takes its artifacts from there, and gives
# flake-release its directory, which it publishes from.
{
  lib,
  stdenvNoCC,
  trevrpc-kotlin,
}:
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-kotlin-protovalidate";
  version = "1.14.1";

  inherit (trevrpc-kotlin) src;
  sourceRoot = "${final.src.name}/trevrpc-kotlin/protovalidate";

  dontConfigure = true;
  dontBuild = true;

  installPhase = ''
    runHook preInstall
    staged=${trevrpc-kotlin}/share/maven/zip/trev/trevrpc/protovalidate/${final.version}
    test -d "$staged"
    mkdir -p $out/share/maven/zip/trev/trevrpc/protovalidate $out/share/java
    cp -R "$staged" $out/share/maven/zip/trev/trevrpc/protovalidate/
    cp "$staged/protovalidate-${final.version}.jar" $out/share/java/
    runHook postInstall
  '';

  meta = {
    inherit (trevrpc-kotlin.meta)
      license
      platforms
      homepage
      downloadPage
      maintainers
      ;
    sourceProvenance = with lib.sourceTypes; [
      fromSource
      binaryBytecode
    ];
    description = "buf.validate request validation for TrevRPC Kotlin clients on protobuf-java";
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-kotlin/protovalidate/v${final.version}";
  };
})
