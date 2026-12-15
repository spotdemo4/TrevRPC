# A module of the trevrpc-kotlin build that keeps a version of its own, such as
# zip.trev.trevrpc:protovalidate. The trevrpc-kotlin build builds, tests and stages it with the other
# modules; this package takes its artifacts from there, and gives flake-release its directory, which
# it publishes from.
{
  lib,
  stdenvNoCC,
  trevrpc-kotlin,
  # The module's directory and artifact ID, and its version, which its build.gradle.kts sets too.
  module,
  version,
  description,
}:
stdenvNoCC.mkDerivation (final: {
  pname = "trevrpc-kotlin-${module}";
  inherit version;

  inherit (trevrpc-kotlin) src;
  sourceRoot = "${final.src.name}/trevrpc-kotlin/${module}";

  dontConfigure = true;
  dontBuild = true;

  installPhase = ''
    runHook preInstall
    staged=${trevrpc-kotlin}/share/maven/zip/trev/trevrpc/${module}/${final.version}
    test -d "$staged"
    mkdir -p $out/share/maven/zip/trev/trevrpc/${module} $out/share/java
    cp -R "$staged" $out/share/maven/zip/trev/trevrpc/${module}/
    cp "$staged/${module}-${final.version}.jar" $out/share/java/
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
    inherit description;
    changelog = "https://trev.zip/llc/TrevRPC/releases/tag/trevrpc-kotlin/${module}/v${final.version}";
  };
})
