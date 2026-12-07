# The Swift toolchain the dev shell points sourcekit-lsp at, through SOURCEKIT_TOOLCHAIN_PATH. It
# only loads a package with a toolchain that also has clangd, which nixpkgs' swift lacks, and without
# one checks each file on its own, so nothing from the rest of the package or its dependencies (or
# PackageDescription, in Package.swift) resolves. nixpkgs builds swift's clang from the top-level
# llvmPackages (llvmPackages_upstream in its Swift package set), so clangd comes from there too.
# Drop it once nixpkgs' sourcekit-lsp finds its toolchain: https://github.com/NixOS/nixpkgs/issues/589027
{
  llvmPackages,
  swift,
  symlinkJoin,
}:
symlinkJoin {
  name = "swift-sourcekit-toolchain-${swift.version}";
  paths = [
    swift
    llvmPackages.clang-tools
  ];
}
