# The SwiftPM dependencies a Package.resolved pins, laid out as nixpkgs' fetchSwiftPMDeps lays them
# out for swiftpmUnpackHook: each package checked out under Packages/, and a workspace-state.json
# that marks them edited there, so that SwiftPM builds them without fetching anything.
#
# fetchSwiftPMDeps fetches every pin in one fixed-output derivation, whose single hash every update
# changes, so that dependency updates conflict with each other. Each pin here is fetched on its own
# by the commit Package.resolved pins it to, which needs no hash: Package.resolved is the only lock
# file, and an update changes only its own pins. The checkouts are fetched as the package is
# evaluated, and the fetcher cache keeps them.
{
  lib,
  linkFarm,
  writeText,
}:

{
  name ? "swiftpm-deps",
  resolved,
}:

let
  lock = lib.importJSON resolved;

  # The directory SwiftPM checks a package out in, which it also takes the identity from.
  subpath = pin: lib.last (lib.splitString "/" (lib.removeSuffix ".git" pin.location));

  # Version 1 lays its pins out differently, and SwiftPM has written versions 2 and 3 since 5.6.
  # Each pin needs a directory of its own under Packages/, which two repositories of the same name
  # from different owners, or a location ending in a slash, would not give it.
  pins =
    let
      subpaths = map subpath lock.pins;
      duplicates = lib.unique (lib.filter (name: lib.count (other: other == name) subpaths > 1) subpaths);
    in
    if lock.version < 2 then
      throw "${toString resolved}: Package.resolved version ${toString lock.version} is not supported"
    else if lib.elem "" subpaths then
      throw "${toString resolved}: a pin's location has no repository name to check it out under"
    else if duplicates != [ ] then
      throw "${toString resolved}: more than one pin would be checked out under Packages/${lib.head duplicates}"
    else
      lock.pins;

  fetch =
    pin:
    let
      source =
        if pin.kind == "remoteSourceControl" then
          builtins.fetchGit {
            url = pin.location;
            rev = pin.state.revision;
            # The commit alone, wherever it is, rather than the history of the refs that reach it.
            shallow = true;
            submodules = true;
          }
        else
          throw "${pin.identity}: only Git dependencies are supported, not ${pin.kind}";
      # Package.swift and the Package@swift-<version>.swift manifests SwiftPM prefers to it on the
      # toolchains they name.
      manifests = lib.attrNames (
        lib.filterAttrs (
          name: type: type == "regular" && builtins.match "Package(@swift-[0-9.]+)?\\.swift" name != null
        ) (builtins.readDir source)
      );
    in
    # SwiftPM downloads binary targets as it resolves the package, which the build can't do, and
    # fetchSwiftPMDeps fetches them separately; none of the pins has one.
    if
      lib.any (name: lib.hasInfix ".binaryTarget(" (builtins.readFile "${source}/${name}")) manifests
    then
      throw "${pin.identity}: binary targets are not supported"
    else
      source;

  packageRef = pin: {
    identity = subpath pin;
    inherit (pin) kind location;
    name = pin.identity;
  };

  # As fetchSwiftPMDeps writes it: every pin edited in place under Packages/.
  workspaceState = {
    object = {
      artifacts = [ ];
      dependencies = map (pin: {
        basedOn = {
          basedOn = null;
          packageRef = packageRef pin;
          state = {
            checkoutState = pin.state;
            name = "sourceControlCheckout";
          };
          subpath = subpath pin;
        };
        packageRef = packageRef pin;
        state = {
          name = "edited";
          path = null;
        };
        subpath = subpath pin;
      }) pins;
      prebuilts = [ ];
    };
    version = 7;
  };
in
linkFarm "${name}-vendor" (
  [
    {
      name = "workspace-state.json";
      path = writeText "workspace-state.json" (builtins.toJSON workspaceState);
    }
  ]
  ++ map (pin: {
    name = "Packages/${subpath pin}";
    path = fetch pin;
  }) pins
)
