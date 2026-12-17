package main

import (
	"fmt"
	"io"
	"runtime/debug"
	"strings"
)

const executableName = "protoc-gen-trevrpc-go"

// devel is what --version prints in place of a version it cannot know.
const devel = "(devel)"

// version is the release the executable was built from, for builds that carry
// no module version, such as the Nix package, which sets it with
// -ldflags "-X main.version=…" from the version bumper keeps in its default.nix.
var version string

// writeVersion prints the line --version answers with: the executable's name
// and the TrevRPC release it was built from, or (devel) if that is unknown.
func writeVersion(writer io.Writer) error {
	info, _ := debug.ReadBuildInfo()
	_, err := fmt.Fprintf(writer, "%s %s\n", executableName, buildVersion(info, version))
	return err
}

// buildVersion is the release of the module that holds the main package, from
// the build info, or fallback if that has none.
//
// `go install …@v1.14.1` builds the generator as the main module, but `go tool`
// and `go run` in another module build it as one of that module's
// dependencies, so the module is looked up by the main package's path among
// both. A dependency replaced by a directory has no release.
func buildVersion(info *debug.BuildInfo, fallback string) string {
	var module *debug.Module
	if info != nil {
		for _, candidate := range append([]*debug.Module{&info.Main}, info.Deps...) {
			if candidate == nil || !containsPackage(candidate.Path, info.Path) {
				continue
			}
			if module == nil || len(candidate.Path) > len(module.Path) {
				module = candidate
			}
		}
	}
	if module != nil {
		if module.Replace != nil {
			module = module.Replace
		}
		if v := strings.TrimPrefix(module.Version, "v"); v != "" && module.Version != devel {
			return v
		}
	}
	if fallback != "" {
		return strings.TrimPrefix(fallback, "v")
	}
	return devel
}

// containsPackage reports whether the module at modulePath holds the package at
// packagePath.
func containsPackage(modulePath, packagePath string) bool {
	return modulePath != "" &&
		(packagePath == modulePath || strings.HasPrefix(packagePath, modulePath+"/"))
}
