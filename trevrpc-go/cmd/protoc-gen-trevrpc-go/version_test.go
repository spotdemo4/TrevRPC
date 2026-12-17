package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"testing"
	"time"
)

const pluginPackage = "trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go"

func TestBuildVersion(t *testing.T) {
	const module = "trev.zip/llc/trevrpc/trevrpc-go"
	for _, test := range []struct {
		name     string
		info     *debug.BuildInfo
		fallback string
		want     string
	}{
		{
			name: "go install as the main module",
			info: &debug.BuildInfo{Path: pluginPackage, Main: debug.Module{Path: module, Version: "v1.14.1"}},
			want: "1.14.1",
		},
		{
			name: "go tool as a dependency",
			info: &debug.BuildInfo{
				Path: pluginPackage,
				Main: debug.Module{Path: "example.com/app", Version: "(devel)"},
				Deps: []*debug.Module{
					{Path: "google.golang.org/protobuf", Version: "v1.36.12"},
					{Path: module, Version: "v1.14.1"},
				},
			},
			want: "1.14.1",
		},
		{
			name: "a dependency replaced by another release",
			info: &debug.BuildInfo{
				Path: pluginPackage,
				Main: debug.Module{Path: "example.com/app"},
				Deps: []*debug.Module{{
					Path: module, Version: "v1.14.1",
					Replace: &debug.Module{Path: "example.com/fork", Version: "v1.15.0"},
				}},
			},
			want: "1.15.0",
		},
		{
			name: "a dependency replaced by a directory",
			info: &debug.BuildInfo{
				Path: pluginPackage,
				Main: debug.Module{Path: "example.com/app"},
				Deps: []*debug.Module{{
					Path: module, Version: "v1.14.1",
					Replace: &debug.Module{Path: "../trevrpc-go"},
				}},
			},
			want: "(devel)",
		},
		{
			name: "a development build",
			info: &debug.BuildInfo{Path: pluginPackage, Main: debug.Module{Path: module, Version: "(devel)"}},
			want: "(devel)",
		},
		{
			name:     "a development build with a version from the linker",
			info:     &debug.BuildInfo{Path: pluginPackage, Main: debug.Module{Path: module, Version: "(devel)"}},
			fallback: "1.14.1",
			want:     "1.14.1",
		},
		{
			name: "a module whose path only shares a prefix",
			info: &debug.BuildInfo{
				Path: pluginPackage,
				Main: debug.Module{Path: "example.com/app"},
				Deps: []*debug.Module{{Path: module + "-other", Version: "v9.9.9"}},
			},
			want: "(devel)",
		},
		{name: "no build info", want: "(devel)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := buildVersion(test.info, test.fallback); got != test.want {
				t.Fatalf("buildVersion = %q, want %q", got, test.want)
			}
		})
	}
}

// TestVersionFlag builds the plugin as the Nix package does, with its version
// from the linker, and checks that --version prints it without reading stdin.
func TestVersionFlag(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "protoc-gen-trevrpc-go")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "-ldflags", "-X main.version=1.14.1", ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, output)
	}

	stdin, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = writer.Close()
		_ = stdin.Close()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, "--version")
	// A pipe nobody writes to or closes: reading it would block forever.
	command.Stdin = stdin
	output, err := command.Output()
	if err != nil {
		t.Fatalf("--version: %v", err)
	}
	if !regexp.MustCompile(`^protoc-gen-trevrpc-\S+ \S+\n$`).Match(output) {
		t.Fatalf("--version printed %q, not one name and version line", output)
	}
	if got, want := string(output), "protoc-gen-trevrpc-go 1.14.1\n"; got != want {
		t.Fatalf("--version printed %q, want %q", got, want)
	}
}
