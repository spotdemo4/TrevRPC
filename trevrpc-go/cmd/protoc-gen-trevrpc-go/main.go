// Command protoc-gen-trevrpc-go generates the services of Go code.
//
// It runs the Go generator of the trevrpc code generator (cli/generators/src/go),
// which it embeds as WebAssembly (trevrpc-go.wasm), so that a Go module that pins
// this plugin in its go.mod generates what `trevrpc generate --go` does, from the
// same code. `nix run .#sync-go-wasm` builds the module again from that code, and
// the trevrpc-cli-go-wasm check fails until it has.
package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// generatorModule is the Go generator as a WebAssembly module, which imports
// nothing and exports its memory and the functions run calls (see
// cli/generators/wasm/src/lib.rs).
//
//go:embed trevrpc-go.wasm
var generatorModule []byte

func main() {
	if err := run(context.Background(), os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "protoc-gen-trevrpc-go: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, reader io.Reader, writer io.Writer) error {
	request, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	response, err := generate(ctx, request)
	if err != nil {
		return err
	}
	_, err = writer.Write(response)
	return err
}

// generate runs the generator on an encoded CodeGeneratorRequest and returns
// the encoded CodeGeneratorResponse. Errors in the request go in the response;
// the error is for a request the generator can't decode, or for the module.
func generate(ctx context.Context, request []byte) ([]byte, error) {
	return generateCaching(ctx, request, cacheDir())
}

// errLoad marks a failure to load the module.
var errLoad = errors.New("load the generator")

// generateCaching is generate with the compiled module kept in cacheDir, or
// not kept when it is "". Compiling the module takes most of a run. A cache
// that can't be written, or that holds a damaged entry, fails the module's
// loading in wazero, so the module then loads again without it.
func generateCaching(ctx context.Context, request []byte, cacheDir string) ([]byte, error) {
	if cacheDir != "" {
		if output, err := runModule(ctx, request, cacheDir); !errors.Is(err, errLoad) {
			return output, err
		}
	}
	return runModule(ctx, request, "")
}

// runModule loads the module, with the compilation cache in cacheDir unless it
// is "", and runs it on request.
func runModule(ctx context.Context, request []byte, cacheDir string) ([]byte, error) {
	return runWasm(ctx, generatorModule, request, cacheDir)
}

// runWasm is runModule for the module wasm.
func runWasm(ctx context.Context, wasm, request []byte, cacheDir string) ([]byte, error) {
	config := wazero.NewRuntimeConfig()
	if cacheDir != "" {
		cache, err := wazero.NewCompilationCacheWithDir(cacheDir)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errLoad, err)
		}
		defer func() { _ = cache.Close(ctx) }()
		config = config.WithCompilationCache(cache)
	}
	runtime := wazero.NewRuntimeWithConfig(ctx, config)
	defer func() { _ = runtime.Close(ctx) }()

	module, err := runtime.Instantiate(ctx, wasm)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errLoad, err)
	}
	address, err := call(ctx, module, "input", uint64(len(request)))
	if err != nil {
		return nil, err
	}
	if !module.Memory().Write(uint32(address), request) {
		return nil, errors.New("the request does not fit in the generator's memory")
	}
	status, err := call(ctx, module, "generate")
	if err != nil {
		// A panic traps the module, with its message in the output.
		if message, readErr := readOutput(ctx, module); readErr == nil && len(message) > 0 {
			return nil, fmt.Errorf("%w: %s", err, message)
		}
		return nil, err
	}
	output, err := readOutput(ctx, module)
	if err != nil {
		return nil, err
	}
	if status != 0 {
		return nil, errors.New(string(output))
	}
	return output, nil
}

// readOutput copies the module's output buffer, which goes away with the
// runtime.
func readOutput(ctx context.Context, module api.Module) ([]byte, error) {
	address, err := call(ctx, module, "output")
	if err != nil {
		return nil, err
	}
	length, err := call(ctx, module, "output_length")
	if err != nil {
		return nil, err
	}
	output, ok := module.Memory().Read(uint32(address), uint32(length))
	if !ok {
		return nil, errors.New("the generator's output is outside its memory")
	}
	return append([]byte(nil), output...), nil
}

// call calls the module's function name, which returns one value.
func call(ctx context.Context, module api.Module, name string, arguments ...uint64) (uint64, error) {
	function := module.ExportedFunction(name)
	if function == nil {
		return 0, fmt.Errorf("the generator has no function %s", name)
	}
	results, err := function.Call(ctx, arguments...)
	if err != nil {
		return 0, fmt.Errorf("the generator failed in %s: %w", name, err)
	}
	if len(results) != 1 {
		return 0, fmt.Errorf("the generator's %s returned %d values", name, len(results))
	}
	return results[0], nil
}

// cacheDir is where the compiled module is kept, in the user's cache directory,
// or "" when there is none.
func cacheDir() string {
	dir, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	return filepath.Join(dir, "trevrpc", "wazero")
}
