// Writes src/trevrpc-js.wasm, the generator module the plugin runs, from the module Nix builds out
// of the code generator's JavaScript generator (`nix build .#trevrpc-cli.wasm.js`). The package
// carries it: the Nix package's source embeds it, which the release publishes.
//
// TREVRPC_JS_WASM names the trevrpc-js.wasm to embed; the development shell and the Nix builds set
// it. Without it an existing src/trevrpc-js.wasm is kept.
import { access, readFile, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const output = fileURLToPath(new URL("../src/trevrpc-js.wasm", import.meta.url));
const wasm = process.env.TREVRPC_JS_WASM;

if (wasm) {
  // Not copyFile, which keeps the mode of a read-only module in the Nix store.
  await writeFile(output, await readFile(wasm));
} else {
  await access(output).catch(() => {
    console.error(
      "tools/embed.js: set TREVRPC_JS_WASM to the trevrpc-js.wasm of `nix build .#trevrpc-cli.wasm.js`, or use the development shell",
    );
    process.exit(1);
  });
}
