// protoc-gen-trevrpc-js: generates a codec for each message, `<file>_trevrpc.js`, next to the
// `<file>_pb.js` that protoc-gen-es generates (see README.md).
//
// The generator is the trevrpc code generator's own (cli/generators/src/js/ in the TrevRPC
// repository), compiled to WebAssembly: src/trevrpc-js.wasm, which the package carries, and which
// tools/embed.js writes into a checkout. `trevrpc generate --js-opt codecs` runs the same code.
import { readFile } from "node:fs/promises";

import { runModule } from "./generator.js";

export { GeneratorError } from "./generator.js";

/** The generator module, compiled on first use. */
let compiled;

/**
 * Generates the codecs that an encoded CodeGeneratorRequest asks for, and returns the encoded
 * CodeGeneratorResponse. Throws a GeneratorError for an error the generator reports, such as a bad
 * option, which the plugin exits with.
 *
 * @param {Uint8Array} request
 * @returns {Promise<Uint8Array>}
 */
export async function generate(request) {
  compiled ??= readFile(new URL("trevrpc-js.wasm", import.meta.url)).then((wasm) =>
    WebAssembly.compile(wasm),
  );
  return runModule(await compiled, request);
}
