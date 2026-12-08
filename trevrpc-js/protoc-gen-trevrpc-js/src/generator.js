// Runs a generator module: the code generator's JavaScript codec generator compiled to
// WebAssembly (cli/generators/wasm in the TrevRPC repository), which imports nothing and exports
// its memory and four functions. `input(length)` sizes the request buffer and returns its address,
// where the host writes the encoded CodeGeneratorRequest; `generate()` returns 0 when the output is
// an encoded CodeGeneratorResponse, or 1 when it is an error message; `output()` and
// `output_length()` give the output's address and length. A panic in the generator traps
// `generate()`, with its message in the output.
//
// A trap, or V8's RangeError for a stack overflow, in any of them is a GeneratorError
// `the generator failed in <function>: <error>`, followed by the message in the output if any.

/** An error the generator reports, such as a bad option, which the plugin exits with. */
export class GeneratorError extends Error {
  name = "GeneratorError";
}

/**
 * Runs `module` on `request`, an encoded CodeGeneratorRequest, in an instance of its own, and
 * returns the encoded CodeGeneratorResponse. Throws a GeneratorError with the generator's message
 * when it fails, and with the trap and the generator's panic message when it traps.
 *
 * @param {WebAssembly.Module} module
 * @param {Uint8Array} request
 * @returns {Uint8Array}
 */
export function runModule(module, request) {
  const instance = new WebAssembly.Instance(module, {});
  const { memory } = instance.exports;
  if (!(memory instanceof WebAssembly.Memory)) {
    throw new GeneratorError("the generator exports no memory");
  }
  const address = call(instance, "input", request.byteLength);
  // The view goes after each call, which may grow the memory and detach its buffer.
  if (address + request.byteLength > memory.buffer.byteLength) {
    throw new GeneratorError("the request does not fit in the generator's memory");
  }
  new Uint8Array(memory.buffer, address, request.byteLength).set(request);
  const status = call(instance, "generate");
  const output = readOutput(instance, memory);
  if (status !== 0) {
    throw new GeneratorError(new TextDecoder().decode(output));
  }
  return output;
}

/** A copy of the instance's output buffer. */
function readOutput(instance, memory) {
  const address = call(instance, "output");
  const length = call(instance, "output_length");
  if (address + length > memory.buffer.byteLength) {
    throw new GeneratorError("the generator's output is outside its memory");
  }
  return new Uint8Array(memory.buffer, address, length).slice();
}

/**
 * Calls the instance's function `name`, which returns an address, a length or a status. A trap or
 * a stack overflow in it is a GeneratorError, with the message a panic left in the output.
 */
function call(instance, name, ...args) {
  const fn = instance.exports[name];
  if (typeof fn !== "function") {
    throw new GeneratorError(`the generator has no function ${name}`);
  }
  try {
    // wasm32 returns them as i32s: addresses and lengths are unsigned.
    return fn(...args) >>> 0;
  } catch (error) {
    if (!(error instanceof WebAssembly.RuntimeError || error instanceof RangeError)) {
      throw error;
    }
    const message = panicMessage(instance);
    throw new GeneratorError(
      `the generator failed in ${name}: ${error.message}${message === "" ? "" : `: ${message}`}`,
      { cause: error },
    );
  }
}

/** The message a panic left in the instance's output, or "" when there is none to read. */
function panicMessage(instance) {
  const { memory } = instance.exports;
  try {
    return new TextDecoder().decode(readOutput(instance, memory));
  } catch {
    return "";
  }
}
