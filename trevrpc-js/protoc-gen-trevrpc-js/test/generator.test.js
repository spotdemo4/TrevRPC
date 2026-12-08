// The loader of generator modules, on modules written byte by byte (test/support.js).
import assert from "node:assert/strict";
import test from "node:test";

import { GeneratorError, runModule } from "../src/generator.js";
import { Preamble, generatorModule, recurses, returns, sleb, traps, uleb } from "./support.js";

const compile = (options) => new WebAssembly.Module(generatorModule(options));
const decode = (bytes) => new TextDecoder().decode(bytes);

test("LEB128 encodes as WebAssembly does", () => {
  assert.deepEqual(uleb(0), [0x00]);
  assert.deepEqual(uleb(127), [0x7f]);
  assert.deepEqual(uleb(128), [0x80, 0x01]);
  assert.deepEqual(uleb(624485), [0xe5, 0x8e, 0x26]);
  assert.deepEqual(sleb(0), [0x00]);
  assert.deepEqual(sleb(63), [0x3f]);
  assert.deepEqual(sleb(64), [0xc0, 0x00]);
  assert.deepEqual(sleb(-1), [0x7f]);
  assert.deepEqual(sleb(-123456), [0xc0, 0xbb, 0x78]);
});

test("a test module is valid and exports what the generator module does", () => {
  const module = compile({ generate: returns(0), output: "" });
  assert.deepEqual(
    WebAssembly.Module.exports(module).map(({ name, kind }) => `${kind} ${name}`),
    [
      "memory memory",
      "function input",
      "function generate",
      "function output",
      "function output_length",
    ],
  );
});

test("the output of a generate that returns 0 is the response", () => {
  const response = runModule(
    compile({ generate: returns(0), output: "response" }),
    Uint8Array.of(1, 2),
  );
  assert.equal(decode(response), "response");
});

test("the output of a generate that returns 1 is the generator's error", () => {
  assert.throws(
    () =>
      runModule(compile({ generate: returns(1), output: 'invalid option "x"' }), Uint8Array.of(1)),
    (error) => error instanceof GeneratorError && error.message === 'invalid option "x"',
  );
});

test("a trap in generate, as a panic in the generator ends, is reported with its message", () => {
  assert.throws(
    () => runModule(compile({ generate: traps, output: "boom" }), Uint8Array.of(1)),
    (error) =>
      error instanceof GeneratorError &&
      error.cause instanceof WebAssembly.RuntimeError &&
      error.message.startsWith("the generator failed in generate: ") &&
      error.message.endsWith(": boom"),
  );
});

test("a trap without a message is reported alone", () => {
  assert.throws(
    () => runModule(compile({ generate: traps, output: "" }), Uint8Array.of(1)),
    (error) =>
      error instanceof GeneratorError &&
      error.message === `the generator failed in generate: ${error.cause.message}`,
  );
});

test("a trap in input is reported as a trap in generate is", () => {
  assert.throws(
    () =>
      runModule(compile({ input: traps, generate: returns(0), output: "boom" }), Uint8Array.of(1)),
    (error) =>
      error instanceof GeneratorError &&
      error.cause instanceof WebAssembly.RuntimeError &&
      error.message.startsWith("the generator failed in input: ") &&
      error.message.endsWith(": boom"),
  );
});

test("a stack overflow in the generator, which V8 throws as a RangeError, is reported", () => {
  assert.throws(
    () => runModule(compile({ generate: recurses, output: "" }), Uint8Array.of(1)),
    (error) =>
      error instanceof GeneratorError &&
      error.cause instanceof RangeError &&
      error.message === `the generator failed in generate: ${error.cause.message}`,
  );
});

test("a request beyond the generator's memory is refused", () => {
  // The test module puts the request at 1 KiB, in its one 64 KiB page.
  assert.throws(
    () => runModule(compile({ generate: returns(0), output: "" }), new Uint8Array(65536)),
    (error) => error instanceof GeneratorError && error.message.includes("does not fit"),
  );
});

test("a module without the generator's functions is refused", () => {
  // (module (memory (export "memory") 1))
  const module = new WebAssembly.Module(
    Uint8Array.of(
      ...Preamble,
      // memory: one page
      0x05,
      0x03,
      0x01,
      0x00,
      0x01,
      // exports: the memory
      0x07,
      0x0a,
      0x01,
      0x06,
      ...new TextEncoder().encode("memory"),
      0x02,
      0x00,
    ),
  );
  assert.throws(
    () => runModule(module, Uint8Array.of(1)),
    (error) =>
      error instanceof GeneratorError && error.message === "the generator has no function input",
  );
});
