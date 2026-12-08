// The plugin with the generator module it carries (src/trevrpc-js.wasm, which `npm test` embeds
// first). The trevrpc code generator's tests compare its output with the built-in generator's on a
// corpus of protos, and trevrpc-js's tests check the codecs it generates against protobuf-es.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import test from "node:test";
import { fileURLToPath } from "node:url";

import packageJson from "../package.json" with { type: "json" };
import { GeneratorError, generate } from "../src/plugin.js";

const bin = fileURLToPath(new URL("../bin/protoc-gen-trevrpc-js", import.meta.url));

/** Runs the plugin's executable with `args`, writing `input` to its stdin. */
function run(args, input = new Uint8Array()) {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      [bin, ...args],
      { encoding: "buffer" },
      (error, stdout, stderr) => {
        resolve({ code: error?.code ?? 0, stdout, stderr: stderr.toString() });
      },
    );
    child.stdin.end(input);
  });
}

test("an empty request gets a response, with the features the generator supports", async () => {
  const response = await generate(new Uint8Array());
  // supported_features (field 2): proto3 optional and editions.
  assert.deepEqual([...response.subarray(0, 2)], [0x10, 0x03]);
});

test("a request that can't be decoded is the generator's error", async () => {
  await assert.rejects(generate(Uint8Array.of(0xff)), GeneratorError);
});

test("the executable writes the response to stdout", async () => {
  const { code, stdout, stderr } = await run([]);
  assert.equal(code, 0, stderr);
  assert.deepEqual(new Uint8Array(stdout), await generate(new Uint8Array()));
});

test("the executable exits with the generator's error, as trevrpc does", async () => {
  const { code, stdout, stderr } = await run([], Uint8Array.of(0xff));
  assert.equal(code, 1);
  assert.equal(stdout.length, 0);
  assert.match(stderr, /^protoc-gen-trevrpc-js: \S.*\n$/u);
});

test("the executable prints its version", async () => {
  const { code, stdout } = await run(["--version"]);
  assert.equal(code, 0);
  assert.equal(stdout.toString(), `protoc-gen-trevrpc-js v${packageJson.version}\n`);
});

test("the executable prints its version for -v alone, or --version first, as runNodeJs did", async () => {
  for (const args of [["-v"], ["--version", "extra"]]) {
    const { code, stdout } = await run(args);
    assert.equal(code, 0, args.join(" "));
    assert.equal(stdout.toString(), `protoc-gen-trevrpc-js v${packageJson.version}\n`);
  }
});

test("the executable takes no other arguments", async () => {
  for (const args of [["out"], ["-v", "extra"], ["extra", "--version"]]) {
    const { code, stdout, stderr } = await run(args);
    assert.equal(code, 1, args.join(" "));
    assert.equal(stdout.length, 0);
    assert.match(stderr, /accepts a google\.protobuf\.compiler\.CodeGeneratorRequest on stdin/u);
  }
});
