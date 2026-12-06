// The scratch buffers, against stub exports whose allocations fail on demand.
import assert from "node:assert/strict";
import test from "node:test";

import { ZstdError } from "@trevrpc/zstd";

import { Core } from "../src/core.js";

/**
 * Exports with a bump allocator over a memory of their own, which fail an allocation while `fail`
 * is set, and refuse to free a pointer twice or with another size than it was allocated with.
 */
function stubExports() {
  const memory = new WebAssembly.Memory({ initial: 4 });
  const live = new Map();
  let next = 8;
  const exports = {
    memory,
    fail: false,
    freed: [],
    zs_alloc(size) {
      if (exports.fail || next + size > memory.buffer.byteLength) {
        return 0;
      }
      const pointer = next;
      next += size + 8;
      live.set(pointer, size);
      return pointer;
    },
    zs_free(pointer, size) {
      assert.equal(live.get(pointer), size, `free of ${pointer} (${size} bytes)`);
      live.delete(pointer);
      exports.freed.push(pointer);
    },
  };
  return exports;
}

test("a failed grow leaves the scratch buffers as they were", () => {
  const exports = stubExports();
  const core = new Core(exports);
  const small = new Uint8Array([1, 2, 3]);
  const pointer = core.input(small);
  const output = core.output(16);

  exports.fail = true;
  for (const grow of [() => core.input(new Uint8Array(10_000)), () => core.output(10_000)]) {
    assert.throws(
      grow,
      (error) => error instanceof ZstdError && error.code === "memory_allocation",
    );
    assert.throws(grow, ZstdError);
  }
  assert.deepEqual(exports.freed, []);
  // The old buffers still serve calls that fit them.
  assert.equal(core.input(small), pointer);
  assert.equal(core.output(16), output);
  assert.deepEqual(core.copyOut(pointer, 3), small);

  exports.fail = false;
  const large = new Uint8Array(10_000).fill(7);
  const grown = core.input(large);
  const grownOutput = core.output(10_000);
  assert.deepEqual(exports.freed, [pointer, output]);
  assert.deepEqual(core.copyOut(grown, large.byteLength), large);
  assert.notEqual(grownOutput, output);
});

test("buffers grow at least twofold", () => {
  const exports = stubExports();
  const core = new Core(exports);
  const first = core.input(new Uint8Array(5000));
  // 8192 bytes, so the next 8000 fit without another allocation.
  assert.equal(core.input(new Uint8Array(8000)), first);
  assert.equal(exports.freed.length, 1);
});
