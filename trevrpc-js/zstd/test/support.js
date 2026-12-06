// What the tests share: inputs, the trained dictionary of the shared golden vectors, and checks of
// frame headers (RFC 8878, section 3.1.1.1).
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

import { ZstdError } from "@trevrpc/zstd";

/** The zstd magic number, as the first 4 bytes of a frame. */
export const Magic = [0x28, 0xb5, 0x2f, 0xfd];

/** Reads the `name = hex` entries of a golden vector file in testdata/ as bytes. */
async function readVectors(file) {
  const vectors = new Map();
  const text = await readFile(new URL(`../../../testdata/${file}`, import.meta.url), "utf8");
  for (const line of text.split(/\r?\n/u)) {
    const match = /^([\w.]+)\s*=\s*([0-9a-f]*)$/u.exec(line.trim());
    if (match !== null) {
      vectors.set(match[1], Buffer.from(match[2], "hex"));
    }
  }
  return vectors;
}

const vectors = await readVectors("zstd-golden-vectors.txt");

/** A zstd-format dictionary that `zstd --train` wrote for JSON records, with Dictionary_ID 1. */
export const trainedDictionary = new Uint8Array(vectors.get("dict.d1.dictionary"));

/** A JSON record like those the dictionary was trained on. */
export const record = new Uint8Array(vectors.get("ok.small.message"));

/** `count` JSON records that differ in a few fields, as a stream of messages would. */
export function records(count) {
  const encoder = new TextEncoder();
  return Array.from({ length: count }, (_, index) =>
    encoder.encode(
      JSON.stringify({
        id: index,
        user: `user-${index % 7}`,
        kind: index % 3 === 0 ? "position" : "status",
        position: { x: index * 3, y: index * 5, z: -index },
        tags: ["alpha", "beta", "gamma"].slice(0, (index % 3) + 1),
      }),
    ),
  );
}

/** Bytes that compress well and are large enough to grow the module's memory. */
export function largeInput(size) {
  const bytes = new Uint8Array(size);
  let state = 1;
  for (let index = 0; index < size; index += 1) {
    // Runs of a few symbols with some noise.
    state = (state * 1103515245 + 12345) >>> 0;
    bytes[index] = (index >> 6) % 16 === 0 ? state >>> 24 : 97 + ((index >> 4) % 8);
  }
  return bytes;
}

export function concat(chunks) {
  const total = chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0);
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

/** The Frame_Header_Descriptor of a frame, after its magic number unless it is magicless. */
export function descriptor(frame, magicless = false) {
  const byte = frame[magicless ? 0 : 4];
  return {
    contentSizeFlag: byte >> 6,
    singleSegment: (byte >> 5) & 1,
    checksum: (byte >> 2) & 1,
    dictionaryIdFlag: byte & 3,
  };
}

/** Asserts that fn throws a ZstdError with code. */
export function throwsZstd(fn, code) {
  assert.throws(fn, (error) => {
    assert.ok(error instanceof ZstdError, `expected a ZstdError, got ${error}`);
    assert.equal(error.name, "ZstdError");
    assert.equal(error.code, code, error.message);
    return true;
  });
}
