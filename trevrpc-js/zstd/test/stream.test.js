// Streams: chunks flushed per message, frames that span them and restart from the dictionary, how
// stream contexts fail, and the dictionaries they hold on to.
import assert from "node:assert/strict";
import test from "node:test";
import { zstdDecompressSync } from "node:zlib";

import { createZstd } from "@trevrpc/zstd";

import {
  Magic,
  concat,
  descriptor,
  largeInput,
  records,
  throwsZstd,
  trainedDictionary,
} from "./support.js";

const zstd = await createZstd();

test("each chunk decompresses as it arrives, and the chunks form a standard frame", () => {
  const messages = records(50);
  const encoder = zstd.streamCompressor({ level: 1, windowLog: 16 });
  const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
  const chunks = messages.map((message, index) =>
    encoder.compress(message, index === messages.length - 1),
  );
  for (const [index, chunk] of chunks.entries()) {
    assert.deepEqual(decoder.decompress(chunk, messages[index].byteLength), messages[index]);
  }
  assert.deepEqual([...chunks[0].subarray(0, 4)], Magic);
  // Later messages find matches in earlier ones.
  const later = chunks.slice(10).reduce((sum, chunk) => sum + chunk.byteLength, 0) / 40;
  assert.ok(later < chunks[0].byteLength / 2, `${later} vs ${chunks[0].byteLength}`);
  // A stream frame never carries the content size, even when one call ends it.
  assert.equal(descriptor(chunks[0]).contentSizeFlag, 0);
  assert.equal(descriptor(chunks[0]).singleSegment, 0);
  assert.equal(descriptor(zstd.streamCompressor().compress(messages[0], true)).contentSizeFlag, 0);

  assert.deepEqual(new Uint8Array(zstdDecompressSync(concat(chunks))), concat(messages));
  encoder.close();
  decoder.close();
});

test("frames restart from the dictionary after they end", () => {
  const dictionary = zstd.dictionary(trainedDictionary, { level: 1 });
  const messages = records(12);
  const encoder = zstd.streamCompressor({ windowLog: 16, dictionary, checksum: true });
  const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
  decoder.setDictionary(dictionary);
  const frames = [[], [], []];
  for (const [index, message] of messages.entries()) {
    const end = index % 4 === 3;
    const chunk = encoder.compress(message, end);
    frames[Math.floor(index / 4)].push(chunk);
    assert.deepEqual(decoder.decompress(chunk, message.byteLength), message);
    if (index % 4 === 0) {
      assert.equal(descriptor(chunk).dictionaryIdFlag, 1, `chunk ${index} starts a frame`);
      assert.equal(descriptor(chunk).checksum, 1);
    } else if (index % 4 === 1) {
      // Inside a frame the decompressor keeps its dictionary.
      throwsZstd(() => decoder.setDictionary(undefined), "stage_wrong");
    }
  }
  for (const [index, frame] of frames.entries()) {
    assert.deepEqual(
      new Uint8Array(zstdDecompressSync(concat(frame), { dictionary: trainedDictionary })),
      concat(messages.slice(index * 4, index * 4 + 4)),
    );
  }

  // Between frames it changes; the next frame without a dictionary needs none.
  decoder.setDictionary(undefined);
  const plain = zstd.streamCompressor({ windowLog: 16 });
  assert.deepEqual(
    decoder.decompress(plain.compress(messages[0]), messages[0].byteLength),
    messages[0],
  );
});

test("magicless streams", () => {
  const [message] = records(1);
  const chunk = zstd.streamCompressor({ magicless: true }).compress(message);
  assert.notDeepEqual([...chunk.subarray(0, 4)], Magic);
  assert.deepEqual(
    zstd.streamDecompressor({ magicless: true }).decompress(chunk, message.byteLength),
    message,
  );
  throwsZstd(
    () => zstd.streamDecompressor().decompress(chunk, message.byteLength),
    "prefix_unknown",
  );
});

test("a frame with a window larger than windowLogMax fails, and the context stays failed", () => {
  const [message] = records(1);
  const chunk = zstd.streamCompressor({ windowLog: 20 }).compress(message);
  const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
  throwsZstd(() => decoder.decompress(chunk, message.byteLength), "frameParameter_windowTooLarge");
  throwsZstd(() => decoder.decompress(chunk, message.byteLength), "stage_wrong");
  throwsZstd(() => decoder.setDictionary(undefined), "stage_wrong");
  decoder.close();
  assert.throws(() => decoder.decompress(chunk, message.byteLength), /decompressor is closed/);
});

test("a chunk must hold exactly the size given", () => {
  const messages = records(3);
  for (const [delta, code] of [
    [-1, "dstSize_tooSmall"],
    [1, "srcSize_wrong"],
  ]) {
    const encoder = zstd.streamCompressor();
    const decoder = zstd.streamDecompressor();
    const chunk = encoder.compress(messages[0]);
    throwsZstd(() => decoder.decompress(chunk, messages[0].byteLength + delta), code);
    throwsZstd(
      () => decoder.decompress(encoder.compress(messages[1]), messages[1].byteLength),
      "stage_wrong",
    );
  }
});

test("empty messages are empty chunks", () => {
  const encoder = zstd.streamCompressor();
  const decoder = zstd.streamDecompressor();
  const [message] = records(1);
  const nothing = new Uint8Array(0);
  // Before the frame has started, as inside it, an empty message writes nothing, not even the
  // frame header.
  assert.equal(encoder.compress(nothing).byteLength, 0);
  assert.deepEqual(decoder.decompress(encoder.compress(message), message.byteLength), message);
  const empty = encoder.compress(nothing);
  assert.equal(empty.byteLength, 0);
  assert.deepEqual(decoder.decompress(empty, 0), new Uint8Array(0));
  throwsZstd(() => decoder.decompress(empty, 3), "srcSize_wrong");
  // An empty chunk of the wrong size changes nothing.
  assert.deepEqual(decoder.decompress(encoder.compress(message), message.byteLength), message);

  // One that ends the frame is the frame's last block, and the next frame starts as the first did.
  const end = encoder.compress(nothing, true);
  assert.ok(end.byteLength > 0);
  assert.deepEqual(decoder.decompress(end, 0), new Uint8Array(0));
  assert.equal(encoder.compress(nothing).byteLength, 0);
  const restart = encoder.compress(message);
  assert.deepEqual([...restart.subarray(0, 4)], Magic);
  assert.deepEqual(decoder.decompress(restart, message.byteLength), message);
});

test("large messages stream across the window", () => {
  const encoder = zstd.streamCompressor({ level: 1, windowLog: 16 });
  const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
  for (const size of [1 << 20, 3 << 20, 100]) {
    const input = largeInput(size);
    assert.deepEqual(decoder.decompress(encoder.compress(input), size), input);
  }
});

test("a closed dictionary lives on in the stream contexts that use it", () => {
  const dictionary = zstd.dictionary(trainedDictionary, { level: 1 });
  const messages = records(8);
  const encoder = zstd.streamCompressor({ windowLog: 16, dictionary });
  const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
  decoder.setDictionary(dictionary);
  dictionary.close();
  assert.throws(() => zstd.streamCompressor({ dictionary }), /dictionary is closed/);
  assert.throws(() => decoder.setDictionary(dictionary), /dictionary is closed/);

  // Allocations that would reuse the dictionary's memory had it been freed.
  for (let index = 0; index < 4; index += 1) {
    zstd.dictionary(trainedDictionary, { level: 4 });
    zstd.compressor().compress(largeInput(1 << 20));
  }
  for (const [index, message] of messages.entries()) {
    // Every other message ends a frame, so every other chunk starts from the dictionary again.
    const chunk = encoder.compress(message, index % 2 === 1);
    assert.deepEqual(decoder.decompress(chunk, message.byteLength), message);
  }
  encoder.close();
  decoder.close();
  encoder.close();
  assert.throws(() => encoder.compress(messages[0]), /stream compressor is closed/);
});

test("memory estimates", () => {
  const small = zstd.streamCompressorCost({ level: 1, windowLog: 16 });
  const large = zstd.streamCompressorCost({ level: 1, windowLog: 20 });
  assert.ok(small > 1 << 16 && large > small, `${small} ${large}`);
  assert.ok(zstd.streamCompressorCost() > large);
  const decoder = zstd.streamDecompressorCost({ windowLogMax: 16 });
  assert.ok(decoder > 1 << 16 && decoder < 1 << 20, `${decoder}`);
  assert.ok(zstd.streamDecompressorCost() > 1 << 27);
});

test("window logs outside libzstd's range are rejected", () => {
  for (const windowLog of [9, 31, 16.5, -1]) {
    assert.throws(() => zstd.streamCompressor({ windowLog }), RangeError);
    assert.throws(() => zstd.streamDecompressor({ windowLogMax: windowLog }), RangeError);
    assert.throws(() => zstd.streamCompressorCost({ windowLog }), RangeError);
  }
});
