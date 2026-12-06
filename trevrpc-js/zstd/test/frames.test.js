// One-shot frames: the frames compressors write, which Node's own zstd also reads, the options of
// their headers, dictionaries, and how decompression fails.
import assert from "node:assert/strict";
import test from "node:test";
import { constants, zstdCompressSync, zstdDecompressSync } from "node:zlib";

import { ZstdError, createZstd } from "@trevrpc/zstd";

import { Magic, descriptor, largeInput, record, throwsZstd, trainedDictionary } from "./support.js";

const zstd = await createZstd();
const text = new TextEncoder().encode("a small message that repeats, ".repeat(40));

test("frames are standard zstd frames, in both directions", () => {
  const frame = zstd.compressor().compress(text);
  assert.deepEqual([...frame.subarray(0, 4)], Magic);
  assert.ok(frame.byteLength < text.byteLength / 4);
  assert.deepEqual(new Uint8Array(zstdDecompressSync(frame)), text);

  const decompressor = zstd.decompressor();
  assert.deepEqual(decompressor.decompress(frame, text.byteLength), text);
  const foreign = zstdCompressSync(text, { params: { [constants.ZSTD_c_compressionLevel]: 19 } });
  assert.deepEqual(decompressor.decompress(foreign, text.byteLength), text);
});

test("trained dictionaries carry their ID and work with other encoders", () => {
  const dictionary = zstd.dictionary(trainedDictionary, { level: 1 });
  assert.equal(dictionary.id, 1);
  assert.ok(Object.isFrozen(dictionary));

  const compressor = zstd.compressor({ level: 1 });
  const decompressor = zstd.decompressor();
  const frame = compressor.compress(record, dictionary);
  assert.ok(frame.byteLength < compressor.compress(record).byteLength);
  assert.equal(descriptor(frame).dictionaryIdFlag, 1);
  assert.equal(frame[5], 1);
  assert.deepEqual(decompressor.decompress(frame, record.byteLength, dictionary), record);
  assert.deepEqual(
    new Uint8Array(zstdDecompressSync(frame, { dictionary: trainedDictionary })),
    record,
  );
  const foreign = zstdCompressSync(record, { dictionary: trainedDictionary });
  assert.deepEqual(decompressor.decompress(foreign, record.byteLength, dictionary), record);

  // The frame names its dictionary.
  throwsZstd(() => decompressor.decompress(frame, record.byteLength), "dictionary_wrong");
});

test("raw content dictionaries have ID 0", () => {
  const content = new TextEncoder().encode('{"user":"user-1","kind":"position","tags":["alpha"]}');
  const dictionary = zstd.dictionary(content);
  assert.equal(dictionary.id, 0);
  const message = new TextEncoder().encode('{"user":"user-2","kind":"position","tags":["beta"]}');
  const frame = zstd.compressor().compress(message, dictionary);
  assert.equal(descriptor(frame).dictionaryIdFlag, 0);
  assert.deepEqual(zstd.decompressor().decompress(frame, message.byteLength, dictionary), message);
  assert.deepEqual(new Uint8Array(zstdDecompressSync(frame, { dictionary: content })), message);
});

test("magicless frames are standard frames without the magic number", () => {
  const standard = zstd.compressor({ level: 1 }).compress(text);
  const magicless = zstd.compressor({ level: 1, magicless: true }).compress(text);
  assert.deepEqual(magicless, standard.subarray(4));
  assert.deepEqual(
    zstd.decompressor({ magicless: true }).decompress(magicless, text.byteLength),
    text,
  );
  throwsZstd(() => zstd.decompressor().decompress(magicless, text.byteLength), "prefix_unknown");
});

test("header options", () => {
  const dictionary = zstd.dictionary(trainedDictionary);
  const decompressor = zstd.decompressor();

  const plain = zstd.compressor().compress(record, dictionary);
  assert.deepEqual(descriptor(plain), {
    contentSizeFlag: 0,
    singleSegment: 1,
    checksum: 0,
    dictionaryIdFlag: 1,
  });

  const checked = zstd.compressor({ checksum: true }).compress(record, dictionary);
  assert.equal(descriptor(checked).checksum, 1);
  assert.deepEqual(decompressor.decompress(checked, record.byteLength, dictionary), record);
  const corrupt = checked.slice();
  corrupt[corrupt.byteLength - 1] ^= 1;
  throwsZstd(
    () => decompressor.decompress(corrupt, record.byteLength, dictionary),
    "checksum_wrong",
  );

  const anonymous = zstd.compressor({ dictionaryId: false }).compress(record, dictionary);
  assert.equal(descriptor(anonymous).dictionaryIdFlag, 0);
  assert.deepEqual(decompressor.decompress(anonymous, record.byteLength, dictionary), record);

  const unsized = zstd.compressor({ contentSize: false }).compress(text);
  assert.deepEqual(
    { ...descriptor(unsized), checksum: undefined, dictionaryIdFlag: undefined },
    { contentSizeFlag: 0, singleSegment: 0, checksum: undefined, dictionaryIdFlag: undefined },
  );
  assert.deepEqual(decompressor.decompress(unsized, text.byteLength), text);
});

test("decompression produces exactly the size given", () => {
  const frame = zstd.compressor().compress(text);
  const decompressor = zstd.decompressor();
  throwsZstd(() => decompressor.decompress(frame, text.byteLength - 1), "dstSize_tooSmall");
  throwsZstd(() => decompressor.decompress(frame, text.byteLength + 1), "srcSize_wrong");
  throwsZstd(
    () => decompressor.decompress(frame.subarray(0, -3), text.byteLength),
    "srcSize_wrong",
  );
  throwsZstd(() => decompressor.decompress(new Uint8Array(32), 10), "prefix_unknown");
  // Failures leave the context usable.
  assert.deepEqual(decompressor.decompress(frame, text.byteLength), text);
  assert.throws(() => decompressor.decompress(frame, -1), RangeError);
  assert.throws(() => decompressor.decompress(frame, 1.5), RangeError);
  assert.throws(() => decompressor.decompress(frame, BigInt(text.byteLength)), RangeError);
});

test("every level compresses, and levels outside libzstd's range are rejected", () => {
  const decompressor = zstd.decompressor();
  for (const level of [-131072, -5, 0, 1, 2, 3, 4, 9, 19, 22]) {
    const frame = zstd.compressor({ level }).compress(text);
    assert.deepEqual(decompressor.decompress(frame, text.byteLength), text, `level ${level}`);
    const dictionary = zstd.dictionary(trainedDictionary, { level });
    const framed = zstd.compressor().compress(record, dictionary);
    assert.deepEqual(decompressor.decompress(framed, record.byteLength, dictionary), record);
  }
  for (const level of [23, -131073, 1.5, Number.NaN]) {
    assert.throws(() => zstd.compressor({ level }), RangeError);
    assert.throws(() => zstd.dictionary(trainedDictionary, { level }), RangeError);
  }
});

test("large inputs grow the module's memory", () => {
  const input = largeInput(6 << 20);
  const frame = zstd.compressor({ level: 1 }).compress(input);
  assert.ok(frame.byteLength <= zstd.compressBound(input.byteLength));
  assert.deepEqual(zstd.decompressor().decompress(frame, input.byteLength), input);
  assert.deepEqual(new Uint8Array(zstdDecompressSync(frame)), input);
});

test("empty inputs are frames of empty content", () => {
  const frame = zstd.compressor().compress(new Uint8Array(0));
  assert.ok(frame.byteLength > 0);
  assert.deepEqual(zstd.decompressor().decompress(frame, 0), new Uint8Array(0));
});

test("inputs are any ArrayBuffer or view, and outputs are copies", () => {
  const compressor = zstd.compressor();
  const reference = compressor.compress(text);
  assert.deepEqual(compressor.compress(text.slice().buffer), reference);
  assert.deepEqual(compressor.compress(new DataView(text.buffer)), reference);
  const padded = new Uint8Array(text.byteLength + 8);
  padded.set(text, 3);
  assert.deepEqual(compressor.compress(padded.subarray(3, 3 + text.byteLength)), reference);
  assert.deepEqual(compressor.compress(Buffer.from(text)), reference);
  assert.throws(() => compressor.compress("text"), TypeError);
  assert.throws(() => compressor.compress([1, 2, 3]), TypeError);

  const frame = compressor.compress(text);
  compressor.compress(new Uint8Array(1000));
  assert.deepEqual(frame, reference);
  assert.equal(frame.buffer.byteLength, frame.byteLength);
});

test("closed objects and foreign dictionaries are rejected", async () => {
  const compressor = zstd.compressor();
  compressor.close();
  compressor.close();
  assert.throws(() => compressor.compress(text), /compressor is closed/);
  const decompressor = zstd.decompressor();
  decompressor.close();
  assert.throws(() => decompressor.decompress(text, 1), /decompressor is closed/);

  const dictionary = zstd.dictionary(trainedDictionary);
  dictionary.close();
  dictionary.close();
  assert.throws(() => zstd.compressor().compress(record, dictionary), /dictionary is closed/);
  assert.throws(
    () => zstd.decompressor().decompress(record, 1, dictionary),
    /dictionary is closed/,
  );

  const other = await createZstd();
  const foreign = other.dictionary(trainedDictionary);
  assert.throws(() => zstd.compressor().compress(record, foreign), /another instance/);
  assert.throws(() => zstd.compressor().compress(record, { id: 1 }), /not a dictionary/);
  assert.throws(() => zstd.compressor().compress(record, null), /not a dictionary/);
});

test("invalid zstd-format dictionaries are rejected", () => {
  const broken = trainedDictionary.slice(0, 64);
  throwsZstd(() => zstd.dictionary(broken), "dictionary_corrupted");
  assert.throws(() => zstd.dictionary("dictionary"), TypeError);
});

test("ZstdError", () => {
  const error = new ZstdError("corruption_detected", "decompression failed");
  assert.ok(error instanceof Error);
  assert.equal(error.name, "ZstdError");
  assert.equal(error.code, "corruption_detected");
  assert.equal(error.message, "zstd: decompression failed (corruption_detected)");
});
