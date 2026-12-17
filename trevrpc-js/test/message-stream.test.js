import assert from "node:assert/strict";
import test from "node:test";

import { encodeMessage } from "../src/compression.js";
import { FrameType, encodeFrame, encodeOutgoingFrame } from "../src/framing.js";
import {
  MessageStreamReader,
  MessageStreamStopCode,
  encodeMessageStream,
} from "../src/message-stream.js";
import { Code, TrevRpcError } from "../src/status.js";
import { chunked, concatBytes, hex, readMessageStream, readerOf } from "./support.js";

const bytes = (...values) => Uint8Array.from(values);
const text = (value) => new TextEncoder().encode(value);
const message = (value) => encodeFrame(FrameType.Message, text(value));
const grease = encodeFrame(0x21, bytes(1, 2));

/** The result of reading `parts`, concatenated, from chunks of every size, which all agree. */
async function readAll(parts, maxFrameSize, budget) {
  const wire = concatBytes(parts);
  const results = [];
  for (const size of [1, 2, 3, wire.byteLength || 1]) {
    results.push(await readMessageStream(readerOf(chunked(wire, size)), maxFrameSize, budget));
  }
  for (const result of results) {
    assert.deepEqual(result, results[0]);
  }
  return results[0];
}

const payloadOf = (result) => ({ ...result, frame: result.frame && hex(result.frame.payload) });

test("a message stream is its type, its flow ID and the message's frame", () => {
  const frame = encodeOutgoingFrame(encodeMessage(text("hi")));
  assert.equal(hex(encodeMessageStream(1, frame)), "000100026869");
  assert.equal(hex(encodeMessageStream(64, frame)), "00404000026869");
  assert.equal(hex(encodeMessageStream(2 ** 30, frame)), "00c000000040000000" + "00026869");
  assert.equal(hex(encodeMessageStream(2n ** 40n, frame)), "00c000010000000000" + "00026869");
});

test("a ZSTD_MESSAGE frame travels on a message stream too", async () => {
  const frame = encodeFrame(FrameType.ZstdMessage, bytes(7, 8, 9));
  const result = await readAll([encodeMessageStream(3, frame)]);
  assert.equal(result.kind, "message");
  assert.equal(result.flow, 3);
  assert.equal(result.frame.type, FrameType.ZstdMessage);
  assert.equal(hex(result.frame.payload), "070809");
});

test("a message stream decodes to its flow and message, whatever else it holds", async () => {
  const flow = bytes(5);
  for (const parts of [
    [bytes(0), flow, message("a")],
    [bytes(0), flow, grease, message("a"), grease, encodeFrame(0x4021, bytes())],
    [bytes(0x40, 0), bytes(0x40, 5), message("a")],
  ]) {
    const result = await readAll(parts);
    assert.equal(result.kind, "message");
    assert.equal(result.flow, 5);
    assert.equal(result.frame.type, FrameType.Message);
    assert.equal(hex(result.frame.payload), hex(text("a")));
  }
  // Flow IDs beyond 2^53 are bigints.
  const large = await readAll([bytes(0), bytes(0xc0, 0x20, 0, 0, 0, 0, 0, 0), message("a")]);
  assert.equal(large.flow, 2n ** 53n);
});

test("a message stream without exactly one message frame is invalid", async () => {
  const cases = {
    "no frames": [bytes(0, 1)],
    "only unknown frames": [bytes(0, 1), grease],
    "two messages": [bytes(0, 1), message("a"), message("b")],
    "two messages around unknown frames": [bytes(0, 1), message("a"), grease, message("b")],
    HEADERS: [bytes(0, 1), encodeFrame(FrameType.Headers, bytes())],
    STATUS: [bytes(0, 1), encodeFrame(FrameType.Status, bytes()), message("a")],
    ANSWER: [bytes(0, 1), message("a"), encodeFrame(FrameType.Answer, bytes())],
    REQUEST: [bytes(0, 1), encodeFrame(FrameType.Request, bytes())],
    DATAGRAM_COUNT: [bytes(0, 1), message("a"), encodeFrame(FrameType.DatagramCount, bytes(1))],
    STREAM_COUNT: [bytes(0, 1), message("a"), encodeFrame(FrameType.StreamCount, bytes(1))],
    PRIORITY_UPDATE: [
      bytes(0, 1),
      message("a"),
      encodeFrame(FrameType.PriorityUpdate, bytes(8, 0)),
    ],
    ZSTD_STREAM_MESSAGE: [bytes(0, 1), encodeFrame(FrameType.ZstdStreamMessage, bytes(0))],
    "a ZSTD_STREAM_MESSAGE after the message": [
      bytes(0, 1),
      message("a"),
      encodeFrame(FrameType.ZstdStreamMessage, bytes(0)),
    ],
    FIELD_MESSAGE: [bytes(0, 1), encodeFrame(FrameType.FieldMessage, bytes(0))],
    ZSTD_FIELD_MESSAGE: [bytes(0, 1), encodeFrame(FrameType.ZstdFieldMessage, bytes(0))],
    "a FIELD_MESSAGE after the message": [
      bytes(0, 1),
      message("a"),
      encodeFrame(FrameType.FieldMessage, bytes(0)),
    ],
    "a message and a ZSTD_MESSAGE": [
      bytes(0, 1),
      message("a"),
      encodeFrame(FrameType.ZstdMessage, bytes(0)),
    ],
    "a frame header cut short": [bytes(0, 1), message("a"), bytes(0)],
    "a frame cut short": [bytes(0, 1), message("a").subarray(0, 2)],
    "an unknown frame cut short": [bytes(0, 1), message("a"), grease.subarray(0, 3)],
  };
  for (const [name, parts] of Object.entries(cases)) {
    const result = await readAll(parts);
    assert.equal(result.kind, "invalid", name);
    assert.equal(typeof result.reason, "string", name);
  }
});

test("a stream of an unknown type, or without a flow ID, is ignored", async () => {
  for (const parts of [
    [],
    [bytes(0)],
    [bytes(0x40)],
    [bytes(0, 0x40)],
    [bytes(0, 0xc0, 0, 0)],
    [bytes(1, 1), message("a")],
    [bytes(0x21, 1), message("a")],
    [bytes(0x40, 0x21, 1), message("a")],
    // Not read past the type, so whatever follows cannot make it invalid.
    [bytes(0x21, 1), message("a"), message("b")],
  ]) {
    assert.deepEqual(
      await readAll(parts),
      { kind: "ignored", charged: 0 },
      hex(concatBytes(parts)),
    );
  }
});

test("the header and the message are read in two steps", async () => {
  const wire = concatBytes([encodeMessageStream(9, message("hi"))]);
  let reads = 0;
  const reader = {
    async read() {
      reads += 1;
      return reads === 1 ? { done: false, value: wire.slice(0, 3) } : { done: true };
    },
  };
  const stream = new MessageStreamReader(reader);
  // The header needs only the bytes up to the flow ID.
  assert.deepEqual(await stream.readHeader(), { kind: "flow", flow: 9 });
  assert.equal(reads, 1);
  const result = await stream.readMessage();
  assert.equal(result.kind, "invalid", "the first chunk ends inside the frame");

  const unknown = new MessageStreamReader(readerOf([bytes(0x21, 1, 2, 3)]));
  assert.deepEqual(await unknown.readHeader(), { kind: "unknown-type" });
  const short = new MessageStreamReader(readerOf([bytes(0, 0x40)]));
  assert.deepEqual(await short.readHeader(), { kind: "truncated" });
  const noFlow = new MessageStreamReader(readerOf([bytes(0, 0, 0, 2, 0x68, 0x69)]));
  assert.deepEqual(await noFlow.readHeader(), { kind: "no-flow" });
  assert.equal(MessageStreamStopCode, 1);
});

test("a message stream reads the message once its FIN arrives", async () => {
  const pending = Promise.withResolvers();
  const chunks = [encodeMessageStream(2, message("hi"))];
  const reader = {
    async read() {
      return chunks.length > 0 ? { done: false, value: chunks.shift() } : pending.promise;
    },
  };
  let settled = false;
  const reading = readMessageStream(reader).then((result) => {
    settled = true;
    return result;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(settled, false, "waits for FIN, since another frame could still make it invalid");
  pending.resolve({ done: true });
  assert.equal(payloadOf(await reading).frame, "6869");
});

test("a frame above the limit is rejected before its payload is read", async () => {
  const wire = concatBytes([bytes(0, 1), bytes(0, 0x44, 1)]);
  const read = readMessageStream(readerOf([wire]), 1024);
  await assert.rejects(read, (error) => error.code === Code.ResourceExhausted);
  // The same goes for an unknown frame.
  await assert.rejects(
    readMessageStream(readerOf([bytes(0, 1, 0x21, 0x44, 1)]), 1024),
    (error) => error.code === Code.ResourceExhausted,
  );
  const fits = await readMessageStream(readerOf([encodeMessageStream(1, message("abc"))]), 3);
  assert.equal(fits.kind, "message");
  assert.equal(
    (
      await readMessageStream(readerOf([encodeMessageStream(1, message("abcd"))]), 3).catch(
        (e) => e,
      )
    ).code,
    Code.ResourceExhausted,
  );
});

const exhausted = (error) => error instanceof TrevRpcError && error.code === Code.ResourceExhausted;

test("a message stream is charged its unknown frames' headers and payloads, and its message's payload", async () => {
  // Each unknown frame: a 1-byte type, a 1-byte length and 3 bytes, and one with 2-byte varints.
  const small = encodeFrame(0x21, new Uint8Array(3));
  const wide = concatBytes([bytes(0x40, 0x21, 0x40, 2), new Uint8Array(2)]);
  const parts = [bytes(0, 1), small, wide, message("abc"), small];
  const charge = 5 + 6 + 3 + 5;
  const result = await readAll(parts);
  assert.equal(result.charged, charge);
  assert.equal((await readAll(parts, undefined, charge)).kind, "message");
  await assert.rejects(readAll(parts, undefined, charge - 1), exhausted);
  // A ZSTD_MESSAGE costs nothing here: whoever decompresses it charges its decompressed size.
  const zstd = await readAll([
    bytes(0, 1),
    small,
    encodeFrame(FrameType.ZstdMessage, new Uint8Array(7)),
  ]);
  assert.equal(zstd.charged, 5);
  assert.equal(
    (
      await readAll(
        [bytes(0, 1), encodeFrame(FrameType.ZstdMessage, new Uint8Array(7))],
        undefined,
        0,
      )
    ).kind,
    "message",
  );
  // Frames that make the stream invalid cost what came before them.
  const invalid = await readAll([bytes(0, 1), small, encodeFrame(FrameType.Headers, bytes(1, 2))]);
  assert.deepEqual([invalid.kind, invalid.charged], ["invalid", 5]);
  // Without a budget everything is accepted.
  assert.equal((await readAll(parts, undefined, Infinity)).charged, charge);
});

test("many small unknown frames exhaust the budget before their payloads are read", async () => {
  const frame = encodeFrame(0x21, new Uint8Array(10)); // 12 bytes each
  const count = 1000;
  const budget = 12 * 100;
  let read = 0;
  const chunks = [bytes(0, 1), ...Array.from({ length: count }, () => frame), message("a")];
  const reader = {
    async read() {
      read += 1;
      const value = chunks.shift();
      return value === undefined ? { done: true } : { done: false, value };
    },
  };
  await assert.rejects(readMessageStream(reader, undefined, budget), exhausted);
  // It stops at the 101st frame; the stream is not read to its end.
  assert.equal(read, 1 + 101);

  // The same frames in one chunk, and in chunks that split headers, are charged alike.
  const wire = concatBytes([bytes(0, 1), ...Array.from({ length: count }, () => frame)]);
  for (const size of [1, 5, 12, wire.byteLength]) {
    const chunked = [];
    for (let offset = 0; offset < wire.byteLength; offset += size) {
      chunked.push(wire.slice(offset, offset + size));
    }
    await assert.rejects(
      readMessageStream(readerOf(chunked), undefined, budget),
      exhausted,
      `${size}`,
    );
  }
});

test("the budget is checked before an unknown frame's payload is read", async () => {
  // The header says 1000 bytes follow, which the budget does not allow; none are sent.
  const reader = readerOf([bytes(0, 1, 0x21, 0x43, 0xe8)]);
  await assert.rejects(readMessageStream(reader, 4096, 100), exhausted);
  // A message frame is charged by its header too.
  const messageHeader = readerOf([bytes(0, 1, 0, 0x43, 0xe8)]);
  await assert.rejects(readMessageStream(messageHeader, 4096, 100), exhausted);
  // The frame size limit comes first, with the same error code.
  await assert.rejects(
    readMessageStream(readerOf([bytes(0, 1, 0, 0x43, 0xe8)]), 10, 100),
    exhausted,
  );
});

test("a stream's charge is reported without a budget, for the call to deduct", async () => {
  const stream = new MessageStreamReader(readerOf([encodeMessageStream(1, message("hello"))]));
  assert.deepEqual(await stream.readHeader(), { kind: "flow", flow: 1 });
  const result = await stream.readMessage();
  assert.equal(result.charged, 5);
  assert.equal(hex(result.frame.payload), hex(text("hello")));
});

test("a stream that fails while it is read rejects with its error", async () => {
  const failure = new Error("stream reset");
  const failing = (chunks) => ({
    async read() {
      if (chunks.length === 0) {
        throw failure;
      }
      return { done: false, value: chunks.shift() };
    },
  });
  // Before the flow ID, inside a frame, and between frames.
  for (const chunks of [
    [],
    [bytes(0)],
    [bytes(0, 1, 0, 5)],
    [encodeMessageStream(1, message("a"))],
  ]) {
    await assert.rejects(readMessageStream(failing(chunks)), failure);
  }
});
