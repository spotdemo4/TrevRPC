// Message arrival timing (#910): the `messageTiming` call option and recvTimed(), which return when
// the first and the last byte of each streamed response message arrived. Most tests drive a fake
// `performance.now()` clock, which makes the times exact; one uses real delays and checks lower
// bounds only.
import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { CompressedEcho } from "../build/interop/gen/compressed_pb.js";
import { Echo, EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { PlainSchema, Unreliable } from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { encodeMessage } from "../src/compression.js";
import { encodeDatagram } from "../src/datagram.js";
import {
  FrameReader,
  FrameType,
  encodeFrame,
  encodeMessageFrame,
  marshalMessage,
} from "../src/framing.js";
import { encodeOutgoingMessageStream } from "../src/message-stream.js";
import { Code, TrevRpcError } from "../src/status.js";
import { StreamCompression } from "../src/wire.js";
import { createCompression } from "../src/zstd.js";
import {
  concatBytes,
  deferred,
  fakeDatagrams,
  fakeTransport,
  fakeUnidirectionalStreams,
  turn,
} from "./support.js";
import { encodeStatusFrame } from "./wire-server.js";

/** Replaces performance.now() with a clock the test sets; it is restored after the test. */
function fakeClock(t) {
  let now = 0;
  t.mock.method(performance, "now", () => now);
  return {
    set(ms) {
      now = ms;
    },
  };
}

/** The MESSAGE frame of an Echo response, which is what a server sends on the call's stream. */
const messageFrame = (message) =>
  encodeMessageFrame(marshalMessage(EchoResponseSchema, { message, index: 0 }));

const okStatus = () => encodeStatusFrame({ code: Code.Ok, message: "", metadata: {} });

/** The timing a message that arrived in one read at `at`, as a frame of `wireSize` bytes, has. */
const atOnce = (at, wireSize) => ({
  firstByteAt: at,
  lastByteAt: at,
  wireSize,
  laterBytes: 0,
});

/**
 * Opens an Echo call of `method` ("serverStream" or "bidi") and resolves with the call and the
 * server's end of its stream, once the server read the REQUEST. `options` are the call options.
 */
async function openEcho(method, options) {
  const served = deferred();
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    served.resolve(stream);
  });
  const echo = createClient(Echo, transport);
  const call = method === "bidi" ? await echo.bidi(options) : await echo.serverStream({}, options);
  return { call, server: await served.promise, transport };
}

/** Writes `bytes` to the response stream with the clock at `at`, and lets the client read them. */
async function writeAt(clock, server, at, bytes) {
  clock.set(at);
  await server.write(bytes);
  await turn();
}

test("a message that arrives in two reads is timed from the first read to the last", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const frame = messageFrame("in two parts");
  const cut = 4;

  const receiving = call.recvTimed();
  await writeAt(clock, server, 100, frame.subarray(0, cut));
  await writeAt(clock, server, 130, frame.subarray(cut));
  const { message, timing } = await receiving;
  assert.equal(message.message, "in two parts");
  assert.deepEqual(timing, {
    firstByteAt: 100,
    lastByteAt: 130,
    wireSize: frame.byteLength,
    laterBytes: frame.byteLength - cut,
  });
  await call.close();
});

test("a message that arrives in many reads counts the bytes after the first read", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const frame = messageFrame("in many parts");

  const receiving = call.recvTimed();
  // The header is split inside, and every read brings two bytes.
  for (let offset = 0, at = 10; offset < frame.byteLength; offset += 2, at += 10) {
    await writeAt(clock, server, at, frame.subarray(offset, offset + 2));
  }
  const { timing } = await receiving;
  const reads = Math.ceil(frame.byteLength / 2);
  assert.deepEqual(timing, {
    firstByteAt: 10,
    lastByteAt: reads * 10,
    wireSize: frame.byteLength,
    laterBytes: frame.byteLength - 2,
  });
  await call.close();
});

test("a message that arrives within one read has equal times and no later bytes", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const frame = messageFrame("at once");

  const receiving = call.recvTimed();
  await writeAt(clock, server, 100, frame);
  assert.deepEqual((await receiving).timing, atOnce(100, frame.byteLength));
  await call.close();
});

test("messages that share a read share its time, and one that spans reads starts in the earlier", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const [a, b, c, d] = ["a", "bb", "ccc", "dddd"].map(messageFrame);
  const bCut = 3;
  const dCut = 2;

  // Read 1 brings `a` and the start of `b`, read 2 the rest of `b`, `c` and the start of `d`, and
  // read 3 the rest of `d`.
  await writeAt(clock, server, 100, concatBytes([a, b.subarray(0, bCut)]));
  assert.deepEqual((await call.recvTimed()).timing, atOnce(100, a.byteLength));

  const second = call.recvTimed();
  await turn();
  await writeAt(clock, server, 130, concatBytes([b.subarray(bCut), c, d.subarray(0, dCut)]));
  assert.deepEqual((await second).timing, {
    firstByteAt: 100,
    lastByteAt: 130,
    wireSize: b.byteLength,
    laterBytes: b.byteLength - bCut,
  });
  // `c` was in the read before the one that is read now: it arrived with it.
  assert.deepEqual((await call.recvTimed()).timing, atOnce(130, c.byteLength));

  const fourth = call.recvTimed();
  await turn();
  await writeAt(clock, server, 160, d.subarray(dCut));
  assert.deepEqual((await fourth).timing, {
    firstByteAt: 130,
    lastByteAt: 160,
    wireSize: d.byteLength,
    laterBytes: d.byteLength - dCut,
  });
  await call.close();
});

test("frames before a message are not part of its timing", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const headers = encodeFrame(FrameType.Headers, new Uint8Array(0));
  const unknown = encodeFrame(0x21, new Uint8Array(40));
  const frame = messageFrame("after others");

  // The first read holds only frames that are not messages: the message starts with the next.
  const first = call.recvTimed();
  await writeAt(clock, server, 100, concatBytes([headers, unknown]));
  await writeAt(clock, server, 130, frame);
  assert.deepEqual((await first).timing, atOnce(130, frame.byteLength));

  // A read that holds the start of the next message after such frames is where it starts.
  const next = messageFrame("split after others");
  const cut = 3;
  const second = call.recvTimed();
  await writeAt(clock, server, 200, concatBytes([unknown, next.subarray(0, cut)]));
  await writeAt(clock, server, 260, next.subarray(cut));
  assert.deepEqual((await second).timing, {
    firstByteAt: 200,
    lastByteAt: 260,
    wireSize: next.byteLength,
    laterBytes: next.byteLength - cut,
  });
  await call.close();
});

test("a message in a real delay takes at least that long from first to last byte", async () => {
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const frame = messageFrame("slowly");
  const cut = 5;
  const pauseMs = 30;

  const receiving = call.recvTimed();
  await server.write(frame.subarray(0, cut));
  // The client reads the first part before the pause starts, so the pause lies between the reads
  // however late the client gets to them.
  await turn();
  await sleep(pauseMs);
  await server.write(frame.subarray(cut));
  const { timing } = await receiving;
  // Timers may fire a little early; the times are never closer than the pause by more than that.
  assert.ok(
    timing.lastByteAt - timing.firstByteAt >= pauseMs - 2,
    `the times are ${timing.lastByteAt - timing.firstByteAt} ms apart`,
  );
  assert.equal(timing.wireSize, frame.byteLength);
  assert.equal(timing.laterBytes, frame.byteLength - cut);
  await call.close();
});

test("timing uses the clock of performance.now()", async () => {
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  const before = performance.now();
  const receiving = call.recvTimed();
  await server.write(messageFrame("now"));
  const { timing } = await receiving;
  const after = performance.now();
  assert.ok(timing.firstByteAt >= before && timing.lastByteAt <= after);
  await call.close();
});

test("a call without the option gets no timing for any message", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("serverStream");
  const frames = ["a", "b", "c"].map(messageFrame);

  const first = call.recvTimed();
  await writeAt(clock, server, 100, frames[0].subarray(0, 3));
  await writeAt(clock, server, 130, concatBytes([frames[0].subarray(3), frames[1]]));
  const firstMessage = await first;
  assert.equal(firstMessage.message.message, "a");
  assert.equal(firstMessage.timing, undefined);
  const second = await call.recvTimed();
  assert.equal(second.message.message, "b");
  assert.equal(second.timing, undefined);
  await writeAt(clock, server, 160, concatBytes([frames[2], okStatus()]));
  assert.equal((await call.recvTimed()).timing, undefined);
  assert.equal(await call.recvTimed(), undefined);
  await call.close();
});

test("a call without the option reads the clock for nothing", async (t) => {
  const { call, server } = await openEcho("serverStream");
  const now = t.mock.method(performance, "now");
  await server.write(concatBytes([messageFrame("a"), messageFrame("b"), okStatus()]));
  assert.equal((await call.recvAvailable()).length, 2);
  assert.equal(await call.recvTimed(), undefined);
  assert.equal(now.mock.callCount(), 0);
});

test("recvTimed() ends and fails like recv()", async () => {
  const { call, server } = await openEcho("serverStream", { messageTiming: true });
  await server.write(concatBytes([messageFrame("only"), okStatus()]));
  assert.equal((await call.recvTimed()).message.message, "only");
  assert.equal(await call.recvTimed(), undefined);
  assert.equal(await call.recvTimed(), undefined);
  assert.equal((await call.status).code, Code.Ok);

  const failing = await openEcho("serverStream", { messageTiming: true });
  await failing.server.write(
    concatBytes([
      messageFrame("before"),
      encodeStatusFrame({ code: Code.NotFound, message: "gone", metadata: {} }),
    ]),
  );
  assert.equal((await failing.call.recvTimed()).message.message, "before");
  await assert.rejects(
    failing.call.recvTimed(),
    (error) => error instanceof TrevRpcError && error.code === Code.NotFound,
  );
});

test("the option can be a client default, which a call overrides", async (t) => {
  const clock = fakeClock(t);
  const served = [];
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    served.shift().resolve(stream);
  });
  const echo = createClient(Echo, transport, { messageTiming: true });
  const frame = messageFrame("default");

  served.push(deferred());
  const first = served[0];
  const timed = await echo.serverStream({});
  const receiving = timed.recvTimed();
  await writeAt(clock, await first.promise, 50, frame);
  assert.deepEqual((await receiving).timing, atOnce(50, frame.byteLength));
  await timed.close();

  const second = deferred();
  served.push(second);
  const untimed = await echo.serverStream({}, { messageTiming: false });
  await (await second.promise).write(frame);
  assert.equal((await untimed.recvTimed()).timing, undefined);
  await untimed.close();
});

test("the option does nothing for unary and client-streaming calls", async () => {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    while ((await stream.readFrame()) !== null) {
      // Read the request messages to their end.
    }
    await stream.write(concatBytes([messageFrame("single"), okStatus()]));
    await stream.finish();
  });
  const echo = createClient(Echo, transport);
  const unary = await echo.unary({ message: "x" }, { messageTiming: true });
  assert.equal(unary.message, "single");
  const upload = await echo.clientStream({ messageTiming: true });
  assert.equal("recvTimed" in upload, false);
  await upload.send({ message: "x" });
  assert.equal((await upload.closeAndRecv()).message, "single");
  await transport.settled();
});

test("a bidirectional call reads ahead and times each message as it arrived", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("bidi", { messageTiming: true });
  const frames = ["a", "b", "c", "d"].map(messageFrame);

  // The call reads its response ahead while its request is open, so the times are the arrival,
  // however late the caller receives.
  await writeAt(clock, server, 100, concatBytes([frames[0], frames[1]]));
  await writeAt(clock, server, 130, frames[2]);
  await writeAt(clock, server, 160, frames[3]);
  clock.set(900);
  const timings = [];
  for (let i = 0; i < 4; i++) {
    timings.push((await call.recvTimed()).timing);
  }
  assert.deepEqual(timings, [
    atOnce(100, frames[0].byteLength),
    atOnce(100, frames[1].byteLength),
    atOnce(130, frames[2].byteLength),
    atOnce(160, frames[3].byteLength),
  ]);
  await call.close();
});

test("plain receives leave the timing of the other messages in step", async (t) => {
  const clock = fakeClock(t);
  const { call, server } = await openEcho("bidi", { messageTiming: true });
  const names = ["a", "b", "c", "d", "e", "f"];
  const frames = names.map(messageFrame);
  for (const [index, frame] of frames.entries()) {
    await writeAt(clock, server, 100 + index * 10, frame);
  }

  assert.equal((await call.recv()).message, "a");
  assert.deepEqual(
    (await call.recvAvailable()).map(({ message }) => message),
    names.slice(1, 6),
  );
  await writeAt(clock, server, 300, messageFrame("g"));
  await writeAt(clock, server, 310, messageFrame("h"));
  const g = await call.recvTimed();
  assert.equal(g.message.message, "g");
  assert.deepEqual(g.timing, atOnce(300, messageFrame("g").byteLength));
  assert.equal((await call.recv()).message, "h");
  await writeAt(clock, server, 400, messageFrame("i"));
  const i = await call.recvTimed();
  assert.deepEqual(i.timing, atOnce(400, messageFrame("i").byteLength));
  await call.close();
});

test("a replayed call keeps timing its responses", async (t) => {
  const clock = fakeClock(t);
  const compression = await createCompression();
  const served = deferred();
  const requests = [];
  const transport = fakeTransport(async (stream) => {
    const request = await stream.readRequest();
    requests.push(request);
    if (request.streamCompression === StreamCompression.Optimistic) {
      await stream.refuse();
      return;
    }
    await stream.readMessage(EchoRequestSchema);
    served.resolve(stream);
  });
  transport.compression = compression;
  const call = await createClient(CompressedEcho, transport).bidi({ messageTiming: true });
  await call.send({ message: "go" });
  const server = await served.promise;
  assert.equal(requests.length, 2, "the call was replayed once");

  const frame = messageFrame("replayed");
  const cut = 6;
  const receiving = call.recvTimed();
  await writeAt(clock, server, 100, frame.subarray(0, cut));
  await writeAt(clock, server, 140, frame.subarray(cut));
  assert.deepEqual((await receiving).timing, {
    firstByteAt: 100,
    lastByteAt: 140,
    wireSize: frame.byteLength,
    laterBytes: frame.byteLength - cut,
  });
  await call.close();
});

// FrameReader.

/** A reader of the chunks `[at, bytes]` that sets the clock to `at` as each is read. */
function timedReaderOf(clock, chunks) {
  const pending = [...chunks];
  return {
    async read() {
      const next = pending.shift();
      if (next === undefined) {
        return { done: true, value: undefined };
      }
      clock.set(next[0]);
      return { done: false, value: next[1] };
    },
  };
}

test("a frame reader that is not timed has no arrival and reads no clock", async (t) => {
  const now = t.mock.method(performance, "now");
  const reader = new FrameReader(
    timedReaderOf({ set() {} }, [[1, encodeFrame(FrameType.Message, new Uint8Array(3))]]),
  );
  assert.equal((await reader.readFrame()).type, FrameType.Message);
  assert.equal(reader.arrival, undefined);
  assert.equal(now.mock.callCount(), 0);
});

test("a timed frame reader reports the arrival of the last message frame it returned", async (t) => {
  const clock = fakeClock(t);
  const message = encodeFrame(FrameType.Message, new Uint8Array(10));
  const status = encodeFrame(FrameType.Status, new Uint8Array(2));
  const reader = new FrameReader(
    timedReaderOf(clock, [
      [5, message.subarray(0, 1)],
      [8, message.subarray(1, 4)],
      [9, concatBytes([message.subarray(4), status, message])],
    ]),
    true,
  );
  assert.equal(reader.arrival, undefined, "nothing was read");
  assert.equal((await reader.readFrame()).type, FrameType.Message);
  assert.deepEqual(reader.arrival, {
    firstByteAt: 5,
    lastByteAt: 9,
    wireSize: message.byteLength,
    laterBytes: message.byteLength - 1,
  });
  // A frame that is not a message leaves the arrival of the message before it.
  assert.equal((await reader.readFrame()).type, FrameType.Status);
  assert.equal(reader.arrival.wireSize, message.byteLength);
  // The next message is buffered in full, and came with the read at 9.
  assert.equal(reader.tryReadFrame().type, FrameType.Message);
  assert.deepEqual(reader.arrival, atOnce(9, message.byteLength));
});

test("a timed frame reader counts a header as it was encoded, and every message type", async (t) => {
  const clock = fakeClock(t);
  // MESSAGE with its length in two bytes, which is not minimal.
  const padded = Uint8Array.of(FrameType.Message, 0x40, 0x03, 1, 2, 3);
  const zstd = encodeFrame(FrameType.ZstdMessage, new Uint8Array(5));
  const stream = encodeFrame(FrameType.ZstdStreamMessage, new Uint8Array(5));
  const field = encodeFrame(FrameType.FieldMessage, new Uint8Array(5));
  const zstdField = encodeFrame(FrameType.ZstdFieldMessage, new Uint8Array(5));
  const reader = new FrameReader(
    timedReaderOf(clock, [[7, concatBytes([padded, zstd, stream, field, zstdField])]]),
    true,
  );
  for (const frame of [padded, zstd, stream, field, zstdField]) {
    await reader.readFrame();
    assert.deepEqual(reader.arrival, atOnce(7, frame.byteLength));
  }
});

test("a timed frame reader takes the time a reader says its bytes arrived", async (t) => {
  const clock = fakeClock(t);
  const frame = encodeFrame(FrameType.Message, new Uint8Array(6));
  clock.set(1000);
  const reader = new FrameReader(
    {
      read: async () => ({ done: false, value: frame, at: 40 }),
    },
    true,
  );
  await reader.readFrame();
  assert.deepEqual(reader.arrival, atOnce(40, frame.byteLength));
});

// Datagrams and message streams.

const byText = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

/** A session with datagrams and message streams, and a call to Unreliable.Server on it. */
async function openUnreliable(options) {
  const datagrams = fakeDatagrams();
  const uni = fakeUnidirectionalStreams();
  const served = deferred();
  const transport = fakeTransport(async (stream) => {
    const request = await stream.readRequest();
    served.resolve({ stream, flow: Number(request.datagramFlow) });
  });
  transport.datagrams = datagrams;
  transport.incomingUnidirectionalStreams = uni.incomingUnidirectionalStreams;
  transport.createUnidirectionalStream = (streamOptions) =>
    uni.createUnidirectionalStream(streamOptions);
  const call = await createClient(Unreliable, transport).server({ text: "go" }, options);
  return { call, datagrams, uni, ...(await served.promise) };
}

/** An outgoing message of Plain with the text `text`. */
const plain = (text) => encodeMessage(marshalMessage(PlainSchema, { text }));

/** The size of the frame of a message of Plain with a short `text`: type, length and payload. */
const plainFrameSize = (text) => 2 + plain(text).payload.byteLength;

test("a datagram message arrives at once, whenever it is received", async (t) => {
  const clock = fakeClock(t);
  const { call, datagrams, stream, flow } = await openUnreliable({ messageTiming: true });
  await stream.writeHeaders();
  await turn();

  // Two messages of one datagram arrived with it; the flow ID is not part of their size.
  clock.set(200);
  datagrams.push(encodeDatagram(flow, [plain("one"), plain("two")]));
  await turn();
  clock.set(900);
  const one = await call.recvTimed();
  const two = await call.recvTimed();
  assert.equal(one.message.text, "one");
  assert.deepEqual(one.timing, atOnce(200, plainFrameSize("one")));
  assert.equal(two.message.text, "two");
  assert.deepEqual(two.timing, atOnce(200, plainFrameSize("two")));
  await call.close();
});

test("a datagram that arrives before the call's HEADERS keeps the time it arrived", async (t) => {
  const clock = fakeClock(t);
  const { call, datagrams, stream, flow } = await openUnreliable({ messageTiming: true });
  clock.set(100);
  datagrams.push(encodeDatagram(flow, [plain("early")]));
  await turn();
  clock.set(300);
  await stream.writeHeaders();
  await turn();
  clock.set(500);
  const early = await call.recvTimed();
  assert.equal(early.message.text, "early");
  assert.deepEqual(early.timing, atOnce(100, plainFrameSize("early")));
  await call.close();
});

test("a message stream message is timed from its frame, not its prefix", async (t) => {
  const clock = fakeClock(t);
  const { call, uni, stream, flow } = await openUnreliable({ messageTiming: true });
  await stream.writeHeaders();
  await turn();
  const bytes = encodeOutgoingMessageStream(flow, plain("on a stream"));
  const prefix = 2;
  const frameSize = bytes.byteLength - prefix;

  // The first read holds the prefix and the start of the frame; the rest comes later.
  const incoming = uni.incoming();
  clock.set(100);
  incoming.write(bytes.subarray(0, prefix + 3));
  await turn();
  clock.set(150);
  incoming.write(bytes.subarray(prefix + 3));
  await turn();
  clock.set(170);
  incoming.close();
  clock.set(400);
  const received = await call.recvTimed();
  assert.equal(received.message.text, "on a stream");
  assert.deepEqual(received.timing, {
    firstByteAt: 100,
    lastByteAt: 150,
    wireSize: frameSize,
    laterBytes: frameSize - 3,
  });
  await call.close();
});

test("a message stream whose prefix came alone has its frame timed from the next read", async (t) => {
  const clock = fakeClock(t);
  const { call, uni, stream, flow } = await openUnreliable({ messageTiming: true });
  await stream.writeHeaders();
  await turn();
  const bytes = encodeOutgoingMessageStream(flow, plain("late frame"));
  const prefix = 2;

  const incoming = uni.incoming();
  clock.set(100);
  incoming.write(bytes.subarray(0, prefix));
  await turn();
  clock.set(150);
  incoming.write(bytes.subarray(prefix));
  await turn();
  incoming.close();
  const received = await call.recvTimed();
  assert.deepEqual(received.timing, atOnce(150, bytes.byteLength - prefix));
  await call.close();

  // A stream that came whole is one read.
  const whole = await openUnreliable({ messageTiming: true });
  await whole.stream.writeHeaders();
  await turn();
  clock.set(220);
  whole.uni.push(encodeOutgoingMessageStream(whole.flow, plain("whole")));
  await turn();
  clock.set(300);
  assert.deepEqual((await whole.call.recvTimed()).timing, atOnce(220, plainFrameSize("whole")));
  await whole.call.close();
});

test("the call's stream, datagrams and message streams are timed on one call", async (t) => {
  const clock = fakeClock(t);
  const { call, datagrams, uni, stream, flow } = await openUnreliable({ messageTiming: true });
  await stream.writeHeaders();
  await turn();
  const onStream = encodeMessageFrame(marshalMessage(PlainSchema, { text: "stream" }));

  clock.set(100);
  await stream.write(onStream);
  await turn();
  clock.set(200);
  datagrams.push(encodeDatagram(flow, [plain("datagram")]));
  await turn();
  clock.set(300);
  uni.push(encodeOutgoingMessageStream(flow, plain("message stream")));
  await turn();
  clock.set(900);

  const timings = new Map();
  for (let i = 0; i < 3; i++) {
    const { message, timing } = await call.recvTimed();
    timings.set(message.text, timing);
  }
  assert.deepEqual(timings.get("stream"), atOnce(100, onStream.byteLength));
  assert.deepEqual(timings.get("datagram"), atOnce(200, plainFrameSize("datagram")));
  assert.deepEqual(timings.get("message stream"), atOnce(300, plainFrameSize("message stream")));
  await call.close();
});

test("without the option no message of any path has a timing", async () => {
  const { call, datagrams, uni, stream, flow } = await openUnreliable();
  await stream.writeHeaders();
  await turn();
  const onStream = encodeMessageFrame(marshalMessage(PlainSchema, { text: "stream" }));

  await stream.write(onStream);
  await turn();
  datagrams.push(encodeDatagram(flow, [plain("datagram")]));
  await turn();
  uni.push(encodeOutgoingMessageStream(flow, plain("message stream")));
  await turn();

  const texts = [];
  for (let i = 0; i < 3; i++) {
    const { message, timing } = await call.recvTimed();
    assert.equal(timing, undefined, `${message.text} has no timing`);
    texts.push(message.text);
  }
  assert.deepEqual(texts.toSorted(byText), ["datagram", "message stream", "stream"]);
  await call.close();
});

test("a call without the option reads no clock for its stream and datagrams", async (t) => {
  const { call, datagrams, stream, flow } = await openUnreliable();
  const now = t.mock.method(performance, "now");
  await stream.writeHeaders();
  await stream.write(encodeMessageFrame(marshalMessage(PlainSchema, { text: "stream" })));
  datagrams.push(encodeDatagram(flow, [plain("datagram")]));
  await turn();
  const texts = [];
  while (texts.length < 2) {
    texts.push(...(await call.recvAvailable()).map(({ text }) => text));
  }
  assert.deepEqual(texts.toSorted(byText), ["datagram", "stream"]);
  assert.equal(now.mock.callCount(), 0);
  await call.close();
});
