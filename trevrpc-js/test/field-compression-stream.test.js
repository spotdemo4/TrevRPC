// Field compression on calls: what a client offers, when it sends and decodes FIELD_MESSAGE and
// ZSTD_FIELD_MESSAGE frames, and what it holds of the channel's budget while it does.
import assert from "node:assert/strict";
import test from "node:test";

import { CompressedEcho } from "../build/interop/gen/compressed_pb.js";
import { EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { StreamCompressed } from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { FieldEncoder } from "../src/field-compression.js";
import {
  FrameType,
  encodeFrame,
  encodeOutgoingFrame,
  marshalMessage,
  unmarshalMessage,
} from "../src/framing.js";
import { Code } from "../src/status.js";
import { CallStreams, StreamBudget } from "../src/stream-compression.js";
import { StreamCompression } from "../src/wire.js";
import { createCompression } from "../src/zstd.js";
import {
  ServerStreams,
  compressible,
  concatBytes,
  fakeTransport,
  hex,
  isStatus,
} from "./support.js";

const plain = await createCompression();
const { Message, FieldMessage, ZstdFieldMessage, ZstdStreamMessage } = FrameType;
const FieldReservationStep = 32 * 1024;
const MaxFrame = 1 << 20;

/** CompressedEcho.Bidi with field compression, recording each call as `{ request, requestFrames, responseFrames, streams }`. */
function fieldEcho(calls, options = {}) {
  return async (stream) => {
    const request = await stream.readRequest();
    const streams = new ServerStreams(plain, request, {
      fields: true,
      ...(typeof options === "function" ? options(calls.length) : options),
    });
    const call = { request, requestFrames: [], responseFrames: [], streams };
    calls.push(call);
    if (streams.refuses) {
      await stream.refuse();
      return;
    }
    try {
      if (Object.keys(streams.answer).length > 0) {
        await stream.writeAnswer(streams.answer);
      }
      for (let index = 0, frame; (frame = await stream.readFrame()) !== null; index += 1) {
        call.requestFrames.push(frame.type);
        const { message } = unmarshalMessage(EchoRequestSchema, streams.receive(frame));
        const response = streams.encode(marshalMessage(EchoResponseSchema, { message, index }));
        call.responseFrames.push(response.type);
        await stream.write(encodeOutgoingFrame(response));
      }
      await stream.writeStatus();
      await stream.finish();
    } finally {
      streams.close();
    }
  };
}

/** A transport with compression settings if `compression` is given, and the channel budget `budget`. */
function transportOf(handler, { compression, budget } = {}) {
  const transport = fakeTransport(handler);
  if (compression !== undefined) {
    transport.compression = compression;
  }
  if (budget !== undefined) {
    transport.streamCompressionBudget = budget;
  }
  return transport;
}

/** Echoes count messages one at a time on CompressedEcho.Bidi, so the ANSWER is in before the second request. */
async function pingPong(client, count) {
  const call = await client.bidi();
  for (let i = 0; i < count; i += 1) {
    await call.send({ message: compressible(i) });
    const { message, index } = await call.recv();
    assert.deepEqual([message, index], [compressible(i), i]);
  }
  await call.closeSend();
  assert.equal(await call.recv(), undefined);
  assert.equal((await call.status).code, Code.Ok);
}

/** The memory a budget has left, in bytes. */
function available(budget) {
  let low = 0;
  let high = 2 ** 31;
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (budget.fits(middle)) {
      low = middle;
    } else {
      high = middle - 1;
    }
  }
  return low;
}

const isField = (type) => type === FieldMessage || type === ZstdFieldMessage;

// ---------------------------------------------------------------------------------------------
// Calls
// ---------------------------------------------------------------------------------------------

test("a channel without compression settings offers field compression, from the answer on", async () => {
  const calls = [];
  const transport = transportOf(fieldEcho(calls));
  await pingPong(createClient(CompressedEcho, transport), 6);
  await transport.settled();
  const [call] = calls;
  assert.equal(call.request.fieldCompression, true);
  assert.equal(call.request.streamCompression, StreamCompression.None);
  // The first request goes before the answer, and never optimistically; the responses are
  // field-compressed from the first.
  assert.deepEqual(call.requestFrames, [Message, ...Array(5).fill(FieldMessage)]);
  assert.deepEqual(call.responseFrames, Array(6).fill(FieldMessage));
  assert.equal(call.streams.fieldReceived, 5);
});

test("with compression settings, zstd goes on top of the field encoding from the third message", async () => {
  const calls = [];
  const transport = transportOf(fieldEcho(calls), { compression: plain });
  await pingPong(createClient(CompressedEcho, transport), 8);
  await transport.settled();
  const [call] = calls;
  assert.equal(call.request.fieldCompression, true);
  assert.equal(call.request.streamCompression, StreamCompression.Optimistic);
  // Optimistic zstd requests before the answer are unchanged: the third message starts the
  // context, and the field encoding starts after the answer, with the second message.
  assert.equal(call.requestFrames[0], Message);
  assert.equal(call.requestFrames[1], FieldMessage);
  assert.equal(call.requestFrames[2], ZstdFieldMessage);
  assert.ok(call.requestFrames.slice(1).every(isField), `${call.requestFrames}`);
  assert.deepEqual(call.responseFrames.slice(0, 3), [FieldMessage, FieldMessage, ZstdFieldMessage]);
  assert.ok(call.responseFrames.every(isField), `${call.responseFrames}`);
  assert.equal(call.streams.fieldReceived, 7);
});

test("a channel that turned field compression off offers none and compresses as before", async () => {
  for (const compression of [undefined, plain]) {
    const calls = [];
    const transport = transportOf(fieldEcho(calls), {
      compression,
      budget: new StreamBudget(undefined, false),
    });
    await pingPong(createClient(CompressedEcho, transport), 5);
    await transport.settled();
    const [call] = calls;
    assert.equal(call.request.fieldCompression, false);
    assert.equal(call.streams.fieldReceived, 0);
    assert.deepEqual(
      call.responseFrames,
      compression === undefined
        ? Array(5).fill(Message)
        : [Message, Message, ZstdStreamMessage, ZstdStreamMessage, ZstdStreamMessage],
    );
  }
});

test("the fieldCompression option must be a boolean", () => {
  assert.throws(() => new StreamBudget(1024, "yes"), TypeError);
  assert.throws(() => new StreamBudget(1024, 1), TypeError);
  assert.equal(new StreamBudget().fields, true);
  assert.equal(new StreamBudget(1024, false).fields, false);
});

test("a budget of zero turns field compression off with stream compression", async () => {
  const calls = [];
  const transport = transportOf(fieldEcho(calls), {
    compression: plain,
    budget: new StreamBudget(0),
  });
  await pingPong(createClient(CompressedEcho, transport), 4);
  await transport.settled();
  assert.equal(calls[0].request.fieldCompression, false);
  assert.equal(calls[0].request.streamCompression, StreamCompression.None);
  assert.deepEqual(calls[0].requestFrames, Array(4).fill(Message));
});

test("field compression needs the server's answer: a server without it gets plain frames", async () => {
  const calls = [];
  const transport = transportOf(fieldEcho(calls, { fields: false }));
  await pingPong(createClient(CompressedEcho, transport), 4);
  await transport.settled();
  assert.equal(calls[0].request.fieldCompression, true);
  assert.deepEqual(calls[0].requestFrames, Array(4).fill(Message));
  assert.deepEqual(calls[0].responseFrames, Array(4).fill(Message));
});

test("an ANSWER that accepts field compression the call did not offer changes nothing", async () => {
  const frames = [];
  const transport = transportOf(
    async (stream) => {
      await stream.readRequest();
      await stream.writeAnswer({ fieldCompression: true });
      for (let frame; (frame = await stream.readFrame()) !== null;) {
        frames.push(frame.type);
        await stream.writeMessage(EchoResponseSchema, { message: "ok", index: 0 });
      }
      await stream.writeStatus();
      await stream.finish();
    },
    { budget: new StreamBudget(undefined, false) },
  );
  const call = await createClient(CompressedEcho, transport).bidi();
  for (let i = 0; i < 3; i += 1) {
    await call.send({ message: compressible(i) });
    await call.recv();
  }
  await call.closeSend();
  await call.recv();
  await transport.settled();
  assert.deepEqual(frames, [Message, Message, Message]);
});

test("a call offers field compression where it can decode its responses, per method", async () => {
  const offered = [];
  const handler = async (stream) => {
    const request = await stream.readRequest();
    offered.push([request.fieldCompression, request.streamCompression]);
    // The client closes the call as soon as it is open, which resets the stream.
    await stream.writeStatus().catch(() => {});
    await stream.finish().catch(() => {});
  };
  for (const compression of [undefined, plain]) {
    offered.length = 0;
    const transport = transportOf(handler, { compression });
    const client = createClient(StreamCompressed, transport);
    for (const open of [
      () => client.bidi(),
      () => client.server({}),
      () => client.client(),
      // Only its responses are stream-compressed, so only those are field-compressed.
      () => client.redacted(),
      // Its responses are unreliable, so the client could not decode field-compressed ones.
      () => client.unreliableBidi(),
      () => client.droppableBidi(),
    ]) {
      const call = await open();
      await call.close?.();
    }
    await transport.settled();
    assert.deepEqual(
      offered.map(([fields]) => fields),
      [true, true, true, true, false, true],
      compression === undefined ? "without compression" : "with compression",
    );
    if (compression === undefined) {
      assert.ok(offered.every(([, zstd]) => zstd === StreamCompression.None));
    }
  }
});

test("a call refused for optimistic zstd is replayed offering field compression again, from a fresh state", async () => {
  const calls = [];
  const transport = transportOf(
    async (stream) => {
      const request = await stream.readRequest();
      const first = calls.length === 0;
      const streams = new ServerStreams(plain, request, { fields: true, answer: !first });
      const call = { request, frames: [], streams };
      calls.push(call);
      let index = 0;
      try {
        if (first) {
          // Refuse the optimistic call once its first request arrived.
          await stream.readFrame();
          await stream.refuse();
          return;
        }
        await stream.writeAnswer(streams.answer);
        for (let frame; (frame = await stream.readFrame()) !== null;) {
          call.frames.push(frame.type);
          const { message } = unmarshalMessage(EchoRequestSchema, streams.receive(frame));
          await stream.write(
            encodeOutgoingFrame(
              streams.encode(marshalMessage(EchoResponseSchema, { message, index })),
            ),
          );
          index += 1;
        }
        await stream.writeStatus();
        await stream.finish();
      } finally {
        streams.close();
      }
    },
    { compression: plain },
  );
  await pingPong(createClient(CompressedEcho, transport), 5);
  await transport.settled();
  assert.equal(calls.length, 2);
  assert.equal(calls[0].request.fieldCompression, true);
  assert.equal(calls[0].request.streamCompression, StreamCompression.Optimistic);
  assert.equal(calls[1].request.fieldCompression, true);
  assert.equal(calls[1].request.streamCompression, StreamCompression.Enabled);
  // The replay sends the first request as a plain message, and the rest field-compressed once
  // its answer is in; the server decodes all of it with the state of the new call.
  assert.equal(calls[1].frames[0], Message);
  assert.ok(calls[1].frames.slice(1).every(isField), `${calls[1].frames}`);
  assert.equal(calls[1].streams.fieldReceived, 4);
});

test("a field-compressed response the call did not enable fails with Internal", async () => {
  const body = marshalMessage(EchoResponseSchema, { message: "a" });
  const payload = new FieldEncoder().encode(body);
  // A call that offered field compression, without compression settings, has no zstd context for
  // a ZSTD_FIELD_MESSAGE, and a call that did not offer it takes neither.
  for (const [budget, rejected] of [
    [undefined, [ZstdFieldMessage]],
    [new StreamBudget(undefined, false), [FieldMessage, ZstdFieldMessage]],
  ]) {
    for (const type of [FieldMessage, ZstdFieldMessage]) {
      const transport = transportOf(
        async (stream) => {
          await stream.readRequest();
          await stream.write(encodeFrame(type, payload));
          await stream.writeStatus();
          await stream.finish();
        },
        { budget },
      );
      const call = await createClient(CompressedEcho, transport).bidi();
      if (rejected.includes(type)) {
        await assert.rejects(call.recv(), isStatus(Code.Internal), `${type}`);
      } else {
        assert.deepEqual(await call.recv(), unmarshalMessage(EchoResponseSchema, body));
      }
    }
  }
});

test("an invalid field-compressed response fails the call with Internal, and a message past the limit with ResourceExhausted", async () => {
  const transport = transportOf(async (stream) => {
    await stream.readRequest();
    await stream.write(encodeFrame(FieldMessage, Uint8Array.of(0xff)));
    await stream.writeStatus();
    await stream.finish();
  });
  const call = await createClient(CompressedEcho, transport).bidi();
  await assert.rejects(call.recv(), isStatus(Code.Internal));

  const big = marshalMessage(EchoResponseSchema, { message: "x".repeat(200) });
  const huge = new FieldEncoder().encode(big);
  const limited = transportOf(async (stream) => {
    await stream.readRequest();
    await stream.write(encodeFrame(FieldMessage, huge));
    await stream.writeStatus();
    await stream.finish();
  });
  const sized = await createClient(CompressedEcho, limited, { maxFrameSize: 100 }).bidi();
  await assert.rejects(sized.recv(), isStatus(Code.ResourceExhausted));
});

// ---------------------------------------------------------------------------------------------
// The call's streams
// ---------------------------------------------------------------------------------------------

/** A call's streams offering `directions` on a method whose responses stream or not. */
function streamsOf(
  directions,
  { budget = new StreamBudget(), streamsResponse, compression, maxFrameSize = MaxFrame } = {},
) {
  const request = {};
  const streams = new CallStreams(compression, budget, directions, {
    session: { requestDictionary: () => undefined },
    requestType: "",
    accept: new Map(),
    streamsResponse: streamsResponse ?? directions.responses,
    maxFrameSize,
  });
  const optimistic = streams.offer(request);
  return { streams, request, optimistic };
}

test("field compression is offered only where the client decodes the responses that stream", () => {
  const both = { requests: true, responses: true };
  const requests = { requests: true, responses: false };
  const responses = { requests: false, responses: true };
  for (const [name, directions, streamsResponse, expected] of [
    ["bidirectional", both, true, true],
    ["client-streaming", requests, false, true],
    ["server-streaming", responses, true, true],
    // The client sends field-compressed requests, but could not decode the responses it gets.
    ["bidirectional with responses left out", requests, true, false],
  ]) {
    const { request } = streamsOf(directions, { streamsResponse });
    assert.equal(request.fieldCompression === true, expected, name);
  }
  assert.equal(
    streamsOf(both, { budget: new StreamBudget(undefined, false) }).request.fieldCompression,
    undefined,
  );
});

test("a budget without room for the state offers no field compression, or nothing at all with zstd", () => {
  const both = { requests: true, responses: true };
  // 100 KiB holds a first step of memory for requests, but not a decoder's state.
  const small = () => new StreamBudget(100 * 1024);
  assert.equal(streamsOf(both, { budget: small() }).request.fieldCompression, undefined);
  assert.equal(
    streamsOf({ requests: true, responses: false }, { budget: small() }).request.fieldCompression,
    true,
  );
  // Without room for the first step of the request sender: the responses' state alone.
  const responsesOnly = streamsOf(
    { requests: true, responses: true },
    { budget: new StreamBudget(256 * 1024) },
  );
  assert.equal(responsesOnly.request.fieldCompression, true);
  // With zstd, a budget without room for the decoding context offers nothing at all.
  const none = streamsOf(both, { budget: new StreamBudget(1000), compression: plain });
  assert.deepEqual(none.request, {});
  assert.equal(none.optimistic, false);
});

test("a call's field state returns its memory to the budget when it ends", () => {
  const total = 1 << 20;
  const budget = new StreamBudget(total);
  const { streams } = streamsOf({ requests: true, responses: true }, { budget });
  assert.ok(available(budget) < total - FieldReservationStep);
  streams.close();
  assert.equal(available(budget), total);
  // Closing twice returns nothing twice.
  streams.close();
  assert.equal(available(budget), total);
});

/** Field-compresses `bodies` as a call's requests, the server's ANSWER being in, and returns the frames. */
function sendAll(streams, bodies) {
  streams.accept();
  streams.acceptFields();
  return bodies.map((body) => streams.encode(body, undefined));
}

const text = (value) => new TextEncoder().encode(value);

/** The varint of a small unsigned integer. */
function varint(value) {
  const out = [];
  for (let v = value; ; v >>>= 7) {
    out.push(v >= 0x80 ? (v & 0x7f) | 0x80 : v);
    if (v < 0x80) {
      return Uint8Array.from(out);
    }
  }
}

/** A length-delimited field of a message. */
function field(number, value) {
  return concatBytes([varint((number << 3) | 2), varint(value.length), value]);
}

test("requests go field-compressed only after the answer, with zstd from the third", () => {
  const { streams } = streamsOf({ requests: true, responses: false }, { compression: plain });
  const bodies = Array.from({ length: 6 }, (_, i) => field(1, text(`message ${i}`)));
  const before = streams.encode(bodies[0], undefined);
  assert.equal(before.type, Message);
  const frames = sendAll(streams, bodies.slice(1));
  assert.equal(frames[0].type, FieldMessage);
  assert.equal(frames[1].type, ZstdFieldMessage);
  assert.ok(frames.every(({ type }) => isField(type)));
  // The message size counts toward limits, not the payload's.
  assert.deepEqual(
    frames.map(({ size }) => size),
    bodies.slice(1).map((body) => body.byteLength),
  );
  streams.close();
});

test("messages the field encoder declines go in other frames and leave the state alone", () => {
  const { streams } = streamsOf({ requests: true, responses: false });
  const overlong = Uint8Array.of(0x08, 0x81, 0x00);
  const frames = sendAll(streams, [field(1, text("a")), overlong, field(1, text("b"))]);
  assert.deepEqual(
    frames.map(({ type }) => type),
    [FieldMessage, Message, FieldMessage],
  );
  const receiver = streamsOf({ requests: false, responses: true }).streams;
  assert.equal(
    hex(receiver.receiveFields(FieldMessage, frames[0].payload, MaxFrame)),
    hex(field(1, text("a"))),
  );
  assert.equal(
    hex(receiver.receiveFields(FieldMessage, frames[2].payload, MaxFrame)),
    hex(field(1, text("b"))),
  );
});

test("a payload past the receiver's frame size is not sent, and the direction stops field compression", () => {
  const { streams } = streamsOf({ requests: true, responses: false }, { maxFrameSize: 4 });
  const frames = sendAll(
    streams,
    [3, 4, 5].map((size) => field(1, text("x".repeat(size)))),
  );
  assert.deepEqual(
    frames.map(({ type }) => type),
    [Message, Message, Message],
  );
});

test("zstd is tried again every 32 messages once it stops saving bytes", () => {
  const { streams } = streamsOf({ requests: true, responses: false }, { compression: plain });
  // Random bytes zstd cannot shrink.
  let state = 0x9e3779b9;
  const random = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
  const bodies = Array.from({ length: 300 }, () =>
    field(
      1,
      Uint8Array.from({ length: 100 }, () => random() & 0xff),
    ),
  );
  const frames = sendAll(streams, bodies);
  const probes = frames.flatMap(({ type }, i) => (type === ZstdFieldMessage ? [i] : []));
  // It starts on with the third message, since the gate expects it to pay, and one message that
  // zstd makes larger turns it off: then every 33rd message tries it again.
  assert.deepEqual(probes.slice(0, 4), [2, 35, 68, 101]);
  assert.ok(
    probes.every((probe, i) => i === 0 || probe - probes[i - 1] === 33),
    `${probes}`,
  );
  // A receiver follows every frame, probes included.
  const receiver = streamsOf({ requests: false, responses: true }, { compression: plain }).streams;
  for (const [i, frame] of frames.entries()) {
    assert.equal(
      hex(receiver.receiveFields(frame.type, frame.payload, MaxFrame)),
      hex(bodies[i]),
      `message ${i}`,
    );
  }
  receiver.close();
  streams.close();
});

/** Sixteen string fields of random 60-byte values. */
function wideMessages(count) {
  let state = 0x2545f491;
  const random = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
  return Array.from({ length: count }, () =>
    concatBytes(
      Array.from({ length: 16 }, (_, i) =>
        field(
          i + 1,
          Uint8Array.from({ length: 60 }, () => random() & 0xff),
        ),
      ),
    ),
  );
}

test("a sender reserves what its state holds in steps, and stops when the budget cannot grow", () => {
  const bodies = wideMessages(200);
  for (const [name, total, stops] of [
    ["cannot grow", 40 * 1024, true],
    ["can grow", 1 << 20, false],
  ]) {
    const budget = new StreamBudget(total);
    const { streams } = streamsOf({ requests: true, responses: false }, { budget });
    assert.equal(total - available(budget), FieldReservationStep, `${name}: the first step`);
    streams.accept();
    streams.acceptFields();
    const types = [];
    let peak = 0;
    for (const body of bodies) {
      types.push(streams.encode(body, undefined).type);
      const used = total - available(budget);
      assert.equal(used % FieldReservationStep, 0, `${name}: whole steps`);
      peak = Math.max(peak, used);
    }
    assert.equal(types[0], FieldMessage);
    const stopped = types.indexOf(Message);
    if (stops) {
      assert.ok(stopped > 0, `${name}: the sender never stopped`);
      // The message that outgrew the budget still goes, and none after it.
      assert.ok(
        types.slice(stopped).every((type) => type === Message),
        `${name}`,
      );
      // Everything came back when it stopped.
      assert.equal(available(budget), total, `${name}: freed on stop`);
    } else {
      assert.equal(stopped, -1, `${name}: stopped`);
      assert.ok(peak > FieldReservationStep, `${name}: the reservation never grew`);
    }
    streams.close();
    assert.equal(available(budget), total, `${name}: freed on close`);
  }
});

test("a field-compressed call round trips random frames through both ends of a call", () => {
  const { streams: sender } = streamsOf(
    { requests: true, responses: false },
    { compression: plain },
  );
  const { streams: receiver } = streamsOf(
    { requests: false, responses: true },
    { compression: plain },
  );
  const bodies = wideMessages(100).map((body, i) => (i % 7 === 0 ? body.subarray(0, 61) : body));
  const frames = sendAll(sender, bodies);
  for (const [i, frame] of frames.entries()) {
    // The messages the field encoder declines go through the zstd context too, which a
    // ZSTD_STREAM_MESSAGE shares with the ZSTD_FIELD_MESSAGE frames.
    const decoded =
      frame.type === Message
        ? frame.payload
        : frame.type === ZstdStreamMessage
          ? receiver.receive(frame.payload, MaxFrame)
          : receiver.receiveFields(frame.type, frame.payload, MaxFrame);
    assert.equal(hex(decoded), hex(bodies[i]), `message ${i}`);
  }
  assert.ok(frames.some(({ type }) => type === ZstdStreamMessage));
  sender.close();
  receiver.close();
});

test("a receiver that did not offer field compression rejects its frames", () => {
  const payload = new FieldEncoder().encode(field(1, text("a")));
  const noFields = streamsOf(
    { requests: false, responses: true },
    { budget: new StreamBudget(undefined, false) },
  ).streams;
  assert.throws(
    () => noFields.receiveFields(FieldMessage, payload, MaxFrame),
    isStatus(Code.Internal),
  );
  // Without zstd, a ZSTD_FIELD_MESSAGE has no context to decompress with.
  const fieldsOnly = streamsOf({ requests: false, responses: true }).streams;
  assert.throws(
    () => fieldsOnly.receiveFields(ZstdFieldMessage, payload, MaxFrame),
    isStatus(Code.Internal),
  );
  assert.equal(
    hex(fieldsOnly.receiveFields(FieldMessage, payload, MaxFrame)),
    hex(field(1, text("a"))),
  );
  fieldsOnly.close();
  assert.throws(
    () => fieldsOnly.receiveFields(FieldMessage, payload, MaxFrame),
    isStatus(Code.Internal),
  );
});
