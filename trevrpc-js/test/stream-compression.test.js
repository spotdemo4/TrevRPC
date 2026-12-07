import assert from "node:assert/strict";
import test from "node:test";

import { CompressedEcho } from "../build/interop/gen/compressed_pb.js";
import { EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import {
  UnreliableCompressedEcho,
  UnreliableResponsesCompressedEcho,
} from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { parseStreamChunk } from "../src/compression.js";
import { ConnectionMetadataSource } from "../src/connection-metadata.js";
import {
  DefaultMaxFrameSize,
  FrameType,
  decodeWireMessage,
  encodeOutgoingFrame,
  encodeWireMessage,
  marshalMessage,
  unmarshalMessage,
} from "../src/framing.js";
import { Code, TrevRpcError } from "../src/status.js";
import {
  CallStreams,
  DefaultStreamCompressionMemory,
  MaxReplayBytes,
  StreamBudget,
} from "../src/stream-compression.js";
import { readVarint, varintLength, writeVarint } from "../src/varint.js";
import { StreamCompression } from "../src/wire.js";
import { createCompression } from "../src/zstd.js";
import {
  ServerStreams,
  deferred,
  fakeDatagrams,
  fakeTransport,
  hex,
  isPending,
  readGoldenVectors,
  turn,
} from "./support.js";
import { RpcAnswer, RpcPriority, RpcRequest, RpcStatus } from "./wire-server.js";

const vectors = await readGoldenVectors("zstd-golden-vectors.txt");
const fromHex = (value) => Uint8Array.from(Buffer.from(value, "hex"));
const withDictionary = await createCompression({
  dictionaries: [{ data: fromHex(vectors.get("dict.d1.dictionary")) }],
});
const dictionary = withDictionary.dictionary(1);
const plain = await createCompression();

const isStatus = (code) => (error) => error instanceof TrevRpcError && error.code === code;

/** The i-th message of the interop `compressed-stream` scenario. */
const compressible = (i) =>
  `{"service":"search","region":"us-east-1","status":404,"latency_ms":${100 + i}}`;

/** A client's response side that offered stream compression and accepts dict.d1. */
function responseReceiver() {
  const streams = new CallStreams(
    withDictionary,
    new StreamBudget(),
    { requests: false, responses: true },
    {
      session: { requestDictionary: () => undefined },
      requestType: "",
      accept: new Map([[dictionary.id, dictionary]]),
    },
  );
  streams.offer({});
  return streams;
}

/** The names of golden vector groups with this prefix, such as `stream.plain`. */
function groups(prefix) {
  return [
    ...new Set(
      [...vectors.keys()]
        .filter((key) => key.startsWith(prefix))
        .map((key) => key.split(".").slice(0, 2).join(".")),
    ),
  ];
}

/** The payloads and messages of a stream vector group, in order. */
function sequence(group) {
  const items = [];
  for (let i = 0; vectors.has(`${group}.${i}.payload`); i += 1) {
    items.push({
      payload: fromHex(vectors.get(`${group}.${i}.payload`)),
      message: vectors.get(`${group}.${i}.message`),
    });
  }
  return items;
}

test("the stream golden vectors decode in order, and invalid chunks are rejected", () => {
  assert.ok(groups("stream.").length >= 4);
  for (const group of groups("stream.")) {
    const receiver = responseReceiver();
    for (const [index, { payload, message }] of sequence(group).entries()) {
      assert.equal(hex(receiver.receive(payload, 4096)), message, `${group}.${index}`);
    }
  }
  assert.ok(groups("stream_bad.").length >= 9);
  for (const group of groups("stream_bad.")) {
    assert.throws(
      () => responseReceiver().receive(fromHex(vectors.get(`${group}.payload`)), 4096),
      isStatus(Code.Internal),
      group,
    );
  }
  assert.throws(
    () =>
      responseReceiver().receive(
        fromHex(vectors.get("stream_too_large.zeros.payload")),
        DefaultMaxFrameSize,
      ),
    isStatus(Code.ResourceExhausted),
  );
});

/**
 * What an encoder's parameters fix in a stream payload, whichever libzstd version writes its
 * blocks: the message size, whether the chunk is empty, the frame header when the chunk starts a
 * frame, and what the chunk reveals about its frame.
 */
function streamShape(payload, atFrameStart) {
  const { value: size, next } = readVarint(payload, 0);
  const chunk = payload.subarray(next);
  const info = parseStreamChunk(chunk, atFrameStart, 16);
  const header = info.startsFrame ? hex(chunk.subarray(0, 2 + [0, 1, 2, 4][chunk[0] & 0x03])) : "";
  return { size, empty: chunk.byteLength === 0, header, ...info };
}

test("the stream encoder writes the golden frame headers and chunks", () => {
  for (const [group, start] of [
    ["stream.plain", undefined],
    ["stream.seeded", dictionary],
    ["stream.empty", undefined],
  ]) {
    const encoder = withDictionary.streamEncoder(start, 16);
    const receiver = responseReceiver();
    let atFrameStart = true;
    for (const [index, { payload, message }] of sequence(group).entries()) {
      const body = fromHex(message);
      const chunk = encoder.encode(body);
      const written = new Uint8Array(varintLength(body.byteLength) + chunk.byteLength);
      written.set(chunk, writeVarint(written, 0, body.byteLength));
      // Other libzstd versions may write other blocks than the vectors' libzstd did.
      const expected = streamShape(payload, atFrameStart);
      assert.deepEqual(streamShape(written, atFrameStart), expected, `${group}.${index}`);
      assert.equal(hex(receiver.receive(written, 4096)), message, `${group}.${index}`);
      if (expected.size !== 0) {
        atFrameStart = expected.endsFrame;
      }
    }
    encoder.close();
  }
});

test("the stream encoder ends a frame every 60 KiB, starting the next from its dictionary", () => {
  const limit = 60 << 10;
  for (const start of [undefined, dictionary]) {
    const encoder = withDictionary.streamEncoder(start, 16);
    const decoder = withDictionary.streamDecoder(16);
    let atFrameStart = true;
    let frames = 0;
    let inFrame = 0;
    for (let i = 0; i < 200; i++) {
      const body = new TextEncoder().encode(
        `record ${i} with some text;`.repeat(50).slice(0, 1000),
      );
      const chunk = encoder.encode(body);
      const info = parseStreamChunk(chunk, atFrameStart, 16);
      if (info.startsFrame) {
        frames++;
        assert.equal(info.dictionaryId, start === undefined ? 0 : 1, `frame ${frames}`);
      }
      inFrame += body.byteLength;
      assert.equal(info.endsFrame, inFrame >= limit, `message ${i}`);
      if (info.endsFrame) {
        inFrame = 0;
      }
      atFrameStart = info.endsFrame;
      const frameDictionary = info.dictionaryId === 0 ? undefined : dictionary;
      assert.deepEqual(
        decoder.decode(chunk, body.byteLength, frameDictionary),
        body,
        `message ${i}`,
      );
    }
    assert.equal(frames, Math.floor((200 * 1000) / limit) + 1);
    encoder.close();
    decoder.close();
  }
});

test("the stream negotiation fields match the golden vectors", () => {
  assert.equal(
    hex(
      encodeWireMessage(RpcRequest, {
        method: "/svc/m",
        streamCompression: StreamCompression.Enabled,
      }),
    ),
    vectors.get("request.stream_compression.payload"),
  );
  const answer = decodeWireMessage(
    RpcAnswer,
    fromHex(vectors.get("answer.stream_compression.payload")),
  );
  assert.equal(answer.streamCompression, true);
  assert.equal(
    hex(
      encodeWireMessage(RpcRequest, {
        method: "/svc/m",
        streamCompression: StreamCompression.Optimistic,
      }),
    ),
    vectors.get("request.optimistic_stream_compression.payload"),
  );
  const refusal = { code: Code.ResourceExhausted, refusedStreamCompression: true };
  assert.equal(
    hex(encodeWireMessage(RpcStatus, refusal)),
    vectors.get("status.refused_stream_compression.payload"),
  );
  assert.equal(
    decodeWireMessage(RpcStatus, fromHex(vectors.get("status.refused_stream_compression.payload")))
      .refusedStreamCompression,
    true,
  );
});

/**
 * CompressedEcho.Bidi with stream compression, recording each call as
 * `{ request, requestFrames, responseFrames, refused }`. `options` go to ServerStreams; a function
 * gets the index of the call and returns them.
 */
function streamEcho(calls, options) {
  return async (stream) => {
    const request = await stream.readRequest();
    const streams = new ServerStreams(
      plain,
      request,
      typeof options === "function" ? options(calls.length) : options,
    );
    const call = { request, requestFrames: [], responseFrames: [], refused: streams.refuses };
    calls.push(call);
    if (streams.refuses) {
      await stream.refuse();
      return;
    }
    try {
      if (streams.answer.streamCompression) {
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

function compressedTransport(handler, budget) {
  const transport = fakeTransport(handler);
  transport.compression = plain;
  if (budget !== undefined) {
    transport.streamCompressionBudget = budget;
  }
  return transport;
}

/** Echoes count messages one at a time on CompressedEcho.Bidi. */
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

const { Message, ZstdStreamMessage } = FrameType;

test("a call offers stream compression optimistically and compresses from the third message", async () => {
  const calls = [];
  const transport = compressedTransport(streamEcho(calls));
  await pingPong(createClient(CompressedEcho, transport), 5);
  await transport.settled();
  assert.equal(calls[0].request.streamCompression, StreamCompression.Optimistic);
  const compressed = [Message, Message, ZstdStreamMessage, ZstdStreamMessage, ZstdStreamMessage];
  assert.deepEqual(calls[0].requestFrames, compressed);
  assert.deepEqual(calls[0].responseFrames, compressed);
});

test("a refused call is replayed without stream compression, and requests stay per message without an answer", async () => {
  const calls = [];
  const transport = compressedTransport(streamEcho(calls, { answer: false }));
  const client = createClient(CompressedEcho, transport);
  await pingPong(client, 4);
  // The session stopped being optimistic: the next call offers, and waits for an answer.
  await pingPong(client, 4);
  await transport.settled();
  assert.deepEqual(
    calls.map((call) => [
      call.refused,
      call.request.streamCompression === StreamCompression.Optimistic,
    ]),
    [
      [true, true],
      [false, false],
      [false, false],
    ],
  );
  assert.deepEqual(calls[1].requestFrames, [Message, Message, Message, Message]);
  assert.deepEqual(calls[1].responseFrames, [
    Message,
    Message,
    ZstdStreamMessage,
    ZstdStreamMessage,
  ]);
});

test("a budget too small for the decoding context makes the call offer nothing", async () => {
  const calls = [];
  const transport = compressedTransport(streamEcho(calls), new StreamBudget(1000));
  await pingPong(createClient(CompressedEcho, transport), 4);
  await transport.settled();
  assert.equal(calls[0].request.streamCompression, StreamCompression.None);
  assert.deepEqual(calls[0].responseFrames, [Message, Message, Message, Message]);
});

test("requests stay per message when the compressing context does not fit the budget", async () => {
  const calls = [];
  const budget = new StreamBudget(plain.streamDecoderCost(16));
  const transport = compressedTransport(streamEcho(calls), budget);
  await pingPong(createClient(CompressedEcho, transport), 4);
  await transport.settled();
  assert.deepEqual(calls[0].requestFrames, [Message, Message, Message, Message]);
  assert.deepEqual(calls[0].responseFrames, [
    Message,
    Message,
    ZstdStreamMessage,
    ZstdStreamMessage,
  ]);
});

test("a call's contexts return their memory to the budget when it ends", async () => {
  const total = plain.streamDecoderCost(16) + plain.streamEncoderCost(16);
  const budget = new StreamBudget(total);
  const transport = compressedTransport(streamEcho([]), budget);
  const client = createClient(CompressedEcho, transport);
  await pingPong(client, 4);
  // A cancelled call returns its memory too.
  const call = await client.bidi();
  await call.close();
  await transport.settled().catch(() => {});
  const release = budget.reserve(total);
  assert.equal(typeof release, "function");
  release();
});

test("a stream-compressed response the call did not enable fails with Internal", async () => {
  const encoder = plain.streamEncoder(undefined, 16);
  const body = marshalMessage(EchoResponseSchema, { message: "a" });
  const chunk = encoder.encode(body);
  const payload = new Uint8Array(1 + chunk.byteLength);
  payload.set(chunk, writeVarint(payload, 0, body.byteLength));
  // No compression on the transport, so the call offers nothing.
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await stream.write(encodeOutgoingFrame({ type: ZstdStreamMessage, payload, size: 2 }));
    await stream.writeStatus();
    await stream.finish();
  });
  const call = await createClient(CompressedEcho, transport).bidi();
  await assert.rejects(call.recv(), isStatus(Code.Internal));
});

test("directions marked unreliable are not stream-compressed", async () => {
  const calls = [];
  const transport = compressedTransport(streamEcho(calls));
  await pingPong(createClient(UnreliableCompressedEcho, transport), 3);
  await transport.settled();
  assert.equal(calls[0].request.streamCompression, StreamCompression.None);
});

/**
 * CompressedEcho.ClientStream, recording each stream as `{ request, frames, refused }`.
 * `behavior(i)` says how to serve the i-th stream: "answer" to accept it and answer its offer,
 * "quiet" to serve it without answering, as a server out of budget, and "now" or "after" to refuse
 * an optimistic call right after its REQUEST or once its request stream ended, as a slow server
 * might; an unanswered call that is not optimistic is served "quiet". `answer`, if given, holds
 * back the ANSWER until it settles.
 */
function uploadEcho(calls, { behavior = () => "answer", answer } = {}) {
  return async (stream) => {
    const request = await stream.readRequest();
    const call = { request, frames: [], refused: false };
    let mode = behavior(calls.push(call) - 1);
    if (request.streamCompression !== StreamCompression.Optimistic && mode !== "answer") {
      mode = "quiet";
    }
    if (mode === "now") {
      call.refused = true;
      await stream.refuse();
      return;
    }
    const streams = new ServerStreams(plain, request, { answer: mode === "answer" });
    try {
      if (mode !== "after") {
        await answer;
        if (streams.answer.streamCompression) {
          await stream.writeAnswer(streams.answer);
        }
      }
      const messages = [];
      for (let frame; (frame = await stream.readFrame()) !== null;) {
        call.frames.push(frame.type);
        if (mode !== "after") {
          messages.push(unmarshalMessage(EchoRequestSchema, streams.receive(frame)).message);
        }
      }
      if (mode === "after") {
        call.refused = true;
        await stream.refuse();
        return;
      }
      const response = marshalMessage(EchoResponseSchema, {
        message: messages.join(""),
        index: messages.length,
      });
      await stream.write(encodeOutgoingFrame(streams.encode(response)));
      await stream.writeStatus();
      await stream.finish();
    } finally {
      streams.close();
    }
  };
}

const uploadMessages = (count) => Array.from({ length: count }, (_, i) => compressible(i));

/** Uploads `count` messages on CompressedEcho.ClientStream without waiting, then checks the echo. */
async function upload(client, count, options) {
  const call = await client.clientStream(options);
  for (const message of uploadMessages(count)) {
    await call.send({ message });
  }
  const { message, index } = await call.closeAndRecv();
  assert.deepEqual([message, index], [uploadMessages(count).join(""), count]);
}

test("an optimistic upload compresses from the third request before the server answers", async () => {
  const calls = [];
  const gate = deferred();
  const transport = compressedTransport(uploadEcho(calls, { answer: gate.promise }));
  const client = createClient(CompressedEcho, transport);
  const call = await client.clientStream();
  for (const message of uploadMessages(5)) {
    await call.send({ message });
  }
  // Every request went out before the ANSWER.
  const echo = call.closeAndRecv();
  await turn();
  gate.resolve();
  const { message, index } = await echo;
  assert.deepEqual([message, index], [uploadMessages(5).join(""), 5]);
  await transport.settled();
  assert.deepEqual(calls[0].frames, [
    Message,
    Message,
    ZstdStreamMessage,
    ZstdStreamMessage,
    ZstdStreamMessage,
  ]);
});

test("a refused upload is replayed, whether the refusal comes before or after closeSend", async () => {
  for (const when of ["now", "after"]) {
    const calls = [];
    const budget = new StreamBudget();
    const transport = compressedTransport(
      uploadEcho(calls, { behavior: (i) => (i === 0 ? when : "quiet") }),
      budget,
    );
    await upload(createClient(CompressedEcho, transport), 6);
    await transport.settled();
    assert.equal(transport.opened, 2, when);
    assert.deepEqual(
      calls.map((call) => [
        call.refused,
        call.request.streamCompression === StreamCompression.Optimistic,
      ]),
      [
        [true, true],
        [false, false],
      ],
      when,
    );
    // Every request reached the replay exactly once, per message since nothing was answered.
    assert.deepEqual(calls[1].frames, Array(6).fill(Message), when);
    const release = budget.reserve(DefaultStreamCompressionMemory);
    assert.equal(typeof release, "function", `${when}: the call returned its memory`);
    release();
  }
});

test("a replayed call keeps its metadata and the time left before its deadline", async () => {
  const calls = [];
  const transport = compressedTransport(
    uploadEcho(calls, { behavior: (i) => (i === 0 ? "after" : "answer") }),
  );
  const client = createClient(CompressedEcho, transport);
  const call = await client.clientStream({ timeoutMs: 5_000, metadata: { tag: "kept" } });
  await call.send({ message: compressible(0) });
  await new Promise((resolve) => setTimeout(resolve, 20));
  const { message } = await call.closeAndRecv();
  assert.equal(message, compressible(0));
  await transport.settled();
  const [first, replay] = calls.map((recorded) => recorded.request);
  assert.equal(new TextDecoder().decode(replay.metadata.tag), "kept");
  assert.equal(replay.method, first.method);
  assert.ok(BigInt(replay.timeoutNanos) > 0n);
  assert.ok(BigInt(replay.timeoutNanos) < BigInt(first.timeoutNanos));
});

test("a replayed call keeps its priority, in its REQUEST and its first stream's sendOrder", async () => {
  const calls = [];
  const transport = compressedTransport(
    uploadEcho(calls, { behavior: (i) => (i === 0 ? "after" : "answer") }),
  );
  const client = createClient(CompressedEcho, transport);
  const call = await client.clientStream({ priority: { urgency: 1 } });
  await call.send({ message: compressible(0) });
  const { message } = await call.closeAndRecv();
  assert.equal(message, compressible(0));
  await transport.settled();
  assert.equal(calls.length, 2);
  for (const { request } of calls) {
    assert.deepEqual(request.priority, { urgency: 1, incremental: false });
  }
  // Urgency 1 is two bands above urgency 3. The replay keeps the first stream's send order, so a
  // call that started after this one still ranks below it.
  const band = 2 ** 24;
  assert.deepEqual(transport.streamOptions, [
    { sendOrder: 2 * band + band - 1 },
    { sendOrder: 2 * band + band - 1 },
  ]);
});

test("a replayed call carries its latest priority change in its REQUEST instead of an update", async () => {
  const calls = [];
  const transport = compressedTransport(
    uploadEcho(calls, { behavior: (i) => (i === 0 ? "after" : "answer") }),
  );
  const client = createClient(CompressedEcho, transport);
  const call = await client.clientStream({ priority: { urgency: 1 } });
  await call.send({ message: compressible(0) });
  call.setPriority({ urgency: 5, incremental: true });
  const { message } = await call.closeAndRecv();
  assert.equal(message, compressible(0));
  await transport.settled();
  const [first, replay] = calls;
  assert.deepEqual(first.request.priority, { urgency: 1, incremental: false });
  assert.deepEqual(first.frames, [FrameType.Message, FrameType.PriorityUpdate]);
  assert.deepEqual(replay.request.priority, { urgency: 5, incremental: true });
  assert.deepEqual(replay.frames, [FrameType.Message]);
  // The replay's stream opens with the new priority's send order.
  assert.deepEqual(transport.streamOptions[1], { sendOrder: -2 * 2 ** 24 });
});

test("a priority change made while a refused call's replay opens its stream reaches the replay", async () => {
  // The priority the server holds from each stream: its REQUEST's, then each update's after it.
  const held = [];
  const transport = compressedTransport(async (stream) => {
    const request = await stream.readRequest();
    if (request.streamCompression === StreamCompression.Optimistic) {
      held.push(request.priority);
      await stream.refuse();
      return;
    }
    const index = held.push(request.priority) - 1;
    for (let frame; (frame = await stream.readFrame()) !== null;) {
      if (frame.type === FrameType.PriorityUpdate) {
        held[index] = RpcPriority.decode(frame.payload);
      }
    }
    await stream.writeStatus();
    await stream.finish();
  });
  // The replay's stream opens once the test says so.
  const opening = deferred();
  const open = deferred();
  const create = transport.createBidirectionalStream.bind(transport);
  transport.createBidirectionalStream = async (options) => {
    if (transport.opened === 1) {
      opening.resolve();
      await open.promise;
    }
    return create(options);
  };
  const call = await createClient(CompressedEcho, transport).bidi({ priority: { urgency: 1 } });
  // Reading the headers reads the refusal, which starts the replay.
  const headers = call.headers;
  await opening.promise;
  call.setPriority({ urgency: 5, incremental: true });
  open.resolve();
  await call.send({ message: compressible(0) });
  await call.closeSend();
  assert.deepEqual(await headers, {});
  for await (const response of call) {
    assert.fail(`unexpected response ${response.message}`);
  }
  await transport.settled();
  assert.deepEqual(held, [
    { urgency: 1, incremental: false },
    { urgency: 5, incremental: true },
  ]);
});

test("a replayed call keeps the connection metadata it started with", async () => {
  const calls = [];
  const transport = compressedTransport(
    uploadEcho(calls, { behavior: (i) => (i === 0 ? "after" : "answer") }),
  );
  transport.connectionMetadata = new ConnectionMetadataSource({ "x-set": "first" });
  const call = await createClient(CompressedEcho, transport).clientStream();
  await call.send({ message: compressible(0) });
  transport.connectionMetadata.set({ "x-set": "second" });
  assert.equal((await call.closeAndRecv()).message, compressible(0));
  await transport.settled();
  assert.deepEqual(
    calls.map(({ refused, request: { connectionMetadata } }) => [
      refused,
      connectionMetadata.id,
      new TextDecoder().decode(connectionMetadata.metadata["x-set"]),
    ]),
    [
      [true, 1, "first"],
      [false, 1, "first"],
    ],
  );
});

test("a bidirectional call refused at dispatch is replayed and echoes each request once", async () => {
  const calls = [];
  const transport = compressedTransport(
    streamEcho(calls, (index) => (index === 0 ? { answer: false } : {})),
  );
  await pingPong(createClient(CompressedEcho, transport), 5);
  await transport.settled();
  assert.equal(calls.length, 2);
  assert.equal(calls[0].refused, true);
  assert.equal(calls[1].requestFrames.length, 5);
});

test("cancelling a call during its replay ends it and returns its memory", async () => {
  const budget = new StreamBudget();
  const stalled = deferred();
  let streams = 0;
  const transport = compressedTransport(async (stream) => {
    const request = await stream.readRequest();
    streams += 1;
    if (request.streamCompression === StreamCompression.Optimistic) {
      await stream.refuse();
      return;
    }
    stalled.resolve();
    // The replay is never answered.
    await stream.readFrame().catch(() => {});
  }, budget);
  const call = await createClient(CompressedEcho, transport).clientStream();
  await call.send({ message: compressible(0) });
  const echo = call.closeAndRecv();
  await stalled.promise;
  await call.close();
  await assert.rejects(echo, isStatus(Code.Cancelled));
  await transport.settled().catch(() => {});
  assert.equal(streams, 2);
  const release = budget.reserve(DefaultStreamCompressionMemory);
  assert.equal(typeof release, "function");
  release();
});

test("requests that do not fit the copy budget or cap wait for the server's decision", async () => {
  const message = compressible(0);
  const messageSize = marshalMessage(EchoRequestSchema, { message }).byteLength;
  const encoderCost = plain.streamEncoderCost(16);
  for (const [budget, sizes] of [
    // Room for the compressing context, so the call is optimistic, but once it opened, for one
    // copy only: a client-streaming call reserves no decoding context.
    [new StreamBudget(encoderCost), [message, message]],
    // A message above the 1 MiB cap.
    [new StreamBudget(), ["x".repeat(MaxReplayBytes + 1)]],
  ]) {
    const gate = deferred();
    const calls = [];
    const transport = compressedTransport(uploadEcho(calls, { answer: gate.promise }), budget);
    const call = await createClient(CompressedEcho, transport).clientStream();
    const taken = sizes.length > 1 ? budget.reserve(encoderCost - messageSize) : undefined;
    const sends = [];
    for (const text of sizes) {
      sends.push(call.send({ message: text }));
    }
    assert.equal(await isPending(sends.at(-1)), true);
    gate.resolve();
    await Promise.all(sends);
    const { index } = await call.closeAndRecv();
    assert.equal(index, sizes.length);
    await transport.settled();
    assert.equal(calls[0].request.streamCompression, StreamCompression.Optimistic);
    taken?.();
  }
});

test("after a refusal the session waits for an answer, then is optimistic again", async () => {
  const calls = [];
  // Refuse the first call and leave its replay unanswered; later calls are answered.
  const transport = compressedTransport(
    uploadEcho(calls, { behavior: (i) => ["now", "quiet"][i] ?? "answer" }),
  );
  const client = createClient(CompressedEcho, transport);
  await upload(client, 3);
  await upload(client, 3);
  await upload(client, 3);
  await transport.settled();
  assert.deepEqual(
    calls.map((call) => call.request.streamCompression === StreamCompression.Optimistic),
    [true, false, false, true],
  );
});

test("an optimistic call must be answered by an ANSWER accepting it, or by a STATUS", async () => {
  for (const answer of [undefined, {}]) {
    const transport = compressedTransport(async (stream) => {
      const request = await stream.readRequest();
      assert.equal(request.streamCompression, StreamCompression.Optimistic);
      if (answer !== undefined) {
        await stream.writeAnswer(answer);
      }
      await stream.writeHeaders();
      await stream.writeMessage(EchoResponseSchema, { message: "", index: 0 });
      await stream.writeStatus();
      await stream.finish();
    });
    const call = await createClient(CompressedEcho, transport).clientStream();
    await assert.rejects(call.closeAndRecv(), isStatus(Code.Internal));
  }
});

test("a refusal flag on a call that was not optimistic is a plain status", async () => {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await stream.refuse();
  });
  const call = await createClient(CompressedEcho, transport).clientStream();
  await assert.rejects(call.closeAndRecv(), isStatus(Code.ResourceExhausted));
  assert.equal(transport.opened, 1);
});

test("a channel whose budget has no room for a compressing context is not optimistic", async () => {
  const calls = [];
  const transport = compressedTransport(uploadEcho(calls), new StreamBudget(0));
  await upload(createClient(CompressedEcho, transport), 3);
  await transport.settled();
  assert.equal(calls[0].request.streamCompression === StreamCompression.Optimistic, false);
  assert.deepEqual(calls[0].frames, [Message, Message, Message]);
});

test("a call with a datagram flow is not optimistic and keeps no copies", async () => {
  for (const withDatagrams of [true, false]) {
    const calls = [];
    // A budget without room for copies: a call that kept them would wait for every ANSWER.
    const budget = new StreamBudget(plain.streamEncoderCost(16));
    const transport = compressedTransport(streamEcho(calls, { compressResponses: false }), budget);
    if (withDatagrams) {
      transport.datagrams = fakeDatagrams();
    }
    await pingPong(createClient(UnreliableResponsesCompressedEcho, transport), 3);
    await transport.settled();
    const { datagramFlow, streamCompression } = calls[0].request;
    assert.equal(Number(datagramFlow) !== 0, withDatagrams);
    assert.equal(streamCompression === StreamCompression.Optimistic, !withDatagrams);
  }
});
