// Message streams, end to end through calls against an in-memory WebTransport session: the
// request messages a client sends on streams of their own, and the response messages it receives
// on the streams the server opens. The byte format is tested in message-stream.test.js.
import assert from "node:assert/strict";
import test from "node:test";

import { Droppable, PlainSchema, Unreliable } from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { encodeMessage } from "../src/compression.js";
import { DatagramCountWaitMs, encodeDatagram } from "../src/datagram.js";
import {
  FrameType,
  encodeDatagramCountFrame,
  encodeFrame,
  encodeStreamCountFrame,
  marshalMessage,
  unmarshalMessage,
} from "../src/framing.js";
import { MessageStreamLimit } from "../src/message-stream-intake.js";
import { MessageStreamStopCode, encodeOutgoingMessageStream } from "../src/message-stream.js";
import { Code } from "../src/status.js";
import {
  concatBytes,
  deferred,
  fakeDatagrams,
  fakeTransport,
  fakeUnidirectionalStreams,
  isPending,
  readMessageStream,
  readRequestFrames,
  readerOf,
  serving,
  turn,
} from "./support.js";
import { encodeStatusFrame } from "./wire-server.js";

const flowOf = (request) => Number(request.datagramFlow);

/** An outgoing message of Plain with the text `text`. */
const plain = (text) => encodeMessage(marshalMessage(PlainSchema, { text }));

/** The message stream a server opens for a response with the text `text`, on `flow`. */
const responseStream = (flow, text) => encodeOutgoingMessageStream(flow, plain(text));

/** The flow and text of a message stream the client opened, once it was ended. */
async function sentBy(record) {
  assert.equal(record.closed, true, "the stream was ended");
  const result = await readMessageStream(readerOf([record.bytes]));
  assert.equal(result.kind, "message");
  return { flow: result.flow, text: unmarshalMessage(PlainSchema, result.frame.payload).text };
}

const texts = async (records) => (await Promise.all(records.map(sentBy))).map(({ text }) => text);

/** A session with message streams, and datagrams if `datagrams` is given; streams run `handler`. */
function sessionWith({ uni = fakeUnidirectionalStreams(), datagrams } = {}, handler) {
  const transport = fakeTransport(handler);
  if (datagrams !== undefined) {
    transport.datagrams = datagrams;
  }
  transport.incomingUnidirectionalStreams = uni.incomingUnidirectionalStreams;
  transport.createUnidirectionalStream = (options) => uni.createUnidirectionalStream(options);
  return transport;
}

/**
 * Serves a call like a server that implements message streams: it answers at dispatch, once
 * `answer` (a promise, if given) settles, and sends HEADERS.
 */
function answering(serve, { answer = Promise.resolve(), accept = true } = {}) {
  return async (stream, request) => {
    await answer;
    await stream.writeAnswer(accept ? { messageStreams: true } : {});
    await stream.writeHeaders();
    await serve?.(stream, request);
  };
}

const frameTypes = (frames) => frames.map(([type]) => type);
const countOf = ([, payload]) => payload[0];

/** Ends the response with STATUS, preceded by the counts: `counts` is `{ datagrams, streams }`. */
async function finishWith(stream, { datagrams, streams } = {}) {
  const parts = [];
  if (datagrams !== undefined) {
    parts.push(encodeDatagramCountFrame(datagrams));
  }
  if (streams !== undefined) {
    parts.push(encodeStreamCountFrame(streams));
  }
  parts.push(encodeStatusFrame({ code: Code.Ok }));
  await stream.write(concatBytes(parts));
  await stream.finish();
}

const byCode = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

const isCode = (code) => (error) => error.code === code;

/** Whether a reset or stop used the code that message streams use, 1. */
const hasStopCode = (reason) => reason?.streamErrorCode === MessageStreamStopCode;

// Negotiation: the flow and message_streams of the REQUEST.

test("calls to droppable and unreliable methods get a flow and ask for message streams", async () => {
  const requests = [];
  const withBoth = sessionWith({ datagrams: fakeDatagrams() }, serving(requests));
  const droppable = createClient(Droppable, withBoth);
  const unreliable = createClient(Unreliable, withBoth);
  const calls = [
    await droppable.server({}),
    await droppable.client(),
    await droppable.bidi(),
    await droppable.mixed(),
    await unreliable.bidi(),
  ];
  await turn();
  assert.deepEqual(requests.map(flowOf), [1, 2, 3, 4, 5]);
  assert.ok(requests.every((request) => request.messageStreams));

  // A session with message streams and no datagrams carries them too, and has its own allocator.
  const noDatagrams = sessionWith({}, serving(requests));
  calls.push(await createClient(Droppable, noDatagrams).bidi());
  await turn();
  assert.equal(flowOf(requests[5]), 1);
  assert.equal(requests[5].messageStreams, true);
  await Promise.all(calls.map((call) => call.close()));
});

test("reliable methods and sessions without message streams ask for none", async () => {
  const requests = [];
  const transport = sessionWith({ datagrams: fakeDatagrams() }, serving(requests));
  const droppable = createClient(Droppable, transport);
  await (await droppable.reliable()).close();
  await turn();
  assert.deepEqual(requests.map(flowOf), [0]);
  assert.ok(requests.every((request) => !request.messageStreams));

  // Datagrams alone carry only an unreliable direction; a droppable one has no flow.
  const datagramsOnly = fakeTransport(serving(requests));
  datagramsOnly.datagrams = fakeDatagrams();
  await (await createClient(Droppable, datagramsOnly).bidi()).close();
  await (await createClient(Unreliable, datagramsOnly).bidi()).close();
  await turn();
  assert.deepEqual(requests.slice(1).map(flowOf), [0, 1]);
  assert.ok(requests.slice(1).every((request) => !request.messageStreams));

  // Unidirectional streams that cannot be read are as good as none.
  const unreadable = sessionWith({}, serving(requests));
  unreadable.incomingUnidirectionalStreams = undefined;
  await (await createClient(Droppable, unreadable).bidi()).close();
  await turn();
  assert.equal(flowOf(requests[3]), 0);
});

// Sending: request message streams.

/**
 * A bidirectional Droppable call whose server answers when `answer` settles, and that collects the
 * frames of the request stream once the call ends.
 */
async function bidiCall({ answer, accept, datagrams, uni, ...options } = {}) {
  const frames = deferred();
  const requests = [];
  uni ??= fakeUnidirectionalStreams();
  const transport = sessionWith(
    { uni, datagrams },
    serving(
      requests,
      answering(
        async (stream) => {
          frames.resolve(await readRequestFrames(stream));
          await finishWith(stream);
        },
        { answer, accept },
      ),
    ),
  );
  const call = await createClient(options.service ?? Droppable, transport).bidi(options.call);
  return { call, uni, requests, frames: frames.promise, transport };
}

test("request messages go on the call's stream until the ANSWER accepts message streams, then on streams of their own", async () => {
  const answer = deferred();
  const { call, uni, requests, frames } = await bidiCall({ answer: answer.promise });
  await call.send({ text: "before" });
  answer.resolve();
  await call.headers;
  await call.send({ text: "one" });
  await call.send({ text: "two" });
  await call.closeSend();

  const received = await frames;
  // The message on the call's stream, then STREAM_COUNT, which ends the stream with FIN.
  assert.deepEqual(frameTypes(received), [FrameType.Message, FrameType.StreamCount]);
  assert.equal(unmarshalMessage(PlainSchema, received[0][1]).text, "before");
  assert.equal(countOf(received[1]), 2);

  // Each message travelled alone, on the call's flow, written and ended.
  assert.equal(uni.opened.length, 2);
  assert.deepEqual(await texts(uni.opened), ["one", "two"]);
  for (const record of uni.opened) {
    assert.equal((await sentBy(record)).flow, flowOf(requests[0]));
  }
  assert.equal(requests[0].messageStreams, true);
  await call.status;
});

test("a server that does not accept message streams gets every message on the call's stream", async () => {
  const { call, uni, frames } = await bidiCall({ accept: false });
  await call.headers;
  await call.send({ text: "one" });
  await call.send({ text: "two" });
  await call.closeSend();

  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.Message, FrameType.Message]);
  assert.equal(uni.opened.length, 0);
  assert.equal(uni.attempts, 0);
  await call.status;
});

test("an unreliable direction sends what fits a datagram as one, and the rest on message streams", async () => {
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const { call, uni, frames } = await bidiCall({ service: Unreliable, datagrams });
  await call.headers;
  const large = "L".repeat(100);
  await call.send({ text: "small" });
  await call.send({ text: large });
  await call.send({ text: "again" });
  await call.closeSend();

  assert.equal(datagrams.sent.length, 2);
  assert.deepEqual(await texts(uni.opened), [large]);
  // DATAGRAM_COUNT, then STREAM_COUNT, in the one write that precedes the end.
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.DatagramCount, FrameType.StreamCount]);
  assert.deepEqual(received.map(countOf), [2, 1]);
  await call.status;
});

test("an unreliable message that fits no datagram goes on the call's stream before the ANSWER", async () => {
  const answer = deferred();
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const { call, uni, frames } = await bidiCall({
    service: Unreliable,
    datagrams,
    answer: answer.promise,
  });
  await call.send({ text: "L".repeat(100) });
  answer.resolve();
  await call.headers;
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.Message]);
  assert.equal(uni.opened.length, 0);
});

test("a call ends its requests with no STREAM_COUNT when it ended no message stream", async () => {
  const { call, frames } = await bidiCall();
  await call.headers;
  await call.closeSend();
  assert.deepEqual(await frames, []);
});

test("message streams take the call's priority as their send order", async () => {
  const { call, uni, transport, frames } = await bidiCall({
    call: { priority: { urgency: 1, incremental: false } },
  });
  await call.headers;
  await call.send({ text: "a" });
  await call.closeSend();
  await frames;
  assert.equal(typeof transport.streamOptions[0].sendOrder, "number");
  assert.deepEqual(uni.opened[0].options, transport.streamOptions[0]);

  // A call without a priority opens its streams with no options.
  const plainCall = await bidiCall();
  await plainCall.call.headers;
  await plainCall.call.send({ text: "a" });
  await plainCall.call.closeSend();
  await plainCall.frames;
  assert.equal(plainCall.uni.opened[0].options, undefined);
});

test("a priority change goes on the call's stream ahead of STREAM_COUNT, and message streams opened later take it", async () => {
  const { call, uni, transport, frames } = await bidiCall();
  await call.headers;
  await call.send({ text: "a" });
  call.setPriority({ urgency: 5, incremental: true });
  await call.send({ text: "b" });
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.PriorityUpdate, FrameType.StreamCount]);
  assert.equal(countOf(received[1]), 2);
  // The stream opened before the change has the default, the one after it the new send order.
  assert.equal(transport.streamOptions[0], undefined);
  assert.equal(uni.opened[0].options, undefined);
  assert.deepEqual(uni.opened[1].options, { sendOrder: -2 * 2 ** 24 });
});

const Band = 2 ** 24;

/** The urgency band and the incremental flag of a send order, from priority.js's mapping. */
const rankOf = (options) => ({
  urgency: 3 - Math.floor(options.sendOrder / Band),
  incremental: options.sendOrder % Band === 0,
});

/** The options each opened stream was opened with, by the text it carries. */
async function optionsByText(uni) {
  return new Map(
    await Promise.all(
      uni.opened.map(async (record) => [(await sentBy(record)).text, record.options]),
    ),
  );
}

test("a message's own urgency is its stream's, with the call's incremental flag", async () => {
  const { call, uni, frames } = await bidiCall({
    call: { priority: { urgency: 1, incremental: true } },
  });
  await call.headers;
  await call.send({ text: "own" }, { urgency: 4 });
  await call.send({ text: "tagged" }, { group: 2, urgency: 0 });
  await call.send({ text: "none" });
  await call.send({ text: "plain" }, { group: 2 });
  await call.send({ text: "above" }, { urgency: 9 });
  await call.closeSend();
  await frames;
  const options = await optionsByText(uni);
  assert.deepEqual(rankOf(options.get("own")), { urgency: 4, incremental: true });
  assert.deepEqual(rankOf(options.get("tagged")), { urgency: 0, incremental: true });
  assert.deepEqual(rankOf(options.get("above")), { urgency: 7, incremental: true });
  // Without one the stream takes the call's priority, exactly as it does without options.
  assert.deepEqual(options.get("none"), { sendOrder: 2 * Band });
  assert.deepEqual(options.get("plain"), { sendOrder: 2 * Band });
});

test("a message's urgency with a non-incremental call keeps the call's flag and its order", async () => {
  const { call, uni, frames } = await bidiCall({
    call: { priority: { urgency: 5, incremental: false } },
  });
  await call.headers;
  await call.send({ text: "first" }, { urgency: 0 });
  await call.send({ text: "second" }, { urgency: 0 });
  await call.closeSend();
  await frames;
  const options = await optionsByText(uni);
  for (const text of ["first", "second"]) {
    const { sendOrder } = options.get(text);
    assert.equal(Math.floor(sendOrder / Band), 3, `${text} is in urgency 0's band`);
    assert.notEqual(sendOrder % Band, 0, `${text} is not incremental`);
  }
  // Non-incremental streams go one at a time, in the order they started.
  assert.ok(options.get("first").sendOrder > options.get("second").sendOrder);
});

test("a call without a priority ranks its messages' urgencies as incremental", async () => {
  const { call, uni, frames } = await bidiCall();
  await call.headers;
  await call.send({ text: "own" }, { urgency: 2 });
  await call.send({ text: "none" });
  await call.closeSend();
  await frames;
  const options = await optionsByText(uni);
  assert.deepEqual(options.get("own"), { sendOrder: Band });
  assert.equal(options.get("none"), undefined);
});

test("a priority change moves the messages without an urgency of their own, and not the others", async () => {
  const uni = fakeUnidirectionalStreams();
  const credit = deferred();
  const { call, frames } = await bidiCall({
    uni,
    call: { priority: { urgency: 1, incremental: true } },
  });
  await call.headers;
  // The call's streams are all taken, and held back, so the last two messages wait for a slot.
  uni.gate = credit.promise;
  for (let i = 0; i < MessageStreamLimit; i += 1) {
    await call.send({ text: `held ${i}` }, i % 2 === 0 ? { urgency: 4 } : undefined);
  }
  const queued = [call.send({ text: "own" }, { urgency: 2 }), call.send({ text: "call's" })];
  await turn();
  assert.equal(uni.attempts, MessageStreamLimit, "the last two wait for a slot");
  call.setPriority({ urgency: 6, incremental: false });
  credit.resolve();
  await Promise.all(queued);
  await call.closeSend();
  await frames;

  const options = await optionsByText(uni);
  // The streams that opened before the change keep what they had.
  for (let i = 0; i < MessageStreamLimit; i += 1) {
    const expected = i % 2 === 0 ? { sendOrder: -Band } : { sendOrder: 2 * Band };
    assert.deepEqual(options.get(`held ${i}`), expected, `held ${i}`);
  }
  // A message with an urgency of its own keeps it while it waits, and takes the call's incremental
  // flag as its stream opens; one without follows the call.
  const own = options.get("own").sendOrder;
  assert.equal(Math.floor(own / Band), 3 - 2);
  assert.notEqual(own % Band, 0);
  const followed = options.get("call's").sendOrder;
  assert.equal(Math.floor(followed / Band), 3 - 6);
  assert.notEqual(followed % Band, 0);
});

test("message options are checked, and a message on the call's stream accepts them too", async () => {
  const { call, uni, frames } = await bidiCall({ accept: false });
  await call.headers;
  await assert.rejects(call.send({ text: "a" }, { urgency: -1 }), RangeError);
  await assert.rejects(call.send({ text: "a" }, { urgency: 1.5 }), TypeError);
  await assert.rejects(call.send({ text: "a" }, { urgency: "1" }), TypeError);
  await call.send({ text: "b" }, { urgency: 0 });
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.Message]);
  assert.equal(unmarshalMessage(PlainSchema, received[0][1]).text, "b");
  assert.equal(uni.opened.length, 0);
});

test("a message larger than the call's limit fails its send and leaves the call going", async () => {
  const { call, uni, frames } = await bidiCall({ call: { maxFrameSize: 64 } });
  await call.headers;
  await assert.rejects(call.send({ text: "x".repeat(100) }), isCode(Code.ResourceExhausted));
  await call.send({ text: "ok" });
  await call.closeSend();
  await frames;
  assert.deepEqual(await texts(uni.opened), ["ok"]);
});

test("sends wait while the session has no stream credit, and never use the call's stream", async () => {
  const uni = fakeUnidirectionalStreams();
  const credit = deferred();
  uni.gate = credit.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "waits" });
  await turn();
  assert.equal(uni.attempts, 1, "the stream is being opened");
  assert.equal(uni.opened.length, 0);

  const closing = call.closeSend();
  assert.equal(await isPending(closing), true, "the end waits for the stream");
  credit.resolve();
  await closing;
  assert.deepEqual(await texts(uni.opened), ["waits"]);
  assert.deepEqual(frameTypes(await frames), [FrameType.StreamCount]);
});

test("a browser that refuses a stream for want of credit is asked again until it opens", async () => {
  const uni = fakeUnidirectionalStreams();
  uni.refusals = 4;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "persistent" });
  await call.closeSend();
  assert.equal(uni.attempts, 5);
  assert.deepEqual(await texts(uni.opened), ["persistent"]);
  assert.deepEqual(frameTypes(await frames), [FrameType.StreamCount]);
});

test("cancelling the call ends the wait for stream credit, and a stream that opens later is reset", async () => {
  const uni = fakeUnidirectionalStreams();
  const credit = deferred();
  uni.gate = credit.promise;
  const { call } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "never" });
  await turn();
  await call.close();
  credit.resolve();
  await turn(5);
  assert.equal(uni.opened.length, 1);
  assert.ok(hasStopCode(uni.opened[0].aborted));
  assert.equal(uni.opened[0].bytes.byteLength, 0);
});

test("a call has at most 16 message streams open, and the next message waits for one", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  for (let index = 0; index < 16; index += 1) {
    await call.send({ text: `m${index}` });
  }
  const seventeenth = call.send({ text: "m16" });
  assert.equal(await isPending(seventeenth), true);
  assert.equal(uni.opened.length, 16);

  flowControl.resolve();
  await seventeenth;
  await call.closeSend();
  assert.equal(uni.opened.length, 17);
  assert.deepEqual(
    await texts(uni.opened),
    Array.from({ length: 17 }, (_, index) => `m${index}`),
  );
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.StreamCount]);
  assert.equal(countOf(received[0]), 17);
});

test("the end of the requests waits for the streams still being written", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "slow" });
  const closing = call.closeSend();
  await turn(5);
  assert.equal(await isPending(closing), true);
  flowControl.resolve();
  await closing;
  assert.equal(uni.opened[0].closed, true);
  assert.deepEqual(frameTypes(await frames), [FrameType.StreamCount]);
});

test("a stream the peer stopped drops its message and is not counted", async () => {
  const uni = fakeUnidirectionalStreams();
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  uni.failWrites = true;
  await call.send({ text: "dropped" });
  await uni.opened[0].ended;
  uni.failWrites = false;
  await call.send({ text: "kept" });
  await call.closeSend();
  const received = await frames;
  assert.equal(countOf(received[0]), 1);
  assert.equal(uni.opened[0].closed, false);
  assert.deepEqual(await texts([uni.opened[1]]), ["kept"]);
  await call.status;
});

// Supersede.

test("supersedeRequests resets the streams still being written, and the newest message arrives", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "old1" });
  await call.send({ text: "old2" });
  await turn();
  assert.equal(uni.opened.length, 2);

  call.supersedeRequests();
  await Promise.all(uni.opened.map((record) => record.ended));
  assert.ok(uni.opened.every((record) => hasStopCode(record.aborted)));
  assert.ok(uni.opened.every((record) => record.abortCalls.length === 1));
  assert.ok(uni.opened.every((record) => !record.closed));

  flowControl.resolve();
  await call.send({ text: "newest" });
  await call.closeSend();
  assert.equal(uni.opened.length, 3);
  assert.deepEqual(await texts([uni.opened[2]]), ["newest"]);
  // The reset streams are left out of the count: exactly the stream the server can read.
  const received = await frames;
  assert.deepEqual(frameTypes(received), [FrameType.StreamCount]);
  assert.equal(countOf(received[0]), 1);
});

test("supersedeRequests leaves a stream alone once its message was written and its FIN is on its way, and it stays counted", async () => {
  const uni = fakeUnidirectionalStreams();
  const fin = deferred();
  uni.closeGate = fin.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "ended" });
  await turn(5);
  const [record] = uni.opened;
  assert.equal(record.bytes.byteLength > 0, true, "the whole message was written");
  assert.equal(record.closed, false, "the end is still pending");

  // The stream is not reset, not even asked to: that would be a reset after the FIN went out.
  call.supersedeRequests();
  assert.deepEqual(record.abortCalls, []);
  fin.resolve();
  await call.send({ text: "after" });
  await call.closeSend();
  assert.deepEqual(record.abortCalls, []);
  assert.equal(record.aborted, undefined);
  assert.deepEqual(await texts(uni.opened), ["ended", "after"]);
  assert.equal(countOf((await frames)[0]), 2);
});

test("a message whose datagram failed after supersedeRequests is dropped, not sent on a stream", async () => {
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const held = deferred();
  datagrams.gate = held.promise;
  const { call, uni, frames } = await bidiCall({ service: Unreliable, datagrams });
  await call.headers;
  // The message fits a datagram, whose write waits.
  const stale = call.send({ text: "stale" });
  await turn(5);
  call.supersedeRequests();
  datagrams.failWrites = true;
  held.resolve();
  await stale;
  datagrams.failWrites = false;
  await call.send({ text: "newest" });
  await call.closeSend();
  await frames;
  // The failed write ended the datagram writer, so the newest message goes on a stream. The stale
  // one, which was handed over before the supersede, is nowhere.
  assert.deepEqual(await texts(uni.opened), ["newest"]);
  assert.equal(datagrams.sent.length, 0);
});

test("supersedeRequests is a method of client streaming calls too", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const ended = deferred();
  const transport = sessionWith(
    { uni },
    serving(
      [],
      answering(async (stream) => {
        ended.resolve(await readRequestFrames(stream));
        await stream.writeMessage(PlainSchema, { text: "done" });
        await finishWith(stream);
      }),
    ),
  );
  const call = await createClient(Droppable, transport).client();
  // Message streams are accepted once the ANSWER arrived; sends before it use the call's stream.
  await turn(5);
  await call.send({ text: "stale" });
  await turn();
  call.supersedeRequests();
  flowControl.resolve();
  await call.send({ text: "fresh" });
  const response = await call.closeAndRecv();
  assert.equal(response.text, "done");
  assert.deepEqual(await texts(uni.opened.filter((record) => record.closed)), ["fresh"]);
  assert.equal(countOf((await ended.promise).at(-1)), 1);
});

// Supersede by tag.

/**
 * Sends `messages`, `[text, options]` each, on a call whose message streams stay unfinished, runs
 * `supersede(call)`, lets the writes through and ends the requests. Resolves with the texts of the
 * streams that were ended, in order, and the STREAM_COUNT the server got.
 */
async function supersededBy(messages, supersede) {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  for (const [text, options] of messages) {
    await call.send({ text }, options);
  }
  await turn();
  assert.equal(uni.opened.length, messages.length);
  supersede(call);
  await turn(5);
  flowControl.resolve();
  await call.closeSend();
  const received = await frames;
  const sent = uni.opened.filter((record) => record.closed);
  assert.ok(
    uni.opened.filter((record) => !record.closed).every((record) => hasStopCode(record.aborted)),
    "the streams that were not ended were reset with the message stream code",
  );
  return {
    texts: await texts(sent),
    count: received.length === 0 ? undefined : countOf(received[0]),
  };
}

test("supersedeRequests by group abandons the older groups and spares the new one", async () => {
  const { texts, count } = await supersededBy(
    [
      ["old", { group: 1 }],
      ["older-layer", { group: 1, layer: 2 }],
      ["key", { group: 2 }],
      ["delta", { group: 2, layer: 1 }],
      ["untagged", undefined],
    ],
    (call) => call.supersedeRequests({ beforeGroup: 2 }),
  );
  assert.deepEqual(texts, ["key", "delta"]);
  assert.equal(count, 2);
});

test("a supersede by group also drops the older groups' messages sent after it, and the floor never goes down", async () => {
  const uni = fakeUnidirectionalStreams();
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "old" }, { group: 1 });
  call.supersedeRequests({ beforeGroup: 3 });
  // A lower beforeGroup, a layer filter and a supersede without filters keep the floor at 3.
  call.supersedeRequests({ beforeGroup: 1 });
  call.supersedeRequests({ fromLayer: 1 });
  call.supersedeRequests();
  // Sending a dropped message is not an error; the untagged one is group 0.
  await call.send({ text: "late" }, { group: 2, layer: 1 });
  await call.send({ text: "untagged" });
  await call.send({ text: "key" }, { group: 3 });
  await call.send({ text: "next" }, { group: 4 });
  await turn(5);
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(await texts(uni.opened.filter((record) => record.closed)), ["key", "next"]);
  assert.equal(uni.opened.length, 3, "only the first message got a stream, and was reset");
  assert.equal(countOf(received[0]), 2);
});

test("a supersede by layer or without filters does not set the group floor of a call", async () => {
  const uni = fakeUnidirectionalStreams();
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  call.supersedeRequests({ fromLayer: 5 });
  call.supersedeRequests();
  await call.send({ text: "a" }, { group: 1 });
  await call.send({ text: "b" });
  await turn(5);
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(await texts(uni.opened.filter((record) => record.closed)), ["a", "b"]);
  assert.equal(countOf(received[0]), 2);
});

test("a message the flush loop took before a supersede by group, and one sent after it, are dropped", async () => {
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const held = deferred();
  datagrams.gate = held.promise;
  const { call, uni, frames } = await bidiCall({ service: Unreliable, datagrams });
  await call.headers;
  // The message fits a datagram, whose write waits, so the flush loop holds it; when the write
  // fails, it goes on a stream with the tag it was sent with.
  const taken = call.send({ text: "taken" }, { group: 1 });
  await turn(5);
  call.supersedeRequests({ beforeGroup: 2 });
  datagrams.failWrites = true;
  held.resolve();
  await taken;
  datagrams.failWrites = false;
  await call.send({ text: "late" }, { group: 1 });
  await call.send({ text: "current" }, { group: 2 });
  await call.closeSend();
  await frames;
  assert.deepEqual(await texts(uni.opened), ["current"]);
});

test("a message whose datagram failed keeps its tag on the stream, and is dropped below the floor", async () => {
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const held = deferred();
  datagrams.gate = held.promise;
  const { call, uni, frames } = await bidiCall({ service: Unreliable, datagrams });
  await call.headers;
  // Both are in the datagram that fails, and go on streams with their tags. The supersede spares
  // the key, of group 2 and layer 0, and drops the delta by its layer; the floor is 2, so a later
  // message of group 1 is dropped too.
  const first = call.send({ text: "key" }, { group: 2 });
  const second = call.send({ text: "delta" }, { group: 2, layer: 1 });
  await turn(5);
  call.supersedeRequests({ beforeGroup: 2 }, { fromLayer: 1 });
  datagrams.failWrites = true;
  held.resolve();
  await Promise.all([first, second]);
  datagrams.failWrites = false;
  await call.send({ text: "old" }, { group: 1 });
  await call.closeSend();
  await frames;
  assert.deepEqual(await texts(uni.opened), ["key"]);
});

test("supersedeRequests by layer sheds the layer and above in every group, and keeps the base", async () => {
  const { texts, count } = await supersededBy(
    [
      ["base1", { group: 1 }],
      ["delta1", { group: 1, layer: 1 }],
      ["base2", { group: 2 }],
      ["delta2", { group: 2, layer: 3 }],
    ],
    (call) => call.supersedeRequests({ fromLayer: 1 }),
  );
  assert.deepEqual(texts, ["base1", "base2"]);
  assert.equal(count, 2);
});

test("supersedeRequests with several filters abandons what any of them selects", async () => {
  const { texts, count } = await supersededBy(
    [
      ["a", { group: 1 }],
      ["b", { group: 2, layer: 2 }],
      ["c", { group: 2 }],
      ["d", { group: 3, layer: 1 }],
    ],
    (call) => call.supersedeRequests({ beforeGroup: 2 }, { fromLayer: 2 }),
  );
  assert.deepEqual(texts, ["c", "d"]);
  assert.equal(count, 2);
});

test("supersedeRequests without filters abandons every message, tagged or not", async () => {
  const { texts, count } = await supersededBy(
    [
      ["a", { group: 9, layer: 4 }],
      ["b", undefined],
    ],
    (call) => call.supersedeRequests(),
  );
  assert.deepEqual(texts, []);
  assert.equal(count, undefined);
});

test("supersedeRequests({ fromLayer: 0 }) selects every message", async () => {
  const { texts } = await supersededBy(
    [
      ["a", { group: 9 }],
      ["b", { group: 1, layer: 255 }],
    ],
    (call) => call.supersedeRequests({ fromLayer: 0 }),
  );
  assert.deepEqual(texts, []);
});

test("a supersede by tag drops only the selected messages that wait for a slot", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call, frames } = await bidiCall({ uni });
  await call.headers;
  const total = MessageStreamLimit + 2;
  const sends = [];
  for (let index = 0; index < total; index += 1) {
    // The last message is of the new group; the others are of the old one.
    const group = index === total - 1 ? 2 : 1;
    sends.push(call.send({ text: `m${index}` }, { group }));
  }
  await turn(5);
  assert.equal(uni.opened.length, MessageStreamLimit, "the call has as many streams as it may");
  call.supersedeRequests({ beforeGroup: 2 });
  await turn(5);
  flowControl.resolve();
  await Promise.all(sends);
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(await texts(uni.opened.filter((record) => record.closed)), [`m${total - 1}`]);
  assert.equal(countOf(received[0]), 1);
});

test("a message a supersede by tag did not select still goes on a stream after its datagram failed", async () => {
  const datagrams = fakeDatagrams({ maxDatagramSize: 40 });
  const held = deferred();
  datagrams.gate = held.promise;
  const { call, uni, frames } = await bidiCall({ service: Unreliable, datagrams });
  await call.headers;
  const spared = call.send({ text: "base" }, { group: 1 });
  const shed = call.send({ text: "delta" }, { group: 1, layer: 1 });
  await turn(5);
  call.supersedeRequests({ fromLayer: 1 });
  datagrams.failWrites = true;
  held.resolve();
  await Promise.all([spared, shed]);
  datagrams.failWrites = false;
  await call.closeSend();
  await frames;
  assert.deepEqual(await texts(uni.opened), ["base"]);
});

test("message options and supersede filters are checked, and an invalid send is not sent", async () => {
  const { call, uni, frames } = await bidiCall();
  await call.headers;
  await assert.rejects(call.send({ text: "x" }, { group: -1 }), RangeError);
  await assert.rejects(call.send({ text: "x" }, { group: 1.5 }), TypeError);
  await assert.rejects(call.send({ text: "x" }, { layer: 256 }), RangeError);
  await assert.rejects(call.send({ text: "x" }, "layer"), TypeError);
  assert.throws(() => call.supersedeRequests({ beforeGroup: -1 }), RangeError);
  assert.throws(() => call.supersedeRequests({ fromLayer: 256 }), RangeError);
  assert.throws(() => call.supersedeRequests({ group: 1 }), TypeError);
  // The call goes on.
  await call.send({ text: "ok" }, { group: 1, layer: 255 });
  await call.closeSend();
  const received = await frames;
  assert.deepEqual(await texts(uni.opened), ["ok"]);
  assert.equal(countOf(received[0]), 1);
});

test("a call without message streams validates filters and ignores options", async () => {
  const { call, uni, frames } = await bidiCall({ accept: false });
  await call.headers;
  await call.send({ text: "on the stream" }, { group: 3, layer: 1 });
  call.supersedeRequests({ beforeGroup: 9 });
  assert.throws(() => call.supersedeRequests({ fromLayer: -1 }), RangeError);
  await call.closeSend();
  const received = await frames;
  assert.equal(uni.opened.length, 0);
  assert.deepEqual(frameTypes(received), [FrameType.Message]);
});

test("client streaming calls send with options and supersede by tag too", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const ended = deferred();
  const transport = sessionWith(
    { uni },
    serving(
      [],
      answering(async (stream) => {
        ended.resolve(await readRequestFrames(stream));
        await stream.writeMessage(PlainSchema, { text: "done" });
        await finishWith(stream);
      }),
    ),
  );
  const call = await createClient(Droppable, transport).client();
  await turn(5);
  await call.send({ text: "stale" }, { group: 1 });
  await call.send({ text: "fresh" }, { group: 2 });
  await turn();
  call.supersedeRequests({ beforeGroup: 2 });
  await turn(5);
  flowControl.resolve();
  const response = await call.closeAndRecv();
  assert.equal(response.text, "done");
  assert.deepEqual(await texts(uni.opened.filter((record) => record.closed)), ["fresh"]);
  assert.equal(countOf((await ended.promise).at(-1)), 1);
});

// A call that ends takes its message streams with it.

test("the final status resets the streams still being written", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const sent = deferred();
  const transport = sessionWith(
    { uni },
    serving(
      [],
      answering(async (stream) => {
        await sent.promise;
        await finishWith(stream);
      }),
    ),
  );
  const call = await createClient(Droppable, transport).bidi();
  await call.headers;
  await call.send({ text: "pending" });
  await turn();
  sent.resolve();
  await call.status;
  await uni.opened[0].ended;
  assert.ok(hasStopCode(uni.opened[0].aborted));
});

test("cancelling the call resets the streams still being written", async () => {
  const uni = fakeUnidirectionalStreams();
  const flowControl = deferred();
  uni.writeGate = flowControl.promise;
  const { call } = await bidiCall({ uni });
  await call.headers;
  await call.send({ text: "pending" });
  await turn();
  await call.close();
  await uni.opened[0].ended;
  assert.ok(hasStopCode(uni.opened[0].aborted));
  assert.equal(uni.opened[0].closed, false);
});

// Receiving: response message streams.

/** Starts a server-streaming call of the Unreliable service on `transport`. */
async function serverCallOn(transport) {
  const stream = await createClient(Unreliable, transport).server({});
  const iterator = stream[Symbol.asyncIterator]();
  return {
    call: {
      recv: async () => (await iterator.next()).value,
      status: stream.status,
      close: () => stream.close(),
    },
  };
}

/** A server-streaming Droppable call whose server runs `serve(stream, request)` after HEADERS. */
async function serverCall(serve, { uni = fakeUnidirectionalStreams(), options } = {}) {
  const requests = [];
  const transport = sessionWith(
    { uni },
    serving(requests, (stream, request) => serve(stream, request, uni)),
  );
  const stream = await createClient(Droppable, transport).server({}, options);
  // A server-streaming call receives by iteration; these tests receive one message at a time.
  const iterator = stream[Symbol.asyncIterator]();
  const call = {
    recv: async () => (await iterator.next()).value,
    status: stream.status,
    close: (reason) => stream.close(reason),
    [Symbol.asyncIterator]: () => stream[Symbol.asyncIterator](),
  };
  return { call, uni, requests };
}

test("response messages arrive on message streams, merged with the call's stream in arrival order", async () => {
  const flow = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    flow.resolve(flowOf(request));
  });
  const id = await flow.promise;
  uni.push(responseStream(id, "stream-1"));
  assert.equal((await call.recv()).text, "stream-1");
  uni.push(responseStream(id, "stream-2"));
  assert.equal((await call.recv()).text, "stream-2");
  await call.close();
});

test("a call stream and message streams deliver to one queue", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    await stream.writeMessage(PlainSchema, { text: "on the stream" });
    written.resolve({ stream, flow: flowOf(request) });
  });
  assert.equal((await call.recv()).text, "on the stream");
  const { stream, flow } = await written.promise;
  uni.push(responseStream(flow, "on a message stream"));
  assert.equal((await call.recv()).text, "on a message stream");
  await stream.writeMessage(PlainSchema, { text: "on the stream again" });
  assert.equal((await call.recv()).text, "on the stream again");
  await call.close();
});

test("response message streams wait for HEADERS", async () => {
  const headers = deferred();
  const { call } = await serverCall(async (stream, request, uni) => {
    uni.push(responseStream(flowOf(request), "early"));
    await headers.promise;
    await stream.writeHeaders();
  });
  const receiving = call.recv();
  await turn(5);
  assert.equal(await isPending(receiving), true);
  headers.resolve();
  assert.equal((await receiving).text, "early");
  await call.close();
});

test("a response message stream may arrive in pieces", async () => {
  const flow = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    flow.resolve(flowOf(request));
  });
  const bytes = responseStream(await flow.promise, "in pieces");
  const incoming = uni.incoming();
  for (let offset = 0; offset < bytes.byteLength; offset += 2) {
    incoming.write(bytes.subarray(offset, offset + 2));
    await turn(1);
  }
  const receiving = call.recv();
  assert.equal(await isPending(receiving), true, "the message is delivered once the stream ends");
  incoming.close();
  assert.equal((await receiving).text, "in pieces");
  await call.close();
});

test("a response message stream that is reset is dropped, and the call goes on", async () => {
  const flow = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    flow.resolve(flowOf(request));
  });
  const id = await flow.promise;
  const bytes = responseStream(id, "abandoned");
  const abandoned = uni.incoming();
  abandoned.write(bytes.subarray(0, bytes.byteLength - 2));
  const prefixOnly = uni.incoming();
  prefixOnly.reset(new Error("reset before anything"));
  abandoned.reset(new Error("reset"));
  uni.push(responseStream(id, "kept"));
  assert.equal((await call.recv()).text, "kept");
  await call.close();
});

test("the final status waits for the message streams that STREAM_COUNT announces", async (t) => {
  // The wait has no time limit: no timer ends it.
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    const flow = flowOf(request);
    await finishWith(stream, { streams: 3 });
    written.resolve(flow);
  });
  const flow = await written.promise;

  const ending = call.recv();
  await turn(5);
  t.mock.timers.tick(3_600_000);
  assert.equal(await isPending(ending), true, "STATUS waits, and not for a bound");
  assert.equal(await isPending(call.status), true);
  uni.push(responseStream(flow, "one"));
  assert.equal((await ending).text, "one");
  const next = call.recv();
  uni.push(responseStream(flow, "two"));
  assert.equal((await next).text, "two");
  const last = call.recv();
  assert.equal(await isPending(last), true, "one stream is still missing");
  uni.push(responseStream(flow, "three"));
  assert.equal((await last).text, "three");
  assert.equal(await call.recv(), undefined);
  assert.equal((await call.status).code, Code.Ok);
});

test("a call ends at once when the announced message streams arrived already", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { call } = await serverCall(async (stream, request, uni) => {
    await stream.writeHeaders();
    uni.push(responseStream(flowOf(request), "a"));
    uni.push(responseStream(flowOf(request), "b"));
    await turn(5);
    await finishWith(stream, { streams: 2 });
  });
  const received = [];
  for await (const response of call) {
    received.push(response.text);
  }
  assert.deepEqual(received.toSorted(byCode), ["a", "b"]);
});

test("the wait for message streams follows the wait for datagrams, and the datagrams are not waited for beyond their bound", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const datagrams = fakeDatagrams();
  const uni = fakeUnidirectionalStreams();
  const written = deferred();
  const transport = sessionWith(
    { uni, datagrams },
    serving([], async (stream, request) => {
      await stream.writeHeaders();
      await finishWith(stream, { datagrams: 1, streams: 1 });
      written.resolve(flowOf(request));
    }),
  );
  const { call } = await serverCallOn(transport);
  const flow = await written.promise;
  const ending = call.recv();
  await turn(5);
  t.mock.timers.tick(DatagramCountWaitMs);
  await turn(5);
  assert.equal(
    await isPending(ending),
    true,
    "the missing datagram is lost, the stream is awaited",
  );
  uni.push(responseStream(flow, "stream"));
  assert.equal((await ending).text, "stream");
  assert.equal(await call.recv(), undefined);
});

test(
  "closing the call, and its deadline, end the wait for message streams",
  { timeout: 5000 },
  async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const waiting = async (options) => {
      const { call } = await serverCall(
        async (stream) => {
          await stream.writeHeaders();
          await finishWith(stream, { streams: 5 });
        },
        { options },
      );
      const receiving = call.recv();
      receiving.catch(() => {});
      await turn(10);
      assert.equal(await isPending(receiving), true);
      return { call, receiving };
    };

    const closed = await waiting();
    await closed.call.close();
    await assert.rejects(closed.receiving, isCode(Code.Cancelled));
    await assert.rejects(closed.call.status, isCode(Code.Cancelled));

    const timed = await waiting({ timeoutMs: 50 });
    t.mock.timers.tick(50);
    await assert.rejects(timed.receiving, isCode(Code.DeadlineExceeded));
    await assert.rejects(timed.call.status, isCode(Code.DeadlineExceeded));
  },
);

test("a session that ends while a call waits for message streams fails the call", async () => {
  const { call, uni } = await serverCall(async (stream) => {
    await stream.writeHeaders();
    await finishWith(stream, { streams: 2 });
  });
  const receiving = call.recv();
  receiving.catch(() => {});
  await turn(10);
  uni.end();
  await assert.rejects(receiving, isCode(Code.Unavailable));
});

test("a session that ended before the count was read fails the call at once, whatever the order", async () => {
  const uni = fakeUnidirectionalStreams();
  const go = deferred();
  const transport = sessionWith({ uni }, async (stream) => {
    await stream.readRequest();
    await stream.writeHeaders();
    await go.promise;
    await finishWith(stream, { streams: 2 });
  });
  const call = await createClient(Droppable, transport).server({});
  const iterator = call[Symbol.asyncIterator]();
  const receiving = iterator.next();
  receiving.catch(() => {});
  await turn(5);
  // The session's incoming streams end first; the buffered STATUS is processed afterwards.
  uni.end();
  await turn(5);
  go.resolve();
  await assert.rejects(receiving, isCode(Code.Unavailable));
  await assert.rejects(call.status, isCode(Code.Unavailable));
});

test("a malformed message stream fails the call with Internal, also while it waits for the count", async () => {
  const malformed = [
    ["no message frame", () => new Uint8Array(0)],
    [
      "two message frames",
      () =>
        concatBytes([
          encodeFrame(FrameType.Message, new Uint8Array(0)),
          encodeFrame(FrameType.Message, new Uint8Array(0)),
        ]),
    ],
    ["another known frame", () => encodeFrame(FrameType.Headers, new Uint8Array(0))],
    [
      "a stream-compressed message",
      () => encodeFrame(FrameType.ZstdStreamMessage, new Uint8Array(3)),
    ],
    ["a frame cut short", () => encodeFrame(FrameType.Message, new Uint8Array(4)).subarray(0, 3)],
  ];
  for (const [name, frames] of malformed) {
    for (const waiting of [false, true]) {
      const written = deferred();
      const { call, uni } = await serverCall(async (stream, request) => {
        await stream.writeHeaders();
        if (waiting) {
          await finishWith(stream, { streams: 2 });
        }
        written.resolve(flowOf(request));
      });
      const flow = await written.promise;
      const receiving = call.recv();
      receiving.catch(() => {});
      uni.push(concatBytes([Uint8Array.of(0, flow), frames()]));
      await assert.rejects(
        receiving,
        isCode(Code.Internal),
        `${String(name)}, waiting ${String(waiting)}`,
      );
      await assert.rejects(call.status, isCode(Code.Internal));
    }
  }
});

test("a message stream is read under the call's frame size limit before its payload", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(
    async (stream, request) => {
      await stream.writeHeaders();
      written.resolve(flowOf(request));
    },
    { options: { maxFrameSize: 64 } },
  );
  const flow = await written.promise;
  const receiving = call.recv();
  receiving.catch(() => {});
  // A header that declares a payload of 100 bytes, and not one byte of it.
  const incoming = uni.incoming();
  incoming.write(Uint8Array.of(0, flow, FrameType.Message, 0x40, 100));
  await assert.rejects(receiving, isCode(Code.ResourceExhausted));
});

test("a message stream's compressed message is checked like one on the call's stream", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve(flowOf(request));
  });
  const flow = await written.promise;
  const receiving = call.recv();
  receiving.catch(() => {});
  // No dictionary was accepted: the call's stream fails the same way.
  uni.push(
    concatBytes([Uint8Array.of(0, flow), encodeFrame(FrameType.ZstdMessage, Uint8Array.of(1))]),
  );
  await assert.rejects(receiving, isCode(Code.Internal));
});

// Streams that are stopped.

test("streams that belong to no call, or to one that does not take them, are stopped with code 1", async () => {
  const written = deferred();
  const requests = [];
  const uni = fakeUnidirectionalStreams();
  const transport = sessionWith(
    { uni },
    serving(requests, async (stream, request) => {
      await stream.writeHeaders();
      written.resolve(flowOf(request));
    }),
  );
  const client = createClient(Droppable, transport);
  const iterator = (await client.server({}))[Symbol.asyncIterator]();
  const call = { recv: async () => (await iterator.next()).value, close: () => iterator.return() };
  const flow = await written.promise;

  // The upload of a client-streaming call has no responses to stream.
  const uploading = await client.client();
  await turn(5);
  const nonStreamingFlow = flowOf(requests[1]);
  assert.notEqual(nonStreamingFlow, 0);

  const stopped = [
    ["unknown type", Uint8Array.of(5, flow)],
    ["grease", Uint8Array.of(0x21, flow)],
    ["grease of N = 1", Uint8Array.of(0x40, 0x40, flow)],
    ["flow 0", Uint8Array.of(0, 0)],
    ["unknown flow", Uint8Array.of(0, 0x40, 99)],
    ["a direction that does not stream", Uint8Array.of(0, nonStreamingFlow)],
  ];
  const streams = stopped.map(([, prefix]) => {
    const stream = uni.incoming();
    stream.write(prefix);
    return stream;
  });
  for (const [index, [name]] of stopped.entries()) {
    assert.ok(hasStopCode(await streams[index].stopped), name);
  }

  // A stream that ends before its flow ID, or whose type is cut, belongs to no call either.
  uni.push(Uint8Array.of(0));
  uni.push(new Uint8Array(0));
  // Other calls and streams are not disturbed.
  uni.push(responseStream(flow, "fine"));
  assert.equal((await call.recv()).text, "fine");
  await Promise.all([call.close(), uploading.close()]);
});

test("streams of an ended flow, and those still being read when the direction ends, are stopped", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve({ stream, flow: flowOf(request) });
  });
  const { stream, flow } = await written.promise;

  // A message that stalls halfway.
  const stalled = uni.incoming();
  const bytes = responseStream(flow, "stalled");
  stalled.write(bytes.subarray(0, bytes.byteLength - 1));
  await turn(5);

  await finishWith(stream);
  assert.equal(await call.recv(), undefined);
  assert.ok(hasStopCode(await stalled.stopped));

  const late = uni.incoming();
  late.write(Uint8Array.of(0, flow));
  assert.ok(hasStopCode(await late.stopped), "the flow ended");
});

test("a call cancelled while it reads message streams stops them", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve(flowOf(request));
  });
  const flow = await written.promise;
  const stalled = uni.incoming();
  stalled.write(concatBytes([Uint8Array.of(0, flow), Uint8Array.of(FrameType.Message, 9)]));
  await turn(5);
  await call.close();
  assert.ok(hasStopCode(await stalled.stopped));
});

// Receiving, bounded.

/** The prefix of a response message stream, which leaves the message unread. */
const prefixOf = (flow) => Uint8Array.of(0, flow);

test("a call reads 16 message streams at a time, and reads another once the call took a message", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve(flowOf(request));
  });
  const flow = await written.promise;
  // 18 streams that hold their prefix and stall: only 16 of them are read beyond it.
  const streams = Array.from({ length: 18 }, () => {
    const stream = uni.incoming();
    stream.write(prefixOf(flow));
    return stream;
  });
  await turn(10);
  assert.equal(streams.filter((stream) => stream.reads > 0).length, 16);
  assert.equal(streams[16].reads, 0);
  assert.equal(streams[17].reads, 0);

  // The first stream delivers; the next in line gets its permit.
  const bytes = encodeOutgoingMessageStream(flow, plain("first"));
  streams[0].write(bytes.subarray(2));
  streams[0].close();
  assert.equal((await call.recv()).text, "first");
  await turn(10);
  assert.equal(streams[16].reads > 0, true);
  assert.equal(streams[17].reads, 0);
  await call.close();
  assert.ok(hasStopCode(await streams[17].stopped), "waiting streams are stopped with the call");
});

test("a call that does not receive stops reading message streams instead of dropping messages", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve(flowOf(request));
  });
  const flow = await written.promise;
  const total = 100;
  const streams = [];
  for (let index = 0; index < total; index += 1) {
    streams.push(uni.push(responseStream(flow, `m${index}`)));
  }
  await turn(20);
  // The queue of the call holds 32 messages and 16 streams wait for room; the rest stays unread.
  assert.ok(streams.slice(0, 48).every((stream) => stream.reads === 1));
  assert.ok(streams.slice(48).every((stream) => stream.reads === 0));

  const received = [];
  for (let index = 0; index < total; index += 1) {
    received.push((await call.recv()).text);
  }
  assert.equal(new Set(received).size, total, "no message was dropped");
  assert.deepEqual(
    received.toSorted(byCode),
    Array.from({ length: total }, (_, i) => `m${i}`).toSorted(byCode),
  );
  await call.close();
});

test("a message stream carries one message whatever its size, though a call queue of messages is full", async () => {
  const written = deferred();
  const { call, uni } = await serverCall(async (stream, request) => {
    await stream.writeHeaders();
    written.resolve(flowOf(request));
  });
  const flow = await written.promise;
  const large = "x".repeat(2 * 1024 * 1024);
  uni.push(responseStream(flow, large));
  assert.equal((await call.recv()).text.length, large.length);
  await call.close();
});

// Server-streaming and bidirectional calls with unreliable responses: datagrams and streams.

test("an unreliable response direction receives datagrams and message streams alike", async () => {
  const datagrams = fakeDatagrams();
  const uni = fakeUnidirectionalStreams();
  const written = deferred();
  const transport = sessionWith(
    { uni, datagrams },
    serving([], async (stream, request) => {
      await stream.writeHeaders();
      written.resolve(flowOf(request));
    }),
  );
  const { call } = await serverCallOn(transport);
  const flow = await written.promise;
  datagrams.push(encodeDatagram(flow, [plain("datagram")]));
  assert.equal((await call.recv()).text, "datagram");
  uni.push(responseStream(flow, "stream"));
  assert.equal((await call.recv()).text, "stream");
  await call.close();
});
