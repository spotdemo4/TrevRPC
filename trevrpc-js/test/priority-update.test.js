// Priority changes of a running call: setPriority() on the streaming call handles, the
// PRIORITY_UPDATE frames it writes on the request stream and where they go among the requests, the
// `sendOrder` it gives the call's stream, and the held request FIN of a server-streaming call with
// the `priorityUpdates` option.
import assert from "node:assert/strict";
import test from "node:test";

import { Echo, EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { createClient } from "../src/client.js";
import { FrameType, unmarshalMessage } from "../src/framing.js";
import { sendOrder } from "../src/priority.js";
import { CancelledStreamErrorCode, Code, TrevRpcError } from "../src/status.js";
import { deferred, fakeTransport, isPending } from "./support.js";
import { RpcPriority } from "./wire-server.js";

const Band = 2 ** 24;

/** A request frame as a test compares it: `{ update }`, `{ message }`, or `"end"`. */
function described(frame) {
  if (frame === null) {
    return "end";
  }
  if (frame.type === FrameType.PriorityUpdate) {
    return { update: RpcPriority.decode(frame.payload) };
  }
  assert.equal(frame.type, FrameType.Message);
  return { message: unmarshalMessage(EchoRequestSchema, frame.payload).message };
}

/** Reads the request frames that follow the REQUEST until the end, as described() gives them. */
async function readRequestFrames(stream) {
  const frames = [];
  for (;;) {
    const frame = described(await stream.readFrame());
    frames.push(frame);
    if (frame === "end") {
      return frames;
    }
  }
}

/**
 * A transport whose streams `handler` serves, as fakeTransport()'s are, that keeps the writable
 * side of each stream it opened in `writables`, to read the `sendOrder` the call gave it.
 */
function recordingTransport(handler, options) {
  const transport = fakeTransport(handler, options);
  const create = transport.createBidirectionalStream.bind(transport);
  transport.writables = [];
  transport.createBidirectionalStream = async (streamOptions) => {
    const stream = await create(streamOptions);
    transport.writables.push(stream.writable);
    return stream;
  };
  return transport;
}

/** Serves a call by reading its request frames into `seen`, then answering with OK and nothing. */
function recording(seen) {
  return async (stream) => {
    await stream.readRequest();
    seen.push(...(await readRequestFrames(stream)));
    await stream.writeStatus(Code.Ok);
    await stream.finish();
  };
}

const isInvalid = (error) => error instanceof TrevRpcError && error.code === Code.InvalidArgument;

test("a bidirectional call's priority changes go on its request stream in order with its requests", async () => {
  const seen = [];
  const transport = recordingTransport(recording(seen));
  const call = await createClient(Echo, transport).bidi();
  // A change before the first request goes right after the REQUEST.
  call.setPriority({ urgency: 1 });
  await call.send({ message: "a" });
  call.setPriority({ urgency: 5, incremental: true });
  // The call's own stream takes each change's sendOrder at once.
  assert.equal(transport.writables[0].sendOrder, -2 * Band);
  await call.send({ message: "b" });
  await call.closeSend();
  // Changes after the request side was closed do nothing.
  call.setPriority({ urgency: 0 });
  assert.equal(transport.writables[0].sendOrder, -2 * Band);
  assert.equal(await call.recv(), undefined);
  await transport.settled();
  assert.deepEqual(seen, [
    { update: { urgency: 1, incremental: false } },
    { message: "a" },
    { update: { urgency: 5, incremental: true } },
    { message: "b" },
    "end",
  ]);
  // After the call ended too.
  call.setPriority({ urgency: 2 });
});

test("changes made while the request stream is busy go out as one, the latest, ahead of later requests", async () => {
  const seen = [];
  const reading = deferred();
  // A stream that buffers one chunk, so a write waits while the server does not read.
  const transport = fakeTransport(
    async (stream) => {
      await stream.readRequest();
      await reading.promise;
      seen.push(...(await readRequestFrames(stream)));
      await stream.writeStatus(Code.Ok);
      await stream.finish();
    },
    { highWaterMark: 1 },
  );
  const call = await createClient(Echo, transport).bidi();
  await call.send({ message: "a" });
  const busy = call.send({ message: "b" });
  assert.ok(await isPending(busy), "the stream does not take the second message yet");
  call.setPriority({ urgency: 6 });
  call.setPriority({ urgency: 1 });
  call.setPriority({ urgency: 2, incremental: true });
  const later = call.send({ message: "c" });
  call.setPriority({ urgency: 4 });
  reading.resolve();
  await Promise.all([busy, later]);
  await call.closeSend();
  assert.equal(await call.recv(), undefined);
  await transport.settled();
  assert.deepEqual(seen, [
    { message: "a" },
    { message: "b" },
    { update: { urgency: 2, incremental: true } },
    { message: "c" },
    // The last change went out once the stream had nothing in flight.
    { update: { urgency: 4, incremental: false } },
    "end",
  ]);
});

test("a change made before the request side is closed goes out ahead of its end", async () => {
  const seen = [];
  const reading = deferred();
  const transport = fakeTransport(
    async (stream) => {
      await stream.readRequest();
      await reading.promise;
      seen.push(...(await readRequestFrames(stream)));
      await stream.writeMessage(EchoResponseSchema, { message: "done" });
      await stream.writeStatus(Code.Ok);
      await stream.finish();
    },
    { highWaterMark: 1 },
  );
  const upload = await createClient(Echo, transport).clientStream();
  await upload.send({ message: "a" });
  const busy = upload.send({ message: "b" });
  assert.ok(await isPending(busy));
  upload.setPriority({ urgency: 0 });
  const response = upload.closeAndRecv();
  upload.setPriority({ urgency: 7 });
  reading.resolve();
  await busy;
  assert.equal((await response).message, "done");
  await transport.settled();
  assert.deepEqual(seen, [
    { message: "a" },
    { message: "b" },
    { update: { urgency: 0, incremental: false } },
    "end",
  ]);
});

test("setPriority validates the priority as the priority option does, whatever the call's state", async () => {
  const transport = fakeTransport(recording([]));
  const call = await createClient(Echo, transport).bidi();
  assert.throws(() => call.setPriority(), isInvalid);
  assert.throws(() => call.setPriority({ urgency: -1 }), isInvalid);
  assert.throws(() => call.setPriority({ incremental: "yes" }), isInvalid);
  await call.closeSend();
  assert.equal(await call.recv(), undefined);
  assert.throws(() => call.setPriority({ urgency: 1.5 }), isInvalid);
  // Urgencies above 7 count as 7.
  const seen = [];
  const clamped = await createClient(Echo, fakeTransport(recording(seen))).bidi();
  clamped.setPriority({ urgency: 12 });
  await clamped.closeSend();
  assert.equal(await clamped.recv(), undefined);
  assert.deepEqual(seen, [{ update: { urgency: 7, incremental: false } }, "end"]);
});

test("a server-streaming call without priorityUpdates ends its request side with its message", async () => {
  const seen = [];
  const transport = recordingTransport(async (stream) => {
    await stream.readRequest();
    seen.push(...(await readRequestFrames(stream)));
    await stream.writeMessage(EchoResponseSchema, { message: "x" });
    await stream.writeStatus(Code.Ok);
    await stream.finish();
  });
  const responses = await createClient(Echo, transport).serverStream({ message: "m" });
  responses.setPriority({ urgency: 0 });
  assert.equal(transport.writables[0].sendOrder, undefined);
  const received = [];
  for await (const response of responses) {
    received.push(response.message);
  }
  assert.deepEqual(received, ["x"]);
  await transport.settled();
  assert.deepEqual(seen, [{ message: "m" }, "end"]);
});

test("a server-streaming call with priorityUpdates holds its FIN until the STATUS", async () => {
  for (const code of [Code.Ok, Code.NotFound]) {
    const seen = [];
    const updated = deferred();
    const transport = recordingTransport(async (stream) => {
      const request = await stream.readRequest();
      seen.push(request.priority);
      seen.push(described(await stream.readFrame()));
      seen.push(described(await stream.readFrame()));
      updated.resolve();
      const next = stream.readFrame();
      assert.ok(await isPending(next), "the request side stays open until the STATUS");
      await stream.writeMessage(EchoResponseSchema, { message: "x" });
      await stream.writeStatus(code, code === Code.Ok ? "" : "gone");
      seen.push(described(await next));
      await stream.finish();
    });
    const responses = await createClient(Echo, transport).serverStream(
      { message: "m" },
      { priority: { urgency: 6 }, priorityUpdates: true },
    );
    responses.setPriority({ urgency: 1, incremental: true });
    assert.equal(transport.writables[0].sendOrder, 2 * Band);
    await updated.promise;
    const received = [];
    const iterating = (async () => {
      for await (const response of responses) {
        received.push(response.message);
      }
    })();
    if (code === Code.Ok) {
      await iterating;
    } else {
      await assert.rejects(iterating, (error) => error.code === Code.NotFound);
    }
    assert.deepEqual(received, ["x"]);
    await transport.settled();
    assert.deepEqual(seen, [
      { urgency: 6, incremental: false },
      { message: "m" },
      { update: { urgency: 1, incremental: true } },
      "end",
    ]);
    // A change after the call ended does nothing.
    responses.setPriority({ urgency: 0 });
    assert.equal(transport.writables[0].sendOrder, 2 * Band);
  }
});

test("a cancelled server-streaming call with priorityUpdates resets its held request side", async () => {
  const reset = deferred();
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await stream.readFrame();
    try {
      await stream.readFrame();
      reset.reject(new Error("the request side ended without a reset"));
    } catch (error) {
      reset.resolve(error);
    }
  });
  const responses = await createClient(Echo, transport).serverStream(
    { message: "m" },
    { priorityUpdates: true },
  );
  await responses.close();
  assert.equal((await reset.promise).streamErrorCode, CancelledStreamErrorCode);
  await assert.rejects(responses.status, (error) => error.code === Code.Cancelled);
  // A change of a cancelled call does nothing.
  responses.setPriority({ urgency: 1 });
  await transport.settled();
});

test("a change applies to the call's stream as a new sendOrder in the order of its urgency", async () => {
  const transport = recordingTransport(recording([]));
  const echo = createClient(Echo, transport);
  const call = await echo.bidi();
  // A non-incremental priority takes the next send order of its band, as a new call would: the
  // first of urgency 2 on this transport, as no call before was non-incremental.
  call.setPriority({ urgency: 2 });
  assert.equal(transport.writables[0].sendOrder, 2 * Band - 1);
  assert.equal(transport.writables[0].sendOrder, sendOrder({}, { urgency: 2, incremental: false }));
  await call.closeSend();
  assert.equal(await call.recv(), undefined);
  await transport.settled();
});

/**
 * A transport whose streams `handler` serves, as fakeTransport()'s are, that gives each stream it
 * opens a writable whose writes can be held in flight: set the stream's `sink.hold` to a deferred,
 * and a write waits for it once its bytes reached the server, resolving `sink.holding` meanwhile.
 * The sink records whether the client closed or aborted the writable.
 */
function holdingTransport(handler) {
  const transport = fakeTransport(handler);
  const create = transport.createBidirectionalStream.bind(transport);
  transport.sinks = [];
  transport.createBidirectionalStream = async (streamOptions) => {
    const stream = await create(streamOptions);
    const inner = stream.writable.getWriter();
    const sink = { hold: undefined, holding: deferred(), closed: false, aborted: undefined };
    transport.sinks.push(sink);
    const writable = new WritableStream({
      async write(chunk) {
        await inner.write(chunk);
        if (sink.hold !== undefined) {
          sink.holding.resolve();
          await sink.hold.promise;
        }
      },
      close() {
        sink.closed = true;
        return inner.close();
      },
      abort(reason) {
        sink.aborted = reason;
        return inner.abort(reason);
      },
    });
    return { readable: stream.readable, writable };
  };
  return transport;
}

test("a server-streaming call with priorityUpdates resets its held request side if a write is in flight at the STATUS", async () => {
  const respond = deferred();
  const ended = deferred();
  const transport = holdingTransport(async (stream) => {
    await stream.readRequest();
    await stream.readFrame();
    await respond.promise;
    await stream.writeStatus(Code.Ok);
    await stream.finish();
    // How the request side ends: "end" for a FIN, the error for a reset.
    try {
      while ((await stream.readFrame()) !== null);
      ended.resolve("end");
    } catch (error) {
      ended.resolve(error);
    }
  });
  const responses = await createClient(Echo, transport).serverStream(
    { message: "m" },
    { priorityUpdates: true },
  );
  const [sink] = transport.sinks;
  // The update's write stays in flight, as one blocked on flow control would...
  sink.hold = deferred();
  responses.setPriority({ urgency: 1 });
  await sink.holding.promise;
  // ...when the STATUS arrives.
  respond.resolve();
  for await (const response of responses) {
    assert.fail(`unexpected response ${response.message}`);
  }
  // A transport acts on the abort once the write in flight is done, which a blocked write may
  // never be: the call does not wait for it, and never closes the request side behind it.
  assert.equal(sink.closed, false);
  sink.hold.resolve();
  const end = await ended.promise;
  assert.notEqual(end, "end", "the request side ended with a FIN");
  assert.equal(end.streamErrorCode, CancelledStreamErrorCode);
  assert.equal(sink.closed, false);
  assert.equal(sink.aborted.streamErrorCode, CancelledStreamErrorCode);
  await transport.settled();
});
