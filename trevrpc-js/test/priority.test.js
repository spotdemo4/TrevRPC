// Call priority: the priority option of calls, the method default from `trevrpc.method`, the
// REQUEST field that carries it, and the WebTransport `sendOrder` a call's stream opens with.
import assert from "node:assert/strict";
import test from "node:test";

import { EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { Prioritized, UrgencyAboveSeven } from "../build/test/gen/methods_pb.js";
import { createClient } from "../src/client.js";
import { methodSettings } from "../src/method-options.js";
import { checkPriority, sendOrder } from "../src/priority.js";
import { Code, TrevRpcError } from "../src/status.js";
import { fakeTransport } from "./support.js";

const Band = 2 ** 24;

const isInvalid = (message) => (error) =>
  error instanceof TrevRpcError &&
  error.code === Code.InvalidArgument &&
  (message === undefined || error.statusMessage === message);

/** Answers each call with its request's message, and records each REQUEST in `requests`. */
function echoing(requests) {
  return async (stream) => {
    requests.push(await stream.readRequest());
    const { message } = await stream.readMessage(EchoRequestSchema);
    await stream.writeMessage(EchoResponseSchema, { message });
    await stream.writeStatus(Code.Ok, "", {});
    await stream.finish();
  };
}

test("a priority defaults urgency to 3 and incremental to false, and refuses what is not one", () => {
  assert.equal(checkPriority(undefined), undefined);
  assert.equal(checkPriority(null), undefined);
  assert.deepEqual(checkPriority({}), { urgency: 3, incremental: false });
  assert.deepEqual(checkPriority({ urgency: 0, incremental: true }), {
    urgency: 0,
    incremental: true,
  });
  assert.deepEqual(checkPriority({ urgency: 12 }), { urgency: 7, incremental: false });
  for (const invalid of [
    { urgency: -1 },
    { urgency: 1.5 },
    { urgency: "1" },
    { incremental: 1 },
    3,
  ]) {
    assert.throws(() => checkPriority(invalid), isInvalid(), JSON.stringify(invalid));
  }
});

test("send orders put each urgency in a band, non-incremental calls above it in order", () => {
  const transport = {};
  assert.equal(sendOrder(transport, { urgency: 3, incremental: true }), 0);
  assert.equal(sendOrder(transport, { urgency: 6, incremental: true }), -3 * Band);
  assert.equal(sendOrder(transport, { urgency: 0, incremental: true }), 3 * Band);
  const first = sendOrder(transport, { urgency: 3, incremental: false });
  const second = sendOrder(transport, { urgency: 3, incremental: false });
  assert.equal(first, Band - 1);
  assert.equal(second, Band - 2);
  // Every non-incremental call stays inside its band, above its incremental calls and below the
  // next urgency's.
  assert.ok(sendOrder(transport, { urgency: 7, incremental: false }) < -3 * Band);
  // Each transport keeps a sequence of its own.
  assert.equal(sendOrder({}, { urgency: 3, incremental: false }), Band - 1);
});

test("a method's trevrpc.method option gives its calls a default priority", () => {
  const [background, incremental, unmarked] = Prioritized.methods.map(methodSettings);
  assert.deepEqual(background.priority, { urgency: 6, incremental: false });
  assert.deepEqual(incremental.priority, { urgency: 3, incremental: true });
  assert.equal(unmarked.priority, undefined);
  assert.throws(
    () => createClient(UrgencyAboveSeven, fakeTransport(echoing([]))),
    isInvalid("methods.v1.UrgencyAboveSeven.Unary: priority urgency 8 is above 7"),
  );
});

test("a call's priority goes in its REQUEST and its stream's sendOrder, over the method's", async () => {
  const requests = [];
  const transport = fakeTransport(echoing(requests));
  const client = createClient(Prioritized, transport);
  assert.equal((await client.background({ message: "a" })).message, "a");
  await client.background({ message: "b" }, { priority: { urgency: 0, incremental: true } });
  await client.unmarked({ message: "c" });
  await client.unmarked({ message: "d" }, { priority: { urgency: 5 } });
  await transport.settled();
  assert.deepEqual(
    requests.map((request) => request.priority),
    [
      { urgency: 6, incremental: false },
      { urgency: 0, incremental: true },
      undefined,
      { urgency: 5, incremental: false },
    ],
  );
  assert.deepEqual(transport.streamOptions, [
    { sendOrder: -3 * Band + Band - 1 },
    { sendOrder: 3 * Band },
    undefined,
    { sendOrder: -2 * Band + Band - 2 },
  ]);
});

test("client defaults set a priority, and an invalid one fails the call before it opens", async () => {
  const requests = [];
  const transport = fakeTransport(echoing(requests));
  const client = createClient(Prioritized, transport, { priority: { urgency: 1 } });
  await client.background({ message: "a" });
  await assert.rejects(
    client.unmarked({ message: "b" }, { priority: { urgency: -1 } }),
    isInvalid("priority urgency must be an integer from 0 to 7"),
  );
  await transport.settled();
  assert.deepEqual(
    requests.map((request) => request.priority),
    [{ urgency: 1, incremental: false }],
  );
  assert.equal(transport.opened, 1);
});
