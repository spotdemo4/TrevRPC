// MessageStreamIntake and MessageStreamSender on their own, with the streams of the call and the
// session faked down to what they touch. The end-to-end behaviour is in message-streams.test.js.
import assert from "node:assert/strict";
import test from "node:test";
import { inspect } from "node:util";

import { FrameType } from "../src/framing.js";
import { checkMessageOptions, supersedeSelection } from "../src/message-options.js";
import { MessageStreamIntake, MessageStreamLimit } from "../src/message-stream-intake.js";
import { MessageStreamSender } from "../src/message-stream-sender.js";
import { Code, internal, resourceExhausted } from "../src/status.js";
import { deferred, isPending, turn } from "./support.js";

/** A message stream of the intake: its reader, which records stops, and what readMessage() gives. */
function incoming(id) {
  const read = deferred();
  const stops = [];
  return {
    id,
    stops,
    reader: { cancel: async (reason) => stops.push(reason) },
    stream: { readMessage: () => read.promise },
    /** Ends the stream with a message. */
    message: (payload = new Uint8Array(1)) =>
      read.resolve({ kind: "message", frame: { type: FrameType.Message, payload } }),
    reset: (error) => read.reject(error),
    invalid: (reason) => read.resolve({ kind: "invalid", reason }),
  };
}

/** An intake whose sink takes messages while `room.open`, and records failures. */
function intakeWith({ inflate = ({ payload }) => payload } = {}) {
  const failures = [];
  const taken = [];
  const room = { open: true };
  const intake = new MessageStreamIntake({
    inflate,
    maxFrameSize: 1000,
    fail: (error) => failures.push(error),
  });
  intake.connect({
    stream: (payload) => {
      if (room.open) {
        taken.push(payload);
      }
      return room.open;
    },
  });
  return { intake, failures, taken, room };
}

const start = (intake, streams) => streams.map((s) => void intake.receive(s.reader, s.stream));

test("the intake hands over the messages of streams that end, and counts them", async () => {
  const { intake, taken } = intakeWith();
  const [a, b] = [incoming(1), incoming(2)];
  start(intake, [a, b]);
  b.message(Uint8Array.of(2));
  a.message(Uint8Array.of(1));
  await turn();
  assert.deepEqual(
    taken.map((p) => p[0]),
    [2, 1],
  );
  assert.equal(intake.counted, 2);
  assert.equal(a.stops.length + b.stops.length, 0);
});

test("the intake reads 16 streams, the rest wait unread for a permit and are stopped at the end", async () => {
  const { intake, room, taken } = intakeWith();
  room.open = false;
  const streams = Array.from({ length: MessageStreamLimit + 2 }, (_, id) => incoming(id));
  start(intake, streams);
  for (const stream of streams.slice(0, MessageStreamLimit)) {
    stream.message();
  }
  await turn();
  // All 16 messages wait for the call; no permit is free for the 17th.
  assert.equal(taken.length, 0);
  room.open = true;
  intake.drain();
  await turn();
  assert.equal(taken.length, MessageStreamLimit);
  assert.equal(intake.counted, MessageStreamLimit);
  intake.end();
  await turn();
  // The 17th stream took the permit of the first message the call took; the 18th still waits.
  assert.equal(streams[MessageStreamLimit].stops.length, 1, "the stream being read is stopped");
  assert.equal(streams[MessageStreamLimit + 1].stops.length, 1, "the one still waiting is stopped");
});

test("a stream whose permit arrives as the direction ends is stopped", async () => {
  const { intake, room } = intakeWith();
  room.open = false;
  const streams = Array.from({ length: MessageStreamLimit + 1 }, (_, id) => incoming(id));
  start(intake, streams);
  for (const stream of streams.slice(0, MessageStreamLimit)) {
    stream.message();
  }
  await turn();
  const waiting = streams[MessageStreamLimit];
  assert.equal(waiting.stops.length, 0);
  // The call takes a message, which hands a permit to the waiting stream, and closes at once.
  room.open = true;
  intake.drain();
  intake.end();
  await turn();
  assert.equal(waiting.stops.length, 1, "the stream that was handed a permit is not leaked");
});

test("a stream that arrives after the direction ended is stopped", async () => {
  const { intake } = intakeWith();
  intake.end();
  const late = incoming(1);
  start(intake, [late]);
  await turn();
  assert.equal(late.stops.length, 1);
  intake.end();
});

test("the intake fails the call for a malformed stream and a limit, and drops a reset stream", async () => {
  const { intake, failures, taken } = intakeWith();
  const [malformed, limit, reset, good] = [1, 2, 3, 4].map(incoming);
  start(intake, [malformed, limit, reset, good]);
  malformed.invalid("no message");
  limit.reset(resourceExhausted("too big"));
  reset.reset(new Error("reset by the peer"));
  good.message();
  await turn();
  assert.equal(failures.length, 2);
  assert.equal(failures[0].code, Code.Internal);
  assert.equal(failures[1].code, Code.ResourceExhausted);
  assert.equal(malformed.stops.length, 1);
  assert.equal(reset.stops.length, 0, "a reset stream is dropped silently");
  assert.equal(taken.length, 1);
});

test("a message that does not inflate fails the call", async () => {
  const { intake, failures } = intakeWith({
    inflate: () => {
      throw internal("bad compression");
    },
  });
  const stream = incoming(1);
  start(intake, [stream]);
  stream.message();
  await turn();
  assert.equal(failures.length, 1);
  assert.equal(stream.stops.length, 1);
});

test("waiting for a count ends when it is reached, on abort, and at the end of the direction", async () => {
  const { intake } = intakeWith();
  const controller = new AbortController();
  const reached = intake.waitForCount(1, controller.signal);
  const aborted = intake.waitForCount(5, controller.signal);
  const ended = intake.waitForCount(5, new AbortController().signal);
  const stream = incoming(1);
  start(intake, [stream]);
  stream.message();
  assert.equal(await reached, true);
  controller.abort();
  assert.equal(await aborted, false);
  intake.end();
  assert.equal(await ended, false);
});

test("a wait for a count fails the call when the session ended before it began, and at once", async () => {
  const { intake, failures } = intakeWith();
  intake.sessionClosed();
  assert.equal(failures.length, 0, "nobody waits yet");
  assert.equal(await intake.waitForCount(2, new AbortController().signal), false);
  assert.equal(failures.length, 1);
  assert.equal(failures[0].code, Code.Unavailable);

  // A wait that has what it needs does not fail.
  const other = intakeWith();
  const stream = incoming(1);
  start(other.intake, [stream]);
  stream.message();
  await turn();
  other.intake.sessionClosed();
  assert.equal(await other.intake.waitForCount(1, new AbortController().signal), true);
  assert.equal(other.failures.length, 0);
});

test("a session that ends during a wait fails the call", async () => {
  const { intake, failures } = intakeWith();
  const waiting = intake.waitForCount(2, new AbortController().signal);
  intake.sessionClosed();
  assert.equal(failures.length, 1);
  assert.equal(failures[0].code, Code.Unavailable);
  intake.end();
  assert.equal(await waiting, false);
});

// The sender.

/** A sender over fake streams: `opened` has each opened stream with what it was written. */
function senderWith() {
  const opened = [];
  const failures = [];
  const gate = { opening: /** @type {Promise<unknown> | undefined} */ (undefined) };
  const sender = new MessageStreamSender({
    open: async (_signal, stale, urgency) => {
      if (gate.opening !== undefined) {
        await gate.opening;
      }
      if (stale()) {
        return undefined;
      }
      const write = deferred();
      const record = { chunks: [], closed: false, aborts: [], write, urgency };
      opened.push(record);
      return new WritableStream({
        async write(chunk, controller) {
          // A reset takes effect at once, as it does on a stream blocked by flow control.
          const aborted = new Promise((resolve) =>
            controller.signal.addEventListener("abort", resolve, { once: true }),
          );
          await Promise.race([write.promise, aborted]);
          if (!controller.signal.aborted) {
            record.chunks.push(chunk);
          }
        },
        close() {
          record.closed = true;
        },
        abort(reason) {
          record.aborts.push(reason);
        },
      });
    },
    fail: (error) => failures.push(error),
  });
  return { sender, opened, failures, gate };
}

const bytes = (...values) => Uint8Array.from(values);
const signal = () => new AbortController().signal;

test("the sender writes each message on a stream of its own and counts the ended streams", async () => {
  const { sender, opened } = senderWith();
  for (const record of [bytes(1), bytes(2)]) {
    await sender.send(record, signal());
  }
  await turn();
  for (const record of opened) {
    record.write.resolve();
  }
  await sender.finish(signal());
  assert.deepEqual(
    opened.map((record) => [record.chunks[0][0], record.closed]),
    [
      [1, true],
      [2, true],
    ],
  );
  assert.equal(sender.count, 2);
});

test("the sender waits for a slot beyond 16 open streams, and for the abort", async () => {
  const { sender, opened } = senderWith();
  for (let index = 0; index < MessageStreamLimit; index += 1) {
    await sender.send(bytes(index), signal());
  }
  const controller = new AbortController();
  const waiting = sender.send(bytes(99), controller.signal);
  waiting.catch(() => {});
  assert.equal(await isPending(waiting), true);
  opened[0].write.resolve();
  await waiting;
  await turn();
  assert.equal(opened.length, MessageStreamLimit + 1);

  const blocked = sender.send(bytes(100), controller.signal);
  const aborted = assert.rejects(blocked, (reason) => reason === controller.signal.reason);
  controller.abort(new Error("cancelled"));
  await aborted;
});

test("supersede resets the streams still being written, and drops the messages waiting for a slot", async () => {
  const { sender, opened } = senderWith();
  for (let index = 0; index < MessageStreamLimit; index += 1) {
    await sender.send(bytes(index), signal());
  }
  const waiting = sender.send(bytes(99), signal());
  await turn();
  sender.supersede();
  await waiting;
  await turn();
  assert.equal(opened.length, MessageStreamLimit, "no stream was opened for the dropped message");
  assert.ok(opened.every((record) => record.aborts.length === 1 && !record.closed));
  // A message after the supersede is sent on a stream of its own, and the reset ones are not counted.
  await sender.send(bytes(7), signal());
  await turn();
  assert.equal(opened.length, MessageStreamLimit + 1);
  opened[MessageStreamLimit].write.resolve();
  await sender.finish(signal());
  assert.equal(sender.count, 1);
  assert.equal(opened[MessageStreamLimit].closed, true);
});

/** Sends one message per entry of `tags` ({ group, layer }), each on a stream that stays unfinished. */
async function sendTagged(sender, tags) {
  for (const [index, tag] of tags.entries()) {
    await sender.send(bytes(index), signal(), checkMessageOptions(tag));
  }
  await turn();
}

/** The indexes of the streams in `opened` that were reset, once the resets went through. */
async function resetOnes(opened) {
  await turn(5);
  return opened.flatMap((record, index) => (record.aborts.length === 1 ? [index] : []));
}

test("supersede by group resets only the streams of the groups below it", async () => {
  const { sender, opened } = senderWith();
  await sendTagged(sender, [{ group: 1 }, { group: 2 }, { group: 1, layer: 3 }, { group: 3 }]);
  assert.equal(opened.length, 4);
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  assert.deepEqual(await resetOnes(opened), [0, 2]);
  for (const index of [1, 3]) {
    opened[index].write.resolve();
  }
  await sender.finish(signal());
  assert.equal(sender.count, 2, "the streams that were spared are counted");
  assert.deepEqual(
    [1, 3].map((index) => opened[index].closed),
    [true, true],
  );
});

test("supersede by layer resets the streams of the layer and above in every group", async () => {
  const { sender, opened } = senderWith();
  await sendTagged(sender, [
    { group: 1, layer: 0 },
    { group: 1, layer: 1 },
    { group: 2, layer: 2 },
    { group: 2, layer: 0 },
    {},
  ]);
  sender.supersede(supersedeSelection([{ fromLayer: 1 }]));
  assert.deepEqual(await resetOnes(opened), [1, 2]);
});

test("supersede by layer 0 selects everything, and without filters too", async () => {
  for (const filters of [[{ fromLayer: 0 }], []]) {
    const { sender, opened } = senderWith();
    await sendTagged(sender, [{ group: 5, layer: 0 }, {}, { group: 1, layer: 255 }]);
    sender.supersede(supersedeSelection(filters));
    assert.deepEqual(await resetOnes(opened), [0, 1, 2]);
  }
});

test("a supersede with several filters resets what any of them selects", async () => {
  const { sender, opened } = senderWith();
  await sendTagged(sender, [
    { group: 1, layer: 0 },
    { group: 2, layer: 2 },
    { group: 2, layer: 0 },
    { group: 3, layer: 1 },
  ]);
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }, { fromLayer: 2 }]));
  assert.deepEqual(await resetOnes(opened), [0, 1]);
});

test("a supersede by tag drops only the selected messages that wait for a slot", async () => {
  const { sender, opened } = senderWith();
  for (let index = 0; index < MessageStreamLimit; index += 1) {
    await sender.send(bytes(index), signal(), checkMessageOptions({ group: 1 }));
  }
  const old = sender.send(bytes(90), signal(), checkMessageOptions({ group: 1 }));
  const fresh = sender.send(bytes(91), signal(), checkMessageOptions({ group: 2 }));
  await turn();
  assert.equal(await isPending(old), true);
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  await old;
  assert.equal((await resetOnes(opened)).length, MessageStreamLimit);
  // The reset streams free their slots, and the spared message gets one; the dropped one gets none.
  await fresh;
  await turn();
  assert.equal(opened.length, MessageStreamLimit + 1);
  opened[MessageStreamLimit].write.resolve();
  await sender.finish(signal());
  assert.equal(sender.count, 1);
});

test("a supersede by tag leaves a stream alone that is still opening and is not selected", async () => {
  const { sender, opened, gate } = senderWith();
  const opening = deferred();
  gate.opening = opening.promise;
  await sender.send(bytes(1), signal(), checkMessageOptions({ group: 1 }));
  await sender.send(bytes(2), signal(), checkMessageOptions({ group: 2 }));
  await turn();
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  opening.resolve();
  await turn(5);
  assert.equal(opened.length, 1, "only the stream of the spared message was made");
  opened[0].write.resolve();
  await sender.finish(signal());
  assert.equal(sender.count, 1);
});

test("a stream whose FIN is on its way is left alone by a supersede by tag", async () => {
  const { sender, opened } = senderWith();
  await sender.send(bytes(1), signal(), checkMessageOptions({ group: 1 }));
  await turn();
  opened[0].write.resolve();
  await turn(5);
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  assert.deepEqual(opened[0].aborts, []);
  await sender.finish(signal());
  assert.equal(sender.count, 1);
});

test("a supersede by group drops the messages of the older groups the sender takes after it", async () => {
  const { sender, opened } = senderWith();
  sender.supersede(supersedeSelection([{ beforeGroup: 3 }]));
  // A lower beforeGroup, a layer filter and a supersede without filters leave the floor at 3.
  sender.supersede(supersedeSelection([{ beforeGroup: 1 }]));
  sender.supersede(supersedeSelection([{ fromLayer: 0 }]));
  sender.supersede(supersedeSelection([]));
  sender.supersede();
  const tags = [{ group: 2 }, undefined, { group: 3 }, { group: 2, layer: 1 }, { group: 4 }];
  for (const [index, tag] of tags.entries()) {
    // Dropping a message is not an error: the send resolves like one that was sent.
    await sender.send(bytes(index), signal(), checkMessageOptions(tag));
  }
  await turn(5);
  assert.equal(opened.length, 2, "only groups 3 and 4 got a stream");
  assert.deepEqual(
    opened.map((record) => record.aborts.length),
    [0, 0],
  );
  for (const record of opened) {
    record.write.resolve();
  }
  await sender.finish(signal());
  assert.equal(sender.count, 2);
});

test("a supersede by layer, or without filters, does not set the group floor", async () => {
  for (const filters of [[{ fromLayer: 1 }], [{ fromLayer: 0 }], []]) {
    const { sender, opened } = senderWith();
    sender.supersede(supersedeSelection(filters));
    await sender.send(bytes(1), signal(), checkMessageOptions({ group: 1 }));
    await sender.send(bytes(2), signal());
    await turn(5);
    assert.equal(opened.length, 2, JSON.stringify(filters));
    for (const record of opened) {
      record.write.resolve();
    }
    await sender.finish(signal());
    assert.equal(sender.count, 2);
  }
});

test("a message dropped for its group takes no slot", async () => {
  const { sender, opened } = senderWith();
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  for (let index = 0; index < MessageStreamLimit; index += 1) {
    await sender.send(bytes(index), signal(), checkMessageOptions({ group: 2 }));
  }
  // The slots are all taken, but a message of an older group does not wait for one.
  await sender.send(bytes(90), signal(), checkMessageOptions({ group: 1 }));
  await turn(5);
  assert.equal(opened.length, MessageStreamLimit);
});

test("a message waiting for a slot is dropped when a supersede raises the floor past it", async () => {
  const { sender, opened } = senderWith();
  for (let index = 0; index < MessageStreamLimit; index += 1) {
    await sender.send(bytes(index), signal(), checkMessageOptions({ group: 2 }));
  }
  const waiting = sender.send(bytes(90), signal(), checkMessageOptions({ group: 3 }));
  await turn();
  assert.equal(await isPending(waiting), true);
  // Group 2 is abandoned, which frees its slots, but the waiting message is of group 3, and the
  // floor rises to 4 first, so it must not get a stream.
  sender.supersede(supersedeSelection([{ beforeGroup: 4 }]));
  await waiting;
  await turn(5);
  assert.equal(opened.length, MessageStreamLimit, "the waiting message got no stream");
  assert.equal((await resetOnes(opened)).length, MessageStreamLimit);
  await sender.finish(signal());
  assert.equal(sender.count, 0);
});

test("a message whose stream is opening when a supersede raises the floor past it makes none", async () => {
  const { sender, opened, gate } = senderWith();
  const opening = deferred();
  gate.opening = opening.promise;
  await sender.send(bytes(1), signal(), checkMessageOptions({ group: 1 }));
  await turn();
  sender.supersede(supersedeSelection([{ beforeGroup: 2 }]));
  opening.resolve();
  await turn(5);
  assert.equal(opened.length, 0);
  await sender.finish(signal());
  assert.equal(sender.count, 0);
});

test("the sender opens each stream with the urgency of its message, if it has one", async () => {
  const { sender, opened } = senderWith();
  await sender.send(bytes(1), signal(), checkMessageOptions({ urgency: 2 }));
  await sender.send(bytes(2), signal(), checkMessageOptions({ group: 1 }));
  await sender.send(bytes(3), signal(), undefined);
  await sender.send(bytes(4), signal(), checkMessageOptions({ urgency: 0 }));
  await turn();
  for (const record of opened) {
    record.write.resolve();
  }
  await sender.finish(signal());
  assert.deepEqual(
    opened.map((record) => record.urgency),
    [2, undefined, undefined, 0],
  );
});

test("an urgency is a message option of its own: an integer, 7 at most, and no tag by itself", () => {
  assert.deepEqual(checkMessageOptions({ urgency: 0 }), { group: 0, layer: 0, urgency: 0 });
  assert.deepEqual(checkMessageOptions({ group: 2, urgency: 5 }), {
    group: 2,
    layer: 0,
    urgency: 5,
  });
  // Larger urgencies count as 7, as a call priority's do.
  assert.deepEqual(checkMessageOptions({ urgency: 8 }), { group: 0, layer: 0, urgency: 7 });
  assert.deepEqual(checkMessageOptions({ urgency: 2 ** 40 }), { group: 0, layer: 0, urgency: 7 });
  // Left out, or undefined or null, it is the call's priority.
  assert.equal(checkMessageOptions({ urgency: undefined }), undefined);
  assert.equal(checkMessageOptions({ urgency: null }), undefined);
  assert.deepEqual(checkMessageOptions({ layer: 1, urgency: undefined }), { group: 0, layer: 1 });
  assert.throws(() => checkMessageOptions({ urgency: -1 }), RangeError);
  for (const bad of [1.5, "1", NaN, Infinity, 1n, true]) {
    assert.throws(() => checkMessageOptions({ urgency: bad }), TypeError, inspect(bad));
  }
});

test("message options and supersede filters are checked", () => {
  assert.equal(checkMessageOptions(undefined), undefined);
  assert.equal(checkMessageOptions(null), undefined);
  assert.equal(checkMessageOptions({}), undefined);
  assert.equal(checkMessageOptions({ group: 0, layer: 0 }), undefined);
  assert.deepEqual(checkMessageOptions({ layer: 255 }), { group: 0, layer: 255 });
  assert.deepEqual(checkMessageOptions({ group: Number.MAX_SAFE_INTEGER }), {
    group: Number.MAX_SAFE_INTEGER,
    layer: 0,
  });
  for (const bad of [{ group: -1 }, { group: 2 ** 53 }, { layer: 256 }, { layer: -1 }]) {
    assert.throws(() => checkMessageOptions(bad), RangeError, JSON.stringify(bad));
  }
  for (const bad of ["1", 1, { group: 1.5 }, { layer: "1" }, { group: NaN }, { group: 1n }]) {
    assert.throws(() => checkMessageOptions(bad), TypeError, inspect(bad));
  }
  assert.throws(() => supersedeSelection([{ beforeGroup: -1 }]), RangeError);
  assert.throws(() => supersedeSelection([{ fromLayer: 256 }]), RangeError);
  assert.throws(() => supersedeSelection([{ fromLayer: 1.5 }]), TypeError);
  assert.throws(() => supersedeSelection([{}]), TypeError);
  assert.throws(() => supersedeSelection([{ group: 2 }]), TypeError);
  assert.throws(() => supersedeSelection([{ beforeGroup: 1, fromLayer: 1 }]), TypeError);
  assert.throws(() => supersedeSelection([2]), TypeError);
  assert.throws(() => supersedeSelection([null]), TypeError);
});

test("supersede between the opening of a stream and its use resets it without a message", async () => {
  const { sender, opened, gate } = senderWith();
  const opening = deferred();
  gate.opening = opening.promise;
  await sender.send(bytes(1), signal());
  await turn();
  sender.supersede();
  opening.resolve();
  await turn(5);
  assert.equal(opened.length, 0, "the stale opening is dropped before it makes a stream");
  await sender.finish(signal());
  assert.equal(sender.count, 0);
});

test("a stream whose FIN is on its way is left alone by supersede and counted", async () => {
  const { sender, opened } = senderWith();
  await sender.send(bytes(1), signal());
  await turn();
  opened[0].write.resolve();
  await turn(5);
  sender.supersede();
  assert.deepEqual(opened[0].aborts, []);
  await sender.finish(signal());
  assert.equal(opened[0].closed, true);
  assert.equal(sender.count, 1);
});

test("the sender opens nothing after finish() and close(), and close() abandons the streams being written", async () => {
  const { sender, opened } = senderWith();
  await sender.send(bytes(1), signal());
  await turn();
  const finishing = sender.finish(signal());
  await sender.send(bytes(2), signal());
  assert.equal(await isPending(finishing), true, "finish waits for the stream still being written");
  sender.close();
  await finishing;
  assert.equal(opened.length, 1);
  assert.equal(opened[0].aborts.length, 1);
  assert.equal(sender.count, 0);
});

test("a stream that cannot be opened fails the call, unless the call ended", async () => {
  const failures = [];
  const sender = new MessageStreamSender({
    open: async () => {
      throw new Error("session gone");
    },
    fail: (error) => failures.push(error),
  });
  await sender.send(bytes(1), signal());
  await turn();
  assert.equal(failures.length, 1);
  assert.equal(failures[0].message, "session gone");
  await sender.finish(signal());
  assert.equal(sender.count, 0);
});
