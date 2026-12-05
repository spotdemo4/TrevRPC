// The order SendScheduler gives streams, which the session sends in.
import assert from "node:assert/strict";
import test from "node:test";

import { SendScheduler } from "../src/scheduler.js";

const stream = (name, sendOrder = 0) => ({ name, sendOrder, scheduled: undefined });
const all = () => true;

/** The names of the streams in turn order, taking every stream's turn once more each time. */
function turns(scheduler, count, canSend = all) {
  const order = [];
  for (let i = 0; i < count; i += 1) {
    const next = scheduler.next(canSend);
    if (next === undefined) {
      break;
    }
    order.push(next.name);
    scheduler.rotate(next);
  }
  return order;
}

test("streams of one send order take turns, in the order they were queued", () => {
  const scheduler = new SendScheduler();
  for (const name of ["a", "b", "c"]) {
    scheduler.add(stream(name));
  }
  assert.deepEqual(turns(scheduler, 6), ["a", "b", "c", "a", "b", "c"]);
});

test("a stream shares its send order only while another of it is queued", () => {
  const scheduler = new SendScheduler();
  const a = stream("a");
  const b = stream("b");
  const high = stream("high", 1);
  assert.equal(scheduler.shared(a), false);
  scheduler.add(a);
  scheduler.add(high);
  assert.equal(scheduler.shared(a), false);
  scheduler.add(b);
  assert.equal(scheduler.shared(a), true);
  assert.equal(scheduler.shared(high), false);
  scheduler.remove(b);
  assert.equal(scheduler.shared(a), false);
});

test("a higher send order goes first, and negative ones last", () => {
  const scheduler = new SendScheduler();
  scheduler.add(stream("low", -3));
  scheduler.add(stream("default"));
  scheduler.add(stream("high", 5));
  assert.deepEqual(turns(scheduler, 2), ["high", "high"]);
  const high = scheduler.next(all);
  scheduler.remove(high);
  assert.equal(high.scheduled, undefined);
  assert.deepEqual(turns(scheduler, 1), ["default"]);
});

test("streams that may not send are passed over for the next that may", () => {
  const scheduler = new SendScheduler();
  const blocked = stream("blocked", 1);
  scheduler.add(blocked);
  scheduler.add(stream("open"));
  assert.deepEqual(
    turns(scheduler, 2, (s) => s !== blocked),
    ["open", "open"],
  );
  assert.equal(
    scheduler.next(() => false),
    undefined,
  );
});

test("a stream queued twice is queued once, and a removed one leaves an empty scheduler", () => {
  const scheduler = new SendScheduler();
  const only = stream("only");
  scheduler.add(only);
  scheduler.add(only);
  assert.deepEqual(turns(scheduler, 2), ["only", "only"]);
  scheduler.remove(only);
  scheduler.remove(only);
  assert.equal(scheduler.empty, true);
});

test("reordering moves a queued stream behind those of its new send order", () => {
  const scheduler = new SendScheduler();
  const a = stream("a");
  const b = stream("b", 1);
  const c = stream("c", 1);
  for (const s of [a, b, c]) {
    scheduler.add(s);
  }
  scheduler.reorder(a, 1);
  assert.deepEqual(turns(scheduler, 3), ["b", "c", "a"]);
  scheduler.reorder(b, 1);
  assert.equal(b.sendOrder, 1);
  // A stream that is not queued keeps its new send order for when it is.
  const d = stream("d");
  scheduler.reorder(d, 9);
  assert.equal(d.scheduled, undefined);
  scheduler.add(d);
  assert.deepEqual(turns(scheduler, 1), ["d"]);
});
