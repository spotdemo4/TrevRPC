import { describe, expect, it } from "vitest";

import { Link, type LinkOptions } from "./link";
import { World } from "./world";

/** A link that records when each message is delivered, by id. */
function recordingLink<T = undefined>(options: Omit<LinkOptions<T>, "onDeliver">) {
  const deliveries: [id: number, at: number][] = [];
  const link = new Link<T>({
    ...options,
    onDeliver: (message, link) => deliveries.push([message.id, link.now]),
  });
  return { link, deliveries };
}

describe("Link", () => {
  it("lets one message at a time enter, at its bandwidth", () => {
    const { link, deliveries } = recordingLink({ latency: 1, bandwidth: 100 });
    for (let i = 0; i < 3; i++) link.send({ data: undefined, size: 50 });

    link.advance(10);

    expect(deliveries).toEqual([
      [0, 1],
      [1, 1.5],
      [2, 2],
    ]);
  });

  it("gives the same results whatever steps the clock moves in", () => {
    const run = (step: number) => {
      const { link, deliveries } = recordingLink({
        latency: 0.7,
        bandwidth: 30,
        lossAt: (message) => (message.id % 3 === 2 ? 0.4 : null),
      });
      for (let i = 0; i < 8; i++) link.send({ data: undefined, size: 10 });
      for (let t = 0; t < 10; t += step) link.advance(step);
      return deliveries.map(([id, at]) => [id, Math.round(at * 1e9) / 1e9]);
    };

    expect(run(1 / 60)).toEqual(run(1 / 7));
  });

  it("loses a message where lossAt says, for good, and tells onLose", () => {
    const losses: [number, number][] = [];
    const { link, deliveries } = recordingLink({
      latency: 2,
      lossAt: (message) => (message.id === 0 ? 0.1 : null),
      onLose: (message, link) => losses.push([message.id, link.now]),
    });
    link.send({ data: undefined });
    link.send({ data: undefined });

    link.advance(0.19);
    expect(link.lost).toBe(0);
    link.advance(0.02);
    expect(link.lost).toBe(1);
    expect(losses).toEqual([[0, 0.2]]);
    expect(link.effects.map((effect) => [effect.kind, effect.progress])).toEqual([["lost", 0.1]]);

    link.advance(5);
    expect(deliveries.map(([id]) => id)).toEqual([1]);
    expect(link.queue).toEqual([]);
  });

  it("drops superseded messages from the queue", () => {
    const { link, deliveries } = recordingLink<number>({ latency: 1, bandwidth: 1 });
    for (let frame = 0; frame < 4; frame++) link.send({ data: frame });

    // Once frame 0 is on the link, 1 and 2 are stale when 4 is ready.
    link.advance(0.1);
    expect(link.supersede((message) => message.data < 3)).toBe(2);
    expect(link.effects.map((effect) => [effect.kind, effect.progress])).toEqual([
      ["dropped", -1],
      ["dropped", -2],
    ]);
    link.send({ data: 4 });
    link.advance(10);

    expect(deliveries.map(([id]) => id)).toEqual([0, 3, 4]);
    expect(link.dropped).toBe(2);
  });

  it("forgets effects after they linger", () => {
    const link = new Link({ latency: 1, linger: 0.5 });
    link.send({ data: undefined });

    link.advance(1.2);
    expect(link.effects.map((effect) => effect.kind)).toEqual(["delivered"]);
    link.advance(0.4);
    expect(link.effects).toEqual([]);
  });
});

describe("World", () => {
  it("runs tasks at their time with the links moved on to it", () => {
    const world = new World();
    const sent: number[] = [];
    const link = world.link({ latency: 1 });
    world.every(0.25, () => {
      sent.push(link.send({ data: undefined }).sentAt);
      return sent.length < 4;
    });

    world.advance(0.1);
    world.advance(2);

    expect(sent).toEqual([0, 0.25, 0.5, 0.75]);
    expect(link.delivered).toBe(4);
  });

  it("answers a delivered request at the time it arrives", () => {
    const world = new World();
    const answered: number[] = [];
    const response = world.link({
      latency: 1,
      onDeliver: (_, link) => answered.push(link.now),
    });
    const request = world.link({
      latency: 1,
      onDeliver: () => response.send({ data: undefined }),
    });
    request.send({ data: undefined });

    world.advance(5);

    expect(answered).toEqual([2]);
  });
});
