import { describe, expect, it } from "vitest";

import { HoldLine, type HoldLineOptions } from "./hold";

/** A line of two streams sending a message a second each, which loses message 2 halfway. */
function line(scope: HoldLineOptions["scope"]) {
  return new HoldLine({
    latency: 10,
    streams: 2,
    rate: 2,
    scope,
    lossAt: (id) => (id === 2 ? 0.5 : null),
    resendDelay: 3,
  });
}

function run(hold: HoldLine, seconds: number) {
  for (let t = 0; t < seconds - 1e-9; t += 0.01) hold.advance(0.01);
}

describe("HoldLine", () => {
  it("sends the streams in turn, evenly spaced", () => {
    const hold = line("none");
    run(hold, 2.05);

    expect(hold.balls.map((ball) => [ball.id, ball.stream])).toEqual([
      [0, 1],
      [1, 0],
      [2, 1],
      [3, 0],
    ]);
    const positions = hold.balls.map((ball) => ball.at);
    expect(positions[0]! - positions[1]!).toBeCloseTo(0.05);
  });

  it("holds every message behind a loss on a connection, and its sender, until the resend", () => {
    // Message 2 leaves at 1.5 s and is lost halfway across at 6.5 s; its resend is due at 9.5 s.
    const hold = line("connection");
    run(hold, 6.7);

    expect(hold.holes.map((hole) => hole.id)).toEqual([2]);
    const behind = hold.balls.filter((ball) => ball.at < 0.5);
    expect(behind.length).toBeGreaterThan(0);
    expect(behind.every((ball) => ball.held)).toBe(true);
    expect(hold.balls.filter((ball) => ball.at > 0.5).every((ball) => !ball.held)).toBe(true);
    const sent = hold.balls.length;
    const positions = behind.map((ball) => ball.at);

    run(hold, 2);
    expect(hold.balls.length).toBe(sent);
    expect(hold.balls.filter((ball) => ball.at < 0.5).map((ball) => ball.at)).toEqual(positions);

    run(hold, 1.5);
    expect(hold.holes).toEqual([]);
    expect(hold.balls.some((ball) => ball.id === 2 && ball.resent)).toBe(true);
    expect(hold.balls.every((ball) => !ball.held)).toBe(true);
  });

  it("holds only the lost message's own stream on a stream", () => {
    const hold = line("stream");
    run(hold, 7.5);

    const lostStream = hold.holes[0]!.stream;
    for (const ball of hold.balls.filter((ball) => ball.at < 0.5)) {
      expect(ball.held).toBe(ball.stream === lostStream);
    }
  });

  it("holds nothing and resends nothing for datagrams", () => {
    const hold = line("none");
    run(hold, 20);

    expect(hold.holes).toEqual([]);
    expect(hold.balls.some((ball) => ball.held || ball.id === 2)).toBe(false);
    expect(hold.delivered).toBeGreaterThan(0);
  });
});
