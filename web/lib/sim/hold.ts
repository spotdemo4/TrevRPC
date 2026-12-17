/**
 * What a lost message holds up until it is resent.
 *
 * - `connection`: every message behind it, from every stream, as one TCP byte stream does to
 *   gRPC's and Connect's calls.
 * - `stream`: the messages behind it on its own stream, as a QUIC stream does.
 * - `none`: nothing, and it is never resent, as with datagrams.
 */
export type HoldScope = "connection" | "stream" | "none";

export type HoldLineOptions = {
  /** Seconds a message takes to cross, from 0 to 1. */
  latency: number;
  /** How many streams messages are spread over, in turn. */
  streams: number;
  /** Messages a second sent over all the streams together. */
  rate: number;
  scope: HoldScope;
  /** Where along the line, from 0 to 1, a message is lost, or null when it gets through. */
  lossAt: (id: number) => number | null;
  /** Seconds between a loss and the message's resend reaching where it was lost. */
  resendDelay: number;
};

export type HeldBall = {
  readonly id: number;
  readonly stream: number;
  /** How far along the line it is, from 0 to 1. */
  at: number;
  /** Whether this is a resend of a lost message. */
  readonly resent: boolean;
  /** Whether a lost message ahead of it holds it up. */
  held: boolean;
};

/** Where a lost message was, which holds up what is behind it until the resend fills it. */
export type Hole = {
  readonly id: number;
  readonly stream: number;
  readonly at: number;
  readonly since: number;
};

/** A message lost where and when it was. */
export type Loss = { readonly stream: number; readonly at: number; readonly time: number };

/**
 * Messages crossing a lossy line that stop where they are while a lost message ahead of them is
 * resent, rather than going on to wait at the receiver: a picture of what a lost message holds up,
 * which keeps every message in sight. The sender of what a loss holds up waits too, so messages
 * keep the spacing they were sent with, and nothing ever overlaps.
 */
export class HoldLine {
  now = 0;
  readonly balls: HeldBall[] = [];
  readonly holes: Hole[] = [];
  /** Recent losses, for a drawing to flash. */
  readonly losses: Loss[] = [];
  delivered = 0;
  lost = 0;
  private nextId = 0;
  /** Seconds each stream has been sending, which stops while a loss holds it up. */
  private readonly sending: number[];

  constructor(private readonly options: HoldLineOptions) {
    // The streams take turns, evenly spaced.
    this.sending = Array.from({ length: options.streams }, (_, stream) => -stream / options.rate);
  }

  /** Whether a hole holds up a message of `stream` that is at `at`. */
  private holds(hole: Hole, stream: number, at: number): boolean {
    switch (this.options.scope) {
      case "connection":
        return hole.at > at;
      case "stream":
        return hole.stream === stream && hole.at > at;
      case "none":
        return false;
    }
  }

  /** Whether a loss holds up the sender of `stream`, which would send behind every hole. */
  private paused(stream: number): boolean {
    return this.holes.some((hole) => this.holds(hole, stream, -Infinity));
  }

  /** Moves the line on by `dt` seconds. */
  advance(dt: number): void {
    const { latency, streams, rate, resendDelay } = this.options;
    this.now += dt;
    const interval = streams / rate;

    // Resends fill the holes they are due at.
    for (let index = 0; index < this.holes.length;) {
      const hole = this.holes[index]!;
      if (this.now - hole.since < resendDelay) {
        index++;
        continue;
      }
      this.holes.splice(index, 1);
      this.balls.push({ id: hole.id, stream: hole.stream, at: hole.at, resent: true, held: false });
    }

    for (let stream = 0; stream < streams; stream++) {
      if (this.paused(stream)) continue;
      const before = this.sending[stream]!;
      this.sending[stream] = before + dt;
      // A message is due each time the stream's sending time passes a multiple of the interval.
      for (let due = Math.ceil(before / interval) * interval; due <= before + dt; due += interval) {
        if (due < 0 || due === before) continue;
        this.balls.push({
          id: this.nextId++,
          stream,
          at: (before + dt - due) / latency,
          resent: false,
          held: false,
        });
      }
    }

    for (let index = 0; index < this.balls.length;) {
      const ball = this.balls[index]!;
      ball.held = this.holes.some((hole) => this.holds(hole, ball.stream, ball.at));
      if (!ball.held) {
        const to = ball.at + dt / latency;
        const lossAt = ball.resent ? null : this.options.lossAt(ball.id);
        if (lossAt !== null && ball.at < lossAt && to >= lossAt) {
          this.balls.splice(index, 1);
          this.lost++;
          this.losses.push({ stream: ball.stream, at: lossAt, time: this.now });
          if (this.options.scope !== "none") {
            this.holes.push({ id: ball.id, stream: ball.stream, at: lossAt, since: this.now });
          }
          continue;
        }
        ball.at = to;
      }
      if (ball.at > 1) {
        this.balls.splice(index, 1);
        this.delivered++;
        continue;
      }
      index++;
    }

    while (this.losses.length > 0 && this.now - this.losses[0]!.time > 1) this.losses.shift();
  }
}
