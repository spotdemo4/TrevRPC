/** Where a message is: waiting at the sender for the link (`queued`), or crossing it (`flying`). */
export type MessageState = "queued" | "flying";

export type Message<T> = {
  readonly id: number;
  /** Its size in bytes on the wire, which sets how long it takes to enter the link. */
  readonly size: number;
  readonly data: T;
  /** When the sender sent it. */
  readonly sentAt: number;
  state: MessageState;
  /** When it entered the link, while it is flying. */
  departedAt: number;
  /** How far across the link it gets before it is lost, or null if it gets through. */
  lossAt: number | null;
};

export type EffectKind = "delivered" | "lost" | "dropped";

/** Something that happened to a message, which a drawing animates for a moment afterwards. */
export type Effect<T> = {
  readonly kind: EffectKind;
  readonly message: Message<T>;
  readonly at: number;
  /**
   * How far across the link it happened: 1 on delivery, where it was lost, and for a message
   * dropped from the queue, its place in the queue as a negative number (-1 for the first).
   */
  readonly progress: number;
};

export type LinkOptions<T> = {
  /** Seconds a message takes to cross the link. */
  latency: number;
  /** Bytes per second that enter the link; one message enters at a time. Unlimited by default. */
  bandwidth?: number;
  /**
   * How far across the link, from 0 to 1, a message gets before it is lost, or null when it gets
   * through, as every message does by default. A lost message is gone.
   */
  lossAt?: (message: Message<T>) => number | null;
  /** Seconds an effect stays in `effects` to be animated. */
  linger?: number;
  /** Called when a message is delivered to the receiver, at the time it is delivered. */
  onDeliver?: (message: Message<T>, link: Link<T>) => void;
  /** Called when a message is lost, at the time and place it is lost. */
  onLose?: (message: Message<T>, link: Link<T>) => void;
};

export type SendOptions<T> = {
  data: T;
  size?: number;
};

/**
 * A one-way path from a sender to a receiver: a queue at the sender, and a link with a bandwidth
 * and a latency that may lose messages, which delivers the others as they arrive. It runs on its
 * own clock, which `advance` moves on, and processes everything that happens in between in time
 * order, so the frame rate of a drawing never changes its results.
 */
export class Link<T = undefined> {
  latency: number;
  bandwidth: number;
  readonly linger: number;
  private readonly lossAt: ((message: Message<T>) => number | null) | undefined;
  private readonly onDeliver: ((message: Message<T>, link: Link<T>) => void) | undefined;
  private readonly onLose: ((message: Message<T>, link: Link<T>) => void) | undefined;

  /** The link's clock, in seconds. */
  now = 0;
  /** Messages waiting to enter the link, in the order they will. */
  readonly queue: Message<T>[] = [];
  /** Messages crossing the link. */
  readonly flying: Message<T>[] = [];
  /** What happened recently, oldest first. */
  readonly effects: Effect<T>[] = [];

  delivered = 0;
  lost = 0;
  dropped = 0;

  private nextId = 0;
  private busyUntil = 0;

  constructor(options: LinkOptions<T>) {
    this.latency = options.latency;
    this.bandwidth = options.bandwidth ?? Infinity;
    this.lossAt = options.lossAt;
    this.linger = options.linger ?? 0.6;
    this.onDeliver = options.onDeliver;
    this.onLose = options.onLose;
  }

  /** Queues a message, which enters the link as soon as the link is free. */
  send(options: SendOptions<T>): Message<T> {
    const message: Message<T> = {
      id: this.nextId++,
      size: options.size ?? 1,
      data: options.data,
      sentAt: this.now,
      state: "queued",
      departedAt: 0,
      lossAt: null,
    };
    this.queue.push(message);
    return message;
  }

  /**
   * Drops the queued messages that `select` picks, as a sender that supersedes stale messages
   * does, and returns how many it dropped. Messages already on the link are not dropped.
   */
  supersede(select: (message: Message<T>) => boolean = () => true): number {
    let count = 0;
    for (let index = 0; index < this.queue.length;) {
      const message = this.queue[index]!;
      if (!select(message)) {
        index++;
        continue;
      }
      this.queue.splice(index, 1);
      this.effects.push({ kind: "dropped", message, at: this.now, progress: -(index + count + 1) });
      this.dropped++;
      count++;
    }
    return count;
  }

  /** Moves the clock on by `dt` seconds, processing everything that happens until then. */
  advance(dt: number): void {
    const end = this.now + dt;
    for (let next = this.nextEventTime(); next <= end; next = this.nextEventTime()) {
      this.now = Math.max(this.now, next);
      this.runDue();
    }
    this.setTime(end);
  }

  /** When the next thing happens on the link, or Infinity if nothing will until a message is sent. */
  nextEventTime(): number {
    return this.nextEvent()?.time ?? Infinity;
  }

  /** Processes everything that happens up to the link's clock. */
  runDue(): void {
    for (let next = this.nextEvent(); next && next.time <= this.now; next = this.nextEvent()) {
      next.run();
    }
  }

  /**
   * Sets the clock to `time` without processing anything, for a caller that knows nothing happens
   * before then, and forgets the effects that are done.
   */
  setTime(time: number): void {
    this.now = Math.max(this.now, time);
    while (this.effects.length > 0 && this.now - this.effects[0]!.at > this.linger) {
      this.effects.shift();
    }
  }

  /** How far a flying message is across the link, from 0 to 1. */
  progress(message: Message<T>): number {
    return Math.min(1, Math.max(0, (this.now - message.departedAt) / this.latency));
  }

  private nextEvent(): { time: number; run: () => void } | null {
    let best: { time: number; run: () => void } | null = null;
    const consider = (time: number, run: () => void) => {
      if (best === null || time < best.time) best = { time, run };
    };

    // The queue's head enters the link once the link is free.
    const head = this.queue[0];
    if (head) {
      const time = Math.max(this.busyUntil, head.sentAt);
      consider(time, () => this.depart(head, time));
    }
    for (const message of this.flying) {
      if (message.lossAt !== null) {
        consider(message.departedAt + message.lossAt * this.latency, () =>
          this.loseMessage(message),
        );
      } else {
        consider(message.departedAt + this.latency, () => this.arrive(message));
      }
    }
    return best;
  }

  private depart(message: Message<T>, time: number) {
    this.queue.shift();
    message.state = "flying";
    message.departedAt = time;
    message.lossAt = this.lossAt?.(message) ?? null;
    this.flying.push(message);
    this.busyUntil = time + message.size / this.bandwidth;
  }

  private loseMessage(message: Message<T>) {
    this.flying.splice(this.flying.indexOf(message), 1);
    this.effects.push({ kind: "lost", message, at: this.now, progress: message.lossAt ?? 0 });
    this.lost++;
    this.onLose?.(message, this);
  }

  private arrive(message: Message<T>) {
    this.flying.splice(this.flying.indexOf(message), 1);
    this.delivered++;
    this.effects.push({ kind: "delivered", message, at: this.now, progress: 1 });
    this.onDeliver?.(message, this);
  }
}
