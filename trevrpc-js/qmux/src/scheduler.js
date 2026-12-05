// The order a session's streams send in, as WebTransport orders them by `sendOrder`: a stream with
// a higher send order sends before one with a lower, and streams of one send order take turns.

/**
 * The streams that have data to send, by send order. A stream is an object with a numeric
 * `sendOrder`; the scheduler keeps where it queued it in the stream's `scheduled` field, which is
 * undefined while it is not queued.
 */
export class SendScheduler {
  /** The queued streams of each send order, highest first: `{ order, streams }`, in turn order. */
  #levels = [];

  /** Whether no stream is queued. */
  get empty() {
    return this.#levels.length === 0;
  }

  /** Queues `stream` after the other streams of its send order, unless it is queued. */
  add(stream) {
    if (stream.scheduled !== undefined) {
      return;
    }
    const order = stream.sendOrder;
    let index = 0;
    while (index < this.#levels.length && this.#levels[index].order > order) {
      index += 1;
    }
    let level = this.#levels[index];
    if (level === undefined || level.order !== order) {
      level = { order, streams: [] };
      this.#levels.splice(index, 0, level);
    }
    level.streams.push(stream);
    stream.scheduled = level;
  }

  /** Takes `stream` out of the queue. */
  remove(stream) {
    const level = stream.scheduled;
    if (level === undefined) {
      return;
    }
    stream.scheduled = undefined;
    level.streams.splice(level.streams.indexOf(stream), 1);
    if (level.streams.length === 0) {
      this.#levels.splice(this.#levels.indexOf(level), 1);
    }
  }

  /** Changes the send order of `stream`; a queued stream goes last among those of its new order. */
  reorder(stream, sendOrder) {
    if (stream.sendOrder === sendOrder) {
      return;
    }
    const queued = stream.scheduled !== undefined;
    this.remove(stream);
    stream.sendOrder = sendOrder;
    if (queued) {
      this.add(stream);
    }
  }

  /**
   * The stream whose turn it is among those `canSend` accepts: the first of the highest send order
   * that has one. Undefined when none may send.
   */
  next(canSend) {
    for (const level of this.#levels) {
      for (const stream of level.streams) {
        if (canSend(stream)) {
          return stream;
        }
      }
    }
    return undefined;
  }

  /** Whether `stream`, a queued stream, shares its send order with another queued stream. */
  shared(stream) {
    return stream.scheduled !== undefined && stream.scheduled.streams.length > 1;
  }

  /** Ends the turn of `stream`, a queued stream: it goes after the others of its send order. */
  rotate(stream) {
    const level = stream.scheduled;
    if (level === undefined || level.streams.length === 1) {
      return;
    }
    level.streams.splice(level.streams.indexOf(stream), 1);
    level.streams.push(stream);
  }
}
