// The receiving side of one call's message streams (see "Receiving Message Streams" in the wiki's
// Protocol and Wire Format). The session's endpoint accepts every unidirectional stream and reads
// its prefix; a stream of a call that takes message streams comes here to be read to its end, and
// its message is delivered to the call, merged with the datagram messages, in arrival order.
import { TrevRpcError, cancelStreamReason, internal, unavailable } from "./status.js";

/**
 * How many message streams a call reads at a time in a direction, which is also how many the sender
 * of one direction keeps open: a receiver that reads fewer could stall a connection, since the
 * streams it leaves unread hold its connection's credit. The Go and Rust runtimes use the same.
 */
export const MessageStreamLimit = 16;

/**
 * Stops a received stream (STOP_SENDING with code 1), which its sender then abandons. Never
 * rejects.
 */
export function stopStream(reader) {
  reader.cancel(cancelStreamReason("message stream not accepted")).catch(ignore);
}

/**
 * Reads the message streams of one call. A stream holds one of MessageStreamLimit permits from
 * the moment it is read until the call took its message, so a call that stops receiving leaves the
 * streams beyond that unread: the transport's flow control and the peer's stream credit slow the
 * sender down, and nothing is dropped.
 */
export class MessageStreamIntake {
  #inflate;
  #maxFrameSize;
  #fail;
  #timed;
  /** Where messages go: `{ stream(payload) }`, which returns whether the call took the message. */
  #sink;
  /** Permits held: streams being read, and streams whose message waits for the call. */
  #permits = 0;
  /** Streams past the limit, unread, each with the function that resumes it with a permit. */
  #waiting = [];
  /** The readers of the streams being read, which end() stops. */
  #reading = new Set();
  /** Messages read, and not taken by the call yet, in the order they were read. */
  #pending = [];
  /** The arrivals of #pending, in step with it; undefined unless the call is timed. */
  #arrivals;
  #counted = 0;
  /** Waits of waitForCount(), each `{ count, done }`. */
  #waiters = new Set();
  #ended = false;
  /** Set once the session stopped delivering streams: those that were not read yet never come. */
  #sessionClosed = false;

  /**
   * `inflate` maps a received message frame, `{ type, payload }`, to its payload, decompressed,
   * and throws the status that fails the call if it is invalid. `maxFrameSize` is the call's
   * limit. `fail(error)` fails the call. A `timed` intake gives each message to the sink with its
   * arrival (see FlowEndpoint.openFlow()), and an intake that is not timed reads no clock for it.
   */
  constructor({ inflate, maxFrameSize, fail, timed = false }) {
    this.#timed = timed;
    this.#arrivals = timed ? [] : undefined;
    this.#inflate = inflate;
    this.#maxFrameSize = maxFrameSize;
    this.#fail = fail;
  }

  /** How many message streams the call counted: those whose message it took. */
  get counted() {
    return this.#counted;
  }

  /**
   * Starts handing messages to `sink`, those already read first. A message stays with the intake,
   * and its stream keeps its permit, until `sink.stream(payload, arrival)` takes it.
   */
  connect(sink) {
    if (this.#sink === undefined && !this.#ended) {
      this.#sink = sink;
      this.drain();
    }
  }

  /** Hands the messages that wait to the sink while it takes them; the call has room again. */
  drain() {
    if (this.#sink === undefined) {
      return;
    }
    let taken = false;
    while (this.#pending.length > 0 && this.#sink.stream(this.#pending[0], this.#arrivals?.[0])) {
      this.#pending.shift();
      this.#arrivals?.shift();
      this.#counted += 1;
      this.#release();
      taken = true;
    }
    if (taken) {
      for (const waiter of this.#waiters) {
        if (this.#counted >= waiter.count) {
          waiter.done();
        }
      }
    }
  }

  /**
   * Reads the message stream `stream`, a MessageStreamReader whose header was read, and whose bytes
   * `reader` delivers, and delivers its message. It stops the stream if the call ended or fails:
   * a stream that is malformed fails the call, one that is reset is dropped.
   */
  async receive(reader, stream) {
    if (this.#ended) {
      stopStream(reader);
      return;
    }
    if (this.#permits < MessageStreamLimit) {
      this.#permits += 1;
    } else if (!(await new Promise((resume) => this.#waiting.push(resume)))) {
      stopStream(reader);
      return;
    }
    // The direction may have ended while this stream's permit was on its way to it, when end()
    // could reach it in neither #waiting nor #reading.
    if (this.#ended) {
      stopStream(reader);
      return;
    }
    this.#reading.add(reader);
    let result;
    try {
      result = await stream.readMessage(this.#maxFrameSize, Infinity, this.#timed);
    } catch (error) {
      // A reset or a failed session drops the stream; a limit that the stream broke fails the call.
      this.#stopReading(reader);
      if (error instanceof TrevRpcError && !this.#ended) {
        this.#fail(error);
        stopStream(reader);
      }
      return;
    }
    this.#reading.delete(reader);
    if (this.#ended) {
      return;
    }
    let payload;
    try {
      payload = result.kind === "message" ? this.#inflate(result.frame) : undefined;
    } catch (error) {
      this.#release();
      this.#fail(error);
      stopStream(reader);
      return;
    }
    if (payload === undefined) {
      this.#release();
      this.#fail(internal(result.reason));
      stopStream(reader);
      return;
    }
    this.#pending.push(payload);
    this.#arrivals?.push(result.arrival);
    this.drain();
  }

  /**
   * Resolves with whether the call counted `count` streams: at once if it has, once it has, or
   * with false when `signal` aborts or the intake ends. There is no time limit.
   */
  waitForCount(count, signal) {
    if (this.#counted >= count || this.#ended || signal.aborted) {
      return Promise.resolve(this.#counted >= count);
    }
    if (this.#sessionClosed) {
      // The streams that are missing can no longer arrive, however long ago the session ended.
      this.#failSessionClosed();
      return Promise.resolve(false);
    }
    return new Promise((resolve) => {
      const waiter = {
        count,
        done: () => {
          signal.removeEventListener("abort", waiter.done);
          this.#waiters.delete(waiter);
          resolve(this.#counted >= count);
        },
      };
      signal.addEventListener("abort", waiter.done, { once: true });
      this.#waiters.add(waiter);
    });
  }

  /**
   * The session ended. A call that waits for streams to arrive fails, as they never will, and so
   * does one that starts waiting later; any other call learns from its own stream.
   */
  sessionClosed() {
    this.#sessionClosed = true;
    if (this.#waiters.size > 0) {
      this.#failSessionClosed();
    }
  }

  #failSessionClosed() {
    if (!this.#ended) {
      this.#fail(unavailable("session closed before the message streams arrived"));
    }
  }

  /**
   * Ends the direction: the streams being read and those that wait for a permit are stopped, and
   * so are later ones. It is safe to call again.
   */
  end() {
    if (this.#ended) {
      return;
    }
    this.#ended = true;
    this.#pending = [];
    if (this.#timed) {
      this.#arrivals = [];
    }
    for (const reader of this.#reading) {
      stopStream(reader);
    }
    this.#reading.clear();
    for (const resume of this.#waiting.splice(0)) {
      resume(false);
    }
    for (const waiter of this.#waiters) {
      waiter.done();
    }
  }

  /** Gives up the reading of a stream that failed, and its permit. */
  #stopReading(reader) {
    if (this.#reading.delete(reader)) {
      this.#release();
    }
  }

  /** Gives a permit back; a stream that waits takes it over. */
  #release() {
    const resume = this.#waiting.shift();
    if (resume === undefined) {
      this.#permits -= 1;
    } else {
      resume(true);
    }
  }
}

function ignore() {}
