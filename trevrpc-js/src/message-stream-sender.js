// The sending side of one call's message streams (see "Sending Message Streams" in the wiki's
// Protocol and Wire Format): each message of a droppable direction, and each message of an
// unreliable one that is not a datagram, goes on a unidirectional stream of its own, written and
// ended in one go. The application can abandon the streams that went stale (supersede()).
import { abortable, deferred } from "./async.js";
import { MessageStreamLimit } from "./message-stream-intake.js";
import { cancelStreamReason } from "./status.js";

/**
 * Sends the messages of one direction of one call on message streams.
 *
 * A message takes one of MessageStreamLimit slots, which it holds until its stream was ended, so
 * the call has at most that many streams open, and a message that finds none waits. Opening the
 * stream waits for the session's stream credit; both waits end with the call's signal.
 */
export class MessageStreamSender {
  /** `open(signal, stale)` opens a stream: see FlowEndpoint.openUnidirectional(). */
  #open;
  /** `fail(error)` fails the call, for a stream that cannot be opened. */
  #fail;
  #accepted = false;
  /** Slots taken: streams being opened, written or ended. */
  #used = 0;
  /** The writers of the streams that supersede() resets: opened, their message not all written. */
  #active = new Set();
  /** Counts the calls of supersede(); a message is dropped if it changed while the message waited. */
  #epoch = 0;
  /** How many streams were ended with FIN and not abandoned, for STREAM_COUNT. */
  #finished = 0;
  /** Set once the requests ended: no message takes a slot after that, but the ones that did go on. */
  #closed = false;
  /** Set once the call ended: no stream is opened after that. */
  #ended = false;
  /** Settles when a slot is free or supersede() ran. */
  #changed = deferred();

  constructor({ open, fail }) {
    this.#open = open;
    this.#fail = fail;
  }

  /**
   * Whether the peer accepted the call's message streams, which a client's sender needs before it
   * sends any: the server's ANSWER says so.
   */
  get accepted() {
    return this.#accepted;
  }

  /** Records that the peer takes the call's message streams. */
  accept() {
    this.#accepted = true;
  }

  /** How many streams were ended with FIN and not abandoned. */
  get count() {
    return this.#finished;
  }

  /**
   * Sends `bytes`, a whole message stream (see encodeOutgoingMessageStream()), on a stream of its
   * own. Resolves once the message has its slot, which is when its stream starts to open: the
   * stream is written and ended in the background, and a message the peer refuses is dropped,
   * which is not an error. Rejects with the abort reason if `signal` aborts while it waits. A
   * message that supersede() dropped while it waited resolves like one that was sent.
   */
  async send(bytes, signal) {
    const epoch = this.#epoch;
    while (this.#used >= MessageStreamLimit && !this.#closed && epoch === this.#epoch) {
      await abortable(this.#changed.promise, signal);
    }
    if (this.#closed || epoch !== this.#epoch) {
      return;
    }
    this.#used += 1;
    void this.#run(bytes, epoch, signal);
  }

  /**
   * Abandons every stream that is still being written, by resetting it with code 1, and every
   * message that has no stream yet. A stream that was ended with FIN is never reset, so it
   * stays in the count. Messages sent after this are not affected.
   */
  supersede() {
    this.#epoch += 1;
    const writers = [...this.#active];
    this.#active.clear();
    for (const writer of writers) {
      writer.abort(cancelStreamReason("message superseded")).catch(ignore);
    }
    this.#notify();
  }

  /**
   * Waits until every stream was ended, and stops the sender from opening more. Rejects with the
   * abort reason if `signal` aborts first.
   */
  async finish(signal) {
    this.#closed = true;
    this.#notify();
    while (this.#used > 0) {
      await abortable(this.#changed.promise, signal);
    }
  }

  /** The call ended: abandons the streams still being written, and opens no more. */
  close() {
    this.#closed = true;
    this.#ended = true;
    this.supersede();
  }

  async #run(bytes, epoch, signal) {
    let writer;
    let counted = false;
    try {
      const stale = () => this.#ended || epoch !== this.#epoch;
      const writable = await this.#open(signal, stale);
      if (writable === undefined) {
        return;
      }
      if (stale()) {
        // Superseded between the opening of the stream and here: no message goes on it.
        writable.abort(cancelStreamReason("message superseded")).catch(ignore);
        return;
      }
      writer = writable.getWriter();
      this.#active.add(writer);
      await writer.write(bytes);
      // From here the stream is ended, and supersede() leaves it alone.
      if (!this.#active.delete(writer)) {
        return;
      }
      await writer.close();
      counted = true;
    } catch (error) {
      if (writer === undefined) {
        // The stream could not be opened: that is the session failing, or the call ending.
        if (!signal.aborted) {
          this.#fail(error);
        }
      } else {
        // The peer stopped the stream, or the session is gone: the message is dropped.
        this.#active.delete(writer);
        writer.abort(cancelStreamReason("message stream failed")).catch(ignore);
      }
    } finally {
      this.#used -= 1;
      this.#finished += counted ? 1 : 0;
      this.#notify();
    }
  }

  #notify() {
    const { resolve } = this.#changed;
    this.#changed = deferred();
    resolve();
  }
}

function ignore() {}
