// The sending side of one call's message streams (see "Sending Message Streams" in the wiki's
// Protocol and Wire Format): each message of a droppable direction, and each message of an
// unreliable one that is not a datagram, goes on a unidirectional stream of its own, written and
// ended in one go. The application can abandon the streams that went stale (supersede()), all of
// them or those whose messages a selection of their options picks (see message-options.js). A
// supersede by group also lasts: the sender drops each message of an older group that it takes
// afterwards.
import { abortable, deferred } from "./async.js";
import { everything, selects } from "./message-options.js";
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
  /**
   * `open(signal, stale, urgency)` opens a stream: see FlowEndpoint.openUnidirectional(). `urgency`
   * is the message's own, or undefined for one that takes the call's priority.
   */
  #open;
  /** `fail(error)` fails the call, for a stream that cannot be opened. */
  #fail;
  #accepted = false;
  /** Slots taken: streams being opened, written or ended. */
  #used = 0;
  /**
   * The messages that supersede() can still abandon, from send() until the message was written to
   * its stream: `{ options, writer, dropped }`, where `writer` is the stream's once it is opened.
   */
  #unfinished = new Set();
  /** How many streams were ended with FIN and not abandoned, for STREAM_COUNT. */
  #finished = 0;
  /** Set once the requests ended: no message takes a slot after that, but the ones that did go on. */
  #closed = false;
  /** Set once the call ended: no stream is opened after that. */
  #ended = false;
  /**
   * The highest `beforeGroup` of any supersede so far: a message of a group below it is dropped
   * when the sender takes it, however late. It never goes down.
   */
  #groupFloor = 0;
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
   * message that supersede() dropped while it waited resolves like one that was sent, and so does
   * one of a group below the floor of an earlier supersede(), which is dropped without taking a
   * slot or opening a stream. `options` are the message's options (see checkMessageOptions()),
   * which supersede() selects it by and whose urgency, if any, its stream opens with; undefined
   * for group 0, layer 0 and the call's priority.
   */
  async send(bytes, signal, options) {
    if (this.#below(options)) {
      return;
    }
    // From here supersede() reaches the message through #unfinished until it is written, so a
    // supersede that raises the floor while it waits for a slot, or for the stream, drops it.
    const entry = { options, writer: undefined, dropped: false };
    this.#unfinished.add(entry);
    try {
      while (this.#used >= MessageStreamLimit && !this.#closed && !entry.dropped) {
        await abortable(this.#changed.promise, signal);
      }
    } catch (error) {
      this.#unfinished.delete(entry);
      throw error;
    }
    if (this.#closed || entry.dropped) {
      this.#unfinished.delete(entry);
      return;
    }
    this.#used += 1;
    void this.#run(bytes, entry, signal);
  }

  /**
   * Abandons the streams that are still being written whose messages `selection` selects (see
   * supersedeSelection()), by resetting them with code 1, and the selected messages that have no
   * stream yet. A stream that was ended with FIN is never reset, so it stays in the count, and
   * neither are the messages that the selection leaves out. Messages sent after this are not
   * affected, except that the selection's `beforeGroup` stays as a floor: a message of a lower
   * group that the sender takes afterwards is dropped too, so that those the application or the
   * call had not handed over yet do not go out after the supersede. The floor only rises, and
   * a selection without `beforeGroup` (a layer one, or every message) leaves it alone. Without a
   * selection, it abandons every message.
   */
  supersede(selection = everything) {
    this.#groupFloor = Math.max(this.#groupFloor, selection.beforeGroup);
    for (const entry of this.#unfinished) {
      if (!selects(selection, entry.options)) {
        continue;
      }
      entry.dropped = true;
      this.#unfinished.delete(entry);
      entry.writer?.abort(cancelStreamReason("message superseded")).catch(ignore);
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

  async #run(bytes, entry, signal) {
    let writer;
    let counted = false;
    try {
      const stale = () => this.#ended || entry.dropped;
      const writable = await this.#open(signal, stale, entry.options?.urgency);
      if (writable === undefined) {
        return;
      }
      if (stale()) {
        // Superseded between the opening of the stream and here: no message goes on it.
        writable.abort(cancelStreamReason("message superseded")).catch(ignore);
        return;
      }
      writer = writable.getWriter();
      entry.writer = writer;
      await writer.write(bytes);
      // From here the stream is ended, and supersede() leaves it alone.
      if (entry.dropped) {
        return;
      }
      this.#unfinished.delete(entry);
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
        writer.abort(cancelStreamReason("message stream failed")).catch(ignore);
      }
    } finally {
      this.#unfinished.delete(entry);
      this.#used -= 1;
      this.#finished += counted ? 1 : 0;
      this.#notify();
    }
  }

  /** Whether the message sent with `options` is of a group a supersede abandoned. */
  #below(options) {
    return (options?.group ?? 0) < this.#groupFloor;
  }

  #notify() {
    const { resolve } = this.#changed;
    this.#changed = deferred();
    resolve();
  }
}

function ignore() {}
