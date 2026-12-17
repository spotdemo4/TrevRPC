// The messages of droppable and unreliable directions, which travel apart from the call's stream:
// as WebTransport datagrams, and on unidirectional streams of their own (message streams, see
// message-stream.js). One FlowEndpoint per session owns the session's single datagram reader loop,
// its single shared writer, its single loop that accepts unidirectional streams, the flow ID
// allocator, and the demultiplexer from flow IDs to calls. Calls to methods with a droppable or
// unreliable direction open a CallFlow on the endpoint of the session that carries them. QMux over
// WebSocket has neither datagrams nor message streams, so those calls never get a flow and
// everything stays on the stream.
import { QMuxSession } from "@trevrpc/qmux";

import { abortable } from "./async.js";
import { byteView } from "./bytes.js";
import { FrameType } from "./framing.js";
import { MessageStreamIntake, stopStream } from "./message-stream-intake.js";
import { MessageStreamSender } from "./message-stream-sender.js";
import { MessageStreamReader, encodeOutgoingMessageStream } from "./message-stream.js";
import { cancelStreamReason } from "./status.js";
import { openWhenAvailable } from "./stream-open.js";
import { readVarint, varintLength, writeVarint } from "./varint.js";

/**
 * Largest datagram assumed when the browser does not report `maxDatagramSize`. Browsers silently
 * drop datagrams above the real limit, so this stays below a typical path MTU.
 */
const FallbackMaxDatagramSize = 1100;

/**
 * How much a flow buffers for a call that is not ready to take datagrams yet: at most this many
 * messages or bytes, then further datagrams are dropped.
 */
const FlowQueueMessages = 32;
const FlowQueueBytes = 1 << 20;

/**
 * How long a call that ends with datagrams still on their way, by its DATAGRAM_COUNT, waits for
 * them: a datagram still missing then is lost.
 */
export const DatagramCountWaitMs = 10;

/**
 * Encoded size of one outgoing message (`{ type, payload }` from encodeMessage) as a MESSAGE or
 * ZSTD_MESSAGE frame inside a datagram.
 */
export function messageFrameSize({ payload }) {
  return 1 + varintLength(payload.byteLength) + payload.byteLength;
}

/**
 * Encodes a datagram payload: the flow ID as a QUIC varint, then the frame of each outgoing
 * message, in order.
 */
export function encodeDatagram(flow, messages) {
  let size = varintLength(flow);
  for (const message of messages) {
    size += messageFrameSize(message);
  }
  const datagram = new Uint8Array(size);
  let offset = writeVarint(datagram, 0, flow);
  for (const { type, payload } of messages) {
    datagram[offset] = type;
    offset = writeVarint(datagram, offset + 1, payload.byteLength);
    datagram.set(payload, offset);
    offset += payload.byteLength;
  }
  return datagram;
}

/**
 * Decodes a datagram payload as `{ flow, messages }`, or null if it has no complete flow ID. The
 * messages are its MESSAGE and ZSTD_MESSAGE frames as `{ type, payload, wireSize }`, where
 * `wireSize` is the size of the frame as it was encoded, header included; every other frame is
 * skipped. A datagram whose frames do not exactly fill it, or that holds a ZSTD_STREAM_MESSAGE,
 * FIELD_MESSAGE or ZSTD_FIELD_MESSAGE, which need a stream's ordered delivery, decodes to no
 * messages at all.
 */
export function decodeDatagram(datagram) {
  const bytes = byteView(datagram);
  const flow = readVarint(bytes, 0);
  if (flow === null) {
    return null;
  }
  const messages = [];
  let offset = flow.next;
  while (offset < bytes.byteLength) {
    const start = offset;
    const type = readVarint(bytes, offset);
    const length = type === null ? null : readVarint(bytes, type.next);
    if (length === null || typeof length.value !== "number") {
      return { flow: flow.value, messages: [] };
    }
    const end = length.next + length.value;
    if (end > bytes.byteLength) {
      return { flow: flow.value, messages: [] };
    }
    if (
      type.value === FrameType.ZstdStreamMessage ||
      type.value === FrameType.FieldMessage ||
      type.value === FrameType.ZstdFieldMessage
    ) {
      return { flow: flow.value, messages: [] };
    }
    if (type.value === FrameType.Message || type.value === FrameType.ZstdMessage) {
      messages.push({
        type: type.value,
        payload: bytes.subarray(length.next, end),
        wireSize: end - start,
      });
    }
    offset = end;
  }
  return { flow: flow.value, messages };
}

const endpoints = new WeakMap();

/**
 * The shared endpoint of `session`, the WebTransport session that carries a call, or undefined if
 * it can neither read datagrams nor take message streams. The endpoint lives as long as the
 * session's `datagrams` object does, or its `incomingUnidirectionalStreams` if it has none.
 */
export function flowEndpoint(session) {
  const key = [session?.datagrams, session?.incomingUnidirectionalStreams].find(
    (candidate) => candidate !== null && typeof candidate === "object",
  );
  if (key === undefined) {
    return undefined;
  }
  let endpoint = endpoints.get(key);
  if (endpoint === undefined) {
    endpoint = new FlowEndpoint(session);
    endpoints.set(key, endpoint);
  }
  return endpoint.usable ? endpoint : undefined;
}

/**
 * Whether `session` opens and accepts unidirectional streams, as a WebTransport session does. QMux
 * over WebSocket does as well, but its calls never use message streams: they stay on the stream.
 */
function hasUnidirectionalStreams(session) {
  return (
    !(session instanceof QMuxSession) &&
    typeof session.createUnidirectionalStream === "function" &&
    typeof session.incomingUnidirectionalStreams?.getReader === "function"
  );
}

class FlowEndpoint {
  #session;
  #datagrams;
  /** Flows that accept messages, by ID. */
  #flows = new Map();
  #nextFlow = 1;
  #readingDatagrams = false;
  #acceptingStreams = false;
  #datagramsClosed;
  #streamsClosed;
  /** The shared writer: undefined until first needed, null once unavailable. */
  #writer;

  constructor(session) {
    this.#session = session;
    this.#datagrams = session.datagrams;
    this.#datagramsClosed = typeof this.#datagrams?.readable?.getReader !== "function";
    this.#streamsClosed = !hasUnidirectionalStreams(session);
  }

  get usable() {
    return !this.#datagramsClosed || !this.#streamsClosed;
  }

  /**
   * Allocates the next flow of this session, for a call to a method with a droppable or unreliable
   * direction, and starts the loops that read what the flow receives. Returns undefined if the
   * session can carry nothing for the call: a session without message streams needs `unreliable`,
   * true for a method with an unreliable direction, and has to be able to read datagrams.
   *
   * - `receive` says the call streams responses: its flow takes datagram messages, and message
   *   streams if the session has them, delivered to the sink that connect() takes.
   * - `send` says the call's requests are droppable or unreliable: its flow sends message streams,
   *   once accept() says the server takes them, if the session has them. Each opens with the
   *   options `sendOptions(urgency)` returns as it opens, such as the call's current `sendOrder`;
   *   `urgency` is the message's own urgency, undefined for a message that takes the call's.
   * - `inflate` maps each received `{ type, payload }` message to its payload, decompressed, and
   *   throws if it is invalid. `maxFrameSize` is the call's limit, and `fail(error)` fails the call.
   * - `timed` says the call hands out when its messages arrived: the flow then stamps the datagrams
   *   and message streams it receives, and the sink gets each message with its arrival, `{
   *   firstByteAt, lastByteAt, wireSize, laterBytes }` with `performance.now()` times. A flow that
   *   is not timed reads no clock.
   */
  openFlow({ unreliable, receive, send, inflate, maxFrameSize, sendOptions, fail, timed = false }) {
    const useStreams = this.#startStreams();
    const useDatagrams = (unreliable || receive) && this.#startDatagrams();
    if (!useStreams && !(unreliable && useDatagrams)) {
      return undefined;
    }
    const intake =
      useStreams && receive
        ? new MessageStreamIntake({ inflate, maxFrameSize, fail, timed })
        : undefined;
    const flow = new CallFlow(this, this.#nextFlow, {
      inflate,
      maxFrameSize,
      intake,
      streams: useStreams,
      timed,
      sender:
        useStreams && send
          ? new MessageStreamSender({
              open: (signal, stale, urgency) =>
                this.openUnidirectional(sendOptions?.(urgency), signal, stale),
              fail,
            })
          : undefined,
    });
    this.#nextFlow += 1;
    if (receive) {
      this.#flows.set(flow.id, flow);
    }
    return flow;
  }

  /** Stops routing what arrives for a flow to it; its ID is never reused. */
  closeFlow(id) {
    this.#flows.delete(id);
  }

  /**
   * How many bytes of MESSAGE frames fit in a datagram of `flow` right now, or 0 if this session
   * cannot send datagrams.
   */
  frameRoom(flow) {
    return this.#writerOrNull() === null
      ? 0
      : Math.max(0, this.maxDatagramSize - varintLength(flow));
  }

  /**
   * Sends messages as one datagram of `flow`. Resolves true once the datagram was handed to the
   * transport, and false if the messages have to go on the stream instead: they do not fit, there
   * is no writer, or the write failed. Waits for send-buffer space until `signal` aborts, then
   * rejects with the abort reason.
   */
  async send(flow, messages, signal) {
    const writer = this.#writerOrNull();
    const datagram = writer === null ? null : encodeDatagram(flow, messages);
    if (datagram === null || datagram.byteLength > this.maxDatagramSize) {
      return false;
    }
    try {
      if (!(writer.desiredSize > 0)) {
        await abortable(writer.ready, signal);
      }
      await abortable(writer.write(datagram), signal);
      return true;
    } catch {
      if (signal.aborted) {
        throw signal.reason;
      }
      return false;
    }
  }

  /**
   * Opens a unidirectional stream of the session, which resolves to its writable. A browser that
   * refuses it for want of credit is asked again until the stream opens: the wait ends when
   * `signal` aborts, which rejects, or when `stale()` says the stream is not wanted, which resolves
   * to undefined.
   */
  openUnidirectional(options, signal, stale) {
    return openWhenAvailable({
      start: () => this.#session.createUnidirectionalStream(options),
      discard: (writable) =>
        writable.abort(cancelStreamReason("message stream not needed")).catch(ignore),
      signal,
      retryMs: Infinity,
      stale,
    });
  }

  /** The largest datagram payload the session accepts right now, flow ID included. */
  get maxDatagramSize() {
    const size = this.#datagrams.maxDatagramSize;
    return Number.isFinite(size) && size > 0 ? size : FallbackMaxDatagramSize;
  }

  /** Starts the datagram reader loop once; false if the session cannot read datagrams. */
  #startDatagrams() {
    if (this.#datagramsClosed) {
      return false;
    }
    if (!this.#readingDatagrams) {
      let reader;
      try {
        reader = this.#datagrams.readable.getReader();
      } catch {
        this.#datagramsClosed = true;
        return false;
      }
      this.#readingDatagrams = true;
      void this.#readDatagrams(reader);
    }
    return true;
  }

  /** Starts the loop that accepts unidirectional streams once; false if it cannot. */
  #startStreams() {
    if (this.#streamsClosed) {
      return false;
    }
    if (!this.#acceptingStreams) {
      let reader;
      try {
        reader = this.#session.incomingUnidirectionalStreams.getReader();
      } catch {
        this.#streamsClosed = true;
        return false;
      }
      this.#acceptingStreams = true;
      void this.#acceptStreams(reader);
    }
    return true;
  }

  /** The datagram reader loop. It never blocks on a call: delivery is a synchronous, bounded push. */
  async #readDatagrams(reader) {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) {
          break;
        }
        const datagram = decodeDatagram(value);
        const flow = datagram === null ? undefined : this.#flows.get(datagram.flow);
        // Unknown and ended flows drop the datagram, and so do malformed ones (no messages).
        flow?.deliverAll(datagram.messages);
      }
    } catch {
      // A failed session ends its calls through their streams.
    } finally {
      this.#datagramsClosed = true;
    }
  }

  /**
   * The loop that accepts the session's unidirectional streams as the peer opens them, each of which
   * is read apart from the others, until the session ends.
   */
  async #acceptStreams(reader) {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) {
          break;
        }
        void this.#serveStream(value);
      }
    } catch {
      // A failed session ends its calls through their streams.
    } finally {
      this.#streamsClosed = true;
      // A call that waits for streams that can no longer arrive would wait for ever.
      for (const flow of this.#flows.values()) {
        flow.sessionClosed();
      }
    }
  }

  /**
   * Reads the prefix of a unidirectional stream the peer opened and gives the stream to its call.
   * A stream that is not a message stream of any call, and one whose call does not take message
   * streams (an unknown or ended flow, a call that did not negotiate them), is stopped and
   * ignored. It runs apart from the other streams, so a slow one holds up none.
   */
  async #serveStream(readable) {
    let reader;
    try {
      reader = readable.getReader();
    } catch {
      return;
    }
    const stream = new MessageStreamReader(reader);
    let header;
    try {
      header = await stream.readHeader();
    } catch {
      return; // reset before its prefix arrived
    }
    const flow = header.kind === "flow" ? this.#flows.get(header.flow) : undefined;
    if (flow?.receivesStreams) {
      await flow.receiveStream(reader, stream);
    } else {
      stopStream(reader);
    }
  }

  #writerOrNull() {
    if (this.#writer === undefined) {
      this.#writer = this.#openWriter();
    }
    return this.#writer;
  }

  /** Locks the session's datagram writable once; a lost writer disables sending datagrams. */
  #openWriter() {
    try {
      const datagrams = this.#datagrams;
      const writable =
        typeof datagrams.createWritable === "function"
          ? datagrams.createWritable()
          : datagrams.writable;
      const writer = writable.getWriter();
      writer.closed.catch(() => {
        this.#writer = null;
      });
      return writer;
    } catch {
      return null;
    }
  }
}

/**
 * One call's flow. Datagrams for the flow wait in a bounded buffer until the call connects, then
 * go straight to its sink; so do the messages of its message streams, which wait unread instead of
 * being dropped. The flow counts the datagrams it sent and received, for DATAGRAM_COUNT, and the
 * message streams it sent and received, for STREAM_COUNT. The call releases the flow when it ends.
 */
class CallFlow {
  #endpoint;
  #inflate;
  #intake;
  #sender;
  #sink;
  #buffered = [];
  /** The arrivals of #buffered, in step with it; undefined unless the flow is timed. */
  #bufferedArrivals;
  #bufferedBytes = 0;
  #released = false;
  #sent = 0;
  #received = 0;
  /** Waits of waitForReceived(), each `{ count, done }`. */
  #waiters = new Set();
  #maxFrameSize;

  constructor(endpoint, id, { inflate, maxFrameSize, intake, sender, streams, timed }) {
    this.#endpoint = endpoint;
    this.#bufferedArrivals = timed ? [] : undefined;
    this.#inflate = inflate;
    this.#maxFrameSize = maxFrameSize;
    this.#intake = intake;
    this.#sender = sender;
    this.id = id;
    /** Whether the session has message streams: the REQUEST then asks for them. */
    this.streams = streams;
  }

  /** How many datagrams the flow sent: those the session accepted. */
  get sent() {
    return this.#sent;
  }

  /**
   * How many datagrams the session received for the flow, those dropped whole as malformed or for
   * lack of room included.
   */
  get received() {
    return this.#received;
  }

  /** Whether the call takes the message streams of its responses. */
  get receivesStreams() {
    return this.#intake !== undefined && !this.#released;
  }

  /** Whether the call may send request message streams: it has them and the server accepted. */
  get sendsStreams() {
    return this.#sender?.accepted === true && !this.#released;
  }

  /** How many message streams the flow sent: those ended with FIN and not abandoned. */
  get streamsSent() {
    return this.#sender?.count ?? 0;
  }

  /** How many message streams of the flow the call counted, for STREAM_COUNT. */
  get streamsCounted() {
    return this.#intake?.counted ?? 0;
  }

  /**
   * Receives one datagram of the flow: counts it, delivers its messages, and only then lets the
   * waits for its count end, so that a call ending on the count has the messages.
   */
  deliverAll(messages) {
    this.#received += 1;
    // A timed flow stamps the datagram before it decompresses anything.
    this.#deliverMessages(messages, this.#bufferedArrivals === undefined ? 0 : performance.now());
    for (const waiter of this.#waiters) {
      if (this.#received >= waiter.count) {
        waiter.done();
      }
    }
  }

  /**
   * Resolves with whether the flow received `count` datagrams, at once if it has, once it has, or
   * with false after `timeoutMs`, when `signal` aborts, or when the flow is released.
   */
  waitForReceived(count, timeoutMs, signal) {
    if (this.#received >= count || this.#released || signal.aborted) {
      return Promise.resolve(this.#received >= count);
    }
    return new Promise((resolve) => {
      const waiter = {
        count,
        done: () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", waiter.done);
          this.#waiters.delete(waiter);
          resolve(this.#received >= count);
        },
      };
      const timer = setTimeout(waiter.done, timeoutMs);
      signal.addEventListener("abort", waiter.done, { once: true });
      this.#waiters.add(waiter);
    });
  }

  /**
   * Resolves with whether the call counted `count` message streams, at once if it has, once it
   * has, or with false when `signal` aborts or the flow is released. It has no time limit.
   */
  waitForStreams(count, signal) {
    return this.#intake.waitForCount(count, signal);
  }

  /**
   * Delivers the messages of one received datagram, decompressed. A datagram with an invalid
   * message is dropped whole.
   */
  #deliverMessages(messages, at) {
    let payloads;
    try {
      payloads = messages.map(this.#inflate);
    } catch {
      return;
    }
    if (this.#bufferedArrivals === undefined) {
      for (const payload of payloads) {
        this.#deliver(payload, undefined);
      }
      return;
    }
    // A datagram arrives at once: all its messages at the time it was received.
    for (let i = 0; i < payloads.length; i++) {
      this.#deliver(payloads[i], {
        firstByteAt: at,
        lastByteAt: at,
        wireSize: messages[i].wireSize,
        laterBytes: 0,
      });
    }
  }

  /**
   * Delivers one received datagram message, with its arrival if the flow is timed. It must not
   * block or throw. Without a sink it is buffered, and dropped when the buffer is full.
   */
  #deliver(message, arrival) {
    if (this.#sink !== undefined) {
      this.#sink.datagram(message, arrival);
    } else if (
      this.#buffered.length < FlowQueueMessages &&
      this.#bufferedBytes + message.byteLength <= FlowQueueBytes
    ) {
      this.#buffered.push(message);
      this.#bufferedArrivals?.push(arrival);
      this.#bufferedBytes += message.byteLength;
    }
  }

  /**
   * Hands the buffered messages, then all later ones, to `sink`, which `datagram(payload,
   * arrival)`s and `stream(payload, arrival)`s, the arrival being undefined unless the flow is timed. `sink.datagram` never blocks: it drops a message it has no room for.
   * `sink.stream` returns whether it took the message; one it did not take stays with its stream,
   * which stays unread beyond the limit, until the call says it has room again (roomAvailable).
   * Only the first call counts.
   */
  connect(sink) {
    if (this.#sink !== undefined || this.#released) {
      return;
    }
    this.#sink = sink;
    const buffered = this.#buffered;
    const arrivals = this.#bufferedArrivals;
    this.#buffered = [];
    if (arrivals !== undefined) {
      this.#bufferedArrivals = [];
    }
    this.#bufferedBytes = 0;
    for (let i = 0; i < buffered.length; i++) {
      sink.datagram(buffered[i], arrivals?.[i]);
    }
    this.#intake?.connect(sink);
  }

  /** Says the sink has room for the messages of message streams that it did not take. */
  roomAvailable() {
    this.#intake?.drain();
  }

  /** See MessageStreamIntake.receive(). */
  receiveStream(reader, stream) {
    return this.#intake.receive(reader, stream);
  }

  /** The session ended: a call that waits for message streams fails, as they cannot arrive. */
  sessionClosed() {
    this.#intake?.sessionClosed();
  }

  /** See FlowEndpoint.frameRoom; 0 once the flow is released. */
  get frameRoom() {
    return this.#released ? 0 : this.#endpoint.frameRoom(this.id);
  }

  /** See FlowEndpoint.send; a datagram that was sent counts. */
  async send(messages, signal) {
    if (this.#released) {
      return false;
    }
    const sent = await this.#endpoint.send(this.id, messages, signal);
    this.#sent += sent ? 1 : 0;
    return sent;
  }

  /** Records that the server takes the call's request message streams (its ANSWER said so). */
  acceptMessageStreams() {
    this.#sender?.accept();
  }

  /**
   * Sends `message`, an outgoing message `{ type, payload, size }`, on a message stream of its own,
   * tagged with `options` (see checkMessageOptions()); see MessageStreamSender.send(), and
   * encodeOutgoingMessageStream() for what throws.
   */
  sendMessageStream(message, signal, options) {
    return this.#sender.send(
      encodeOutgoingMessageStream(this.id, message, this.#maxFrameSize),
      signal,
      options,
    );
  }

  /**
   * Abandons the request message streams that are still being written and that `selection` selects
   * (see supersedeSelection()), and the selected messages that have none yet; see supersede().
   */
  supersedeMessageStreams(selection) {
    this.#sender?.supersede(selection);
  }

  /**
   * Ends the sending direction's message streams: waits for the ones still being written and opens
   * no more. A flow that sends none is done at once.
   */
  finishMessageStreams(signal) {
    return this.#sender === undefined ? Promise.resolve() : this.#sender.finish(signal);
  }

  /** Ends the flow: later messages for it are dropped, and message streams are stopped. */
  release() {
    if (!this.#released) {
      this.#released = true;
      this.#sink = undefined;
      this.#buffered = [];
      if (this.#bufferedArrivals !== undefined) {
        this.#bufferedArrivals = [];
      }
      this.#endpoint.closeFlow(this.id);
      this.#intake?.end();
      this.#sender?.close();
      for (const waiter of this.#waiters) {
        waiter.done();
      }
    }
  }
}

function ignore() {}
