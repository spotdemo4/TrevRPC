import { deferred } from "./async.js";
import {
  encodeMessage,
  mayCompress,
  receivedMessage,
  sessionCompression,
  transportCompression,
} from "./compression.js";
import { transportConnectionMetadata } from "./connection-metadata.js";
import { flowEndpoint, messageFrameSize } from "./datagram.js";
import {
  DefaultMaxFrameSize,
  FrameReader,
  FrameType,
  checkFrameLength,
  encodeDatagramCountFrame,
  encodeOutgoingFrame,
  encodePriorityUpdateFrame,
  encodeRequestFrame,
  encodeStreamCountFrame,
} from "./framing.js";
import { selects, supersedeSelection } from "./message-options.js";
import { normalizeMetadata, validateMetadata } from "./metadata.js";
import { checkPriority, sendOrder } from "./priority.js";
import {
  Code,
  TrevRpcError,
  cancelStreamReason,
  cancelled,
  deadlineExceeded,
  failedPrecondition,
  internal,
  invalidArgument,
  statusError,
  statusFromTransportError,
} from "./status.js";
import {
  CallStreams,
  ReplayCopies,
  mayCompressFields,
  streamBudget,
} from "./stream-compression.js";
import { openWhenAvailable } from "./stream-open.js";

/** Longest delay setTimeout can represent; it fires immediately beyond this. */
const MaxTimerDelayMs = 2_147_483_647;
const MaxUint64 = 0xffffffffffffffffn;

/** Returns the default call options. */
export function defaultCallOptions() {
  return {
    timeoutMs: undefined,
    maxFrameSize: DefaultMaxFrameSize,
    metadata: {},
    signal: undefined,
  };
}

/** Merges override options over resolved base options; metadata merges per key. */
export function mergeCallOptions(base, override = {}) {
  const merged = { ...base };
  for (const [key, value] of Object.entries(override)) {
    if (value !== undefined && key !== "metadata") {
      merged[key] = value;
    }
  }
  if (override.metadata != null) {
    merged.metadata = Object.assign(
      Object.create(null),
      base.metadata,
      normalizeMetadata(override.metadata),
    );
    validateMetadata(merged.metadata);
  }
  return merged;
}

/**
 * Cancellation and deadline for one call. The signal aborts with a TrevRpcError reason: the
 * failure that ended the call, the caller's own status error, DeadlineExceeded, or Cancelled
 * wrapping any other abort reason.
 */
class CallScope {
  #controller = new AbortController();
  #parent;
  #timer;
  /** The `performance.now()` time the call's timeout ends, or undefined without one. */
  #deadline;

  /** timeoutMs must be validated by the caller. */
  constructor({ signal, timeoutMs }) {
    if (signal?.aborted) {
      this.abort(signal.reason);
      return;
    }
    if (signal != null) {
      this.#parent = { signal, listener: () => this.abort(signal.reason) };
      signal.addEventListener("abort", this.#parent.listener, { once: true });
    }
    if (timeoutMs != null) {
      this.#deadline = performance.now() + timeoutMs;
      this.#timer = deadlineTimer(this.#deadline, () =>
        this.abort(deadlineExceeded("RPC deadline exceeded")),
      );
    }
  }

  /** The `performance.now()` time the call's timeout ends, or undefined without one. */
  get deadline() {
    return this.#deadline;
  }

  /**
   * Runs `callback` when the call's deadline passes, whatever the call's outcome by then; the
   * deadline of a call that has no timeout never passes. Returns a function that stops watching.
   */
  watchDeadline(callback) {
    const timer = deadlineTimer(this.#deadline, callback);
    return () => clearTimeout(timer);
  }

  get signal() {
    return this.#controller.signal;
  }

  /** Aborts the call; only the first reason counts. Returns the effective reason. */
  abort(reason) {
    if (!this.signal.aborted) {
      this.settle();
      this.#controller.abort(
        reason instanceof TrevRpcError ? reason : cancelled("RPC cancelled", reason),
      );
    }
    return this.signal.reason;
  }

  /** Stops the deadline and detaches from the caller's signal once the outcome is known. */
  settle() {
    clearTimeout(this.#timer);
    this.#parent?.signal.removeEventListener("abort", this.#parent.listener);
    this.#parent = undefined;
  }
}

/**
 * Starts a timer for `deadline` (a `performance.now()` time), or none if it is unset or too far.
 *
 * @param {number | undefined} deadline
 * @param {() => void} callback
 */
function deadlineTimer(deadline, callback) {
  if (deadline === undefined) {
    return undefined;
  }
  const delay = Math.max(0, deadline - performance.now());
  return delay <= MaxTimerDelayMs ? setTimeout(callback, delay) : undefined;
}

/**
 * One RPC over one bidirectional stream: the request writer, the response frame reader, and the
 * call's cancellation scope. Transport failures surface as TrevRpcError, and once the call is
 * aborted every operation fails with the abort reason.
 */
/** Why sends fail once the server completed the call with OK before the upload ended. */
export const EarlyOk = "the server completed the call before the request stream ended";

export class Call {
  #scope;
  #writer;
  #cancelReader;
  #frames;
  #maxFrameSize;
  #sendClosed = false;
  /** Set once the close of the request side completed. */
  #closeCompleted = false;
  /**
   * The error every request-side operation fails with once the upload was ended, or undefined
   * while it is open.
   */
  #uploadEnded;
  /** Rejectors of the request-side operations waiting for the transport. */
  #pendingUploads = new Set();
  /** The transport error that made the request side fail on its own, or undefined. */
  #uploadFailure;
  /**
   * The call's flow, for its datagrams and message streams, or undefined if its messages all travel
   * on the stream.
   */
  #flow;
  /** Whether request messages are sent as datagrams when they fit. */
  #sendDatagrams = false;
  /**
   * Whether request messages go through the queue that the flush loop sends from, because they may
   * travel as datagrams or on message streams.
   */
  #queueing = false;
  /** The compression state of the session that carries the call, or undefined without one. */
  #compression;
  /** The connection metadata state of the session that carries the call, or undefined without. */
  #connectionMetadata;
  /** The ID of the connection metadata set the REQUEST offered, or zero. */
  #offeredMetadata = 0;
  /** The full protobuf type name of the request messages. */
  #requestType;
  /**
   * What the call accepts on its response messages: a Map from dictionary ID to dictionary, 0 for
   * compression without one; undefined without compression.
   */
  #accept;
  /** Whether request messages may be compressed without a dictionary. */
  #plainRequests = false;
  /** Whether the REQUEST queried the server's dictionaries, so its ANSWER answers the query. */
  #queried = false;
  /** The call's stream compression, or undefined if its method or transport has none. */
  #streams;
  /**
   * Request messages of a call that queues them, for the flush loop, in order: `{ message,
   * options, resolve, reject, dropped }`, where `options` are the message's options (see
   * checkMessageOptions()) and `dropped` is set when supersedeRequests() overtook the message.
   */
  #unsent = [];
  /** The messages the flush loop took from #unsent and has not finished with, in order. */
  #batch = [];
  /** Settles when the flush loop has sent everything queued so far. */
  #sendTail = Promise.resolve();
  #flushing = false;
  /**
   * What the call needs to open itself again, for the replay of a refused optimistic call:
   * `{ transport, request, rpc, connectionMetadata }`, where `connectionMetadata` is the
   * connection metadata set the call carries, or undefined.
   */
  #setup;
  /**
   * The requests an optimistic call has sent, kept until the server accepts or refuses it;
   * undefined once it decided, and on calls that are not optimistic.
   */
  #copies;
  /** Whether the call was optimistic, so its sends and close go through #ordered. */
  #optimistic = false;
  /** Settles once the previous send or close of an optimistic call has written, in call order. */
  #ordered = Promise.resolve();
  /** The replay of a refused optimistic call, once it started. */
  #replaying;
  /** Cancels the response stream while finish() waits for its end, undefined otherwise. */
  #releaseResponse;
  /** Whether the call records when its response messages arrive; see the `arrival` getter. */
  #timed;
  /** The writable side of the call's stream, whose `sendOrder` a priority change sets. */
  #writable;
  /** The writes on the call's current stream that have not completed yet. */
  #writesInFlight = 0;
  /** The sends and closes of an optimistic call that have not written yet, or are writing. */
  #orderedPending = 0;
  /**
   * The latest priority setPriority() gave the call that has yet to go to the server in a
   * PRIORITY_UPDATE frame, or undefined.
   */
  #pendingPriority;
  /**
   * Whether PRIORITY_UPDATE frames may be written now: the stream's REQUEST went out and the
   * request side has not ended or begun to end.
   */
  #updatesOpen = false;
  /**
   * Whether the call holds back the end of its request side until its response ends, as a
   * server-streaming call does that takes priority changes; see holdRequestEnd().
   */
  #holdsEnd = false;

  /**
   * Opens a stream on the transport and sends the REQUEST frame. The request carries the
   * method path and kind; metadata and the wire timeout come from the options. The request
   * message of a unary or server-streaming call, a marshalled body, goes out in the same write.
   *
   * `rpc` describes the method. `rpc.types` holds the full names of its request and response
   * message types, which pick the dictionaries when the transport has compression. `rpc.datagrams`
   * is `{ send, receive }` for a method that marks a direction unreliable, and `rpc.messageStreams`
   * the same for a method that marks a direction droppable or unreliable: the call gets a flow if
   * the session that carries it has datagrams, or message streams. Both depend on that session,
   * which is only known once the stream is open, so then the REQUEST is encoded after that. In
   * `datagrams`, `send` makes the call send request messages as datagrams when they fit, and
   * `receive` makes it accept response datagrams. In `messageStreams`, `send` makes it send
   * request messages on message streams of their own once the server's ANSWER accepted them, and
   * `receive` makes it accept response message streams, and the datagrams of its flow.
   * `rpc.compressStream` is `{ requests, responses }`, the directions the call may
   * stream-compress when the transport has compression, and `rpc.compress` the same for
   * compression without a dictionary. `rpc.priority` is the method's default priority, which
   * `options.priority` overrides: the REQUEST carries it, and the call's stream takes it as its
   * `sendOrder`, which a replay keeps, so the call keeps its place among the calls of its urgency.
   * setPriority() changes it while the call runs.
   *
   * With `timed`, the call records when its response messages arrive, on its stream, in datagrams
   * and on message streams, and a replay keeps doing it; nothing is recorded otherwise.
   */
  static async open(transport, request, message, options, rpc = {}, timed = false) {
    const priority = checkPriority(options.priority) ?? rpc.priority;
    const prioritized = priority === undefined ? request : { ...request, priority };
    const streamOptions =
      priority === undefined ? undefined : { sendOrder: sendOrder(transport, priority) };
    const fields = { ...prioritized, metadata: options.metadata, ...timeoutField(options) };
    // The call carries the connection metadata that is current as it starts, like its own
    // metadata, until it ends: a change while its stream opens or before a replay is for later
    // calls.
    const connectionMetadata = transportConnectionMetadata(transport)?.current;
    // The REQUEST depends on the session that carries the call if it negotiates compression
    // (field compression included), opens a flow or carries connection metadata.
    const perSession =
      rpc.datagrams !== undefined ||
      rpc.messageStreams !== undefined ||
      mayCompress(transport) ||
      mayCompressFields(transport, rpc) ||
      connectionMetadata !== undefined;
    const header = perSession
      ? null
      : encodeRequestFrame(fields, outgoing(message), options.maxFrameSize);
    const scope = new CallScope(options);
    let call;
    try {
      const session = perSession ? {} : undefined;
      const stream = await openStream(transport, scope.signal, session, streamOptions);
      call = new Call(stream, scope, options.maxFrameSize, timed);
      call.#setup = {
        transport,
        request: { ...prioritized, metadata: options.metadata },
        rpc,
        connectionMetadata,
        streamOptions,
      };
      // Compression settings are read once the stream is open: a Channel waiting for them opens
      // none before they are known.
      const compression = header === null ? transportCompression(transport) : undefined;
      await call.#write(
        header ?? call.#requestOnSession(fields, message, session, compression, transport, rpc),
      );
      call.#updatesOpen = call.#uploadEnded === undefined;
      return call;
    } catch (error) {
      if (call !== undefined) {
        call.#releaseSessionState();
      }
      throw scope.abort(failureStatus(error));
    }
  }

  /**
   * Sets the call up on the session that carries it, negotiating compression and opening its
   * flow as the method needs, and encodes the REQUEST with the connection metadata the
   * call carries, offered or referred to as the session needs. A call whose requests may be
   * stream-compressed offers optimistically while the session allows it, unless `replay` says this
   * is the replay of a refused call or the call has a datagram flow, which a replay would need to
   * open again.
   */
  #requestOnSession(fields, message, session, compression, transport, rpc, replay = false) {
    const { types, datagrams, messageStreams, compressStream, compress } = rpc;
    const request = { ...fields };
    if (datagrams !== undefined || messageStreams !== undefined) {
      this.#flow = flowEndpoint(session.key)?.openFlow({
        unreliable: datagrams !== undefined,
        receive: Boolean((messageStreams ?? datagrams).receive),
        send: Boolean(messageStreams?.send),
        inflate: (frame) => this.receivedMessage(frame),
        maxFrameSize: this.#maxFrameSize,
        // Message streams open with the priority the call has when they open, or the urgency of
        // their own message.
        sendOptions: (urgency) => this.#messageStreamOptions(urgency),
        fail: (error) => this.fail(error),
        timed: this.#timed,
      });
      const flow = this.#flow;
      this.#sendDatagrams = flow !== undefined && Boolean(datagrams?.send);
      this.#queueing =
        this.#sendDatagrams || (flow?.streams === true && Boolean(messageStreams?.send));
      if (flow !== undefined) {
        request.datagramFlow = flow.id;
        // Asks the server to send response message streams, and to accept request ones.
        request.messageStreams = flow.streams;
      }
    }
    if (compression !== undefined) {
      this.#compression = sessionCompression(compression, session.key);
      this.#requestType = types.request;
      const negotiation = this.#compression.prepare(types.response, Boolean(compress?.responses));
      Object.assign(request, negotiation.fields);
      this.#accept = negotiation.accept;
      this.#plainRequests = Boolean(compress?.requests);
      this.#queried = negotiation.queried;
    }
    const budget = compressStream === undefined ? undefined : streamBudget(transport);
    if (budget !== undefined && (compression !== undefined || budget.fields)) {
      this.#streams = new CallStreams(compression, budget, compressStream, {
        session: this.#compression,
        requestType: types?.request,
        accept: this.#accept,
        streamsResponse: rpc.streamsResponse,
        maxFrameSize: this.#maxFrameSize,
      });
      const optimistic =
        !replay && this.#flow === undefined && this.#compression?.optimisticStreams === true;
      if (this.#streams.offer(request, optimistic)) {
        this.#copies = new ReplayCopies(budget);
        this.#optimistic = true;
      }
    }
    const set = this.#setup.connectionMetadata;
    if (set !== undefined) {
      this.#connectionMetadata = transportConnectionMetadata(transport).session(session.key);
      const { field, offered } = this.#connectionMetadata.prepare(set);
      this.#offeredMetadata = offered;
      request.connectionMetadata = field;
    }
    return encodeRequestFrame(
      request,
      message === undefined ? undefined : this.#encode(message),
      this.#maxFrameSize,
    );
  }

  /**
   * Encodes a request message for sending: through the call's stream context once that exists,
   * and otherwise compressed when the session's shared set has the dictionary of the request type,
   * or compression without a dictionary where the method allows it. Both are checked per message,
   * so a request stream starts compressing as soon as the server's answer arrives.
   */
  #encode(body) {
    if (body.byteLength > this.#maxFrameSize) {
      return encodeMessage(body);
    }
    const dictionary = this.#compression?.requestCompressor(this.#requestType, this.#plainRequests);
    return this.#streams === undefined
      ? encodeMessage(body, dictionary)
      : this.#streams.encode(body, dictionary);
  }

  /**
   * The message of a received MESSAGE, ZSTD_MESSAGE, ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or
   * ZSTD_FIELD_MESSAGE frame, `{ type, payload }`. A compressed message must use what the call
   * negotiated and fit `maxFrameSize`; it fails with Internal or ResourceExhausted otherwise.
   */
  receivedMessage(frame) {
    if (frame.type === FrameType.ZstdStreamMessage) {
      if (this.#streams === undefined) {
        throw internal("stream-compressed message where stream compression is not enabled");
      }
      return this.#streams.receive(frame.payload, this.#maxFrameSize);
    }
    if (frame.type === FrameType.FieldMessage || frame.type === FrameType.ZstdFieldMessage) {
      if (this.#streams === undefined) {
        throw internal("field-compressed message where field compression is not enabled");
      }
      return this.#streams.receiveFields(frame.type, frame.payload, this.#maxFrameSize);
    }
    return receivedMessage(frame, this.#accept, this.#maxFrameSize);
  }

  /**
   * Records the server's ANSWER to what the REQUEST asked. It answers a dictionary query whole,
   * and must accept an optimistic call; a `stream_compression` answer also lets the session's
   * calls be optimistic again after a refusal. A `field_compression` answer lets the call
   * field-compress its requests from the next one. A `connection_metadata` answer confirms the set
   * the REQUEST offered, so the session's calls refer to it from now on.
   */
  learnAnswers(answer) {
    if (this.#copies !== undefined && !answer.streamCompression) {
      throw internal("ANSWER of an optimistic call did not accept stream compression");
    }
    if (answer.messageStreams) {
      this.#flow?.acceptMessageStreams();
    }
    this.#connectionMetadata?.learn(this.#offeredMetadata, answer);
    if (this.#queried) {
      this.#compression.learn(answer.dictionaries);
    }
    if (answer.fieldCompression) {
      this.#streams?.acceptFields();
    }
    if (answer.streamCompression) {
      this.#streams?.accept();
      if (this.#compression !== undefined) {
        this.#compression.optimisticStreams = true;
      }
    }
    this.#settleCopies("accepted");
  }

  /**
   * Whether the server has yet to accept or refuse the call's optimistic stream compression, so a
   * refusing STATUS can still be replayed.
   */
  get replayable() {
    return this.#copies !== undefined;
  }

  /**
   * Replays a call the server refused: opens a new stream for it with the same REQUEST, not
   * optimistic and with the time left before its deadline, and sends the kept requests and, if the
   * caller closed the request side, its end. Sends waiting meanwhile continue on the new stream.
   * The session stops being optimistic until a call is answered. Resolves once the replay was
   * written; the response is read from the new stream after that.
   */
  replay() {
    const copies = this.#copies;
    this.#copies = undefined;
    this.#compression.optimisticStreams = false;
    this.#replaying = this.#reopen(copies.settle("refused"));
    this.#replaying.catch(() => {});
    return this.#replaying;
  }

  async #reopen(bodies) {
    const { transport, rpc, streamOptions } = this.#setup;
    const { deadline } = this.#scope;
    // Priority changes wait for the new stream's REQUEST, which carries the latest of them.
    this.#updatesOpen = false;
    // The old stream's failures belong to the refused call, not to this one.
    const replayed = cancelStreamReason("RPC replayed");
    this.#cancelReader(replayed).catch(() => {});
    this.#writer.abort(replayed).catch(() => {});
    this.#releaseSessionState();
    const session = {};
    const stream = await openStream(transport, this.signal, session, streamOptions);
    this.#attach(stream);
    if (this.#setup.streamOptions !== streamOptions) {
      // The caller changed the call's priority while the stream opened.
      this.#writable.sendOrder = this.#setup.streamOptions.sendOrder;
    }
    this.#uploadFailure = undefined;
    const timeoutMs =
      deadline === undefined ? undefined : Math.max(0, deadline - performance.now());
    const fields = { ...this.#setup.request, ...timeoutField({ timeoutMs }) };
    const compression = transportCompression(transport);
    this.#pendingPriority = undefined;
    const requesting = this.#write(
      this.#requestOnSession(fields, undefined, session, compression, transport, rpc, true),
    );
    this.#updatesOpen = this.#uploadEnded === undefined && !this.#sendClosed;
    await requesting;
    for (const body of bodies) {
      await this.#write(encodeOutgoingFrame(this.#encode(body), this.#maxFrameSize));
    }
    if (this.#sendClosed && this.#uploadEnded === undefined) {
      await this.#upload(this.#closeRequest());
      this.#closeCompleted = true;
    }
  }

  /** Ends an optimistic call's wait for the server's decision with `outcome`. */
  #settleCopies(outcome) {
    const copies = this.#copies;
    this.#copies = undefined;
    copies?.settle(outcome);
  }

  constructor(stream, scope, maxFrameSize, timed = false) {
    this.#scope = scope;
    this.#maxFrameSize = maxFrameSize;
    this.#timed = timed;
    this.#attach(stream);
    scope.signal.addEventListener("abort", () => this.#teardown(), { once: true });
    if (scope.signal.aborted) {
      this.#teardown();
    }
  }

  /** The call's abort signal. */
  get signal() {
    return this.#scope.signal;
  }

  /**
   * The transport error that made the request side fail on its own, for instance because the
   * server stopped reading it; undefined while the request side works or was ended by the call.
   */
  get uploadFailure() {
    return this.#uploadFailure;
  }

  /** Makes `stream` the one the call writes and reads. */
  #attach(stream) {
    const reader = stream.readable.getReader();
    const writer = stream.writable.getWriter();
    this.#writer = writer;
    this.#writable = stream.writable;
    this.#writesInFlight = 0;
    this.#cancelReader = (reason) => reader.cancel(reason);
    this.#frames = new FrameReader(reader, this.#timed);
    // The transport errors the request side as soon as the server stops reading it.
    writer.closed.catch((error) => {
      if (this.#writer === writer && this.#uploadEnded === undefined) {
        this.#uploadFailure ??= statusFromTransportError(error);
      }
    });
  }

  /** Whether the request side can still be written: not ended, not closed. */
  get uploadOpen() {
    return this.#uploadEnded === undefined && !this.#closeCompleted;
  }

  /** The largest frame the call accepts and sends, in bytes. */
  get maxFrameSize() {
    return this.#maxFrameSize;
  }

  /** The call's flow, or undefined if its messages all travel on the stream. */
  get flow() {
    return this.#flow;
  }

  /**
   * Sends one streaming request message; writes are ordered and apply backpressure. Fails with
   * the error that ended the upload, if any, even while the transport itself is still blocked.
   * On a call that sends datagrams the message goes out as one if it fits. Otherwise it goes on a
   * message stream of its own, once the server accepted them, and on the call's stream before that
   * and without them. Of a call that sends message streams, the promise settles once the message
   * has a stream to open, which waits while the call has as many as it may, and for the session's
   * stream credit. `options` are the message's options, which supersedeRequests() selects it by
   * (see checkMessageOptions()) and whose urgency, if any, its message stream takes in place of the
   * call's; a message on the call's stream, or in a datagram, ignores them.
   */
  sendMessage(body, options) {
    if (this.#uploadEnded !== undefined) {
      return Promise.reject(this.#uploadEnded);
    }
    if (this.#sendClosed) {
      return Promise.reject(failedPrecondition("request stream is closed"));
    }
    if (this.#optimistic) {
      return this.#inOrder((issued) => this.#sendOptimistic(body, issued));
    }
    const message = this.#encode(body);
    if (this.#queueing) {
      try {
        checkFrameLength(message.size, this.#maxFrameSize);
      } catch (error) {
        return Promise.reject(error);
      }
      return this.#upload(
        new Promise((resolve, reject) => {
          this.#unsent.push({ message, options, resolve, reject, dropped: false });
          if (!this.#flushing) {
            this.#flushing = true;
            // Messages sent in the same turn are packed together; nothing waits for a timer.
            this.#sendTail = Promise.resolve().then(() => this.#flush());
          }
        }),
      );
    }
    return this.#write(encodeOutgoingFrame(message, this.#maxFrameSize));
  }

  /**
   * Sends the queued request messages in order: as many as fit into one datagram go together, a
   * message that cannot be a datagram goes on a message stream or, where the call has none, on the
   * call's stream, and so does every message of a datagram that failed to send. Messages queued
   * while a datagram waits for send-buffer space join the next one.
   */
  async #flush() {
    try {
      while (this.#unsent.length > 0) {
        if (this.#uploadEnded !== undefined) {
          throw this.#uploadEnded;
        }
        this.#batch = this.#takeBatch();
        if (
          this.#batch.length === 0 ||
          !(await this.#flow.send(this.#batch.map(messageOf), this.signal))
        ) {
          // Not a datagram: a head message that never fits, a datagram that failed to send, or a
          // direction without datagrams.
          if (this.#batch.length === 0) {
            this.#batch = [this.#unsent.shift()];
          }
          for (const { message, options, dropped } of this.#batch) {
            if (!this.#flow.sendsStreams) {
              await this.#writeStream(encodeOutgoingFrame(message, this.#maxFrameSize));
            } else if (!dropped) {
              await this.#flow.sendMessageStream(message, this.signal, options);
            }
            // A message that supersedeRequests() overtook while it was in a datagram that failed,
            // or behind another message waiting for its stream, has no stream, and is dropped.
            // The `dropped` of the messages after this one can change while it waits, so each is
            // read when its turn comes.
          }
        }
        const sent = this.#batch;
        this.#batch = [];
        for (const item of sent) {
          item.resolve();
        }
      }
    } catch (error) {
      const failed = [...this.#batch, ...this.#unsent.splice(0)];
      this.#batch = [];
      for (const item of failed) {
        item.reject(error);
      }
    } finally {
      this.#flushing = false;
      this.#flushPriority();
    }
  }

  /**
   * Removes the longest run of queued messages from the front that fits one datagram, at least
   * one if the head fits alone; empty if the call sends no datagrams, or the head cannot be one.
   */
  #takeBatch() {
    if (!this.#sendDatagrams) {
      return [];
    }
    let room = this.#flow.frameRoom;
    let count = 0;
    while (count < this.#unsent.length) {
      const { message } = this.#unsent[count];
      const size = messageFrameSize(message);
      if (message.size > this.#maxFrameSize || size > room) {
        break;
      }
      room -= size;
      count += 1;
    }
    return this.#unsent.splice(0, count);
  }

  /**
   * Runs `operation(issued)` after the previous send or close of an optimistic call has written,
   * so they reach the stream in call order even when one waits; `operation` calls `issued` once
   * it has written.
   */
  #inOrder(operation) {
    const previous = this.#ordered;
    const { promise, resolve: issued } = deferred();
    this.#ordered = promise;
    this.#orderedPending += 1;
    return previous
      .then(() => operation(issued))
      .finally(() => {
        issued();
        this.#orderedPending -= 1;
        this.#flushPriority();
      });
  }

  /**
   * Sends a request of an optimistic call. Until the server decides, the request is kept for a
   * replay; one that does not fit waits for the decision. A request written to a stream the
   * server then refused does not fail: the replay sends it again.
   */
  async #sendOptimistic(body, issued) {
    let copies;
    for (;;) {
      if (this.#uploadEnded !== undefined) {
        throw this.#uploadEnded;
      }
      if (this.#replaying !== undefined) {
        await this.#replaying;
      }
      if (this.#copies === undefined) {
        break;
      }
      if (this.#copies.keep(body)) {
        copies = this.#copies;
        break;
      }
      await this.#copies.decided;
    }
    const writing = this.#write(encodeOutgoingFrame(this.#encode(body), this.#maxFrameSize));
    issued();
    await this.#survivingRefusal(writing, copies);
  }

  /**
   * Waits for a write of an optimistic call. If it fails while the server's decision was pending
   * and the server then refused the call, the replay covers it: this waits for the replay instead.
   */
  async #survivingRefusal(writing, copies) {
    try {
      return await writing;
    } catch (error) {
      if (copies !== undefined && (await copies.decided) === "refused") {
        await this.#replaying;
        return undefined;
      }
      throw error;
    }
  }

  /** Finishes the request stream gracefully. */
  closeSend() {
    if (this.#sendClosed) {
      return Promise.resolve();
    }
    this.#sendClosed = true;
    if (this.#optimistic) {
      return this.#inOrder(async (issued) => {
        if (this.#replaying !== undefined) {
          // A replay in progress ends the new stream itself; after one, the stream is ended here.
          issued();
          await this.#replaying;
          if (!this.#closeCompleted) {
            await this.#upload(this.#closeRequest());
            this.#closeCompleted = true;
          }
          return;
        }
        const copies = this.#copies;
        const closing = this.#upload(this.#closeRequest());
        issued();
        await this.#survivingRefusal(closing, copies);
        this.#closeCompleted = true;
      });
    }
    // Sends in flight go first, so the stream does not end before them.
    const closing = this.#queueing
      ? this.#sendTail.then(() => this.#closeRequest())
      : this.#closeRequest();
    return this.#upload(closing).then(() => {
      this.#closeCompleted = true;
    });
  }

  /**
   * Ends the request stream normally, once the message streams are all ended. A call that sent
   * datagrams writes DATAGRAM_COUNT right before the end, and one that ended message streams
   * STREAM_COUNT after it, in one write, so the server waits for those still on their way instead
   * of dropping them.
   */
  #closeRequest() {
    const finishing = this.#flow?.finishMessageStreams(this.signal);
    return finishing === undefined
      ? this.#closeStream()
      : finishing.then(() => this.#closeStream());
  }

  #closeStream() {
    // A priority change made before the caller closed the request side goes out ahead of its end.
    this.#writePendingPriority();
    this.#updatesOpen = false;
    const datagrams = this.#flow?.sent ?? 0;
    const streams = this.#flow?.streamsSent ?? 0;
    if (datagrams === 0 && streams === 0) {
      return this.#writer.close();
    }
    const counts = [];
    if (datagrams > 0) {
      counts.push(encodeDatagramCountFrame(datagrams));
    }
    if (streams > 0) {
      counts.push(encodeStreamCountFrame(streams));
    }
    return Promise.all([this.#writer.write(joined(counts)), this.#writer.close()]);
  }

  /**
   * Abandons the call's request messages that the runtime holds but did not send yet and that
   * `filters` select (see supersedeSelection(); none select every message): the message streams
   * that are still being written are reset with code 1, and the messages that wait for a slot
   * among the call's streams or for stream credit, which have no stream yet, are dropped. Streams
   * that were ended with FIN are left alone, and stay counted, and so are the messages the filters
   * do not select. Messages sent afterwards are not affected, except that a `beforeGroup` filter
   * lasts: every message of a lower group that the call takes for a message stream afterwards is
   * dropped too (sending it succeeds), which reaches the messages the application or the flush
   * loop had not handed over yet; the floor only rises (see MessageStreamSender.supersede()).
   * Datagrams cannot be taken back, and neither are messages that travel on the call's stream. It
   * does nothing for a call that has no message streams (yet). Throws for a filter that is not
   * one, even then.
   */
  supersedeRequests(filters) {
    const selection = supersedeSelection(filters);
    const flow = this.#flow;
    if (flow === undefined || !flow.sendsStreams) {
      return;
    }
    // Queued messages that would go on a message stream have no stream yet.
    const kept = [];
    for (const item of this.#unsent) {
      if (selects(selection, item.options) && !this.#fitsDatagram(item.message)) {
        item.dropped = true;
        item.resolve();
      } else {
        kept.push(item);
      }
    }
    this.#unsent = kept;
    // Messages the flush loop took already may still fall back to message streams, in turn.
    for (const item of this.#batch) {
      item.dropped ||= selects(selection, item.options);
    }
    flow.supersedeMessageStreams(selection);
  }

  /** Whether `message` alone goes in a datagram, if the call has any. */
  #fitsDatagram(message) {
    return (
      this.#sendDatagrams &&
      message.size <= this.#maxFrameSize &&
      messageFrameSize(message) <= this.#flow.frameRoom
    );
  }

  /**
   * Reads the next known response frame as `{ type, payload }`, or null if the stream ended
   * cleanly. Unknown frames are skipped.
   */
  readFrame() {
    return this.#guard(this.#frames.readFrame(this.#maxFrameSize));
  }

  /**
   * Reads the next known response frame like readFrame() if it was received in full already, and
   * returns undefined without waiting otherwise; see FrameReader.tryReadFrame. Call it only while
   * no readFrame() is pending.
   */
  tryReadFrame() {
    this.signal.throwIfAborted();
    try {
      return this.#frames.tryReadFrame(this.#maxFrameSize);
    } catch (error) {
      throw statusFromTransportError(error);
    }
  }

  /** Whether the call records when its response messages arrive. */
  get timed() {
    return this.#timed;
  }

  /**
   * When the message frame that readFrame() or tryReadFrame() returned last arrived on the call's
   * stream, `{ firstByteAt, lastByteAt, wireSize, laterBytes }` as FrameReader.arrival says;
   * undefined unless the call is timed. Read it right after the frame, before the next read.
   */
  get arrival() {
    return this.#frames.arrival;
  }

  /**
   * Ends the call after its final status was received: `error` for a failed call, undefined for
   * an OK one. An unfinished upload stops: pending and later sends fail with `error`, or with a
   * Cancelled status saying the server completed the call early, and the request side is reset.
   * A request side the caller already closed is left to finish, since the server either read all
   * of it or stops it after its STATUS (see the wire format): resetting it would only cost the
   * transport, and a browser's WebTransport a round trip to its network service, on every call.
   * The rest of the response stream is drained in the background: unknown frames are skipped,
   * and a known frame after STATUS cancels the stream without changing the outcome.
   */
  finish(error) {
    this.#scope.settle();
    this.#releaseSessionState();
    if (this.#holdsEnd && !this.#sendClosed) {
      this.#endHeldRequest();
    } else if (!this.#sendClosed || this.#uploadEnded !== undefined) {
      this.#endUpload(error ?? cancelled(EarlyOk), cancelStreamReason("RPC completed"));
    }
    // The outcome is known, but the stream is only free once the server ends it: the call's
    // deadline and close() bound that wait, and so does a known frame after STATUS.
    const stopWatching = this.#scope.watchDeadline(() => this.releaseResponse());
    this.#releaseResponse = () => {
      this.#cancelReader(cancelStreamReason("RPC completed")).catch(() => {});
    };
    const ended = () => {
      this.#releaseResponse = undefined;
      stopWatching();
    };
    this.#frames.expectEnd(this.#maxFrameSize).then(ended, () => {
      this.releaseResponse();
      ended();
    });
  }

  /**
   * Cancels the response stream of a finished call that is still waiting for the server to end
   * it; pending reads complete as the end of the stream. Does nothing in any other state.
   */
  releaseResponse() {
    this.#releaseResponse?.();
  }

  /**
   * Makes the call hold back the end of its request side, which a call whose requests do not
   * stream would otherwise end with its request message, so that setPriority() can still send
   * PRIORITY_UPDATE frames: finish() ends it once the response ended, and a cancelled or failed
   * call resets it. For a server-streaming call with the `priorityUpdates` option, before its
   * response is read.
   */
  holdRequestEnd() {
    this.#holdsEnd = true;
  }

  /**
   * Ends the request side that holdRequestEnd() held open, after the final status: with a FIN, or,
   * while a write is still in flight, which may be blocked and leave part of a frame, with a reset.
   * The server stops the request side after its STATUS, so neither can fail the call.
   */
  #endHeldRequest() {
    this.#sendClosed = true;
    this.#updatesOpen = false;
    this.#pendingPriority = undefined;
    if (this.#writesInFlight > 0) {
      this.#writer.abort(cancelStreamReason("RPC completed")).catch(() => {});
    } else {
      this.#writer.close().catch(() => {});
    }
  }

  /**
   * Changes the call's priority while it runs, to `priority`, validated as the `priority` call
   * option is: InvalidArgument if it is not one. The call's own stream and the request message
   * streams it opens from now on take the new `sendOrder` at once, a replay's REQUEST carries it,
   * and a PRIORITY_UPDATE frame tells the server, on the request stream in order with the request
   * messages: right away if nothing is being written, and otherwise once the writes in flight
   * completed, or ahead of the next request written, whichever comes first. Changes made
   * meanwhile go out as one, the latest. It never waits, and does nothing once the request side
   * was closed or ended, so a change made before closeSend() still goes out ahead of the end.
   */
  setPriority(priority) {
    if (priority == null) {
      throw invalidArgument("setPriority needs a priority");
    }
    const checked = checkPriority(priority);
    if (this.#sendClosed) {
      return;
    }
    const streamOptions = { sendOrder: sendOrder(this.#setup.transport, checked) };
    this.#setup.request = { ...this.#setup.request, priority: checked };
    this.#setup.streamOptions = streamOptions;
    this.#writable.sendOrder = streamOptions.sendOrder;
    this.#pendingPriority = checked;
    this.#flushPriority();
  }

  /**
   * The options a message stream opens with: the call's current ones for a message without an
   * urgency of its own, else the `sendOrder` of that urgency with the call's incremental flag,
   * which is set if the call has no priority, as it ranks as incremental. A later change of the
   * call's priority does not touch it, as it takes only the streams that open afterwards.
   */
  #messageStreamOptions(urgency) {
    if (urgency === undefined) {
      return this.#setup.streamOptions;
    }
    const incremental = this.#setup.request.priority?.incremental ?? true;
    return { sendOrder: sendOrder(this.#setup.transport, { urgency, incremental }) };
  }

  /** Writes the pending priority change unless the request stream is busy; see setPriority(). */
  #flushPriority() {
    if (this.#writesInFlight === 0 && !this.#flushing && this.#orderedPending === 0) {
      this.#writePendingPriority();
    }
  }

  /** Writes the pending priority change, if there is one and updates may be written now. */
  #writePendingPriority() {
    const priority = this.#pendingPriority;
    if (priority === undefined || !this.#updatesOpen) {
      return;
    }
    this.#pendingPriority = undefined;
    // A write that fails fails the request side, which the call's sends and response report.
    this.#writeTracked(encodePriorityUpdateFrame(priority)).catch(() => {});
  }

  /** Writes `bytes` on the request stream, after the pending priority change, if any. */
  #writeStream(bytes) {
    this.#writePendingPriority();
    return this.#writeTracked(bytes);
  }

  /**
   * Writes `bytes` on the request stream, and counts the write as in flight until it completes;
   * the pending priority change goes out once the stream has nothing in flight.
   */
  #writeTracked(bytes) {
    const writer = this.#writer;
    const writing = writer.write(bytes);
    this.#writesInFlight += 1;
    const done = () => {
      // The writes of a replayed call's old stream no longer count.
      if (this.#writer === writer) {
        this.#writesInFlight -= 1;
        this.#flushPriority();
      }
    };
    writing.then(done, done);
    return writing;
  }

  /** Cancels the call on behalf of the caller; any reason becomes a Cancelled status. */
  cancel(reason) {
    this.#scope.abort(reason);
  }

  /** Fails the call, tearing down both stream directions. Returns the effective error. */
  fail(error) {
    return this.#scope.abort(failureStatus(error));
  }

  #write(bytes) {
    return this.#upload(this.#writeStream(bytes));
  }

  /**
   * Waits for a write or close of the request side. Ending the upload settles it at once: a
   * transport blocked on flow control does not act on an abort while the write is in flight.
   */
  #upload(operation) {
    const writer = this.#writer;
    return new Promise((resolve, reject) => {
      this.#pendingUploads.add(reject);
      operation.then(
        (value) => {
          this.#pendingUploads.delete(reject);
          if (this.signal.aborted) {
            reject(this.signal.reason);
          } else {
            resolve(value);
          }
        },
        (error) => {
          this.#pendingUploads.delete(reject);
          reject(this.#uploadError(error, writer));
        },
      );
    });
  }

  /**
   * Maps a failed request-side operation on `writer` to the call's error. Only the stream the call
   * still writes records the upload failure; a replayed call's old stream does not.
   */
  #uploadError(error, writer) {
    if (this.signal.aborted) {
      return this.signal.reason;
    }
    if (error === this.#uploadEnded) {
      return error;
    }
    if (writer !== this.#writer) {
      return statusFromTransportError(error);
    }
    this.#uploadFailure ??= statusFromTransportError(error);
    return this.#uploadFailure;
  }

  /** Stops the request side with `error` for everything waiting on it; only the first call counts. */
  #endUpload(error, abortReason = error) {
    if (this.#uploadEnded !== undefined) {
      return;
    }
    this.#uploadEnded = error;
    this.#sendClosed = true;
    this.#updatesOpen = false;
    this.#pendingPriority = undefined;
    this.#writer.abort(abortReason).catch(() => {});
    const pending = [...this.#pendingUploads];
    this.#pendingUploads.clear();
    for (const reject of pending) {
      reject(error);
    }
  }

  async #guard(operation) {
    let result;
    try {
      result = await operation;
    } catch (error) {
      throw this.signal.aborted ? this.signal.reason : statusFromTransportError(error);
    }
    // Cancelling the reader completes pending reads as end-of-stream instead of rejecting them.
    this.signal.throwIfAborted();
    return result;
  }

  /**
   * Ends the datagram flow and frees the stream compression contexts, if any; every way a call
   * ends gets here.
   */
  #releaseSessionState() {
    this.#flow?.release();
    this.#streams?.close();
    this.#settleCopies("ended");
  }

  /**
   * Abandons the call's stream: both directions reset with the cancel code, so that the server
   * ends the call as Cancelled. The response side goes first, which cancels the call on the server,
   * before the reset of the request side reaches a handler waiting for the next request.
   */
  #teardown() {
    this.#releaseSessionState();
    const streamReason = cancelStreamReason("RPC cancelled");
    this.#cancelReader(streamReason).catch(() => {});
    this.#endUpload(this.signal.reason, streamReason);
  }
}

/**
 * Opens a bidirectional stream. A call whose setup depends on its session passes `session`, which
 * receives that session as its `key`, so the compression state and the flow belong to the
 * connection that carries the call and not to one a reconnect swapped in later. A
 * call with a priority passes `streamOptions` with its `sendOrder`; one without leaves the stream
 * at the default, which ranks as urgency 3, incremental. A stream the browser refuses for want of
 * stream credit is opened again (see openWhenAvailable).
 */
async function openStream(transport, signal, session, streamOptions) {
  const stream = await openWhenAvailable({
    start: () => startStream(transport, session, streamOptions),
    discard: discardStream,
    signal,
  });
  // The signal may have aborted after the stream opened but before this continuation ran, when
  // nothing is attached to the stream yet to tear it down.
  if (signal.aborted) {
    discardStream(stream);
    throw signal.reason;
  }
  return stream;
}

/** Resets a stream nothing uses: both directions, with the cancel code. */
function discardStream(stream) {
  const reason = cancelStreamReason("RPC cancelled");
  stream.readable.cancel(reason).catch(() => {});
  stream.writable.abort(reason).catch(() => {});
}

function messageOf(item) {
  return item.message;
}

/** The bytes of `parts` one after the other; a single part is returned as it is. */
function joined(parts) {
  if (parts.length === 1) {
    return parts[0];
  }
  const bytes = new Uint8Array(parts.reduce((size, part) => size + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.byteLength;
  }
  return bytes;
}

/** A request message body as an uncompressed outgoing message, or undefined. */
function outgoing(body) {
  return body === undefined ? undefined : encodeMessage(body);
}

/**
 * Opens a stream as openStream() describes, with `streamOptions`, WebTransport's
 * `createBidirectionalStream` options; a transport that throws rejects instead.
 */
async function startStream(transport, session, streamOptions) {
  if (session === undefined) {
    return transport.createBidirectionalStream(streamOptions);
  }
  if (typeof transport.createBidirectionalStreamWithSession === "function") {
    return transport
      .createBidirectionalStreamWithSession(streamOptions)
      .then(({ stream, session: opened }) => {
        session.key = opened;
        return stream;
      });
  }
  // A WebTransport session used directly: the stream opened right now belongs to it.
  session.key = transport;
  return transport.createBidirectionalStream(streamOptions);
}

/** Status errors describe themselves; anything else reaching the call is an internal bug. */
function failureStatus(error) {
  return error instanceof TrevRpcError
    ? error
    : statusError(Code.Internal, error?.message ?? String(error), {}, error);
}

/**
 * Validates a call timeout and returns the request field for it. Zero means unset on the wire, so
 * a zero timeout is sent as 1ns.
 */
function timeoutField({ timeoutMs }) {
  if (timeoutMs == null) {
    return {};
  }
  if (!(timeoutMs >= 0 && Number.isFinite(timeoutMs))) {
    throw invalidArgument("RPC timeout must be a non-negative finite number of milliseconds");
  }
  const nanos = BigInt(Math.ceil(timeoutMs)) * 1_000_000n;
  if (nanos > MaxUint64) {
    throw invalidArgument("RPC timeout does not fit in 64-bit nanoseconds");
  }
  return { timeoutNanos: nanos === 0n ? 1n : nanos };
}
