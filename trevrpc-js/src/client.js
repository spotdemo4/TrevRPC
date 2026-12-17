import { deferred } from "./async.js";
import { Call, EarlyOk, defaultCallOptions, mergeCallOptions } from "./call.js";
import { DatagramCountWaitMs } from "./datagram.js";
import {
  FrameType,
  decodeDatagramCount,
  decodeStreamCount,
  decodeWireMessage,
  marshalMessage,
  unmarshalMessage,
} from "./framing.js";
import { interceptCall, interceptorList } from "./interceptor.js";
import { checkMessageOptions } from "./message-options.js";
import { validateMetadata } from "./metadata.js";
import { methodSettings } from "./method-options.js";
import { Code, cancelled, internal, invalidArgument, statusError } from "./status.js";
import { requestValidation } from "./validator.js";
import { RpcAnswer, RpcHeaders, RpcStatus } from "./wire.js";

/**
 * Creates a client for `service`, a service descriptor that protoc-gen-es generates, with one
 * function per method, named by the method's `localName`. Its calls run the interceptors of the
 * transport, then those of `options.interceptors`, `options.validator` checks the request
 * messages they send, and `options.codecs` encode and decode the messages of their types.
 */
export function createClient(service, transport, options = {}) {
  if (service?.kind !== "service" || !Array.isArray(service.methods)) {
    throw invalidArgument("createClient needs a protobuf-es service descriptor");
  }
  const { interceptors: clientInterceptors, validator, codecs, ...callOptions } = options;
  const codecOf = codecsBySchema(codecs);
  const defaults = mergeCallOptions(defaultCallOptions(), callOptions);
  const interceptors = [
    ...interceptorList(transport.interceptors, "transport interceptors"),
    ...interceptorList(clientInterceptors, "interceptors"),
  ];
  const client = {};

  for (const method of service.methods) {
    const settings = methodSettings(method);
    // The wire method path, computed once per method rather than per call.
    const path = `/${service.typeName}/${method.name}`;
    const rpc = {
      requestType: method.input,
      responseType: method.output,
      // The generated codecs of the request and response types, or undefined for protobuf-es.
      requestCodec: codecOf.get(method.input),
      responseCodec: codecOf.get(method.output),
      // Checks each request message once it is encoded, or undefined to send them unchecked.
      validate: requestValidation(validator, method.input),
      // Full protobuf names, which pick the compression dictionaries.
      types: { request: method.input.typeName, response: method.output.typeName },
      // The REQUEST fields of every call: the method path and kind.
      requestFields: { method: path, kind: settings.rpcKind },
      streamsRequest: settings.streamsRequest,
      streamsResponse: settings.streamsResponse,
      datagrams: settings.datagrams,
      messageStreams: settings.messageStreams,
      compressStream: settings.compressStream,
      compress: settings.compress,
      // The method's default priority, which a call's `priority` option overrides.
      priority: settings.priority,
    };
    const resolve = (override) => mergeCallOptions(defaults, override);
    const shape = MethodShapes[settings.kind];
    const info = {
      method: path,
      service: service.typeName,
      name: method.name,
      kind: settings.kind,
      descriptor: method,
    };
    const call =
      interceptors.length === 0
        ? async (request, override) => openCall(transport, rpc, shape, request, resolve(override))
        : async (request, override) =>
            interceptCall(
              interceptors,
              info,
              resolve(override),
              (options) => openCall(transport, rpc, shape, request, options),
              shape.ended,
            );
    client[method.localName] = settings.streamsRequest
      ? (override) => call(undefined, override)
      : call;
  }

  return client;
}

/**
 * The codecs of the `codecs` client option, by message type. A codec is used only for the very
 * schema it was generated with: the one its `_trevrpc.js` imports from the `_pb.js` the service
 * comes from. Of several codecs of one type, the first is used.
 */
function codecsBySchema(codecs) {
  const bySchema = new Map();
  if (codecs == null) {
    return bySchema;
  }
  if (typeof codecs[Symbol.iterator] !== "function" || typeof codecs === "string") {
    throw invalidArgument("codecs must be an array of message codecs");
  }
  for (const codec of codecs) {
    if (
      codec?.schema?.kind !== "message" ||
      typeof codec.encode !== "function" ||
      typeof codec.decode !== "function"
    ) {
      throw invalidArgument(
        "codecs must hold the message codecs that protoc-gen-trevrpc-js generates",
      );
    }
    if (!bySchema.has(codec.schema)) {
      bySchema.set(codec.schema, codec);
    }
  }
  return bySchema;
}

/**
 * What each kind of RPC returns once its call is open, given the call: the response, the response
 * stream, or the call for sending requests; for streaming calls, what settles when the call ends
 * after it started; and whether the `priorityUpdates` option applies, which only a server-streaming
 * call needs to change its priority while it runs.
 */
const MethodShapes = Object.freeze({
  __proto__: null,
  unary: {
    open: (call) => receiveSingleResponse(call, "unary"),
  },
  serverStreaming: {
    open: (call) => new ResponseStream(call),
    ended: (stream) => stream.status,
    timed: true,
    priorityUpdates: true,
  },
  clientStreaming: {
    open: (call) => new ClientStreamingCall(call),
    ended: (call) => call.status,
  },
  bidirectionalStreaming: {
    open: (call) => call,
    ended: (call) => call.status,
    timed: true,
  },
});

/**
 * Starts a call of the method `rpc` describes, of the kind `shape` describes. A method whose
 * request does not stream takes `request`, which goes out with the REQUEST, and closes its request
 * side in the background, as the response decides the outcome; a server-streaming call with the
 * `priorityUpdates` option holds it open for priority changes until the response ends instead.
 */
async function openCall(transport, rpc, shape, request, options) {
  const body = rpc.streamsRequest
    ? undefined
    : marshalMessage(rpc.requestType, request, rpc.validate, rpc.requestCodec);
  // Only streaming responses have a timed receive; the option does nothing for the other calls.
  const timed = shape.timed === true && Boolean(options.messageTiming);
  const holdsEnd = shape.priorityUpdates === true && Boolean(options.priorityUpdates);
  const opened = await Call.open(transport, rpc.requestFields, body, options, rpc, timed);
  if (holdsEnd) {
    opened.holdRequestEnd();
  }
  const call = new BidirectionalStreamingCall(opened, rpc, options);
  if (!rpc.streamsRequest && !holdsEnd) {
    call.closeSend().catch(() => {});
  }
  return await shape.open(call);
}

/**
 * Receives the single response message of a unary or client-streaming call, then its final
 * status. A second message fails the call immediately; none at all is an internal error.
 */
async function receiveSingleResponse(stream, kind) {
  let message;
  let count = 0;
  for (;;) {
    const next = await stream.recv();
    if (next === undefined) {
      break;
    }
    count += 1;
    if (count > 1) {
      const error = internal(`${kind} RPC returned more than one response message`);
      await stream.close(error);
      throw error;
    }
    message = next;
  }
  if (count !== 1) {
    throw internal(`${kind} RPC returned no response message`);
  }
  await stream.status;
  return message;
}

/**
 * How much of a response the call reads ahead of recv() while it is still uploading: at most this
 * many frames or bytes are queued before reading pauses and the transport's flow control applies
 * to a caller that does not receive. The byte bound is checked before each read, so the queue can
 * exceed it by at most one frame, which is at most `maxFrameSize`. Without a bound a caller that
 * only sends could be made to buffer a whole response.
 */
const ReadAheadFrames = 32;
const ReadAheadBytes = 1 << 20;

/** What acceptFrame() returns for the refusal of an optimistic call, which the caller replays. */
const Replay = Symbol("replay");

/**
 * A bidirectional-streaming RPC. Messages are received with recv() or async iteration. The call
 * ends with the server's final status: a non-OK status makes recv() throw it, and `status`
 * settles with the final status or the error that ended the call. `headers` resolves once the
 * first response frame after any ANSWER arrived; reading it starts that read, so headers are
 * available before the first message.
 *
 * While the request side is open, the response is read ahead of recv() (see ReadAheadFrames), so
 * a final status reaches a caller that is only sending. It stops the upload at once: pending and
 * later sends fail with the non-OK status, or with Cancelled if the status is OK. A call that
 * does not stream its request reads only what recv() or `headers` ask for.
 *
 * The final status settles the outcome as soon as it is read. Responses read before it are still
 * delivered in order, and the call's deadline and abort signal no longer apply to it.
 *
 * recvAvailable() and batches() receive in batches: every response message that is available
 * without waiting, in one array. They are for callers that process messages in bulk, such as a
 * view that renders a stream, and avoid the promise turns that receiving each message costs.
 *
 * A call started with the `messageTiming` option records when each response message arrived, which
 * recvTimed() returns with the message; see MessageTiming in index.d.ts. Other receives return the
 * messages alone, and a call without the option records nothing.
 *
 * The call options' `onResponseHeaders` is called with the headers when the first frame after
 * ANSWER is read, and `onResponseMetadata` with the trailing metadata when the final status is
 * OK. A callback that throws fails the call.
 *
 * A call that stream-compresses its requests optimistically and is refused by the server is
 * replayed without that, transparently: the caller's sends and the response continue on the
 * replay.
 */
class BidirectionalStreamingCall {
  #call;
  #rpc;
  /** Whether the request side streams, so that responses are read ahead of recv(). */
  #streamsRequest;
  /** Serializes recv() so concurrent callers never interleave frame reads. */
  #reads = Promise.resolve();
  /** Response messages read ahead of recv(), in order. */
  #queue = [];
  /**
   * The arrivals of #queue, in step with it: `{ firstByteAt, lastByteAt, wireSize, laterBytes }`
   * of each message. It exists only for a call that records them, and costs no other call
   * anything.
   */
  #arrivals;
  #queuedBytes = 0;
  /**
   * What ends the response, delivered by recv() after the queued messages: `{ status, error }`
   * for the final status (error unless OK) or `{ error }` for a failed stream.
   */
  #terminal;
  /** An error that ended the call out of order, such as an abort; queued messages are dropped. */
  #failure;
  #failingInOrder = false;
  #outcomeSettled = false;
  #pumping = false;
  /**
   * The call's flow when its responses may arrive as datagrams or on message streams, else
   * undefined. The flow connects once HEADERS (or the first frame that implies them) was read;
   * until then datagrams buffer and message streams stay unread beyond a limit.
   */
  #flow;
  /** What the flow delivers into: the datagrams and the message streams of the responses. */
  #sink = {
    datagram: (payload, arrival) => this.#onDatagram(payload, arrival),
    stream: (payload, arrival) => this.#onStreamMessage(payload, arrival),
  };
  /** The count a DATAGRAM_COUNT frame announced: the datagrams the server sent; else undefined. */
  #datagramCount;
  /** The count a STREAM_COUNT frame announced: the message streams the server ended; else undefined. */
  #streamCount;
  /**
   * The final status, read but not yet reported because datagrams or message streams that the
   * counts announced are still missing; undefined otherwise. While it is set the pump waits for
   * them instead of reading.
   */
  #ending;
  /** Receivers waiting for a frame. */
  #demand = 0;
  #headersWanted = false;
  #sawAnswer = false;
  #sawHeaders = false;
  #sawMessage = false;
  /** Receivers of a batch waiting for messages, for which the pump reads all it has buffered. */
  #batching = 0;
  /** Settles on every change a waiter may care about. */
  #changed = deferred();
  #status = deferred();
  #headers = deferred();
  #onResponseHeaders;
  #onResponseMetadata;
  /** Whether the headers were handed to onResponseHeaders. */
  #headersReported = false;

  /** The final status, or the error that ended the call. */
  status = this.#status.promise;

  constructor(call, rpc, options) {
    this.#call = call;
    this.#rpc = rpc;
    this.#streamsRequest = rpc.streamsRequest;
    this.#arrivals = call.timed ? [] : undefined;
    this.#onResponseHeaders = options.onResponseHeaders;
    this.#onResponseMetadata = options.onResponseMetadata;
    this.#flow = rpc.messageStreams?.receive ? call.flow : undefined;
    this.status.catch(() => {});
    this.#headers.promise.catch(() => {});
    call.signal.addEventListener(
      "abort",
      () => {
        if (!this.#failingInOrder) {
          this.#settleFailure(call.signal.reason);
        }
      },
      { once: true },
    );
    if (call.signal.aborted) {
      this.#settleFailure(call.signal.reason);
    } else {
      this.#kick();
    }
  }

  /**
   * The response headers, empty when the server sent none. Settles when the first frame after
   * ANSWER arrives, or rejects with the error that ended the call first.
   */
  get headers() {
    this.#headersWanted = true;
    this.#kick();
    return this.#headers.promise;
  }

  /**
   * Sends one request message. Fails with the server's final status if the server ended the
   * call, as soon as it is known; with Cancelled if that status is OK; and with the error that
   * ended the call otherwise. A message that cannot be encoded, or that the client's validator
   * rejects, fails with InvalidArgument (or the validator's status) and is not sent; the call
   * goes on.
   *
   * `options`, `{ group, layer, urgency }`, tag the message for supersedeRequests() to select it
   * by, on a call whose messages travel on message streams (see supersedeRequests()); group and
   * layer are 0 when left out. `urgency`, from 0, most urgent, to 7 (larger integers count as 7),
   * gives the message's own stream that urgency in place of the call's, with the call's
   * incremental flag (incremental for a call without a priority), and keeps it when setPriority()
   * changes the call's priority; left out, the stream takes the call's priority. It matters only
   * on transports that schedule streams by `sendOrder`, and not to datagrams. The options never
   * leave the client. A group that is not a non-negative safe integer, a layer that is not an
   * integer from 0 to 255, or an urgency that is not a non-negative integer fails with TypeError or
   * RangeError, and the message is not sent.
   */
  async send(message, options) {
    const tag = checkMessageOptions(options);
    // Each message goes out in a MESSAGE frame of its own, which can be written in front of it,
    // unless the method sends request messages as datagrams or on message streams, which copy them.
    const body = marshalMessage(
      this.#rpc.requestType,
      message,
      this.#rpc.validate,
      this.#rpc.requestCodec,
      !this.#rpc.messageStreams?.send,
    );
    try {
      await this.#call.sendMessage(body, tag);
    } catch (error) {
      throw await this.#explainUploadFailure(error);
    }
  }

  /**
   * Abandons the request messages that the client still holds on their way to the server, because
   * newer ones made them worthless, such as a fresh snapshot of state or a newer video frame. It
   * is for a call whose method has `request_delivery` `DELIVERY_DROPPABLE` or
   * `DELIVERY_UNRELIABLE`, on a session with message streams and a server that accepted them in
   * its ANSWER (see "Message Streams" in the wiki's Protocol and Wire Format).
   *
   * It affects only the messages already handed to the runtime that travel on message streams:
   * every message stream that has not been ended yet, which is one still being written or
   * waiting for stream credit, is reset with code 1, so the server drops its message and it is
   * left out of the STREAM_COUNT that ends the requests; and a message that has no stream yet,
   * because the call has as many open as it may or the session has no credit, is dropped. A
   * message whose stream was ended is never reset, even before the server has read it: it
   * arrives, however long it takes, and stays counted, so the server never ends the requests
   * before the newest message. Messages sent after this call are not affected, and neither are
   * datagrams, which cannot be taken back, nor messages that travel on the call's stream (before
   * the server's ANSWER, over QMux, with a server without message streams). It does nothing for a
   * call without request message streams.
   *
   * With filters, it abandons only the messages that one of them selects by the options they were
   * sent with (see send()): `{ beforeGroup: n }` selects those of the groups below n, such as the
   * older groups of pictures, and `{ fromLayer: n }` those of layer n and above in every group,
   * such as the frames that no other frame needs. Without, it abandons every one. A filter that is
   * neither, or a number out of range, throws TypeError or RangeError.
   *
   * `{ beforeGroup: n }` lasts, unlike the other filters: the call also drops each message of a
   * group below n that it takes for a message stream afterwards (sending it still succeeds), so
   * the messages that were queued, or that the application had not sent yet, do not go out after
   * the supersede either. The highest n of the call's supersedes counts; a supersede without
   * filters, or with `{ fromLayer }`, leaves it alone. A call that supersedes by group should
   * therefore tag every message: an untagged one is group 0, which any `beforeGroup` above 0 drops.
   */
  supersedeRequests(...filters) {
    this.#call.supersedeRequests(filters);
  }

  /**
   * Changes the call's priority while it runs, to `priority`, `{ urgency, incremental }` as the
   * `priority` call option takes it: the client schedules what it still sends of the call by it at
   * once, and tells the server with a PRIORITY_UPDATE frame on the request stream, which
   * reprioritizes what the server has not sent yet of the responses. The latest change wins, the
   * server handler's included. Changes made while the request stream is busy go out as one, the
   * latest, once it is free, and ahead of the requests sent after them. It never waits on the
   * network, and throws InvalidArgument only for a priority that is not one. Priority is advisory,
   * and a server may ignore the change.
   *
   * A client-streaming or bidirectional call takes changes until closeSend(); a server-streaming
   * call only with the `priorityUpdates` option. It does nothing otherwise, and once the call
   * ended.
   */
  setPriority(priority) {
    this.#call.setPriority(priority);
  }

  /**
   * Closes the request stream while keeping the response stream readable. Resolves if the server
   * already ended the call: its final status is reported by recv().
   */
  async closeSend() {
    try {
      await this.#call.closeSend();
    } catch (error) {
      const reason = await this.#explainUploadFailure(error);
      if (this.#terminal?.status === undefined) {
        throw reason;
      }
    }
  }

  /**
   * Sends every message of requests, an iterable or async iterable, then closes the request
   * stream. If the server ends the call first, the rest is not sent and nothing is thrown: the
   * response side reports the outcome. A send that fails otherwise rejects as send() does, and
   * requests that throw cancel the call with that error and reject with it.
   */
  async sendAll(requests) {
    let sendFailure;
    try {
      for await (const request of requests) {
        try {
          await this.send(request);
        } catch (error) {
          if (this.#terminal?.status !== undefined) {
            return; // the server ended the call; the response side reports how
          }
          sendFailure = error;
          throw error;
        }
      }
    } catch (error) {
      if (error !== sendFailure) {
        await this.close(error);
      }
      throw error;
    }
    await this.closeSend();
  }

  /** Receives the next response message, or undefined after the final OK status. */
  recv() {
    return this.#receive(() => this.#recv());
  }

  /**
   * Receives the next response message like recv() does, with when it arrived: `{ message,
   * timing }`, where `timing` is its MessageTiming if the call has the `messageTiming` option, and
   * undefined if it does not; undefined after the final OK status. The two receives may be mixed.
   */
  recvTimed() {
    return this.#receive(() => this.#recv(true));
  }

  /**
   * Receives every response message available without waiting as an array, in order, or
   * undefined after the final OK status. It waits for the first message if there is none, so an
   * array is never empty. The array holds the messages queued by read-ahead or as datagrams, and
   * those whose frames the transport has delivered in full by the time the first is there, up to
   * ReadAheadBytes (plus one frame). The messages come out in the order that recv() returns
   * them, and the two may be mixed.
   *
   * The final status, and the error of a stream that failed, are reported by the call after the
   * array of the messages before them, so that no message is lost: a message that cannot be
   * decoded fails the call, and the messages before it come in an array first.
   */
  recvAvailable() {
    return this.#receive(() => this.#recvBatch());
  }

  /**
   * Serializes receives and waits for the one before; a receive that fails does not fail those
   * behind it, which find the same failure themselves.
   */
  #receive(receive) {
    const next = this.#reads.then(receive);
    this.#reads = next.catch(() => {});
    return next;
  }

  /**
   * Cancels the call unless it already finished. A call that finished releases its response
   * stream, if the server has not ended it yet, without changing the outcome.
   */
  async close(reason) {
    if (this.#terminal === undefined || this.#queue.length > 0) {
      this.#call.cancel(reason);
      this.#settleFailure(this.#call.signal.reason);
    } else {
      this.#call.releaseResponse();
    }
  }

  [Symbol.asyncIterator]() {
    return this.#iterator(() => this.recv());
  }

  /**
   * Iterates over the arrays that recvAvailable() returns, until the final OK status. Leaving the
   * loop early cancels the call.
   */
  batches() {
    return this.#iterator(() => this.recvAvailable());
  }

  /** An async iterator over what `receive` returns until it returns undefined. */
  #iterator(receive) {
    return {
      next: async () => {
        const value = await receive();
        return value === undefined ? { done: true, value: undefined } : { done: false, value };
      },
      return: async () => {
        await this.close();
        return { done: true, value: undefined };
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }

  async #recv(timed = false) {
    const item = await this.#take();
    if (item.payload !== undefined) {
      const message = this.#decode(item.payload);
      return timed ? { message, timing: item.arrival } : message;
    }
    if (item.error !== undefined) {
      throw item.error;
    }
    return undefined;
  }

  async #recvBatch() {
    this.#batching += 1;
    try {
      if (!this.#pumping) {
        // Nobody is reading the response, so its buffered frames can be read right here.
        this.#readBuffered();
      }
      const item = await this.#take(true);
      if (item.payloads !== undefined) {
        return this.#decodeBatch(item.payloads);
      }
      if (item.error !== undefined) {
        throw item.error;
      }
      return undefined;
    } finally {
      this.#batching -= 1;
    }
  }

  /** Decodes a response message; one that does not decode fails the call. */
  #decode(payload) {
    try {
      return unmarshalMessage(this.#rpc.responseType, payload, this.#rpc.responseCodec);
    } catch (error) {
      throw this.#settleFailure(this.#call.fail(error));
    }
  }

  /**
   * Decodes a batch of response messages. A message that does not decode fails the call, and the
   * messages before it are the batch, as the failure is reported by the next receive.
   */
  #decodeBatch(payloads) {
    const messages = [];
    for (const payload of payloads) {
      try {
        messages.push(this.#decode(payload));
      } catch (error) {
        if (messages.length === 0) {
          throw error;
        }
        break;
      }
    }
    return messages;
  }

  /**
   * Takes the next queued message, or the end of the response once the queue is empty. With
   * `batch`, takes all queued messages at once, as `payloads`.
   */
  async #take(batch = false) {
    for (;;) {
      if (this.#failure !== undefined) {
        throw this.#failure;
      }
      if (batch && this.#queue.length > 0) {
        const payloads = this.#queue;
        this.#queue = [];
        if (this.#arrivals !== undefined) {
          this.#arrivals = [];
        }
        this.#queuedBytes = 0;
        // Room for more read-ahead, and for the messages of message streams that wait.
        this.#flow?.roomAvailable();
        this.#kick();
        return { payloads };
      }
      const payload = this.#queue.shift();
      if (payload !== undefined) {
        this.#queuedBytes -= payload.byteLength;
        const arrival = this.#arrivals?.shift();
        // Room for more read-ahead, and for the messages of message streams that wait.
        this.#flow?.roomAvailable();
        this.#kick();
        return { payload, arrival };
      }
      if (this.#terminal !== undefined) {
        // A failure of the stream itself surfaces here, in order, after the responses before it.
        if (this.#terminal.status === undefined) {
          throw this.#settleFailure(this.#terminal.error);
        }
        return this.#terminal;
      }
      const changed = this.#changed.promise;
      this.#demand += 1;
      this.#kick();
      try {
        await changed;
      } finally {
        this.#demand -= 1;
      }
    }
  }

  /** Starts reading the response unless it is running or has nothing to read for. */
  #kick() {
    if (!this.#pumping && this.#wantsRead()) {
      this.#pumping = true;
      // The pump handles the errors of the response itself; anything else is a bug that ends the call.
      this.#pump().catch((error) => this.#settleFailure(this.#call.fail(error)));
    }
  }

  #wantsRead() {
    if (this.#terminal !== undefined || this.#failure !== undefined) {
      return false;
    }
    if (this.#ending !== undefined) {
      return true;
    }
    if (this.#demand > 0 && this.#queue.length === 0) {
      return true;
    }
    if (this.#headersWanted && !this.#sawHeaders && !this.#sawMessage) {
      return true;
    }
    // A call with a datagram flow always reads ahead, so datagrams are released after HEADERS
    // even if nobody receives.
    return (
      ((this.#streamsRequest && this.#call.uploadOpen) || this.#flow !== undefined) &&
      this.#queue.length < ReadAheadFrames &&
      this.#queuedBytes < ReadAheadBytes
    );
  }

  /** Reads response events into the queue for as long as someone wants them. */
  async #pump() {
    try {
      while (this.#wantsRead()) {
        if (this.#ending !== undefined) {
          await this.#endAfterArrivals();
          continue;
        }
        let event;
        try {
          event = await this.#readEvent();
        } catch (error) {
          this.#endWithError(error);
          return;
        }
        if (this.#failure !== undefined) {
          return;
        }
        this.#enqueue(event);
        if (this.#batching > 0) {
          this.#readBuffered();
        }
        this.#notify();
      }
    } finally {
      this.#pumping = false;
      this.#notify();
    }
  }

  /**
   * Queues a message event, or ends the response with a status event: at once, or, if the server
   * announced datagrams or message streams that have not arrived, once the pump waited for them.
   */
  #enqueue(event) {
    if (event.type === FrameType.Message) {
      this.#queue.push(event.payload);
      this.#arrivals?.push(event.arrival);
      this.#queuedBytes += event.payload.byteLength;
    } else if (this.#datagramsMissing() || this.#streamsMissing()) {
      this.#ending = event.status;
    } else {
      this.#endWithStatus(event.status);
    }
  }

  /** Whether the server's DATAGRAM_COUNT announced more datagrams than the flow received. */
  #datagramsMissing() {
    return (
      this.#flow !== undefined &&
      this.#datagramCount !== undefined &&
      this.#datagramCount > this.#flow.received
    );
  }

  /**
   * Whether the server's STREAM_COUNT announced more message streams than the call counted. The
   * count means nothing to a call without message streams.
   */
  #streamsMissing() {
    return (
      this.#flow?.receivesStreams === true &&
      this.#streamCount !== undefined &&
      this.#streamCount > this.#flow.streamsCounted
    );
  }

  /**
   * Waits for the announced datagrams, which are delivered as they arrive, for at most
   * DatagramCountWaitMs, and then for the announced message streams, which each deliver their
   * message, for as long as it takes; the call's cancellation or deadline ends the waits too. Then
   * it reports the final status, unless the call failed meanwhile.
   */
  async #endAfterArrivals() {
    const status = this.#ending;
    const { signal } = this.#call;
    if (this.#datagramsMissing()) {
      await this.#flow.waitForReceived(this.#datagramCount, DatagramCountWaitMs, signal);
    }
    if (this.#streamsMissing()) {
      await this.#flow.waitForStreams(this.#streamCount, signal);
    }
    this.#ending = undefined;
    if (this.#failure === undefined && this.#terminal === undefined) {
      this.#endWithStatus(status);
    }
  }

  /**
   * Reads the events whose frames were received in full already, without waiting, and queues
   * them as the pump does, up to ReadAheadBytes: the bytes are in memory anyway, and a receiver
   * of batches takes them all at once, so the number of frames is not limited. A frame that is
   * not valid ends the response with its error after the events before it, as when the pump
   * reaches it. Must not run while the pump reads.
   */
  #readBuffered() {
    try {
      while (
        this.#terminal === undefined &&
        this.#failure === undefined &&
        this.#ending === undefined &&
        this.#queuedBytes < ReadAheadBytes &&
        // The server's decision on an optimistic call may be a replay, which waits.
        !this.#call.replayable
      ) {
        const frame = this.#call.tryReadFrame();
        if (frame === undefined) {
          return;
        }
        const event = this.#acceptFrame(frame);
        if (event !== undefined) {
          this.#enqueue(event);
        }
      }
    } catch (error) {
      this.#endWithError(error);
    }
  }

  /** The final status arrived: it is the outcome, and it ends the upload. */
  #endWithStatus({ code, message, metadata, details }) {
    if (code === Code.Ok && this.#onResponseMetadata !== undefined) {
      try {
        this.#onResponseMetadata(metadata);
      } catch (error) {
        this.#endWithError(error);
        return;
      }
    }
    const error =
      code === Code.Ok ? undefined : statusError(code, message, metadata, undefined, details);
    this.#terminal = { status: { code, message, metadata }, error };
    this.#call.finish(error);
    if (error === undefined) {
      this.#outcomeSettled = true;
      this.#status.resolve({ code, message, metadata });
    } else {
      this.#rejectOutcome(error);
    }
  }

  /**
   * The response stream failed or ended without a final status. Responses read before are still
   * delivered; the error surfaces when recv() reaches it. The call is torn down now, so sends
   * fail with this error.
   */
  #endWithError(error) {
    if (this.#call.signal.aborted) {
      return; // an abort already decided the outcome
    }
    this.#failingInOrder = true;
    const reason = this.#call.fail(error);
    this.#failingInOrder = false;
    this.#terminal = { error: reason };
    this.#rejectOutcome(reason);
    this.#notify();
  }

  /** Settles the headers on their first frame, and hands them to onResponseHeaders once. */
  #settleHeaders(metadata) {
    this.#headers.resolve(metadata);
    if (!this.#headersReported) {
      this.#headersReported = true;
      this.#onResponseHeaders?.(metadata);
    }
  }

  /**
   * Reads the next MESSAGE or STATUS event, consuming ANSWER and HEADERS on the way. Frames follow
   * the grammar that acceptFrame() enforces; a refusal of an optimistic call is replayed here,
   * and the response is read from the replay.
   */
  async #readEvent() {
    for (;;) {
      const frame = await this.#call.readFrame();
      if (frame === null) {
        throw this.#call.uploadFailure ?? internal("response stream ended before final status");
      }
      const event = this.#acceptFrame(frame);
      if (event === Replay) {
        await this.#call.replay();
        // A call with a datagram flow is never optimistic, but its replay, on a session that may
        // differ after a reconnect, can get one.
        this.#flow = this.#rpc.messageStreams?.receive ? this.#call.flow : undefined;
      } else if (event !== undefined) {
        return event;
      }
    }
  }

  /**
   * Applies a response frame. Enforces the response grammar
   * `[ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT] [STREAM_COUNT] STATUS`, and that an optimistic call's response
   * starts with ANSWER or STATUS. A ZSTD_MESSAGE or ZSTD_STREAM_MESSAGE is a MESSAGE,
   * decompressed. ANSWER is not the headers: they settle with the first frame after it.
   * DATAGRAM_COUNT is kept for the final status, which waits for the datagrams it announces.
   * STREAM_COUNT is kept as well: the final status waits for the message streams it announces.
   * Returns the MESSAGE or STATUS event the frame is, `Replay` for the
   * refusal of an optimistic call, which the caller replays before it reads on, and undefined for
   * frames that carry no event.
   */
  #acceptFrame(frame) {
    if (
      frame.type !== FrameType.Status &&
      frame.type !== FrameType.Answer &&
      this.#call.replayable
    ) {
      throw internal("optimistic call answered without an ANSWER frame");
    }
    if (this.#streamCount !== undefined && frame.type !== FrameType.Status) {
      throw internal(`frame of type ${frame.type} after the STREAM_COUNT frame`);
    }
    if (
      this.#datagramCount !== undefined &&
      frame.type !== FrameType.Status &&
      frame.type !== FrameType.DatagramCount &&
      frame.type !== FrameType.StreamCount
    ) {
      throw internal(`frame of type ${frame.type} after the DATAGRAM_COUNT frame`);
    }
    switch (frame.type) {
      case FrameType.Answer: {
        if (this.#sawAnswer || this.#sawHeaders || this.#sawMessage) {
          throw internal(
            this.#sawAnswer
              ? "duplicate ANSWER frame"
              : `ANSWER frame after ${this.#sawMessage ? "MESSAGE" : "HEADERS"}`,
          );
        }
        this.#sawAnswer = true;
        this.#call.learnAnswers(decodeWireMessage(RpcAnswer, frame.payload));
        return undefined;
      }
      case FrameType.Headers: {
        if (this.#sawHeaders || this.#sawMessage) {
          throw internal(
            this.#sawHeaders ? "duplicate HEADERS frame" : "HEADERS frame after MESSAGE",
          );
        }
        const headers = decodeWireMessage(RpcHeaders, frame.payload);
        validateResponseMetadata(headers.metadata, "headers");
        this.#sawHeaders = true;
        this.#settleHeaders(headers.metadata);
        this.#flow?.connect(this.#sink);
        return undefined;
      }
      case FrameType.Message:
      case FrameType.ZstdMessage:
      case FrameType.ZstdStreamMessage:
      case FrameType.FieldMessage:
      case FrameType.ZstdFieldMessage: {
        const payload = this.#call.receivedMessage(frame);
        // The frame was read just now, and no other read has run since.
        const arrival = this.#arrivals === undefined ? undefined : this.#call.arrival;
        this.#sawMessage = true;
        this.#settleHeaders({});
        this.#flow?.connect(this.#sink);
        return { type: FrameType.Message, payload, arrival };
      }
      case FrameType.DatagramCount: {
        if (this.#datagramCount !== undefined) {
          throw internal("duplicate DATAGRAM_COUNT frame");
        }
        const count = decodeDatagramCount(frame.payload);
        if (count === null) {
          throw internal("DATAGRAM_COUNT payload is not exactly one varint");
        }
        this.#datagramCount = count;
        return undefined;
      }
      case FrameType.StreamCount: {
        const count = decodeStreamCount(frame.payload);
        if (count === null) {
          throw internal("STREAM_COUNT payload is not exactly one varint");
        }
        this.#streamCount = count;
        return undefined;
      }
      case FrameType.Status: {
        const status = decodeWireMessage(RpcStatus, frame.payload);
        if (status.refusedStreamCompression && this.#call.replayable) {
          // The server refused the optimistic call before running anything for it: the call
          // continues on a replay, and its response is read from there.
          return Replay;
        }
        validateResponseMetadata(status.metadata, "trailing metadata");
        this.#settleHeaders({});
        this.#flow?.connect(this.#sink);
        return { type: FrameType.Status, status };
      }
      default:
        throw internal(`unexpected frame type ${frame.type} on a response stream`);
    }
  }

  /**
   * Queues a response message that arrived as a datagram, in arrival order with the stream's
   * messages. It never blocks: a message is dropped when the call ended or its queue is full.
   */
  #onDatagram(payload, arrival) {
    if (
      this.#terminal !== undefined ||
      this.#failure !== undefined ||
      payload.byteLength > this.#call.maxFrameSize ||
      this.#queue.length >= ReadAheadFrames ||
      this.#queuedBytes + payload.byteLength > ReadAheadBytes
    ) {
      return;
    }
    this.#queue.push(payload);
    this.#arrivals?.push(arrival);
    this.#queuedBytes += payload.byteLength;
    this.#notify();
  }

  /**
   * Queues a response message that arrived on a message stream, in arrival order with the others,
   * if the queue has room, and returns whether it took the message: a stream keeps what is not
   * taken, and the flow asks again once the queue has room (see roomAvailable()), so that no
   * message is dropped. A message is taken, and dropped, once the call ended. An empty queue takes
   * any message, as one frame may exceed the byte bound by itself.
   */
  #onStreamMessage(payload, arrival) {
    if (this.#terminal !== undefined || this.#failure !== undefined) {
      return true;
    }
    if (
      this.#queue.length > 0 &&
      (this.#queue.length >= ReadAheadFrames || this.#queuedBytes >= ReadAheadBytes)
    ) {
      return false;
    }
    this.#queue.push(payload);
    this.#arrivals?.push(arrival);
    this.#queuedBytes += payload.byteLength;
    this.#notify();
    return true;
  }

  /** Ends the call out of order: receivers fail with `error` without draining the queue. */
  #settleFailure(error) {
    this.#failure ??= error;
    this.#rejectOutcome(error);
    this.#notify();
    return this.#failure;
  }

  #rejectOutcome(error) {
    if (!this.#outcomeSettled) {
      this.#outcomeSettled = true;
      this.#status.reject(error);
      this.#headers.reject(error);
    }
  }

  /** Wakes everything waiting for a change of the response. */
  #notify() {
    const { resolve } = this.#changed;
    this.#changed = deferred();
    resolve();
  }

  /**
   * Resolves when the response outcome is known, the call failed, or no read is in progress, which
   * is when nothing more will be learned without the caller receiving.
   */
  async #outcomeKnown() {
    while (this.#terminal === undefined && this.#failure === undefined && this.#pumping) {
      await this.#changed.promise;
    }
  }

  /**
   * The error a failed request-side operation reports. A request side that the transport failed
   * on its own, typically because the server stopped reading it, says little: the server's
   * final status, or the failure of the response stream, explains it, so those are awaited.
   */
  async #explainUploadFailure(error) {
    if (error !== this.#call.uploadFailure) {
      return error;
    }
    await this.#outcomeKnown();
    if (this.#terminal?.status !== undefined) {
      return this.#terminal.error ?? cancelled(EarlyOk);
    }
    if (this.#call.signal.aborted) {
      return this.#call.signal.reason;
    }
    return this.#terminal?.error ?? error;
  }
}

/** A client-streaming RPC: send requests, then close and receive the single response. */
class ClientStreamingCall {
  #call;

  constructor(call) {
    this.#call = call;
  }

  /** The final status, or the error that ended the call. */
  get status() {
    return this.#call.status;
  }

  /** Sends one request message, tagged with `options`; see the bidirectional call. */
  send(message, options) {
    return this.#call.send(message, options);
  }

  /** Sends every message of requests, then closes the request stream; see the bidirectional call. */
  sendAll(requests) {
    return this.#call.sendAll(requests);
  }

  /** Abandons the request messages that newer ones made stale; see the bidirectional call. */
  supersedeRequests(...filters) {
    this.#call.supersedeRequests(...filters);
  }

  /**
   * Changes the call's priority while it runs, until closeAndRecv() closes the request side; see
   * the bidirectional call.
   */
  setPriority(priority) {
    this.#call.setPriority(priority);
  }

  /** Closes the request stream and returns the final response. */
  async closeAndRecv() {
    this.#call.closeSend().catch(() => {});
    return await receiveSingleResponse(this.#call, "client-streaming");
  }

  /** Cancels the call unless it already finished. */
  close(reason) {
    return this.#call.close(reason);
  }
}

/** The response stream of a server-streaming RPC. */
class ResponseStream {
  #call;

  constructor(call) {
    this.#call = call;
  }

  /** The final status after the stream ends, or the error that ended it. */
  get status() {
    return this.#call.status;
  }

  /**
   * The response headers, empty when the server sent none. Settles when the first frame after
   * ANSWER arrives, even before the first message is received, or rejects with the call error.
   */
  get headers() {
    return this.#call.headers;
  }

  /** Cancels the call unless it already finished. */
  close(reason) {
    return this.#call.close(reason);
  }

  /**
   * Changes the call's priority while it runs, if the call was started with the `priorityUpdates`
   * option, and does nothing otherwise; see the bidirectional call.
   */
  setPriority(priority) {
    this.#call.setPriority(priority);
  }

  [Symbol.asyncIterator]() {
    return this.#call[Symbol.asyncIterator]();
  }

  /**
   * Receives the next response message with when it arrived, or undefined after the final OK
   * status; see BidirectionalStreamingCall.recvTimed().
   */
  recvTimed() {
    return this.#call.recvTimed();
  }

  /**
   * Receives every response message available without waiting as an array, or undefined after
   * the final OK status; see BidirectionalStreamingCall.recvAvailable().
   */
  recvAvailable() {
    return this.#call.recvAvailable();
  }

  /**
   * Iterates over the arrays that recvAvailable() returns, until the final OK status. Leaving the
   * loop early cancels the call.
   */
  batches() {
    return this.#call.batches();
  }
}

function validateResponseMetadata(metadata, what) {
  try {
    validateMetadata(metadata);
  } catch (error) {
    throw internal(`invalid response ${what}: ${error.statusMessage ?? error.message}`);
  }
}
