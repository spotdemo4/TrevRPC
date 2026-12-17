// Test doubles: an in-memory server for TrevRPC streams built on web streams, so the real client
// code runs end to end without a network. Cancelling or aborting one side of a stream errors the
// other side exactly like a QUIC reset would.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

import { deferred } from "../src/async.js";
import { encodeMessage, parseStreamChunk } from "../src/compression.js";
import { FieldDecoder, FieldEncoder } from "../src/field-compression.js";
import {
  FrameReader,
  FrameType,
  decodeDatagramCount,
  decodeStreamCount,
  encodeMessageFrame,
  decodeWireMessage,
  marshalMessage,
  unmarshalMessage,
} from "../src/framing.js";
import { MessageStreamReader } from "../src/message-stream.js";
import { Code, TrevRpcError, invalidArgument } from "../src/status.js";
import { readVarint, varintLength, writeVarint } from "../src/varint.js";
import { StreamCompression } from "../src/wire.js";
import {
  RpcRequest,
  encodeAnswerFrame,
  encodeHeadersFrame,
  encodeStatusFrame,
} from "./wire-server.js";

/**
 * Splits a wire method path into `{ service, method }`, or returns null unless it is exactly
 * `/<service>/<method>` with both parts non-empty.
 */
export function parseMethodPath(path) {
  const parts = path.split("/");
  if (parts.length !== 3 || parts[0] !== "" || parts[1] === "" || parts[2] === "") {
    return null;
  }
  return { service: parts[1], method: parts[2] };
}

/** The server end of one bidirectional stream. */
export class ServerStream {
  constructor({ readable, writable }) {
    this.reader = readable.getReader();
    this.writer = writable.getWriter();
    this.frames = new FrameReader(this.reader);
    /** The count of the request stream's DATAGRAM_COUNT frame, once readMessage() read it. */
    this.datagramCount = undefined;
    /** The count of the request stream's STREAM_COUNT frame, once readMessage() read it. */
    this.streamCount = undefined;
    // Settles when the client cancels its read side (STOP_SENDING from the server's view).
    this.responseCancelled = this.writer.closed.then(
      () => false,
      () => true,
    );
  }

  /** Reads the REQUEST frame and returns the decoded RpcRequest. */
  async readRequest() {
    const frame = await this.frames.readFrame();
    if (frame?.type !== FrameType.Request) {
      throw new Error(`expected a REQUEST frame, got ${frame?.type}`);
    }
    return decodeWireMessage(RpcRequest, frame.payload);
  }

  /** Reads the next known frame from the client as `{ type, payload }`, null at the end. */
  readFrame() {
    return this.frames.readFrame();
  }

  /**
   * Reads the next request message, null at the end of the request stream. A DATAGRAM_COUNT and a
   * STREAM_COUNT frame are not messages: they are kept in `datagramCount` and `streamCount`, in
   * that order, and nothing but the end may follow them, or their payload is not one varint,
   * which fail with InvalidArgument as on a real server.
   */
  async readMessage(messageType) {
    let frame = await this.readFrame();
    if (frame === null) {
      return null;
    }
    if (frame.type === FrameType.DatagramCount) {
      const count = decodeDatagramCount(frame.payload);
      if (count === null) {
        throw invalidArgument("DATAGRAM_COUNT payload is not exactly one varint");
      }
      this.datagramCount = count;
      frame = await this.readFrame();
      if (frame !== null && frame.type !== FrameType.StreamCount) {
        throw invalidArgument(`frame of type ${frame.type} after the DATAGRAM_COUNT frame`);
      }
    }
    if (frame?.type === FrameType.StreamCount) {
      const count = decodeStreamCount(frame.payload);
      if (count === null) {
        throw invalidArgument("STREAM_COUNT payload is not exactly one varint");
      }
      this.streamCount = count;
      const next = await this.readFrame();
      if (next !== null) {
        throw invalidArgument(`frame of type ${next.type} after the STREAM_COUNT frame`);
      }
      return null;
    }
    if (frame === null) {
      return null;
    }
    if (frame.type !== FrameType.Message) {
      throw new Error(`client sent a frame of type ${frame.type} instead of a message`);
    }
    return unmarshalMessage(messageType, frame.payload);
  }

  writeHeaders(metadata = {}) {
    return this.write(encodeHeadersFrame({ metadata }));
  }

  writeAnswer(answer = {}) {
    return this.write(encodeAnswerFrame(answer));
  }

  writeMessage(messageType, message) {
    return this.write(encodeMessageFrame(marshalMessage(messageType, message)));
  }

  writeStatus(code = Code.Ok, message = "", metadata = {}) {
    return this.write(encodeStatusFrame({ code, message, metadata }));
  }

  /**
   * Refuses an optimistic call, as servers do when they cannot decode its stream-compressed
   * requests: a lone STATUS, then the end of both directions.
   */
  async refuse() {
    await this.write(
      encodeStatusFrame({
        code: Code.ResourceExhausted,
        message: "stream compression unavailable",
        metadata: {},
        refusedStreamCompression: true,
      }),
    );
    await this.finish();
    await this.stopSending();
  }

  write(bytes) {
    return this.writer.write(bytes);
  }

  /** Finishes the response stream gracefully. */
  finish() {
    return this.writer.close();
  }

  /** Resets the response stream. */
  reset(reason = new Error("reset by server")) {
    return this.writer.abort(reason);
  }

  /** Stops reading the request stream, like servers do after a final status. */
  stopSending(reason = new Error("stop sending")) {
    return this.reader.cancel(reason);
  }
}

/**
 * A client transport whose streams are served by handler(serverStream). A handler that throws, for
 * instance because its stream was reset by a cancelled call, does not fail the test by itself;
 * settled() waits for all handlers and rethrows the first failure, so tests that assert inside
 * handlers must await it.
 */
export function fakeTransport(handler, { highWaterMark = 16 } = {}) {
  const handlers = [];
  const failures = [];
  const transport = {
    opened: 0,
    /** The createBidirectionalStream options of each stream opened, in order. */
    streamOptions: [],
    async createBidirectionalStream(options) {
      transport.opened += 1;
      transport.streamOptions.push(options);
      const strategy = { highWaterMark };
      const requests = new TransformStream({}, strategy, strategy);
      const responses = new TransformStream({}, strategy, strategy);
      const server = new ServerStream({
        readable: requests.readable,
        writable: responses.writable,
      });
      handlers.push(
        Promise.resolve()
          .then(() => handler(server))
          .catch((error) => failures.push(error)),
      );
      return { readable: responses.readable, writable: requests.writable };
    },
    async settled() {
      await Promise.all(handlers);
      if (failures.length > 0) {
        throw failures[0];
      }
    },
  };
  return transport;
}

export { deferred };

/** Resolves after the event loop turned a few times. */
export function turn(count = 3) {
  return new Promise((resolve) => {
    const step = (left) => (left === 0 ? resolve() : setImmediate(() => step(left - 1)));
    step(count);
  });
}

/** Asserts a promise is still pending after the event loop settled. */
export async function isPending(promise) {
  let settled = false;
  promise.then(
    () => (settled = true),
    () => (settled = true),
  );
  await turn();
  return !settled;
}

/** A predicate for assert.rejects()/throws(): a TrevRpcError with `code`, and `message` if given. */
export const isStatus = (code, message) => (error) =>
  error instanceof TrevRpcError &&
  error.code === code &&
  (message === undefined || error.statusMessage === message);

/** The i-th message of the interop `compressed-stream` scenario: JSON that compresses well. */
export const compressible = (i) =>
  `{"service":"search","region":"us-east-1","status":404,"latency_ms":${100 + i}}`;

export const fromHex = (value) => Uint8Array.from(Buffer.from(value, "hex"));

export function hex(bytes) {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export function concatBytes(parts) {
  const output = new Uint8Array(parts.reduce((sum, part) => sum + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    output.set(part, offset);
    offset += part.byteLength;
  }
  return output;
}

/** A reader yielding the given chunks, then end of stream. */
export function readerOf(chunks) {
  const pending = [...chunks];
  return {
    async read() {
      const value = pending.shift();
      return value === undefined ? { done: true, value: undefined } : { done: false, value };
    },
  };
}

export function chunked(bytes, size) {
  const chunks = [];
  for (let offset = 0; offset < bytes.byteLength; offset += size) {
    chunks.push(bytes.subarray(offset, offset + size));
  }
  return chunks;
}

/**
 * Reads a whole message stream from `reader`: `{ kind: "message", flow, frame, charged }`, `{ kind:
 * "invalid", reason, charged }` for a protocol error, or `{ kind: "ignored", charged: 0 }` for a
 * stream of unknown type, one that ended before its flow ID, or one on flow 0. See
 * MessageStreamReader.readMessage() for `maxFrameSize` and `budget`.
 */
export async function readMessageStream(reader, maxFrameSize, budget = Infinity) {
  const stream = new MessageStreamReader(reader);
  const header = await stream.readHeader();
  if (header.kind !== "flow") {
    return { kind: "ignored", charged: 0 };
  }
  const result = await stream.readMessage(maxFrameSize, budget);
  return result.kind === "message" ? { ...result, flow: header.flow } : result;
}

/** Serves a call: reports its REQUEST, then runs `serve(stream, request)`. */
export function serving(requests, serve) {
  return async (stream) => {
    const request = await stream.readRequest();
    requests.push(request);
    await serve?.(stream, request);
  };
}

/** The frames of the request stream after REQUEST, as `[type, payload]`; a reset ends the list. */
export async function readRequestFrames(stream) {
  const frames = [];
  try {
    for (let frame; (frame = await stream.readFrame()) !== null;) {
      frames.push([frame.type, frame.payload]);
    }
  } catch {
    // The request stream was reset.
  }
  return frames;
}

/**
 * The `datagrams` object of a fake WebTransport session. `push(bytes)` delivers a datagram to the
 * client; datagrams the client writes are collected in `sent` and passed to `onSend`. `gate` holds
 * back writes while it is a pending promise, and `failWrites` makes them fail.
 */
export function fakeDatagrams({ maxDatagramSize, outgoingHighWaterMark = 16 } = {}) {
  let controller;
  const datagrams = {
    readable: new ReadableStream(
      {
        start(readableController) {
          controller = readableController;
        },
      },
      { highWaterMark: 1000 },
    ),
    sent: [],
    writables: 0,
    gate: /** @type {Promise<unknown> | undefined} */ (undefined),
    onSend: undefined,
    failWrites: false,
    createWritable() {
      datagrams.writables += 1;
      return new WritableStream(
        {
          async write(chunk) {
            if (datagrams.gate !== undefined) {
              await datagrams.gate;
            }
            if (datagrams.failWrites) {
              throw new Error("datagram write failed");
            }
            datagrams.sent.push(chunk);
            datagrams.onSend?.(chunk);
          },
        },
        { highWaterMark: outgoingHighWaterMark },
      );
    },
    push(bytes) {
      controller.enqueue(bytes);
    },
  };
  if (maxDatagramSize !== undefined) {
    datagrams.maxDatagramSize = maxDatagramSize;
  }
  return datagrams;
}

/**
 * The unidirectional streams of a fake WebTransport session, for message streams.
 *
 * Streams the client opens (`createUnidirectionalStream`) are recorded in `opened`, in order, as
 * `{ options, chunks, bytes, closed, aborted, ended }`: what was written, whether it was ended with
 * FIN, the reason it was reset with, and a promise that settles once either happened. `gate`, while
 * it is a pending promise, holds back the opening of streams, as a session without stream credit
 * does, `writeGate` holds back the writes of the streams that are open, as flow control does, and
 * `refusals` makes that many openings fail with a NetworkError first, as Chromium does without
 * credit, `failWrites` makes the writes of the streams that are open fail, as those the peer
 * stopped do, and `closeGate` holds back their end. `abortCalls` lists the aborts the client asked
 * for, which only reach `aborted` while the stream is still open. A reset takes effect at once, even while a write waits for `writeGate`.
 *
 * Streams the server opens are made with `incoming()`: a handle to write, end (`close()`) and reset
 * (`reset(error)`) the stream, whose `stopped` promise settles with the reason the client
 * stopped reading it with (STOP_SENDING), and whose `reads` counts how often the client asked for
 * more of its bytes than were written. A stream that was ended cannot be stopped, as in the
 * streams standard, so tests of stopped streams leave them open. `push(bytes)` makes a whole one,
 * which ends once it was read. `end()` ends the session's incoming streams.
 */
export function fakeUnidirectionalStreams() {
  let accept;
  const uni = {
    incomingUnidirectionalStreams: new ReadableStream(
      {
        start(controller) {
          accept = controller;
        },
      },
      { highWaterMark: 1000 },
    ),
    opened: [],
    attempts: 0,
    refusals: 0,
    failWrites: false,
    /** Called with the record of each stream the client opens, once it was opened. */
    onOpen: /** @type {((record: object) => void) | undefined} */ (undefined),
    /** While pending, holds back the end (FIN) of the streams that are open, as a full send queue. */
    closeGate: /** @type {Promise<unknown> | undefined} */ (undefined),
    gate: /** @type {Promise<unknown> | undefined} */ (undefined),
    writeGate: /** @type {Promise<unknown> | undefined} */ (undefined),
    async createUnidirectionalStream(options) {
      uni.attempts += 1;
      if (uni.refusals > 0) {
        uni.refusals -= 1;
        throw Object.assign(new Error("Failed to create unidirectional stream"), {
          name: "NetworkError",
        });
      }
      if (uni.gate !== undefined) {
        await uni.gate;
      }
      const ended = deferred();
      const record = {
        options,
        chunks: [],
        closed: false,
        aborted: undefined,
        /** The reasons the client called abort() with, even where the stream was ended already. */
        abortCalls: [],
        ended: ended.promise,
        get bytes() {
          return concatBytes(record.chunks);
        },
      };
      uni.opened.push(record);
      uni.onOpen?.(record);
      const writable = new WritableStream({
        async write(chunk, controller) {
          if (uni.writeGate !== undefined) {
            const aborted = new Promise((resolve) =>
              controller.signal.addEventListener("abort", resolve, { once: true }),
            );
            await Promise.race([uni.writeGate, aborted]);
          }
          if (uni.failWrites) {
            ended.resolve();
            throw new Error("the peer stopped the stream");
          }
          if (!controller.signal.aborted) {
            record.chunks.push(chunk);
          }
        },
        async close() {
          if (uni.closeGate !== undefined) {
            await uni.closeGate;
          }
          record.closed = true;
          ended.resolve();
        },
        abort(reason) {
          record.aborted = reason;
          ended.resolve();
        },
      });
      const getWriter = writable.getWriter.bind(writable);
      writable.getWriter = () => {
        const writer = getWriter();
        const abort = writer.abort.bind(writer);
        writer.abort = (reason) => {
          record.abortCalls.push(reason);
          return abort(reason);
        };
        return writer;
      };
      return writable;
    },
    /**
     * Opens a stream from the server; see above. With `closeOnPull` the stream ends when the client
     * asks for more bytes than were written, as the end of a stream that came with its data does.
     */
    incoming({ closeOnPull = false } = {}) {
      let controller;
      const stopped = deferred();
      const handle = { reads: 0 };
      // A high water mark of 0 pulls only for a read that waits.
      const readable = new ReadableStream(
        {
          start(readableController) {
            controller = readableController;
          },
          pull() {
            handle.reads += 1;
            if (closeOnPull) {
              controller.close();
            }
          },
          cancel(reason) {
            stopped.resolve(reason);
          },
        },
        { highWaterMark: 0 },
      );
      accept.enqueue(readable);
      return Object.assign(handle, {
        stopped: stopped.promise,
        write: (bytes) => controller.enqueue(bytes),
        close: () => controller.close(),
        reset: (error) => controller.error(error),
      });
    },
    /** Ends the incoming streams: the session is gone. */
    end() {
      accept.close();
    },
    /**
     * Opens a stream from the server that holds `bytes` and ends, once the client read them: its
     * `reads` is 0 for a stream the client has not read.
     */
    push(bytes) {
      const stream = uni.incoming({ closeOnPull: true });
      stream.write(bytes);
      return stream;
    },
  };
  return uni;
}

/**
 * Reads a shared golden vector file from testdata/ as a map from vector name to its raw text.
 * Values are hex, except `.frames` and `.messages` lists and decimal `.id`s.
 */
export async function readGoldenVectors(file) {
  const vectors = new Map();
  const text = await readFile(new URL(`../../testdata/${file}`, import.meta.url), "utf8");
  for (const [index, rawLine] of text.split(/\r?\n/u).entries()) {
    const line = rawLine.trim();
    if (line === "" || line.startsWith("#")) {
      continue;
    }
    const separator = line.indexOf("=");
    assert.ok(separator > 0, `invalid golden vector on line ${index + 1} of ${file}`);
    const name = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (![".frames", ".messages", ".id"].some((suffix) => name.endsWith(suffix))) {
      assert.match(
        value,
        /^(?:[0-9a-f]{2})*$/u,
        `invalid golden vector on line ${index + 1} of ${file}`,
      );
    }
    vectors.set(name, value);
  }
  return vectors;
}

/**
 * The server side of stream compression, for fake servers, as the Go and Rust servers do it: it
 * answers a REQUEST that offers stream compression, decodes stream-compressed requests, and
 * stream-compresses responses from the third. `answer: false` leaves requests uncompressed, as a
 * server out of budget or one whose route does not decode them, and then `refuses` says to refuse
 * an optimistic call; `compressResponses: false` leaves responses uncompressed.
 *
 * With `fields`, it also does field compression where the REQUEST offers it: it answers with
 * `fieldCompression`, decodes FIELD_MESSAGE requests (and ZSTD_FIELD_MESSAGE ones when it decodes
 * stream-compressed requests too), and sends every response field-compressed, through its zstd
 * context from the third when it stream-compresses responses.
 */
export class ServerStreams {
  /** How many requests arrived stream-compressed. */
  received = 0;
  /** How many requests arrived field-compressed. */
  fieldReceived = 0;
  #compression;
  #offered;
  #optimistic;
  #answer;
  #compressResponses;
  #sent = 0;
  #encoder;
  #decoder;
  #inFrame = false;
  #fieldDecoder;
  #fieldEncoder;

  constructor(
    compression,
    request,
    { answer = true, compressResponses = true, fields = false } = {},
  ) {
    this.#compression = compression;
    this.#offered =
      request.streamCompression === StreamCompression.Enabled ||
      request.streamCompression === StreamCompression.Optimistic;
    this.#optimistic = request.streamCompression === StreamCompression.Optimistic;
    this.#answer = this.#offered && answer;
    this.#compressResponses = this.#offered && compressResponses;
    if (fields && request.fieldCompression === true) {
      this.#fieldDecoder = new FieldDecoder();
      this.#fieldEncoder = new FieldEncoder();
    }
  }

  /** Whether the call is optimistic and not answered, so the server must refuse it. */
  get refuses() {
    return this.#optimistic && !this.#answer;
  }

  /** The ANSWER fields of the answer, if any. */
  get answer() {
    const answer = this.#answer ? { streamCompression: true } : {};
    if (this.#fieldDecoder !== undefined) {
      answer.fieldCompression = true;
    }
    return answer;
  }

  /** The message of a request frame `{ type, payload }`. */
  receive({ type, payload }) {
    if (type === FrameType.Message) {
      return payload;
    }
    if (type === FrameType.FieldMessage || type === FrameType.ZstdFieldMessage) {
      if (
        this.#fieldDecoder === undefined ||
        (type === FrameType.ZstdFieldMessage && !this.#answer)
      ) {
        throw new Error(`unexpected request frame of type ${type}`);
      }
      this.fieldReceived += 1;
      return this.#fieldDecoder.decode(
        type === FrameType.ZstdFieldMessage ? this.#inflate(payload) : payload,
        1 << 24,
      );
    }
    if (type !== FrameType.ZstdStreamMessage || !this.#answer) {
      throw new Error(`unexpected request frame of type ${type}`);
    }
    return this.#inflate(payload);
  }

  /** Decompresses the payload of a ZSTD_STREAM_MESSAGE or ZSTD_FIELD_MESSAGE. */
  #inflate(payload) {
    const size = readVarint(payload, 0);
    const chunk = payload.subarray(size.next);
    const info = parseStreamChunk(chunk, !this.#inFrame, 16);
    let frameDictionary;
    if (info.startsFrame) {
      frameDictionary =
        info.dictionaryId === 0 ? null : this.#compression.dictionary(info.dictionaryId);
    }
    this.#decoder ??= this.#compression.streamDecoder(16);
    const message = this.#decoder.decode(chunk, size.value, frameDictionary);
    if (chunk.byteLength > 0) {
      this.#inFrame = !info.endsFrame;
    }
    this.received += 1;
    return message;
  }

  /** Encodes a response: per message for the first two, then through the call's context. */
  encode(body) {
    this.#sent += 1;
    const fields = this.#fieldEncoder?.encode(body);
    if (fields !== undefined) {
      if (!this.#compressResponses || this.#sent < 3) {
        return { type: FrameType.FieldMessage, payload: fields, size: body.byteLength };
      }
      return this.#compress(fields, FrameType.ZstdFieldMessage, body.byteLength);
    }
    if (!this.#compressResponses || this.#sent < 3) {
      return encodeMessage(body);
    }
    return this.#compress(body, FrameType.ZstdStreamMessage, body.byteLength);
  }

  #compress(body, type, size) {
    this.#encoder ??= this.#compression.streamEncoder(undefined, 16);
    const chunk = this.#encoder.encode(body);
    const payload = new Uint8Array(varintLength(body.byteLength) + chunk.byteLength);
    payload.set(chunk, writeVarint(payload, 0, body.byteLength));
    return { type, payload, size };
  }

  close() {
    this.#encoder?.close();
    this.#decoder?.close();
  }
}
