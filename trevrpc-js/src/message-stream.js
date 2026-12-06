// The byte format of message streams: unidirectional streams that each carry one message of a
// droppable or unreliable direction (see "Message Streams" in the wiki's Protocol and Wire
// Format). A message stream is the stream type (0), the call's flow ID, and frames to FIN, of which
// exactly one is a MESSAGE or ZSTD_MESSAGE frame. This module only encodes and decodes the bytes;
// it opens, accepts, stops and resets no streams.
import { byteView } from "./bytes.js";
import { FrameReader, FrameType, checkFrameLength } from "./framing.js";
import { DefaultMaxFrameSize } from "./limits.js";
import { Code, resourceExhausted } from "./status.js";
import { readVarint, varintLength, writeVarint } from "./varint.js";

/** The stream type of a message stream; every other type is unknown and ignored. */
export const MessageStreamType = 0;

/** The code that stops a unidirectional stream of unknown type, and resets an abandoned message. */
export const MessageStreamStopCode = 1;

const EmptyBytes = new Uint8Array(0);

/**
 * Encodes a message stream: the stream type, the flow ID as a QUIC varint, then `frame`, the
 * encoded MESSAGE or ZSTD_MESSAGE frame of the message (see encodeOutgoingFrame()). The sender
 * ends the stream with FIN after these bytes.
 */
export function encodeMessageStream(flow, frame) {
  const bytes = new Uint8Array(1 + varintLength(flow) + frame.byteLength);
  const offset = writeVarint(bytes, writeVarint(bytes, 0, MessageStreamType), flow);
  bytes.set(frame, offset);
  return bytes;
}

/**
 * Encodes the message stream of an outgoing message, `{ type, payload, size }` from
 * encodeMessage: the stream type, the flow ID, and the message's frame, in one buffer, so that the
 * stream is written, and ended, in one go. The message size counts against `maxFrameSize`, as in
 * encodeOutgoingFrame().
 */
export function encodeOutgoingMessageStream(flow, message, maxFrameSize = DefaultMaxFrameSize) {
  checkFrameLength(message.size, maxFrameSize);
  const { type, payload } = message;
  const prefix = 1 + varintLength(flow);
  const bytes = new Uint8Array(
    prefix + varintLength(type) + varintLength(payload.byteLength) + payload.byteLength,
  );
  let offset = writeVarint(bytes, writeVarint(bytes, 0, MessageStreamType), flow);
  offset = writeVarint(bytes, writeVarint(bytes, offset, type), payload.byteLength);
  bytes.set(payload, offset);
  return bytes;
}

/**
 * Reads one received message stream from `reader`, a ReadableStream reader of its bytes (after any
 * WebTransport stream header), in two steps, so that a receiver finds the call before it reads
 * the message:
 *
 * - readHeader() reads the stream type and flow ID.
 * - readMessage() reads the frames to FIN, which then have to hold exactly one message.
 *
 * Both need the stream's bytes only as they arrive, in chunks of any size.
 */
export class MessageStreamReader {
  #source;

  constructor(reader) {
    this.#source = new Source(reader);
  }

  /**
   * Reads the stream type and flow ID. Resolves to `{ kind: "flow", flow }` for a message stream,
   * `{ kind: "unknown-type" }` for a stream of another type, which the receiver stops with
   * MessageStreamStopCode and ignores, `{ kind: "truncated" }` for a stream that ended before its
   * flow ID, and `{ kind: "no-flow" }` for a stream on flow 0. The last two belong to no call and
   * are ignored.
   */
  async readHeader() {
    const type = await this.#source.readVarint();
    if (type === null) {
      return { kind: "truncated" };
    }
    if (type !== MessageStreamType) {
      return { kind: "unknown-type" };
    }
    const flow = await this.#source.readVarint();
    if (flow === null) {
      return { kind: "truncated" };
    }
    return flow === 0 ? { kind: "no-flow" } : { kind: "flow", flow };
  }

  /**
   * Reads the frames after the flow ID, up to the end of the stream, skipping unknown frames.
   * Resolves to `{ kind: "message", frame, charged }`, the message's `{ type, payload }`, or
   * `{ kind: "invalid", reason, charged }` for a protocol error: no message frame, a second one,
   * another known frame (ZSTD_STREAM_MESSAGE included), or a frame cut short by the end of the
   * stream. The error's status code depends on the direction, so the caller picks it.
   *
   * `budget` is what the call has left of its cumulative limit, in bytes. As soon as a frame's
   * header is known, before its payload is read, an unknown frame is charged its header and
   * payload, and a MESSAGE frame its payload, which are what the call's stream counts too. A
   * ZSTD_MESSAGE frame is not charged: it is returned still compressed, and whoever decompresses
   * it charges its decompressed size, as the protocol counts compressed messages. A charge past
   * the budget rejects with ResourceExhausted, like a frame longer than `maxFrameSize`, which
   * rejects before its payload is read as well. `charged` is what the stream cost so far, for the
   * caller to deduct from the limit its streams share. A stream that is reset rejects with the
   * reader's error.
   *
   * With `timed`, the message result also has `arrival`: when the stream's chunks that hold the
   * message's frame arrived, as FrameReader.arrival says it, where the frame alone counts, not the
   * stream type and flow ID before it. A chunk that holds both is stamped when it arrived, not when
   * the frame is read.
   */
  async readMessage(maxFrameSize = DefaultMaxFrameSize, budget = Infinity, timed = false) {
    const frames = new FrameReader(this.#source, timed);
    let charged = 0;
    const charge = (type, known, headerLength, payloadLength) => {
      // Other known frames make the stream invalid and cost nothing.
      const size =
        type === FrameType.Message ? payloadLength : known ? 0 : headerLength + payloadLength;
      if (size > budget - charged) {
        throw resourceExhausted(`message stream exceeds the cumulative limit of ${budget} bytes`);
      }
      charged += size;
    };
    let message;
    let arrival;
    for (;;) {
      let frame;
      try {
        frame = await frames.readFrame(maxFrameSize, charge);
      } catch (error) {
        // FrameReader reports a frame cut short by FIN as Unavailable; a read that failed does
        // not leave the stream ended.
        if (this.#source.ended && error?.code === Code.Unavailable) {
          return { kind: "invalid", reason: "message stream ended inside a frame", charged };
        }
        throw error;
      }
      if (frame === null) {
        return message === undefined
          ? { kind: "invalid", reason: "message stream without a message frame", charged }
          : timed
            ? { kind: "message", frame: message, charged, arrival }
            : { kind: "message", frame: message, charged };
      }
      if (frame.type !== FrameType.Message && frame.type !== FrameType.ZstdMessage) {
        return {
          kind: "invalid",
          reason: `frame of type ${frame.type} on a message stream`,
          charged,
        };
      }
      if (message !== undefined) {
        return {
          kind: "invalid",
          reason: "message stream with more than one message frame",
          charged,
        };
      }
      message = frame;
      arrival = frames.arrival;
    }
  }
}

/**
 * Reads a whole message stream from `reader`: `{ kind: "message", flow, frame, charged }`, `{ kind:
 * "invalid", reason, charged }` for a protocol error, or `{ kind: "ignored", charged: 0 }` for a
 * stream of unknown type, one that ended before its flow ID, or one on flow 0. `budget` is the
 * call's remaining cumulative limit. See MessageStreamReader.readMessage() for the rest.
 */
export async function readMessageStream(
  reader,
  maxFrameSize = DefaultMaxFrameSize,
  budget = Infinity,
) {
  const stream = new MessageStreamReader(reader);
  const header = await stream.readHeader();
  if (header.kind !== "flow") {
    return { kind: "ignored", charged: 0 };
  }
  const result = await stream.readMessage(maxFrameSize, budget);
  return result.kind === "message" ? { ...result, flow: header.flow } : result;
}

/**
 * The bytes of a stream as the header reader and the frame reader take them in turn: the header
 * reader hands back what it did not use, and the stream's end is remembered. It also stamps each
 * read of the stream with the `performance.now()` time it returned, as `at`, which is also the
 * time of the bytes handed back: the frame reader needs it for a timed call, and the stream does
 * not know yet whether its call is timed when it reads its prefix. A clock read per chunk is cheap
 * next to a stream.
 */
class Source {
  #reader;
  #unused = EmptyBytes;
  /** When the latest read of the stream returned. */
  #at = 0;
  /** Whether the stream ended. */
  ended = false;

  constructor(reader) {
    this.#reader = reader;
  }

  /** Reads like a ReadableStream reader, the bytes handed back first, with `at` added. */
  async read() {
    if (this.#unused.byteLength > 0) {
      const value = this.#unused;
      this.#unused = EmptyBytes;
      return { done: false, value, at: this.#at };
    }
    const { done, value } = await this.#reader.read();
    this.#at = performance.now();
    if (done) {
      this.ended = true;
    }
    return { done, value, at: this.#at };
  }

  /** Reads a varint, waiting for the chunks that complete it; null if the stream ended first. */
  async readVarint() {
    let bytes = EmptyBytes;
    for (;;) {
      const varint = readVarint(bytes, 0);
      if (varint !== null) {
        this.#unused = bytes.subarray(varint.next);
        return varint.value;
      }
      const { done, value } = await this.read();
      if (done) {
        return null;
      }
      bytes = bytes.byteLength === 0 ? byteView(value) : concat(bytes, byteView(value));
    }
  }
}

function concat(first, second) {
  const bytes = new Uint8Array(first.byteLength + second.byteLength);
  bytes.set(first);
  bytes.set(second, first.byteLength);
  return bytes;
}
