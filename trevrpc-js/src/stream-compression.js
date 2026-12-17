// Stream compression: each direction of a call may compress its messages with one zstd context
// that lasts as long as the call, sent as ZSTD_STREAM_MESSAGE frames (see the "Stream Compression"
// section of the wire format). A client offers it in its REQUEST on methods that allow it, and
// may compress its requests once the server's ANSWER accepts them, or from the start when it offers
// optimistically. Contexts hold memory for the whole call, so every channel has a budget for them.
//
// Field compression (see field-compression.js) shares the budget and the call's negotiation: a
// client offers it with the call's REQUEST, decodes field-compressed responses from the first, and
// sends field-compressed requests once the server's ANSWER accepts them. It needs no zstd, so a
// channel without compression settings offers it alone; with them, a message may also go through
// the direction's zstd context after its field encoding, as a ZSTD_FIELD_MESSAGE.
import { deferred } from "./async.js";
import { encodeMessage, parseStreamChunk } from "./compression.js";
import {
  FieldDecoder,
  FieldDecoderMemory,
  FieldEncoder,
  FieldError,
  FieldTooLargeError,
} from "./field-compression.js";
import { FrameType } from "./framing.js";
import { internal, resourceExhausted } from "./status.js";
import { readVarint, varintLength, writeVarint } from "./varint.js";
import { StreamCompression } from "./wire.js";

/** The window of every stream context, as a base-2 logarithm: the wire format fixes it at 64 KiB. */
const StreamWindowLog = 16;
/** A direction's context starts with this message; earlier ones are compressed per message. */
const StreamCompressionStart = 3;

/** The default memory budget of one channel's stream contexts, in bytes. */
export const DefaultStreamCompressionMemory = 64 * 1024 * 1024;

/** The steps in which a field sender reserves memory for what its state holds. */
const FieldReservationStep = 32 * 1024;
/** How many messages a direction sends without zstd before it tries zstd on its field messages again. */
const FieldProbeEvery = 32;

/**
 * The memory stream contexts and field compression state may hold, shared by the calls of one
 * channel. With `fields` false, calls within the budget never offer field compression.
 */
export class StreamBudget {
  #available;
  fields;

  constructor(bytes = DefaultStreamCompressionMemory, fields = true) {
    if (!(Number.isSafeInteger(bytes) && bytes >= 0)) {
      throw new TypeError("streamCompressionMemory must be a non-negative integer number of bytes");
    }
    if (typeof fields !== "boolean") {
      throw new TypeError("fieldCompression must be a boolean");
    }
    this.#available = bytes;
    this.fields = fields;
  }

  /** Whether `bytes` fit now. */
  fits(bytes) {
    return bytes <= this.#available;
  }

  /** Sets aside `bytes`, returning a function that gives them back, or undefined if they do not fit. */
  reserve(bytes) {
    if (bytes > this.#available) {
      return undefined;
    }
    this.#available -= bytes;
    let held = true;
    return () => {
      if (held) {
        held = false;
        this.#available += bytes;
      }
    };
  }
}

const defaultBudgets = new WeakMap();

/**
 * The stream budget of a transport: a Channel's own, which a transport that wraps one forwards, or
 * a default one per other transport.
 */
export function streamBudget(transport) {
  const budget = transport.streamCompressionBudget;
  if (budget !== undefined) {
    return budget;
  }
  let fallback = defaultBudgets.get(transport);
  if (fallback === undefined) {
    fallback = new StreamBudget();
    defaultBudgets.set(transport, fallback);
  }
  return fallback;
}

/**
 * Whether calls of a method with these settings (`rpc.compressStream`) may offer field compression
 * on `transport`, whatever its compression settings: the REQUEST of such a call is set up once its
 * stream is open, like those that negotiate compression.
 */
export function mayCompressFields(transport, rpc) {
  if (rpc.compressStream === undefined) {
    return false;
  }
  const budget = streamBudget(transport);
  // Without room for the first step of a state, a call offers none.
  return budget.fields && budget.fits(FieldReservationStep);
}

/**
 * Whether zstd pays on a direction's field-compressed messages: a decaying average of the bytes it
 * saved on the recent messages it compressed, and a probe every so often while it is off. The
 * choice travels as the frame type, so it costs no bytes, and messages sent without zstd never
 * enter its context.
 */
class FieldGate {
  /** The bytes saved per message, in sixteenths, decaying by an eighth per compressed message. */
  #savings = 16;
  #skipped = 0;

  /** Whether the next message should be compressed with zstd. */
  compress() {
    if (this.#savings > 0 || this.#skipped >= FieldProbeEvery) {
      this.#skipped = 0;
      return true;
    }
    this.#skipped += 1;
    return false;
  }

  /** Counts a message of `plain` bytes that zstd made `compressed` bytes. */
  record(plain, compressed) {
    this.#savings = this.#savings - Math.trunc(this.#savings / 8) + (plain - compressed) * 2;
  }
}

/**
 * The field compression of a call's request direction, from its sender's side. It holds memory in
 * proportion to what its state holds, reserved in steps as it grows, and gives it all back when
 * the direction stops, which it does when its budget cannot grow or a payload is too large to
 * send.
 */
class FieldSender {
  encoder = new FieldEncoder();
  gate = new FieldGate();
  /** Whether the server's ANSWER accepted field-compressed requests. */
  enabled = false;
  /** The largest payload the receiver takes, or 0 for no limit. */
  maxFrame;
  #budget;
  #releases = [];
  #reserved = 0;
  /**
   * Set once the direction sends no more field-compressed messages: a payload came out too large
   * to send, so the encoder's state has a message the receiver never sees, or the budget could not
   * grow to cover what the state holds.
   */
  stopped = false;

  constructor(budget, maxFrame) {
    this.#budget = budget;
    this.maxFrame = maxFrame;
  }

  /** Reserves the first step of memory, and returns whether the budget has room for it. */
  attach() {
    const release = this.#budget.reserve(FieldReservationStep);
    if (release === undefined) {
      return false;
    }
    this.#releases.push(release);
    this.#reserved = FieldReservationStep;
    return true;
  }

  /** Whether messages may be field-compressed now. */
  get active() {
    return this.enabled && !this.stopped && !this.encoder.broken;
  }

  /** Grows the reservation to cover what the encoder's state holds, or stops the direction when the budget cannot. */
  cover() {
    let covered = true;
    while (covered && this.#reserved < this.encoder.held) {
      const release = this.#budget.reserve(FieldReservationStep);
      covered = release !== undefined;
      if (covered) {
        this.#releases.push(release);
        this.#reserved += FieldReservationStep;
      }
    }
    if (!covered) {
      this.stop();
    }
  }

  /** Stops field compression for the rest of the direction, freeing the encoder's state and its reservation. */
  stop() {
    this.stopped = true;
    this.encoder = new FieldEncoder();
    this.release();
  }

  /** Gives back the memory. */
  release() {
    this.#reserved = 0;
    for (const release of this.#releases.splice(0)) {
      release();
    }
  }
}

/**
 * The stream compression of one call on the client. `directions` is `{ requests, responses }`:
 * the directions the method allows it on. `session` picks dictionaries for request contexts, and
 * `accept` maps the dictionary IDs the call accepts on its responses to their dictionaries, which
 * response frames may start from. `compression` may be undefined, for a channel without
 * compression settings, which offers field compression alone; then `session` and `accept` are
 * unused. `streamsResponse` says whether the method's responses stream, and `maxFrameSize` is the
 * largest payload the server takes.
 */
export class CallStreams {
  #compression;
  #budget;
  #requests;
  #responses;
  #streamsResponse;
  #maxFrameSize;
  #session;
  #requestType;
  #accept;
  /** Whether the REQUEST offered stream compression. */
  #offered = false;
  /** Whether requests may be stream-compressed: the call is optimistic, or the server accepted. */
  #requestsEnabled = false;
  #requestsSent = 0;
  /** Whether the request direction stays per-message for the rest of the call. */
  #requestsStopped = false;
  #encoder;
  #decoder;
  /** Whether a response frame is open, so the next non-empty chunk continues it. */
  #inFrame = false;
  #closed = false;
  #releases = [];

  /** The request direction's field compression, once the REQUEST offered it and it fits the budget. */
  #fieldSender;
  /** The response direction's field state, once the REQUEST offered field compression for it. */
  #fieldDecoder;

  constructor(
    compression,
    budget,
    directions,
    { session, requestType, accept, streamsResponse = false, maxFrameSize = 0 },
  ) {
    this.#compression = compression;
    this.#budget = budget;
    this.#requests = directions.requests;
    this.#responses = directions.responses;
    this.#streamsResponse = streamsResponse;
    this.#maxFrameSize = maxFrameSize;
    this.#session = session;
    this.#requestType = requestType;
    this.#accept = accept;
  }

  /**
   * Sets the REQUEST's offer, and returns whether it is an optimistic one. With zstd, it sets
   * `streamCompression`: a call whose responses may be compressed first reserves their
   * decompressing context, and offers nothing if that does not fit; a call that only compresses
   * requests offers so the server can answer. With `optimistic`, a call whose requests may be
   * compressed offers optimistically if the budget has room for their compressing context now: its
   * requests are enabled from the start, and the server accepts or refuses the call at dispatch.
   *
   * Field compression is offered, as `fieldCompression`, unless the budget turned it off or the
   * call's responses stream and are not stream-compressed, which the client then could not decode
   * field-compressed. The field state of the responses is reserved now, since the server may start
   * sending as soon as it reads the offer, and the first step of the requests'. Without room for
   * the responses' state the call offers none, in either direction.
   */
  offer(request, optimistic = false) {
    const zstd = this.#compression !== undefined;
    if (zstd && this.#responses) {
      const release = this.#budget.reserve(this.#compression.streamDecoderCost(StreamWindowLog));
      if (release === undefined) {
        return false;
      }
      this.#releases.push(release);
    }
    let fields = this.#budget.fields && (this.#responses || !this.#streamsResponse);
    if (fields && this.#responses) {
      const release = this.#budget.reserve(FieldDecoderMemory);
      if (release === undefined) {
        fields = false;
      } else {
        this.#releases.push(release);
        this.#fieldDecoder = new FieldDecoder();
      }
    }
    if (fields && this.#requests) {
      const sender = new FieldSender(this.#budget, this.#maxFrameSize);
      if (sender.attach()) {
        this.#fieldSender = sender;
      } else if (this.#fieldDecoder === undefined) {
        fields = false;
      }
    }
    if (fields) {
      request.fieldCompression = true;
    }
    if (!zstd) {
      return false;
    }
    this.#offered = true;
    if (
      optimistic &&
      this.#requests &&
      this.#budget.fits(this.#compression.streamEncoderCost(StreamWindowLog))
    ) {
      request.streamCompression = StreamCompression.Optimistic;
      this.#requestsEnabled = true;
      return true;
    }
    request.streamCompression = StreamCompression.Enabled;
    return false;
  }

  /** Records that the server's ANSWER accepted stream-compressed requests. */
  accept() {
    if (this.#offered && this.#requests) {
      this.#requestsEnabled = true;
    }
  }

  /** Records that the server's ANSWER accepted field-compressed requests. */
  acceptFields() {
    if (this.#fieldSender !== undefined) {
      this.#fieldSender.enabled = true;
    }
  }

  /**
   * Encodes a request message: field-compressed once the server's answer allows it, whether or
   * not it also goes through the direction's context; through the context once that exists, and
   * per message, with `dictionary`, before. The context starts with the direction's third message
   * if the server's answer allows it and its memory fits the budget.
   */
  encode(body, dictionary) {
    if (!this.#requests) {
      return encodeMessage(body, dictionary);
    }
    this.#requestsSent += 1;
    const sender = this.#fieldSender;
    if (sender?.active) {
      const encoded = this.#encodeFields(sender, body);
      if (encoded !== undefined) {
        return encoded;
      }
    }
    this.#startEncoderIfDue();
    if (this.#encoder === undefined) {
      return encodeMessage(body, dictionary);
    }
    return this.#compress(body, FrameType.ZstdStreamMessage, body.byteLength).message;
  }

  /**
   * Encodes a message with field compression, as a ZSTD_FIELD_MESSAGE while the zstd context runs
   * and pays, else as a FIELD_MESSAGE. It returns undefined, and changes nothing, when the field
   * encoder declines the message; the caller then sends it another way.
   */
  #encodeFields(sender, body) {
    const payload = sender.encoder.encode(body);
    if (payload === undefined) {
      return undefined;
    }
    if (sender.maxFrame > 0 && payload.byteLength > sender.maxFrame) {
      // The receiver would refuse the frame, and has not seen the message, so the direction
      // sends no more field-compressed messages.
      sender.stop();
      return undefined;
    }
    sender.cover();
    if (sender.gate.compress()) {
      this.#startEncoderIfDue();
      if (this.#encoder !== undefined) {
        const { message, length } = this.#compress(
          payload,
          FrameType.ZstdFieldMessage,
          body.byteLength,
        );
        sender.gate.record(payload.byteLength, length);
        return message;
      }
    }
    return { type: FrameType.FieldMessage, payload, size: body.byteLength };
  }

  /**
   * Compresses `body` with the direction's context into the outgoing message of a frame of type
   * `type`, whose message is `size` bytes, and returns it with the length of the frame's payload.
   */
  #compress(body, type, size) {
    const chunk = this.#encoder.encode(body);
    const payload = new Uint8Array(varintLength(body.byteLength) + chunk.byteLength);
    payload.set(chunk, writeVarint(payload, 0, body.byteLength));
    return { message: { type, payload, size }, length: payload.byteLength };
  }

  /** Starts the direction's context if the message being sent is the first it compresses with one. */
  #startEncoderIfDue() {
    if (
      this.#encoder === undefined &&
      !this.#requestsStopped &&
      this.#requestsEnabled &&
      this.#requestsSent >= StreamCompressionStart
    ) {
      this.#startEncoder();
    }
  }

  #startEncoder() {
    const release = this.#budget.reserve(this.#compression.streamEncoderCost(StreamWindowLog));
    if (release === undefined) {
      this.#requestsStopped = true;
      return;
    }
    try {
      this.#encoder = this.#compression.streamEncoder(
        this.#session.requestDictionary(this.#requestType),
        StreamWindowLog,
      );
    } catch {
      release();
      this.#requestsStopped = true;
      return;
    }
    this.#releases.push(release);
  }

  /**
   * Decompresses the payload of a ZSTD_STREAM_MESSAGE frame on the response. A message above
   * maxSize is ResourceExhausted, found before decompressing; every other fault is Internal, and
   * the call cannot continue after it.
   */
  receive(payload, maxSize) {
    if (!(this.#offered && this.#responses) || this.#closed) {
      throw internal("stream-compressed message where stream compression is not enabled");
    }
    return this.#decompress(payload, maxSize);
  }

  /**
   * Decodes the payload of a FIELD_MESSAGE frame on the response, or of a ZSTD_FIELD_MESSAGE, which
   * the direction's context decompresses first. A message above maxSize is ResourceExhausted,
   * found as decoding passes it; every other fault is Internal, and the call cannot continue after
   * it.
   */
  receiveFields(type, payload, maxSize) {
    if (
      this.#closed ||
      (type === FrameType.ZstdFieldMessage && !(this.#offered && this.#responses))
    ) {
      throw internal("stream-compressed message where stream compression is not enabled");
    }
    if (this.#fieldDecoder === undefined) {
      throw internal("field-compressed message where field compression is not enabled");
    }
    const fields =
      type === FrameType.ZstdFieldMessage ? this.#decompress(payload, maxSize) : payload;
    try {
      return this.#fieldDecoder.decode(fields, maxSize);
    } catch (error) {
      if (error instanceof FieldTooLargeError) {
        throw resourceExhausted(`field-compressed message exceeds maximum ${maxSize}`);
      }
      throw internal(
        error instanceof FieldError
          ? `invalid FIELD_MESSAGE payload: ${error.message}`
          : "invalid FIELD_MESSAGE payload",
      );
    }
  }

  /** Decompresses a chunk with the direction's context; see receive(). */
  #decompress(payload, maxSize) {
    const size = readVarint(payload, 0);
    if (size === null || typeof size.value !== "number") {
      throw internal("invalid ZSTD_STREAM_MESSAGE payload");
    }
    if (size.value > maxSize) {
      throw resourceExhausted(
        `compressed message of ${size.value} bytes exceeds maximum ${maxSize}`,
      );
    }
    const chunk = payload.subarray(size.next);
    const info = parseStreamChunk(chunk, !this.#inFrame, StreamWindowLog);
    let frameDictionary;
    if (info.startsFrame) {
      frameDictionary = null;
      if (info.dictionaryId !== 0) {
        frameDictionary = this.#accept?.get(info.dictionaryId);
        if (frameDictionary === undefined) {
          throw internal(
            `stream-compressed message uses dictionary ${info.dictionaryId}, which is not accepted`,
          );
        }
      }
    }
    let message;
    try {
      this.#decoder ??= this.#compression.streamDecoder(StreamWindowLog);
      message = this.#decoder.decode(chunk, size.value, frameDictionary);
    } catch {
      throw internal("invalid ZSTD_STREAM_MESSAGE payload");
    }
    if (chunk.byteLength > 0) {
      this.#inFrame = !info.endsFrame;
    }
    return message;
  }

  /** Frees the call's contexts and returns their memory; every way a call ends gets here. */
  close() {
    this.#closed = true;
    this.#encoder?.close();
    this.#decoder?.close();
    this.#encoder = undefined;
    this.#decoder = undefined;
    this.#requestsStopped = true;
    this.#fieldSender?.release();
    this.#fieldSender = undefined;
    this.#fieldDecoder = undefined;
    for (const release of this.#releases.splice(0)) {
      release();
    }
  }
}

/** The most request bytes an optimistic call keeps for a replay. */
export const MaxReplayBytes = 1 << 20;

/**
 * The requests an optimistic call has sent while the server has not yet accepted or refused it:
 * the marshalled messages, before compression, so a refused call can be replayed. They are held
 * within MaxReplayBytes and the channel's stream budget; a request that does not fit waits for
 * the decision. `decided` settles with "accepted", "refused" or "ended".
 */
export class ReplayCopies {
  #budget;
  #bodies = [];
  #bytes = 0;
  #releases = [];
  #decision = deferred();
  decided = this.#decision.promise;

  constructor(budget) {
    this.#budget = budget;
  }

  /** Keeps `body`, or returns false if it does not fit; the sender then waits for `decided`. */
  keep(body) {
    if (this.#bytes + body.byteLength > MaxReplayBytes) {
      return false;
    }
    const release = this.#budget.reserve(body.byteLength);
    if (release === undefined) {
      return false;
    }
    this.#releases.push(release);
    this.#bodies.push(body);
    this.#bytes += body.byteLength;
    return true;
  }

  /** Settles the decision, returns the memory, and returns the kept messages in order. */
  settle(outcome) {
    for (const release of this.#releases.splice(0)) {
      release();
    }
    this.#bytes = 0;
    this.#decision.resolve(outcome);
    return this.#bodies.splice(0);
  }
}
