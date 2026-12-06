// The zstd codec of compressed messages, the `@trevrpc/trevrpc-js/zstd` entry point: TrevRPC's
// dictionaries and frame parameters over @trevrpc/zstd, which runs the reference libzstd as
// WebAssembly (about 130 KB gzipped), so it is a separate entry point that applications without
// compression never load.
import { createZstd } from "@trevrpc/zstd";

import { byteView } from "./bytes.js";

/** The magic number of zstd-format dictionaries (RFC 8878, section 5). */
const DictionaryMagic = 0xec30a437;
const DefaultLevel = 1;
const FullName = /^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$/;
// How many bytes of messages a stream frame takes before the encoder ends it and starts the next.
// libzstd's streaming buffer wraps once a 64 KiB window has filled, and from then on matches its
// history in two pieces, which costs a quarter more CPU per message. Ending the frame first keeps
// the history in one piece and makes messages less than 1% larger, since the next frame starts
// afresh (or from the dictionary again).
const FrameLimit = 60 << 10;

/**
 * Creates the compression settings of a channel: the dictionaries it holds, each with the
 * protobuf message types it compresses, and the zstd level of outgoing messages. Settings without
 * dictionaries still enable stream compression, and compression without a dictionary, on the
 * methods that allow them.
 */
export async function createCompression({ dictionaries = [], level = DefaultLevel } = {}) {
  if (!Number.isInteger(level)) {
    throw new TypeError("compression level must be an integer");
  }
  const parsed = dictionaries.map(parseDictionary);
  const ids = new Set();
  const types = new Set();
  for (const { id, messages } of parsed) {
    if (ids.has(id)) {
      throw new TypeError(`compression dictionaries share ID ${id}`);
    }
    ids.add(id);
    for (const name of messages) {
      if (types.has(name)) {
        throw new TypeError(`message type ${name} is in two compression dictionaries`);
      }
      types.add(name);
    }
  }
  const fingerprints = await Promise.all(parsed.map(({ data }) => fingerprintOf(data)));
  const codec = new Codec(await createZstd(), level === 0 ? DefaultLevel : level);
  return new Compression(
    parsed.map((dictionary, index) => codec.dictionary(dictionary, fingerprints[index])),
    codec,
  );
}

/** Validates one dictionary option as `{ id, data, messages }`. */
function parseDictionary({ data, messages = [] }, index) {
  const bytes = byteView(data);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (bytes.byteLength < 8 || view.getUint32(0, true) !== DictionaryMagic) {
    throw new TypeError(`compression dictionary ${index} is not a zstd-format dictionary`);
  }
  const id = view.getUint32(4, true);
  if (id === 0) {
    throw new TypeError(`compression dictionary ${index} has dictionary ID 0`);
  }
  const names = [...messages];
  for (const name of names) {
    if (typeof name !== "string" || !FullName.test(name)) {
      throw new TypeError(
        `compression dictionary ${index}: invalid message type ${JSON.stringify(name)}`,
      );
    }
  }
  return { id, data: bytes, messages: names };
}

/** A dictionary's fingerprint: the first 8 bytes of its SHA-256 digest. */
async function fingerprintOf(data) {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", data), 0, 8);
}

/** Compression settings; see createCompression. Channels use them through these methods only. */
class Compression {
  #byId = new Map();
  #byType = new Map();
  #codec;

  constructor(dictionaries, codec) {
    this.#codec = codec;
    for (const dictionary of dictionaries) {
      this.#byId.set(dictionary.id, dictionary);
      for (const name of dictionary.messages) {
        this.#byType.set(name, dictionary);
      }
    }
    /**
     * Compression without a dictionary, as the dictionary with ID 0 the negotiation treats it as:
     * `compress(body)` and `decompress(payload, size)` like a dictionary's.
     */
    this.plain = codec.plain();
    this.#byId.set(0, this.plain);
    /**
     * A client's dictionary_query: every dictionary as `{ id, fingerprint }`, then `{}`, the
     * query for compression without a dictionary (ID 0 without a fingerprint, which encodes
     * as an empty entry).
     */
    this.query = Object.freeze([
      ...dictionaries.map(({ id, fingerprint }) => ({ id, fingerprint })),
      Object.freeze({}),
    ]);
    Object.freeze(this);
  }

  /** The dictionary with Dictionary_ID id, `plain` for 0, or undefined. */
  dictionary(id) {
    return this.#byId.get(id);
  }

  /** The dictionary that compresses messages of the full protobuf type name, or undefined. */
  dictionaryFor(name) {
    return this.#byType.get(name);
  }

  /**
   * Creates the compressing context of one direction of a call, with a window of 2^windowLog
   * bytes, starting from `dictionary` unless it is undefined. Its `encode(body)` returns the
   * chunk of one message and throws if the context failed; `close()` frees it.
   */
  streamEncoder(dictionary, windowLog) {
    return this.#codec.streamEncoder(dictionary, windowLog);
  }

  /**
   * Creates the decompressing context of one direction of a call, for windows of at most
   * 2^windowLogMax bytes. Its `decode(chunk, size, frameDictionary)` decompresses a validated chunk
   * into exactly size bytes or throws; `frameDictionary` is undefined for a chunk inside a frame,
   * and the frame's dictionary, or null for none, for one that starts a frame. `close()` frees it.
   */
  streamDecoder(windowLogMax) {
    return this.#codec.streamDecoder(windowLogMax);
  }

  /** libzstd's estimate of the memory of one stream compressing context. */
  streamEncoderCost(windowLog) {
    return this.#codec.streamEncoderCost(windowLog);
  }

  /** libzstd's estimate of the memory of one stream decompressing context. */
  streamDecoderCost(windowLogMax) {
    return this.#codec.streamDecoderCost(windowLogMax);
  }
}

/**
 * TrevRPC's frames over one @trevrpc/zstd instance: a compressor and a decompressor for
 * ZSTD_MESSAGE payloads, which are magicless frames with a Dictionary_ID and a Frame_Content_Size
 * and without a checksum, the digested dictionaries, and the stream contexts of open calls, which
 * write the same frames without the content size.
 */
class Codec {
  #zstd;
  #level;
  #compressor;
  #decompressor;
  /** The @trevrpc/zstd dictionary of each dictionary. */
  #digested = new WeakMap();

  constructor(zstd, level) {
    this.#zstd = zstd;
    this.#level = level;
    // The content size, the dictionary ID and no checksum are @trevrpc/zstd's defaults.
    this.#compressor = zstd.compressor({ level, magicless: true });
    this.#decompressor = zstd.decompressor({ magicless: true });
  }

  /** Digests a parsed dictionary for compression at the codec's level and for decompression. */
  dictionary({ id, data, messages }, fingerprint) {
    let digested;
    try {
      digested = this.#zstd.dictionary(data, { level: this.#level });
    } catch {
      throw new TypeError(`compression dictionary ${id} cannot be loaded`);
    }
    const dictionary = Object.freeze({
      id,
      fingerprint,
      messages: Object.freeze(messages),
      compress: (body) => this.#compress(body, digested),
      decompress: (payload, size) => this.#decompressor.decompress(payload, size, digested),
    });
    this.#digested.set(dictionary, digested);
    return dictionary;
  }

  /** Compression without a dictionary, as Compression.plain. */
  plain() {
    return Object.freeze({
      id: 0,
      fingerprint: new Uint8Array(0),
      messages: Object.freeze([]),
      compress: (body) => this.#compress(body, undefined),
      decompress: (payload, size) => this.#decompressor.decompress(payload, size),
    });
  }

  /** See Compression.streamEncoder. */
  streamEncoder(dictionary, windowLog) {
    const encoder = this.#zstd.streamCompressor({
      level: this.#level,
      windowLog,
      magicless: true,
      dictionary: dictionary === undefined ? undefined : this.#digestedOf(dictionary),
    });
    let inFrame = 0;
    return {
      encode: (body) => {
        // An empty message never ends a frame, so it stays an empty chunk.
        const end = inFrame + body.byteLength >= FrameLimit;
        inFrame = end ? 0 : inFrame + body.byteLength;
        return encoder.compress(body, end);
      },
      close: () => encoder.close(),
    };
  }

  /** See Compression.streamDecoder. */
  streamDecoder(windowLogMax) {
    const decoder = this.#zstd.streamDecompressor({ magicless: true, windowLogMax });
    return {
      decode: (chunk, size, frameDictionary) => {
        if (frameDictionary !== undefined) {
          decoder.setDictionary(
            frameDictionary === null ? undefined : this.#digestedOf(frameDictionary),
          );
        }
        return decoder.decompress(chunk, size);
      },
      close: () => decoder.close(),
    };
  }

  streamEncoderCost(windowLog) {
    return this.#zstd.streamCompressorCost({ level: this.#level, windowLog });
  }

  streamDecoderCost(windowLogMax) {
    return this.#zstd.streamDecompressorCost({ windowLogMax });
  }

  /** The @trevrpc/zstd dictionary of one of this codec's dictionaries, or throws. */
  #digestedOf(dictionary) {
    const digested = this.#digested.get(dictionary);
    if (digested === undefined) {
      throw new TypeError("not a dictionary of these compression settings");
    }
    return digested;
  }

  /**
   * Compresses body into a new payload, or returns undefined if that fails, and the message then
   * travels uncompressed.
   */
  #compress(body, digested) {
    try {
      return this.#compressor.compress(body, digested);
    } catch {
      return undefined;
    }
  }
}
