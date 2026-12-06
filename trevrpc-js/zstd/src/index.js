// @trevrpc/zstd: the reference libzstd as a small WebAssembly module, for compressing many small
// messages: dictionaries digested once, one-shot frames into a known size, and streams that flush
// every message as a chunk the peer can decompress on its own.
//
// Each Zstd is one instance of the module. Its contexts, dictionaries and two scratch buffers live
// in the instance's linear memory, which JavaScript only reaches through synchronous calls, so the
// buffers are shared by every call; everything an instance holds is freed with it, and `close()`
// frees one object earlier.
import { Core, State } from "./core.js";
import { ZstdError, errorOf } from "./errors.js";
import wasmBase64 from "./libzstd.js";

export { ZstdError };

/** libzstd's default level, ZSTD_CLEVEL_DEFAULT. */
const DefaultLevel = 3;
/** libzstd's lowest and highest levels, ZSTD_minCLevel() and ZSTD_maxCLevel(). */
const MinLevel = -(1 << 17);
const MaxLevel = 22;
/** libzstd's smallest and, for a 32-bit target, largest window logs. */
const MinWindowLog = 10;
const MaxWindowLog = 30;
/** The largest size a call can produce: exports return sizes as signed 32-bit numbers. */
const MaxSize = 0x7fff_fffe;
/** The magic number of zstd-format dictionaries (RFC 8878, section 5). */
const DictionaryMagic = 0xec30a437;
/** Room for a frame header, block headers and a checksum on top of a stream chunk's bound. */
const ChunkOverhead = 64;

let compiled;

/** Compiles the module once per realm; every Zstd instantiates its own copy. */
function compileModule() {
  compiled ??= WebAssembly.compile(decodeBase64(wasmBase64));
  return compiled;
}

function decodeBase64(text) {
  if (typeof Uint8Array.fromBase64 === "function") {
    return Uint8Array.fromBase64(text);
  }
  const binary = atob(text);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index += 1) {
    bytes[index] = binary.charCodeAt(index);
  }
  return bytes;
}

/** Instantiates the module; see Zstd. */
export async function createZstd() {
  const instance = await WebAssembly.instantiate(await compileModule(), {});
  return new Zstd(new Core(instance.exports));
}

/** One instance of the module: what creates its dictionaries, contexts and estimates. */
class Zstd {
  #core;

  constructor(core) {
    this.#core = core;
  }

  /** The largest frame a compressor writes for size bytes. */
  compressBound(size) {
    return this.#core.exports.zs_compress_bound(checkSize(size, "size")) >>> 0;
  }

  /** Digests a zstd-format or raw content dictionary for both directions, at `level`. */
  dictionary(data, { level = DefaultLevel } = {}) {
    checkLevel(level);
    const bytes = bytesOf(data, "dictionary");
    const core = this.#core;
    const { exports } = core;
    const pointer = core.input(bytes);
    const cdict = exports.zs_cdict_new(pointer, bytes.byteLength, level);
    const ddict = cdict === 0 ? 0 : exports.zs_ddict_new(pointer, bytes.byteLength);
    if (ddict === 0) {
      if (cdict !== 0) {
        exports.zs_cdict_free(cdict);
      }
      throw new ZstdError("dictionary_corrupted", "cannot digest the dictionary");
    }
    return new Dictionary(new DictionaryState(core, dictionaryId(bytes), cdict, ddict));
  }

  /** Creates a context that compresses each input into a frame of its own. */
  compressor({
    level = DefaultLevel,
    magicless = false,
    checksum = false,
    contentSize = true,
    dictionaryId = true,
  } = {}) {
    checkLevel(level);
    const cctx = this.#core.cctx(level, 0, magicless, checksum, contentSize, dictionaryId);
    return new Compressor(this.#core, cctx);
  }

  /** Creates a context that decompresses whole frames. */
  decompressor({ magicless = false } = {}) {
    return new Decompressor(this.#core, this.#core.dctx(magicless, 0));
  }

  /** Creates a context that compresses a stream of messages, each flushed as a chunk. */
  streamCompressor({
    level = DefaultLevel,
    windowLog = 0,
    magicless = false,
    checksum = false,
    dictionaryId = true,
    dictionary,
  } = {}) {
    checkLevel(level);
    checkWindowLog(windowLog, "windowLog");
    const core = this.#core;
    const state = dictionary === undefined ? undefined : core.dictionary(dictionary);
    // A chunk is written before its frame ends, so stream frames never carry the content size.
    const cctx = core.cctx(level, windowLog, magicless, checksum, false, dictionaryId);
    if (state !== undefined) {
      const referenced = core.exports.zs_cctx_ref(cctx, state.cdict);
      if (referenced < 0) {
        core.exports.zs_cctx_free(cctx);
        throw errorOf(referenced, "cannot reference the dictionary");
      }
      state.use();
    }
    return new StreamCompressor(core, cctx, state);
  }

  /** Creates a context that decompresses the chunks of a stream compressor. */
  streamDecompressor({ magicless = false, windowLogMax = 0 } = {}) {
    checkWindowLog(windowLogMax, "windowLogMax");
    return new StreamDecompressor(this.#core, this.#core.dctx(magicless, windowLogMax));
  }

  /** libzstd's estimate of the memory of one stream compressor. */
  streamCompressorCost({ level = DefaultLevel, windowLog = 0 } = {}) {
    checkLevel(level);
    checkWindowLog(windowLog, "windowLog");
    return this.#core.exports.zs_cstream_cost(level, windowLog) >>> 0;
  }

  /** libzstd's estimate of the memory of one stream decompressor. */
  streamDecompressorCost({ windowLogMax = 0 } = {}) {
    checkWindowLog(windowLogMax, "windowLogMax");
    return this.#core.exports.zs_dstream_cost(windowLogMax) >>> 0;
  }
}

/**
 * A dictionary's handles and who uses them. Stream contexts hold on to a dictionary for every
 * frame they start, so closing it only frees the handles once the last of them has closed.
 */
class DictionaryState {
  closed = false;
  #users = 0;

  constructor(core, id, cdict, ddict) {
    this.core = core;
    this.id = id;
    this.cdict = cdict;
    this.ddict = ddict;
  }

  use() {
    this.#users += 1;
  }

  release() {
    this.#users -= 1;
    this.#freeIfUnused();
  }

  close() {
    if (!this.closed) {
      this.closed = true;
      this.#freeIfUnused();
    }
  }

  #freeIfUnused() {
    if (this.closed && this.#users === 0) {
      this.core.exports.zs_cdict_free(this.cdict);
      this.core.exports.zs_ddict_free(this.ddict);
    }
  }
}

/** A digested dictionary; see Zstd.dictionary. */
class Dictionary {
  constructor(state) {
    // A plain property under a private symbol, which every call reads, is quicker to read than a
    // private field behind a brand check.
    Object.defineProperty(this, State, { value: state });
    /** The Dictionary_ID of a zstd-format dictionary, or 0 for raw content. */
    this.id = state.id;
    Object.freeze(this);
  }

  /** Frees the dictionary once no stream context uses it; it cannot be used again. */
  close() {
    this[State].close();
  }
}

/** Compresses inputs into frames of their own; see Zstd.compressor. */
class Compressor {
  #core;
  #cctx;

  constructor(core, cctx) {
    this.#core = core;
    this.#cctx = cctx;
  }

  /** Compresses data into one frame, with `dictionary` unless it is undefined. */
  compress(data, dictionary) {
    if (this.#cctx === 0) {
      throw new TypeError("zstd: the compressor is closed");
    }
    const core = this.#core;
    const cdict = dictionary === undefined ? 0 : core.dictionary(dictionary).cdict;
    const bytes = bytesOf(data, "data");
    const capacity = core.exports.zs_compress_bound(bytes.byteLength) >>> 0;
    const output = core.output(capacity);
    const input = core.input(bytes);
    const size = core.exports.zs_compress(
      this.#cctx,
      cdict,
      output,
      capacity,
      input,
      bytes.byteLength,
    );
    if (size < 0) {
      throw errorOf(size, "compression failed");
    }
    return core.copyOut(output, size);
  }

  close() {
    if (this.#cctx !== 0) {
      this.#core.exports.zs_cctx_free(this.#cctx);
      this.#cctx = 0;
    }
  }
}

/** Decompresses whole frames; see Zstd.decompressor. */
class Decompressor {
  #core;
  #dctx;

  constructor(core, dctx) {
    this.#core = core;
    this.#dctx = dctx;
  }

  /**
   * Decompresses the frames in `frame` into exactly size bytes, with `dictionary` unless it is
   * undefined, or throws.
   */
  decompress(frame, size, dictionary) {
    if (this.#dctx === 0) {
      throw new TypeError("zstd: the decompressor is closed");
    }
    checkSize(size, "size");
    const core = this.#core;
    const ddict = dictionary === undefined ? 0 : core.dictionary(dictionary).ddict;
    const bytes = bytesOf(frame, "frame");
    const output = core.output(size);
    const input = core.input(bytes);
    const written = core.exports.zs_decompress(
      this.#dctx,
      ddict,
      output,
      size,
      input,
      bytes.byteLength,
    );
    if (written < 0) {
      throw errorOf(written, "decompression failed");
    }
    if (written !== size) {
      throw new ZstdError("srcSize_wrong", `the frame holds ${written} bytes, not ${size}`);
    }
    return core.copyOut(output, size);
  }

  close() {
    if (this.#dctx !== 0) {
      this.#core.exports.zs_dctx_free(this.#dctx);
      this.#dctx = 0;
    }
  }
}

/** Compresses a stream of messages; see Zstd.streamCompressor. */
class StreamCompressor {
  #core;
  #cctx;
  #dictionary;
  #failed = false;

  constructor(core, cctx, dictionary) {
    this.#core = core;
    this.#cctx = cctx;
    this.#dictionary = dictionary;
  }

  /**
   * Compresses data and flushes it as one chunk, which also ends the frame when `end` is true; the
   * next chunk then starts a new frame, from the dictionary again. Throws if compression fails,
   * which leaves the compressor unusable.
   */
  compress(data, end = false) {
    if (this.#cctx === 0) {
      throw new TypeError("zstd: the stream compressor is closed");
    }
    if (this.#failed) {
      throw new ZstdError("stage_wrong", "the stream compressor failed earlier");
    }
    const core = this.#core;
    const bytes = bytesOf(data, "data");
    const capacity = (core.exports.zs_compress_bound(bytes.byteLength) >>> 0) + ChunkOverhead;
    const output = core.output(capacity);
    const input = core.input(bytes);
    const size = core.exports.zs_stream_compress(
      this.#cctx,
      output,
      capacity,
      input,
      bytes.byteLength,
      end ? 1 : 0,
    );
    if (size < 0) {
      this.#failed = true;
      throw errorOf(size, "stream compression failed");
    }
    return core.copyOut(output, size);
  }

  close() {
    if (this.#cctx !== 0) {
      // The context goes first: the dictionary must outlive it.
      this.#core.exports.zs_cctx_free(this.#cctx);
      this.#cctx = 0;
      this.#dictionary?.release();
      this.#dictionary = undefined;
    }
  }
}

/** Decompresses the chunks of a stream compressor; see Zstd.streamDecompressor. */
class StreamDecompressor {
  #core;
  #dctx;
  #dictionary;
  #failed = false;

  constructor(core, dctx) {
    this.#core = core;
    this.#dctx = dctx;
  }

  /**
   * Makes the frame that starts with the next chunk decompress with `dictionary`, or with none when
   * it is undefined, as do the frames after it. Throws a ZstdError with code "stage_wrong" inside a
   * frame.
   */
  setDictionary(dictionary) {
    const dctx = this.#open();
    const core = this.#core;
    const state = dictionary === undefined ? undefined : core.dictionary(dictionary);
    const referenced = core.exports.zs_dctx_ref(dctx, state === undefined ? 0 : state.ddict);
    if (referenced < 0) {
      throw errorOf(referenced, "cannot change the dictionary");
    }
    if (state !== this.#dictionary) {
      state?.use();
      this.#dictionary?.release();
      this.#dictionary = state;
    }
  }

  /**
   * Decompresses one chunk into exactly size bytes, or throws, which leaves the decompressor
   * unusable.
   */
  decompress(chunk, size) {
    const dctx = this.#open();
    checkSize(size, "size");
    const bytes = bytesOf(chunk, "chunk");
    if (bytes.byteLength === 0) {
      if (size !== 0) {
        throw new ZstdError("srcSize_wrong", `an empty chunk holds 0 bytes, not ${size}`);
      }
      return new Uint8Array(0);
    }
    // One spare byte: libzstd holds back output that does not fit, so a chunk longer than size only
    // shows as that byte.
    const core = this.#core;
    const capacity = size + 1;
    const output = core.output(capacity);
    const input = core.input(bytes);
    const written = core.exports.zs_stream_decompress(
      dctx,
      output,
      capacity,
      input,
      bytes.byteLength,
    );
    if (written < 0) {
      this.#failed = true;
      throw errorOf(written, "stream decompression failed");
    }
    if (written !== size) {
      this.#failed = true;
      throw written > size
        ? new ZstdError("dstSize_tooSmall", `the chunk holds more than ${size} bytes`)
        : new ZstdError("srcSize_wrong", `the chunk holds ${written} bytes, not ${size}`);
    }
    return core.copyOut(output, size);
  }

  close() {
    if (this.#dctx !== 0) {
      // The context goes first: the dictionary must outlive it.
      this.#core.exports.zs_dctx_free(this.#dctx);
      this.#dctx = 0;
      this.#dictionary?.release();
      this.#dictionary = undefined;
    }
  }

  #open() {
    if (this.#dctx === 0) {
      throw new TypeError("zstd: the stream decompressor is closed");
    }
    if (this.#failed) {
      throw new ZstdError("stage_wrong", "the stream decompressor failed earlier");
    }
    return this.#dctx;
  }
}

/** A Uint8Array view of an ArrayBuffer or ArrayBufferView, without copying. */
function bytesOf(value, name) {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  throw new TypeError(`zstd: ${name} must be an ArrayBuffer or ArrayBufferView`);
}

/** The Dictionary_ID in a zstd-format dictionary's header, or 0 for raw content. */
function dictionaryId(bytes) {
  if (bytes.byteLength < 8) {
    return 0;
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, 8);
  return view.getUint32(0, true) === DictionaryMagic ? view.getUint32(4, true) : 0;
}

function checkLevel(level) {
  if (!Number.isInteger(level) || level < MinLevel || level > MaxLevel) {
    throw new RangeError(`zstd: level must be an integer from ${MinLevel} to ${MaxLevel}`);
  }
}

function checkWindowLog(windowLog, name) {
  if (
    !Number.isInteger(windowLog) ||
    (windowLog !== 0 && (windowLog < MinWindowLog || windowLog > MaxWindowLog))
  ) {
    throw new RangeError(
      `zstd: ${name} must be 0 or an integer from ${MinWindowLog} to ${MaxWindowLog}`,
    );
  }
}

function checkSize(size, name) {
  // `>>> 0` keeps exactly the integers from 0 to 2^32 - 1, and throws for a BigInt.
  if (typeof size !== "number" || size >>> 0 !== size || size > MaxSize) {
    throw new RangeError(`zstd: ${name} must be an integer from 0 to ${MaxSize}`);
  }
  return size;
}
