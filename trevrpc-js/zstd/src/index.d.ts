/** Bytes the package reads: an ArrayBuffer or a view of one, which it never keeps. */
export type Bytes = ArrayBuffer | ArrayBufferView;

/** libzstd's names for its errors (`ZSTD_ErrorCode` without the `ZSTD_error_` prefix). */
export type ZstdErrorCode =
  | "GENERIC"
  | "prefix_unknown"
  | "version_unsupported"
  | "frameParameter_unsupported"
  | "frameParameter_windowTooLarge"
  | "corruption_detected"
  | "checksum_wrong"
  | "literals_headerWrong"
  | "dictionary_corrupted"
  | "dictionary_wrong"
  | "dictionaryCreation_failed"
  | "parameter_unsupported"
  | "parameter_combination_unsupported"
  | "parameter_outOfBound"
  | "tableLog_tooLarge"
  | "maxSymbolValue_tooLarge"
  | "maxSymbolValue_tooSmall"
  | "cannotProduce_uncompressedBlock"
  | "stabilityCondition_notRespected"
  | "stage_wrong"
  | "init_missing"
  | "memory_allocation"
  | "workSpace_tooSmall"
  | "dstSize_tooSmall"
  | "srcSize_wrong"
  | "dstBuffer_null"
  | "noForwardProgress_destFull"
  | "noForwardProgress_inputEmpty";

/**
 * A failure of libzstd, or of this package on libzstd's terms: `"srcSize_wrong"` for input that
 * decompresses to fewer bytes than the size given, `"dstSize_tooSmall"` for more, and
 * `"stage_wrong"` for a stream context used after it failed. Invalid arguments throw a TypeError
 * or RangeError instead.
 */
export declare class ZstdError extends Error {
  constructor(code: ZstdErrorCode, message: string);
  readonly name: "ZstdError";
  readonly code: ZstdErrorCode;
}

export interface FrameOptions {
  /**
   * Frames without the 4-byte magic number (libzstd's `ZSTD_f_zstd1_magicless`), for a protocol
   * that already knows its payloads are zstd. Both sides must agree. Defaults to false.
   */
  magicless?: boolean;
}

export interface LevelOptions {
  /**
   * The compression level, from -131072 to 22; defaults to 3, and 0 also means 3. The module keeps
   * only the fast and dfast strategies, those of levels 1 to 4 and of the negative levels: higher
   * levels compress with dfast, with their level's larger tables and window, so they cost more
   * memory and time for little gain.
   */
  level?: number;
}

export interface DictionaryOptions extends LevelOptions {}

export interface CompressorOptions extends FrameOptions, LevelOptions {
  /** Ends each frame with a checksum of its content. Defaults to false. */
  checksum?: boolean;
  /** Writes the content size in each frame header. Defaults to true. */
  contentSize?: boolean;
  /** Writes the dictionary's ID in the header of each frame that uses one. Defaults to true. */
  dictionaryId?: boolean;
}

export interface DecompressorOptions extends FrameOptions {}

export interface StreamCompressorOptions extends FrameOptions, LevelOptions {
  /**
   * The window of 2^windowLog bytes that later messages find matches in, from 10 to 30; 0, the
   * default, takes the level's. A decompressor needs about as much memory.
   */
  windowLog?: number;
  /** Ends each frame with a checksum of its content. Defaults to false. */
  checksum?: boolean;
  /** Writes the dictionary's ID in the header of each frame. Defaults to true. */
  dictionaryId?: boolean;
  /** The dictionary every frame starts from. Its own level takes precedence over `level`. */
  dictionary?: Dictionary;
}

export interface StreamDecompressorOptions extends FrameOptions {
  /**
   * The largest window, 2^windowLogMax bytes, that frames may ask for, from 10 to 30; 0, the
   * default, takes libzstd's 2^27. Larger frames fail with "frameParameter_windowTooLarge".
   */
  windowLogMax?: number;
}

export interface StreamCostOptions extends LevelOptions {
  /** As in StreamCompressorOptions. */
  windowLog?: number;
}

/** A digested dictionary of one Zstd instance, for compression and decompression alike. */
export interface Dictionary {
  /** The Dictionary_ID in a zstd-format dictionary's header, or 0 for raw content. */
  readonly id: number;
  /**
   * Frees the dictionary; using it again throws a TypeError. Stream contexts that use it keep it
   * until they close.
   */
  close(): void;
}

/** A context that compresses each input into a frame of its own. */
export interface Compressor {
  /**
   * Compresses data into one frame, with `dictionary` unless it is undefined. A dictionary's own
   * level takes precedence over the compressor's.
   */
  compress(data: Bytes, dictionary?: Dictionary): Uint8Array<ArrayBuffer>;
  close(): void;
}

/** A context that decompresses whole frames. */
export interface Decompressor {
  /**
   * Decompresses the frames in `frame` into exactly `size` bytes, with `dictionary` unless it is
   * undefined; the caller knows the size, as from its own framing. Throws a ZstdError for invalid
   * input, or for a frame that holds more or fewer bytes.
   */
  decompress(frame: Bytes, size: number, dictionary?: Dictionary): Uint8Array<ArrayBuffer>;
  close(): void;
}

/**
 * A context that compresses a stream of messages and flushes each one as a chunk. A frame spans
 * chunks, so later messages find matches in earlier ones, and the peer decompresses every chunk as
 * it arrives. Chunks must reach the peer in order.
 */
export interface StreamCompressor {
  /**
   * Compresses data into one chunk, which also ends the frame when `end` is true; the next chunk
   * then starts a new frame, from the dictionary again. An empty input that does not end the frame
   * is an empty chunk. Throws a ZstdError if compression fails, which leaves the context unusable.
   */
  compress(data: Bytes, end?: boolean): Uint8Array<ArrayBuffer>;
  /** Frees the context. */
  close(): void;
}

/** A context that decompresses the chunks of a stream compressor, in order. */
export interface StreamDecompressor {
  /**
   * Makes the frame that starts with the next chunk, and the frames after it, decompress with
   * `dictionary`, or with none when it is undefined. Throws a ZstdError with code "stage_wrong"
   * inside a frame.
   */
  setDictionary(dictionary: Dictionary | undefined): void;
  /**
   * Decompresses one chunk into exactly `size` bytes, or throws a ZstdError, which leaves the
   * context unusable.
   */
  decompress(chunk: Bytes, size: number): Uint8Array<ArrayBuffer>;
  /** Frees the context. */
  close(): void;
}

/**
 * One instance of the libzstd module. Everything it creates lives in the instance's memory, which
 * is freed with it; `close()` frees one object earlier. Objects of one instance only work with its
 * own dictionaries.
 */
export interface Zstd {
  /** The largest frame a compressor writes for `size` bytes. */
  compressBound(size: number): number;
  /**
   * Digests a dictionary for compression at `level` and for decompression: a zstd-format one, as
   * `zstd --train` writes, or raw content. The bytes are copied. Throws a ZstdError with code
   * "dictionary_corrupted" for an invalid zstd-format dictionary.
   */
  dictionary(data: Bytes, options?: DictionaryOptions): Dictionary;
  compressor(options?: CompressorOptions): Compressor;
  decompressor(options?: DecompressorOptions): Decompressor;
  streamCompressor(options?: StreamCompressorOptions): StreamCompressor;
  streamDecompressor(options?: StreamDecompressorOptions): StreamDecompressor;
  /** libzstd's estimate, in bytes, of the memory of one stream compressor. */
  streamCompressorCost(options?: StreamCostOptions): number;
  /** libzstd's estimate, in bytes, of the memory of one stream decompressor. */
  streamDecompressorCost(options?: StreamDecompressorOptions): number;
}

/**
 * Instantiates the libzstd module, which compiles once per page or process; each instance has
 * memory of its own. Rejects where WebAssembly is unavailable or blocked, as by a Content Security
 * Policy without 'wasm-unsafe-eval'.
 */
export function createZstd(): Promise<Zstd>;
