// What the objects of one @trevrpc/zstd instance share. The package's exports leave this module
// out; its tests drive it with stub exports.
import { ZstdError } from "./errors.js";

/** The smallest scratch buffer an instance allocates. */
const MinScratchSize = 4096;

/** The key of a Dictionary's state, which only this package holds. */
export const State = Symbol("zstd dictionary");

/**
 * What the objects of one instance share: its exports and scratch buffers. A call copies its input
 * into one buffer and its output out of the other. Both buffers exist from the start, so a call that
 * fits them only compares sizes, and one view of linear memory serves every call until the memory
 * grows, which detaches it.
 */
export class Core {
  exports;
  #heap = new Uint8Array(0);
  #inputPointer = 0;
  #inputSize = 0;
  #outputPointer = 0;
  #outputSize = 0;

  constructor(exports) {
    this.exports = exports;
    this.#inputPointer = this.#allocate(MinScratchSize);
    this.#inputSize = MinScratchSize;
    this.#outputPointer = this.#allocate(MinScratchSize);
    this.#outputSize = MinScratchSize;
  }

  /** Creates a compression context, or throws. */
  cctx(level, windowLog, magicless, checksum, contentSize, dictionaryId) {
    const cctx = this.exports.zs_cctx_new(
      level,
      windowLog,
      magicless ? 1 : 0,
      checksum ? 1 : 0,
      contentSize ? 1 : 0,
      dictionaryId ? 1 : 0,
    );
    if (cctx === 0) {
      throw new ZstdError("memory_allocation", "cannot create a compression context");
    }
    return cctx;
  }

  /** Creates a decompression context, or throws. */
  dctx(magicless, windowLogMax) {
    const dctx = this.exports.zs_dctx_new(magicless ? 1 : 0, windowLogMax);
    if (dctx === 0) {
      throw new ZstdError("memory_allocation", "cannot create a decompression context");
    }
    return dctx;
  }

  /** The state of an open dictionary of this instance, or throws a TypeError. */
  dictionary(value) {
    const state = value?.[State];
    if (state === undefined || state.core !== this || state.closed) {
      throw new TypeError(
        state === undefined
          ? "zstd: not a dictionary"
          : state.core !== this
            ? "zstd: the dictionary belongs to another instance"
            : "zstd: the dictionary is closed",
      );
    }
    return state;
  }

  /** Copies bytes into the input buffer and returns its pointer. */
  input(bytes) {
    const size = bytes.byteLength;
    if (this.#inputSize < size) {
      const grown = Math.max(size, this.#inputSize * 2);
      this.#inputPointer = this.#replace(this.#inputPointer, this.#inputSize, grown);
      this.#inputSize = grown;
    }
    this.#view().set(bytes, this.#inputPointer);
    return this.#inputPointer;
  }

  /** Returns the pointer of the output buffer after growing it to at least size bytes. */
  output(size) {
    if (this.#outputSize < size) {
      const grown = Math.max(size, this.#outputSize * 2);
      this.#outputPointer = this.#replace(this.#outputPointer, this.#outputSize, grown);
      this.#outputSize = grown;
    }
    return this.#outputPointer;
  }

  /** Copies size bytes at pointer out of linear memory. */
  copyOut(pointer, size) {
    return this.#view().slice(pointer, pointer + size);
  }

  /** A view of all of linear memory; growing the memory detaches it, which empties it. */
  #view() {
    if (this.#heap.byteLength === 0) {
      this.#heap = new Uint8Array(this.exports.memory.buffer);
    }
    return this.#heap;
  }

  /**
   * Allocates a buffer of size bytes, then frees the buffer at pointer, of oldSize bytes, and
   * returns the new one. A failed allocation throws and leaves the old buffer as it was.
   */
  #replace(pointer, oldSize, size) {
    const replacement = this.#allocate(size);
    this.exports.zs_free(pointer, oldSize);
    return replacement;
  }

  /** Allocates size bytes of linear memory, or throws. */
  #allocate(size) {
    const pointer = this.exports.zs_alloc(size) >>> 0;
    if (pointer === 0) {
      throw new ZstdError("memory_allocation", `cannot allocate ${size} bytes`);
    }
    return pointer;
  }
}
