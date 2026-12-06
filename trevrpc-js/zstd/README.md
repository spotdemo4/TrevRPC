# @trevrpc/zstd

The reference [Zstandard](https://facebook.github.io/zstd/) library, libzstd, compiled to a small WebAssembly module for compressing many small messages in browsers and server runtimes. It covers what message protocols need from zstd and the browser's `CompressionStream` does not offer:

- **Dictionaries**, digested once and reused by every message: trained ones (`zstd --train`), whose Dictionary_ID frames carry, and raw content.
- **One-shot frames**, compressed and decompressed with a context and buffers that are reused across calls, into an output of the size the caller knows.
- **Streams flushed per message**: a frame spans many messages, so later ones compress against earlier ones, and each message is a chunk the peer decompresses as soon as it arrives.
- **Frame options** for protocols with framing of their own: magicless frames, checksums, and leaving out the content size or the dictionary ID.
- **Memory estimates** of stream contexts, for budgets that bound how many a peer may open.

The module has no imports and no Emscripten runtime, and it is embedded in the JavaScript, so it loads in any bundler and runtime without serving a `.wasm` file. It is 274 KB, 87 KB gzipped; as embedded, in base64, 128 KB gzipped. Only the part of an application that imports the package loads it. [TrevRPC](https://trev.zip/llc/TrevRPC)'s browser client compresses its messages with it, and TrevRPC's interop suite runs those against its Go, Rust and Erlang servers.

```sh
npm install @trevrpc/zstd
```

> **Versioning:** the package has a version of its own, and is released only when it changes.

## Use

```js
import { createZstd } from "@trevrpc/zstd";

const zstd = await createZstd();
const compressor = zstd.compressor({ level: 1 });
const decompressor = zstd.decompressor();

const message = new TextEncoder().encode(JSON.stringify({ user: "ada", x: 3, y: 5 }));
const frame = compressor.compress(message);
const copy = decompressor.decompress(frame, message.byteLength);
```

Frames are standard zstd frames that any zstd implementation reads, and the package reads theirs.

- **Instances.** `createZstd()` instantiates the module, which compiles once per page or process. Each instance has memory of its own, which holds its contexts and dictionaries and is freed with the instance; `close()` frees one of them earlier. Calls are synchronous: an instance compresses one message at a time, and Web Workers each create their own.
- **Known sizes.** `decompress(frame, size)` and a stream's `decompress(chunk, size)` produce exactly `size` bytes, and throw if the input holds more or fewer. The size comes from the caller's own framing, as message protocols carry it anyway. Decompressing input of unknown size is not supported yet.
- **Levels.** To keep the module small it carries only libzstd's fast and dfast strategies, those of levels 1 to 4 and of the negative levels. Every level from -131072 to 22 works, but levels 5 and up compress with dfast and their own level's larger tables and window, so they cost more memory and time for little gain. The default is libzstd's, 3.
- **Inputs and outputs.** Inputs are any `ArrayBuffer` or view, which the package copies into the module and never keeps. Outputs are new `Uint8Array`s.
- **Errors.** libzstd's failures throw a `ZstdError` whose `code` is libzstd's name for the error, such as `"corruption_detected"` or `"dictionary_wrong"`. Invalid arguments throw a `TypeError` or `RangeError`.

### Dictionaries

```js
const dictionary = zstd.dictionary(trained, { level: 1 }); // an ArrayBuffer or view
dictionary.id; // the Dictionary_ID in its header, or 0 for raw content

const frame = compressor.compress(message, dictionary);
decompressor.decompress(frame, message.byteLength, dictionary);
```

A dictionary is digested for compression at its `level`, which takes precedence over the compressor's, and for decompression. Frames name a trained dictionary by its ID unless `dictionaryId: false`, and decompressing one with another dictionary, or with none, fails with `"dictionary_wrong"`. A dictionary works only with the contexts of the instance that digested it.

### Streams

```js
const encoder = zstd.streamCompressor({ level: 1, windowLog: 16, dictionary });
const decoder = zstd.streamDecompressor({ windowLogMax: 16 });
decoder.setDictionary(dictionary);

// Sender: one chunk per message; `true` ends the frame.
const chunk = encoder.compress(message, false);
// Receiver: chunks in order, each with its message's size.
const received = decoder.decompress(chunk, message.byteLength);
```

A stream compressor flushes every message as a chunk. The chunks of a frame form a standard zstd frame, without the content size. Each message finds matches in the window of earlier messages, `2^windowLog` bytes (the level's own by default), and the decompressor needs about as much memory; it rejects frames whose window exceeds `2^windowLogMax` bytes with `"frameParameter_windowTooLarge"`. Ending a frame starts the next one afresh, from the dictionary again. An empty message that does not end the frame is an empty chunk.

`setDictionary()` sets the dictionary of the frame that starts with the next chunk and of the frames after it, and throws `"stage_wrong"` inside a frame. A stream context that fails cannot be used again. Closing a dictionary while stream contexts use it frees it once they have closed.

`zstd.streamCompressorCost({ level, windowLog })` and `zstd.streamDecompressorCost({ windowLogMax })` are libzstd's estimates of their memory.

### Frame options

```js
zstd.compressor({
  level: 3, // -131072 to 22
  magicless: false, // leave out the 4-byte magic number; the decompressor must agree
  checksum: false, // end each frame with a checksum of its content
  contentSize: true, // write the content size in the header (not for streams)
  dictionaryId: true, // write the dictionary's ID in the header
});
zstd.decompressor({ magicless: false });
```

Stream compressors take the same options except `contentSize`, and stream decompressors `magicless` and `windowLogMax`.

### Content Security Policy

Pages whose Content Security Policy sets `script-src` must allow `'wasm-unsafe-eval'` for the module to compile; without it, `createZstd()` rejects.

## Development

```sh
npm test            # embeds the module, then runs the tests
npm run lint
npm run typecheck
```

`wasm/` is the Rust crate that compiles libzstd, from the [`zstd-sys`](https://crates.io/crates/zstd-sys) crate, to the module, without libzstd's error strings and its slower strategies (see [`bench/compression/README.md`](https://trev.zip/llc/TrevRPC/src/branch/main/bench/compression/README.md)). `wasm/embed.js` writes it to `src/libzstd.js` from the `libzstd.wasm` that `TREVRPC_ZSTD_WASM` names, which the development shell sets to `nix build .#trevrpc-js-zstd.wasm`. The tests check frames against Node's own zstd in both directions, with the trained dictionary of the shared golden vectors in `../../testdata`.

`nix build .#trevrpc-js-zstd` runs the tests, and the `trevrpc-js-zstd-lint` check runs oxfmt, oxlint and tsc. `@trevrpc/trevrpc-js` depends on this package through the npm workspace in `trevrpc-js/package.json`; flake-release publishes this package to npm before it.

## License

MIT, for this package. The module embeds libzstd and the `zstd-sys` shims, under their BSD licenses: see [`THIRD-PARTY-LICENSES`](THIRD-PARTY-LICENSES).
