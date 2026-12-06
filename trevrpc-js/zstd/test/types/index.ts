// Compiles against the published declarations; tsc checks it, nothing runs it.
import {
  ZstdError,
  createZstd,
  type Compressor,
  type Decompressor,
  type Dictionary,
  type StreamCompressor,
  type StreamDecompressor,
  type Zstd,
  type ZstdErrorCode,
} from "@trevrpc/zstd";

export async function roundTrip(trained: Uint8Array): Promise<void> {
  const zstd: Zstd = await createZstd();
  const dictionary: Dictionary = zstd.dictionary(trained, { level: 1 });
  const id: number = dictionary.id;
  void id;

  const compressor: Compressor = zstd.compressor({
    level: 1,
    magicless: true,
    checksum: false,
    contentSize: true,
    dictionaryId: true,
  });
  const message = new TextEncoder().encode("hello");
  const frame: Uint8Array<ArrayBuffer> = compressor.compress(message, dictionary);
  const decompressor: Decompressor = zstd.decompressor({ magicless: true });
  const copy: Uint8Array<ArrayBuffer> = decompressor.decompress(frame.buffer, 5, dictionary);
  void copy;

  const encoder: StreamCompressor = zstd.streamCompressor({ level: 1, windowLog: 16, dictionary });
  const decoder: StreamDecompressor = zstd.streamDecompressor({ windowLogMax: 16 });
  decoder.setDictionary(dictionary);
  decoder.decompress(encoder.compress(new DataView(message.buffer), true), 5);
  decoder.setDictionary(undefined);

  const costs: number =
    zstd.streamCompressorCost({ level: 1, windowLog: 16 }) +
    zstd.streamDecompressorCost({ windowLogMax: 16 }) +
    zstd.compressBound(5);
  void costs;

  for (const closeable of [dictionary, compressor, decompressor, encoder, decoder]) {
    closeable.close();
  }
}

export function codeOf(error: unknown): ZstdErrorCode | undefined {
  return error instanceof ZstdError ? error.code : undefined;
}

// @ts-expect-error: the size of a decompression is required.
void ((decompressor: Decompressor) => decompressor.decompress(new Uint8Array(1)));

// @ts-expect-error: strings are not bytes.
void ((compressor: Compressor) => compressor.compress("text"));
