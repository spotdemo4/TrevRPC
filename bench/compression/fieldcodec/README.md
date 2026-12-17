# Field compression benchmark

The record of the spike behind [field compression](../../../wiki/Compression.md#field-compression)
(#1144), and the harness that still measures it. It compares TrevRPC's zstd compression with a
codec that encodes each protobuf field against the stream's earlier messages, on streams whose
values are correlated over time, as in real subscriptions.

## Variants

| Variant               | What it is                                                                                                           |
| --------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `raw`                 | the serialized message                                                                                               |
| `zstd-message`        | `COMPRESSION_MESSAGE`: each message of 256 bytes or more on its own, without a dictionary                            |
| `zstd-stream`         | `COMPRESSION_STREAM` as trevrpc-rust configures it: one context per direction, magicless, 64 KiB, flush per message  |
| `field`               | the spike's codec (`src/codec.rs`), which knows each message's schema                                                |
| `field+zstd-stream`   | the spike's codec, then zstd stream compression                                                                      |
| `field+zstd-gated`    | the spike's codec, then zstd only while it has been saving bytes                                                     |
| `inferred`            | trevrpc-rust's field compression (`trevrpc-rust/src/compression/fields.rs`, included by path), which needs no schema |
| `inferred+zstd-gated` | trevrpc-rust's field compression, then zstd only while it has been saving bytes, as the runtimes send it             |

The spike's codec is kept for comparison; it is not the format. trevrpc-rust's module is the
format's reference, so `inferred` measures what Go and Rust peers send.

## Corpus

`src/corpus.rs` generates seven families, each 20 streams of 2,000 messages, from a fixed seed:
`track` (one vehicle's positions), `fleet` (100 vehicles interleaved), `quote` (market quotes),
`metric` (OpenTelemetry-style samples with label maps), `log` (structured logs with random trace
IDs), `chat` (one room's messages) and `order` (orders with line items and addresses).
Low-cardinality values come from pools shared by a family's streams; IDs, clocks, prices and
positions are per stream and move over time. Every message of every variant is checked to decode
to its exact bytes before anything is timed.

## Running

```sh
cargo run --release -- [--streams 20] [--messages 2000] [--reps 7] [--level 1] \
  [--families a,b] [--variants a,b] [--json FILE]
```

It prints one table per family: bytes per message, the ratio to raw, bytes per message over each
stream's first 16 messages, encode and decode nanoseconds per message (median of the
repetitions), and the memory each side holds. Time it on the bench host, one core:

```sh
p=$(nix build --no-link --print-out-paths --impure --expr \
  'let pkgs = import (builtins.getFlake "github:nixos/nixpkgs/5845f98838c97f955775009bea141c8e442b692c") { }; in pkgs.callPackage ./bench/compression/fieldcodec { }')
nix copy -s --to ssh-ng://bench "$p"
ssh bench "bench-run -c 1 -- $p/bin/fieldcodec --reps 7"
```

The `profile` feature (`{ features = [ "profile" ]; }`) keeps the spike codec's decoder helpers out
of line, so `perf` can tell them apart.

## Results

The runs behind the design were on the bench host with `bench-run -c 1`, and their numbers are in
#1144. They compared the spike codec with zstd at levels 1 and -1; the receiver choosing each
slot's encoding from earlier values against the sender announcing it, which halved decoding on
numeric streams and became the format; and a decode profile's fixes, after the harness stopped
charging allocation to whichever variant compressed best by reusing one output buffer.

The finished format against zstd stream compression, per message, with the variant
the runtimes send (`inferred+zstd-gated`) and field compression alone (`inferred`):

| Family | zstd-stream B | sent B | alone B | zstd-stream encode / decode ns | sent encode / decode ns | alone encode / decode ns |
| ------ | ------------: | -----: | ------: | -----------------------------: | ----------------------: | -----------------------: |
| track  |          45.5 |   23.4 |    23.3 |                      977 / 101 |               352 / 106 |                333 / 101 |
| fleet  |          49.0 |   28.0 |    27.8 |                     1072 / 103 |               335 / 100 |                 318 / 97 |
| quote  |          39.9 |   17.4 |    17.3 |                     1113 / 128 |               425 / 130 |                410 / 127 |
| metric |          31.2 |   15.2 |    15.1 |                     1122 / 128 |               772 / 148 |                734 / 140 |
| log    |          81.8 |   68.3 |    94.6 |                     1527 / 207 |              2045 / 278 |                751 / 148 |
| chat   |         103.4 |   94.0 |   105.5 |                     3413 / 295 |              3509 / 357 |                408 / 101 |
| order  |         104.9 |   87.6 |    94.7 |                    3408 / 1187 |             3793 / 1144 |               1143 / 292 |

Findings that shaped the format:

- On numeric streams (`track`, `fleet`, `quote`) field compression is 1.9 to 3 times smaller than
  raw where zstd stream compression manages 1.06 to 1.29, at about a third of its encode CPU and
  the same decode CPU. zstd behind it only adds its few bytes per message there.
- On text-heavy streams (`metric`, `log`, `chat`) field compression followed by zstd is smallest;
  storing whole nested messages (a series' label set) made `metric` 16 bytes, against 31 with zstd
  stream compression, and faster to decode than the schema-driven spike.
- Inferring each field's kind from its bytes costs almost nothing in size against knowing the
  schema, so the format needs no schema and no generated code.
- zstd's time per small message goes mostly to rebuilding its entropy tables for every flushed
  block (`FSE_buildCTable_wksp`, `HUF_buildCTable_wksp`), which is why it costs about a
  microsecond even for 50-byte messages.
- At level -1, zstd stream compression is about as small as level 1 on these messages and much
  cheaper on the text families; see #1144.
