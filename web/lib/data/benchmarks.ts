import { wikiPage } from "./links";

/**
 * Measurements the site shows, copied from the Benchmarks page of the wiki (wiki/Benchmarks.md).
 * Update them together with that page when the benchmarks are run again: benchmarks.test.ts fails
 * when a figure is no longer in the section of the wiki it links to. The animations run at these
 * rates relative to each other, scaled down so that each message can be seen.
 */

export type Lane = {
  name: string;
  /** What was measured, in the comparison's unit. */
  value: number;
  /** Whether the lane is TrevRPC's, which the drawings highlight. */
  trevrpc?: boolean;
};

export type Comparison = {
  id: string;
  /** A short name for the comparison's tab. */
  tab: string;
  title: string;
  /** The value's unit, as it follows a number. */
  unit: string;
  /** How a value is written, such as 2,147k. */
  format: (value: number) => string;
  lanes: Lane[];
  /** What was measured, in a sentence. */
  setup: string;
  source: string;
};

const thousands = (value: number) => `${value.toLocaleString("en-US")}k`;
const whole = (value: number) => value.toLocaleString("en-US");

/** Throughput of each framework, slowest first; the speed section races them. */
export const comparisons: Comparison[] = [
  {
    id: "lossy",
    tab: "Lossy link",
    title: "Unary calls over a poor connection",
    unit: "calls/s",
    format: whole,
    lanes: [
      { name: "Connect", value: 364 },
      { name: "gRPC", value: 456 },
      { name: "TrevRPC", value: 782, trevrpc: true },
    ],
    setup:
      "64 calls in flight over a 20 ms round trip that loses about 3% of packets in bursts, as a phone at the edge of coverage does. Go servers and clients: grpc-go, connect-go and TrevRPC's Go runtime.",
    source: wikiPage("Benchmarks", "out-of-the-box-calls-over-a-poor-connection"),
  },
  {
    id: "streaming",
    tab: "Streaming",
    title: "Streamed messages on a fast network",
    unit: "messages/s",
    format: thousands,
    lanes: [
      { name: "Connect", value: 379 },
      { name: "gRPC", value: 1117 },
      { name: "TrevRPC", value: 2147, trevrpc: true },
    ],
    setup:
      "64 streams of 64-byte messages over loopback, such as a feed of events. Go servers and clients; TrevRPC's Rust runtime streams 5,678k a second.",
    source: wikiPage("Benchmarks", "comparison-with-grpc-and-connect"),
  },
  {
    id: "browser",
    tab: "Browser",
    title: "Streamed messages in the browser",
    unit: "messages/s",
    format: thousands,
    lanes: [
      { name: "connect-web", value: 79 },
      { name: "gRPC-Web", value: 80 },
      { name: "TrevRPC", value: 255, trevrpc: true },
    ],
    setup:
      "64 streams of 64-byte messages in Chromium over loopback. TrevRPC over WebTransport; it streams 210k a second over its WebSocket fallback.",
    source: wikiPage("Benchmarks", "in-the-browser-trevrpc-against-json-connect-web-and-grpc-web"),
  },
];

/** Where TrevRPC is not ahead, which the speed section owns up to. */
export const caveats = [
  "grpc-go leads round trips on an open stream with 64 workers, and TrevRPC's Go runtime over QUIC trails it on concurrent unary calls and on 4 KiB messages.",
  "On a typical Wi-Fi, LTE or 5G link every framework carries about the same rate; QUIC's lead there is in the tail latency.",
];

/**
 * Compressing log records. `wireBytes` is what each takes on the wire for one 256-byte log record,
 * which the compression section draws them by; `upload` is the records a second each uploads over a
 * 100 Mbit/s link with a 20 ms round trip, on 64 streams, where the link is the bottleneck.
 */
export const compression = {
  wireBytes: [
    { name: "gRPC, uncompressed", value: 555 },
    { name: "Connect, zstd", value: 498 },
    { name: "gRPC, zstd", value: 438 },
    { name: "TrevRPC, stream", value: 219, trevrpc: true },
    { name: "TrevRPC, dictionary", value: 185, trevrpc: true },
  ] satisfies Lane[],
  upload: [
    { name: "Connect, gzip", value: 13.9 },
    { name: "gRPC, gzip", value: 17.4 },
    { name: "TrevRPC, dictionary", value: 25.0, trevrpc: true },
  ] satisfies Lane[],
  uploadUnit: "k records/s",
  source: wikiPage("Benchmarks", "with-compression-shipping-logs-over-a-constrained-link"),
};

/**
 * Real-time state over a lossy link: 64 Go streams each sending 25 messages a second over a 20 ms
 * round trip with about 3% loss in bursts, as the 99th-percentile round trip in milliseconds.
 */
export const datagrams = {
  lanes: [
    { name: "A stream over TCP", value: 447 },
    { name: "A stream over QUIC", value: 48, trevrpc: true },
    { name: "Datagrams over QUIC", value: 21, trevrpc: true },
  ] satisfies Lane[],
  unit: "ms",
  source: wikiPage("Benchmarks", "with-datagrams-real-time-state-over-a-lossy-link"),
};

/** Live frames over a link losing about 3% of its packets in bursts, 16 KiB frames at 60 a second. */
export const liveFrames = {
  droppableAge: "30-49 ms",
  streamAge: "133 ms to almost 4 s",
  source: wikiPage("Streaming-Media"),
};

/** Unary calls over a lossy link, for the lost packets section. */
export const lossyUnary = comparisons[0]!;
