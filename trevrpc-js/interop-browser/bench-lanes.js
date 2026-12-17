// The browser lanes of the load benchmark (bench/README.md), and the scenarios each runs. The
// TrevRPC lanes run the Echo scenarios, the burst one, the validation ones and the live ones;
// connect-web, gRPC-Web and plain JSON reach their server through fetch, which cannot stream a
// request, so they run the unary and server-streaming ones.
const EchoScenarios = Object.freeze(["unary", "server-stream", "client-stream", "bidi"]);
/**
 * The video scenarios, live-droppable with video-shaped frames: the frames count once they can be
 * decoded (bench/README.md, "Video frames").
 */
export const VideoScenarios = Object.freeze([
  "live-video",
  "live-video-layers",
  "live-video-urgent",
]);
/** How many times as large as a delta frame (--size) a keyframe of the video scenarios is. */
export const KeyframeScale = 4;
/** The largest frame a LiveBench server sends, in bytes: 4 MiB. */
export const LiveMaxSize = 4 * 1024 * 1024;
/** The live scenarios, which call LiveBench: one call for the whole run (bench/README.md). */
export const LiveScenarios = Object.freeze(["live", "live-droppable", ...VideoScenarios]);
/**
 * The burst scenarios, which keep one Echo.Bidi stream open and leave it idle for --pause between
 * bursts (bench/README.md).
 */
export const BurstScenarios = Object.freeze(["burst-stream"]);
/**
 * The validation scenarios, which are unary and client-stream calls of ValidationBench
 * (bench/README.md).
 */
export const ValidationScenarios = Object.freeze(["validation-unary", "validation-client-stream"]);
/** The rule sets of --validation, which pick the ValidationBench methods (bench/README.md). */
export const ValidationRuleSets = Object.freeze(["none", "standard", "cel"]);
/** The values of --client-validation. */
export const ClientValidations = Object.freeze(["off", "on"]);
/** What the TrevRPC lanes run, without compression. */
const TrevRpcScenarios = Object.freeze([
  ...EchoScenarios,
  ...BurstScenarios,
  ...ValidationScenarios,
  ...LiveScenarios,
]);
const FetchScenarios = Object.freeze(["unary", "server-stream"]);
const CompressedScenarios = Object.freeze(["unary", "client-stream", "bidi"]);

/**
 * Each lane: its scenarios, and either the TrevRPC transport it connects over or the fetch
 * protocol (Connect, gRPC-Web, or JSON with no RPC protocol) and HTTP version it calls with.
 */
export const BenchLanes = Object.freeze({
  webtransport: { scenarios: TrevRpcScenarios, transport: "webtransport" },
  websocket: { scenarios: TrevRpcScenarios, transport: "websocket" },
  "connect-web": { scenarios: FetchScenarios, protocol: "connect", http: "h2" },
  "connect-web-h3": { scenarios: FetchScenarios, protocol: "connect", http: "h3" },
  "grpc-web": { scenarios: FetchScenarios, protocol: "grpc-web", http: "h2" },
  json: { scenarios: FetchScenarios, protocol: "json", http: "h2" },
  "json-h3": { scenarios: FetchScenarios, protocol: "json", http: "h3" },
});

/** The payloads: the same letters in every message, or new log records (bench/payload.py). */
export const Payloads = Object.freeze(["repeat", "records"]);

/**
 * The compression modes of bench/README.md, which only the TrevRPC lanes have: whether a mode
 * uses the trained dictionary, and whether it calls CompressedEcho to stream-compress. Modes other
 * than none run the scenarios in which every message differs.
 */
export const Compressions = Object.freeze({
  none: { scenarios: TrevRpcScenarios },
  dictionary: { scenarios: CompressedScenarios, dictionary: true },
  stream: { scenarios: CompressedScenarios, stream: true },
  "stream-dictionary": { scenarios: CompressedScenarios, dictionary: true, stream: true },
});
