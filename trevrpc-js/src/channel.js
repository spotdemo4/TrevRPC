import { QMuxSession } from "@trevrpc/qmux";

import { settledOrAborted, sleep } from "./async.js";
import { certificateHashesUrl, fetchServerCertificateHashes } from "./certificate-hashes.js";
import { CompressionPending } from "./compression.js";
import { ConnectionMetadataSource } from "./connection-metadata.js";
import { readConnectionStats } from "./connection-stats.js";
import { interceptorList } from "./interceptor.js";
import { clientConnectionWindow, DefaultMaxFrameSize, MaxFrameHeaderSize } from "./limits.js";
import { closeQuietly, dialRace } from "./race.js";
import {
  Code,
  TrevRpcError,
  cancelled,
  failedPrecondition,
  statusFromTransportError,
  unavailable,
} from "./status.js";
import { StreamBudget } from "./stream-compression.js";

/**
 * The WebTransport protocol that names wire version 1, offered through the `protocols` constructor
 * option. It is the protocol version, so callers cannot change it.
 */
const WebTransportProtocol = "trevrpc-1";

/** WebTransport constructor options passed through unchanged. */
const WebTransportOptionKeys = [
  "allowPooling",
  "congestionControl",
  "requireUnreliable",
  "serverCertificateHashes",
];

const Backoff = Object.freeze({ initialDelayMs: 100, maxDelayMs: 30_000, jitter: 0.2 });

const DefaultTransports = Object.freeze(["webtransport", "websocket"]);
const DefaultFallbackDelayMs = 300;
const DefaultReprobeIntervalMs = 5 * 60_000;

/**
 * A session that reconnects in the background after it is lost: WebTransport, or QMux over
 * WebSocket when WebTransport is unavailable or blocked. Calls open their streams on the current
 * session and fail fast with Unavailable while it reconnects; a call that was in flight when the
 * session was lost is never replayed. Calls started while the channel first connects wait for
 * that attempt, and fail with its error if it fails.
 *
 * Compression settings may be given as a promise, which settles while the first session is
 * established: the channel becomes ready only once both did, so every call is set up with the
 * settings. If the promise rejects, the channel goes on without compression and reports the error
 * as `compressionError` on its next transition to "ready" or "closed".
 */
export class Channel {
  #dial;
  #compression;
  /** Settles once the compression settings of a promise are known; undefined after that. */
  #compressionPending;
  /** `{ error }` once the compression promise rejected, until a state transition reports it. */
  #compressionFailure;
  #streamCompressionBudget;
  #connectionMetadata;
  #interceptors;
  #onStateChange;
  #session;
  #transport;
  #state = "connecting";
  /**
   * Settles once the first attempt to connect did: with undefined if it established a session,
   * and with its error otherwise.
   */
  #connecting;
  #waiters = [];
  #stopped = new AbortController();

  /** Opens a channel and waits for its first session; use connect() instead. */
  static async connect(url, options = {}) {
    const { signal } = options;
    if (signal?.aborted) {
      throw abortError(signal);
    }
    const channel = new Channel(url, options, { retry: false });
    const abandon = () => channel.close();
    signal?.addEventListener("abort", abandon, { once: true });
    try {
      const failure = await channel.#connecting;
      if (signal?.aborted) {
        throw abortError(signal, failure);
      }
      if (failure !== undefined) {
        throw failure;
      }
      return channel;
    } finally {
      signal?.removeEventListener("abort", abandon);
    }
  }

  /**
   * Starts connecting; use createChannel() or connect() instead. Unless `retry` is false, a first
   * attempt that fails is retried like a reconnect; otherwise it closes the channel.
   */
  constructor(url, options = {}, { retry = true } = {}) {
    // Checked before dialing, so an invalid option never leaves a session behind.
    this.#dial = sessionDialer(url, options);
    this.#interceptors = interceptorList(options.interceptors, "interceptors");
    this.#streamCompressionBudget = new StreamBudget(
      options.streamCompressionMemory,
      options.fieldCompression,
    );
    this.#connectionMetadata = new ConnectionMetadataSource(options.connectionMetadata);
    this.#onStateChange = options.onStateChange;
    this.#setCompression(options.compression);
    this.#connecting = this.#connect(retry);
  }

  /**
   * "connecting" until the first session is ready, "ready", "reconnecting" while the session is
   * being re-established, or "closed".
   */
  get state() {
    return this.#state;
  }

  /**
   * The transport of the current or last session: "webtransport" or "websocket"; undefined before
   * the first.
   */
  get transport() {
    return this.#transport;
  }

  /**
   * A snapshot of the stats of the current session's connection, read now; undefined while the
   * channel is not ready. See `ConnectionStats` in index.d.ts.
   */
  async connectionStats() {
    const session = this.#session;
    if (this.#state !== "ready" || session === undefined) {
      return undefined;
    }
    return readConnectionStats(session, this.#transport);
  }

  /**
   * The compression settings from the connect options, or undefined; undefined too until a promise
   * of them resolves, and after it rejected.
   */
  get compression() {
    return this.#compression;
  }

  /** Whether the compression settings are a promise that has yet to settle. */
  get [CompressionPending]() {
    return this.#compressionPending !== undefined;
  }

  /** The memory budget of the stream compression contexts of this channel's calls. */
  get streamCompressionBudget() {
    return this.#streamCompressionBudget;
  }

  /** The connection metadata every call of this channel carries. */
  get connectionMetadata() {
    return this.#connectionMetadata;
  }

  /** The interceptors that every client created on this channel runs around its calls. */
  get interceptors() {
    return this.#interceptors;
  }

  /**
   * Replaces the channel's connection metadata, which every call carries; empty or missing
   * metadata removes it. Calls started after this use the new metadata. Throws InvalidArgument if
   * it is invalid, and then keeps the old.
   */
  setConnectionMetadata(metadata) {
    this.#connectionMetadata.set(metadata);
  }

  /**
   * Opens a bidirectional stream on the current session, with WebTransport's
   * `createBidirectionalStream` options, such as `sendOrder`, which QMux over WebSocket takes too.
   */
  createBidirectionalStream(options) {
    return this.#withSession((session) => session.createBidirectionalStream(options));
  }

  /**
   * Opens a bidirectional stream on the current session, together with that session: the
   * WebTransport or QMux over WebSocket session, whose `datagrams` are undefined for QMux. Calls
   * whose setup depends on their session (dictionary negotiation, datagram flows) open their stream
   * here, so that setup belongs to the session that carries them even if the channel reconnects
   * meanwhile.
   */
  createBidirectionalStreamWithSession(options) {
    return this.#withSession((session) =>
      session.createBidirectionalStream(options).then((stream) => ({ stream, session })),
    );
  }

  /**
   * Calls `open` with the current session. While the channel first connects, that waits for the
   * attempt, and a failed attempt fails the call with its error; otherwise a channel without a
   * session fails it with Unavailable.
   */
  #withSession(open) {
    if (this.#state === "ready") {
      return open(this.#session);
    }
    if (this.#state === "connecting") {
      // The state has moved on once the attempt settled, so this does not wait again.
      return this.#connecting.then((failure) =>
        failure === undefined || this.#state === "closed"
          ? this.#withSession(open)
          : Promise.reject(failure),
      );
    }
    return Promise.reject(unavailable(`channel is ${this.#state}`));
  }

  /** Resolves once the channel is ready, immediately if it already is. */
  waitUntilReady() {
    if (this.#state === "ready") {
      return Promise.resolve();
    }
    if (this.#state === "closed") {
      return Promise.reject(unavailable("channel is closed"));
    }
    return new Promise((resolve, reject) => this.#waiters.push({ resolve, reject }));
  }

  /** Stops reconnecting and closes the current session. */
  close(closeInfo) {
    if (this.#state === "closed") {
      return;
    }
    const session = this.#session;
    this.#session = undefined;
    this.#stopped.abort();
    this.#transition("closed", this.#compressionReport());
    for (const waiter of this.#waiters.splice(0)) {
      waiter.reject(unavailable("channel is closed"));
    }
    closeQuietly(session, closeInfo);
  }

  /** Adopts compression settings, or a promise of them, which then settles in the background. */
  #setCompression(compression) {
    if (typeof compression?.then !== "function") {
      this.#compression = compression;
      return;
    }
    this.#compressionPending = Promise.resolve(compression).then(
      (settings) => {
        this.#compression = settings ?? undefined;
        this.#compressionPending = undefined;
      },
      (error) => {
        this.#compressionPending = undefined;
        if (this.#state === "closed") {
          // No transition is left to report it.
          globalThis.reportError?.(error);
        } else {
          this.#compressionFailure = { error };
        }
      },
    );
  }

  /**
   * Dials the next session, then waits for compression settings that are still pending, so that
   * no call starts on the session before they are known. Returns early if the signal aborts; the
   * caller then closes the session.
   */
  async #dialSession(signal) {
    const dialed = await this.#dial(signal);
    if (this.#compressionPending !== undefined) {
      await settledOrAborted(this.#compressionPending, signal);
    }
    return dialed;
  }

  /**
   * Makes the first attempt to connect, and returns its error, or undefined once it established a
   * session. A failure starts reconnecting if `retry` is true and closes the channel otherwise.
   */
  async #connect(retry) {
    const { signal } = this.#stopped;
    let dialed;
    try {
      dialed = await this.#dialSession(signal);
    } catch (error) {
      if (!signal.aborted) {
        if (retry) {
          void this.#reconnect(error);
        } else {
          this.close();
        }
      }
      return error;
    }
    if (signal.aborted) {
      closeQuietly(dialed.session);
      return abortError(signal);
    }
    this.#ready(dialed);
    return undefined;
  }

  /**
   * The `compressionError` field of the next transition to "ready" or "closed", once the
   * compression promise rejected and no transition reported it yet; reported to
   * `globalThis.reportError` instead when nothing receives state transitions.
   */
  #compressionReport() {
    const failure = this.#compressionFailure;
    if (failure === undefined) {
      return {};
    }
    this.#compressionFailure = undefined;
    if (this.#onStateChange === undefined) {
      globalThis.reportError?.(failure.error);
    }
    return { compressionError: failure.error };
  }

  /** Adopts a new session and wakes up whoever waits for the channel to be ready. */
  #ready(dialed, extra) {
    this.#adopt(dialed);
    this.#transition("ready", {
      ...extra,
      transport: dialed.transport,
      ...this.#compressionReport(),
    });
    for (const waiter of this.#waiters.splice(0)) {
      waiter.resolve();
    }
  }

  #adopt({ session, transport }) {
    this.#session = session;
    this.#transport = transport;
    const lost = (reason) => this.#lost(session, reason);
    session.closed.then(lost, lost);
  }

  #lost(session, reason) {
    if (session !== this.#session) {
      return;
    }
    this.#session = undefined;
    closeQuietly(session);
    void this.#reconnect(reason);
  }

  async #reconnect(error) {
    const { signal } = this.#stopped;
    for (let attempt = 1; !signal.aborted; attempt += 1) {
      const delayMs = backoffDelay(attempt);
      this.#transition("reconnecting", { attempt, delayMs, error });
      await sleep(delayMs, signal);
      if (signal.aborted) {
        return;
      }

      try {
        const dialed = await this.#dialSession(signal);
        if (signal.aborted) {
          closeQuietly(dialed.session);
          return;
        }
        this.#ready(dialed, { attempt });
        return;
      } catch (dialError) {
        error = dialError;
      }
    }
  }

  #transition(state, extra = {}) {
    const previousState = this.#state;
    this.#state = state;
    try {
      this.#onStateChange?.({ state, previousState, ...extra });
    } catch (error) {
      globalThis.reportError?.(error);
    }
  }
}

/**
 * Opens a channel to a TrevRPC server and waits for its session to be ready. It rejects, leaving
 * nothing behind, if the first attempt fails.
 */
export function connect(url, options = {}) {
  return Channel.connect(url, options);
}

/**
 * Returns a channel to a TrevRPC server that connects in the background, so that clients can be
 * created on it right away. Calls started before its first session is ready wait for that attempt;
 * a failed attempt fails them and the channel goes on reconnecting with backoff. The `signal`
 * option does not apply: close the channel instead.
 */
export function createChannel(url, options = {}) {
  return new Channel(url, options);
}

/**
 * Returns `dial(signal)`, which establishes the next session as `{ session, transport }`.
 *
 * WebTransport is preferred. QMux over WebSocket starts in parallel once WebTransport fails or has
 * not connected within `fallbackDelayMs`, and the first ready session wins. After WebSocket wins,
 * reconnects use it directly until `reprobeIntervalMs` has passed.
 */
function sessionDialer(url, options) {
  const webSocketUrl = options.webSocketUrl ?? defaultWebSocketUrl(url);
  const hashesUrl = certificateHashesUrl(url, options);
  const candidates = {
    webtransport: {
      transport: "webtransport",
      dial: (signal) => dialWebTransport(url, hashesUrl, options, signal),
    },
    websocket: {
      transport: "websocket",
      dial: (signal) => dialWebSocket(webSocketUrl, options, signal),
    },
  };
  const [primary, fallback, ...rest] = (options.transports ?? DefaultTransports).map((name) => {
    const candidate = candidates[name];
    if (candidate === undefined) {
      throw new TypeError(`unknown transport "${name}"`);
    }
    return candidate;
  });
  if (primary === undefined || rest.length > 0 || primary === fallback) {
    throw new TypeError("transports must list one or two distinct transports");
  }
  const delayMs = options.fallbackDelayMs ?? DefaultFallbackDelayMs;
  const reprobeIntervalMs = options.reprobeIntervalMs ?? DefaultReprobeIntervalMs;
  let fallbackWonAt = null;

  const dialOne = async (candidate, signal) => ({
    session: await candidate.dial(signal),
    transport: candidate.transport,
  });
  return async (signal) => {
    if (fallback === undefined) {
      return dialOne(primary, signal);
    }
    if (fallbackWonAt !== null && Date.now() - fallbackWonAt < reprobeIntervalMs) {
      return dialOne(fallback, signal);
    }
    const dialed = await dialRace(primary, fallback, { delayMs, signal });
    fallbackWonAt = dialed.transport === fallback.transport ? Date.now() : null;
    return dialed;
  };
}

/** The `wss://` URL of the same endpoint as an `https://` URL. */
function defaultWebSocketUrl(url) {
  const webSocketUrl = new URL(url);
  webSocketUrl.protocol = webSocketUrl.protocol === "http:" ? "ws:" : "wss:";
  return webSocketUrl.href;
}

/**
 * Establishes a ready WebTransport session; aborting the signal abandons the attempt. With a
 * `hashesUrl`, each attempt first fetches the hashes, so that reconnects trust a development
 * certificate that rotated meanwhile.
 */
function dialWebTransport(url, hashesUrl, options, signal) {
  const WebTransportConstructor = options.WebTransport ?? globalThis.WebTransport;
  if (typeof WebTransportConstructor !== "function") {
    throw unavailable("WebTransport is not available in this JavaScript runtime");
  }
  if (signal?.aborted) {
    throw abortError(signal);
  }
  const open = (transport) =>
    establish(
      new WebTransportConstructor(url, transport),
      "WebTransport",
      signal,
      requireWireVersion,
    );
  if (hashesUrl === undefined) {
    return open(transportOptions(options));
  }
  return fetchServerCertificateHashes(hashesUrl, { signal }).then((fetched) => {
    if (signal?.aborted) {
      throw abortError(signal);
    }
    const transport = transportOptions(options);
    const hashes = [...(transport.serverCertificateHashes ?? []), ...fetched];
    if (hashes.length > 0) {
      transport.serverCertificateHashes = hashes;
    }
    return open(transport);
  });
}

/**
 * Fails a ready WebTransport session whose server selected another protocol than version 1. An
 * empty or missing `protocol` means version 1: older browsers do not support the option, and the
 * Rust server cannot echo a selection. A mismatch is FailedPrecondition rather than Unavailable
 * because retrying the same server cannot fix it; the channel still treats it like any failed
 * dial, so the WebSocket fallback and the reconnect loop carry on.
 */
function requireWireVersion(session) {
  const { protocol } = session;
  if (typeof protocol === "string" && protocol !== "" && protocol !== WebTransportProtocol) {
    throw failedPrecondition(
      `server selected WebTransport protocol "${protocol}", but this client speaks "${WebTransportProtocol}"`,
    );
  }
}

/** The WebSocket subprotocol of TrevRPC over QMux. */
const QMuxProtocol = "qmux-02.trevrpc-1";

/**
 * The transport parameters of TrevRPC's QMux sessions. The server opens no streams and sends no
 * datagrams. Each stream receives one frame of the default `maxFrameSize` and its header at a
 * time, and the session the windows of several streams (see `clientConnectionWindow`).
 */
const QMuxParameters = Object.freeze({
  maxIdleTimeoutMs: 0,
  initialMaxData: clientConnectionWindow(DefaultMaxFrameSize),
  initialMaxStreamDataBidiLocal: DefaultMaxFrameSize + MaxFrameHeaderSize,
  initialMaxStreamDataBidiRemote: 0,
  initialMaxStreamDataUni: 0,
  initialMaxStreamsBidi: 0,
  initialMaxStreamsUni: 0,
  maxDatagramFrameSize: 0,
  maxRecordSize: 64 * 1024,
});

/** Establishes a ready QMux over WebSocket session; aborting the signal abandons the attempt. */
function dialWebSocket(url, options, signal) {
  if (signal?.aborted) {
    throw abortError(signal);
  }
  let session;
  try {
    session = new QMuxSession(url, {
      protocols: [QMuxProtocol],
      parameters: QMuxParameters,
      WebSocket: options.WebSocket,
    });
  } catch (error) {
    throw statusFromTransportError(error);
  }
  return establish(session, "WebSocket", signal);
}

/**
 * Waits for a new session to become ready, closing it if it fails or the signal aborts. `verify`
 * may reject the ready session by throwing.
 */
async function establish(session, name, signal, verify) {
  const startedAt = Date.now();
  let abandoned;
  const abandon = () => {
    // Closing ends the session, so how far it got is recorded first.
    abandoned = abandonedMessage(session, name, startedAt);
    closeQuietly(session);
  };
  signal?.addEventListener("abort", abandon, { once: true });
  try {
    // A session that fails to connect settles both promises; one that closes first never becomes
    // ready, so readiness must not wait for it.
    await Promise.race([
      session.ready,
      session.closed.then(() => {
        throw unavailable(`${name} session closed before becoming ready`);
      }),
    ]);
    verify?.(session);
  } catch (error) {
    closeQuietly(session);
    if (signal?.aborted) {
      throw cancelled(abandoned ?? abandonedMessage(session, name, startedAt), signal.reason);
    }
    throw statusFromTransportError(error);
  } finally {
    signal?.removeEventListener("abort", abandon);
  }
  if (signal?.aborted) {
    closeQuietly(session);
    throw abortError(signal);
  }
  return session;
}

function transportOptions(options) {
  const picked = { protocols: [WebTransportProtocol] };
  for (const key of WebTransportOptionKeys) {
    if (options[key] !== undefined) {
      picked[key] = options[key];
    }
  }
  return picked;
}

/**
 * The Cancelled error of a connection attempt that `signal` aborted. It keeps the message of
 * `failure`, the attempt's own Cancelled error, which says how far the attempt got.
 */
function abortError(signal, failure) {
  const message =
    failure instanceof TrevRpcError && failure.code === Code.Cancelled
      ? failure.statusMessage
      : "connection cancelled";
  return cancelled(message, signal.reason);
}

/**
 * Says how far a session abandoned `startedAt` (from Date.now()) got: a QMux over WebSocket
 * session tells the WebSocket opening from the QMux handshake; a WebTransport session cannot.
 */
function abandonedMessage(session, name, startedAt) {
  const progress =
    {
      opening: "the WebSocket was still opening",
      handshaking:
        "the WebSocket was open, but the server had not sent its QMux transport parameters",
    }[session.stage] ?? `the ${name} session was not ready`;
  return `connection cancelled after ${Date.now() - startedAt} ms: ${progress}`;
}

/** Exponential backoff with jitter, capped at maxDelayMs. */
function backoffDelay(attempt) {
  const { initialDelayMs, maxDelayMs, jitter } = Backoff;
  const base = Math.min(maxDelayMs, initialDelayMs * 2 ** (attempt - 1));
  return Math.min(maxDelayMs, base * (1 + (Math.random() * 2 - 1) * jitter));
}
