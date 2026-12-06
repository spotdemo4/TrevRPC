// Opening streams that the browser may refuse for now: a call's own stream, and the message streams
// of a call.
import { abortable, sleep } from "./async.js";
import { TrevRpcError, statusFromTransportError } from "./status.js";

/**
 * How long a call keeps opening its stream when the browser refuses it, and how long it waits
 * between attempts. Chromium refuses a new WebTransport stream at once while the server's stream
 * credit is used up, where the WebTransport spec has it wait for more. Credit comes back about two
 * round trips after a stream opens, so the call waits for it itself, doubling the delay from 1 ms.
 */
export const StreamRefusalRetryMs = 2000;
const StreamRefusalFirstDelayMs = 1;
const StreamRefusalMaxDelayMs = 64;

/**
 * Opens a stream with `start()`, which returns a promise of it, and opens it again while the
 * browser refuses it for want of stream credit, for up to `retryMs` (Infinity waits for as long as
 * it takes). Rejects with the abort reason as soon as `signal` aborts, and discards, with
 * `discard(stream)`, a stream that opens after that. `stale()`, if given, says the stream is no
 * longer wanted: the attempt then ends with undefined, and a stream that opens after that is
 * discarded as well.
 */
export async function openWhenAvailable({
  start,
  discard,
  signal,
  retryMs = StreamRefusalRetryMs,
  stale = never,
}) {
  const giveUpAt = Date.now() + retryMs;
  let delay = StreamRefusalFirstDelayMs;
  for (;;) {
    signal.throwIfAborted();
    if (stale()) {
      return undefined;
    }
    const opening = attempt(start);
    opening.then(
      (stream) => {
        if (signal.aborted) {
          // The caller gave up while the stream was opening; do not leak it.
          discard(stream);
        }
      },
      () => {},
    );
    try {
      const stream = await abortable(opening, signal);
      if (stale()) {
        discard(stream);
        return undefined;
      }
      return stream;
    } catch (error) {
      if (signal.aborted) {
        throw signal.reason;
      }
      if (!isStreamRefusal(error) || Date.now() + delay > giveUpAt) {
        throw statusFromTransportError(error);
      }
    }
    // Nothing reached the server, so opening the stream again is safe.
    await sleep(delay, signal);
    delay = Math.min(delay * 2, StreamRefusalMaxDelayMs);
  }
}

/**
 * Whether opening a stream failed because the browser refused it for now: Chromium's NetworkError
 * "Failed to create bidirectional stream". A closed session fails differently, and a channel
 * without a session fails with a status.
 */
function isStreamRefusal(error) {
  return !(error instanceof TrevRpcError) && error?.name === "NetworkError";
}

/** Runs `start()`, so that it rejects instead of throwing. */
async function attempt(start) {
  return start();
}

function never() {
  return false;
}
