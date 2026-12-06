/**
 * What a channel can learn about its session's connection: its round-trip time and loss, as
 * `Channel.connectionStats()` reads them from the browser's `WebTransport.getStats()`.
 */

/** The fields of a `WebTransportConnectionStats` that TrevRPC's connection stats share. */
const SharedFields = Object.freeze([
  "smoothedRtt",
  "minRtt",
  "rttVariation",
  "bytesSent",
  "packetsSent",
  "bytesLost",
  "packetsLost",
]);

/**
 * Reads the stats of `session`, a session over `transport`. A WebTransport session reports what
 * its browser's `getStats()` has of the shared fields; QMux over WebSocket, a browser without
 * `getStats()`, and a session whose `getStats()` fails report only the transport.
 */
export async function readConnectionStats(session, transport) {
  const stats = { transport };
  if (transport !== "webtransport" || typeof session.getStats !== "function") {
    return stats;
  }
  let browser;
  try {
    browser = await session.getStats();
  } catch {
    return stats;
  }
  for (const field of SharedFields) {
    const value = browser?.[field];
    if (typeof value === "number" && Number.isFinite(value)) {
      stats[field] = value;
    }
  }
  return stats;
}
