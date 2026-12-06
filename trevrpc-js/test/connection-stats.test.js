import assert from "node:assert/strict";
import test from "node:test";

import { connect } from "../src/channel.js";
import { readConnectionStats } from "../src/connection-stats.js";
import { fakeTransport } from "./support.js";

/** A WebTransport constructor whose sessions are ready at once, with `getStats` when given. */
function statsWebTransport(getStats) {
  const sessions = [];
  class FakeWebTransport {
    constructor() {
      this.ready = Promise.resolve();
      this.closed = new Promise((resolve) => {
        this.lose = resolve;
      });
      this.streams = fakeTransport();
      if (getStats !== undefined) {
        this.getStats = getStats;
      }
      sessions.push(this);
    }

    close() {
      this.lose();
    }

    createBidirectionalStream() {
      return this.streams.createBidirectionalStream();
    }
  }
  return { WebTransport: FakeWebTransport, sessions };
}

const ChromiumStats = Object.freeze({
  smoothedRtt: 12.5,
  minRtt: 9,
  rttVariation: 3.25,
  bytesSent: 4096,
  packetsSent: 12,
  bytesLost: 0,
  packetsLost: 0,
  bytesReceived: 2048,
  estimatedSendRate: null,
  atSendCapacity: false,
  datagrams: {},
});

test("a channel reads the stats of its WebTransport session", async () => {
  let calls = 0;
  const { WebTransport } = statsWebTransport(async () => {
    calls += 1;
    return ChromiumStats;
  });
  const channel = await connect("https://example.test/trevrpc", {
    transports: ["webtransport"],
    WebTransport,
  });
  // Only the shared fields, and only numbers: estimatedSendRate is null here.
  assert.deepEqual(await channel.connectionStats(), {
    transport: "webtransport",
    smoothedRtt: 12.5,
    minRtt: 9,
    rttVariation: 3.25,
    bytesSent: 4096,
    packetsSent: 12,
    bytesLost: 0,
    packetsLost: 0,
  });
  assert.equal(calls, 1);

  channel.close();
  assert.equal(await channel.connectionStats(), undefined);
  assert.equal(calls, 1);
});

test("a browser without getStats reports only the transport", async () => {
  const { WebTransport } = statsWebTransport(undefined);
  const channel = await connect("https://example.test/trevrpc", {
    transports: ["webtransport"],
    WebTransport,
  });
  assert.deepEqual(await channel.connectionStats(), { transport: "webtransport" });
  channel.close();
});

test("a getStats that fails reports only the transport", async () => {
  const { WebTransport } = statsWebTransport(async () => {
    throw new DOMException("the connection failed", "InvalidStateError");
  });
  const channel = await connect("https://example.test/trevrpc", {
    transports: ["webtransport"],
    WebTransport,
  });
  assert.deepEqual(await channel.connectionStats(), { transport: "webtransport" });
  channel.close();
});

test("QMux over WebSocket reports only the transport", async () => {
  const session = {
    getStats() {
      throw new Error("a QMux session has no getStats");
    },
  };
  assert.deepEqual(await readConnectionStats(session, "websocket"), { transport: "websocket" });
});
