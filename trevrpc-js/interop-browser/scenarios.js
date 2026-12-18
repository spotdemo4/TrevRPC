import { isFieldSet } from "@bufbuild/protobuf";

import { ViolationsSchema } from "../build/interop/gen/buf/validate/validate_pb.js";
// The interop scenarios of interop/README.md, run against a WebTransport Echo server. This module
// only needs the web platform, so it runs unchanged in a browser bundle and under Node tests.
import { CompressedEcho, RefusingEcho } from "../build/interop/gen/compressed_pb.js";
import {
  CompressedEchoCodecs,
  RefusingEchoCodecs,
} from "../build/interop/gen/compressed_trevrpc.js";
import { EarlyDataEcho } from "../build/interop/gen/early_data_pb.js";
import { EarlyDataEchoCodecs } from "../build/interop/gen/early_data_trevrpc.js";
import {
  ClosedLevel,
  EditionsEcho,
  EditionsResponseSchema,
  OpenLevel,
} from "../build/interop/gen/editions_pb.js";
import { EditionsEchoCodecs } from "../build/interop/gen/editions_trevrpc.js";
import { Echo } from "../build/interop/gen/interop_pb.js";
import { EchoCodecs } from "../build/interop/gen/interop_trevrpc.js";
import { DroppableEcho, UnreliableEcho } from "../build/interop/gen/unreliable_pb.js";
import {
  DroppableEchoCodecs,
  UnreliableEchoCodecs,
} from "../build/interop/gen/unreliable_trevrpc.js";
import { ValidatedEcho } from "../build/interop/gen/validated_pb.js";
import { ValidatedEchoCodecs } from "../build/interop/gen/validated_trevrpc.js";
import { Code, TrevRpcError, codeName, createClient } from "../src/index.js";
import { interopCompression } from "./compression.js";
import { connectLane } from "./lane.js";
import { ScenarioNames } from "./names.js";

const DeadlineMs = 10_000;

/** The `unreliable` scenario sends this many short requests, then one that cannot be a datagram. */
const UnreliableShortRequests = 50;
const UnreliableLargeSize = 4096;
/** The `droppable` scenario sends this many large requests, of this many characters each. */
const DroppableLargeRequests = 20;
const DroppableLargeSize = 16384;
/** How many messages the `compressed` scenario streams. */
const CompressedMessages = 3;
/** How many messages the `compressed-stream` scenario echoes. */
const CompressedStreamMessages = 8;
/** How many of them an optimistic call stream-compresses: the third and every later one. */
const OptimisticCompressed = CompressedStreamMessages - 2;
/**
 * How many of the `compressed-stream` bidi messages a server that implements field compression
 * receives field-compressed: every one after the first, which goes before its answer. Field
 * compression is never optimistic, and more than zstd alone, which starts from the third message,
 * could have compressed.
 */
const FieldCompressed = CompressedStreamMessages - 1;

/**
 * The text of the `compressed-plain` scenario: the 315-byte JSON record of the plain.records
 * golden vector, twice over. Its message type has no dictionary, so it compresses without one.
 */
const PlainRecord =
  '{"service":"search","region":"us-east-1","status":200,"latency_ms":118,"path":"/v1/search",' +
  '"query":"wireless headphones","results":[{"id":"p-1001","title":"Wireless headphones",' +
  '"price":59.99},{"id":"p-1002","title":"Wireless earbuds","price":39.99},{"id":"p-1003",' +
  '"title":"Wireless headphones pro","price":129.99}]}';
const PlainText = PlainRecord + PlainRecord;

/** The i-th message of the `compressed` scenario: like the dictionary's training data. */
function compressedMessage(i) {
  return `{"service":"search","region":"us-east-1","status":404,"latency_ms":${100 + i}}`;
}

/**
 * Returns n characters that zstd cannot shrink much: base64 digits drawn by the fixed xorshift
 * generator the native clients use. A message of them stays too large for a datagram even when
 * compression is on.
 */
function incompressible(n) {
  const digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const mask = (1n << 64n) - 1n;
  let state = 0x9e3779b97f4a7c15n;
  let out = "";
  for (let i = 0; i < n; i += 1) {
    state ^= (state << 13n) & mask;
    state ^= state >> 7n;
    state ^= (state << 17n) & mask;
    out += digits[Number(state % 64n)];
  }
  return out;
}

/**
 * Scenarios take the Echo client and a context: `unreliable` is the UnreliableEcho client,
 * `droppable` the DroppableEcho client, `compressed` the CompressedEcho client, `validated` the ValidatedEcho client, `editions` the EditionsEcho client, `earlyData` the EarlyDataEcho client, `transport` the transport ("webtransport" or
 * "websocket") the channel connected over, and `open(options)` connects another channel to the
 * same server, which the scenario closes.
 */
const Scenarios = {
  async unary(echo) {
    expectEcho(await echo.unary({ message: "hello" }), "hello", 0);
  },

  async "unary-metadata"(echo) {
    const response = await echo.unary(
      { message: "hello" },
      { metadata: { "interop-suffix": "!" } },
    );
    expectEcho(response, "hello!", 0);
  },

  async "unary-error"(echo) {
    await expectStatus(Code.NotFound, "missing", () =>
      echo.unary({ failCode: Code.NotFound, failMessage: "missing" }),
    );
  },

  async "unary-retry-delay"(echo) {
    // A ResourceExhausted failure carries a google.rpc.RetryInfo of 1.5 s, a NotFound one none.
    const delays = [];
    for (const [code, message] of [
      [Code.ResourceExhausted, "slow down"],
      [Code.NotFound, "missing"],
    ]) {
      await expectStatus(code, message, async () => {
        try {
          await echo.unary({ failCode: code, failMessage: message });
        } catch (error) {
          delays.push(error.retryDelayMs);
          throw error;
        }
      });
    }
    expect(delays[0] === 1500, `retry delay ${delays[0]} ms, want 1500 ms`);
    expect(delays[1] === undefined, `a NotFound failure has retry delay ${delays[1]} ms`);
  },

  async "unary-large"(echo) {
    const message = "x".repeat(1 << 20);
    expectEcho(await echo.unary({ message }), message, 0);
  },

  async "client-stream"(echo) {
    const call = await echo.clientStream();
    for (const message of ["a", "b", "c"]) {
      await call.send({ message });
    }
    expectEcho(await call.closeAndRecv(), "abc", 3);
  },

  async "server-stream"(echo) {
    const stream = await echo.serverStream({ message: "s", count: 3 });
    const received = [];
    for await (const response of stream) {
      received.push(response);
    }
    expectEchoes(received, [
      ["s", 0],
      ["s", 1],
      ["s", 2],
    ]);
    expect((await stream.status).code === Code.Ok, "stream did not end with OK");
  },

  async "server-stream-error"(echo) {
    const stream = await echo.serverStream({
      message: "s",
      count: 2,
      failCode: Code.FailedPrecondition,
      failMessage: "stop",
    });
    const received = [];
    await expectStatus(Code.FailedPrecondition, "stop", async () => {
      for await (const response of stream) {
        received.push(response);
      }
    });
    expectEchoes(received, [
      ["s", 0],
      ["s", 1],
    ]);
  },

  async bidi(echo) {
    const call = await echo.bidi();
    for (const [index, message] of ["1", "2", "3"].entries()) {
      await call.send({ message });
      expectEcho(await call.recv(), message, index);
    }
    await call.closeSend();
    expect((await call.recv()) === undefined, "expected the stream to end after closeSend");
    expect((await call.status).code === Code.Ok, "stream did not end with OK");
  },

  async "bidi-error"(echo) {
    const call = await echo.bidi();
    await call.send({ message: "1" });
    expectEcho(await call.recv(), "1", 0);
    // The server may end the call before this send settles; the send then rejects with the same
    // status.
    await call
      .send({ failCode: Code.Aborted, failMessage: "abort" })
      .catch((error) => expectStatus(Code.Aborted, "abort", () => Promise.reject(error)));
    await expectStatus(Code.Aborted, "abort", () => call.recv());
  },

  async "unary-headers"(echo) {
    let headers;
    let metadata;
    const response = await echo.unary(
      { message: "hello" },
      {
        metadata: { "interop-header": "h" },
        onResponseHeaders: (received) => {
          headers = received;
        },
        onResponseMetadata: (received) => {
          metadata = received;
        },
      },
    );
    expectEcho(response, "hello", 0);
    expectMetadata(headers, { "interop-header": "h" }, "headers");
    expectMetadata(metadata, { "interop-trailer": "h" }, "trailing metadata");
  },

  async "server-stream-headers"(echo) {
    const stream = await echo.serverStream(
      { message: "s", count: 2 },
      { metadata: { "interop-header": "h" } },
    );
    expectMetadata(await stream.headers, { "interop-header": "h" }, "headers");
    const received = [];
    for await (const response of stream) {
      received.push(response);
    }
    expectEchoes(received, [
      ["s", 0],
      ["s", 1],
    ]);
    const status = await stream.status;
    expect(status.code === Code.Ok, "stream did not end with OK");
    expectMetadata(status.metadata, { "interop-trailer": "h" }, "trailing metadata");
  },

  async unreliable(_echo, { unreliable, transport }) {
    const call = await unreliable.bidi();
    const requests = Array.from({ length: UnreliableShortRequests }, (_, index) => String(index));
    requests.push(incompressible(UnreliableLargeSize));

    // Responses are read while the requests go out, so they are not dropped for a full queue.
    let responded;
    const firstResponse = new Promise((resolve) => (responded = resolve));
    const reading = (async () => {
      const received = [];
      for await (const response of call) {
        received.push(response.message);
        responded();
      }
      return received;
    })();
    // A failed send is reported through the responses too; do not leave that rejection unhandled.
    reading.catch(() => {});
    for (const message of requests.slice(0, -1)) {
      await call.send({ message, count: 1 });
    }
    // The stream may overtake the datagrams still queued, and the server drops those that arrive
    // after the requests end: send the rest once one came back. A stream that ends first fails
    // below.
    await Promise.race([firstResponse, reading.catch(() => {})]);
    await call.send({ message: requests.at(-1), count: 1 });
    await call.closeSend();
    const received = await reading;
    const status = await call.status;
    expect(status.code === Code.Ok, "stream did not end with OK");

    const sent = new Set(requests);
    const seen = new Set();
    for (const message of received) {
      expect(
        sent.has(message),
        `received a response that was never requested: ${summarize(message)}`,
      );
      expect(!seen.has(message), `received the response ${summarize(message)} twice`);
      seen.add(message);
    }
    expect(seen.has(requests.at(-1)), "the large response is missing");

    const metadata = numericMetadata(status.metadata, [
      "interop-received",
      "interop-datagrams-received",
    ]);
    const total = requests.length;
    if (transport === "webtransport") {
      expect(
        metadata["interop-received"] >= 1 && metadata["interop-received"] <= total,
        `interop-received ${metadata["interop-received"]}, want 1 to ${total}`,
      );
      expect(
        metadata["interop-datagrams-received"] >= 1,
        "the server received no request as a datagram",
      );
    } else {
      expect(received.length === total, `received ${received.length} responses, want ${total}`);
      expect(
        metadata["interop-received"] === total,
        `interop-received ${metadata["interop-received"]}, want ${total}`,
      );
      expect(
        metadata["interop-datagrams-received"] === 0,
        `interop-datagrams-received ${metadata["interop-datagrams-received"]}, want 0`,
      );
    }
  },

  // Droppable requests and responses, superseded on both sides: which messages are dropped depends
  // on timing, so only what holds whatever is dropped is checked (see interop/README.md).
  async droppable(_echo, context) {
    await droppableScenario(context, false);
  },

  // The same with message options: the large requests are of group 1 and layer 1, a key of group 2
  // follows them, and both supersedes spare the key.
  async "droppable-tagged"(_echo, context) {
    await droppableScenario(context, true);
  },

  // With the dictionary on both sides these travel as ZSTD_MESSAGE frames; without, as MESSAGE.
  async compressed(echo) {
    for (let i = 0; i < 2; i += 1) {
      expectEcho(await echo.unary({ message: compressedMessage(i) }), compressedMessage(i), 0);
    }
    const call = await echo.bidi();
    for (let i = 0; i < CompressedMessages; i += 1) {
      await call.send({ message: compressedMessage(i) });
    }
    await call.closeSend();
    const received = [];
    for await (const response of call) {
      received.push(response);
    }
    expectEchoes(
      received,
      Array.from({ length: CompressedMessages }, (_, i) => [compressedMessage(i), i]),
    );
    expect((await call.status).code === Code.Ok, "stream did not end with OK");
  },

  // The client compresses its requests optimistically, from the third, without waiting for the
  // server's answer. Field compression starts with the message after the answer.
  async "compressed-stream"(_echo, { compressed }) {
    const trailers = await compressedBidi(compressed);
    expectStreamCompressed(trailers, "bidi", OptimisticCompressed);
    expectFieldCompressed(trailers, "bidi", FieldCompressed);
    expectStreamCompressed(
      await compressedUpload(compressed),
      "client-stream",
      OptimisticCompressed,
    );
  },

  // The server refuses the optimistic call to RefusingEcho and the client replays it. The next call
  // is not optimistic, and compresses once the server's answer arrives; that answer makes the
  // client optimistic again.
  async "refused-stream"(_echo, { compressed, refusing }) {
    const upload = await refusing.clientStream();
    for (const message of compressedStreamMessages()) {
      await upload.send({ message });
    }
    expectEcho(
      await upload.closeAndRecv(),
      compressedStreamMessages().join(""),
      CompressedStreamMessages,
    );
    expectStreamCompressed(await compressedBidi(compressed), "bidi", 1);
    expectStreamCompressed(
      await compressedUpload(compressed),
      "client-stream",
      OptimisticCompressed,
    );
  },

  // The first call's answer tells the client that the server decodes messages without a
  // dictionary, so the second call's request travels compressed.
  async "compressed-plain"(_echo, { compressed }) {
    await plainEcho(compressed);
    expect(
      await plainEcho(compressed),
      "plain: the second request did not arrive compressed without a dictionary",
    );
  },

  // The first call offers the connection metadata and its HEADERS confirm it; the next ones refer
  // to it. The call's own entry wins, and a new set is offered again.
  async "connection-metadata"(_echo, { open }) {
    const channel = await open({ connectionMetadata: { "interop-suffix": "!" } });
    try {
      const echo = createClient(Echo, channel, { timeoutMs: DeadlineMs, codecs: EchoCodecs });
      for (const message of ["a", "b", "c"]) {
        expectEcho(await echo.unary({ message }), `${message}!`, 0);
      }
      expectEcho(
        await echo.unary({ message: "d" }, { metadata: { "interop-suffix": "?" } }),
        "d?",
        0,
      );
      channel.setConnectionMetadata({ "interop-suffix": "#" });
      expectEcho(await echo.unary({ message: "e" }), "e#", 0);
    } finally {
      channel.close();
    }
  },

  // ValidatedEcho calls that keep and break its standard and CEL rules.
  async validation(_echo, { validated }) {
    expectEcho(await validated.unary({ message: "hello" }), "hello", 0);
    await expectViolation("empty message", "string.min_len", "message", () =>
      validated.unary({ message: "" }),
    );
    await expectViolation("forbidden message", "message.not_forbidden", "", () =>
      validated.unary({ message: "forbidden" }),
    );
    await expectViolation("streamed empty message", "string.min_len", "message", async () => {
      const call = await validated.clientStream();
      // The server may fail the call before the second message is sent; the response reports it
      // either way.
      try {
        await call.send({ message: "a" });
        await call.send({ message: "" });
      } catch {}
      return call.closeAndRecv();
    });
  },

  // The server names the transport the call arrived over, which must be the channel's.
  async transport(echo, context) {
    let metadata;
    const response = await echo.unary(
      { message: "t" },
      {
        metadata: { "interop-transport": "1" },
        onResponseMetadata: (received) => {
          metadata = received;
        },
      },
    );
    expectEcho(response, "t", 0);
    expectMetadata(metadata, { "interop-transport": context.transport }, "trailing metadata");
  },

  // The server reads back the priority each call carries, and none for a call without one.
  async priority(echo) {
    const calls = [
      [{ urgency: 6, incremental: true }, "u=6, i"],
      [{ urgency: 1 }, "u=1"],
      [undefined, "none"],
    ];
    for (const [priority, want] of calls) {
      let metadata;
      const response = await echo.unary(
        { message: "p" },
        {
          metadata: { "interop-priority": "1" },
          ...(priority === undefined ? {} : { priority }),
          onResponseMetadata: (received) => {
            metadata = received;
          },
        },
      );
      expectEcho(response, "p", 0);
      expectMetadata(metadata, { "interop-priority": want }, "trailing metadata");
    }
  },

  // The server reads back each call's latest priority, which a priority update changes: a
  // server-streaming call's with the request FIN held back, and a bidirectional call's in order
  // with its requests.
  async "priority-update"(echo) {
    const initial = { urgency: 6, incremental: true };
    const updated = { urgency: 1, incremental: false };
    const options = { metadata: { "interop-priority-update": "u=1" }, priority: initial };

    const stream = await echo.serverStream({}, { ...options, priorityUpdates: true });
    const responses = stream[Symbol.asyncIterator]();
    const next = async () => (await responses.next()).value;
    expectEcho(await next(), "u=6, i", 0, "server stream: ");
    stream.setPriority(updated);
    expectEcho(await next(), "u=1", 1, "server stream: ");
    const end = await next();
    expect(
      end === undefined,
      `server stream: expected the end of the responses, got ${summary(end?.message, end?.index)}`,
    );
    expect((await stream.status).code === Code.Ok, "server stream: did not end with OK");

    const call = await echo.bidi(options);
    await call.send({ message: "a" });
    expectEcho(await call.recv(), "u=6, i", 0, "bidi: ");
    call.setPriority(updated);
    await call.send({ message: "b" });
    expectEcho(await call.recv(), "u=1", 1, "bidi: ");
    await call.closeSend();
    const last = await call.recv();
    expect(
      last === undefined,
      `bidi: expected the end of the responses, got ${summary(last?.message, last?.index)}`,
    );
    expect((await call.status).code === Code.Ok, "bidi: did not end with OK");
  },

  // The wire format of an edition 2024 file: a string with explicit presence, present and empty in
  // the first request and absent in the second, delimited messages, packed and expanded lists, and
  // an open and a closed enum.
  async editions(_echo, { editions }) {
    const first = await editions.unary({
      text: "",
      count: 41,
      point: { x: -1, y: 2 },
      packed: [1, 2, 300],
      expanded: [4, 5, 70000],
      openLevel: OpenLevel.HIGH,
      closedLevel: ClosedLevel.HIGH,
      points: [
        { x: 1, y: 2 },
        { x: 3, y: 4 },
      ],
    });
    expectEditions(first, "first response", {
      textPresent: true,
      text: "",
      count: 42,
      point: [2, -1],
      packed: [4, 5, 70000],
      expanded: [1, 2, 300],
      openLevel: OpenLevel.HIGH,
      closedLevel: ClosedLevel.HIGH,
      points: [
        [3, 4],
        [1, 2],
      ],
    });
    // Nothing is set, so the server sets only what it computes.
    const second = await editions.unary({});
    expectEditions(second, "second response", {
      textPresent: false,
      text: null,
      count: 1,
      point: null,
      packed: [],
      expanded: [],
      openLevel: null,
      closedLevel: null,
      points: [],
    });
  },

  // The call goes out on the scenarios' channel, after its handshake: browsers manage their own
  // TLS state and never send 0-RTT early data (see the TLS Resumption and 0-RTT section of
  // wiki/Connection-Lifecycle.md), so the server must report that it did not run from it.
  async "early-data"(_echo, { earlyData }) {
    let metadata;
    const response = await earlyData.unary(
      { message: "late" },
      {
        onResponseMetadata: (received) => {
          metadata = received;
        },
      },
    );
    expectEcho(response, "late", 0);
    expectMetadata(metadata, { "interop-early-data": "0" }, "trailing metadata");
  },
};

/**
 * Checks every field of an EditionsEcho response, and whether the ones with explicit presence are
 * set: `want` holds `null` for a field that must be absent.
 */
function expectEditions(response, what, want) {
  const field = EditionsResponseSchema.field;
  const set = (name) => isFieldSet(response, field[name]);
  const got = {
    textPresent: response.textPresent,
    text: set("text") ? response.text : null,
    count: response.count,
    point: set("point") ? [response.point.x, response.point.y] : null,
    packed: [...response.packed],
    expanded: [...response.expanded],
    openLevel: set("openLevel") ? response.openLevel : null,
    closedLevel: set("closedLevel") ? response.closedLevel : null,
    points: response.points.map((point) => [point.x, point.y]),
  };
  expect(
    JSON.stringify(got) === JSON.stringify(want),
    `${what}: expected ${JSON.stringify(want)}, got ${JSON.stringify(got)}`,
  );
}

/**
 * Runs an operation that must fail with InvalidArgument and a buf.validate.Violations detail
 * holding one violation of `rule`, on the field named `field`, or on the message itself when
 * `field` is empty.
 */
async function expectViolation(what, rule, field, operation) {
  try {
    await operation();
  } catch (error) {
    expect(
      error instanceof TrevRpcError && error.code === Code.InvalidArgument,
      `${what}: expected InvalidArgument, got ${describe(error)}`,
    );
    const violations = error.findDetails(ViolationsSchema).flatMap((detail) => detail.violations);
    expect(
      violations.length === 1,
      `${what}: expected one violation, got ${violations.length} in ${error.details.length} details`,
    );
    const [violation] = violations;
    const path = (violation.field?.elements ?? []).map((element) => element.fieldName).join(".");
    expect(
      violation.ruleId === rule && path === field,
      `${what}: got rule ${JSON.stringify(violation.ruleId)} on field ${JSON.stringify(path)}, want ${JSON.stringify(rule)} on ${JSON.stringify(field)}`,
    );
    return;
  }
  throw new Error(`${what}: expected InvalidArgument, got OK`);
}

/**
 * CompressedEcho.Plain echoing the `compressed-plain` text; returns whether the server received
 * the request compressed without a dictionary.
 */
async function plainEcho(compressed) {
  let metadata;
  const response = await compressed.plain(
    { text: PlainText },
    {
      onResponseMetadata: (received) => {
        metadata = received;
      },
    },
  );
  expect(response.text === PlainText, "plain: the text did not echo");
  return (
    new TextDecoder().decode(
      metadata?.["interop-plain-compressed-received"] ?? new Uint8Array(),
    ) === "1"
  );
}

/** The messages of the `compressed-stream` scenario. */
function compressedStreamMessages() {
  return Array.from({ length: CompressedStreamMessages }, (_, i) => compressedMessage(i));
}

/**
 * CompressedEcho.Bidi echoing the `compressed-stream` messages one at a time, with metadata
 * `interop-header`; checks that the handler's headers arrive before the first echo and its trailer
 * with the final status, as on any other method, and returns its trailing metadata.
 */
async function compressedBidi(compressed) {
  const call = await compressed.bidi({ metadata: { "interop-header": "h" } });
  for (const [i, message] of compressedStreamMessages().entries()) {
    await call.send({ message });
    if (i === 0) {
      expectMetadata(await call.headers, { "interop-header": "h" }, "headers");
    }
    expectEcho(await call.recv(), message, i);
  }
  await call.closeSend();
  expect((await call.recv()) === undefined, "expected the stream to end after closeSend");
  const status = await call.status;
  expect(status.code === Code.Ok, "stream did not end with OK");
  const trailer = new TextDecoder().decode(status.metadata["interop-trailer"] ?? new Uint8Array());
  expect(trailer === "h", `expected trailing metadata interop-trailer "h", got "${trailer}"`);
  return status.metadata;
}

/**
 * CompressedEcho.ClientStream sending the `compressed-stream` messages without waiting; returns
 * its trailing metadata.
 */
async function compressedUpload(compressed) {
  let trailers;
  const upload = await compressed.clientStream({
    onResponseMetadata: (metadata) => {
      trailers = metadata;
    },
  });
  for (const message of compressedStreamMessages()) {
    await upload.send({ message });
  }
  expectEcho(
    await upload.closeAndRecv(),
    compressedStreamMessages().join(""),
    CompressedStreamMessages,
  );
  return trailers;
}

/**
 * Runs the scenarios (every one by default, in ScenarioNames order) against the server at url,
 * reporting each result as it completes through onResult({ name, ok, reason }). Resolves with all
 * results. A server that cannot be reached fails every scenario.
 *
 * transport is "webtransport" (the default), "websocket" (QMux over WebSocket at webSocketUrl),
 * or "auto" (WebTransport with the WebSocket fallback). expectTransport fails every scenario
 * unless the channel connected over that transport. The channel always has compression settings,
 * so it stream-compresses where methods allow it; dictionary, the interop dictionary in base64,
 * adds that dictionary for Echo messages.
 */
export async function runScenarios({
  url,
  certHash,
  transport = "webtransport",
  webSocketUrl,
  expectTransport,
  dictionary,
  scenarios = ScenarioNames,
  onResult = () => {},
}) {
  const names = ScenarioNames.filter((name) => scenarios.includes(name));
  const results = [];
  const report = (name, error) => {
    const result =
      error === undefined ? { name, ok: true } : { name, ok: false, reason: describe(error) };
    results.push(result);
    onResult(result);
  };

  let channel;
  let open;
  try {
    const compression = await interopCompression(dictionary);
    open = (options) =>
      connectLane({
        url,
        certHash,
        transport,
        webSocketUrl,
        compression,
        signal: AbortSignal.timeout(DeadlineMs),
        ...options,
      });
    channel = await open();
    if (expectTransport && channel.transport !== expectTransport) {
      channel.close();
      throw new Error(`connected over ${channel.transport}, want ${expectTransport}`);
    }
  } catch (error) {
    for (const name of names) {
      report(name, new Error(`connect: ${describe(error)}`));
    }
    return results;
  }

  try {
    // Every client encodes and decodes with the generated codecs, which the interop checks against
    // the Go and Rust servers.
    const client = (service, codecs) =>
      createClient(service, channel, { timeoutMs: DeadlineMs, codecs });
    const echo = client(Echo, EchoCodecs);
    const context = {
      unreliable: client(UnreliableEcho, UnreliableEchoCodecs),
      droppable: client(DroppableEcho, DroppableEchoCodecs),
      compressed: client(CompressedEcho, CompressedEchoCodecs),
      refusing: client(RefusingEcho, RefusingEchoCodecs),
      validated: client(ValidatedEcho, ValidatedEchoCodecs),
      editions: client(EditionsEcho, EditionsEchoCodecs),
      earlyData: client(EarlyDataEcho, EarlyDataEchoCodecs),
      open,
      get transport() {
        return channel.transport;
      },
    };
    for (const name of names) {
      try {
        await Scenarios[name](echo, context);
        report(name);
      } catch (error) {
        report(name, error);
      }
    }
  } finally {
    channel.close();
  }
  return results;
}

for (const name of ScenarioNames) {
  if (typeof Scenarios[name] !== "function") {
    throw new Error(`missing interop scenario ${name}`);
  }
}

/**
 * The `droppable` scenario, or `droppable-tagged` when `tagged` is set (see interop/README.md): the
 * large requests are then sent with group 1 and layer 1, a key follows them with group 2, and both
 * supersedes, the client's by group and the server's by layer, spare the key. A `late` request of
 * group 1, sent after the client's supersede, is dropped by it where it would go on a message
 * stream, and arrives where everything stays on the call's stream.
 */
async function droppableScenario({ droppable, transport }, tagged) {
  const call = await droppable.bidi();

  // Twenty distinct messages that zstd cannot shrink: the index as two decimal digits, then the
  // generator's digits, as in the Go client.
  const filler = incompressible(DroppableLargeSize).slice(2);
  const large = Array.from(
    { length: DroppableLargeRequests },
    (_, index) => String(index).padStart(2, "0") + filler,
  );
  // The key, of the next index, is of group 2 and layer 0, which neither supersede selects. It goes
  // with an urgency of its own, and asks the server to send its response the same way.
  const key = String(DroppableLargeRequests) + filler;
  const counts = new Map([["first", 1], ["last", 3], ...large.map((message) => [message, 1])]);
  if (tagged) {
    counts.set(key, 1);
    // Only on a transport without message streams, which the checks below tell.
    counts.set("late", 1);
  }

  // Responses are read while the requests go out, so the server never waits for the client.
  const received = [];
  let gotFirst;
  const firstResponse = new Promise((resolve) => (gotFirst = resolve));
  const reading = (async () => {
    for await (const response of call) {
      received.push(response);
      if (response.message === "first") {
        gotFirst();
      }
    }
  })();
  // A failed send is reported through the responses too; do not leave that rejection unhandled.
  reading.catch(() => {});
  await call.send({ message: "first", count: 1 });
  // The server's ANSWER accepted message streams before its first response, so the requests
  // below go on message streams on a transport that has them. A stream that ends first fails
  // below.
  await Promise.race([firstResponse, reading.catch(() => {})]);

  // Not waited for one by one: the call has at most 16 streams open, so some are still being
  // written, or wait for a stream, when they are superseded. Which ones are dropped depends on
  // timing. A turn of the event loop lets the first of them start, which only makes it likelier
  // that some are being written when the supersede comes: the checks below hold either way.
  const stale = { group: 1, layer: 1 };
  const current = { group: 2 };
  const keyOptions = { group: 2, layer: 0, urgency: 0 };
  const sends = tagged
    ? large.map((message) => call.send({ message, count: 1, group: 1, layer: 1 }, stale))
    : large.map((message) => call.send({ message, count: 1 }));
  if (tagged) {
    sends.push(call.send({ message: key, count: 1, group: 2, urgency: 0 }, keyOptions));
  }
  for (const send of sends) {
    send.catch(() => {});
  }
  await new Promise((resolve) => setTimeout(resolve));
  if (tagged) {
    call.supersedeRequests({ beforeGroup: 2 });
    // Sent after the supersede, but of a group below 2: the client drops it where it would go on a
    // message stream.
    sends.push(call.send({ message: "late", count: 1, group: 1, layer: 1 }, stale));
    sends.at(-1).catch(() => {});
    await call.send(
      { message: "last", count: 3, group: 2, supersede: true, supersedeFromLayer: 1 },
      current,
    );
  } else {
    call.supersedeRequests();
    await call.send({ message: "last", count: 3, supersede: true });
  }
  await Promise.all(sends);
  await call.closeSend();
  await reading;
  const status = await call.status;
  expect(status.code === Code.Ok, "stream did not end with OK");

  const seen = new Map();
  for (const { message, index } of received) {
    const count = counts.get(message);
    expect(
      count !== undefined && index < count,
      `received a response that was never requested: ${summary(message, index)}`,
    );
    const indexes = seen.get(message) ?? new Set();
    seen.set(message, indexes);
    expect(!indexes.has(index), `received the response ${summary(message, index)} twice`);
    indexes.add(index);
  }
  // The server sends these after the supersede that could drop what it sent before.
  for (const [message, index] of [
    ["first", 0],
    ["last", 0],
    ["last", 1],
    ["last", 2],
  ]) {
    expect(seen.get(message)?.has(index), `the response ${summary(message, index)} is missing`);
  }
  // Neither supersede selects the key.
  if (tagged) {
    expect(
      seen.get(key)?.has(0),
      "the key's response, which neither supersede selects, is missing",
    );
  }

  const metadata = numericMetadata(status.metadata, [
    "interop-received",
    "interop-message-streams-received",
  ]);
  const handled = metadata["interop-received"];
  const streams = metadata["interop-message-streams-received"];
  // The requests the server can receive: first, the large ones, the key and the late one if any,
  // and last. The ones it must receive are the first, the key and the last.
  const requests = large.length + 2 + (tagged ? 2 : 0);
  const least = 2 + (tagged ? 1 : 0);
  if (transport === "webtransport") {
    expect(streams >= 1, `interop-message-streams-received ${streams}, want at least 1`);
    // The late request never leaves the client.
    const most = requests - (tagged ? 1 : 0);
    expect(
      handled >= least && handled <= most,
      `interop-received ${handled}, want ${least} to ${most}`,
    );
    if (tagged) {
      expect(
        !seen.get("late")?.has(0),
        "the late request's response arrived: it is of a group superseded before it was sent",
      );
    }
  } else {
    // Everything stays on the call's stream: every request arrives, and every response with it.
    const responses = requests + 2;
    if (tagged) {
      expect(seen.get("late")?.has(0), "the late request's response is missing");
    }
    expect(
      received.length === responses,
      `received ${received.length} responses, want ${responses}`,
    );
    expect(handled === requests, `interop-received ${handled}, want ${requests}`);
    expect(streams === 0, `interop-message-streams-received ${streams}, want 0`);
  }
}

/** The decimal trailing metadata `keys` of a status, as numbers: 0 for a key that is missing. */
function numericMetadata(metadata, keys) {
  return Object.fromEntries(
    keys.map((key) => [key, Number(new TextDecoder().decode(metadata?.[key] ?? new Uint8Array()))]),
  );
}

/** Checks that the server received at least `least` requests of the call stream-compressed. */
function expectStreamCompressed(metadata, what, least) {
  const received = Number(
    new TextDecoder().decode(metadata?.["interop-stream-compressed-received"] ?? new Uint8Array()),
  );
  expect(
    received >= least,
    `${what}: interop-stream-compressed-received ${received}, want at least ${least}`,
  );
}

/**
 * Checks that a server that reports field-compressed requests, as one that implements field
 * compression does, received at least `least` of the call's requests field-compressed. Servers
 * without it report nothing and are not checked.
 */
function expectFieldCompressed(metadata, what, least) {
  const value = metadata?.["interop-field-compressed-received"];
  if (value === undefined) {
    return;
  }
  const received = Number(new TextDecoder().decode(value));
  expect(
    received >= least,
    `${what}: interop-field-compressed-received ${received}, want at least ${least}`,
  );
}

function expect(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}

function expectEcho(response, message, index, what = "") {
  expect(
    response?.message === message && response.index === index,
    `${what}expected ${summary(message, index)}, got ${summary(response?.message, response?.index)}`,
  );
}

function expectEchoes(responses, expected) {
  const actual = responses.map((response) => summary(response.message, response.index));
  expect(
    actual.join(",") === expected.map(([message, index]) => summary(message, index)).join(","),
    `expected ${expected.length} responses [${expected.map(([m, i]) => summary(m, i))}], got ${actual.length} [${actual}]`,
  );
}

/** Checks a metadata map holds exactly the expected text values. */
function expectMetadata(metadata, expected, what) {
  const decoder = new TextDecoder();
  const actual = Object.fromEntries(
    Object.entries(metadata ?? {}).map(([key, value]) => [key, decoder.decode(value)]),
  );
  const same =
    Object.keys(actual).length === Object.keys(expected).length &&
    Object.entries(expected).every(([key, value]) => actual[key] === value);
  expect(same, `expected ${what} ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
}

/** Runs an operation that must fail with the given status code and message. */
async function expectStatus(code, message, operation) {
  try {
    await operation();
  } catch (error) {
    expect(
      error instanceof TrevRpcError && error.code === code && error.statusMessage === message,
      `expected status ${codeName(code)} ${JSON.stringify(message)}, got ${describe(error)}`,
    );
    return;
  }
  throw new Error(`expected status ${codeName(code)} ${JSON.stringify(message)}, got OK`);
}

function summary(message, index) {
  return `(${summarize(message)}, ${index})`;
}

function summarize(message) {
  const text = String(message);
  return text.length > 16 ? `${text.slice(0, 16)}... [${text.length} chars]` : text;
}

/** A single-line description of a failure. */
function describe(error) {
  const text =
    error instanceof TrevRpcError
      ? `${codeName(error.code)} ${JSON.stringify(error.statusMessage)}`
      : (error?.message ?? String(error));
  return text.replace(/\s+/g, " ").trim();
}
