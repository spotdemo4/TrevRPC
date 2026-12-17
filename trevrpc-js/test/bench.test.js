import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { toBinary } from "@bufbuild/protobuf";

import { ViolationsSchema } from "../build/interop/gen/buf/validate/validate_pb.js";
import { Echo, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { LiveShed } from "../build/interop/gen/live_bench_pb.js";
import { BenchRequestSchema } from "../build/interop/gen/validation_bench_pb.js";
import { parseBenchArguments } from "../interop-browser/bench-cli.js";
import {
  benchRequest,
  echoOperations,
  measure,
  measureLive,
  percentile,
  runBench,
  summarize,
  validationClient,
  validationOperations,
} from "../interop-browser/bench.js";
import { createJsonClient, jsonLines } from "../interop-browser/json-client.js";
import {
  decodable,
  framesLost,
  liveFrameSize,
  liveRequest,
  meanFrameSize,
  measureCalls,
  stalenessSamples,
  videoGop,
} from "../interop-browser/live.js";
import { Records, newPayload } from "../interop-browser/records.js";
import { createClient } from "../src/client.js";
import { Code, TrevRpcError } from "../src/status.js";
import { echoHandler } from "./echo-server.js";
import { fakeTransport } from "./support.js";

const cli = fileURLToPath(new URL("../interop-browser/cli.js", import.meta.url));
const benchBundle = new URL("../build/interop/bench.js", import.meta.url);
const pageBundle = new URL("../build/interop/page.js", import.meta.url);

/**
 * A clock that only operations and sleeps advance, an operation that takes durationMs of it, one
 * that moves count messages one by one, stepMs apart, and a burst operation: a stream that is
 * opened before a burst of count echoes stepMs apart, which fails its burst number failBurst
 * (counting from 0, on the stream) after its first echo and closes, so that the next burst opens
 * another. `opens` counts the streams it opened.
 */
function fakeClock() {
  let time = 0;
  return {
    now: () => time,
    sleep: async (ms) => {
      time += ms;
    },
    burst: (count, stepMs, failBurst) => {
      let open = false;
      let bursts = 0;
      const operation = {
        opens: 0,
        async open() {
          if (!open) {
            open = true;
            operation.opens++;
            bursts = 0;
          }
        },
        async run(moved) {
          const burst = bursts++;
          for (let i = 0; i < count; i++) {
            time += stepMs;
            if (burst === failBurst && i === 1) {
              open = false;
              throw new Error("failed");
            }
            moved();
          }
          return count;
        },
        close() {},
      };
      return operation;
    },
    operation: (durationMs, carried, fails = () => false) => ({
      async run() {
        const began = time;
        time += durationMs;
        if (fails(began)) {
          throw new Error("failed");
        }
        return carried;
      },
      close() {},
    }),
    streamed: (count, stepMs, fails = () => false) => ({
      async run(moved) {
        const began = time;
        for (let i = 0; i < count; i++) {
          time += stepMs;
          moved();
        }
        if (fails(began)) {
          throw new Error("failed");
        }
        return count;
      },
      close() {},
    }),
  };
}

test("operations count when they finish inside the window, whenever they started", async () => {
  const clock = fakeClock();
  // Operations of 3 ms finish at 3, 6, 9, 12, 15, 18, 21: those at 12, 15 and 18 are in [10, 20),
  // the first although it started before the window.
  const measured = await measure({
    operations: [clock.operation(3, 5)],
    start: 10,
    end: 20,
    now: clock.now,
    backoffMs: 0,
  });
  assert.deepEqual(measured, { latencies: [3000, 3000, 3000], messages: 15, errors: 0 });
});

test("the messages of operations longer than the window count as they move", async () => {
  const clock = fakeClock();
  // Each operation moves 100 messages over 100 ms, more than the window [25.5, 55.5) holds, so
  // none finishes inside it, but the 30 messages that move inside it count.
  const measured = await measure({
    operations: [clock.streamed(100, 1)],
    start: 25.5,
    end: 55.5,
    now: clock.now,
    timelineMs: 10,
  });
  assert.deepEqual(measured.latencies, []);
  assert.equal(measured.messages, 30);
  assert.deepEqual(measured.timeline.msgs, [10, 10, 10]);
  const result = summarize(
    { scenario: "server-stream", size: 64, duration: 0.03 },
    { ...measured, errors: 0 },
  );
  assert.equal(result.ops, 0);
  assert.equal(result.msgs, 30);
  assert.equal("latency_us" in result, false);
});

test("the messages of a failed operation do not count", async () => {
  const clock = fakeClock();
  // The first operation moves its 10 messages inside the window [0, 21) and fails at 10; the
  // second moves 10 more and succeeds at 20; the third moves its first at 21, after the window.
  const measured = await measure({
    operations: [clock.streamed(10, 1, (began) => began === 0)],
    start: 0,
    end: 21,
    now: clock.now,
    backoffMs: 0,
  });
  assert.deepEqual(measured, { latencies: [10000], messages: 10, errors: 1 });
});

test("failures inside the window are counted and the worker goes on", async () => {
  const clock = fakeClock();
  const measured = await measure({
    operations: [clock.operation(2, 1, (began) => began === 12)],
    start: 10,
    end: 20,
    now: clock.now,
    backoffMs: 0,
  });
  // Operations finish at 10, 12, 16 and 18 inside [10, 20), the first started before it; the one
  // that started at 12 fails at 14; the one that ends at 20, the end, does not count.
  assert.deepEqual(measured, { latencies: [2000, 2000, 2000, 2000], messages: 4, errors: 1 });
});

test("the slow count has the counted operations that took longer than the threshold", async () => {
  const run = (slowUs) => {
    const clock = fakeClock();
    return measure({
      operations: [clock.operation(3, 5)],
      start: 10,
      end: 20,
      now: clock.now,
      slowUs,
    });
  };
  // Operations of 3 ms: the three that count took 3000 µs each, so only a lower threshold counts
  // them.
  assert.equal((await run(2999)).slow, 3);
  assert.equal((await run(3000)).slow, 0);
  // Off, there is no field.
  assert.equal("slow" in (await run(0)), false);
});

test("the timeline counts the messages of one-message operations where they finished", async () => {
  // Operations of 3 ms start at 0, 3, 6, 9, 12, 15, 18 and finish at 3, 6, 9, 12, 15, 18, 21. The
  // window [10, 20) holds 5 ms intervals: the one that finished at 12, although it started before
  // the window, counts in the first and those at 15 and 18 in the second, and the one at 21 after
  // the window counts nowhere.
  const clock = fakeClock();
  const measured = await measure({
    operations: [clock.operation(3, 5)],
    start: 10,
    end: 20,
    now: clock.now,
    timeOrigin: 1_700_000_000_000,
    timelineMs: 5,
  });
  assert.deepEqual(measured.timeline, {
    start_unix_us: 1_700_000_000_010_000,
    bucket_ms: 5,
    msgs: [5, 10],
  });
  assert.equal(measured.messages, 15);
  assert.equal("slow" in measured, false);
});

test("the timeline leaves out completions at the end and failures, and rounds its buckets up", async () => {
  const clock = fakeClock();
  const measured = await measure({
    operations: [clock.operation(2, 1, (began) => began === 12)],
    start: 10,
    end: 20,
    now: clock.now,
    timelineMs: 4,
    backoffMs: 0,
  });
  // Completions at 10 (started before the window) and 12 are in the first interval, 16 in the
  // second and 18 in the third; the failure that started at 12 counts nowhere, and 20 is the end,
  // which neither counts. ceil(10 / 4) = 3 intervals.
  assert.deepEqual(measured.timeline.msgs, [2, 1, 1]);
  assert.equal(measured.messages, 4);
});

test("the timeline has ceil(duration / bucket) intervals, even where nothing completes", async () => {
  const measured = await measure({
    operations: [],
    start: 1000,
    end: 1300,
    now: () => 1000,
    timelineMs: 50,
  });
  assert.deepEqual(measured.timeline.msgs, [0, 0, 0, 0, 0, 0]);
  const uneven = await measure({
    operations: [],
    start: 0,
    end: 1000,
    now: () => 0,
    timelineMs: 300,
  });
  assert.equal(uneven.timeline.msgs.length, 4);
});

test("operations close when their worker stops", async () => {
  const clock = fakeClock();
  let closed = 0;
  const operation = { ...clock.operation(1, 1), close: () => closed++ };
  await measure({ operations: [operation, operation], start: 0, end: 5, now: clock.now });
  assert.equal(closed, 2);
});

/**
 * A loopback port that drops every connection it accepts. Unlike a port that was freed, it stays
 * taken for the whole test, so no test file running at the same time can come to listen on it.
 */
async function droppingPort(t) {
  const server = createNetServer((socket) => socket.destroy());
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  return server.address().port;
}

test("a run that cannot connect says so, for run.py to run it again", async (t) => {
  const port = await droppingPort(t);
  const input = {
    scenario: "unary",
    size: 64,
    metadataSize: 0,
    concurrency: 1,
    duration: 1,
    warmup: 0,
    messages: 1,
    payload: "repeat",
    compression: "none",
  };
  await assert.rejects(
    runBench({
      ...input,
      transport: "websocket",
      url: `https://127.0.0.1:${port}`,
      webSocketUrl: `ws://127.0.0.1:${port}/trevrpc`,
    }),
    /^Error: could not connect: /,
  );
  await assert.rejects(
    runBench({ ...input, transport: "json", url: `http://127.0.0.1:${port}` }),
    /^Error: could not connect: /,
  );
});

test("the result line echoes the validation rule set and client validation, for the validation scenarios only", () => {
  const input = {
    transport: "webtransport",
    size: 64,
    metadataSize: 0,
    concurrency: 1,
    duration: 1,
    payload: "repeat",
    compression: "none",
    validation: "cel",
    clientValidation: "on",
  };
  const measured = { latencies: [5], messages: 1, errors: 0 };
  for (const scenario of ["validation-unary", "validation-client-stream"]) {
    const result = summarize({ ...input, scenario }, measured);
    assert.equal(result.scenario, scenario);
    assert.equal(result.validation, "cel");
    assert.equal(result.client_validation, "on");
  }
  const echo = summarize({ ...input, scenario: "unary" }, measured);
  assert.equal("validation" in echo || "client_validation" in echo, false);
});

test("the result line has the native clients' fields", () => {
  const input = {
    scenario: "unary",
    transport: "webtransport",
    size: 64,
    metadataSize: 0,
    payload: "records",
    compression: "stream",
  };
  const latencies = Array.from({ length: 1000 }, (_, i) => 1000 - i);
  const result = summarize(
    { ...input, concurrency: 4, duration: 2 },
    { latencies, messages: 1000, errors: 0 },
  );
  assert.deepEqual(result, {
    scenario: "unary",
    transport: "webtransport",
    size: 64,
    metadata_size: 0,
    metadata_scope: "call",
    concurrency: 4,
    connections: 1,
    duration_s: 2,
    ops: 1000,
    msgs: 1000,
    errors: 0,
    ops_per_sec: 500,
    msgs_per_sec: 500,
    bytes_per_sec: 32000,
    latency_us: { p50: 500, p90: 900, p99: 990, p999: 999 },
    lost: 0,
    payload: "records",
    compression: "stream",
  });
  // The slow count and the timeline are the result's only when measure has them.
  const timeline = { start_unix_us: 1, bucket_ms: 500, msgs: [400, 600] };
  assert.deepEqual(
    summarize(
      { ...input, concurrency: 4, duration: 2 },
      { latencies, messages: 1000, errors: 0, slow: 7, timeline },
    ),
    { ...result, slow: 7, timeline },
  );
  assert.equal("slow" in result || "timeline" in result, false);
  // Messages without a finished operation are a result, without latencies.
  const moved = summarize(
    { ...input, concurrency: 4, duration: 2 },
    { latencies: [], messages: 30, errors: 0 },
  );
  const { latency_us: _, ...rest } = result;
  assert.deepEqual(moved, {
    ...rest,
    ops: 0,
    msgs: 30,
    ops_per_sec: 0,
    msgs_per_sec: 15,
    bytes_per_sec: 960,
  });
  assert.throws(
    () => summarize({ ...input, duration: 1 }, { latencies: [], messages: 0, errors: 3 }),
    /no operation completed in the 1s measured window \(3 failed\)/,
  );
});

test("bursts count the echoes that arrive inside the window and only the time in bursts", async () => {
  const clock = fakeClock();
  // Bursts of 4 echoes 10 ms apart, with 100 ms pauses, over the window [150, 450) ms. The first
  // burst, 0 to 40, is before the window; the second, 140 to 180, straddles its start; the third
  // starts at 280 and fails on its second echo at 300, after which the worker backs off 1 ms,
  // pauses, and runs the fourth on a new stream, 401 to 441; the fifth would start after the
  // window.
  const operation = clock.burst(4, 10, 2);
  const measured = await measure({
    operations: [operation],
    start: 150,
    end: 450,
    now: clock.now,
    sleep: clock.sleep,
    pauseMs: 100,
    timelineMs: 100,
    slowUs: 25_000,
  });
  const echoes = [10_000, 20_000, 30_000, 40_000];
  assert.deepEqual(measured, {
    latencies: [...echoes, ...echoes],
    messages: 8,
    errors: 1,
    ops: 2,
    busy: 70,
    slow: 4,
    timeline: { start_unix_us: 150_000, bucket_ms: 100, msgs: [4, 0, 4] },
  });
  assert.equal(operation.opens, 2);
  // The last pause ends with the window.
  assert.equal(clock.now(), 450);

  const input = {
    scenario: "burst-stream",
    transport: "webtransport",
    size: 64,
    metadataSize: 0,
    concurrency: 1,
    duration: 0.3,
    pause: 0.1,
    payload: "repeat",
    compression: "none",
  };
  const result = summarize(input, measured);
  assert.equal(result.ops, 2);
  assert.equal(result.msgs, 8);
  assert.equal(result.ops_per_sec, 2 / 0.3);
  assert.equal(result.msgs_per_sec, 8 / 0.07);
  assert.equal(result.bytes_per_sec, (8 / 0.07) * 64);
  assert.equal(result.pause_s, 0.1);
  assert.equal(result.busy_s, 0.07);
  assert.equal("rate" in result, false);
  assert.deepEqual(Object.keys(result.latency_us), ["p50", "p90", "p99", "p999"]);
  // The workers' busy time is summed, and msgs_per_sec divides it by their number.
  const two = summarize({ ...input, concurrency: 2 }, { ...measured, busy: 140 });
  assert.equal(two.msgs_per_sec, 8 / 0.07);
  assert.equal(two.busy_s, 0.14);
  // No time in bursts, no rate.
  assert.equal(summarize(input, { ...measured, busy: 0 }).msgs_per_sec, 0);
  // Other scenarios have neither field, and their rate is over the window.
  const unary = summarize({ ...input, scenario: "unary" }, { ...measured, busy: undefined });
  assert.equal("pause_s" in unary || "busy_s" in unary, false);
  assert.equal(unary.msgs_per_sec, 8 / 0.3);
});

test("a worker whose stream does not open counts one error, then pauses and retries", async () => {
  const clock = fakeClock();
  let opens = 0;
  const bursts = clock.burst(2, 5);
  const operation = {
    async open() {
      if (opens++ === 0) {
        throw new Error("no stream");
      }
    },
    run: (moved) => bursts.run(moved),
    close() {},
  };
  const measured = await measure({
    operations: [operation],
    start: 0,
    end: 100,
    now: clock.now,
    sleep: clock.sleep,
    pauseMs: 40,
  });
  // The first open fails at 0, which counts; the worker backs off to 1, pauses to 41 and bursts
  // 41 to 51; it pauses to 91 and bursts again, whose first echo at 96 is inside the window and
  // whose second, at 101, is not: that burst does not finish inside it, and 9 ms of it do.
  assert.equal(measured.errors, 1);
  assert.equal(measured.ops, 1);
  assert.equal(measured.messages, 3);
  assert.equal(measured.latencies.length, 2);
  assert.equal(measured.busy, 10 + 9);
});

test("burst-stream numbers its echoes by request and checks them, against the echo server", async () => {
  const echo = createClient(Echo, fakeTransport(echoHandler));
  const operation = echoOperations(echo, {})["burst-stream"](newPayload("repeat", 16, 0), 5);
  const arrivals = [];
  for (let burst = 0; burst < 3; burst++) {
    await operation.open();
    assert.equal(await operation.run(() => arrivals.push(burst)), 5);
  }
  assert.equal(arrivals.length, 15);
  operation.close();

  // Under measure, on a clock that moves a millisecond each time it is read and through each
  // pause, so that a loaded machine cannot leave the window without a burst: bursts of 3 echoes
  // take a few milliseconds, then pause 30.
  let clock = 0;
  const pausing = echoOperations(echo, {})["burst-stream"](newPayload("repeat", 16, 0), 3);
  const measured = await measure({
    operations: [pausing],
    start: 0,
    end: 200,
    now: () => clock++,
    sleep: async (ms) => {
      clock += ms;
    },
    pauseMs: 30,
  });
  assert.equal(measured.errors, 0);
  assert.ok(measured.ops >= 3, `${measured.ops} bursts`);
  assert.equal(measured.latencies.length, measured.ops * 3);
  // Only a burst that ends after the window can have echoes outside it.
  assert.ok(measured.messages >= measured.ops * 3 && measured.messages <= measured.ops * 3 + 2);
  assert.ok(measured.busy > 0 && measured.busy < 200, `busy ${measured.busy}`);
});

/**
 * A ValidationBench server that answers as Echo.Unary and Echo.ClientStream do, for every rule
 * set's methods: it records the method and the decoded request of each message it receives. It
 * does not check rules.
 */
function validationServer() {
  const received = [];
  const handler = async (stream) => {
    const { method } = await stream.readRequest();
    let message = "";
    let count = 0;
    for (let request; (request = await stream.readMessage(BenchRequestSchema)) !== null; count++) {
      received.push({ method, request });
      message += request.message;
    }
    const index = method.endsWith("Unary") ? 0 : count;
    await stream.writeMessage(EchoResponseSchema, { message, index });
    await stream.writeStatus();
    await stream.finish();
    await stream.stopSending();
  };
  return { received, handler };
}

/**
 * Runs one operation of each validation scenario on a ValidationBench client of the rule set,
 * against a server that records what it receives; resolves with what the server received and the
 * messages the operations moved.
 */
async function runValidationScenarios(
  validation,
  clientValidation,
  { message = "x".repeat(8) } = {},
) {
  const server = validationServer();
  const client = validationClient(fakeTransport(server.handler), clientValidation);
  const operations = validationOperations(client, validation, {});
  const moved = {};
  for (const [scenario, count] of [
    ["validation-unary", 1],
    ["validation-client-stream", 3],
  ]) {
    const operation = operations[scenario]({ next: () => message }, count);
    let moves = 0;
    const carried = await operation.run(() => moves++);
    operation.close();
    moved[scenario] = { carried, moves };
  }
  return { received: server.received, moved };
}

test("the validation scenarios call the rule set's ValidationBench methods and count as unary and client-stream", async () => {
  const bytes = [];
  for (const [validation, unary, clientStream] of [
    ["none", "Unary", "ClientStream"],
    ["standard", "StandardUnary", "StandardClientStream"],
    ["cel", "CelUnary", "CelClientStream"],
  ]) {
    const { received, moved } = await runValidationScenarios(validation, "off");
    const service = "/trevrpc.interop.v1.ValidationBench/";
    assert.deepEqual(
      received.map(({ method }) => method.replace(service, "")),
      [unary, ...Array.from({ length: 3 }, () => clientStream)],
    );
    // A unary call carries its request; a client-stream call each request as it is sent.
    assert.deepEqual(moved, {
      "validation-unary": { carried: 1, moves: 0 },
      "validation-client-stream": { carried: 3, moves: 3 },
    });
    // The request around the payload is the same in every rule set, whatever the method's type.
    for (const { request } of received) {
      assert.equal(request.message, "xxxxxxxx");
      bytes.push(Buffer.from(toBinary(BenchRequestSchema, request)).toString("hex"));
    }
  }
  assert.equal(new Set(bytes).size, 1);
  const request = Object.fromEntries(
    Object.entries(benchRequest("m")).map(([key, value]) => [key, String(value)]),
  );
  assert.deepEqual(request, {
    requestId: "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20",
    email: "alice@example.com",
    region: "eu-west-1",
    quantity: "3",
    tags: "checkout,mobile,beta",
    startMs: "1790000000000",
    endMs: "1790000060000",
    message: "m",
  });
});

test("the validation scenarios fail a response that does not answer as Echo does", async () => {
  // A server that answers every call with a response of another length and another count.
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    while ((await stream.readMessage(BenchRequestSchema)) !== null) {
      // Reads the requests.
    }
    await stream.writeMessage(EchoResponseSchema, { message: "short", index: 7 });
    await stream.writeStatus();
    await stream.finish();
  });
  const operations = validationOperations(validationClient(transport, "off"), "standard", {});
  await assert.rejects(
    operations["validation-unary"]({ next: () => "x".repeat(8) }).run(() => {}),
    /response has 5 bytes, want 8/,
  );
  await assert.rejects(
    operations["validation-client-stream"]({ next: () => "x".repeat(8) }, 2).run(() => {}),
    /received 7 responses, want 2/,
  );
});

test("--client-validation on checks each request against the rule set's rules before it is sent", async () => {
  // The message rule of StandardBenchRequest and CelBenchRequest is max_len 1 MiB; BenchRequest has
  // no rules, so none runs unchecked, and so does every rule set with off.
  const large = "x".repeat(1024 * 1024 + 1);
  for (const validation of ["standard", "cel"]) {
    const server = validationServer();
    const client = validationClient(fakeTransport(server.handler), "on");
    const operations = validationOperations(client, validation, {});
    for (const [scenario, count] of [
      ["validation-unary", 1],
      ["validation-client-stream", 2],
    ]) {
      await assert.rejects(
        operations[scenario]({ next: () => large }, count).run(() => {}),
        (error) => {
          assert.ok(error instanceof TrevRpcError, `${error}`);
          assert.equal(error.code, Code.InvalidArgument);
          const [detail] = error.findDetails(ViolationsSchema);
          assert.deepEqual(
            detail.violations.map((violation) => violation.ruleId),
            ["string.max_len"],
            validation,
          );
          return true;
        },
        `${validation} ${scenario}`,
      );
    }
    // Nothing was sent, and the requests that keep the rules go through.
    assert.deepEqual(server.received, []);
    const ok = await runValidationScenarios(validation, "on");
    assert.equal(ok.received.length, 4);
  }

  for (const [validation, clientValidation] of [
    ["none", "on"],
    ["none", "off"],
    ["standard", "off"],
    ["cel", "off"],
  ]) {
    const server = validationServer();
    const operations = validationOperations(
      validationClient(fakeTransport(server.handler), clientValidation),
      validation,
      {},
    );
    const operation = operations["validation-unary"]({ next: () => large });
    assert.equal(await operation.run(() => {}), 1, `${validation} ${clientValidation}`);
    assert.equal(server.received.length, 1);
  }
});

test("--client-validation on checks the CEL rules of CelBenchRequest, and not StandardBenchRequest's", async () => {
  const rejected = async (client, method, request) => {
    try {
      await client[method](request);
    } catch (error) {
      return error
        .findDetails(ViolationsSchema)
        .flatMap(({ violations }) => violations.map((violation) => violation.ruleId));
    }
    return [];
  };
  const server = validationServer();
  const client = validationClient(fakeTransport(server.handler), "on");
  const ordered = { ...benchRequest("m"), endMs: 1n };
  const repeated = { ...benchRequest("m"), tags: ["eu-west-1"] };
  const unknown = { ...benchRequest("m"), region: "mars" };
  assert.deepEqual(await rejected(client, "celUnary", ordered), ["window.ordered"]);
  assert.deepEqual(await rejected(client, "celUnary", repeated), ["tags.not_region"]);
  assert.deepEqual(await rejected(client, "celUnary", unknown), ["string.in"]);
  assert.deepEqual(await rejected(client, "standardUnary", ordered), []);
  assert.deepEqual(await rejected(client, "standardUnary", repeated), []);
  assert.deepEqual(await rejected(client, "standardUnary", unknown), ["string.in"]);
  assert.deepEqual(await rejected(client, "unary", unknown), []);
  assert.deepEqual(
    server.received.map(({ method }) => method.split("/").pop()),
    ["StandardUnary", "StandardUnary", "Unary"],
  );
});

/** A call the server started at origin microseconds, whose frames arrived 100 µs after they were due. */
function liveCall(origin, indices, { rate = 100, ended } = {}) {
  return {
    began: origin,
    ended,
    arrivals: indices.map((index) => {
      const due = origin + Math.round((index * 1e6) / rate);
      return [due + 100, due, index];
    }),
  };
}

test("staleness is the age of the newest frame at every millisecond of the window", () => {
  const window = 1_000_000;
  const arrivals = [
    // Before the window: the first sample starts from it.
    [window - 500, window - 1000],
    [window + 2500, window + 2000],
    // An older frame that arrives later changes nothing.
    [window + 2600, window + 1000],
  ];
  assert.deepEqual(
    stalenessSamples(arrivals, window, window + 5000),
    [1000, 2000, 3000, 1000, 2000],
  );
  // The order the arrivals come in does not matter.
  assert.deepEqual(
    stalenessSamples([...arrivals].reverse(), window, window + 5000),
    [1000, 2000, 3000, 1000, 2000],
  );
});

test("an instant before the first arrival has no staleness sample", () => {
  const window = 1_000_000;
  assert.deepEqual(
    stalenessSamples([[window + 2500, window + 2000]], window, window + 5000),
    [1000, 2000],
  );
  assert.deepEqual(stalenessSamples([], window, window + 5000), []);
});

test("a frame that arrives at the instant counts, and the end of the window does not", () => {
  assert.deepEqual(stalenessSamples([[1000, 1000]], 0, 3000), [0, 1000]);
  assert.deepEqual(stalenessSamples([[0, 0]], 0, 2000), [0, 1000]);
  assert.deepEqual(stalenessSamples([[0, 0]], 0, 2001), [0, 1000, 2000]);
});

test("the frames lost are those due inside the window that never arrived", () => {
  const window = 1_000_000;
  const end = window + 100_000;
  // Frames are due every 10 ms from 25 ms before the window: 3 to 12 are due inside its 100 ms.
  assert.equal(
    framesLost(liveCall(window - 25_000, [0, 1, 2, 3, 4, 5, 8, 9]), 100, window, end),
    5,
  );
  // A call that ended early is held to the frames due before it ended: 3 to 7 here.
  assert.equal(
    framesLost(liveCall(window - 25_000, [3, 4, 5], { ended: window + 50_000 }), 100, window, end),
    2,
  );
  // A call that received nothing lost every frame due in the window.
  assert.equal(framesLost({ began: window - 25_000, arrivals: [] }, 100, window, end), 10);
  // A call that ended before the window lost nothing in it.
  assert.equal(framesLost(liveCall(0, [0, 2], { ended: 500_000 }), 100, window, end), 0);
  // A frame that arrived late, after the window, arrived.
  const late = liveCall(window, [0, 1, 2]);
  late.arrivals[2] = [window + 900_000, window + 20_000, 2];
  assert.equal(framesLost(late, 100, window, window + 30_000), 0);
  // A fractional rate: one frame every 400 ms, 0, 1 and 2 due at 0, 0.4 and 0.8 s.
  assert.equal(
    framesLost(liveCall(window, [0, 2], { rate: 2.5 }), 2.5, window, window + 1_000_000),
    1,
  );
});

test("staleness follows the newest frame across a worker's calls", () => {
  const window = 1_000_000;
  const first = liveCall(window - 5000, [0], { ended: window + 1500 });
  const second = liveCall(window + 1000, [0, 1]);
  const measured = measureCalls([first, second], 100, window, window + 4000);
  // The first call's frame is due at window - 5000 and arrives 100 µs later; the second call's
  // are due at window + 1000 and + 11000, and arrive 100 µs after that.
  assert.deepEqual(measured.samples, [5000, 6000, 1000, 2000]);
  assert.deepEqual(measured.arrived, [window + 1100]);
  // Only the arrivals inside the window count.
  assert.deepEqual(
    measureCalls([liveCall(0, [0, 1, 2, 3])], 100, 10_000, 30_000).arrived,
    [10_100, 20_100],
  );
});

const LiveOrigin = 1_700_000_000_000;

/**
 * A clock of milliseconds that only the frames advance, and a timer that runs its callbacks when
 * the test says the window's end has come.
 */
function liveClock() {
  const timers = new Set();
  const clock = {
    time: 0,
    delays: [],
    now: () => clock.time,
    timer: (callback, delayMs) => {
      clock.delays.push(delayMs);
      const timer = { callback };
      timers.add(timer);
      return () => timers.delete(timer);
    },
    fire() {
      for (const timer of timers) {
        timers.delete(timer);
        timer.callback();
      }
    },
  };
  return clock;
}

/**
 * A worker's call: the frames of script, each as [clock time in ms, index, due in µs since the
 * window's start], then `error` thrown at `failAt` ms, or a wait for the call to be cancelled
 * (resolves drained once it waits). The window starts at LiveOrigin ms on the clock.
 */
function liveSource(
  clock,
  script,
  { error, failAt, size = 4, sizeOf = () => size, rejectOnAbort = false } = {},
) {
  let drain;
  const drained = new Promise((resolve) => (drain = resolve));
  const open = async function* (signal) {
    for (const [at, index, due] of script) {
      await Promise.resolve();
      clock.time = at;
      yield {
        index: BigInt(index),
        dueUnixUs: BigInt(LiveOrigin * 1000 + due),
        payload: new Uint8Array(sizeOf(index)),
      };
    }
    if (error !== undefined) {
      clock.time = failAt;
      throw error;
    }
    await new Promise((resolve, reject) => {
      drain();
      signal.addEventListener("abort", () => (rejectOnAbort ? reject(signal.reason) : resolve()), {
        once: true,
      });
    });
  };
  return { open, drained };
}

test("a live worker keeps one call for the window, and a failed call counts an error", async () => {
  const clock = liveClock();
  // A 50 ms window at 100 frames per second. The first call loses frame 1 and fails at 30 ms; the
  // second starts at once, and its frames are due 1 ms and 11 ms after it began.
  const first = liveSource(
    clock,
    [
      [0.3, 0, 0],
      [21, 2, 20_000],
    ],
    { error: new Error("reset"), failAt: 30 },
  );
  const second = liveSource(clock, [
    [31.4, 0, 31_000],
    [41.1, 1, 41_000],
  ]);
  const sources = [first, second];
  const errors = [];
  const run = measureLive({
    workers: [(signal) => sources.shift().open(signal)],
    size: 4,
    rate: 100,
    start: 0,
    end: 50,
    now: clock.now,
    timeOrigin: LiveOrigin,
    slowUs: 10_000,
    timelineMs: 25,
    backoffMs: 0,
    timer: clock.timer,
    onError: (error) => errors.push(error.message),
  });
  await second.drained;
  // Each call stays open 500 ms past the window's end, so that the frames due at its end can still
  // arrive; the second call started at 30 ms.
  assert.deepEqual(clock.delays, [550, 520]);
  clock.time = 550;
  clock.fire();
  const measured = await run;

  assert.deepEqual(errors, ["reset"]);
  assert.equal(measured.errors, 1);
  assert.equal(measured.messages, 4);
  assert.equal(measured.ops, 4);
  // Frame 1 of the first call never arrived.
  assert.equal(measured.lost, 1);
  // Nothing has arrived at the first millisecond, so the samples start at the second. The
  // staleness grows to 20 ms until frame 2 arrives, and again over the second call's first frame.
  const { latencies } = measured;
  assert.equal(latencies.length, 49);
  assert.equal(latencies[0], 1000);
  assert.equal(latencies[19], 20_000);
  assert.equal(latencies[20], 1000);
  assert.equal(latencies[30], 11_000);
  assert.equal(latencies[31], 1000);
  assert.equal(latencies[48], 8000);
  assert.equal(measured.slow, latencies.filter((latency) => latency > 10_000).length);
  assert.deepEqual(measured.timeline, {
    start_unix_us: LiveOrigin * 1000,
    bucket_ms: 25,
    msgs: [2, 2],
  });
  assert.equal(sources.length, 0);
});

test("a frame due inside the window that arrives while the call drains is not lost", async () => {
  const clock = liveClock();
  // Frames are due every 10 ms from the start of the window, which is 50 ms long: the last, due at
  // 40 ms, arrives at 52 ms. Frame 5 is due at the window's end, not inside it, and never arrives.
  const source = liveSource(clock, [
    [1, 0, 0],
    [11, 1, 10_000],
    [21, 2, 20_000],
    [31, 3, 30_000],
    [52, 4, 40_000],
  ]);
  const run = measureLive({
    workers: [source.open],
    size: 4,
    rate: 100,
    start: 0,
    end: 50,
    now: clock.now,
    timeOrigin: LiveOrigin,
    timer: clock.timer,
  });
  await source.drained;
  clock.time = 550;
  clock.fire();
  const measured = await run;
  assert.equal(measured.lost, 0);
  // The frame that arrived at 52 ms is after the window.
  assert.equal(measured.messages, 4);
});

test("a worker's frames still queued when its call is cancelled are lost", async () => {
  const clock = liveClock();
  // Frames 0 and 1 arrive; frames 2 to 4 are due inside the 50 ms window and never do, with no
  // later frame to show the gap.
  const source = liveSource(clock, [
    [1, 0, 0],
    [11, 1, 10_000],
  ]);
  const run = measureLive({
    workers: [source.open],
    size: 4,
    rate: 100,
    start: 0,
    end: 50,
    now: clock.now,
    timeOrigin: LiveOrigin,
    timer: clock.timer,
  });
  await source.drained;
  clock.time = 550;
  clock.fire();
  assert.equal((await run).lost, 3);
});

test("the end of the window cancelling a call is not an error, however the call ends", async () => {
  for (const rejectOnAbort of [false, true]) {
    const clock = liveClock();
    const source = liveSource(clock, [[1, 0, 0]], { rejectOnAbort });
    const errors = [];
    const run = measureLive({
      workers: [source.open, source.open],
      size: 4,
      rate: 100,
      start: 0,
      end: 5,
      now: clock.now,
      timeOrigin: LiveOrigin,
      timer: clock.timer,
      onError: (error) => errors.push(error),
    });
    await source.drained;
    clock.time = 505;
    clock.fire();
    const measured = await run;
    assert.deepEqual(errors, []);
    assert.equal(measured.errors, 0);
    assert.equal(measured.messages, 2);
    assert.equal("slow" in measured || "timeline" in measured, false);
  }
});

test("a frame of the wrong size and a call that ends by itself fail the call", async () => {
  const clock = liveClock();
  const wrongSize = liveSource(clock, [[1, 0, 0]], { size: 3 });
  const ended = { open: async function* () {} };
  const good = liveSource(clock, [[2, 0, 1000]]);
  const sources = [wrongSize, ended, good];
  const errors = [];
  const run = measureLive({
    workers: [(signal) => sources.shift().open(signal)],
    size: 4,
    rate: 100,
    start: 0,
    end: 5,
    now: clock.now,
    timeOrigin: LiveOrigin,
    backoffMs: 0,
    timer: clock.timer,
    onError: (error) => errors.push(error.message),
  });
  await good.drained;
  clock.time = 505;
  clock.fire();
  const measured = await run;

  // Only the first failure is reported, and both count.
  assert.deepEqual(errors, ["frame has 3 bytes, want 4"]);
  assert.equal(measured.errors, 2);
  assert.equal(measured.messages, 1);
});

test("the result line of a live scenario counts frames as operations, and has the frames lost", () => {
  const input = {
    scenario: "live-droppable",
    transport: "webtransport",
    rate: 60,
    size: 102_400,
    metadataSize: 0,
    concurrency: 1,
    duration: 2,
    payload: "repeat",
    compression: "none",
  };
  const result = summarize(input, {
    latencies: [1000, 2000, 50_000, 60_000],
    messages: 7,
    ops: 7,
    errors: 0,
    lost: 2,
    slow: 2,
  });
  assert.equal(result.ops, 7);
  assert.equal(result.msgs, 7);
  assert.equal(result.ops_per_sec, 3.5);
  assert.equal(result.lost, 2);
  assert.equal(result.slow, 2);
  assert.deepEqual(result.latency_us, { p50: 2000, p90: 60_000, p99: 60_000, p999: 60_000 });
  assert.equal(result.rate, 60);
  assert.equal("wire_bytes_per_msg" in result, false);
  // Only the live scenarios echo the rate here.
  assert.equal(
    "rate" in
      summarize(
        { ...input, scenario: "unary", rate: 60 },
        { latencies: [1], messages: 1, errors: 0 },
      ),
    false,
  );
  assert.throws(
    () => summarize(input, { latencies: [], messages: 0, ops: 0, errors: 1 }),
    /no operation completed/,
  );
});

/** A frame's arrival, [arrivedUs, dueUs, index]; the frames are due 10 ms apart, from 0. */
const frameAt = (index, arrivedMs) => [arrivedMs * 1000, index * 10_000, index];

test("a video frame counts once every frame it depends on has arrived", () => {
  // Groups of 4: keyframes at 0 and 4, layer 0 deltas at 2 and 6, layer 1 deltas at 1, 3, 5 and 7.
  const arrivals = [
    // Frame 2 arrives before the keyframe it depends on: decodable when the keyframe arrives at
    // 5 ms, and so is frame 3, which depends on 2.
    frameAt(3, 4),
    frameAt(2, 4),
    frameAt(0, 5),
    frameAt(1, 6),
    // Frame 6 depends on 4, which never arrives: neither 6 nor 7 counts, nor does 5.
    frameAt(5, 7),
    frameAt(6, 8),
    frameAt(7, 9),
  ];
  assert.deepEqual(
    decodable(arrivals, 4).map(([at, , index]) => [index, at / 1000]),
    [
      [3, 5],
      [2, 5],
      [0, 5],
      [1, 6],
    ],
  );
  // A layer 1 frame does not hold up the layer 0 frames after it: frame 2 is decodable without
  // frame 1, and frame 3 needs 2 but not 1.
  assert.deepEqual(
    decodable([frameAt(0, 1), frameAt(2, 3), frameAt(3, 4)], 4).map(([at, , index]) => [
      index,
      at / 1000,
    ]),
    [
      [0, 1],
      [2, 3],
      [3, 4],
    ],
  );
  // A layer 0 frame arriving late holds back the layer 0 and layer 1 frames after it only.
  assert.deepEqual(
    decodable([frameAt(0, 1), frameAt(2, 9), frameAt(1, 2), frameAt(3, 3)], 4).map(
      ([at, , index]) => [index, at / 1000],
    ),
    [
      [0, 1],
      [1, 2],
      [2, 9],
      [3, 9],
    ],
  );
  // Without a group, every frame stands on its own.
  assert.equal(decodable(arrivals, 1).length, arrivals.length);
});

test("a video call's frames of the same index in another call have a group of their own", () => {
  const first = { began: 0, ended: undefined, arrivals: [frameAt(2, 3), frameAt(3, 4)] };
  const second = { began: 0, ended: undefined, arrivals: [frameAt(0, 5), frameAt(2, 6)] };
  const measured = measureCalls([first, second], 100, 0, 20_000, 4);
  // The first call's frames depend on a keyframe that never arrived.
  assert.deepEqual(measured.arrived, [5000, 6000]);
  // Keyframe 0 of the first call never arrived: it counts until the cutoff, the window's end.
  assert.deepEqual(measured.keyframes, [20_000, 5000]);
  assert.equal(measured.keyframesLost, 1);
});

test("a video call's frames count, and are lost, as they could be decoded", () => {
  const window = 1_000_000;
  const origin = window - 5000;
  // Frames are due 10 ms apart in groups of 4, and the window holds frames 1 to 10.
  const arrivals = [0, 1, 2, 3, 5, 6, 7, 8].map((index) => {
    const due = origin + index * 10_000;
    return [due + 100, due, index];
  });
  const call = { began: origin, ended: undefined, arrivals };
  const measured = measureCalls([call], 100, window, window + 100_000, 4);
  // The keyframe at 4 never arrived, so frames 5 to 7 cannot be decoded, and frames 9 and 10 never
  // arrived: of frames 1 to 10, only 1 to 3 and 8 count.
  assert.equal(measured.arrived.length, 4);
  assert.equal(measured.lost, 6);
  // Keyframes 4 and 8 are due in the window: 4 never arrived, due at 35 ms of the window.
  assert.deepEqual(measured.keyframes, [65_000, 100]);
  assert.equal(measured.keyframesLost, 1);
});

test("keyframes count the keyframes due inside the window, arrived or not", () => {
  const ms = 1000;
  // Groups of three frames at 100 frames a second, in a window of 100 ms. The first call's frames
  // 2 to 6 are due in the window while it ran: keyframe 3 arrived 10 ms after it was due, and
  // keyframe 6 never did, so it counts until the call failed at 45 ms, 5 ms after it was due. Its
  // keyframe 12 arrived but was due after the window. The second call's frames 0 to 4 are due in
  // the window: keyframe 0 arrived 5 ms after it was due, and keyframe 3, due at 80 ms, never did,
  // so it counts until the cutoff at 130 ms. The third call started after the window.
  const first = (index) => [index * 10 * ms - 10 * ms, index * 10 * ms - 20 * ms, index];
  const second = (index) => [index * 10 * ms + 55 * ms, index * 10 * ms + 50 * ms, index];
  const calls = [
    { began: -20 * ms, ended: 45 * ms, arrivals: [1, 3, 4, 5, 12].map(first) },
    { began: 50 * ms, ended: undefined, arrivals: [0, 1, 2].map(second) },
    { began: 150 * ms, ended: undefined, arrivals: [[151 * ms, 150 * ms, 0]] },
  ];
  const measured = measureCalls(calls, 100, 0, 100 * ms, 3, 130 * ms);
  assert.deepEqual(measured.keyframes, [10 * ms, 5 * ms, 5 * ms, 50 * ms]);
  assert.equal(measured.keyframesLost, 2);
});

test("the video scenarios ask for a keyframe a second, four times as large", () => {
  const request = (scenario) => liveRequest({ scenario, size: 16_384, rate: 60 });
  assert.deepEqual(request("live-video"), {
    size: 16_384,
    rate: 60,
    gop: 60,
    keyframeSize: 65_536,
    shed: LiveShed.KEYFRAMES,
  });
  assert.deepEqual(request("live-video-layers"), {
    size: 16_384,
    rate: 60,
    gop: 60,
    keyframeSize: 65_536,
    shed: LiveShed.LAYERS,
  });
  assert.deepEqual(request("live-video-urgent"), {
    size: 16_384,
    rate: 60,
    gop: 60,
    keyframeSize: 65_536,
    shed: LiveShed.LAYERS,
    keyframeUrgency: 0,
  });
  // The other live scenarios' frames stand on their own.
  assert.deepEqual(request("live-droppable"), { size: 16_384, rate: 60 });
  assert.deepEqual(request("live"), { size: 16_384, rate: 60 });
  assert.equal(videoGop(0.5), 1);
  assert.equal(videoGop(59.5), 60);
  assert.equal(
    meanFrameSize({ scenario: "live-video", size: 16_384, rate: 60 }),
    (16_384 * 63) / 60,
  );
  assert.equal(meanFrameSize({ scenario: "live-droppable", size: 16_384, rate: 60 }), 16_384);
  assert.equal(liveFrameSize({ size: 3, gop: 2, keyframeSize: 8 }, 4), 8);
  assert.equal(liveFrameSize({ size: 3, gop: 2, keyframeSize: 8 }, 5), 3);
  assert.equal(liveFrameSize({ size: 3, keyframeSize: 8 }, 0), 3);
});

test("a video worker checks each frame's size by its place in the group, and counts decodable frames", async () => {
  const clock = liveClock();
  // Groups of 2: keyframes of 8 bytes at 0 and 2, delta frames of 4 at 1 and 3. Frame 3 is the
  // wrong size for a delta frame, which fails the call.
  const source = liveSource(
    clock,
    [
      [1, 0, 0],
      [11, 1, 10_000],
    ],
    { sizeOf: (index) => (index % 2 === 0 ? 8 : 4) },
  );
  const bad = liveSource(clock, [[2, 0, 0]], { sizeOf: () => 4 });
  const sources = [bad, source];
  const errors = [];
  const run = measureLive({
    workers: [(signal) => sources.shift().open(signal)],
    size: 4,
    rate: 100,
    gop: 2,
    keyframeSize: 8,
    start: 0,
    end: 50,
    now: clock.now,
    timeOrigin: LiveOrigin,
    backoffMs: 0,
    timer: clock.timer,
    onError: (error) => errors.push(error.message),
  });
  await source.drained;
  clock.time = 550;
  clock.fire();
  const measured = await run;
  assert.deepEqual(errors, ["frame has 4 bytes, want 8"]);
  assert.equal(measured.errors, 1);
  assert.equal(measured.messages, 2);
  // The failed call owed keyframe 0, due at the start and counted until it failed at 2 ms. The
  // second call's keyframe 0 arrived at 1 ms; its keyframes 2 and 4, due at 20 and 40 ms, never
  // did, and count until the call was cancelled, at 550 ms: the window's end and the drain.
  assert.deepEqual(measured.keyframes, [2000, 1000, 530_000, 510_000]);
  assert.equal(measured.keyframesLost, 3);
});

test("the result line of a video scenario has keyframe_us and the mean frame's bytes", () => {
  const input = {
    scenario: "live-video-layers",
    transport: "webtransport",
    rate: 20,
    size: 1000,
    metadataSize: 0,
    concurrency: 1,
    duration: 1,
    payload: "repeat",
    compression: "none",
  };
  const result = summarize(input, {
    latencies: [1000, 2000],
    messages: 10,
    ops: 10,
    errors: 0,
    keyframes: [5000, 3000, 9000],
    keyframesLost: 1,
  });
  assert.deepEqual(result.keyframe_us, { p50: 5000, p90: 9000, p99: 9000, p999: 9000 });
  assert.equal(result.keyframes, 3);
  assert.equal(result.keyframes_lost, 1);
  // A group of 20 frames, one four times as large.
  assert.equal(result.bytes_per_sec, 10 * 1000 * (23 / 20));
  // No percentiles when no keyframe was due in the window, but the counts are there.
  const none = summarize(input, { latencies: [1], messages: 1, errors: 0 });
  assert.equal("keyframe_us" in none, false);
  assert.equal(none.keyframes, 0);
  assert.equal(none.keyframes_lost, 0);
  const plain = summarize(
    { ...input, scenario: "live-droppable" },
    { latencies: [1], messages: 1, errors: 0, keyframes: [1] },
  );
  assert.equal("keyframe_us" in plain, false);
  assert.equal("keyframes" in plain, false);
  assert.equal("keyframes_lost" in plain, false);
  assert.equal(plain.bytes_per_sec, 1000);
});

test("records messages are bench/payload.py's, byte for byte", () => {
  // GOLDEN_SHA256 of bench/payload.py: worker 0's messages of these sizes, in turn.
  const records = new Records(0);
  const digest = createHash("sha256");
  for (const size of [64, 256, 1024, 4096]) {
    digest.update(records.message(size));
  }
  assert.equal(
    digest.digest("hex"),
    "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98",
  );

  // Each worker has its own messages; each message starts a new record.
  const first = newPayload("records", 300, 0);
  const second = newPayload("records", 300, 1);
  const message = first.next();
  assert.equal(message.length, 300);
  assert.notEqual(message, second.next());
  assert.match(first.next(), /^\{"ts":/);
  assert.equal(newPayload("repeat", 3, 0).next(), "xxx");
});

test("percentiles are nearest-rank", () => {
  assert.equal(percentile(Float64Array.of(7), 0.5), 7);
  assert.equal(percentile(Float64Array.of(1, 2, 3, 4), 0.5), 2);
  assert.equal(percentile(Float64Array.of(1, 2, 3, 4), 0.99), 4);
});

test("the bench command validates its arguments before launching a browser", async () => {
  const webtransport = [
    "--browser",
    "chromium",
    "--transport",
    "webtransport",
    "--url",
    "https://127.0.0.1:4433/trevrpc",
    "--cert-hash",
    "ab".repeat(32),
  ];
  const connect = (lane, ...rest) => [
    "--browser",
    "chromium",
    "--transport",
    lane,
    "--url",
    "https://127.0.0.1:4433",
    ...rest,
  ];

  const parsed = await parseBenchArguments(webtransport);
  assert.equal(parsed.browser.name, "chromium");
  assert.deepEqual(
    parsed.certHash,
    Array.from({ length: 32 }, () => 0xab),
  );
  assert.equal(parsed.dictionary, undefined);
  assert.equal(parsed.duration, 5);
  assert.equal(parsed.rate, 100);
  assert.equal(parsed.pause, 1);
  assert.equal(parsed.slowUs, 0);
  assert.equal(parsed.timelineMs, 0);
  const measuring = await parseBenchArguments([
    ...webtransport,
    "--slow-us",
    "200000",
    "--timeline-ms",
    "50",
  ]);
  assert.equal(measuring.slowUs, 200000);
  assert.equal(measuring.timelineMs, 50);
  // The live scenarios run over the TrevRPC lanes, at a rate of frames per second.
  for (const scenario of [
    "live",
    "live-droppable",
    "live-video",
    "live-video-layers",
    "live-video-urgent",
  ]) {
    for (const lane of [
      webtransport,
      webtransport.map((v) => (v === "webtransport" ? "websocket" : v)),
    ]) {
      const live = await parseBenchArguments([...lane, "--scenario", scenario, "--rate", "60.5"]);
      assert.equal(live.scenario, scenario);
      assert.equal(live.rate, 60.5);
    }
  }

  // A video scenario's keyframes are four times --size, up to 4 MiB; the other live ones take any.
  const video = await parseBenchArguments([
    ...webtransport,
    "--scenario",
    "live-video",
    "--size",
    "1048576",
  ]);
  assert.equal(video.size, 1048576);

  // burst-stream runs over the TrevRPC lanes, which leave --pause open to 0 and to fractions.
  for (const lane of [
    webtransport,
    webtransport.map((v) => (v === "webtransport" ? "websocket" : v)),
  ]) {
    for (const [pause, want] of [
      ["0", 0],
      ["0.25", 0.25],
    ]) {
      const burst = await parseBenchArguments([
        ...lane,
        "--scenario",
        "burst-stream",
        "--pause",
        pause,
        "--messages",
        "10",
      ]);
      assert.equal(burst.scenario, "burst-stream");
      assert.equal(burst.pause, want);
      assert.equal(burst.messages, 10);
    }
  }

  // The validation scenarios run over the TrevRPC lanes, with a rule set and, with the page
  // checking requests, --client-validation on; every other scenario takes only the defaults.
  const defaults = await parseBenchArguments(webtransport);
  assert.equal(defaults.validation, "none");
  assert.equal(defaults.clientValidation, "off");
  for (const lane of [
    webtransport,
    webtransport.map((v) => (v === "webtransport" ? "websocket" : v)),
  ]) {
    for (const scenario of ["validation-unary", "validation-client-stream"]) {
      const plain = await parseBenchArguments([...lane, "--scenario", scenario]);
      assert.equal(plain.scenario, scenario);
      assert.equal(plain.validation, "none");
      assert.equal(plain.clientValidation, "off");
      for (const validation of ["none", "standard", "cel"]) {
        for (const clientValidation of ["off", "on"]) {
          const checked = await parseBenchArguments([
            ...lane,
            "--scenario",
            scenario,
            "--validation",
            validation,
            "--client-validation",
            clientValidation,
          ]);
          assert.equal(checked.validation, validation);
          assert.equal(checked.clientValidation, clientValidation);
        }
      }
    }
  }
  // Explicit defaults are accepted with any scenario.
  const explicit = await parseBenchArguments([
    ...webtransport,
    "--validation",
    "none",
    "--client-validation",
    "off",
  ]);
  assert.equal(explicit.scenario, "unary");

  // The message pins the check each case fails; cases with the same message fail different parts
  // of its condition.
  for (const [bad, message] of [
    [[], /^--browser must be/],
    [[...webtransport, "--unknown"], /Unknown option '--unknown'/],
    [webtransport.map((value) => (value === "chromium" ? "safari" : value)), /^--browser must be/],
    [webtransport.map((value) => (value === "webtransport" ? "quic" : value)), /^--transport must/],
    [webtransport.filter((value, i) => i < 6), /^--cert-hash must be/],
    [
      webtransport.map((value) =>
        value === "https://127.0.0.1:4433/trevrpc" ? "/trevrpc" : value,
      ),
      /^--url must be/,
    ],
    [[...webtransport, "--scenario", "unreliable-paced"], /^the webtransport lane runs/],
    [[...webtransport, "--compression", "gzip"], /^--compression must be/],
    [[...webtransport, "--compression", "dictionary"], /^--dictionary goes with/],
    [[...webtransport, "--dictionary", "records.dict"], /^--dictionary goes with/],
    [
      [...webtransport, "--compression", "stream", "--scenario", "server-stream"],
      /^--compression stream runs/,
    ],
    [
      [...webtransport, "--compression", "dictionary", "--dictionary", "/nonexistent/records.dict"],
      /^--dictionary: ENOENT/,
    ],
    [[...webtransport, "--payload", "random"], /^--payload must be/],
    [
      [...webtransport, "--scenario", "live", "--payload", "records"],
      /^the live scenario runs --payload repeat only/,
    ],
    [
      [...webtransport, "--scenario", "live-video", "--payload", "records"],
      /^the live-video scenario runs --payload repeat only/,
    ],
    [
      [...webtransport, "--scenario", "live-video-layers", "--size", "1048577"],
      /^--size must be at most 1048576 for the live-video-layers scenario, whose keyframes are 4 times as large/,
    ],
    [
      [...webtransport, "--scenario", "live-video-urgent", "--compression", "stream"],
      /^--compression stream runs unary, client-stream, bidi/,
    ],
    [connect("connect-web", "--scenario", "live-video"), /^the connect-web lane runs/],
    [
      [...webtransport, "--scenario", "live-droppable", "--compression", "stream"],
      /^--compression stream runs unary, client-stream, bidi/,
    ],
    [
      [...webtransport, "--validation", "strict"],
      /^--validation must be one of none, standard, cel/,
    ],
    [
      [...webtransport, "--scenario", "validation-unary", "--client-validation", "yes"],
      /^--client-validation must be one of off, on/,
    ],
    [
      [...webtransport, "--validation", "standard"],
      /^--validation standard runs validation-unary, validation-client-stream/,
    ],
    [
      [...webtransport, "--scenario", "client-stream", "--validation", "cel"],
      /^--validation cel runs validation-unary/,
    ],
    [
      [...webtransport, "--scenario", "burst-stream", "--validation", "standard"],
      /^--validation standard runs validation-unary/,
    ],
    [
      [...webtransport, "--client-validation", "on"],
      /^--client-validation on runs validation-unary, validation-client-stream/,
    ],
    [
      [...webtransport, "--scenario", "live", "--client-validation", "on"],
      /^--client-validation on runs validation-unary/,
    ],
    [
      [...webtransport, "--scenario", "validation-unary", "--compression", "stream"],
      /^--compression stream runs unary, client-stream, bidi/,
    ],
    [connect("connect-web", "--scenario", "validation-unary"), /^the connect-web lane runs/],
    [connect("grpc-web", "--scenario", "validation-client-stream"), /^the grpc-web lane runs/],
    [connect("json", "--scenario", "validation-unary"), /^the json lane runs/],
    [connect("json-h3", "--scenario", "validation-client-stream"), /^the json-h3 lane runs/],
    [[...webtransport, "--pause=-1"], /^--pause must be between 0 and 86400 seconds/],
    [[...webtransport, "--pause", "Infinity"], /^--pause must be between 0 and 86400/],
    [[...webtransport, "--pause", "soon"], /^--pause must be between 0 and 86400/],
    [[...webtransport, "--pause", "86400.5"], /^--pause must be between 0 and 86400/],
    [
      [...webtransport, "--scenario", "burst-stream", "--compression", "stream"],
      /^--compression stream runs unary, client-stream, bidi/,
    ],
    [connect("connect-web", "--scenario", "burst-stream"), /^the connect-web lane runs/],
    [connect("grpc-web", "--scenario", "burst-stream"), /^the grpc-web lane runs/],
    [connect("json-h3", "--scenario", "burst-stream"), /^the json-h3 lane runs/],
    [connect("connect-web", "--scenario", "live"), /^the connect-web lane runs/],
    [connect("json", "--scenario", "live-droppable"), /^the json lane runs/],
    [[...webtransport, "--rate", "0"], /^--rate must be a positive number/],
    [[...webtransport, "--rate", "fast"], /^--rate must be a positive number/],
    [connect("connect-web", "--payload", "records", "--compression", "stream"), /not compress/],
    [[...webtransport, "--duration", "0"], /^--duration must be a positive/],
    // "--warmup -1" would fail as an ambiguous option before reaching the check.
    [[...webtransport, "--warmup=-1"], /^--warmup must be a non-negative/],
    [[...webtransport, "--size", "1.5"], /^--size must be an integer/],
    [[...webtransport, "--slow-us=-1"], /^--slow-us must be an integer of at least 0/],
    [[...webtransport, "--timeline-ms", "0.5"], /^--timeline-ms must be an integer of at least 0/],
    [[...webtransport, "--concurrency", "0"], /^--concurrency must be an integer of at least 1/],
    [connect("connect-web", "--scenario", "client-stream"), /^the connect-web lane runs/],
    [connect("connect-web-h3"), /^the connect-web-h3 lane needs --cert/],
    [
      connect("connect-web-h3", "--cert", "cert.pem").map((value) =>
        value === "chromium" ? "firefox" : value,
      ),
      /^firefox cannot be made to call over HTTP\/3/,
    ],
  ]) {
    await assert.rejects(parseBenchArguments(bad), { name: "UsageError", message }, bad.join(" "));
  }

  // The contract with bench/run.py: status 2, the usage on stderr, nothing on stdout.
  const result = spawnSync(process.execPath, [cli, "bench"], { encoding: "utf8" });
  assert.equal(result.status, 2);
  assert.match(result.stderr, /^trevrpc-interop-browser bench: --browser must be/);
  assert.match(result.stderr, /\nusage: trevrpc-interop-browser bench --browser/);
  assert.equal(result.stdout, "");
});

test("the bench page is browser-only and the interop page leaves connect-web out", async () => {
  // The bench page is minified, which may quote strings with backticks.
  const bench = await readFile(benchBundle, "utf8");
  assert.match(bench, /["'`]\/input["'`]/);
  assert.match(bench, /["'`]\/done["'`]/);
  assert.match(bench, /nextHopProtocol/);
  assert.match(bench, /trevrpc\.interop\.v1\.Echo/);
  // The page holds @trevrpc/protovalidate, for --client-validation, and the ValidationBench schema.
  assert.match(bench, /validateFunc/);
  assert.match(bench, /cannot be evaluated for an empty message/);
  assert.match(bench, /CelBenchRequest/);
  assert.doesNotMatch(bench, /from\s*["']node:|require\(["']node:|process\.binding/);
  assert.doesNotMatch(await readFile(pageBundle, "utf8"), /Connect-Protocol-Version/i);
});

/** A body that delivers chunks as they are, in turn. */
function chunkedBody(...chunks) {
  return new ReadableStream({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(new TextEncoder().encode(chunk));
      }
      controller.close();
    },
  });
}

test("JSON lines split across and within chunks parse in order", async () => {
  const lines = await Array.fromAsync(
    jsonLines(chunkedBody('{"index":0}\n{"ind', 'ex":1}\n{"index":2}\n{"index":3}')),
  );
  assert.deepEqual(lines, [{ index: 0 }, { index: 1 }, { index: 2 }, { index: 3 }]);
  await assert.rejects(Array.fromAsync(jsonLines(chunkedBody('{"index":'))), SyntaxError);
});

test("the JSON client posts JSON and reads JSON and newline-delimited JSON back", async (t) => {
  const requests = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) {
      body += chunk;
    }
    requests.push({
      url: req.url,
      type: req.headers["content-type"],
      pad: req.headers["bench-pad"],
    });
    const { message, count } = JSON.parse(body);
    if (req.url === "/json/unary") {
      res.end(JSON.stringify({ message, index: 0 }));
    } else if (req.url === "/json/server-stream") {
      for (let index = 0; index < count; index++) {
        res.write(`${JSON.stringify({ message, index })}\n`);
      }
      res.end();
    } else {
      res.writeHead(404).end("no such route");
    }
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  const client = createJsonClient(baseUrl);

  const message = '{"ts":"quoted"}';
  assert.equal(
    (await client.unary({ message }, { headers: { "bench-pad": "xx" } })).message,
    message,
  );
  const streamed = await Array.fromAsync(client.serverStream({ message, count: 3 }));
  assert.deepEqual(
    streamed.map((response) => response.index),
    [0, 1, 2],
  );
  assert.deepEqual(requests, [
    { url: "/json/unary", type: "application/json", pad: "xx" },
    { url: "/json/server-stream", type: "application/json", pad: undefined },
  ]);
  await assert.rejects(
    createJsonClient(`${baseUrl}/missing`).unary({ message }),
    /answered 404: no such route/,
  );
});
