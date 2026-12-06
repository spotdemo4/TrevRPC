// The load benchmark's browser client: runs one scenario of bench/README.md over one lane for a
// warmup and a measured window, and summarizes it as the native clients do. It only needs the web
// platform, so the measuring also runs under Node tests.
import { createClient as createConnectClient } from "@connectrpc/connect";
import { createConnectTransport, createGrpcWebTransport } from "@connectrpc/connect-web";

import { CompressedEcho } from "../build/interop/gen/compressed_pb.js";
import { CompressedEchoCodecs } from "../build/interop/gen/compressed_trevrpc.js";
import { Echo } from "../build/interop/gen/interop_pb.js";
import { EchoCodecs } from "../build/interop/gen/interop_trevrpc.js";
import { LiveBench } from "../build/interop/gen/live_bench_pb.js";
import { LiveBenchCodecs } from "../build/interop/gen/live_bench_trevrpc.js";
import { createClient } from "../src/index.js";
import { BenchLanes, Compressions, LiveScenarios } from "./bench-lanes.js";
import { interopCompression } from "./compression.js";
import { createJsonClient } from "./json-client.js";
import { connectLane } from "./lane.js";
import { measureCalls } from "./live.js";
import { newPayload } from "./records.js";

const ConnectTimeoutMs = 10_000;
/**
 * What the error of a run that could not connect starts with, which bench/run.py runs again, as it
 * does for the native clients: over a lossy link, one burst can hold a TCP handshake for seconds.
 */
const Unconnected = "could not connect";
/** How long operations still running at the end of the window get to finish, as natively. */
const GraceMs = 10_000;
/** How long a worker waits after a failed operation before the next. */
const ErrorBackoffMs = 1;
/**
 * How long a live call stays open past the end of the window, so that the frames due at its end
 * can still arrive.
 */
const LiveDrainMs = 500;
const PadKey = "bench-pad";

/**
 * Runs the benchmark that input describes: { transport (the lane), url, webSocketUrl, certHash,
 * scenario, size, metadataSize, concurrency, duration, warmup (seconds), messages, rate (the
 * frames per second of the live scenarios), payload, compression, dictionary (the trained
 * dictionary in base64, for the modes that use it), slowUs and timelineMs (0 leaves the result's
 * slow count and timeline out) }.
 * Resolves with the result line's fields. onError sees the first operation that fails. now is the
 * clock of the window, in milliseconds, and timeOrigin its zero by the wall clock, in milliseconds
 * since the Unix epoch.
 */
export async function runBench(
  input,
  { now = () => performance.now(), timeOrigin = performance.timeOrigin, onError = () => {} } = {},
) {
  const lane = BenchLanes[input.transport];
  const abort = new AbortController();
  const target = lane.transport
    ? await trevrpcTarget(input, abort.signal)
    : await fetchTarget(input, lane, abort.signal);
  try {
    const start = now() + input.warmup * 1000;
    const end = start + input.duration * 1000;
    const stop = setTimeout(
      () => abort.abort(new Error("the measured window ended")),
      end + GraceMs - now(),
    );
    const common = {
      start,
      end,
      now,
      timeOrigin,
      slowUs: input.slowUs,
      timelineMs: input.timelineMs,
      onError,
    };
    const measured = LiveScenarios.includes(input.scenario)
      ? await measureLive({
          ...common,
          workers: Array.from({ length: input.concurrency }, () =>
            target.frames(input.scenario, { size: input.size, rate: input.rate }),
          ),
          size: input.size,
          rate: input.rate,
        })
      : await measure({
          ...common,
          operations: Array.from({ length: input.concurrency }, (_, worker) =>
            target.operation(
              input.scenario,
              newPayload(input.payload, input.size, worker),
              input.messages,
            ),
          ),
        });
    clearTimeout(stop);
    return summarize(input, measured);
  } finally {
    abort.abort();
    target.close();
  }
}

/**
 * Runs each operation back to back on its own worker until end. An operation counts when it
 * finishes within [start, end), whenever it started: its latency in microseconds, or its failure.
 * onError sees the first failure. The messages of an operation that succeeds count when they
 * moved within [start, end), whenever it started or finished: run gets a function to call as each
 * message moves (a stream's response when it is received, a request when it is sent), and the
 * messages of an operation that calls it for none, which carries one message or learns how many
 * it delivered only when it ends, move when it finishes.
 *
 * With a positive slowUs, the result also has the slow count: how many of the counted operations
 * took longer than that many microseconds. With a positive timelineMs, it has the timeline: the
 * messages counted in each interval of that many milliseconds of [start, end), where they moved.
 * timeOrigin is the zero of now by the wall clock, in milliseconds since the Unix epoch, for the
 * timeline's start.
 */
export async function measure({
  operations,
  start,
  end,
  now,
  timeOrigin = 0,
  slowUs = 0,
  timelineMs = 0,
  backoffMs = ErrorBackoffMs,
  onError = () => {},
}) {
  const latencies = [];
  let slow = 0;
  const buckets =
    timelineMs > 0 ? Math.ceil(Math.round((end - start) * 1000) / 1000 / timelineMs) : 0;
  const timeline = Array.from({ length: buckets }, () => 0);
  let messages = 0;
  let errors = 0;
  let failed = false;
  const inside = (at) => at >= start && at < end;
  /** Counts carried messages that moved at the instant at, if the window holds it. */
  const count = (at, carried) => {
    if (!inside(at)) {
      return;
    }
    messages += carried;
    if (buckets > 0) {
      timeline[Math.min(Math.floor((at - start) / timelineMs), buckets - 1)] += carried;
    }
  };
  await Promise.all(
    operations.map(async (operation) => {
      // When each message of the running operation moved.
      const moments = [];
      const moved = () => {
        moments.push(now());
      };
      try {
        for (;;) {
          const began = now();
          if (began >= end) {
            return;
          }
          moments.length = 0;
          let carried;
          try {
            carried = await operation.run(moved);
          } catch (error) {
            if (!failed) {
              failed = true;
              onError(error);
            }
            if (inside(now())) {
              errors++;
            }
            await new Promise((resolve) => setTimeout(resolve, backoffMs));
            continue;
          }
          const finished = now();
          if (inside(finished)) {
            const latency = (finished - began) * 1000;
            latencies.push(latency);
            if (latency > slowUs) {
              slow++;
            }
          }
          if (moments.length > 0) {
            for (const at of moments) {
              count(at, 1);
            }
          } else {
            count(finished, carried);
          }
        }
      } finally {
        operation.close();
      }
    }),
  );
  return {
    latencies,
    messages,
    errors,
    ...(slowUs > 0 && { slow }),
    ...(timelineMs > 0 && {
      timeline: {
        start_unix_us: Math.round((timeOrigin + start) * 1000),
        bucket_ms: timelineMs,
        msgs: timeline,
      },
    }),
  };
}

/** Runs cancel after delayMs, unless the cancel function this returns runs first. */
function setTimer(callback, delayMs) {
  const timer = setTimeout(() => callback(), delayMs);
  return () => clearTimeout(timer);
}

/**
 * Runs the live scenarios (bench/README.md, "Live frames"): each worker makes one call for the
 * whole run, from the start of the warmup until LiveDrainMs after the end of [start, end), then
 * cancels it, and records
 * when each frame arrives by the wall clock and when it was due. A call that fails counts one
 * error inside the window, and the worker makes another. The staleness samples, the frames lost
 * and the timeline are computed after the run, from the recorded arrivals.
 *
 * Each of workers is a function that opens a call given its abort signal and returns, or resolves
 * with, its frames, { index, dueUnixUs (bigint microseconds since the Unix epoch), payload }, which
 * must stop, or fail, once the signal aborts. timer(callback, delayMs) runs callback after the delay and returns
 * a function that cancels it. The wall clock is timeOrigin plus now(), in milliseconds.
 *
 * Resolves with measure's fields, in the live scenarios' terms: latencies are the staleness
 * samples in microseconds, messages and ops the frames that arrived inside the window, and lost
 * the frames due inside it that never arrived.
 */
export async function measureLive({
  workers,
  size,
  rate,
  start,
  end,
  now,
  timeOrigin = 0,
  slowUs = 0,
  timelineMs = 0,
  backoffMs = ErrorBackoffMs,
  timer = setTimer,
  onError = () => {},
}) {
  const wallUs = () => Math.round((timeOrigin + now()) * 1000);
  const startUs = Math.round((timeOrigin + start) * 1000);
  const endUs = Math.round((timeOrigin + end) * 1000);
  let errors = 0;
  let failed = false;
  const calls = await Promise.all(
    workers.map(async (open) => {
      const made = [];
      while (now() < end) {
        const call = { began: wallUs(), ended: undefined, arrivals: [] };
        made.push(call);
        const stop = new AbortController();
        const cancel = timer(() => stop.abort(), Math.max(end + LiveDrainMs - now(), 0));
        try {
          for await (const frame of await open(stop.signal)) {
            const arrived = wallUs();
            if (frame.payload.length !== size) {
              throw new Error(`frame has ${frame.payload.length} bytes, want ${size}`);
            }
            call.arrivals.push([arrived, Number(frame.dueUnixUs), Number(frame.index)]);
          }
          if (!stop.signal.aborted) {
            throw new Error("the call ended; the server sends frames until it is cancelled");
          }
        } catch (error) {
          // The window's end cancels the call, which then fails in its own way.
          if (!stop.signal.aborted) {
            if (!failed) {
              failed = true;
              onError(error);
            }
            if (now() >= start && now() < end) {
              errors++;
            }
            await new Promise((resolve) => setTimeout(resolve, backoffMs));
          }
        } finally {
          cancel();
          call.ended = wallUs();
        }
      }
      return made;
    }),
  );

  const samples = [];
  const arrived = [];
  let lost = 0;
  for (const worker of calls) {
    const measured = measureCalls(worker, rate, startUs, endUs);
    for (const sample of measured.samples) {
      samples.push(sample);
    }
    for (const at of measured.arrived) {
      arrived.push(at);
    }
    lost += measured.lost;
  }
  const buckets =
    timelineMs > 0 ? Math.ceil(Math.round((end - start) * 1000) / 1000 / timelineMs) : 0;
  const timeline = Array.from({ length: buckets }, () => 0);
  for (const at of arrived) {
    timeline[Math.min(Math.floor((at - startUs) / (timelineMs * 1000)), buckets - 1)]++;
  }
  return {
    latencies: samples,
    messages: arrived.length,
    ops: arrived.length,
    errors,
    lost,
    ...(slowUs > 0 && { slow: samples.filter((sample) => sample > slowUs).length }),
    ...(timelineMs > 0 && {
      timeline: { start_unix_us: startUs, bucket_ms: timelineMs, msgs: timeline },
    }),
  };
}

/** The result line of what measure found, with input's description of the run. */
export function summarize(
  input,
  { latencies, messages, errors, slow, timeline, ops = latencies.length, lost = 0 },
) {
  if (latencies.length === 0 && messages === 0) {
    throw new Error(
      `no operation completed in the ${input.duration}s measured window (${errors} failed)`,
    );
  }
  const sorted = Float64Array.from(latencies).sort();
  const seconds = input.duration;
  return {
    scenario: input.scenario,
    transport: input.transport,
    size: input.size,
    metadata_size: input.metadataSize,
    metadata_scope: "call",
    concurrency: input.concurrency,
    connections: 1,
    duration_s: seconds,
    ops,
    msgs: messages,
    errors,
    ops_per_sec: ops / seconds,
    msgs_per_sec: messages / seconds,
    bytes_per_sec: (messages / seconds) * input.size,
    // Left out when no operation finished inside the window, only messages moved there.
    ...(sorted.length > 0 && {
      latency_us: {
        p50: percentile(sorted, 0.5),
        p90: percentile(sorted, 0.9),
        p99: percentile(sorted, 0.99),
        p999: percentile(sorted, 0.999),
      },
    }),
    lost,
    payload: input.payload,
    compression: input.compression,
    ...(slow !== undefined && { slow }),
    ...(timeline !== undefined && { timeline }),
    ...(LiveScenarios.includes(input.scenario) && { rate: input.rate }),
  };
}

/** The nearest-rank percentile p of sorted values, to the nanosecond. */
export function percentile(sorted, p) {
  return Math.round(sorted[Math.max(Math.ceil(p * sorted.length), 1) - 1] * 1000) / 1000;
}

/** The bench-pad entry as a string, or no metadata. */
function padValue(input) {
  return input.metadataSize > 0 ? "x".repeat(input.metadataSize) : undefined;
}

/**
 * A TrevRPC channel over the lane's transport, and the scenarios' operations on it. A compression
 * mode gives the channel compression settings, and the stream modes call CompressedEcho, as the
 * native clients do.
 */
async function trevrpcTarget(input, signal) {
  const mode = Compressions[input.compression];
  const compression =
    (mode.dictionary || mode.stream) &&
    (await interopCompression(mode.dictionary ? input.dictionary : undefined));
  const channel = await connecting(() =>
    connectLane({
      url: input.url,
      certHash: input.certHash,
      transport: input.transport,
      webSocketUrl: input.webSocketUrl,
      ...(compression && { compression }),
      signal: AbortSignal.timeout(ConnectTimeoutMs),
    }),
  );
  if (channel.transport !== input.transport) {
    channel.close();
    throw new Error(`connected over ${channel.transport}, want ${input.transport}`);
  }
  // With the generated codecs, as an app that cares about speed would call.
  const echo = mode.stream
    ? createClient(CompressedEcho, channel, { codecs: CompressedEchoCodecs })
    : createClient(Echo, channel, { codecs: EchoCodecs });
  const live = createClient(LiveBench, channel, { codecs: LiveBenchCodecs });
  const pad = padValue(input);
  const options = { signal, ...(pad && { metadata: { [PadKey]: pad } }) };
  const operations = {
    unary: (payload) =>
      once(async () => {
        const message = payload.next();
        expectLength(await echo.unary({ message }, options), message);
        return 1;
      }),
    "server-stream": (payload, count) =>
      once(async (moved) => {
        const message = payload.next();
        const stream = await echo.serverStream({ message, count }, options);
        let received = 0;
        for await (const response of stream) {
          expectLength(response, message);
          received++;
          moved();
        }
        return expectCount(received, count);
      }),
    "client-stream": (payload, count) =>
      once(async (moved) => {
        const call = await echo.clientStream(options);
        for (let i = 0; i < count; i++) {
          await call.send({ message: payload.next() });
          moved();
        }
        const response = await call.closeAndRecv();
        expectCount(response.index, count);
        return count;
      }),
    bidi: (payload) => {
      // One stream per worker, open across operations and opened again after a failure.
      let call;
      const close = () => {
        call?.close().catch(() => {});
        call = undefined;
      };
      return {
        async run() {
          try {
            call ??= await echo.bidi(options);
            const message = payload.next();
            await call.send({ message });
            const response = await call.recv();
            if (response === undefined) {
              throw new Error("the stream ended");
            }
            expectLength(response, message);
            return 1;
          } catch (error) {
            close();
            throw error;
          }
        },
        close,
      };
    },
  };
  // The live scenarios' calls, which each worker keeps for the whole run: Frames on the call's
  // stream, DroppableFrames with its frames droppable.
  const frames = {
    live: live.frames,
    "live-droppable": live.droppableFrames,
  };
  return {
    operation: (scenario, payload, count) => operations[scenario](payload, count),
    frames: (scenario, request) => async (callSignal) =>
      await frames[scenario].call(live, request, { signal: AbortSignal.any([signal, callSignal]) }),
    close: () => channel.close(),
  };
}

/**
 * The resource timing entry of the last request to a URL under url, or undefined after timeoutMs.
 * Chromium can add the entry of a fetch after the fetch has resolved, so it waits for one.
 */
function resourceTiming(url, timeoutMs) {
  const matches = (entry) => entry.name.startsWith(url);
  const queued = performance.getEntriesByType("resource").findLast(matches);
  if (queued) {
    return Promise.resolve(queued);
  }
  return new Promise((resolve) => {
    const finish = (entry) => {
      clearTimeout(timer);
      observer.disconnect();
      resolve(entry);
    };
    const observer = new PerformanceObserver((list) => {
      const entry = list.getEntries().findLast(matches);
      if (entry) {
        finish(entry);
      }
    });
    const timer = setTimeout(() => finish(undefined), timeoutMs);
    observer.observe({ type: "resource", buffered: true });
  });
}

/** The lane's fetch client of Echo: connect-web, gRPC-Web, or plain JSON. */
function fetchClient(input, lane) {
  if (lane.protocol === "json") {
    return createJsonClient(input.url);
  }
  const createTransport =
    lane.protocol === "connect" ? createConnectTransport : createGrpcWebTransport;
  return createConnectClient(Echo, createTransport({ baseUrl: input.url, useBinaryFormat: true }));
}

/**
 * A connect-web, gRPC-Web or JSON client over the lane's HTTP version, checked with a first call.
 */
async function fetchTarget(input, lane, signal) {
  const client = fetchClient(input, lane);
  const pad = padValue(input);
  const options = { signal, ...(pad && { headers: { [PadKey]: pad } }) };

  await connecting(() =>
    client.unary({ message: "probe" }, { signal: AbortSignal.timeout(ConnectTimeoutMs) }),
  );
  const probe = await resourceTiming(input.url, ConnectTimeoutMs);
  if (!probe) {
    throw new Error(`the probe call left no resource timing entry within ${ConnectTimeoutMs} ms`);
  }
  if (probe.nextHopProtocol !== lane.http) {
    throw new Error(
      `called over ${probe.nextHopProtocol || "an unknown protocol"}, want ${lane.http}`,
    );
  }
  // Every call would add an entry to the resource timeline.
  performance.clearResourceTimings();
  performance.setResourceTimingBufferSize(0);

  const operations = {
    unary: (payload) =>
      once(async () => {
        const message = payload.next();
        expectLength(await client.unary({ message }, options), message);
        return 1;
      }),
    "server-stream": (payload, count) =>
      once(async (moved) => {
        const message = payload.next();
        let received = 0;
        for await (const response of client.serverStream({ message, count }, options)) {
          expectLength(response, message);
          received++;
          moved();
        }
        return expectCount(received, count);
      }),
  };
  return {
    operation: (scenario, payload, count) => operations[scenario](payload, count),
    close: () => {},
  };
}

/** What connect resolves with, or an error that says it could not connect. */
async function connecting(connect) {
  try {
    return await connect();
  } catch (error) {
    throw new Error(`${Unconnected}: ${error?.message ?? String(error)}`, { cause: error });
  }
}

/** An operation that holds nothing across runs. */
function once(run) {
  return { run, close: () => {} };
}

function expectLength(response, message) {
  if (response.message.length !== message.length) {
    throw new Error(`response has ${response.message.length} bytes, want ${message.length}`);
  }
}

function expectCount(received, count) {
  if (received !== count) {
    throw new Error(`received ${received} responses, want ${count}`);
  }
  return received;
}
