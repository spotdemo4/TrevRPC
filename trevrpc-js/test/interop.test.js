import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { errors } from "playwright";

import {
  ClosedLevel,
  EditionsRequestSchema,
  EditionsResponseSchema,
  OpenLevel,
} from "../build/interop/gen/editions_pb.js";
import { EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import {
  Browsers,
  LaunchAttempts,
  browserEnvironment,
  launchPlaywright,
  runPage,
} from "../interop-browser/driver.js";
import { parseInteropArguments } from "../interop-browser/interop-cli.js";
import { ScenarioNames } from "../interop-browser/names.js";
import { runScenarios } from "../interop-browser/scenarios.js";
import { encodeMessageFrame } from "../src/framing.js";
import { Code } from "../src/status.js";
import { createEchoHandler, echoHandler } from "./echo-server.js";
import { fakeDatagrams, fakeTransport, fakeUnidirectionalStreams } from "./support.js";

const cli = fileURLToPath(new URL("../interop-browser/cli.js", import.meta.url));
const pageBundle = new URL("../build/interop/page.js", import.meta.url);
const url = "https://127.0.0.1:4433/trevrpc";

/** Installs a WebTransport global that serves sessions with handler, as a browser would. */
function withWebTransport(handler, body) {
  const sessions = [];
  class FakeWebTransport {
    constructor(sessionUrl, options) {
      this.url = sessionUrl;
      this.options = options;
      this.ready = Promise.resolve();
      this.closed = new Promise(() => {});
      this.datagrams = fakeDatagrams();
      this.uni = fakeUnidirectionalStreams();
      this.incomingUnidirectionalStreams = this.uni.incomingUnidirectionalStreams;
      this.streams = fakeTransport((stream) => handler(stream, this));
      sessions.push(this);
    }

    close() {}

    createBidirectionalStream() {
      return this.streams.createBidirectionalStream();
    }

    createUnidirectionalStream(options) {
      return this.uni.createUnidirectionalStream(options);
    }
  }

  globalThis.WebTransport = FakeWebTransport;
  return body(sessions).finally(() => delete globalThis.WebTransport);
}

test("the interop scenarios pass against a spec-conforming Echo server", () =>
  withWebTransport(echoHandler, async (sessions) => {
    const reported = [];
    const certHash = Array.from({ length: 32 }, (_, index) => index);
    const results = await runScenarios({
      url,
      certHash,
      onResult: (result) => reported.push(result.name),
    });

    assert.deepEqual(
      results,
      ScenarioNames.map((name) => ({ name, ok: true })),
    );
    assert.deepEqual(reported, [...ScenarioNames]);
    // The main channel's session, and the one the connection-metadata scenario opens itself.
    assert.equal(sessions.length, 2);
    assert.equal(sessions[0].url, url);
    assert.deepEqual(sessions[0].options.serverCertificateHashes, [
      { algorithm: "sha-256", value: Uint8Array.from(certHash) },
    ]);
  }));

test("only the scenarios asked for run, in their usual order", () =>
  withWebTransport(echoHandler, async () => {
    const results = await runScenarios({ url, scenarios: ["bidi", "unary"] });
    assert.deepEqual(results, [
      { name: "unary", ok: true },
      { name: "bidi", ok: true },
    ]);
  }));

test("scenarios fail individually when the server misbehaves", () =>
  withWebTransport(
    // A unary server that ignores request metadata and never reports errors.
    createEchoHandler({
      unary: async (stream) => {
        await stream.write(encodeMessageFrame(Uint8Array.of(0x0a, 5, ...Buffer.from("hello"))));
        await stream.writeStatus();
      },
    }),
    async () => {
      const results = await runScenarios({ url });
      const failed = Object.fromEntries(
        results.filter((result) => !result.ok).map((result) => [result.name, result.reason]),
      );

      assert.deepEqual(Object.keys(failed), [
        "unary-metadata",
        "unary-error",
        "unary-retry-delay",
        "unary-large",
        "unary-headers",
        "compressed",
        "connection-metadata",
        "transport",
        "priority",
      ]);
      assert.match(failed["unary-metadata"], /expected \(hello!, 0\), got \(hello, 0\)/);
      assert.match(failed["unary-error"], /expected status NotFound "missing", got OK/);
      assert.match(
        failed["unary-retry-delay"],
        /expected status ResourceExhausted "slow down", got OK/,
      );
      assert.match(failed["unary-large"], /\[1048576 chars\]/);
      assert.match(failed["unary-headers"], /expected trailing metadata .*, got \{\}/);
      assert.match(failed.compressed, /expected \(\{"service".*, 0\), got \(hello, 0\)/);
      assert.match(failed["connection-metadata"], /expected \(a!, 0\), got \(hello, 0\)/);
      assert.match(failed.transport, /expected \(t, 0\), got \(hello, 0\)/);
      assert.match(failed.priority, /expected \(p, 0\), got \(hello, 0\)/);
      for (const reason of Object.values(failed)) {
        assert.doesNotMatch(reason, /\n/);
      }
    },
  ));

test("the priority scenario fails when the server reads back another priority", () =>
  withWebTransport(
    createEchoHandler({
      unary: async (stream) => {
        await stream.write(encodeMessageFrame(Uint8Array.of(0x0a, 1, ...Buffer.from("p"))));
        await stream.writeStatus(Code.Ok, "", {
          "interop-priority": new TextEncoder().encode("none"),
        });
      },
    }),
    async () => {
      const results = await runScenarios({ url, scenarios: ["priority"] });
      assert.equal(results.length, 1);
      assert.equal(results[0].ok, false);
      assert.match(
        results[0].reason,
        /expected trailing metadata \{"interop-priority":"u=6, i"\}, got \{"interop-priority":"none"\}/,
      );
    },
  ));

test("the priority-update scenario fails when the server never sees the update", () =>
  withWebTransport(
    // A server-streaming handler that reads the call's priority once, before the update.
    async (stream) => {
      await stream.readRequest();
      for (const index of [0, 1]) {
        await stream.writeMessage(EchoResponseSchema, { message: "u=6, i", index });
      }
      await stream.writeStatus();
      await stream.finish();
      await stream.stopSending();
    },
    async () => {
      const results = await runScenarios({ url, scenarios: ["priority-update"] });
      assert.equal(results.length, 1);
      assert.equal(results[0].ok, false);
      assert.match(results[0].reason, /server stream: expected \(u=1, 1\), got \(u=6, i, 1\)/);
    },
  ));

test("the editions scenario fails when the server answers with a field missing or changed", async () => {
  // What a correct server answers the first request with, less what each case takes out.
  const answer = {
    textPresent: true,
    text: "",
    count: 42,
    point: { x: 2, y: -1 },
    packed: [4, 5, 70000],
    expanded: [1, 2, 300],
    openLevel: OpenLevel.HIGH,
    closedLevel: ClosedLevel.HIGH,
    points: [
      { x: 3, y: 4 },
      { x: 1, y: 2 },
    ],
  };
  const cases = [
    // An empty string read as no string, a group read as unknown, an expanded list read as packed
    // only, an enum number out of a closed enum, and points in their request order.
    [{ text: undefined }, /first response: expected .*"text":"".*got .*"text":null/],
    [{ point: undefined }, /first response: expected .*"point":\[2,-1\].*got .*"point":null/],
    [{ expanded: [] }, /first response: expected .*"expanded":\[1,2,300\].*got .*"expanded":\[\]/],
    [
      { closedLevel: undefined },
      /first response: expected .*"closedLevel":2.*got .*"closedLevel":null/,
    ],
    [
      { points: answer.points.toReversed() },
      /first response: expected .*"points":\[\[3,4\],\[1,2\]\].*got .*"points":\[\[1,2\],\[3,4\]\]/,
    ],
  ];
  for (const [change, reason] of cases) {
    await withWebTransport(
      async (stream) => {
        await stream.readRequest();
        await stream.readMessage(EditionsRequestSchema);
        await stream.writeMessage(EditionsResponseSchema, Object.assign({}, answer, change));
        await stream.writeStatus();
        await stream.finish();
        await stream.stopSending();
      },
      async () => {
        const results = await runScenarios({ url, scenarios: ["editions"] });
        assert.equal(results.length, 1);
        assert.equal(results[0].ok, false, JSON.stringify(change));
        assert.match(results[0].reason, reason);
      },
    );
  }
});

test("the editions scenario fails when the server sets what the request left out", () => {
  let calls = 0;
  return withWebTransport(
    async (stream) => {
      await stream.readRequest();
      await stream.readMessage(EditionsRequestSchema);
      // Right for the first request; for the second, which sets nothing, it sets an empty text.
      const first = calls++ === 0;
      await stream.writeMessage(
        EditionsResponseSchema,
        first
          ? {
              textPresent: true,
              text: "",
              count: 42,
              point: { x: 2, y: -1 },
              packed: [4, 5, 70000],
              expanded: [1, 2, 300],
              openLevel: OpenLevel.HIGH,
              closedLevel: ClosedLevel.HIGH,
              points: [
                { x: 3, y: 4 },
                { x: 1, y: 2 },
              ],
            }
          : { text: "", count: 1 },
      );
      await stream.writeStatus();
      await stream.finish();
      await stream.stopSending();
    },
    async () => {
      const results = await runScenarios({ url, scenarios: ["editions"] });
      assert.equal(results.length, 1);
      assert.equal(results[0].ok, false);
      assert.match(results[0].reason, /second response: expected .*"text":null.*got .*"text":""/);
    },
  );
});

test("the early-data scenario fails when the server says the call ran from early data", () =>
  withWebTransport(
    async (stream) => {
      await stream.readRequest();
      await stream.writeMessage(EchoResponseSchema, { message: "late", index: 0 });
      await stream.writeStatus(Code.Ok, "", {
        "interop-early-data": new TextEncoder().encode("1"),
      });
      await stream.finish();
      await stream.stopSending();
    },
    async () => {
      const results = await runScenarios({ url, scenarios: ["early-data"] });
      assert.equal(results.length, 1);
      assert.equal(results[0].ok, false);
      assert.match(
        results[0].reason,
        /expected trailing metadata \{"interop-early-data":"0"\}, got \{"interop-early-data":"1"\}/,
      );
    },
  ));

test("the transport scenario fails when the server saw another transport than the channel", () =>
  withWebTransport(createEchoHandler({ transport: "websocket" }), async () => {
    const results = await runScenarios({ url, scenarios: ["transport"] });
    assert.equal(results.length, 1);
    assert.equal(results[0].ok, false);
    assert.match(
      results[0].reason,
      /expected trailing metadata \{"interop-transport":"webtransport"\}, got \{"interop-transport":"websocket"\}/,
    );
  }));

test("the unreliable and droppable scenarios need datagrams and message streams on WebTransport", async () => {
  class NoDatagramsWebTransport {
    ready = Promise.resolve();
    closed = new Promise(() => {});
    streams = fakeTransport(echoHandler);
    close() {}
    createBidirectionalStream() {
      return this.streams.createBidirectionalStream();
    }
  }
  globalThis.WebTransport = NoDatagramsWebTransport;
  try {
    const results = await runScenarios({ url });
    const failed = results.filter((result) => !result.ok);
    // Without unidirectional streams either, the droppable scenario sees no message stream.
    assert.deepEqual(
      failed.map((result) => result.name),
      ["unreliable", "droppable", "droppable-tagged"],
    );
    assert.match(failed[0].reason, /the server received no request as a datagram/);
    assert.match(failed[1].reason, /interop-message-streams-received 0, want at least 1/);
    assert.match(failed[2].reason, /interop-message-streams-received 0, want at least 1/);
  } finally {
    delete globalThis.WebTransport;
  }
});

test("a server that cannot be reached fails every scenario", async () => {
  const results = await runScenarios({ url });
  assert.deepEqual(
    results.map((result) => result.name),
    [...ScenarioNames],
  );
  for (const result of results) {
    assert.equal(result.ok, false);
    assert.match(result.reason, /^connect: Unavailable .*WebTransport is not available/);
  }
});

test("a server that closes the session during connect fails every scenario", async () => {
  globalThis.WebTransport = class {
    ready = Promise.reject(new Error("handshake rejected"));
    closed = Promise.resolve();
    close() {}
  };
  try {
    const results = await runScenarios({ url });
    assert.equal(results.length, ScenarioNames.length);
    assert.match(results[0].reason, /connect: .*handshake rejected/);
  } finally {
    delete globalThis.WebTransport;
  }
});

test("the page bundle is browser-only and reports to the CLI", async () => {
  const bundle = await readFile(pageBundle, "utf8");
  assert.match(bundle, /"\/input"/);
  assert.match(bundle, /"\/result"/);
  // A page served by a TrevRPC server reports to the origin in its query, and can check the
  // protocol it arrived over.
  assert.match(bundle, /"report"/);
  assert.match(bundle, /nextHopProtocol/);
  assert.doesNotMatch(bundle, /from\s*["']node:|require\(["']node:|process\.binding/);
  assert.equal(Code.Ok, 0);
});

test("the CLI validates its arguments before launching a browser", () => {
  const valid = ["--browser", "chromium", "--url", url, "--cert-hash", "ab".repeat(32)];
  const page = ["--page-url", "https://127.0.0.1:4433/", "--cert", "cert.pem", "--key", "key.pem"];
  const arguments_ = (replace) => {
    const copy = [...valid];
    for (const [flag, value] of Object.entries(replace)) {
      const index = copy.indexOf(flag);
      if (value === null) {
        copy.splice(index, 2);
      } else {
        copy[index + 1] = value;
      }
    }
    return copy;
  };

  const parsed = parseInteropArguments(valid);
  assert.equal(parsed.browser.name, "chromium");
  assert.equal(parsed.transport, "webtransport");
  assert.deepEqual(
    parsed.certHash,
    Array.from({ length: 32 }, () => 0xab),
  );
  assert.deepEqual(parsed.scenarios, [...ScenarioNames]);
  assert.deepEqual(parseInteropArguments([...valid, "--scenarios", "bidi,unary"]).scenarios, [
    "unary",
    "bidi",
  ]);
  assert.deepEqual(parseInteropArguments(["--write-page", "out"]), { writePage: "out" });

  // The message pins the check each case fails; cases with the same message fail different parts
  // of its condition.
  for (const [bad, message] of [
    [arguments_({ "--browser": "netscape" }), /^--browser must be/],
    [arguments_({ "--url": null }), /^--url is required/],
    [arguments_({ "--cert-hash": "abcd" }), /^--cert-hash must be/],
    [[...valid, "--transport", "quic"], /^--transport must be/],
    [[...valid, "--unknown"], /Unknown option '--unknown'/],
    [[...valid, "--scenarios", "unary,nope"], /^--scenarios: unknown scenario "nope"/],
    [[...valid, "--page-url", "https://127.0.0.1:4433/"], /^--page-url must be/],
    [
      [...valid, "--page-url", "/relative", "--cert", "cert.pem", "--key", "key.pem"],
      /^--page-url must be/,
    ],
    [[...valid, "--cert", "cert.pem", "--key", "key.pem"], /^--cert and --key are only used/],
    [["--write-page", "out", "--browser", "chromium"], /^--write-page takes no other options/],
    [[...valid, "--page-protocol", "h3"], /^--page-protocol is only used/],
    [[...valid, ...page, "--page-protocol", "h1"], /^--page-protocol must be/],
    [
      [...arguments_({ "--browser": "firefox" }), ...page, "--page-protocol", "h3"],
      /^firefox cannot be made to load the page over h3/,
    ],
    [
      [...arguments_({ "--browser": "safari" }), ...page, "--page-protocol", "h2"],
      /^safari cannot be made to load the page over h2/,
    ],
  ]) {
    assert.throws(() => parseInteropArguments(bad), { name: "UsageError", message }, bad.join(" "));
  }

  // The contract with the scripts that run the CLI: status 2, the usage on stderr, nothing on
  // stdout.
  const result = spawnSync(process.execPath, [cli], { encoding: "utf8" });
  assert.equal(result.status, 2);
  assert.match(result.stderr, /^trevrpc-interop-browser: --browser must be/);
  assert.match(result.stderr, /\nusage: trevrpc-interop-browser --browser/);
  assert.equal(result.stdout, "");
});

test("the CLI writes the page for a server to serve", async () => {
  const dir = await mkdtemp(join(tmpdir(), "trevrpc-page-"));
  try {
    const result = spawnSync(process.execPath, [cli, "--write-page", dir], { encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr);
    // The script path is relative, so the page loads from any directory of a web root.
    assert.match(
      await readFile(join(dir, "index.html"), "utf8"),
      /<script type="module" src="page.js">/,
    );
    assert.deepEqual(await readFile(join(dir, "page.js")), await readFile(pageBundle));
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("a browser's own setup timeout bounds opening the page, and a late browser is still closed", async () => {
  let closed = false;
  const browser = {
    name: "slow",
    setupTimeoutMs: 50,
    open: async () => {
      await sleep(200);
      return { close: async () => (closed = true) };
    },
  };
  const started = Date.now();
  await assert.rejects(
    runPage({ browser, html: "", bundles: {}, input: {}, runTimeoutMs: 1_000 }),
    /slow did not open the page in time/,
  );
  assert.ok(closed);
  assert.ok(Date.now() - started < 1_000);
});

test("a Playwright browser that does not start in time is launched again, up to LaunchAttempts times", async (t) => {
  t.mock.method(console, "error", () => {});
  const fakeType = (failures) => {
    let launches = 0;
    return {
      name: () => "fake",
      launches: () => launches,
      launch: async (options) => {
        launches++;
        if (launches <= failures.length) {
          throw failures[launches - 1];
        }
        return { options };
      },
    };
  };
  const timeout = () => new errors.TimeoutError("browserType.launch: Timeout 20000ms exceeded.");

  const slow = fakeType([timeout()]);
  assert.deepEqual(await launchPlaywright(slow, { headless: true }), {
    options: { headless: true },
  });
  assert.equal(slow.launches(), 2);

  const stuck = fakeType(Array.from({ length: LaunchAttempts }, timeout));
  await assert.rejects(launchPlaywright(stuck, {}), errors.TimeoutError);
  assert.equal(stuck.launches(), LaunchAttempts);

  const broken = fakeType([new Error("executable doesn't exist")]);
  await assert.rejects(launchPlaywright(broken, {}), /executable doesn't exist/);
  assert.equal(broken.launches(), 1);
});

test("browsers run with TREVRPC_BROWSER_PRELOAD preloaded ahead of LD_PRELOAD", () => {
  const library = "/nix/store/x-libeatmydata/lib/libeatmydata.so";
  assert.deepEqual(browserEnvironment({ HOME: "/home" }), { HOME: "/home" });
  // Empty, as `TREVRPC_BROWSER_PRELOAD= trevrpc-interop-browser ...` leaves it, preloads nothing.
  assert.deepEqual(browserEnvironment({ TREVRPC_BROWSER_PRELOAD: "", LD_PRELOAD: "a.so" }), {
    TREVRPC_BROWSER_PRELOAD: "",
    LD_PRELOAD: "a.so",
  });
  assert.deepEqual(browserEnvironment({ TREVRPC_BROWSER_PRELOAD: library }), {
    TREVRPC_BROWSER_PRELOAD: library,
    LD_PRELOAD: library,
  });
  assert.deepEqual(browserEnvironment({ TREVRPC_BROWSER_PRELOAD: library, LD_PRELOAD: "a.so" }), {
    TREVRPC_BROWSER_PRELOAD: library,
    LD_PRELOAD: `${library} a.so`,
  });
});

test("Playwright's browsers launch with the preload in their environment", () => {
  const library = "/nix/store/x-libeatmydata/lib/libeatmydata.so";
  const env = { HOME: "/home", TREVRPC_BROWSER_PRELOAD: library };
  for (const [browser, variable] of [
    [Browsers.chromium, "TREVRPC_BROWSER_CHROMIUM"],
    [Browsers.firefox, "TREVRPC_BROWSER_FIREFOX"],
  ]) {
    const options = browser.launchOptions({}, env, "/playwright/browser");
    assert.equal(options.env.LD_PRELOAD, library, browser.name);
    assert.equal(options.env.HOME, "/home", browser.name);
    assert.equal(options.executablePath, "/playwright/browser", browser.name);
    assert.equal(options.headless, true, browser.name);
    assert.equal(
      browser.launchOptions({}, { ...env, [variable]: "/own/browser" }).executablePath,
      "/own/browser",
      browser.name,
    );
    assert.equal(browser.launchOptions({}, { HOME: "/home" }).env.LD_PRELOAD, undefined);
  }
  // Extra options add to a browser's own rather than replace them.
  const chromium = Browsers.chromium.launchOptions({ args: ["--extra"] }, env);
  assert.ok(chromium.args.includes("--no-sandbox") && chromium.args.at(-1) === "--extra");
  assert.equal(chromium.env.LD_PRELOAD, library);
  const firefox = Browsers.firefox.launchOptions({ firefoxUserPrefs: { extra: true } }, env);
  assert.deepEqual(firefox.firefoxUserPrefs, {
    "network.http.http3.enable": true,
    extra: true,
  });
  assert.equal(firefox.env.LD_PRELOAD, library);
});

test("the CLI fails every scenario cleanly when safaridriver cannot start", () => {
  const result = spawnSync(
    process.execPath,
    [cli, "--browser", "safari", "--url", url, "--cert-hash", "ab".repeat(32)],
    {
      encoding: "utf8",
      env: { ...process.env, TREVRPC_BROWSER_SAFARI: "/nonexistent/safaridriver" },
    },
  );
  assert.equal(result.status, 1, result.stderr);
  assert.deepEqual(
    result.stdout.trim().split("\n"),
    ScenarioNames.map(
      (name) => `fail ${name}: cannot start safaridriver: spawn /nonexistent/safaridriver ENOENT`,
    ),
  );
});

test("a safaridriver that exits early is started once more, and its output kept off stdout", async () => {
  const dir = await mkdtemp(join(tmpdir(), "trevrpc-safaridriver-"));
  try {
    // Counts its launches, says why it gives up on stdout, and exits as a failing driver does.
    const driver = join(dir, "safaridriver");
    await writeFile(
      driver,
      `#!${process.execPath}
const { appendFileSync } = require("node:fs");
appendFileSync(${JSON.stringify(join(dir, "launches"))}, "x");
console.log("driver gave up");
process.exit(1);
`,
      { mode: 0o755 },
    );
    const result = spawnSync(
      process.execPath,
      [cli, "--browser", "safari", "--url", url, "--cert-hash", "ab".repeat(32)],
      { encoding: "utf8", env: { ...process.env, TREVRPC_BROWSER_SAFARI: driver } },
    );
    assert.equal(result.status, 1, result.stderr);
    assert.equal(await readFile(join(dir, "launches"), "utf8"), "xx");
    assert.equal(result.stderr.match(/driver gave up/g)?.length, 2, result.stderr);
    assert.match(result.stderr, /safaridriver exited \(1\); starting it again/);
    assert.deepEqual(
      result.stdout.trim().split("\n"),
      ScenarioNames.map((name) => `fail ${name}: safaridriver exited (1)`),
    );
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
