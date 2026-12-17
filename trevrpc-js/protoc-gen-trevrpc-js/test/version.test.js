import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { fileURLToPath } from "node:url";

const bin = fileURLToPath(new URL("../bin/protoc-gen-trevrpc-js", import.meta.url));

test(
  "--version prints the package's version without reading stdin",
  { timeout: 30_000 },
  async () => {
    const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url)));
    // Stdin stays open and empty: a plugin that read it would never exit, and the test would time out.
    const child = spawn(process.execPath, [bin, "--version"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    let stdout = "";
    child.stdout.setEncoding("utf8").on("data", (chunk) => (stdout += chunk));
    const ended = new Promise((resolve) => child.stdout.on("end", resolve));
    const code = await new Promise((resolve) => child.on("exit", resolve));
    child.stdin.end();
    await ended;

    assert.equal(code, 0);
    assert.match(stdout, /^protoc-gen-trevrpc-\S+ \S+\n$/);
    assert.equal(stdout, `protoc-gen-trevrpc-js ${version}\n`);
  },
);
