import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";

import { comparisons, compression, datagrams, liveFrames } from "./benchmarks";
import { wiki } from "./links";

/** A page of the wiki, from wiki/ in the repository. */
function page(name: string): string {
  return readFileSync(new URL(`../../../wiki/${name}.md`, import.meta.url), "utf8");
}

/** The anchor the wiki gives a heading. */
function slug(heading: string): string {
  return heading
    .toLowerCase()
    .replace(/[^a-z0-9 -]/g, "")
    .replace(/ /g, "-");
}

/**
 * The text a link into the wiki points at: the whole page, or with an anchor, its heading's section
 * up to the next heading of the same level or higher. Fails when the page or heading is gone.
 */
function section(source: string): string {
  const url = new URL(source);
  expect(source.startsWith(`${wiki}/`)).toBe(true);
  const text = page(url.pathname.split("/").pop()!);
  const anchor = url.hash.slice(1);
  if (!anchor) return text;

  const lines = text.split("\n");
  const start = lines.findIndex((line) => {
    const heading = line.match(/^(#+) (.*)$/);
    return heading !== null && slug(heading[2]!) === anchor;
  });
  expect(start, `a heading with the anchor #${anchor}`).not.toBe(-1);
  const level = lines[start]!.match(/^#+/)![0].length;
  const end = lines.findIndex(
    (line, index) => index > start && (line.match(/^(#+) /)?.[1]?.length ?? Infinity) <= level,
  );
  return lines.slice(start, end === -1 ? undefined : end).join("\n");
}

/** Whether `text` has `figure` in it as a whole number, not part of a longer one. */
function mentions(text: string, figure: string): boolean {
  const escaped = figure.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`(?<![\\d.,])${escaped}(?![\\d]|[.,]\\d)`).test(text);
}

/** A figure as the wiki writes it: with thousands separators, and `digits` decimals. */
function figure(value: number, digits = 0): string {
  return value.toLocaleString("en-US", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

/**
 * The site shows figures copied from the wiki's benchmarks. These check that each one is still in
 * the section of the wiki it links to, so that rerunning the benchmarks without updating the site
 * fails here instead of leaving it showing old numbers.
 */
describe("benchmark figures", () => {
  for (const comparison of comparisons) {
    it(`match the wiki for ${comparison.id}`, () => {
      const text = section(comparison.source);
      for (const lane of comparison.lanes) {
        expect(mentions(text, figure(lane.value)), `${lane.name}: ${lane.value}`).toBe(true);
      }
      // The figures its setup quotes, such as 5,678k, too.
      for (const quoted of comparison.setup.match(/\d[\d,]*k/g) ?? []) {
        expect(mentions(text, quoted.replace(/k$/, "")), quoted).toBe(true);
      }
    });
  }

  it("match the wiki for compression", () => {
    const text = section(compression.source);
    for (const lane of compression.wireBytes) {
      expect(mentions(text, figure(lane.value)), `${lane.name}: ${lane.value} B`).toBe(true);
    }
    for (const lane of compression.upload) {
      expect(mentions(text, figure(lane.value, 1)), `${lane.name}: ${lane.value}k`).toBe(true);
    }
  });

  it("match the wiki for datagrams", () => {
    const text = section(datagrams.source);
    for (const lane of datagrams.lanes) {
      expect(mentions(text, `${figure(lane.value)} ms`), `${lane.name}: ${lane.value} ms`).toBe(
        true,
      );
    }
  });

  it("match the wiki for live frames", () => {
    const text = section(liveFrames.source);
    expect(text).toContain(liveFrames.droppableAge);
    expect(text).toContain(liveFrames.streamAge);
  });
});
