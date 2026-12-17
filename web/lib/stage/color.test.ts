import { describe, expect, it } from "vitest";

import { mix } from "./color";

describe("mix", () => {
  it("blends two colors channel by channel", () => {
    expect(mix("#000000", "#ffffff", 0)).toBe("#000000");
    expect(mix("#000000", "#ffffff", 1)).toBe("#ffffff");
    expect(mix("#102030", "#305070", 0.5)).toBe("#203850");
  });

  it("clamps the amount", () => {
    expect(mix("#102030", "#305070", -1)).toBe("#102030");
    expect(mix("#102030", "#305070", 2)).toBe("#305070");
  });
});
