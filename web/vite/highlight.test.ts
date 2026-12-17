import { describe, expect, it } from "vitest";

import { highlight } from "./highlight";

describe("highlight", () => {
  it("keeps the code as it was, line by line", async () => {
    const code = "service Greeter {\n  rpc Say(Hi) returns (Hello);\n}";
    const snippet = await highlight(code, "proto");

    expect(snippet.lang).toBe("proto");
    expect(snippet.lines.map((line) => line.map((token) => token.content).join(""))).toEqual(
      code.split("\n"),
    );
  });

  it("gives each token both themes' colors as variables", async () => {
    const snippet = await highlight(
      "service Greeter {\n  rpc Say(Hi) returns (Hello);\n}",
      "proto",
    );
    const keyword = snippet.lines[1]!.find((token) => token.content === "rpc");

    expect(keyword?.style).toMatchObject({
      "--shiki-light": expect.stringMatching(/^#/),
      "--shiki-dark": expect.stringMatching(/^#/),
    });
    expect(keyword?.style["--shiki-light"]).not.toBe(keyword?.style["--shiki-dark"]);
  });
});
