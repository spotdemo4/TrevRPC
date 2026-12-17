import { readFile } from "node:fs/promises";
import { extname } from "node:path";

import { createHighlighter, type BundledLanguage, type Highlighter } from "shiki";
import type { Plugin } from "vite";

import type { Snippet } from "../lib/code/snippet";

/** The languages snippets are written in, by their files' extensions. */
export const languages: Record<string, BundledLanguage> = {
  ".proto": "proto",
  ".go": "go",
  ".rs": "rust",
  ".ts": "typescript",
  ".js": "javascript",
  ".kt": "kotlin",
  ".py": "python",
  ".swift": "swift",
  ".erl": "erlang",
  ".ex": "elixir",
  ".exs": "elixir",
  ".gleam": "gleam",
  ".toml": "toml",
  // Commands to type, rather than scripts: .sh files are shellchecked as scripts.
  ".shell": "shellscript",
};

/** The site's own themes: Catppuccin Latte and Mocha, as in theme.css. */
const themes = { light: "catppuccin-latte", dark: "catppuccin-mocha" } as const;

let highlighter: Promise<Highlighter> | undefined;

/** Highlights `code` as `lang` in both themes. */
export async function highlight(code: string, lang: BundledLanguage): Promise<Snippet> {
  highlighter ??= createHighlighter({
    themes: Object.values(themes),
    langs: Object.values(languages),
  });
  const { tokens } = (await highlighter).codeToTokens(code, { lang, themes, defaultColor: false });
  return {
    lang,
    lines: tokens.map((line) =>
      line.map((token) => ({ content: token.content, style: token.htmlStyle ?? {} })),
    ),
  };
}

/**
 * Highlights a file imported with `?highlight` when the site is built, so that the page gets its
 * tokens and none of the highlighter. The language comes from the file's extension.
 */
export function highlightPlugin(): Plugin {
  return {
    name: "highlight",
    async load(id) {
      const [path, query] = id.split("?");
      if (query !== "highlight" || !path) return null;
      const lang = languages[extname(path)];
      if (!lang) this.error(`no language to highlight ${extname(path)} files as`);
      this.addWatchFile(path);
      const code = (await readFile(path, "utf8")).replace(/\n$/, "");
      return `export default ${JSON.stringify(await highlight(code, lang))};`;
    },
  };
}
