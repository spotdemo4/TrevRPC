import { readFileSync } from "node:fs";

import solidPlugin from "@solidjs/vite-plugin";
import tailwindcss from "@tailwindcss/vite";
import { defineConfig } from "vitest/config";

import { highlightPlugin } from "./vite/highlight.ts";

// The pre-paint styles and theme-color meta tags in index.html need literal colors before any CSS
// loads, so they are read from the theme instead of repeated.
const theme = readFileSync(new URL("theme.css", import.meta.url), "utf8");
const [lightTheme = "", darkTheme = ""] = theme.split(":root.dark");

function themeColor(block: string, name: string) {
  const value = block.match(new RegExp(`--color-${name}:\\s*([^;]+);`))?.[1]?.trim();
  if (!value) throw new Error(`theme.css does not set --color-${name} for every theme`);
  return value;
}

const themeColors = {
  THEME_LIGHT_BACKGROUND: themeColor(lightTheme, "background"),
  THEME_DARK_BACKGROUND: themeColor(darkTheme, "background"),
};

export default defineConfig({
  plugins: [
    solidPlugin(),
    {
      name: "theme-colors",
      transformIndexHtml: {
        order: "pre",
        handler: (html) =>
          html.replace(/%(THEME_\w+)%/g, (_, key: string) => {
            if (!Object.hasOwn(themeColors, key)) {
              throw new Error(`index.html uses unknown theme color ${key}`);
            }
            return themeColors[key as keyof typeof themeColors];
          }),
      },
    },
    tailwindcss(),
    highlightPlugin(),
  ],
  server: {
    host: true,
    port: 3000,
  },
  build: {
    target: "esnext",
  },
  resolve: {
    tsconfigPaths: true,
  },
  test: {
    include: ["**/*.test.ts"],
    restoreMocks: true,
  },
});
