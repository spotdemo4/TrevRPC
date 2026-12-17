/**
 * A highlighted piece of code, which the Vite plugin in vite/highlight.ts makes from a file when it
 * is imported with `?highlight`, as in `import greeter from "./greeter.proto?highlight"`.
 */
export type Snippet = {
  /** The language it was highlighted as. */
  lang: string;
  lines: Token[][];
};

/**
 * A run of code in one style. The style holds each theme's color and font style as CSS variables
 * (`--shiki-light`, `--shiki-dark`, `--shiki-light-font-style` and so on), which index.css picks
 * from by the page's theme.
 */
export type Token = {
  content: string;
  style: Record<string, string>;
};
