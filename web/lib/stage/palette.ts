/** The theme's colors that the canvases draw with, read from theme.css's tokens. */
export type Palette = {
  background: string;
  surface: string;
  sunken: string;
  foreground: string;
  foregroundSubtle: string;
  foregroundFaint: string;
  fill: string;
  line: string;
  lineStrong: string;
  message: string;
  messageEdge: string;
  messageForeground: string;
  messageStale: string;
  lost: string;
  blocked: string;
};

const tokens: Record<keyof Palette, string> = {
  background: "--color-background",
  surface: "--color-surface",
  sunken: "--color-sunken",
  foreground: "--color-foreground",
  foregroundSubtle: "--color-foreground-subtle",
  foregroundFaint: "--color-foreground-faint",
  fill: "--color-fill",
  line: "--color-line",
  lineStrong: "--color-line-strong",
  message: "--color-message",
  messageEdge: "--color-message-edge",
  messageForeground: "--color-message-foreground",
  messageStale: "--color-message-stale",
  lost: "--color-lost",
  blocked: "--color-blocked",
};

function read(): Palette {
  const style = getComputedStyle(document.documentElement);
  const palette = {} as Palette;
  for (const [key, token] of Object.entries(tokens)) {
    palette[key as keyof Palette] = style.getPropertyValue(token).trim();
  }
  return palette;
}

let current: Palette | null = null;
const listeners = new Set<() => void>();

/** The current theme's palette. */
export function palette(): Palette {
  current ??= read();
  return current;
}

/**
 * Calls `listener` whenever the theme changes, which the theme switch does by changing the root
 * element's class, and returns a function that stops it.
 */
export function onPaletteChange(listener: () => void): () => void {
  if (listeners.size === 0)
    observer.observe(document.documentElement, { attributeFilter: ["class"] });
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) observer.disconnect();
  };
}

const observer = new MutationObserver(() => {
  current = read();
  for (const listener of listeners) listener();
});
