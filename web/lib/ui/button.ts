const base =
  "rounded-full px-4 py-2 text-sm font-semibold transition-colors focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring";

/** A call to action: a link or button filled with the primary yellow. */
export const primaryButton = `${base} bg-primary text-primary-foreground hover:bg-primary-hover`;

/** A secondary action beside a primary one. */
export const secondaryButton = `${base} border border-line text-foreground hover:bg-fill-subtle`;
