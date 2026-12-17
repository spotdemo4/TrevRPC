function channels(hex: string): [number, number, number] {
  const value = Number.parseInt(hex.replace("#", ""), 16);
  return [(value >> 16) & 0xff, (value >> 8) & 0xff, value & 0xff];
}

/** A color `t` of the way from `a` to `b`, both written as #rrggbb, as theme.css writes them. */
export function mix(a: string, b: string, t: number): string {
  const from = channels(a);
  const to = channels(b);
  const amount = Math.min(1, Math.max(0, t));
  const mixed = from.map((channel, i) => Math.round(channel + (to[i]! - channel) * amount));
  return `#${mixed.map((channel) => channel.toString(16).padStart(2, "0")).join("")}`;
}
