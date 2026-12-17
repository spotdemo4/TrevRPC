/** Something run once a frame with the seconds since the last one. */
type Tick = (dt: number) => void;

/**
 * The shortest time between frames, in milliseconds. Screens faster than 60 Hz get no more frames
 * than they would at 60 to 75 Hz, since the animations look no smoother for more and cost a frame's
 * drawing each.
 */
const minInterval = 1000 / 60 - 4;

const ticks = new Set<Tick>();
let frame = 0;
let last: number | null = null;

function loop(time: number) {
  frame = requestAnimationFrame(loop);
  if (last !== null && time - last < minInterval) return;
  const dt = last === null ? 0 : (time - last) / 1000;
  last = time;
  for (const tick of ticks) tick(dt);
}

/**
 * Runs `tick` every frame, on one animation loop that every stage shares, until the returned
 * function is called.
 */
export function onTick(tick: Tick): () => void {
  ticks.add(tick);
  if (frame === 0) {
    last = null;
    frame = requestAnimationFrame(loop);
  }
  return () => {
    ticks.delete(tick);
    if (ticks.size === 0) {
      cancelAnimationFrame(frame);
      frame = 0;
    }
  };
}
