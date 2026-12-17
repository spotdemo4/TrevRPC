import type { Comparison } from "$lib/data/benchmarks";
import { World, type Link } from "$lib/sim";
import {
  across,
  drawBar,
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawText,
  isCompact,
  layoutRows,
  type Scene,
} from "$lib/stage";

/** Seconds a message takes to cross the stage. */
const latency = 2;
/** Messages a second that the fastest lane delivers; the others are slower in proportion. */
const fastestRate = 6;
/** Messages the fastest lane delivers to win a race. */
const finish = 30;
/** Seconds the result stays up before the next race. */
const pause = 2.5;

/**
 * A race between frameworks, each lane delivering messages at its measured rate relative to the
 * others: the fastest lane gets to `finish` while the others are as far along as their rates take
 * them. Then it starts again.
 */
export function createSpeedScene(comparison: Comparison): Scene {
  let world: World;
  let links: Link[];
  let finishedAt: number | null;

  const start = () => {
    world = new World();
    finishedAt = null;
    const fastest = Math.max(...comparison.lanes.map((lane) => lane.value));
    links = comparison.lanes.map((lane) =>
      world.link({
        latency,
        bandwidth: (fastestRate * lane.value) / fastest,
        onDeliver: (_, link) => {
          if (finishedAt === null && link.delivered >= finish) finishedAt = world.now;
        },
      }),
    );
    world.every(0.05, () => {
      if (finishedAt !== null) return false;
      for (const link of links) if (link.queue.length < 2) link.send({ data: undefined });
    });
  };
  start();

  return {
    step(dt) {
      world.advance(dt);
      if (finishedAt !== null && world.now - finishedAt > pause) start();
    },
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: links.length,
        below: 16,
        maxRowHeight: 84,
        half: (rowHeight) => Math.min(rowHeight * 0.17, 13),
      });
      comparison.lanes.forEach((lane, index) => {
        const link = links[index]!;
        const y = layout.rows[index]!;
        const half = layout.half;
        drawPipe(view, y, half);
        drawRowLabel(view, layout, y, lane.name, {
          color: lane.trevrpc ? palette.foreground : palette.foregroundSubtle,
          weight: lane.trevrpc ? 700 : 500,
        });
        drawRowLabel(view, layout, y, `${comparison.format(lane.value)} ${comparison.unit}`, {
          side: "right",
          color: lane.trevrpc ? palette.foreground : palette.foregroundFaint,
          weight: lane.trevrpc ? 700 : 500,
          size: compact ? 10 : 12,
        });
        drawLink(view, link, { ...across(view, "server"), y, radius: () => half * 0.66 });
        const barWidth = layout.right - layout.left;
        drawBar(
          view,
          layout.left,
          y + half + 8,
          barWidth,
          link.delivered / finish,
          lane.trevrpc ? palette.message : palette.foregroundFaint,
        );
        // Once the race is won, the winner's lane says by how much.
        if (finishedAt !== null && lane.trevrpc) {
          const others = comparison.lanes.filter((other) => !other.trevrpc);
          const lead = others
            .map((other) => `${(lane.value / other.value).toFixed(1)}× ${other.name}`)
            .join(" · ");
          drawText(view, lead, layout.right, y + half + 26, {
            align: "right",
            color: palette.foreground,
            size: compact ? 10 : 12,
            weight: 600,
          });
        }
      });
      drawEnds(view);
    },
  };
}
