import { seeded, World } from "$lib/sim";
import {
  across,
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  isCompact,
  layoutRows,
  type Scene,
} from "$lib/stage";

const streams = 6;

/**
 * One QUIC connection between a client and a server, carrying messages both ways on several
 * streams at once, each in a lane of its own.
 */
export function createHeroScene(): Scene {
  const world = new World();
  const random = seeded(1);
  // Each message's data is its size, as a fraction of the largest.
  const links = Array.from({ length: streams }, () =>
    world.link<number>({ latency: 2.6 + random() * 0.8 }),
  );
  for (const link of links) {
    const next = () => {
      link.send({ data: 0.55 + random() * 0.45 });
      world.after(0.25 + random() * 1.2, next);
    };
    world.after(random() * 1.5, next);
  }

  return {
    step: (dt) => world.advance(dt),
    draw(view) {
      const layout = layoutRows(view, {
        rows: 1,
        maxRowHeight: 320,
        half: (rowHeight) => Math.min(rowHeight * 0.4, 110),
      });
      const y = layout.rows[0]!;
      const half = layout.half;
      drawPipe(view, y, half);
      drawRowLabel(
        view,
        layout,
        y,
        isCompact(view) ? "One QUIC connection" : "One QUIC connection, many streams",
        { weight: 500, color: view.palette.foregroundSubtle },
      );

      const laneHeight = (half * 2) / streams;
      const { ctx, palette } = view;
      ctx.save();
      ctx.setLineDash([4, 6]);
      ctx.strokeStyle = palette.line;
      for (let lane = 1; lane < streams; lane++) {
        const laneY = y - half + laneHeight * lane;
        ctx.beginPath();
        ctx.moveTo(0, laneY);
        ctx.lineTo(view.width, laneY);
        ctx.stroke();
      }
      ctx.restore();

      links.forEach((link, lane) => {
        // Even lanes carry requests to the server; odd lanes carry responses back.
        const radius = laneHeight * 0.36;
        drawLink(view, link, {
          ...across(view, lane % 2 === 0 ? "server" : "client"),
          y: y - half + laneHeight * (lane + 0.5),
          radius: (message) => radius * message.data,
        });
      });
      drawEnds(view);
    },
  };
}
