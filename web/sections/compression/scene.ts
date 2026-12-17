import { compression } from "$lib/data/benchmarks";
import {
  drawBall,
  drawEnds,
  drawPipe,
  drawRowLabel,
  isCompact,
  layoutRows,
  type Scene,
} from "$lib/stage";

/** Pixels a second that records move along every pipe. */
const speed = 60;
/** How much of a lattice cell a record fills across, which leaves room between neighbors. */
const fill = 0.85;

/** How a pipe's records are packed: rows across the pipe, staggered, and how far apart along it. */
type Packing = { diameter: number; rows: number; rowGap: number; spacing: number };

/**
 * Packs records of each size into a pipe of the same inner height. A record's area is its bytes
 * on the wire, so its diameter goes with the square root of them. Each pipe takes as many staggered
 * rows as fit, and then spaces its records along the rows so that it holds exactly as many records
 * per pixel, compared with the largest, as the largest record has bytes compared with its own:
 * every pipe carries the same bytes a second, and how many records that is follows from their size.
 */
function pack(bytes: number[], inner: number, largestDiameter: number): Packing[] {
  const largest = Math.max(...bytes);
  const layouts = bytes.map((size) => {
    const diameter = largestDiameter * Math.sqrt(size / largest);
    // Rows of a hexagonal lattice with `fill` between neighbors.
    const pitch = diameter / fill;
    const rowPitch = (pitch * Math.sqrt(3)) / 2;
    const rows = Math.max(1, Math.floor((inner - diameter) / rowPitch) + 1);
    const rowGap = rows > 1 ? (inner - diameter) / (rows - 1) : 0;
    return { size, diameter, pitch, rows, rowGap };
  });
  const reference = layouts[bytes.indexOf(largest)]!;
  const referenceDensity = reference.rows / reference.pitch;
  return layouts.map((layout) => ({
    diameter: layout.diameter,
    rows: layout.rows,
    rowGap: layout.rowGap,
    spacing: layout.rows / (referenceDensity * (largest / layout.size)),
  }));
}

/**
 * Log records uploaded through equally narrow links, each packed as full as it can be. A record is
 * drawn as big as it is on the wire, and every pipe moves the same bytes a second, so the pipes with
 * smaller records carry more of them. It needs no simulation: a full link is a conveyor belt.
 */
export function createCompressionScene(): Scene {
  let time = 0;
  const lanes = compression.wireBytes;
  const largest = Math.max(...lanes.map((lane) => lane.value));

  return {
    step: (dt) => {
      time += dt;
    },
    draw(view) {
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: lanes.length,
        maxRowHeight: compact ? 92 : 108,
        half: () => (compact ? 25 : 32),
      });
      const inner = layout.half * 2 - 6;
      const packings = pack(
        lanes.map((lane) => lane.value),
        inner,
        inner * 0.42,
      );
      const { palette } = view;

      lanes.forEach((lane, index) => {
        const y = layout.rows[index]!;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, lane.name, {
          color: lane.trevrpc ? palette.foreground : palette.foregroundSubtle,
          weight: lane.trevrpc ? 700 : 500,
        });
        const times = largest / lane.value;
        drawRowLabel(
          view,
          layout,
          y,
          times > 1.05 ? `${lane.value} B · ${times.toFixed(1)}× the records` : `${lane.value} B`,
          {
            side: "right",
            color: lane.trevrpc ? palette.foreground : palette.foregroundFaint,
            weight: lane.trevrpc ? 700 : 500,
            size: compact ? 10 : 12,
          },
        );

        const packing = packings[index]!;
        const top = y - inner / 2 + packing.diameter / 2;
        const offset = (time * speed) % packing.spacing;
        // One path per ball: faster to draw, as measured, than one path of them all.
        const look = { fill: palette.message, edge: palette.messageEdge, alpha: 1 };
        for (let row = 0; row < packing.rows; row++) {
          const rowY = packing.rows > 1 ? top + row * packing.rowGap : y;
          const stagger = row % 2 === 1 ? packing.spacing / 2 : 0;
          for (
            let x = offset + stagger - packing.spacing;
            x < view.width + packing.spacing;
            x += packing.spacing
          ) {
            drawBall(view, x, rowY, packing.diameter / 2, look);
          }
        }
      });
      drawEnds(view);
    },
  };
}
