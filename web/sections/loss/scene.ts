import { hash, HoldLine, type HoldScope } from "$lib/sim";
import {
  drawBall,
  drawEnds,
  drawLoss,
  drawPipe,
  drawRowLabel,
  drawText,
  isCompact,
  layoutRows,
  type Scene,
} from "$lib/stage";

/** Seconds a message takes to cross the stage. */
const latency = 2.4;
/** Seconds a loss holds things up before the resend fills its place: about a round trip. */
const resendDelay = 1.4;
/** Far more loss than a real link has, so that the animation shows it often. */
export const lossRate = 0.07;
/** Seconds a loss flashes for. */
const flash = 0.6;
/** How far beyond the stage messages start and end, in pixels. */
const offstage = 40;

export type LossyRow = {
  name: string;
  short: string;
  /** What a lost message holds up. */
  scope: HoldScope;
};

export type LossyOptions = {
  rows: LossyRow[];
  /** How many streams the client's messages are spread over, each in a lane of its own where a loss holds up only its stream. */
  streams: number;
  /** Messages a second that the client sends. */
  rate: number;
};

/**
 * The same messages over a lossy link once per row, each row with its own idea of what a loss
 * holds up; every row loses the same messages. A lost message flashes and leaves a hole, and what
 * it holds up stops where it is, greyed, until the resend fills the hole and it all moves on.
 */
export function createLossyScene(options: LossyOptions): Scene {
  const { rows, streams, rate } = options;
  const lines = rows.map(
    (row) =>
      new HoldLine({
        latency,
        streams,
        rate,
        scope: row.scope,
        resendDelay,
        lossAt: (id) => (hash(id, 3) < lossRate ? 0.2 + 0.55 * hash(id, 7) : null),
      }),
  );

  return {
    step: (dt) => {
      for (const line of lines) line.advance(dt);
    },
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 20,
        maxRowHeight: 190,
        half: (rowHeight) => Math.min(rowHeight * 0.28, streams > 1 ? 48 : 24),
      });
      const x = (at: number) => -offstage + at * (view.width + 2 * offstage);

      rows.forEach((row, index) => {
        const line = lines[index]!;
        const y = layout.rows[index]!;
        const half = layout.half;
        const laneHeight = (half * 2) / streams;
        const radius = Math.min(laneHeight * 0.36, half * 0.5);
        // A loss that holds up only its stream gives each stream a lane; TCP carries them all in
        // single file.
        const laneY = (stream: number) =>
          y + (row.scope === "stream" ? (stream - (streams - 1) / 2) * laneHeight : 0);

        drawPipe(view, y, half);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        for (const ball of line.balls) {
          drawBall(view, x(ball.at), laneY(ball.stream), radius, {
            fill: ball.held ? palette.messageStale : palette.message,
            edge: ball.held ? palette.foregroundFaint : palette.messageEdge,
            alpha: 1,
            ring: ball.resent ? palette.lost : undefined,
          });
        }

        // Each hole is a dashed ring where the lost message was, until its resend arrives.
        const { ctx } = view;
        for (const hole of line.holes) {
          ctx.setLineDash([3, 3]);
          ctx.strokeStyle = palette.lost;
          ctx.lineWidth = 1.5;
          ctx.beginPath();
          ctx.arc(x(hole.at), laneY(hole.stream), radius, 0, Math.PI * 2);
          ctx.stroke();
          ctx.setLineDash([]);
        }
        for (const loss of line.losses) {
          const age = (line.now - loss.time) / flash;
          if (age < 1) drawLoss(view, x(loss.at), laneY(loss.stream), radius, age);
        }

        const held = line.balls.filter((ball) => ball.held).length;
        const note =
          row.scope === "none"
            ? `${line.lost} lost, none resent`
            : held > 0
              ? `${held} held up, waiting for a resend`
              : "nothing held up";
        drawText(view, note, layout.right, y + half + 18, {
          align: "right",
          color: held > 0 ? palette.blocked : palette.foregroundFaint,
          weight: held > 0 ? 600 : 500,
          size: compact ? 11 : 12,
        });
      });
      drawEnds(view);
    },
  };
}

/** Four calls over TCP, where a lost packet holds up every one, and over QUIC, where it holds up one. */
export function createLossScene(): Scene {
  return createLossyScene({
    streams: 4,
    rate: 5,
    rows: [
      {
        name: "gRPC and Connect: every call shares one TCP byte stream",
        short: "gRPC, Connect: one TCP stream",
        scope: "connection",
      },
      {
        name: "TrevRPC: each call is a QUIC stream of its own",
        short: "TrevRPC: QUIC streams",
        scope: "stream",
      },
    ],
  });
}
