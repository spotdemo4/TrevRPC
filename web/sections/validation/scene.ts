import { hash, World, type Link, type Message } from "$lib/sim";
import {
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawBall,
  drawText,
  inset,
  isCompact,
  layoutRows,
  mix,
  textWidth,
  type BallStyle,
  type Scene,
  type View,
} from "$lib/stage";

/** Seconds a message takes to cross the stage. */
const latency = 2.2;
/** Requests a second the client sends. */
const rate = 2.2;
/** How many requests break their rules. */
const invalidRate = 0.3;
/** How far beyond the stage messages start and end, in pixels. */
const offstage = 40;
/** Seconds a rejected request takes to turn back at the server's check. */
const turn = 0.45;
/** Seconds a check's InvalidArgument shows for after it rejects a request. */
const statusShown = 1.2;

/** Whether a request breaks its rules. */
type Request = { valid: boolean };

type Row = {
  name: string;
  short: string;
  /** Whether the client checks requests before it sends them. */
  clientChecks: boolean;
};

const rows: Row[] = [
  {
    name: "Checked by the server: a bad request costs a round trip",
    short: "Checked by the server",
    clientChecks: false,
  },
  {
    name: "Checked on the client too: a bad request never leaves",
    short: "Checked on the client too",
    clientChecks: true,
  },
];

type Lane = {
  request: Link<Request>;
  response: Link<Request>;
  /**
   * The InvalidArgument status: the rejected request turning back at the server's check, then
   * crossing back to the client.
   */
  error: Link<Request>;
};

/** Where the client's and the server's checks stand: under the labels at each end. */
function checkpoints(view: View) {
  const side = inset(view) + 30;
  return { client: side, server: view.width - side };
}

/**
 * Requests, some of which break their buf.validate rules. Where only the server checks them, a bad
 * one crosses to the server's check and turns back there as an InvalidArgument status; where the
 * client checks them too, a bad one fails at its check, before it is sent. Good requests pass both
 * checks, and their responses come back.
 */
export function createValidationScene(): Scene {
  const world = new World();
  let width = 1000;
  let checks = { client: 60, server: 940 };
  // Where along a link that crosses the stage a point on it is, from 0 to 1.
  const at = (x: number) => (x + offstage) / (width + 2 * offstage);
  // Pixels a second that messages cross at.
  const speed = () => (width + 2 * offstage) / latency;

  const lanes: Lane[] = rows.map((row) => {
    const response = world.link<Request>({ latency });
    // Its latency, the turn and the way back, is set as the stage's width is known.
    const error = world.link<Request>({ latency: 1 });
    const request = world.link<Request>({
      latency,
      // A rejection's status shows for as long as its loss is remembered.
      linger: statusShown,
      // A bad request stops at the first check it meets.
      lossAt: (message) =>
        message.data.valid ? null : at(row.clientChecks ? checks.client : checks.server),
      onLose: (message) => {
        if (!row.clientChecks) error.send({ data: message.data });
      },
      onDeliver: (message) => world.after(0.15, () => response.send({ data: message.data })),
    });
    return { request, response, error };
  });

  let sent = 0;
  world.every(1 / rate, () => {
    const valid = hash(sent++, 11) >= invalidRate;
    for (const lane of lanes) lane.request.send({ data: { valid } });
  });

  return {
    step: (dt) => world.advance(dt),
    draw(view) {
      width = view.width;
      checks = checkpoints(view);
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 32,
        maxRowHeight: 150,
        half: (rowHeight) => Math.min(rowHeight * 0.22, 26),
      });
      const radius = layout.half * 0.42;
      // A bad request is marked with a cross and a red ring, and the status it fails with is red.
      const request = (message: Message<Request>, base: BallStyle): BallStyle =>
        message.data.valid ? base : { ...base, ring: palette.lost, label: "✕", text: palette.lost };
      const ease = (t: number) => t * t * (3 - 2 * t);

      rows.forEach((row, index) => {
        const lane = lanes[index]!;
        const y = layout.rows[index]!;
        const requestY = y - layout.half * 0.45;
        const responseY = y + layout.half * 0.45;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        // Each check is a dotted line across the pipe, named under it.
        const check = (x: number, name: string) => {
          const { ctx } = view;
          ctx.save();
          ctx.setLineDash([3, 4]);
          ctx.strokeStyle = palette.foregroundSubtle;
          ctx.beginPath();
          ctx.moveTo(x, y - layout.half);
          ctx.lineTo(x, y + layout.half);
          ctx.stroke();
          ctx.restore();
          drawText(view, name, x, y + layout.half + 16, {
            align: "center",
            color: palette.foregroundFaint,
            size: compact ? 10 : 12,
          });
        };
        if (row.clientChecks) check(checks.client, "client's check");
        check(checks.server, "server's check");

        drawLink(view, lane.request, {
          from: -offstage,
          to: view.width + offstage,
          y: requestY,
          radius: () => radius,
          style: request,
          // On the server's side the bad request turns back as the error; it doesn't flash.
          quietLosses: !row.clientChecks,
        });
        drawLink(view, lane.response, {
          from: view.width + offstage,
          to: -offstage,
          y: responseY,
          radius: () => radius,
        });

        // A request the server rejects slows into a U-turn at its check, from the request lane
        // down to the response lane, turning red, and goes back as the status.
        lane.error.latency = turn + (checks.server + offstage) / speed();
        const bend = (responseY - requestY) / 2;
        for (const message of lane.error.flying) {
          const age = lane.error.now - message.departedAt;
          const turned = Math.min(1, age / turn);
          const angle = Math.PI * ease(turned);
          const x =
            age < turn
              ? checks.server + bend * Math.sin(angle)
              : checks.server - speed() * (age - turn);
          drawBall(view, x, requestY + bend * (1 - Math.cos(angle)), radius, {
            fill: mix(palette.message, palette.lost, turned),
            edge: mix(palette.messageEdge, palette.lost, turned),
            alpha: 1,
            ring: turned < 0.5 ? palette.lost : undefined,
            label: turned < 0.5 ? "✕" : undefined,
            text: palette.lost,
          });
        }

        // Each check names the status it fails a bad request with, for a moment.
        const rejected = lane.request.effects.filter((effect) => effect.kind === "lost");
        const latest = rejected[rejected.length - 1];
        const shown = latest ? (lane.request.now - latest.at) / statusShown : 1;
        if (shown < 1) {
          // Centered under the check, but kept clear of the stage's edges.
          const status = "InvalidArgument";
          const size = compact ? 10 : 12;
          const half = textWidth(view, status, { size, weight: 600 }) / 2 + 6;
          const checkX = row.clientChecks ? checks.client : checks.server;
          drawText(
            view,
            status,
            Math.min(view.width - half, Math.max(half, checkX)),
            y + layout.half + 31,
            {
              align: "center",
              color: palette.lost,
              size,
              weight: 600,
              alpha: 1 - shown ** 2,
            },
          );
        }
      });
      drawEnds(view);
    },
  };
}
