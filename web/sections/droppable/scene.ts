import { World, type Link, type Message } from "$lib/sim";
import {
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawText,
  isCompact,
  layoutRows,
  mix,
  type BallStyle,
  type Scene,
} from "$lib/stage";

/** Frames a second the camera sends. */
const fps = 4;
/** Frames a second the link carries normally, and while it is congested. */
const capacity = 6;
const congestedCapacity = 1.6;
/** The congestion repeats every `cycle` seconds, from `congestedFrom` to `congestedUntil`. */
const cycle = 16;
const congestedFrom = 2;
const congestedUntil = 7.5;
/** How long a frame has waited to be sent, in seconds, when it is drawn fully stale. */
const staleWait = 2.5;

type Frame = { number: number; capturedAt: number };

type Row = {
  name: string;
  short: string;
  /** Whether the sender drops the frames still queued when it has a newer one. */
  supersede: boolean;
};

const rows: Row[] = [
  {
    name: "A stream: every frame waits its turn",
    short: "A stream",
    supersede: false,
  },
  {
    name: "Droppable: a newer frame supersedes the queued one",
    short: "Droppable",
    supersede: true,
  },
];

type Lane = {
  /** From the camera to its send queue. */
  camera: Link<Frame>;
  /** From the send queue over the network to the viewer. */
  network: Link<Frame>;
  shown: Frame | null;
};

/**
 * A camera streaming frames to a viewer over a link that is congested now and then. Frames queue
 * at the camera for the link. On the stream every frame waits its turn, so the queue grows and the
 * viewer falls behind; on the droppable call each new frame supersedes the one still queued, which
 * falls out, so the viewer stays close to live.
 */
export function createDroppableScene(): Scene {
  const world = new World();
  const lanes: Lane[] = rows.map((row) => {
    const lane: Lane = {
      shown: null,
      network: world.link<Frame>({
        latency: 1.8,
        bandwidth: capacity,
        linger: 0.8,
        onDeliver: (message) => {
          // A droppable direction can reorder frames, so the viewer skips one older than it shows.
          if (lane.shown && lane.shown.number > message.data.number) return;
          lane.shown = message.data;
        },
      }),
      camera: world.link<Frame>({
        latency: 1,
        onDeliver: (message) => {
          if (row.supersede) lane.network.supersede();
          lane.network.send({ data: message.data });
        },
      }),
    };
    return lane;
  });

  let frame = 0;
  world.every(1 / fps, () => {
    const data = { number: frame++, capturedAt: world.now };
    for (const lane of lanes) lane.camera.send({ data });
  });

  const congested = () => {
    const phase = world.now % cycle;
    return phase >= congestedFrom && phase < congestedUntil;
  };
  world.every(0.1, () => {
    for (const lane of lanes) lane.network.bandwidth = congested() ? congestedCapacity : capacity;
  });

  return {
    step: (dt) => world.advance(dt),
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 24,
        maxRowHeight: 170,
        half: (rowHeight) => Math.min(rowHeight * 0.17, 20),
      });
      const isCongested = congested();
      // Where the camera's send queue hands frames to the network, which narrows from there.
      const handoff = view.width * (compact ? 0.45 : 0.4);
      const full = layout.half;
      const narrow = full * (isCongested ? 0.6 : 0.78);
      // Frames leave the queue up to `capacity` a second, so they must be small enough to fit that
      // far apart at the speed they cross, or they would overlap however they were drawn.
      const crossing = (view.width + 40 - handoff) / lanes[0]!.network.latency;
      const radius = Math.max(4, Math.min(full * 0.52, (crossing / capacity - 4) / 2));
      // How long a frame waited in the send queue, which is how far behind live it falls: the
      // network link's messages were sent to it when they reached the queue.
      const waited = (message: Message<Frame>) =>
        ((message.state === "queued" ? world.now : message.departedAt) - message.sentAt) /
        staleWait;

      rows.forEach((row, index) => {
        const lane = lanes[index]!;
        const y = layout.rows[index]!;
        drawPipe(view, y, [
          { x: -2, half: full },
          { x: handoff - 14, half: full },
          { x: handoff + 10, half: narrow },
          { x: view.width + 2, half: narrow },
        ]);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        const look = (wait: (message: Message<Frame>) => number) => ({
          style: (message: Message<Frame>, base: BallStyle) => ({
            ...base,
            fill: mix(palette.message, palette.messageStale, wait(message)),
            edge: mix(palette.messageEdge, palette.foregroundFaint, wait(message)),
            label: String(message.data.number % 100),
            text: palette.messageForeground,
          }),
          radius: () => radius,
        });
        const tail = drawLink(view, lane.network, {
          ...look(waited),
          from: handoff,
          to: view.width + 40,
          y,
        });
        drawLink(view, lane.camera, {
          ...look(() => 0),
          from: -40,
          to: handoff,
          y,
          barrier: tail,
          handoff: true,
        });

        const size = compact ? 10 : 12;
        const waiting = lane.network.queue.length;
        drawText(
          view,
          waiting === 0 ? "send queue empty" : `${waiting} queued to send`,
          handoff - 8,
          y + full + 17,
          {
            align: "right",
            color: waiting > 2 ? palette.blocked : palette.foregroundFaint,
            size,
            weight: waiting > 2 ? 600 : 500,
          },
        );
        drawText(
          view,
          isCongested ? `congested: ${congestedCapacity} frames/s` : `link: ${capacity} frames/s`,
          handoff + 8,
          y + full + 17,
          { color: isCongested ? palette.blocked : palette.foregroundFaint, size },
        );
        // How far the viewer is behind live: how old its frame is, less the time any frame takes
        // to cross the animation.
        const shown = lane.shown;
        const transit = lane.camera.latency + lane.network.latency;
        const behind = shown ? Math.max(0, world.now - shown.capturedAt - transit) : 0;
        drawRowLabel(
          view,
          layout,
          y,
          shown ? `showing frame ${shown.number % 100}, ${behind.toFixed(1)} s behind live` : "",
          {
            side: "right",
            color: behind > 2 ? palette.blocked : palette.foregroundSubtle,
            weight: 600,
            size,
          },
        );
      });
      drawEnds(view, "Camera", "Viewer");
    },
  };
}
