import { World, type Link, type Message } from "$lib/sim";
import {
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawText,
  isCompact,
  layoutRows,
  type BallStyle,
  type Scene,
} from "$lib/stage";

/** Seconds a message takes to cross the stage. */
const latency = 1.1;
/**
 * Seconds after starting QUIC that the client starts the fallback too, standing for its 300 ms. It
 * is longer than a handshake takes to cross, so that on an open network QUIC is ready first.
 */
const fallbackDelay = 1.4;
/** Seconds each attempt lasts, after which the client starts over on the other kind of network. */
const cycle = 6.5;
/** Seconds between the calls the client makes once connected. */
const callInterval = 0.28;
/** Where the firewall stands across the QUIC pipe, as a fraction of the stage's width. */
const wallAt = 0.55;

type Packet = { handshake: boolean };

type Transport = {
  name: string;
  short: string;
  request: Link<Packet>;
  response: Link<Packet>;
};

type Attempt = {
  world: World;
  /** Whether UDP is blocked, as by a firewall, on this attempt. */
  blocked: boolean;
  quic: Transport;
  tcp: Transport;
  connected: Transport | null;
  /** Whether the client has started the fallback. */
  fallback: boolean;
};

/**
 * A client connecting where UDP may be blocked. It starts QUIC, and the TCP fallback a moment
 * later unless QUIC is ready by then; whichever connects first carries the calls. Attempts take
 * turns: on an open network QUIC wins at once, and where a firewall drops UDP the fallback does.
 */
export function createFallbackScene(): Scene {
  let width = 1000;
  let attempts = 0;
  let attempt: Attempt;

  const start = () => {
    const world = new World();
    const blocked = attempts++ % 2 === 1;
    const transport = (name: string, short: string, udp: boolean): Transport => {
      const response = world.link<Packet>({ latency });
      const request = world.link<Packet>({
        latency,
        // The firewall drops what QUIC sends on a blocked network.
        lossAt: () => (udp && blocked ? (wallAt * width + 40) / (width + 80) : null),
        onDeliver: (message) => {
          if (!message.data.handshake) {
            world.after(0.1, () => response.send({ data: { handshake: false } }));
          } else if (!current.connected) {
            current.connected = self;
            world.every(callInterval, () => {
              self.request.send({ data: { handshake: false } });
            });
          }
        },
      });
      const self = { name, short, request, response };
      return self;
    };
    const current: Attempt = {
      world,
      blocked,
      quic: transport("QUIC over UDP", "QUIC", true),
      tcp: transport("QMux over TLS over TCP, the fallback", "QMux over TCP", false),
      connected: null,
      fallback: false,
    };
    current.quic.request.send({ data: { handshake: true } });
    world.after(fallbackDelay, () => {
      if (current.connected) return;
      current.fallback = true;
      current.tcp.request.send({ data: { handshake: true } });
    });
    attempt = current;
  };
  start();

  return {
    step(dt) {
      attempt.world.advance(dt);
      if (attempt.world.now > cycle) start();
    },
    draw(view) {
      width = view.width;
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: 2,
        below: 18,
        maxRowHeight: 150,
        half: (rowHeight) => Math.min(rowHeight * 0.2, 24),
      });
      const radius = layout.half * 0.38;
      // The handshake is no protobuf message: it is drawn hollow.
      const style = (message: Message<Packet>, base: BallStyle): BallStyle =>
        message.data.handshake
          ? { ...base, fill: palette.surface, edge: palette.foreground }
          : base;

      [attempt.quic, attempt.tcp].forEach((transport, index) => {
        const y = layout.rows[index]!;
        const udp = transport === attempt.quic;
        const active = attempt.connected === transport;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, compact ? transport.short : transport.name, {
          color: active ? palette.foreground : palette.foregroundSubtle,
        });

        let status = "";
        let color = palette.foregroundFaint;
        if (active) {
          status = "connected: carrying the calls";
          color = palette.foreground;
        } else if (udp && attempt.blocked && transport.request.lost > 0) {
          status = "no answer";
          color = palette.lost;
        } else if (!udp && attempt.connected) {
          status = "not needed";
        } else if (!udp && !attempt.fallback) {
          status = "starts if QUIC isn't ready soon";
        }
        drawText(view, status, layout.right, y + layout.half + 17, {
          align: "right",
          color,
          size: compact ? 11 : 12,
          weight: active ? 600 : 500,
        });

        drawLink(view, transport.request, {
          from: -40,
          to: view.width + 40,
          y: y - layout.half * 0.42,
          radius: () => radius,
          style,
        });
        drawLink(view, transport.response, {
          from: view.width + 40,
          to: -40,
          y: y + layout.half * 0.42,
          radius: () => radius,
          style,
        });

        if (udp && attempt.blocked) {
          // The firewall that drops UDP.
          const x = view.width * wallAt;
          const { ctx } = view;
          ctx.save();
          ctx.fillStyle = palette.lost;
          ctx.fillRect(x - 3, y - layout.half - 6, 6, layout.half * 2 + 12);
          ctx.restore();
          drawText(view, "firewall drops UDP", x, y + layout.half + 22, {
            align: "center",
            color: palette.lost,
            size: compact ? 11 : 12,
            weight: 600,
          });
        }
      });
      drawEnds(view);
    },
  };
}
