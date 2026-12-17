import { World, type Link } from "$lib/sim";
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

const latency = 2;
/** Seconds between the messages of a stream. */
const spacing = 0.2;
/** Seconds a call waits after it ends before it starts again. */
const rest = 1.2;
const streamed = 4;

type Handlers = {
  /** Called with how many requests of this call the server has had. */
  onRequest: (count: number) => void;
  /** Called with how many responses of this call the client has had. */
  onResponse: (count: number) => void;
};

type Call = {
  name: string;
  shape: string;
  request: Link;
  response: Link;
};

/** The four kinds of call, each looping: requests cross to the server above, responses come back below. */
export function createCallsScene(): Scene {
  const world = new World();
  const calls: Call[] = [];

  const call = (
    name: string,
    shape: string,
    script: (request: Link, response: Link, start: () => void) => Handlers,
  ) => {
    let requests = 0;
    let responses = 0;
    const handlers: Handlers = { onRequest: () => {}, onResponse: () => {} };
    const request: Link = world.link({ latency, onDeliver: () => handlers.onRequest(++requests) });
    const response: Link = world.link({
      latency,
      onDeliver: () => handlers.onResponse(++responses),
    });
    const start = () => {
      requests = 0;
      responses = 0;
      Object.assign(handlers, script(request, response, start));
    };
    calls.push({ name, shape, request, response });
    return start;
  };

  const send = (link: Link, count: number) => {
    for (let i = 0; i < count; i++) world.after(i * spacing, () => link.send({ data: undefined }));
  };

  const starts = [
    call("Unary", "Req → Res", (request, response, start) => {
      send(request, 1);
      return {
        onRequest: () => send(response, 1),
        onResponse: () => world.after(rest, start),
      };
    }),
    call("Server streaming", "Req → stream Res", (request, response, start) => {
      send(request, 1);
      return {
        onRequest: () => send(response, streamed),
        onResponse: (index) => index === streamed && world.after(rest, start),
      };
    }),
    call("Client streaming", "stream Req → Res", (request, response, start) => {
      send(request, streamed);
      return {
        onRequest: (index) => index === streamed && send(response, 1),
        onResponse: () => world.after(rest, start),
      };
    }),
    call("Bidirectional streaming", "stream Req → stream Res", (request, response) => {
      // The client keeps talking, and the server answers each message as it arrives.
      world.every(spacing * 2.5, () => {
        request.send({ data: undefined });
      });
      return {
        onRequest: () => world.after(spacing / 2, () => response.send({ data: undefined })),
        onResponse: () => {},
      };
    }),
  ];
  starts.forEach((start, index) => world.after(index * 0.3, start));

  return {
    step: (dt) => world.advance(dt),
    draw(view) {
      const layout = layoutRows(view, {
        rows: calls.length,
        maxRowHeight: 96,
        half: (rowHeight) => Math.min(rowHeight * 0.26, 20),
      });
      const compact = isCompact(view);
      calls.forEach((call, row) => {
        const y = layout.rows[row]!;
        const half = layout.half;
        const radius = half * 0.42;
        drawPipe(view, y, half);
        drawRowLabel(view, layout, y, call.name);
        drawRowLabel(view, layout, y, call.shape, {
          side: "right",
          color: view.palette.foregroundFaint,
          weight: 500,
          size: compact ? 10 : 12,
        });
        drawLink(view, call.request, {
          ...across(view, "server"),
          y: y - half * 0.45,
          radius: () => radius,
        });
        drawLink(view, call.response, {
          ...across(view, "client"),
          y: y + half * 0.45,
          radius: () => radius,
        });
      });
      drawEnds(view);
    },
  };
}
