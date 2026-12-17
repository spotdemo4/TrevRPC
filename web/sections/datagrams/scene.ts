import type { Scene } from "$lib/stage";

import { createLossyScene } from "../loss/scene";

/**
 * State sent at a fixed rate over a lossy link, once on a stream, where a lost message holds up
 * the ones after it until it is resent, and once as datagrams, where it is just gone.
 */
export function createDatagramsScene(): Scene {
  return createLossyScene({
    streams: 1,
    rate: 6,
    rows: [
      {
        name: "A stream: a lost message holds up every one after it",
        short: "A stream",
        scope: "stream",
      },
      {
        name: "Datagrams: a lost message is gone, and the rest arrive on time",
        short: "Datagrams",
        scope: "none",
      },
    ],
  });
}
