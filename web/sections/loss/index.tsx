import { lossyUnary } from "$lib/data/benchmarks";
import { Stage } from "$lib/stage";

import { band, Figures, Section } from "../section";
import { createLossScene, lossRate } from "./scene";

export function Loss() {
  return (
    <Section
      id="loss"
      eyebrow="Lost packets"
      title="A lost packet holds up one call, not all of them"
      aside={
        <Figures
          figures={lossyUnary.lanes.map((lane) => ({
            label: lane.name,
            value: `${lossyUnary.format(lane.value)} ${lossyUnary.unit}`,
            trevrpc: lane.trevrpc,
          }))}
          caption={lossyUnary.setup}
          source={lossyUnary.source}
        />
      }
      visual={
        <Stage
          scene={createLossScene()}
          label="Two pipes carry the same messages from four calls and lose the same ones. In the TCP pipe, every message behind a lost one stops and greys out until the lost one is sent again. In the QUIC pipe each call has its own lane, and only the lost message's lane stops."
          class={band("h-[24rem] md:h-[28rem]")}
        />
      }
    >
      <p>
        gRPC and Connect send every call on a connection through one TCP byte stream. When a packet
        is lost, TCP holds back everything behind it, from every call, until it is sent again.
      </p>
      <p>
        QUIC orders each stream on its own, so the same loss holds up only the call it belonged to.
        A lost message flashes red and leaves a hole. Everything it holds up stops and greys out
        until it is sent again, about a round trip later, and comes back with a red ring.
      </p>
      <p class="text-sm">
        The animation loses about 1 in {Math.round(1 / lossRate)} messages, far more than a real
        link, so that you see it happen. Held-up messages really wait at the server; the animation
        stops them where they are to show what can't move on.
      </p>
    </Section>
  );
}
