import { Code } from "$lib/code";
import { datagrams } from "$lib/data/benchmarks";
import { Stage } from "$lib/stage";

import { lossRate } from "../loss/scene";
import { band, Figures, Section } from "../section";
import game from "./game.proto?highlight";
import { createDatagramsScene } from "./scene";

export function Datagrams() {
  return (
    <Section
      id="datagrams"
      eyebrow="Datagrams"
      title="Real-time state shrugs off loss"
      aside={
        <>
          <Code snippet={game} />
          <Figures
            figures={datagrams.lanes.map((lane) => ({
              label: lane.name,
              value: `${lane.value} ${datagrams.unit}`,
              trevrpc: lane.trevrpc,
            }))}
            caption="The 99th-percentile round trip of 64 Go streams each sending 25 messages a second over a 20 ms round trip with about 3% loss in bursts. gRPC and Connect have nothing like datagrams; TrevRPC's QMux stands in for their stream over TCP."
            source={datagrams.source}
          />
        </>
      }
      visual={
        <Stage
          scene={createDatagramsScene()}
          label="Two pipes carry the same stream of messages and lose the same ones. On the stream, the messages after a lost one stop and grey out until it is sent again. As datagrams, a lost message flashes red and is gone, and the rest fly on."
          class={band("h-[17rem] md:h-[19rem]")}
        />
      }
    >
      <p>
        Game state, voice and telemetry are sent at a fixed rate, and a message that arrives late is
        worth no more than one that never arrives. On a stream, a lost message holds up every one
        after it until it is sent again.
      </p>
      <p>
        Datagram messages are never resent, so none waits for a lost one: the rest arrive on time,
        and the next update takes the lost one's place. Messages too big for a datagram travel as
        droppable ones.
      </p>
      <p class="text-sm">
        As above, the animation loses about 1 in {Math.round(1 / lossRate)} messages.
      </p>
    </Section>
  );
}
