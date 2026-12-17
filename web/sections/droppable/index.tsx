import { Code } from "$lib/code";
import { liveFrames } from "$lib/data/benchmarks";
import { Stage } from "$lib/stage";

import { band, Section } from "../section";
import camera from "./camera.proto?highlight";
import { createDroppableScene } from "./scene";

export function Droppable() {
  return (
    <Section
      id="droppable"
      eyebrow="Droppable messages"
      title="Live data stays live"
      aside={
        <>
          <Code snippet={camera} />
          <p class="text-sm text-foreground-subtle">
            Over a link that loses about 3% of its packets, live frames from the Go and Rust servers
            were {liveFrames.droppableAge} old at the median when droppable, against{" "}
            {liveFrames.streamAge} on a stream.{" "}
            <a href={liveFrames.source} class="text-link hover:underline">
              Streaming media
            </a>
          </p>
        </>
      }
      visual={
        <Stage
          scene={createDroppableScene()}
          label="A camera on the left sends numbered frames to a viewer on the right. Now and then the link narrows and frames queue at the camera. On the stream the queue grows, the frames turn grey with age, and the viewer falls seconds behind. On the droppable call each new frame knocks the queued one out, and the viewer stays close to live."
          class={band("h-[22rem] md:h-[24rem]")}
        />
      }
    >
      <p>
        Video, game state and telemetry are worth nothing once a newer message is ready. On an
        ordinary stream every frame waits its turn, so when the link slows down, frames queue up at
        the sender and the viewer falls further and further behind.
      </p>
      <p>
        Mark a method's responses or requests droppable, and each message travels on a QUIC stream
        of its own. A newer frame supersedes the ones still queued, so a slow link drops frames
        instead of delaying them. Small messages can go as QUIC datagrams instead.
      </p>
    </Section>
  );
}
