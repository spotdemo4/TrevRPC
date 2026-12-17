import { Code } from "$lib/code";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Section } from "../section";
import greeter from "./greeter.proto?highlight";
import { createCallsScene } from "./scene";

export function Calls() {
  return (
    <Section
      id="calls"
      eyebrow="Calls"
      title="Every kind of call gRPC has"
      aside={<Code snippet={greeter} />}
      visual={
        <Stage
          scene={createCallsScene()}
          label="Four pipes, one for each kind of call. Unary: one message to the server and one back. Server streaming: one message to the server and several back. Client streaming: several to the server and one back. Bidirectional streaming: messages flowing both ways at once."
          class={band("h-[24rem] md:h-[27rem]")}
        />
      }
    >
      <p>
        A TrevRPC service is a protobuf service, with the same four kinds of method as gRPC. Each
        call is a QUIC stream of its own: requests fly to the server on the right along the top of
        each pipe, and responses come back underneath.
      </p>
      <p class="text-sm">
        Calls carry deadlines, metadata and status codes, and the code generated for each language
        is typed.{" "}
        <a href={wikiPage("Getting-Started")} class="text-link hover:underline">
          Getting started
        </a>
      </p>
    </Section>
  );
}
