import { Code } from "$lib/code";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Section } from "../section";
import { createValidationScene } from "./scene";
import signup from "./signup.proto?highlight";

export function Validation() {
  return (
    <Section
      id="validation"
      eyebrow="Validation"
      title="Bad requests stop at the door"
      aside={
        <>
          <Code snippet={signup} />
          <p class="text-sm text-foreground-subtle">
            A check costs a few microseconds a request: about 3 µs in Go with standard rules. Routes
            whose requests have no rules pay nothing.{" "}
            <a
              href={wikiPage("Benchmarks", "request-validation")}
              class="text-link hover:underline"
            >
              Benchmarks
            </a>
          </p>
        </>
      }
      visual={
        <Stage
          scene={createValidationScene()}
          label="Requests fly from the client to the server, and some, marked with a cross, break their rules. Where only the server checks, a bad request crosses to the server and a red error comes back. Where the client checks too, a bad request flashes red and stops just after it leaves the client."
          class={band("h-[20rem] md:h-[22rem]")}
        />
      }
    >
      <p>
        Put{" "}
        <a href="https://buf.build/bufbuild/protovalidate" class="text-link hover:underline">
          buf.validate
        </a>{" "}
        rules on your request messages, and Go, Rust and Erlang servers check every request against
        them before your handler sees it. A request that breaks them fails with{" "}
        <code class="font-mono text-sm">InvalidArgument</code>, and the violations field by field.
      </p>
      <p>
        Clients can check the same rules before they send. A bad request then fails at once, with
        the status the server would have sent, and never costs a round trip. Servers still check:
        other clients can skip it.
      </p>
    </Section>
  );
}
