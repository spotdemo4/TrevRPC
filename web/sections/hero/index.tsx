import { repository, wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";
import { primaryButton, secondaryButton } from "$lib/ui/button";

import { band, Section } from "../section";
import { createHeroScene } from "./scene";

export function Hero() {
  return (
    <Section
      id="top"
      first
      eyebrow="Protobuf over QUIC"
      title="RPC for networks that misbehave"
      aside={
        <ul class="flex flex-col gap-2 rounded-xl border border-line-subtle bg-surface p-4 text-sm text-foreground-subtle">
          <li>
            <span class="font-semibold text-foreground">Servers</span> in Go, Rust and Erlang, with
            Gleam and Elixir on top
          </li>
          <li>
            <span class="font-semibold text-foreground">Clients</span> in those, Python, Swift,
            Kotlin on Android, and JavaScript in the browser
          </li>
          <li>
            <span class="font-semibold text-foreground">Transports:</span> QUIC, HTTP/3 and
            WebTransport, with TCP fallbacks where UDP is blocked
          </li>
        </ul>
      }
      visual={
        <Stage
          scene={createHeroScene()}
          label="Yellow balls, each a protobuf message, fly both ways across the page through one pipe in six lanes: one QUIC connection carrying many streams at once."
          class={band("h-[18rem] md:h-[22rem]")}
        />
      }
    >
      <p class="text-lg">
        TrevRPC is an RPC framework like gRPC: you write a protobuf service, generate typed code,
        and call it. It runs on QUIC instead of HTTP/2 over TCP, so a lost packet holds up only the
        call it belonged to. It can also compress messages against the ones before them, and drop
        the ones that are stale before they're sent.
      </p>
      <p>Every yellow ball on this page is a protobuf message.</p>
      <div class="flex flex-wrap gap-3 pt-1">
        <a href={wikiPage("Getting-Started")} class={primaryButton}>
          Get started
        </a>
        <a href={repository} class={secondaryButton}>
          Source
        </a>
      </div>
    </Section>
  );
}
