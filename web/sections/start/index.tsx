import { Code } from "$lib/code";
import { repository, wikiPage } from "$lib/data/links";
import { primaryButton, secondaryButton } from "$lib/ui/button";
import { For } from "solid-js";

import { Section } from "../section";
import generate from "./generate.shell?highlight";

const guides = [
  { name: "Go", href: wikiPage("Go-Guide") },
  { name: "Rust", href: wikiPage("Rust-Guide") },
  { name: "Erlang, Gleam, Elixir", href: wikiPage("Erlang-Guide") },
  { name: "JavaScript", href: wikiPage("JavaScript-Guide") },
  { name: "Kotlin", href: wikiPage("Kotlin-Guide") },
  { name: "Python", href: wikiPage("Python-Guide") },
  { name: "Swift", href: `${repository}/src/branch/main/trevrpc-swift` },
];

const reading = [
  { name: "Benchmarks", page: "Benchmarks" },
  { name: "Protocol and wire format", page: "Protocol-and-Wire-Format" },
  { name: "TCP fallback", page: "TCP-Fallback" },
  { name: "Current limitations", page: "Current-Limitations" },
];

const linkClass =
  "rounded-lg border border-line-subtle bg-surface px-3 py-2 text-sm font-medium text-foreground transition-colors hover:border-line-strong focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring";

export function Start() {
  return (
    <Section
      id="start"
      eyebrow="Get started"
      title="From a .proto to a running service"
      aside={
        <div class="flex w-full flex-col gap-4">
          <Code snippet={generate} class="p-4" />
          <nav aria-label="Language guides" class="grid grid-cols-2 gap-2 sm:grid-cols-3">
            <For each={guides}>
              {(guide) => (
                <a href={guide.href} class={linkClass}>
                  {guide.name}
                </a>
              )}
            </For>
          </nav>
          <nav aria-label="Further reading" class="flex flex-wrap gap-x-4 gap-y-1 text-sm">
            <For each={reading}>
              {(page) => (
                <a href={wikiPage(page.page)} class="text-link hover:underline">
                  {page.name}
                </a>
              )}
            </For>
          </nav>
        </div>
      }
    >
      <p>
        Write a protobuf service, generate code with the <code class="font-mono">trevrpc</code> CLI,
        and serve it from Go, Rust or Erlang. Clients in any of the supported languages call it over
        QUIC, and fall back to TCP on their own where UDP is blocked.
      </p>
      <p>
        TrevRPC is early: it speaks its own protocol rather than gRPC's, and only runtimes of the
        same version are sure to work together until 2.0.
      </p>
      <div class="flex flex-wrap gap-3 pt-1">
        <a href={wikiPage("Getting-Started")} class={primaryButton}>
          Getting started
        </a>
        <a href={repository} class={secondaryButton}>
          Source
        </a>
      </div>
    </Section>
  );
}
