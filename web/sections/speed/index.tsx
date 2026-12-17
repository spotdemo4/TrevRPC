import { caveats, comparisons } from "$lib/data/benchmarks";
import { Stage } from "$lib/stage";
import { For } from "solid-js";

import { band, Section } from "../section";
import { createSpeedScene } from "./scene";

export function Speed() {
  return (
    <Section
      id="speed"
      eyebrow="Speed"
      title="Against gRPC and Connect"
      aside={
        <details class="rounded-xl border border-line-subtle bg-surface p-3 text-sm text-foreground-subtle">
          <summary class="cursor-pointer font-medium text-foreground-muted">
            Where TrevRPC isn't ahead
          </summary>
          <ul class="mt-2 flex list-disc flex-col gap-1 pl-5">
            <For each={caveats}>{(caveat) => <li>{caveat}</li>}</For>
          </ul>
        </details>
      }
      visual={
        <For each={comparisons}>
          {(comparison) => (
            <figure class="flex flex-col gap-3">
              <figcaption class="mx-auto flex w-full max-w-6xl flex-col gap-1 px-4 md:px-8">
                <h3 class="text-lg font-semibold text-foreground">{comparison.title}</h3>
                <p class="max-w-prose text-sm text-foreground-subtle">
                  {comparison.setup}{" "}
                  <a href={comparison.source} class="text-link hover:underline">
                    Benchmarks
                  </a>
                </p>
              </figcaption>
              <Stage
                scene={createSpeedScene(comparison)}
                label={`A race between ${comparison.lanes.map((lane) => lane.name).join(", ")}, each pipe delivering messages at its measured rate relative to the others, with a bar under each filling as its messages arrive.`}
                class={band("h-[17rem] md:h-[18rem]")}
              />
            </figure>
          )}
        </For>
      }
    >
      <p>
        Each pipe runs at its measured rate, slowed down so that you can see every message. The
        numbers are from TrevRPC's own load benchmarks, which run the same services on each
        framework, on one machine.
      </p>
    </Section>
  );
}
