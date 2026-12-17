import type { JSX } from "@solidjs/web";
import { children, For, Show } from "solid-js";

type SectionProps = {
  id: string;
  /** A few words above the title that say what the section is about. */
  eyebrow: string;
  title: string;
  /** Whether this is the page's first section, whose title is the page's heading. */
  first?: boolean;
  /** The text under the title. */
  children: JSX.Element;
  /** Figures or code beside the text on a wide screen, and under it on a narrow one. */
  aside?: JSX.Element;
  /** The animation, the full width of the page under the text, which its messages fly across. */
  visual?: JSX.Element;
};

/** One section of the page: its title and text in the page's column, then its animation. */
export function Section(props: SectionProps) {
  const titleId = () => `${props.id}-title`;
  // A JSX prop makes new elements each time it is read, so each is read once.
  const aside = children(() => props.aside);
  const visual = children(() => props.visual);
  const titleClass = () =>
    props.first
      ? "text-4xl leading-tight font-bold tracking-tight text-balance md:text-6xl"
      : "text-3xl leading-tight font-bold tracking-tight text-balance md:text-4xl";

  return (
    <section id={props.id} aria-labelledby={titleId()} class="scroll-mt-14 py-12 md:py-20">
      <div class="mx-auto grid max-w-6xl grid-cols-[minmax(0,1fr)] gap-6 px-4 md:grid-cols-[minmax(0,1fr)_minmax(0,24rem)] md:gap-12 md:px-8">
        <div class="flex max-w-prose flex-col gap-3">
          <p class="text-xs font-semibold tracking-widest text-foreground-faint uppercase">
            {props.eyebrow}
          </p>
          <Show
            when={props.first}
            fallback={
              <h2 id={titleId()} class={titleClass()}>
                {props.title}
              </h2>
            }
          >
            <h1 id={titleId()} class={titleClass()}>
              {props.title}
            </h1>
          </Show>
          <div class="flex flex-col gap-3 text-foreground-subtle">{props.children}</div>
        </div>
        <Show when={aside()}>
          <div class="flex flex-col gap-3 md:self-end">{aside()}</div>
        </Show>
      </div>
      <Show when={visual()}>
        <div class="mt-8 flex flex-col gap-8 md:mt-10">{visual()}</div>
      </Show>
    </section>
  );
}

/**
 * The band an animation fills: the page's full width, `height` tall. Its stage paints the same
 * color, the surface at 60% over the background, on its opaque canvas.
 */
export function band(height: string): string {
  return `${height} w-full border-y border-line-subtle bg-surface/60`;
}

export type Figure = { label: string; value: string; trevrpc?: boolean };

/** Measured figures for a section, with a link to where they come from. */
export function Figures(props: { figures: Figure[]; caption: string; source: string }) {
  return (
    <figure class="flex flex-col gap-2 rounded-xl border border-line-subtle bg-surface p-3 text-sm">
      <dl class="grid grid-cols-[1fr_auto] gap-x-4 gap-y-1">
        <For each={props.figures}>
          {(figure) => (
            <>
              <dt class={figure.trevrpc ? "font-semibold text-foreground" : ""}>{figure.label}</dt>
              <dd
                class={[
                  "text-right font-mono tabular-nums",
                  figure.trevrpc ? "font-semibold text-foreground" : "",
                ]}
              >
                {figure.value}
              </dd>
            </>
          )}
        </For>
      </dl>
      <figcaption class="text-xs text-foreground-faint">
        {props.caption}{" "}
        <a href={props.source} class="text-link hover:underline" target="_blank" rel="noopener">
          Benchmarks
        </a>
      </figcaption>
    </figure>
  );
}
