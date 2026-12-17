import { repository, wiki, wikiPage } from "$lib/data/links";

import { ThemeSwitch } from "./theme-switch";

const linkClass =
  "rounded-full px-3 py-1.5 text-sm font-medium text-foreground-subtle transition-colors hover:bg-fill-subtle hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring";

/** The site's name, which goes back to the top, and links to the documentation and source. */
export function Header() {
  return (
    <header class="sticky top-0 z-10 border-b border-line-subtle bg-background">
      <div class="mx-auto flex h-14 max-w-6xl items-center justify-between gap-2 px-3 md:px-6">
        <a
          href="#top"
          class="flex items-center gap-2 rounded-full pr-2 text-lg font-bold tracking-tight focus-visible:outline-2 focus-visible:outline-ring"
        >
          <img src="/icon.svg" alt="" class="size-7" />
          TrevRPC
        </a>
        <nav aria-label="Project" class="flex items-center gap-1">
          <a href={wiki} class={linkClass}>
            Docs
          </a>
          <a href={wikiPage("Benchmarks")} class={[linkClass, "hidden sm:block"]}>
            Benchmarks
          </a>
          <a href={repository} class={linkClass}>
            Source
          </a>
          <ThemeSwitch />
        </nav>
      </div>
    </header>
  );
}
