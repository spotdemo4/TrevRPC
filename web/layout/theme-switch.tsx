import { createSignal } from "solid-js";

function applyTheme(dark: boolean) {
  document.documentElement.classList.toggle("dark", dark);
  document.documentElement.classList.toggle("light", !dark);
  document
    .querySelector("#theme-color")
    ?.setAttribute(
      "content",
      getComputedStyle(document.documentElement).getPropertyValue("--color-background").trim(),
    );

  try {
    localStorage.setItem("theme", dark ? "dark" : "light");
  } catch {
    // Theme changes still work when storage is unavailable.
  }
}

/** Switches between the light and dark themes, and remembers the choice. */
export function ThemeSwitch() {
  const [dark, setDark] = createSignal(document.documentElement.classList.contains("dark"));

  return (
    <button
      type="button"
      class="flex size-9 items-center justify-center rounded-full text-foreground-subtle transition-colors hover:bg-fill-subtle hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring"
      aria-label={dark() ? "Switch to the light theme" : "Switch to the dark theme"}
      onClick={() => {
        const next = !dark();
        setDark(next);
        applyTheme(next);
      }}
    >
      <svg
        viewBox="0 0 24 24"
        class="size-5"
        fill="none"
        stroke="currentColor"
        stroke-width="2"
        stroke-linecap="round"
        stroke-linejoin="round"
        aria-hidden="true"
      >
        {dark() ? (
          // sun, from Lucide (https://lucide.dev), ISC License
          <>
            <circle cx="12" cy="12" r="4" />
            <path d="M12 2v2M12 20v2m-7.07-14.07 1.41 1.41m11.32 11.32 1.41 1.41M2 12h2m16 0h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41" />
          </>
        ) : (
          // moon, from Lucide (https://lucide.dev), ISC License
          <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z" />
        )}
      </svg>
    </button>
  );
}
