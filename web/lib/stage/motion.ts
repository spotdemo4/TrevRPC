import { createSignal } from "solid-js";

const query = window.matchMedia("(prefers-reduced-motion: reduce)");
const [reducedMotion, setReducedMotion] = createSignal(query.matches);
query.addEventListener("change", (event) => setReducedMotion(event.matches));

/** Whether the visitor asked for less motion, in which case animations wait to be played. */
export { reducedMotion };
