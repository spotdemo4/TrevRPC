import { For } from "solid-js";

import type { Snippet } from "./snippet";

/**
 * A highlighted snippet in a box. A line too long for it wraps, and goes on indented under itself,
 * so that code keeps its formatter's style however narrow the box is.
 */
export function Code(props: { snippet: Snippet; class?: string }) {
  return (
    <pre
      class={[
        "shiki rounded-xl border border-line-subtle bg-surface p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap",
        props.class,
      ]}
    >
      <code>
        <For each={props.snippet.lines}>
          {(line) => (
            <span class="line">
              <For each={line}>{(token) => <span style={token.style}>{token.content}</span>}</For>
              {"\n"}
            </span>
          )}
        </For>
      </code>
    </pre>
  );
}
