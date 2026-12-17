import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";
import { For } from "solid-js";

import { band, Section } from "../section";
import { createFallbackScene } from "./scene";

const fallbacks = [
  { client: "Go, Rust, Erlang, Python, Swift", primary: "QUIC", fallback: "QMux over TLS" },
  { client: "Browsers", primary: "WebTransport", fallback: "QMux over WebSocket" },
  { client: "Android", primary: "HTTP/3", fallback: "HTTP/2" },
];

export function Fallback() {
  return (
    <Section
      id="fallback"
      eyebrow="TCP fallback"
      title="Works where UDP doesn't"
      aside={
        <figure class="flex flex-col gap-2 rounded-xl border border-line-subtle bg-surface p-3 text-sm">
          <table class="w-full text-left">
            <thead class="text-xs text-foreground-faint">
              <tr>
                <th class="pb-1 font-medium">Client</th>
                <th class="pb-1 font-medium">First</th>
                <th class="pb-1 font-medium">Fallback</th>
              </tr>
            </thead>
            <tbody>
              <For each={fallbacks}>
                {(row) => (
                  <tr class="align-top">
                    <td class="py-0.5 pr-2">{row.client}</td>
                    <td class="py-0.5 pr-2 font-medium text-foreground">{row.primary}</td>
                    <td class="py-0.5">{row.fallback}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
          <figcaption class="text-xs text-foreground-faint">
            One TCP port serves every fallback.{" "}
            <a href={wikiPage("TCP-Fallback")} class="text-link hover:underline">
              TCP fallback
            </a>
          </figcaption>
        </figure>
      }
      visual={
        <Stage
          scene={createFallbackScene()}
          label="A client connects to a server over two pipes, QUIC on top and TCP below, taking turns between an open network and one with a firewall across the QUIC pipe. On the open network, the hollow handshake ball crosses the QUIC pipe and the calls follow it. Behind the firewall, the handshake stops at the wall; a moment later the client starts a handshake on the TCP pipe, and the calls go that way."
          class={band("h-[20rem] md:h-[22rem]")}
        />
      }
    >
      <p>
        QUIC runs over UDP, which some networks block or throttle. TrevRPC's clients start QUIC
        first and, if it isn't ready 300 ms later, race a TCP fallback beside it; on Android, Cronet
        makes that choice. Whichever connects first carries the calls. The hollow ball is the
        handshake.
      </p>
      <p>
        Services, statuses and limits are the same over either: only the transport underneath
        changes. A client that fell back keeps using TCP when it reconnects, and tries QUIC again
        after five minutes.
      </p>
    </Section>
  );
}
