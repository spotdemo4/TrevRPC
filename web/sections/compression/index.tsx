import { compression } from "$lib/data/benchmarks";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Figures, Section } from "../section";
import { createCompressionScene } from "./scene";

// How many times as many records TrevRPC's pipes carry as uncompressed gRPC's, the first lane.
const baseline = compression.wireBytes[0]!.value;
const leads = compression.wireBytes
  .filter((lane) => lane.trevrpc)
  .map((lane) => (baseline / lane.value).toFixed(1))
  .sort();

export function Compression() {
  return (
    <Section
      id="compression"
      eyebrow="Compression"
      title="More messages through the same narrow link"
      aside={
        <Figures
          figures={compression.upload.map((lane) => ({
            label: lane.name,
            value: `${lane.value.toFixed(1)}${compression.uploadUnit}`,
            trevrpc: lane.trevrpc,
          }))}
          caption="Uploading 1 KiB log records on 64 streams over a 100 Mbit/s link with a 20 ms round trip, where the link is the bottleneck. TrevRPC's Rust runtime; gRPC and Connect in Go."
          source={compression.source}
        />
      }
      visual={
        <Stage
          scene={createCompressionScene()}
          label={`Five equal pipes, each packed full of log records whose area is their size on the wire. TrevRPC's records are small enough that its pipes carry ${leads.join(" to ")} times as many as uncompressed gRPC's.`}
          class={band("h-[32rem] md:h-[38rem]")}
        />
      }
    >
      <p>
        gRPC and Connect compress each message on its own, which finds little to squeeze in a small
        one. TrevRPC compresses with zstd against a dictionary trained on your own messages, or,
        with nothing to set up, against the earlier messages of the same stream.
      </p>
      <p>
        Each pipe below is the same constrained link, packed as full as it can be. Every ball is one
        256-byte log record, with as much area as it has bytes on the wire, so the smaller they get,
        the more of them fit through.{" "}
        <a href={wikiPage("Compression")} class="text-link hover:underline">
          How compression works
        </a>
      </p>
    </Section>
  );
}
