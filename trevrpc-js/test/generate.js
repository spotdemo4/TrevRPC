// Generates build/test/gen/ with protoc-gen-es and protoc-gen-trevrpc-js from test/proto/:
// types.proto, a message with every kind of field, methods.proto, whose services set the
// trevrpc.method option in every way the runtime checks, and codec.proto with the proto2 and
// editions files (codec_editions.proto, codec_proto2.proto, codec_edition2024.proto and the
// interop editions.proto), which the codec tests check against protobuf-es.
import { rm } from "node:fs/promises";
import { fileURLToPath } from "node:url";

import { generateEs } from "../tools/generate-es.js";

const protoDir = fileURLToPath(new URL("proto", import.meta.url));
// The interop messages and shared schema options (trevrpc/options.proto) that methods.proto imports.
const interopProtoDir = fileURLToPath(new URL("../../interop/proto", import.meta.url));
const optionsProtoDir = fileURLToPath(new URL("../../proto", import.meta.url));
const outDir = fileURLToPath(new URL("../build/test/gen", import.meta.url));

await rm(fileURLToPath(new URL("../build/test", import.meta.url)), {
  recursive: true,
  force: true,
});
const protoDirs = [protoDir, interopProtoDir, optionsProtoDir];
// Each run is mostly protoc and its plugins, in processes of their own, so they run side by side.
await Promise.all([
  generateEs({
    protoDirs,
    files: [
      "types.proto",
      "methods.proto",
      "codec.proto",
      "codec_editions.proto",
      "codec_proto2.proto",
      "codec_edition2024.proto",
      "interop.proto",
      "editions.proto",
      "trevrpc/options.proto",
    ],
    outDir,
    codecs: true,
  }),
  // The codecs as TypeScript too, which the type check compiles.
  generateEs({
    protoDirs,
    files: [
      "codec.proto",
      "codec_editions.proto",
      "codec_proto2.proto",
      "codec_edition2024.proto",
      "interop.proto",
      "editions.proto",
    ],
    outDir: fileURLToPath(new URL("../build/test/gen-ts", import.meta.url)),
    codecs: true,
    target: "ts",
  }),
]);
