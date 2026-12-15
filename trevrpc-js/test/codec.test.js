// The codecs of protoc-gen-trevrpc-js against protobuf-es: for random messages of every type in
// test/proto/codec.proto, a codec must encode to the bytes toBinary() produces and decode to what
// fromBinary() returns, key order and `$unknown` included, and reject exactly the inputs and
// values protobuf-es rejects. Most tests run a codec's read and write bare, without the
// protobuf-es fallback of its encode() and decode(), so that a codec bug can't hide behind it.
import assert from "node:assert/strict";
import test from "node:test";

import {
  ScalarType,
  create,
  fromBinary,
  getExtension,
  mergeFromBinary,
  setExtension,
  toBinary,
} from "@bufbuild/protobuf";
import { timestampFromMs } from "@bufbuild/protobuf/wkt";

import * as e2024Pb from "../build/test/gen/codec_edition2024_pb.js";
import * as e2024Gen from "../build/test/gen/codec_edition2024_trevrpc.js";
import * as editionsPb from "../build/test/gen/codec_editions_pb.js";
import * as editionsGen from "../build/test/gen/codec_editions_trevrpc.js";
import * as pb from "../build/test/gen/codec_pb.js";
import * as proto2Pb from "../build/test/gen/codec_proto2_pb.js";
import * as proto2Gen from "../build/test/gen/codec_proto2_trevrpc.js";
import * as gen from "../build/test/gen/codec_trevrpc.js";
import * as interopEditionsPb from "../build/test/gen/editions_pb.js";
import * as interopEditionsGen from "../build/test/gen/editions_trevrpc.js";
import * as interopPb from "../build/test/gen/interop_pb.js";
import * as interopGen from "../build/test/gen/interop_trevrpc.js";
import * as methodsPb from "../build/test/gen/methods_pb.js";
import * as methodsGen from "../build/test/gen/methods_trevrpc.js";
import { createClient } from "../src/client.js";
import { Reader, Writer, defineCodec } from "../src/codec.js";
import { FrameType, encodeFrame, encodeMessageFrame, marshalMessage } from "../src/framing.js";
import { FrameHeadroom, HeadroomMin } from "../src/headroom.js";
import { Code } from "../src/status.js";
import { fakeTransport } from "./support.js";

// ---------------------------------------------------------------------------- random values

let seed = 12345;
function rand() {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}
const int = (n) => Math.floor(rand() * n);
const pick = (values) => values[int(values.length)];
const chance = (p) => rand() < p;

const Strings = [
  "",
  "a",
  "hello",
  "São Paulo",
  "Zürich",
  "日本語テキスト",
  "emoji 😀🎉",
  "\u0000nul",
  "\ud800 lone high",
  "lone low \udc00",
  "\ufeffleading byte order mark",
  "\ud800\ue000 lone high before U+E000",
  "\udbff\udfff",
  "日".repeat(42),
  "日".repeat(43),
  // Around the thresholds of the one-byte length prefix and the JS string paths.
  "x".repeat(32),
  "x".repeat(33),
  "x".repeat(42),
  "x".repeat(43),
  "x".repeat(64),
  "x".repeat(65),
  "é".repeat(63),
  "é".repeat(64),
  "é".repeat(65),
  `${"y".repeat(126)}é`,
  "z".repeat(200),
  "ü".repeat(100) + "😀".repeat(30),
  "w".repeat(20000),
  "a".repeat(256),
  "a".repeat(257),
  "é".repeat(256),
  "é".repeat(257),
  `${"a".repeat(255)}😀`,
  `${"😀".repeat(21)}x`,
];
const Int32s = [0, 1, -1, 127, 128, 255, 16383, 16384, 2147483647, -2147483648, -123456];
const Uint32s = [0, 1, 127, 128, 16384, 2097151, 2097152, 268435455, 268435456, 4294967295];
const Doubles = [
  0,
  -0,
  1,
  -1.5,
  1e-300,
  1e300,
  Infinity,
  -Infinity,
  NaN,
  Math.PI,
  Number.MIN_VALUE,
];
const Int64s = [
  0n,
  1n,
  -1n,
  127n,
  128n,
  2n ** 31n,
  -(2n ** 31n),
  2n ** 32n,
  2n ** 63n - 1n,
  -(2n ** 63n),
];
const Uint64s = [0n, 1n, 127n, 128n, 2n ** 32n - 1n, 2n ** 32n, 2n ** 53n + 1n, 2n ** 64n - 1n];

function randomInt64() {
  return chance(0.5)
    ? pick(Int64s)
    : BigInt.asIntN(64, (BigInt(int(2 ** 32)) << 32n) | BigInt(int(2 ** 32)));
}

function randomUint64() {
  return chance(0.5)
    ? pick(Uint64s)
    : BigInt.asUintN(64, (BigInt(int(2 ** 32)) << 32n) | BigInt(int(2 ** 32)));
}

function scalar(type, longAsString = false) {
  switch (type) {
    case ScalarType.INT32:
    case ScalarType.SINT32:
    case ScalarType.SFIXED32:
      return chance(0.5) ? pick(Int32s) : int(2 ** 32) | 0;
    case ScalarType.UINT32:
    case ScalarType.FIXED32:
      return chance(0.5) ? pick(Uint32s) : int(2 ** 32);
    case ScalarType.INT64:
    case ScalarType.SINT64:
    case ScalarType.SFIXED64: {
      const v = randomInt64();
      return longAsString ? String(v) : v;
    }
    case ScalarType.UINT64:
    case ScalarType.FIXED64: {
      const v = randomUint64();
      return longAsString ? String(v) : v;
    }
    case ScalarType.BOOL:
      return chance(0.5);
    case ScalarType.DOUBLE:
      return chance(0.5) ? pick(Doubles) : (rand() - 0.5) * 10 ** int(20);
    case ScalarType.FLOAT:
      return Math.fround(chance(0.5) ? pick(Doubles) : (rand() - 0.5) * 10 ** int(20));
    case ScalarType.STRING:
      if (chance(0.4)) {
        return pick(Strings);
      }
      // ASCII of every short length, which decodes on its own paths, or any UTF-16 units.
      return String.fromCharCode(
        ...Array.from({ length: int(80) }, () => (chance(0.5) ? int(0x80) : int(0x10000))),
      );
    case ScalarType.BYTES:
      return Uint8Array.from({ length: chance(0.1) ? 300 : int(10) }, () => int(256));
  }
  throw new Error(`no generator for scalar type ${type}`);
}

// Closed enums put the values they don't know in `$unknown`, where protobuf-es loses them when the
// message has other unknown fields; a test of those turns them off.
let unknownEnums = true;

function withKnownEnums(fn) {
  unknownEnums = false;
  try {
    return fn();
  } finally {
    unknownEnums = true;
  }
}

function enumValue(field) {
  // Open enums keep values they don't know.
  const unknown = !chance(0.8) && (field.enum.open || unknownEnums);
  return unknown ? int(1000) - 500 : pick(field.enum.values).number;
}

function mapKey(type) {
  return type === ScalarType.BOOL ? String(chance(0.5)) : String(scalar(type));
}

/** A random init object for `desc`, or a message ready to encode when `desc` has a create(). */
function randomInit(desc, depth) {
  const init = {};
  for (const member of desc.members) {
    if (member.kind === "oneof") {
      if (chance(0.25)) {
        continue;
      }
      const field = pick(member.fields);
      if (field.fieldKind === "message" && depth > 3) {
        continue;
      }
      init[member.localName] = { case: field.localName, value: singular(field, depth) };
      continue;
    }
    const field = member;
    // Required fields are always set; toBinary() rejects them otherwise, even when they are
    // messages, which are then empty from some depth on.
    if (field.presence === 3 && field.fieldKind === "message" && depth > 3) {
      init[field.localName] = create(field.message);
      continue;
    }
    if (field.presence !== 3 && chance(0.25)) {
      continue;
    }
    switch (field.fieldKind) {
      case "list":
        init[field.localName] = Array.from({ length: listLength(field, depth) }, () =>
          field.listKind === "message"
            ? randomMessage(field.message, nextDepth(field, depth))
            : field.listKind === "enum"
              ? enumValue(field)
              : scalar(field.scalar, field.longAsString),
        );
        break;
      case "map": {
        const record = {};
        for (let i = 0, n = listLength(field, depth, 5); i < n; i++) {
          record[mapKey(field.mapKey)] =
            field.mapKind === "message"
              ? randomMessage(field.message, nextDepth(field, depth))
              : field.mapKind === "enum"
                ? enumValue(field)
                : scalar(field.scalar);
        }
        init[field.localName] = record;
        break;
      }
      default:
        if (field.fieldKind === "message" && depth > 3) {
          break;
        }
        init[field.localName] = singular(field, depth);
    }
  }
  return init;
}

/**
 * The depth of the messages in a field of a message: further down for messages with many message
 * fields, so that the random trees of types that nest in several ways stay small.
 */
function nextDepth(field, depth) {
  const messageFields = field.parent.members.filter((member) =>
    (member.kind === "oneof" ? member.fields : [member]).some(
      (f) => f.message !== undefined && f.message.typeName.startsWith("google.") === false,
    ),
  ).length;
  return depth + 1 + (messageFields >= 5 ? 1 : 0) + (messageFields >= 8 ? 1 : 0);
}

/** How many elements a random list or map has: none of messages deep down, so trees end. */
function listLength(field, depth, max = 6) {
  const messages = field.listKind === "message" || field.mapKind === "message";
  return messages && depth > 3 ? 0 : int(depth > 2 ? 2 : max);
}

function singular(field, depth) {
  switch (field.fieldKind) {
    case "message":
      return randomMessage(field.message, nextDepth(field, depth));
    case "enum":
      return enumValue(field);
    case "scalar":
      return scalar(field.scalar, field.longAsString);
  }
  throw new Error("not a singular field");
}

/** A random value for a message field, which protobuf-es may represent as something else. */
function randomMessage(desc, depth) {
  switch (desc.typeName) {
    case "google.protobuf.Timestamp":
      return timestampFromMs(int(2 ** 40));
    case "google.protobuf.Value":
      return create(desc, { kind: { case: "stringValue", value: pick(Strings) } });
    case "google.protobuf.ListValue":
      return create(desc, {
        values: [{ kind: { case: "numberValue", value: int(100) } }],
      });
    case "google.protobuf.Struct":
      return { name: pick(Strings), count: int(100), nested: { ok: chance(0.5) } };
    case "google.protobuf.StringValue":
      return pick(Strings);
    case "google.protobuf.Int64Value":
      return randomInt64();
    case "google.protobuf.BytesValue":
      return scalar(ScalarType.BYTES);
    case "google.protobuf.Int32Value":
      return create(desc, { value: int(1000) });
  }
  return create(desc, randomInit(desc, depth));
}

// ------------------------------------------------------------------------------ comparison

/**
 * Describes the first difference between a and b, key order and prototypes included, unless
 * `ordered` is false: a codec adds `$unknown` where it meets the first unknown field, protobuf-es
 * when the message ends.
 */
function difference(a, b, path, ordered = true) {
  if (Object.is(a, b)) {
    return undefined;
  }
  if (a instanceof Uint8Array || b instanceof Uint8Array) {
    if (
      !(a instanceof Uint8Array && b instanceof Uint8Array) ||
      a.length !== b.length ||
      a.some((x, i) => x !== b[i])
    ) {
      return `${path}: bytes differ`;
    }
    return undefined;
  }
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) {
    return `${path}: ${String(a)} !== ${String(b)}`;
  }
  if (Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) {
    return `${path}: prototypes differ`;
  }
  const keysA = Object.keys(a);
  const keysB = Object.keys(b);
  if (!ordered) {
    keysA.sort();
    keysB.sort();
  }
  if (keysA.join() !== keysB.join()) {
    return `${path}: keys [${keysA.join()}] !== [${keysB.join()}]`;
  }
  for (const key of keysA) {
    const found = difference(a[key], b[key], `${path}.${key}`, ordered);
    if (found !== undefined) {
      return found;
    }
  }
  return undefined;
}

function assertSame(actual, expected, what, ordered = true) {
  const found = difference(actual, expected, "message", ordered);
  assert.equal(found, undefined, `${what}: ${found}`);
}

/** The bytes of a varint, such as a tag. */
function varintBytes(n) {
  const bytes = [];
  for (; n > 0x7f; n >>>= 7) {
    bytes.push((n & 0x7f) | 0x80);
  }
  bytes.push(n);
  return bytes;
}

const tag = (no, wireType) => varintBytes(((no << 3) | wireType) >>> 0);
/** The tags that start and end the group of field `no`. */
const start = (no) => tag(no, 3);
const stop = (no) => tag(no, 4);

function attempt(fn) {
  try {
    return { ok: true, value: fn() };
  } catch (error) {
    return { ok: false, error };
  }
}

/** Encodes with the bare codec, so that a failure is the codec's own. */
function encodeBare(codec, message) {
  const writer = new Writer(16);
  codec.write(writer, message);
  return writer.finish();
}

function decodeBare(codec, bytes) {
  return codec.read(new Reader(bytes), bytes.length, 0, undefined);
}

function concat(a, b) {
  const both = new Uint8Array(a.length + b.length);
  both.set(a);
  both.set(b, a.length);
  return both;
}

/** Every codec an editions or proto2 file generated. */
const LegacyCodecs = [editionsGen, proto2Gen, e2024Gen, interopEditionsGen].flatMap((module) =>
  Object.values(module).filter((value) => !Array.isArray(value)),
);
const Codecs = [
  gen.ScalarsCodec,
  gen.ListsCodec,
  gen.MapsCodec,
  gen.OneofsCodec,
  gen.NestedCodec,
  gen.Nested_InnerCodec,
  gen.Nested_Inner_DeepestCodec,
  gen.RecursiveCodec,
  gen.PackedOnlyCodec,
  gen.UnpackedOnlyCodec,
  gen.SubsetCodec,
  gen.ForeignCodec,
  gen.WrappedCodec,
  gen.StructuredCodec,
  gen.HolderCodec,
  ...LegacyCodecs,
];
const Iterations = 300;

// --------------------------------------------------------------------------------- tests

test("codecs encode random messages to the bytes of toBinary and decode them as fromBinary", () => {
  for (const codec of Codecs) {
    const { schema } = codec;
    for (let i = 0; i < Iterations; i++) {
      const message = randomMessage(schema, 0);
      const expected = toBinary(schema, message);
      assert.deepEqual(encodeBare(codec, message), expected, `${schema.typeName} #${i}: encode`);
      assertSame(
        decodeBare(codec, expected),
        fromBinary(schema, expected),
        `${schema.typeName} #${i}: decode`,
      );
    }
  }
});

test("codecs merge concatenated messages as fromBinary does", () => {
  for (const codec of Codecs) {
    const { schema } = codec;
    for (let i = 0; i < Iterations / 4; i++) {
      const both = concat(
        toBinary(schema, randomMessage(schema, 0)),
        toBinary(schema, randomMessage(schema, 0)),
      );
      assertSame(decodeBare(codec, both), fromBinary(schema, both), `${schema.typeName} #${i}`);
    }
  }
});

test("codecs decode a message merged into an existing message", () => {
  for (let i = 0; i < Iterations / 4; i++) {
    const into = randomMessage(pb.NestedSchema, 0);
    const bytes = toBinary(pb.NestedSchema, randomMessage(pb.NestedSchema, 0));
    const expected = mergeFromBinary(pb.NestedSchema, structuredClone(into), bytes);
    const merged = gen.NestedCodec.read(new Reader(bytes), bytes.length, 0, into);
    assert.equal(merged, into);
    assertSame(merged, expected, `#${i}`);
  }
});

test("packed and unpacked repeated fields decode each other's encoding", () => {
  for (let i = 0; i < Iterations; i++) {
    const init = {
      v: Array.from({ length: int(8) }, () => scalar(ScalarType.INT32)),
      d: Array.from({ length: int(8) }, () => scalar(ScalarType.DOUBLE)),
      s: Array.from({ length: int(8) }, () => scalar(ScalarType.SINT64)),
      b: Array.from({ length: int(8) }, () => chance(0.5)),
    };
    const packed = toBinary(pb.PackedOnlySchema, create(pb.PackedOnlySchema, init));
    const unpacked = toBinary(pb.UnpackedOnlySchema, create(pb.UnpackedOnlySchema, init));
    assertSame(
      decodeBare(gen.PackedOnlyCodec, unpacked),
      fromBinary(pb.PackedOnlySchema, unpacked),
      `packed from unpacked #${i}`,
    );
    assertSame(
      decodeBare(gen.UnpackedOnlyCodec, packed),
      fromBinary(pb.UnpackedOnlySchema, packed),
      `unpacked from packed #${i}`,
    );
  }
});

test("unknown fields are kept and written again", () => {
  for (let i = 0; i < Iterations; i++) {
    const bytes = toBinary(pb.ScalarsSchema, randomMessage(pb.ScalarsSchema, 0));
    const ours = decodeBare(gen.SubsetCodec, bytes);
    const theirs = fromBinary(pb.SubsetSchema, bytes);
    assertSame(ours, theirs, `decode #${i}`);
    assert.deepEqual(encodeBare(gen.SubsetCodec, ours), toBinary(pb.SubsetSchema, theirs));
  }
  // Unknown groups, which proto2 senders write, are skipped and kept whole.
  const group = Uint8Array.of(0x2b, 0x10, 0x01, 0x33, 0x18, 0x02, 0x34, 0x2c, 0x08, 0x05);
  assertSame(decodeBare(gen.SubsetCodec, group), fromBinary(pb.SubsetSchema, group), "groups");
});

test("the recursion limit is protobuf-es's", () => {
  for (const levels of [99, 100, 101]) {
    let init = { depth: levels };
    for (let i = 1; i < levels; i++) {
      init = { child: init, depth: levels - i };
    }
    const bytes = toBinary(pb.RecursiveSchema, create(pb.RecursiveSchema, init));
    const ours = attempt(() => decodeBare(gen.RecursiveCodec, bytes));
    const theirs = attempt(() => fromBinary(pb.RecursiveSchema, bytes));
    assert.equal(ours.ok, theirs.ok, `${levels} levels`);
  }
});

test("codecs reject the truncated inputs that fromBinary rejects", () => {
  for (const codec of Codecs) {
    const { schema } = codec;
    if (codec === gen.ScalarsCodec) {
      assertSame(decodeBare(codec, new Uint8Array(0)), create(schema), `${schema.typeName}: empty`);
    }
    for (let i = 0; i < 20; i++) {
      const bytes = toBinary(schema, randomMessage(schema, 0));
      // Every prefix of short messages; of long ones, a sample and the last few.
      const step = Math.max(1, Math.floor(bytes.length / 300));
      for (let n = 0; n < bytes.length; n += n >= bytes.length - 16 ? 1 : step) {
        const prefix = bytes.slice(0, n);
        const ours = attempt(() => decodeBare(codec, prefix));
        const theirs = attempt(() => fromBinary(schema, prefix));
        const what = `${schema.typeName}: ${n} of ${bytes.length} bytes`;
        if (!theirs.ok) {
          assert.equal(ours.ok, false, `${what}: accepted what protobuf-es rejects`);
        } else {
          assert.equal(
            ours.ok,
            true,
            `${what}: rejected what protobuf-es accepts: ${String(ours.error)}`,
          );
          assertSame(ours.value, theirs.value, what);
        }
      }
    }
  }
});

test("invalid UTF-8 in a string is an error, as in protobuf-es", () => {
  const strings = [
    [0x80],
    [0x00, 0x80],
    [0xc3],
    [0xc3, 0x28],
    [0xe2, 0x82],
    [0xf0, 0x9f, 0x98],
    [0xed, 0xa0, 0x80],
    [0xc0, 0x80],
    [0xff],
    [...new TextEncoder().encode("x".repeat(40)), 0x80],
    [...new TextEncoder().encode("é".repeat(40)), 0xc3],
  ];
  for (const data of strings) {
    const bytes = Uint8Array.of(0x4a, data.length, ...data);
    assert.throws(() => fromBinary(pb.ScalarsSchema, bytes));
    assert.throws(() => decodeBare(gen.ScalarsCodec, bytes), TypeError);
  }
  // A leading U+FEFF is text, not a byte order mark.
  const bom = toBinary(pb.ScalarsSchema, create(pb.ScalarsSchema, { s: "\ufeffx" }));
  assert.equal(decodeBare(gen.ScalarsCodec, bom).s, "\ufeffx");
});

test("strings around every threshold encode and decode as in protobuf-es", () => {
  for (const s of Strings) {
    const message = create(pb.ListsSchema, { s: [s, s.slice(1), `${s}${s}`] });
    const expected = toBinary(pb.ListsSchema, message);
    assert.deepEqual(encodeBare(gen.ListsCodec, message), expected, JSON.stringify(s.slice(0, 20)));
    assertSame(decodeBare(gen.ListsCodec, expected), fromBinary(pb.ListsSchema, expected), s);
  }
});

test("ASCII strings of every length decode", () => {
  for (let n = 0; n <= 80; n++) {
    const s = Array.from({ length: n }, (_, i) =>
      String.fromCharCode(32 + ((i * 7 + n) % 95)),
    ).join("");
    const bytes = toBinary(pb.ScalarsSchema, create(pb.ScalarsSchema, { s }));
    assert.equal(decodeBare(gen.ScalarsCodec, bytes).s, s);
  }
});

test("codecs decode the non-canonical encodings that fromBinary accepts as it does", () => {
  const inputs = [
    // A bool of 2^32 and one of 2, which are true; a bool padded to 10 bytes, which is false.
    [0x20, 0x80, 0x80, 0x80, 0x80, 0x10],
    [0x20, 0x02],
    [0x20, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00],
    // An int32 written as a 64-bit varint above 2^32, which keeps its low 32 bits.
    [0x08, 0xff, 0xff, 0xff, 0xff, 0x7f],
    // A padded tag, and a uint32 padded to 10 bytes.
    [0x88, 0x00, 0x05],
    [0x10, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00],
  ];
  for (const input of inputs) {
    const bytes = Uint8Array.from(input);
    assertSame(
      decodeBare(gen.ScalarsCodec, bytes),
      fromBinary(pb.ScalarsSchema, bytes),
      input.join(" "),
    );
  }
  // A map entry with two values: a second message merges into the first, a second scalar
  // replaces it.
  const entries = [
    [0x22, 0x0b, 0x0a, 0x01, 0x6b, 0x12, 0x02, 0x08, 0x01, 0x12, 0x02, 0x10, 0x02],
    [0x0a, 0x08, 0x0a, 0x01, 0x6b, 0x12, 0x01, 0x61, 0x12, 0x00],
  ];
  for (const entry of entries) {
    const bytes = Uint8Array.from(entry);
    assertSame(decodeBare(gen.MapsCodec, bytes), fromBinary(pb.MapsSchema, bytes), entry.join(" "));
  }
});

test("map entries reject the tags that fromBinary rejects", () => {
  for (const input of [
    // A field-0 tag in an entry, and an invalid wire type.
    [0x0a, 0x02, 0x00, 0x00],
    [0x0a, 0x02, 0x1e, 0x00],
  ]) {
    const bytes = Uint8Array.from(input);
    assert.throws(() => fromBinary(pb.MapsSchema, bytes), /illegal tag/);
    assert.throws(() => decodeBare(gen.MapsCodec, bytes), /illegal tag/, input.join(" "));
  }
});

test("a known field with another wire type is kept as an unknown field", () => {
  // i32 (field 1, a varint) as length-delimited data, and s (field 9, a string) as a varint:
  // fromBinary() reads each as its declared type anyway, and fails on what follows.
  for (const [input, unknown] of [
    [[0x0a, 0x01, 0x05], { no: 1, wireType: 2, data: [0x01, 0x05] }],
    [[0x48, 0x07], { no: 9, wireType: 0, data: [0x07] }],
  ]) {
    const bytes = Uint8Array.from(input);
    const decoded = gen.ScalarsCodec.decode(bytes);
    assert.equal(decoded.i32, 0);
    assert.equal(decoded.s, "");
    assert.deepEqual(
      decoded.$unknown.map(({ no, wireType, data }) => ({ no, wireType, data: [...data] })),
      [unknown],
    );
    // Written again as it came.
    assert.deepEqual(gen.ScalarsCodec.encode(decoded), bytes);
  }
});

test("a nested message that runs past its length decodes as fromBinary decodes it", () => {
  // inner's name ("ab") runs one byte past inner's length of 3, which fromBinary() accepts.
  const bytes = Uint8Array.of(0x0a, 0x03, 0x0a, 0x02, 0x61, 0x62);
  assert.throws(() => decodeBare(gen.NestedCodec, bytes), RangeError);
  const expected = fromBinary(pb.NestedSchema, bytes);
  assert.equal(expected.inner.name, "ab");
  assertSame(gen.NestedCodec.decode(bytes), expected, "fallback");
});

test("packed fields whose length doesn't hold whole elements are errors", () => {
  for (const input of [
    // Nine bytes of doubles, the last of which would read as the tag of the next field.
    [0x12, 0x09, 0, 0, 0, 0, 0, 0, 0, 0, 0x08, 0x01],
    [0x0a, 0x02, 0x80, 0x80],
  ]) {
    const bytes = Uint8Array.from(input);
    assert.throws(() => decodeBare(gen.PackedOnlyCodec, bytes), Error, input.join(" "));
  }
});

test("unknown groups nest as deeply as protobuf-es lets them", () => {
  const varint = (n) => (n < 0x80 ? [n] : [(n & 0x7f) | 0x80, n >>> 7]);
  for (const levels of [97, 98, 99, 100]) {
    // Groups of field 5 nested `levels` deep, in the message and in a child of it.
    const groups = [
      ...Array.from({ length: levels }, () => 0x2b),
      ...Array.from({ length: levels }, () => 0x2c),
    ];
    const child = [0x12, ...varint(groups.length), ...groups];
    for (const input of [groups, child]) {
      const bytes = Uint8Array.from(input);
      const ours = attempt(() => decodeBare(gen.Nested_InnerCodec, bytes));
      const theirs = attempt(() => fromBinary(pb.Nested_InnerSchema, bytes));
      const what = `${levels} levels${input === child ? " in a child" : ""}`;
      assert.equal(ours.ok, theirs.ok, `${what}: ${String(ours.error ?? theirs.error)}`);
    }
  }
});

test("codecs reject the values toBinary rejects, and accept the ones it accepts", () => {
  const cases = [
    { i32: 1.5 },
    { i32: 2 ** 31 },
    { i32: -(2 ** 31) - 1 },
    { i32: "12" },
    { i32: "x" },
    { i32: NaN },
    { u32: -1 },
    { u32: 2 ** 32 },
    { u32: "4294967295" },
    { s32: 2 ** 40 },
    { fx32: -1 },
    { sfx32: 0.5 },
    { f: 1e39 },
    { f: "1.5" },
    { f: "NaN" },
    { f: "x" },
    { f: Infinity },
    { d: "2.5" },
    { i64: "123" },
    { i64: "x" },
    { i64: 2n ** 64n },
    { u64: -1n },
    { u64: 12 },
    { i64String: "-9223372036854775808" },
    { s: 42 },
    { color: 1.5 },
    { optI32: "7" },
  ];
  for (const init of cases) {
    const message = { ...create(pb.ScalarsSchema), ...init };
    const theirs = attempt(() => toBinary(pb.ScalarsSchema, message));
    const ours = attempt(() => encodeBare(gen.ScalarsCodec, message));
    const what = JSON.stringify(init, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
    assert.equal(ours.ok, theirs.ok, `${what}: ${String(ours.error ?? theirs.error)}`);
    if (theirs.ok) {
      assert.deepEqual(ours.value, theirs.value, what);
    }
  }
  const lists = [{ i32: [1, 2.5] }, { u32: [-1] }, { f: [1e39] }, { sfx32: ["3", 4] }];
  for (const init of lists) {
    const message = { ...create(pb.ListsSchema), ...init };
    const theirs = attempt(() => toBinary(pb.ListsSchema, message));
    const ours = attempt(() => encodeBare(gen.ListsCodec, message));
    assert.equal(ours.ok, theirs.ok, JSON.stringify(init));
    if (theirs.ok) {
      assert.deepEqual(ours.value, theirs.value, JSON.stringify(init));
    }
  }
});

test("codecs fail with protobuf-es's errors", () => {
  const foreign = create(pb.SubsetSchema, { i32: 1 });
  const theirs = attempt(() => toBinary(pb.ScalarsSchema, foreign));
  assert.equal(theirs.ok, false);
  assert.throws(() => gen.ScalarsCodec.encode(foreign), { message: theirs.error.message });

  const invalid = { ...create(pb.ScalarsSchema), i32: 1.5 };
  const message = attempt(() => toBinary(pb.ScalarsSchema, invalid)).error.message;
  assert.match(message, /codec\.v1\.Scalars\.i32/);
  assert.throws(() => gen.ScalarsCodec.encode(invalid), { message });

  const truncated = Uint8Array.of(0x4a, 0x05, 0x61);
  const decodeError = attempt(() => fromBinary(pb.ScalarsSchema, truncated)).error;
  assert.throws(() => gen.ScalarsCodec.decode(truncated), { message: decodeError.message });
});

test("encode and decode run the codec, and protobuf-es only on failure", () => {
  for (let i = 0; i < 50; i++) {
    const message = randomMessage(pb.HolderSchema, 0);
    const bytes = gen.HolderCodec.encode(message);
    assert.deepEqual(bytes, toBinary(pb.HolderSchema, message));
    assertSame(gen.HolderCodec.decode(bytes), fromBinary(pb.HolderSchema, bytes), `#${i}`);
  }
});

test("encode keeps working when a value's String() encodes too", () => {
  const inner = create(pb.ScalarsSchema, { s: "inner" });
  const sneaky = {
    toString() {
      return `x${gen.ScalarsCodec.encode(inner).length}`;
    },
  };
  const message = { ...create(pb.ScalarsSchema), s: sneaky, i32: 3 };
  assert.deepEqual(gen.ScalarsCodec.encode(message), toBinary(pb.ScalarsSchema, message));
});

test("encode handles messages larger than the writer keeps", () => {
  const large = create(pb.ScalarsSchema, { s: "x".repeat(3 * 1024 * 1024) });
  assert.deepEqual(gen.ScalarsCodec.encode(large), toBinary(pb.ScalarsSchema, large));
  const small = create(pb.ScalarsSchema, { s: "small", i32: -1 });
  assert.deepEqual(gen.ScalarsCodec.encode(small), toBinary(pb.ScalarsSchema, small));
  assert.deepEqual(gen.ScalarsCodec.encode(large), toBinary(pb.ScalarsSchema, large));
});

// ------------------------------------------------------------- proto2 and editions messages

test("codecs of proto2 and editions messages are generated, not protobuf-es's", () => {
  // The codec of a message left to protobuf-es reads with nothing but readMessage().
  const fallbacks = LegacyCodecs.filter((codec) =>
    /\{\s*return readMessage\(/.test(codec.read),
  ).map((codec) => codec.schema.typeName);
  // The only one is the message with a wrapper field.
  assert.deepEqual(fallbacks, ["codec.v1.editions.Wrap"]);
});

test("codecs decode the messages of proto2 and editions files to protobuf-es's prototypes", () => {
  for (const codec of LegacyCodecs) {
    const { schema } = codec;
    const decoded = decodeBare(codec, new Uint8Array(0));
    assertSame(decoded, create(schema), `${schema.typeName}: empty`);
  }
  // Fields that were never set read their defaults from the prototype chain, and are not set.
  const defaults = decodeBare(editionsGen.DefaultsCodec, new Uint8Array(0));
  assert.equal(defaults.i32, -7);
  assert.equal(defaults.i64, -9007199254740993n);
  assert.equal(defaults.u64, 18446744073709551615n);
  assert.equal(defaults.i64String, "12");
  assert.equal(defaults.b, true);
  assert.equal(defaults.d, Infinity);
  assert.equal(defaults.f, -Infinity);
  assert.equal(defaults.s, "x\nyé");
  assert.deepEqual(defaults.by, Uint8Array.of(0, 255, 97, 98, 99));
  assert.equal(defaults.closed, editionsPb.Closed.ONE);
  assert.equal(defaults.open, editionsPb.Open.NEGATIVE);
  assert.ok(Number.isNaN(defaults.nan));
  assert.equal(defaults.fx32, 4294967295);
  assert.equal(defaults.s64, -5n);
  assert.equal(defaults.plain, "");
  assert.deepEqual(Object.keys(defaults), ["$typeName"]);
  const person = decodeBare(proto2Gen.PersonCodec, new Uint8Array(0));
  assert.equal(person.count, 7);
  assert.equal(person.level, proto2Pb.Level.HIGH);
  assert.equal(person.big, -9223372036854775808n);
  assert.equal(person.s, "héllo");
  assert.equal(person.asString, "99");
  assert.equal(person.id, "");
  assert.equal(person.parent, undefined);
  // A field that was set, to its zero value or to its default, is an own property.
  const bytes = toBinary(
    editionsPb.DefaultsSchema,
    create(editionsPb.DefaultsSchema, { i32: 0, s: "", b: false, closed: 0 }),
  );
  const set = decodeBare(editionsGen.DefaultsCodec, bytes);
  assert.deepEqual(Object.keys(set), ["$typeName", "i32", "b", "s", "closed"]);
  assert.equal(set.i32, 0);
  assert.equal(set.s, "");
  assert.equal(set.i64, -9007199254740993n);
});

test("explicit presence is written when a field is an own property, as protobuf-es writes it", () => {
  const schema = editionsPb.PresenceSchema;
  const codec = editionsGen.PresenceCodec;
  const inits = [
    {},
    { i32: 0 },
    { s: "" },
    { by: new Uint8Array(0) },
    { b: false },
    { d: -0 },
    { f: 0 },
    { i64: 0n },
    { i64String: "0" },
    { open: 0 },
    { closed: 0 },
    { child: {} },
    { implicitI32: 0 },
    { implicitS: "", implicitBy: new Uint8Array(0), implicitB: false, implicitD: 0 },
    { implicitD: -0, implicitI64: 0n, implicitU64String: "0", implicitOpen: 0, implicitF: -0 },
    { implicitI32: 5, implicitS: "x", implicitOpen: 1 },
    { highFieldNumber: 0 },
  ];
  for (const init of inits) {
    const message = create(schema, init);
    const what = JSON.stringify(init, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
    const expected = toBinary(schema, message);
    assert.deepEqual(encodeBare(codec, message), expected, what);
    const decoded = decodeBare(codec, expected);
    assertSame(decoded, fromBinary(schema, expected), what);
    // What was written is set, and nothing else is.
    for (const key of Object.keys(init)) {
      if (!key.startsWith("implicit") || init[key] !== 0) {
        assert.ok(Object.hasOwn(decoded, key), `${what}: ${key} is set`);
      }
    }
  }
  // Fields that are no longer set: removed, or set to undefined, which falls back to the
  // prototype chain, whose value is not written.
  for (const key of ["i32", "s", "by", "b", "d", "i64", "open", "closed", "child"]) {
    const init = {
      i32: 1,
      s: "x",
      by: Uint8Array.of(1),
      b: true,
      d: 1.5,
      i64: 5n,
      open: 1,
      closed: 1,
      child: { i32: 2 },
    };
    for (const remove of [(m) => delete m[key], (m) => (m[key] = undefined)]) {
      const message = create(schema, init);
      remove(message);
      const expected = toBinary(schema, message);
      assert.deepEqual(encodeBare(codec, message), expected, key);
    }
  }
});

test("required fields are written, and a message without one is an error as in protobuf-es", () => {
  const schema = editionsPb.RequiredsSchema;
  const complete = {
    id: 0,
    name: "",
    kind: 0,
    tree: { name: "t" },
    group: { name: "g", left: { name: "l" } },
  };
  const whole = create(schema, complete);
  assert.deepEqual(encodeBare(editionsGen.RequiredsCodec, whole), toBinary(schema, whole));
  for (const key of Object.keys(complete)) {
    for (const remove of [
      (init) => delete init[key],
      (init) => (init[key] = undefined),
      (init) => (init[key] = null),
    ]) {
      const init = { ...complete };
      remove(init);
      const message = create(schema, init);
      const theirs = attempt(() => toBinary(schema, message));
      assert.equal(theirs.ok, false, key);
      assert.throws(() => encodeBare(editionsGen.RequiredsCodec, message), Error, key);
      // The error is protobuf-es's, which names the field.
      assert.throws(() => editionsGen.RequiredsCodec.encode(message), {
        message: theirs.error.message,
      });
      assert.match(theirs.error.message, new RegExp(`${key}.*required field not set`));
    }
  }
  // A required field of a nested message too.
  const nested = create(editionsPb.LegacySchema, { required: 1, child: { count: 1 } });
  assert.throws(() => editionsGen.LegacyCodec.encode(nested), /required field not set/);
  // Decoding doesn't check them, as fromBinary() doesn't.
  assertSame(
    decodeBare(editionsGen.RequiredsCodec, new Uint8Array(0)),
    fromBinary(schema, new Uint8Array(0)),
    "empty",
  );
  // The proto2 ones, in a group.
  const row = create(proto2Pb.Person_RowSchema, { cells: ["a"] });
  assert.throws(() => proto2Gen.Person_RowCodec.encode(row), /required field not set/);
  const person = create(proto2Pb.PersonSchema, { id: "x", row: [{ n: 1 }] });
  assert.deepEqual(
    encodeBare(proto2Gen.PersonCodec, person),
    toBinary(proto2Pb.PersonSchema, person),
  );
  assert.throws(() =>
    proto2Gen.PersonCodec.encode(create(proto2Pb.PersonSchema, { id: "x", row: [{}] })),
  );
});

test("a closed enum keeps the numbers it doesn't know in $unknown", () => {
  const unknownOf = (message) =>
    message.$unknown?.map(({ no, wireType, data }) => ({ no, wireType, data: [...data] }));
  const inputs = [
    // Unknown numbers of singular fields, positive, negative, and padded to ten bytes.
    [0x08, 0x05],
    [0x08, 0x01, 0x08, 0x09],
    [0x08, 0x05, 0x08, 0x06],
    [0x10, 0x63],
    [0x10, 0x01, 0x10, 0xf9, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
    [0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
    [0x08, 0x85, 0x80, 0x80, 0x80, 0x10],
    [0x08, 0x82, 0x01],
    // In a oneof, where they leave the oneof as it was.
    [0x28, 0x09],
    [0x28, 0x01, 0x30, 0x09],
    [0x30, 0x09, 0x28, 0x01],
    [0x38, 0x07, 0x28, 0x09],
    // Before and after known fields.
    [0x08, 0x05, 0x52, 0x01, 0x78],
    [0x52, 0x01, 0x78, 0x08, 0x05],
    // Lists and map values keep them in the field, as protobuf-es reads them.
    [0x1a, 0x03, 0x00, 0x01, 0x07],
    [0x18, 0x07, 0x18, 0x01],
    [0x22, 0x05, 0x0a, 0x01, 0x61, 0x10, 0x09],
    // Open enums keep any number.
    [0x40, 0x09, 0x40, 0x01],
  ];
  for (const input of inputs) {
    const bytes = Uint8Array.from(input);
    const ours = decodeBare(editionsGen.ClosedsCodec, bytes);
    const theirs = fromBinary(editionsPb.ClosedsSchema, bytes);
    assertSame(ours, theirs, input.join(" "));
    // And written again as protobuf-es writes them.
    assert.deepEqual(
      encodeBare(editionsGen.ClosedsCodec, ours),
      toBinary(editionsPb.ClosedsSchema, theirs),
      input.join(" "),
    );
  }
  const decoded = decodeBare(editionsGen.ClosedsCodec, Uint8Array.of(0x08, 0x05));
  assert.equal(Object.hasOwn(decoded, "closed"), false);
  assert.equal(decoded.closed, editionsPb.Closed.ZERO);
  assert.deepEqual(unknownOf(decoded), [{ no: 1, wireType: 0, data: [5] }]);
  // Known numbers are set, and a number of the other enum is unknown.
  const known = decodeBare(editionsGen.ClosedsCodec, Uint8Array.of(0x08, 0x01, 0x10, 0x01));
  assert.equal(known.closed, 1);
  assert.equal(known.negative, 1);
  assert.equal(known.$unknown, undefined);
  const minus = decodeBare(
    editionsGen.ClosedsCodec,
    Uint8Array.of(0x10, 0xf9, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
  );
  assert.equal(minus.negative, -7);
  // A oneof keeps its case when the number is not one of its enum's.
  const oneof = decodeBare(editionsGen.ClosedsCodec, Uint8Array.of(0x38, 0x07, 0x28, 0x09));
  assert.deepEqual(oneof.which, { case: "other", value: 7 });
  assert.deepEqual(unknownOf(oneof), [{ no: 5, wireType: 0, data: [9] }]);
  // Edition 2024 and proto2 files too.
  const color = decodeBare(e2024Gen.ConfigCodec, Uint8Array.of(0x18, 0x09, 0x18, 0x01));
  assert.equal(color.color, e2024Pb.Color.RED);
  assert.deepEqual(unknownOf(color), [{ no: 3, wireType: 0, data: [9] }]);
  const level = decodeBare(proto2Gen.PersonCodec, Uint8Array.of(0x18, 0x03));
  assert.equal(Object.hasOwn(level, "level"), false);
  assert.equal(level.level, proto2Pb.Level.HIGH);
  assert.deepEqual(unknownOf(level), [{ no: 3, wireType: 0, data: [3] }]);
});

test("a closed enum's unknown number stays with the unknown fields around it", () => {
  // fromBinary() keeps either the number or the other unknown fields of a message, never both;
  // a codec keeps all of them, in the order they came, and writes them again as they came.
  for (const [input, numbers] of [
    [
      [0x08, 0x05, 0xa0, 0x06, 0x01],
      [1, 100],
    ],
    [
      [0xa0, 0x06, 0x01, 0x08, 0x05],
      [100, 1],
    ],
    [
      [0x08, 0x05, 0xa0, 0x06, 0x01, 0x10, 0x63],
      [1, 100, 2],
    ],
  ]) {
    const bytes = Uint8Array.from(input);
    const ours = decodeBare(editionsGen.ClosedsCodec, bytes);
    assert.deepEqual(
      ours.$unknown.map(({ no }) => no),
      numbers,
    );
    assert.deepEqual(encodeBare(editionsGen.ClosedsCodec, ours), bytes);
    assert.deepEqual(
      editionsGen.ClosedsCodec.encode(editionsGen.ClosedsCodec.decode(bytes)),
      bytes,
    );
    const theirs = fromBinary(editionsPb.ClosedsSchema, bytes);
    assert.ok(theirs.$unknown.length < ours.$unknown.length, "protobuf-es keeps fewer");
  }
});

test("groups of proto2 and editions files read and write as protobuf-es's do", () => {
  // Hand-written encodings of Tree: groups of its fields `left` (2), `children` (3), `first` (5,
  // in a oneof), `late` (2000), `later` (300000, a three-byte tag), `at` (10, a Timestamp left to
  // protobuf-es) and `wrapped` (12, a message left to it), around fields and unknown fields.
  const a = [0x0a, 0x01, 0x61];
  const b = [0x0a, 0x01, 0x62];
  const inputs = [
    [start(2), stop(2)],
    [start(2), a, stop(2)],
    [start(2), start(2), b, stop(2), a, stop(2)],
    [start(3), start(3), stop(3), stop(3)],
    [start(3), a, stop(3), start(3), b, stop(3), a],
    [start(5), a, stop(5), [0x32, 0x00], start(5), stop(5)],
    // A group that merges into the one before it.
    [start(2), a, stop(2), start(2), [0x48, 0x07], stop(2)],
    // A group, then the known fields that follow it.
    [start(2), a, stop(2), b, [0x48, 0x01, 0x48, 0x02], a],
    // Unknown fields and groups within a group.
    [start(2), a, tag(100, 0), [0x01], start(100), tag(100, 0), [0x01], stop(100), stop(2)],
    [start(2000), a, stop(2000)],
    [start(2000), stop(2000)],
    [start(300000), a, stop(300000), start(300000), stop(300000)],
    [
      start(10),
      [0x08, 0x05, 0x10, 0x07],
      stop(10),
      start(11),
      [0x08, 0x01],
      stop(11),
      start(11),
      stop(11),
    ],
    [start(12), [0x12, 0x01, 0x78], stop(12), start(13), [0x0a, 0x03, 0x0a, 0x01, 0x78], stop(13)],
    [start(12), start(100), stop(100), [0x12, 0x01, 0x78], stop(12)],
  ].map((parts) => parts.flat());
  for (const input of inputs) {
    const bytes = Uint8Array.from(input);
    const theirs = attempt(() => fromBinary(editionsPb.TreeSchema, bytes));
    const ours = attempt(() => decodeBare(editionsGen.TreeCodec, bytes));
    assert.equal(theirs.ok, true, `${input.join(" ")}: ${String(theirs.error)}`);
    assert.equal(ours.ok, true, `${input.join(" ")}: ${String(ours.error)}`);
    assertSame(ours.value, theirs.value, input.join(" "), false);
    assert.deepEqual(
      encodeBare(editionsGen.TreeCodec, ours.value),
      toBinary(editionsPb.TreeSchema, theirs.value),
      input.join(" "),
    );
  }
});

test("groups that don't end properly are errors, as in protobuf-es", () => {
  const a = [0x0a, 0x01, 0x61];
  const inputs = [
    // No end tag, or none before the data ends.
    [start(2)],
    [start(2), a],
    [start(3), a, stop(3), start(3)],
    // The end tag of another field, of a group inside, and one alone.
    [start(2), stop(3)],
    [start(2), a, stop(5)],
    [stop(2)],
    [a, stop(3)],
    // An end tag with field number 0, and a start tag with it.
    [start(2), [0x04]],
    [[0x03]],
    // Groups inside a field that holds them only in part.
    [[0x22, 0x01], start(2), stop(2)],
    [[0x22, 0x03], start(2), a, stop(2)],
    // Unknown groups never closed, closed twice, or closed as another field's.
    [start(100)],
    [start(100), stop(100), stop(100)],
    [start(2), start(100), stop(2)],
  ].map((parts) => parts.flat());
  for (const input of inputs) {
    const bytes = Uint8Array.from(input);
    const theirs = attempt(() => fromBinary(editionsPb.TreeSchema, bytes));
    const ours = attempt(() => decodeBare(editionsGen.TreeCodec, bytes));
    // What protobuf-es rejects is an error; what it accepts, a codec decodes or rejects.
    if (!theirs.ok) {
      assert.equal(ours.ok, false, `${input.join(" ")}: accepted`);
    } else if (ours.ok) {
      assertSame(ours.value, theirs.value, input.join(" "), false);
    }
    // And decode() gives what fromBinary() does, either way.
    const decoded = attempt(() => editionsGen.TreeCodec.decode(bytes));
    assert.equal(decoded.ok, theirs.ok, input.join(" "));
    if (theirs.ok) {
      assertSame(decoded.value, theirs.value, input.join(" "), false);
    }
  }
});

test("a group that runs past the message around it decodes as fromBinary decodes it", () => {
  // right's length ends after its group's first field, but the end tag is there behind it:
  // fromBinary() reads the group on, past the length.
  const bytes = Uint8Array.from([0x22, 0x04, ...start(2), 0x0a, 0x01, 0x61, ...stop(2)]);
  const expected = fromBinary(editionsPb.TreeSchema, bytes);
  assert.equal(expected.right.left.name, "a");
  assert.throws(() => decodeBare(editionsGen.TreeCodec, bytes), RangeError);
  assertSame(editionsGen.TreeCodec.decode(bytes), expected, "fallback");
});

test("groups nest as deeply as protobuf-es lets them", () => {
  for (const levels of [97, 98, 99, 100, 101]) {
    // Groups of the field `left`, `levels` deep, as known fields.
    const bytes = Uint8Array.from([
      ...Array.from({ length: levels }, () => start(2)).flat(),
      ...Array.from({ length: levels }, () => stop(2)).flat(),
    ]);
    const ours = attempt(() => decodeBare(editionsGen.TreeCodec, bytes));
    const theirs = attempt(() => fromBinary(editionsPb.TreeSchema, bytes));
    assert.equal(ours.ok, theirs.ok, `${levels} levels: ${String(ours.error ?? theirs.error)}`);
    // And the groups of a type left to protobuf-es, which the codec reads through it.
    const wrapped = Uint8Array.from([
      ...Array.from({ length: levels - 1 }, () => start(2)).flat(),
      ...start(12),
      ...stop(12),
      ...Array.from({ length: levels - 1 }, () => stop(2)).flat(),
    ]);
    const oursWrapped = attempt(() => decodeBare(editionsGen.TreeCodec, wrapped));
    const theirsWrapped = attempt(() => fromBinary(editionsPb.TreeSchema, wrapped));
    assert.equal(oursWrapped.ok, theirsWrapped.ok, `${levels} levels of wrapped`);
  }
});

test("known groups with another wire type are kept as unknown fields", () => {
  // `left` as a length-delimited message, and as a varint.
  for (const [input, unknown] of [
    [[0x12, 0x02, 0x0a, 0x00], { no: 2, wireType: 2, data: [0x02, 0x0a, 0x00] }],
    [[0x10, 0x07], { no: 2, wireType: 0, data: [0x07] }],
  ]) {
    const bytes = Uint8Array.from(input);
    const decoded = editionsGen.TreeCodec.decode(bytes);
    assert.equal(decoded.left, undefined);
    assert.deepEqual(
      decoded.$unknown.map(({ no, wireType, data }) => ({ no, wireType, data: [...data] })),
      [unknown],
    );
    assert.deepEqual(editionsGen.TreeCodec.encode(decoded), bytes);
  }
});

test("messages of proto2 and editions files merge into existing messages as protobuf-es merges them", () => {
  for (const [codec, pbSchema] of [
    [editionsGen.TreeCodec, editionsPb.TreeSchema],
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema],
    [e2024Gen.ConfigCodec, e2024Pb.ConfigSchema],
    [editionsGen.PresenceCodec, editionsPb.PresenceSchema],
    [editionsGen.ClosedsCodec, editionsPb.ClosedsSchema],
  ]) {
    for (let i = 0; i < Iterations / 6; i++) {
      // The message to merge into is one that was decoded, so that its strings are valid.
      const original = toBinary(pbSchema, randomMessage(pbSchema, 0));
      const bytes = toBinary(pbSchema, randomMessage(pbSchema, 0));
      const expected = mergeFromBinary(pbSchema, fromBinary(pbSchema, original), bytes);
      const copy = fromBinary(pbSchema, original);
      const merged = codec.read(new Reader(bytes), bytes.length, 0, copy);
      assert.equal(merged, copy);
      assertSame(merged, expected, `${pbSchema.typeName} #${i}`);
    }
  }
});

test("packed and expanded fields of editions and proto2 files decode each other's encoding", () => {
  for (let i = 0; i < Iterations; i++) {
    const init = {
      v: Array.from({ length: int(8) }, () => scalar(ScalarType.INT32)),
      d: Array.from({ length: int(8) }, () => scalar(ScalarType.DOUBLE)),
      s: Array.from({ length: int(8) }, () => scalar(ScalarType.SINT64)),
      b: Array.from({ length: int(8) }, () => chance(0.5)),
      c: Array.from({ length: int(8) }, () => int(4)),
    };
    const packed = toBinary(editionsPb.PackedOnlySchema, create(editionsPb.PackedOnlySchema, init));
    const expanded = toBinary(
      editionsPb.ExpandedOnlySchema,
      create(editionsPb.ExpandedOnlySchema, init),
    );
    assertSame(
      decodeBare(editionsGen.PackedOnlyCodec, expanded),
      fromBinary(editionsPb.PackedOnlySchema, expanded),
      `packed from expanded #${i}`,
    );
    assertSame(
      decodeBare(editionsGen.ExpandedOnlyCodec, packed),
      fromBinary(editionsPb.ExpandedOnlySchema, packed),
      `expanded from packed #${i}`,
    );
  }
  // proto2's packed = true, and the expanded default, each given the other's.
  const person = create(proto2Pb.PersonSchema, {
    id: "x",
    packed: [1, 2, 300],
    expanded: [4, 5, 70000],
    ds: [1.5, -2],
    s64s: [-1n, 5n],
  });
  const bytes = toBinary(proto2Pb.PersonSchema, person);
  assert.deepEqual(encodeBare(proto2Gen.PersonCodec, person), bytes);
  // packed (field 4) expanded, expanded (field 5) packed, and ds (field 29) expanded.
  const swapped = Uint8Array.from(
    [
      [0x0a, 0x01, 0x78],
      [0x20, 0x01, 0x20, 0x02, 0x20, 0xac, 0x02],
      [0x2a, 0x05, 0x04, 0x05, 0xf0, 0xa2, 0x04],
      [0xe9, 0x01],
      [...new Uint8Array(new Float64Array([1.5]).buffer)],
      [0xf2, 0x01, 0x02, 0x01, 0x09],
    ].flat(),
  );
  assertSame(
    decodeBare(proto2Gen.PersonCodec, swapped),
    fromBinary(proto2Pb.PersonSchema, swapped),
    "swapped",
  );
});

test("strings of fields that don't validate UTF-8 take U+FFFD, and those that do reject it", () => {
  const invalid = [0x61, 0xff, 0xc3, 0x28, 0x62];
  const field = (no, data) => [...tag(no, 2), ...varintBytes(data.length), ...data];
  const entry = (no, key, value) => {
    const body = [
      0x0a,
      ...varintBytes(key.length),
      ...key,
      0x12,
      ...varintBytes(value.length),
      ...value,
    ];
    return [...tag(no, 2), ...varintBytes(body.length), ...body];
  };
  // The Utf8 message: `lenient` (2), its list (3), its map (4, key and value), its oneof case (5),
  // and the verified ones (1, 6 and 7).
  const lenient = [
    field(2, invalid),
    field(3, invalid),
    field(3, [0x80]),
    entry(4, invalid, invalid),
    field(5, invalid),
    // A string long enough for the slow path, and a short one that is not ASCII.
    field(2, [...new TextEncoder().encode("é".repeat(100)), 0xff]),
    field(2, [0xc3, 0xa9, 0xe2]),
  ];
  for (const parts of lenient) {
    const bytes = Uint8Array.from(parts);
    const ours = decodeBare(editionsGen.Utf8Codec, bytes);
    assertSame(ours, fromBinary(editionsPb.Utf8Schema, bytes), parts.join(" "));
    assert.match(JSON.stringify(ours), /\\ufffd|�/);
  }
  for (const parts of [
    field(1, invalid),
    field(6, invalid),
    field(7, invalid),
    field(1, [0x80]),
    field(7, [0xed, 0xa0, 0x80]),
  ]) {
    const bytes = Uint8Array.from(parts);
    assert.throws(() => fromBinary(editionsPb.Utf8Schema, bytes));
    assert.throws(() => decodeBare(editionsGen.Utf8Codec, bytes), TypeError, parts.join(" "));
  }
  // proto2 never validates, and edition 2024's file-level feature turns it off, except for the
  // field that turns it on.
  for (const [codec, schema, parts] of [
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema, field(12, invalid)],
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema, field(1, invalid)],
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema, field(25, invalid)],
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema, entry(8, invalid, [])],
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema, field(9, invalid)],
    [e2024Gen.ConfigCodec, e2024Pb.ConfigSchema, field(1, invalid)],
    [e2024Gen.ConfigCodec, e2024Pb.ConfigSchema, field(15, invalid)],
    [e2024Gen.ConfigCodec, e2024Pb.ConfigSchema, field(11, invalid)],
  ]) {
    const bytes = Uint8Array.from(parts);
    const decoded = decodeBare(codec, bytes);
    assertSame(decoded, fromBinary(schema, bytes), parts.join(" "));
  }
  const verified = Uint8Array.from(field(14, invalid));
  assert.throws(() => fromBinary(e2024Pb.ConfigSchema, verified));
  assert.throws(() => decodeBare(e2024Gen.ConfigCodec, verified), TypeError);
});

test("extensions of proto2 messages are unknown fields that a codec keeps and writes", () => {
  for (let i = 0; i < 50; i++) {
    const person = withKnownEnums(() => randomMessage(proto2Pb.PersonSchema, 1));
    setExtension(person, proto2Pb.tag, pick(Strings));
    setExtension(person, proto2Pb.weight, int(1000));
    setExtension(person, proto2Pb.scores, [1, 2, int(100000)]);
    setExtension(
      person,
      proto2Pb.Holder_nested,
      withKnownEnums(() => randomMessage(proto2Pb.PersonSchema, 2)),
    );
    const bytes = toBinary(proto2Pb.PersonSchema, person);
    assert.deepEqual(proto2Gen.PersonCodec.encode(person), bytes, `#${i}`);
    assert.deepEqual(encodeBare(proto2Gen.PersonCodec, person), bytes, `#${i}`);
    const decoded = decodeBare(proto2Gen.PersonCodec, bytes);
    assertSame(decoded, fromBinary(proto2Pb.PersonSchema, bytes), `#${i}`, false);
    assert.deepEqual(encodeBare(proto2Gen.PersonCodec, decoded), bytes, `#${i}`);
    for (const extension of [proto2Pb.tag, proto2Pb.weight, proto2Pb.scores]) {
      assert.deepEqual(
        getExtension(decoded, extension),
        getExtension(person, extension),
        extension.typeName,
      );
    }
    assert.equal(
      getExtension(decoded, proto2Pb.Holder_nested).id,
      getExtension(person, proto2Pb.Holder_nested).id,
    );
  }
});

test("unknown fields of proto2 and editions messages are kept and written again", () => {
  for (const [codec, schema] of [
    [proto2Gen.PersonCodec, proto2Pb.PersonSchema],
    [editionsGen.PresenceCodec, editionsPb.PresenceSchema],
    [editionsGen.TreeCodec, editionsPb.TreeSchema],
    [e2024Gen.ConfigCodec, e2024Pb.ConfigSchema],
  ]) {
    for (let i = 0; i < 20; i++) {
      // An unknown field and an unknown group between the fields of two messages, which merge.
      const [first, second] = withKnownEnums(() => [
        toBinary(schema, randomMessage(schema, 1)),
        toBinary(schema, randomMessage(schema, 1)),
      ]);
      const bytes = Uint8Array.from([
        ...first,
        ...tag(100, 0),
        1,
        ...start(101),
        ...tag(5000, 0),
        7,
        ...stop(101),
        ...second,
      ]);
      const theirs = fromBinary(schema, bytes);
      const ours = decodeBare(codec, bytes);
      assertSame(ours, theirs, `${schema.typeName} #${i}`, false);
      assert.deepEqual(
        encodeBare(codec, ours),
        toBinary(schema, theirs),
        `${schema.typeName} #${i}`,
      );
    }
  }
});

test("the messages of the editions interop scenario are the bytes protobuf-es writes", () => {
  const { EditionsRequestSchema, EditionsResponseSchema, OpenLevel, ClosedLevel } =
    interopEditionsPb;
  const request = create(EditionsRequestSchema, {
    text: "",
    count: 41,
    point: { x: -1, y: 2 },
    packed: [1, 2, 300],
    expanded: [4, 5, 70000],
    openLevel: OpenLevel.HIGH,
    closedLevel: ClosedLevel.HIGH,
    points: [
      { x: 1, y: 2 },
      { x: 3, y: 4 },
    ],
  });
  const bytes = interopEditionsGen.EditionsRequestCodec.encode(request);
  assert.deepEqual(bytes, toBinary(EditionsRequestSchema, request));
  // text is present and empty; point is a group; packed is one field, expanded one per value.
  assert.deepEqual([...bytes.subarray(0, 8)], [0x0a, 0x00, 0x10, 0x29, 0x1b, 0x08, 0xff, 0xff]);
  const decoded = interopEditionsGen.EditionsRequestCodec.decode(bytes);
  assertSame(decoded, fromBinary(EditionsRequestSchema, bytes), "request");
  assert.equal(Object.hasOwn(decoded, "text"), true);
  assert.equal(decoded.text, "");
  const empty = interopEditionsGen.EditionsRequestCodec.decode(new Uint8Array(0));
  assert.equal(Object.hasOwn(empty, "text"), false);
  assert.equal(Object.hasOwn(empty, "openLevel"), false);
  assert.equal(Object.hasOwn(empty, "closedLevel"), false);
  assert.equal(empty.point, undefined);
  assert.equal(empty.count, 0);
  const response = create(EditionsResponseSchema, {
    textPresent: true,
    text: "",
    count: 42,
    point: { x: 2, y: -1 },
    packed: [4, 5, 70000],
    expanded: [1, 2, 300],
    openLevel: OpenLevel.HIGH,
    closedLevel: ClosedLevel.HIGH,
    points: [
      { x: 3, y: 4 },
      { x: 1, y: 2 },
    ],
  });
  const responseBytes = interopEditionsGen.EditionsResponseCodec.encode(response);
  assert.deepEqual(responseBytes, toBinary(EditionsResponseSchema, response));
  assertSame(
    interopEditionsGen.EditionsResponseCodec.decode(responseBytes),
    fromBinary(EditionsResponseSchema, responseBytes),
    "response",
  );
  // The service lists the codecs of both.
  assert.deepEqual(interopEditionsGen.EditionsEchoCodecs, [
    interopEditionsGen.EditionsRequestCodec,
    interopEditionsGen.EditionsResponseCodec,
  ]);
});

test("services have the codecs of their generated request and response types", () => {
  assert.deepEqual(gen.CodecsCodecs, [
    gen.ScalarsCodec,
    gen.WrappedCodec,
    gen.HolderCodec,
    interopGen.EchoResponseCodec,
  ]);
  assert.equal(interopGen.EchoResponseCodec.schema, interopPb.EchoResponseSchema);
  assert.equal(gen.ForeignCodec.schema, pb.ForeignSchema);
  assert.ok(editionsPb.LegacySchema);
});

/** A codec of `schema` that counts its calls and otherwise is `codec`. */
function counting(codec, schema = codec.schema) {
  const counts = { read: 0, write: 0 };
  return {
    counts,
    codec: defineCodec(
      schema,
      (...args) => (counts.read++, codec.read(...args)),
      (...args) => (counts.write++, codec.write(...args)),
    ),
  };
}

test("clients encode and decode with the codecs they are given", async () => {
  const request = counting(gen.ScalarsCodec);
  const response = counting(interopGen.EchoResponseCodec);
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    const scalars = await stream.readMessage(pb.ScalarsSchema);
    await stream.writeMessage(interopPb.EchoResponseSchema, { message: scalars.s, index: 7 });
    await stream.writeStatus();
    await stream.finish();
  });
  const client = createClient(pb.Codecs, transport, { codecs: [request.codec, response.codec] });
  const reply = await client.shared({ s: "héllo", i64: -3n });
  assert.equal(reply.message, "héllo");
  assert.equal(reply.index, 7);
  assert.deepEqual(request.counts, { read: 0, write: 1 });
  assert.deepEqual(response.counts, { read: 1, write: 0 });
});

test("clients use protobuf-es for types without a codec and for codecs of other schemas", async () => {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    const wrapped = await stream.readMessage(pb.WrappedSchema);
    await stream.writeMessage(pb.HolderSchema, { wrapped, scalars: { i32: -1 } });
    await stream.writeStatus();
    await stream.finish();
  });
  // A codec of a copy of the schema, as a second copy of the generated code would have, is
  // left alone.
  const copy = counting(gen.HolderCodec, { ...pb.HolderSchema });
  const client = createClient(pb.Codecs, transport, { codecs: [copy.codec] });
  const reply = await client.fallback({ name: "n", count: 5n });
  assert.equal(reply.wrapped.name, "n");
  assert.equal(reply.wrapped.count, 5n);
  assert.equal(reply.scalars.i32, -1);
  assert.deepEqual(copy.counts, { read: 0, write: 0 });
});

test("clients fail requests that their codecs cannot encode, and responses they cannot decode", async () => {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    await stream.readMessage(pb.ScalarsSchema);
    // An invalid string, which protobuf-es also rejects.
    await stream.write(encodeMessageFrame(Uint8Array.of(0x4a, 0x01, 0xff)));
    await stream.writeStatus();
    await stream.finish();
  });
  const client = createClient(pb.Codecs, transport, { codecs: gen.CodecsCodecs });
  await assert.rejects(
    client.echo({ i32: 1.5 }),
    (error) =>
      error.code === Code.InvalidArgument && /codec\.v1\.Scalars\.i32/.test(error.statusMessage),
  );
  await assert.rejects(client.echo({ i32: 1 }), (error) => error.code === Code.InvalidArgument);
});

test("createClient rejects codecs that aren't message codecs", () => {
  const transport = fakeTransport(async () => {});
  const cases = {
    "a codec": gen.ScalarsCodec,
    "a string": "codecs",
    "a number": 5,
    "an object": [{}],
    "a schema": [pb.ScalarsSchema],
    "a bare read and write": [{ schema: pb.ScalarsSchema, read() {}, write() {} }],
    null: [null],
  };
  for (const [what, codecs] of Object.entries(cases)) {
    assert.throws(
      () => createClient(pb.Codecs, transport, { codecs }),
      (error) => error.code === Code.InvalidArgument,
      what,
    );
  }
});

test("frames of large codec-encoded messages are written in place, with the bytes of a copy", () => {
  // Around the size from which a body gets headroom (its encoding adds 5 bytes to the string).
  for (const length of [HeadroomMin - 6, HeadroomMin - 5, 2000, 70_000]) {
    const message = create(pb.ScalarsSchema, { s: "x".repeat(length), i32: 7 });
    const body = marshalMessage(pb.ScalarsSchema, message, undefined, gen.ScalarsCodec, true);
    // A body framed with others, as a unary call's request is, gets no headroom.
    assert.equal(
      marshalMessage(pb.ScalarsSchema, message, undefined, gen.ScalarsCodec).byteOffset,
      0,
    );
    if (body.length < HeadroomMin) {
      assert.equal(body.byteOffset, 0);
      assert.deepEqual(body, toBinary(pb.ScalarsSchema, message));
      continue;
    }
    assert.equal(body.byteOffset, FrameHeadroom);
    const copied = encodeMessageFrame(body.slice());
    const frame = encodeMessageFrame(body);
    assert.equal(frame.buffer, body.buffer, "no copy");
    assert.deepEqual(frame, copied);
    // Framing the same body again, as a resent message is, gives the same frame.
    assert.deepEqual(encodeMessageFrame(body), copied);
    assert.deepEqual(body, toBinary(pb.ScalarsSchema, message));
  }
});

test("other payloads are copied into a new frame, and nothing outside it is written", () => {
  const message = create(pb.ScalarsSchema, { s: "x".repeat(HeadroomMin) });
  const body = marshalMessage(pb.ScalarsSchema, message, undefined, gen.ScalarsCodec, true);
  assert.equal(body.byteOffset, FrameHeadroom);
  const expected = encodeMessageFrame(body.slice());
  // Room in front that the codec runtime didn't make, a part of a body, and a protobuf-es body.
  const foreign = new Uint8Array(FrameHeadroom + body.length).fill(0xee);
  foreign.set(body, FrameHeadroom);
  const view = foreign.subarray(FrameHeadroom);
  const shifted = new Uint8Array(body.buffer, 0, body.length);
  for (const payload of [view, body.subarray(1), body.subarray(0, body.length - 1), shifted]) {
    const frame = encodeMessageFrame(payload);
    assert.notEqual(frame.buffer, payload.buffer);
    assert.deepEqual(frame, encodeMessageFrame(payload.slice()));
  }
  assert.ok(foreign.subarray(0, FrameHeadroom).every((b) => b === 0xee));
  const plain = marshalMessage(pb.ScalarsSchema, message);
  assert.notEqual(encodeMessageFrame(plain).buffer, plain.buffer);
  // Frames of any other type copy the body, so its header in front is a MESSAGE frame's.
  for (const type of [FrameType.ZstdMessage, FrameType.Request, 64]) {
    assert.notEqual(encodeFrame(type, body).buffer, body.buffer);
  }
  assert.deepEqual(encodeMessageFrame(body), expected);
});

test("client-streaming calls send codec-encoded messages in place", async () => {
  const received = [];
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    for (let message; (message = await stream.readMessage(interopPb.EchoRequestSchema)) !== null;) {
      received.push(message.message);
    }
    await stream.writeMessage(interopPb.EchoResponseSchema, {
      message: received.join(""),
      index: 3,
    });
    await stream.writeStatus();
    await stream.finish();
  });
  const echo = createClient(interopPb.Echo, transport, { codecs: interopGen.EchoCodecs });
  const call = await echo.clientStream();
  for (const message of ["a", "é".repeat(100), "x".repeat(5000)]) {
    await call.send({ message });
  }
  const response = await call.closeAndRecv();
  assert.deepEqual(received, ["a", "é".repeat(100), "x".repeat(5000)]);
  assert.equal(response.index, 3);
  await transport.settled();
});

/** `codec` with counts of its encode() and encodeBody() calls. */
function countingEncodes(codec) {
  const counts = { encode: 0, encodeBody: 0 };
  return {
    counts,
    codec: {
      schema: codec.schema,
      decode: (bytes) => codec.decode(bytes),
      encode: (message) => (counts.encode++, codec.encode(message)),
      encodeBody: (message) => (counts.encodeBody++, codec.encodeBody(message)),
    },
  };
}

test("only streamed request messages that go out in frames of their own get headroom", async () => {
  const transport = fakeTransport(async (stream) => {
    await stream.readRequest();
    while ((await stream.readFrame()) !== null) {
      // Every request message, whatever its frame.
    }
    await stream.writeMessage(interopPb.EchoResponseSchema, {});
    await stream.writeStatus();
    await stream.finish();
  });
  const large = "x".repeat(2 * HeadroomMin);
  const echo = countingEncodes(interopGen.EchoRequestCodec);
  const echoClient = createClient(interopPb.Echo, transport, { codecs: [echo.codec] });
  // A unary request goes out in one buffer with the REQUEST frame, which copies it anyway.
  await echoClient.unary({ message: large });
  assert.deepEqual(echo.counts, { encode: 1, encodeBody: 0 });
  const upload = await echoClient.clientStream();
  await upload.send({ message: large });
  await upload.closeAndRecv();
  assert.deepEqual(echo.counts, { encode: 1, encodeBody: 1 });
  // Requests that may travel as datagrams are copied into them.
  const plain = countingEncodes(methodsGen.PlainCodec);
  const unreliable = createClient(methodsPb.Unreliable, transport, { codecs: [plain.codec] });
  const datagrams = await unreliable.client();
  await datagrams.send({});
  await datagrams.closeAndRecv().catch(() => {});
  assert.deepEqual(plain.counts, { encode: 1, encodeBody: 0 });
  await transport.settled();
});
