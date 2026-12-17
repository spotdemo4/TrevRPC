import assert from "node:assert/strict";
import test from "node:test";

import {
  FieldDecoder,
  FieldDecoderMemory,
  FieldEncoder,
  FieldError,
  FieldTooLargeError,
} from "../src/field-compression.js";
import { FrameType } from "../src/framing.js";
import { Code } from "../src/status.js";
import { CallStreams, StreamBudget } from "../src/stream-compression.js";
import { createCompression } from "../src/zstd.js";
import { concatBytes, fromHex, hex, isStatus, readGoldenVectors } from "./support.js";

const vectors = await readGoldenVectors("fields-golden-vectors.txt");
const plain = await createCompression();
const MaxMessage = 1 << 20;

/** The names of golden vector sequences of `kind`, such as `fields` and `quote`. */
function names(kind) {
  return [
    ...new Set(
      [...vectors.keys()]
        .filter((key) => key.startsWith(`${kind}.`))
        .map((key) => key.split(".")[1]),
    ),
  ];
}

/** The payloads and messages of golden sequence `prefix`, in order. */
function sequence(prefix) {
  const items = [];
  for (let i = 0; vectors.has(`${prefix}.${i}.payload`); i += 1) {
    items.push({
      payload: fromHex(vectors.get(`${prefix}.${i}.payload`)),
      message: vectors.get(`${prefix}.${i}.message`),
    });
  }
  return items;
}

/** A client's response side that decodes field-compressed messages, and zstd ones without a dictionary. */
function responseReceiver() {
  const streams = new CallStreams(
    plain,
    new StreamBudget(),
    { requests: false, responses: true },
    { session: { requestDictionary: () => undefined }, requestType: "", accept: new Map() },
  );
  streams.offer({});
  return streams;
}

// ---------------------------------------------------------------------------------------------
// Golden vectors
// ---------------------------------------------------------------------------------------------

test("the decoder follows the golden vectors", () => {
  let checked = 0;
  for (const name of names("fields")) {
    const decoder = new FieldDecoder();
    for (const [i, { payload, message }] of sequence(`fields.${name}`).entries()) {
      assert.equal(hex(decoder.decode(payload, MaxMessage)), message, `fields.${name}.${i}`);
      checked += 1;
    }
  }
  for (const name of names("zfields")) {
    const receiver = responseReceiver();
    for (const [i, { payload, message }] of sequence(`zfields.${name}`).entries()) {
      const decoded = receiver.receiveFields(FrameType.ZstdFieldMessage, payload, MaxMessage);
      assert.equal(hex(decoded), message, `zfields.${name}.${i}`);
      checked += 1;
    }
  }
  assert.ok(names("bad").length >= 13);
  for (const name of names("bad")) {
    const decoder = new FieldDecoder();
    const payloads = sequence(`bad.${name}`).map(({ payload }) => payload);
    for (const [i, payload] of payloads.slice(0, -1).entries()) {
      decoder.decode(payload, MaxMessage);
      assert.ok(i >= 0);
    }
    assert.throws(
      () => decoder.decode(payloads.at(-1), MaxMessage),
      (error) => error instanceof FieldError,
      `bad.${name}`,
    );
    checked += 1;
  }
  assert.ok(checked > 100, `${checked}`);
});

test("a message past the limit is too large, and the decoder is unusable after it", () => {
  const [{ payload, message }] = sequence("fields.nested");
  const size = message.length / 2;
  assert.throws(
    () => new FieldDecoder().decode(payload, size - 1),
    (error) => error instanceof FieldTooLargeError,
  );
  assert.equal(hex(new FieldDecoder().decode(payload, size)), message);
  const decoder = new FieldDecoder();
  assert.throws(() => decoder.decode(payload, size - 1), FieldTooLargeError);
  assert.throws(() => decoder.decode(payload, size), FieldError);
  // At the stream level, it is ResourceExhausted.
  const receiver = responseReceiver();
  assert.throws(
    () => receiver.receiveFields(FrameType.FieldMessage, payload, size - 1),
    isStatus(Code.ResourceExhausted),
  );
});

test("the encoder reproduces the golden messages, in payloads the Rust sender wrote", () => {
  for (const name of names("fields")) {
    const encoder = new FieldEncoder();
    for (const [i, { payload, message }] of sequence(`fields.${name}`).entries()) {
      const encoded = encoder.encode(fromHex(message));
      assert.ok(encoded !== undefined, `fields.${name}.${i} was declined`);
      assert.equal(hex(encoded), hex(payload), `fields.${name}.${i}`);
    }
  }
});

// ---------------------------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------------------------

/** A small seeded generator, so a failure repeats. */
function rng(seed) {
  let state = seed >>> 0;
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const below = (n) => Math.floor(next() * n);
  const u64 = () => (BigInt(below(2 ** 32)) << 32n) | BigInt(below(2 ** 32));
  return { next, below, u64 };
}

/** The protobuf varint of an unsigned integer, a number or a bigint. */
function varint(value) {
  let v = BigInt(value);
  const out = [];
  while (v >= 0x80n) {
    out.push(Number(v & 0x7fn) | 0x80);
    v >>= 7n;
  }
  out.push(Number(v));
  return Uint8Array.from(out);
}

function tag(field, wire) {
  return varint((BigInt(field) << 3n) | BigInt(wire));
}

function lengthDelimited(field, value) {
  return concatBytes([tag(field, 2), varint(value.length), value]);
}

function fixed(width, bits) {
  const out = new Uint8Array(width);
  new DataView(out.buffer).setBigUint64(0, BigInt(bits), true);
  return out.slice(0, width);
}

function double(value) {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setFloat64(0, value, true);
  return out;
}

function float(value) {
  const out = new Uint8Array(4);
  new DataView(out.buffer).setFloat32(0, value, true);
  return out;
}

const text = (value) => new TextEncoder().encode(value);

/** A random canonical message: varints, doubles, floats, strings, bytes and nested messages. */
function randomMessage(random, depth = 0) {
  const parts = [];
  for (let n = random.below(8); n > 0; n -= 1) {
    const field = random.below(6) + 1;
    switch (random.below(depth < 3 ? 6 : 5)) {
      case 0: {
        const value = [
          () => BigInt(random.below(4)),
          () => 1_790_000_000_000n + BigInt(random.below(1000)),
          () => random.u64(),
        ][random.below(3)]();
        parts.push(tag(field, 0), varint(value));
        break;
      }
      case 1: {
        const value = [
          () => double(random.below(100_000) / 100),
          () => double(Number.NaN),
          () => double(-0),
          () => fixed(8, random.u64()),
        ][random.below(4)]();
        parts.push(tag(field, 1), value);
        break;
      }
      case 2:
        parts.push(tag(field, 5), float(random.below(1000) / 10));
        break;
      case 3: {
        const value = [
          () => text(`value-${random.below(5)}`),
          () => Uint8Array.from({ length: random.below(80) }, () => random.below(256)),
          () => text("line one\nline two"),
        ][random.below(3)]();
        parts.push(lengthDelimited(field, value));
        break;
      }
      case 4:
        parts.push(lengthDelimited(field, text("x".repeat(random.below(200) + 100))));
        break;
      default:
        parts.push(lengthDelimited(field, randomMessage(random, depth + 1)));
    }
  }
  return concatBytes(parts);
}

/**
 * Encodes messages as one direction and decodes them, checking each round-trips; returns the
 * payload sizes. A message the encoder declines fails the test, unless `mayDecline` says the
 * messages are random enough to run out of slots, which a direction only has 256 of; those are
 * skipped, and the rest must be most of them.
 */
function roundTrip(messages, { mayDecline = false } = {}) {
  const sender = new FieldEncoder();
  const receiver = new FieldDecoder();
  let declined = 0;
  const sizes = messages.map((message, i) => {
    const payload = sender.encode(message);
    if (payload === undefined) {
      assert.ok(mayDecline, `message ${i} was declined`);
      declined += 1;
      return 0;
    }
    assert.equal(hex(receiver.decode(payload, MaxMessage)), hex(message), `message ${i}`);
    assert.ok(sender.held > 0 && sender.held < 4 * FieldDecoderMemory, `message ${i}: held`);
    return payload.byteLength;
  });
  assert.ok(declined * 4 <= messages.length, `${declined} of ${messages.length} were declined`);
  return sizes;
}

test("random messages round trip", () => {
  for (let seed = 0; seed < 20; seed += 1) {
    const random = rng(seed);
    roundTrip(
      Array.from({ length: 300 }, () => randomMessage(random)),
      { mayDecline: true },
    );
  }
});

test("a correlated stream shrinks", () => {
  // A clock, a price in cents, a constant name and a repeated nested label.
  const messages = Array.from({ length: 500 }, (_, i) => {
    const label = concatBytes([
      lengthDelimited(1, text("host")),
      lengthDelimited(2, text("web-01")),
    ]);
    return concatBytes([
      lengthDelimited(1, text("AAPL1")),
      tag(2, 0),
      varint(1_790_000_000_000 + i * 1000),
      tag(3, 1),
      double((10_000 + (i % 7)) / 100),
      lengthDelimited(4, label),
    ]);
  });
  const sizes = roundTrip(messages);
  assert.ok(sizes[499] * 4 <= messages[499].length, `${sizes[499]} of ${messages[499].length}`);
});

test("the encoder declines what it cannot reproduce, and then encodes normally", () => {
  const encoder = new FieldEncoder();
  // An overlong varint, a group, a truncated field, field number 0, a fixed field cut short.
  for (const message of [
    [0x08, 0x81, 0x00],
    [0x0b, 0x0c],
    [0x0a, 0x05, 0x61],
    [0x00, 0x01],
    [0x09, 1, 2, 3],
  ]) {
    assert.equal(
      encoder.encode(Uint8Array.from(message)),
      undefined,
      hex(Uint8Array.from(message)),
    );
  }
  assert.ok(encoder.encode(Uint8Array.of(0x08, 0x01)) !== undefined);
  assert.equal(encoder.broken, false);
});

test("a message with more fields than a layout may have is declined", () => {
  const encoder = new FieldEncoder();
  const message = concatBytes(Array.from({ length: 129 }, () => Uint8Array.of(0x08, 0x01)));
  assert.equal(encoder.encode(message), undefined);
  assert.ok(encoder.encode(concatBytes(Array.from({ length: 128 }, () => Uint8Array.of(0x08, 1)))));
});

test("nested message lengths widen", () => {
  const messages = [125, 126, 127, 128, 300, 20_000].map((size) =>
    lengthDelimited(6, lengthDelimited(1, new Uint8Array(size).fill(0xff))),
  );
  roundTrip(messages);
});

test("slots start storing, stop, and start again with their values", () => {
  // 400 random IDs, then four values repeating, then random IDs again.
  const random = rng(7);
  const messages = Array.from({ length: 1600 }, (_, i) =>
    lengthDelimited(5, fixed(8, i >= 400 && i < 1200 ? BigInt(i % 4) : random.u64())),
  );
  const sizes = roundTrip(messages);
  // Stored again: a layout reference and a value reference.
  assert.equal(sizes[1199], 2);
  // Back to literals: the reference, the length and eight bytes.
  assert.equal(sizes[1599], 10);
});

test("the encoder introduces a new layout's slots before it applies announcements", () => {
  for (const stopping of [true, false]) {
    const random = rng(3);
    const sender = new FieldEncoder();
    const receiver = new FieldDecoder();
    // The fields 1 to `fields` are constant, but the sixteenth, whose value is random or "shadow".
    const message = (fields, randomValue) =>
      concatBytes(
        Array.from({ length: fields }, (_, i) => {
          const field = i + 1;
          let value = text(`constant-${field}`);
          if (field === 16) {
            value = randomValue ? fixed(8, random.u64()) : text("shadow");
          }
          return lengthDelimited(field, value);
        }),
      );
    const send = (m) => {
      const payload = sender.encode(m);
      assert.ok(payload !== undefined);
      assert.equal(hex(receiver.decode(payload, MaxMessage)), hex(m));
    };
    // The sixteenth slot stores values that never hit, and stops once its table is full.
    for (let i = 0; i < 128; i += 1) {
      send(message(16, true));
    }
    if (stopping) {
      // The announcement that it stops comes with a message that has a new field.
      send(message(17, true));
      continue;
    }
    // The sixteenth slot, now literal, sees its values hit its shadow table, which makes the
    // sender want to store again with a message that has a new field.
    for (let i = 0; i < 8; i += 1) {
      send(message(16, false));
    }
    send(message(17, false));
    send(message(17, false));
  }
});

test("corrupt payloads never crash the decoder", () => {
  const random = rng(99);
  const encoder = new FieldEncoder();
  const payloads = Array.from({ length: 200 }, () => encoder.encode(randomMessage(random))).filter(
    (payload) => payload !== undefined,
  );
  assert.ok(payloads.length > 100);
  for (let trial = 0; trial < 1500; trial += 1) {
    const decoder = new FieldDecoder();
    const corruptAt = random.below(payloads.length);
    for (const [i, original] of payloads.entries()) {
      let payload = original;
      if (i === corruptAt && payload.length > 0) {
        payload = payload.slice();
        switch (trial % 3) {
          case 0:
            payload[random.below(payload.length)] ^= 1 << random.below(8);
            break;
          case 1:
            payload = payload.slice(0, random.below(payload.length));
            break;
          default:
            payload = concatBytes([payload, Uint8Array.of(random.below(256))]);
        }
      }
      try {
        decoder.decode(payload, 1 << 16);
      } catch (error) {
        assert.ok(
          error instanceof FieldError || error instanceof FieldTooLargeError,
          String(error),
        );
        break;
      }
    }
  }
});

// ---------------------------------------------------------------------------------------------
// 64-bit integers and decimals
// ---------------------------------------------------------------------------------------------

const Mask = (1n << 64n) - 1n;
const zigzag = (x) => ((x << 1n) ^ (BigInt.asIntN(64, x) >> 63n)) & Mask;
const unzigzag = (x) => ((x >> 1n) ^ -(x & 1n)) & Mask;

/**
 * The bigints a call of one integer slot would carry: a model of the wire format's integer
 * encodings, to check the decoder's word-pair arithmetic against.
 */
function integerCodes(mode, values) {
  let previous = 0n;
  let delta = 0n;
  let zigzagDelta = 0n;
  return values.map((value) => {
    let code;
    switch (mode) {
      case 0:
        code = value;
        break;
      case 1:
        code = zigzag((value - previous) & Mask);
        break;
      case 2:
        code = zigzag((value - previous - delta) & Mask);
        break;
      case 3:
        code = zigzag((unzigzag(value) - unzigzag(previous)) & Mask);
        break;
      default:
        code = zigzag((unzigzag(value) - unzigzag(previous) - zigzagDelta) & Mask);
    }
    delta = (value - previous) & Mask;
    zigzagDelta = (unzigzag(value) - unzigzag(previous)) & Mask;
    previous = value;
    return code;
  });
}

/** The payloads of one varint field (field 1) holding `values` in integer encoding `mode`. */
function integerPayloads(mode, values) {
  return integerCodes(mode, values).map((code, i) =>
    i === 0
      ? // A new layout of one varint field, with an announcement of the slot's encoding.
        concatBytes([
          varint(1),
          varint(1),
          varint(0x08),
          varint(1),
          varint(0),
          Uint8Array.of(mode),
          varint(code),
        ])
      : // The layout, by reference, then the field.
        concatBytes([varint(2), varint(code)]),
  );
}

test("integers are exact over the full unsigned 64-bit range in every encoding", () => {
  const random = rng(5);
  const edges = [
    0n,
    1n,
    127n,
    128n,
    2n ** 31n,
    2n ** 32n - 1n,
    2n ** 32n,
    2n ** 53n,
    2n ** 63n - 1n,
    2n ** 63n,
    Mask,
  ];
  const values = [
    ...edges,
    ...edges.toReversed(),
    ...Array.from({ length: 300 }, () => random.u64()),
  ];
  for (let mode = 0; mode <= 4; mode += 1) {
    const decoder = new FieldDecoder();
    for (const [i, payload] of integerPayloads(mode, values).entries()) {
      const expected = concatBytes([tag(1, 0), varint(values[i])]);
      assert.equal(
        hex(decoder.decode(payload, MaxMessage)),
        hex(expected),
        `mode ${mode}, value ${i}`,
      );
    }
    // The sender agrees with the model when it starts in each encoding, whichever it picks.
    roundTrip(values.map((value) => concatBytes([tag(1, 0), varint(value)])));
  }
});

test("a decoder accepts a varint in any encoding of up to 10 bytes, and no more than 64 bits", () => {
  // A new layout of one varint field, then its code; the reference, count and tag are padded.
  const message = (...code) => Uint8Array.of(0x80, 0x00, 0x81, 0x00, 0x88, 0x00, ...code);
  assert.equal(hex(new FieldDecoder().decode(message(0x81, 0x80, 0x80, 0x00), MaxMessage)), "0801");
  const ten = (last) => message(...Array(9).fill(0xff), last);
  assert.equal(
    hex(new FieldDecoder().decode(ten(0x01), MaxMessage)),
    hex(concatBytes([tag(1, 0), varint(Mask)])),
  );
  assert.throws(() => new FieldDecoder().decode(ten(0x02), MaxMessage), FieldError);
  assert.throws(
    () => new FieldDecoder().decode(message(...Array(10).fill(0x80), 0x00), MaxMessage),
    FieldError,
  );
});

/** The payloads of one field with wire type `wire` (1: double, 5: float) in encoding `mode`, from codes. */
function fixedPayloads(wire, mode, codes) {
  return codes.map((code, i) =>
    i === 0
      ? concatBytes([
          varint(1),
          varint(1),
          varint((1 << 3) | wire),
          varint(1),
          varint(0),
          Uint8Array.of(mode),
          code,
        ])
      : concatBytes([varint(2), code]),
  );
}

test("decimals divide in binary64, and floats round again to binary32", () => {
  // Decimal integers 12345, -1, 0 and 99999999 at exponents 2, 9, 3 and 9.
  const cases = [
    [2, [12345n], (n, e) => n / 10 ** e],
    [9, [-1n], (n, e) => n / 10 ** e],
    [3, [0n], (n, e) => n / 10 ** e],
    [9, [99999999n], (n, e) => n / 10 ** e],
  ];
  for (const [exp, [n], divide] of cases) {
    const code = varint(zigzag(n & Mask) << 1n);
    const [payload] = fixedPayloads(1, 2 + exp, [code]);
    const expected = double(divide(Number(n), exp));
    assert.equal(
      hex(new FieldDecoder().decode(payload, MaxMessage)),
      hex(concatBytes([tag(1, 1), expected])),
    );
    const [floats] = fixedPayloads(5, 2 + exp, [code]);
    assert.equal(
      hex(new FieldDecoder().decode(floats, MaxMessage)),
      hex(concatBytes([tag(1, 5), float(divide(Number(n), exp))])),
    );
  }
  // 1/10 as a float is not 1/10 as a double rounded the other way: binary64 then binary32.
  const [tenth] = fixedPayloads(5, 3, [varint(zigzag(1n) << 1n)]);
  assert.equal(
    hex(new FieldDecoder().decode(tenth, MaxMessage)),
    hex(concatBytes([tag(1, 5), float(0.1)])),
  );
  // An odd code other than 1 is invalid; 1 carries the raw value.
  assert.throws(
    () => new FieldDecoder().decode(fixedPayloads(1, 4, [varint(3)])[0], MaxMessage),
    FieldError,
  );
  const raw = double(Number.NaN);
  assert.equal(
    hex(
      new FieldDecoder().decode(
        fixedPayloads(1, 4, [concatBytes([varint(1), raw])])[0],
        MaxMessage,
      ),
    ),
    hex(concatBytes([tag(1, 1), raw])),
  );
});

test("decimal slots send values with no exact decimal raw, and the rest as decimals", () => {
  const values = [
    59.99,
    60.01,
    Number.NaN,
    -0,
    Number.POSITIVE_INFINITY,
    1e300,
    -2.5,
    0.1 + 0.2,
    2 ** 52 + 0.5,
    1 / 3,
  ];
  const messages = [];
  for (let i = 0; i < 120; i += 1) {
    messages.push(
      concatBytes([tag(1, 1), double(values[i % values.length] + (i % 3 === 0 ? 0 : 0))]),
    );
  }
  const prices = Array.from({ length: 200 }, (_, i) =>
    concatBytes([tag(1, 1), double((1000 + i * 7) / 100), tag(2, 5), float((i % 50) / 10)]),
  );
  roundTrip(messages);
  const sizes = roundTrip(prices);
  // A price and a float, each a delta of decimal integers, in a layout reference and two bytes.
  assert.ok(sizes[199] <= 4, `${sizes[199]}`);
});

test("rounding halves away from zero finds decimals the way Go's math.Round does", () => {
  // -0.5 at exponent 0 rounds to -1 (not -0), which does not scale back to -0.5, so it goes raw;
  // either way the value survives.
  const values = [-0.5, 0.5, -1.5, 2.5, -2.5, 1e15 + 0.5, -(2 ** 53) + 1];
  const messages = Array.from({ length: 400 }, (_, i) =>
    concatBytes([tag(1, 1), double(values[i % values.length])]),
  );
  roundTrip(messages);
});

test("the decoder is unusable after an error", () => {
  const encoder = new FieldEncoder();
  const decoder = new FieldDecoder();
  const payload = encoder.encode(Uint8Array.of(0x08, 0x01));
  assert.throws(() => decoder.decode(payload.subarray(0, payload.length - 1), 1024), FieldError);
  assert.throws(() => decoder.decode(payload, 1024), FieldError);
});

test("a layout reference to a layout that does not exist, or of another type, is invalid", () => {
  // Top-level reference 3 shifted left with no announcements: layout 2, of which there are none.
  assert.throws(() => new FieldDecoder().decode(Uint8Array.of(0x06), MaxMessage), FieldError);
});
