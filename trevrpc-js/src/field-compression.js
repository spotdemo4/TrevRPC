// The codec of field compression: FIELD_MESSAGE payloads, which encode a serialized protobuf
// message field by field against the earlier messages of its direction of a call (see "Field
// Compression" in the wiki's Protocol and Wire Format). It is the Go and Rust runtimes' codec in
// plain JavaScript, so a page that never loads zstd can still use it, and the golden vectors in
// testdata/fields-golden-vectors.txt lock its decoding.
//
// A payload is the message's layout (its tags and their kinds, or a reference to a layout sent
// before) and then each field's value, encoded by the field's slot: integers raw or as deltas,
// doubles and floats raw, combined by XOR with the previous value or as decimal deltas, strings,
// bytes and nested messages literally or as references to the slot's stored values.
//
// The receiver needs no schema: layouts say what kind each field is, and slots and nested types
// are numbered in the order layouts introduce them. It keeps no statistics either: the sender
// decides each slot's encoding and announces changes at the start of a message. How it decides is
// its own business, so the heuristics of FieldEncoder are not part of the format.
//
// Integers are 64 bits wide, and every operation on them wraps, so they are handled as pairs of
// unsigned 32-bit words, `hi` and `lo`, without allocating: the helpers below return the low word
// and leave the high word in `high`.

// Limits, fixed by the format.

/** The nested message types a direction may introduce, the direction's message type included. */
const MaxTypes = 64;
/** The slots a direction may introduce. */
const MaxSlots = 256;
/** The layouts a direction keeps; a new one replaces the oldest. */
const LayoutCount = 32;
/** The fields one layout may have. */
const MaxLayoutFields = 128;
/** How deeply messages may nest, the direction's message being depth 0. */
const MaxDepth = 32;
/** The values a storing slot keeps; a new value replaces the oldest ones it needs room for. */
const MaxTableEntries = 128;
/** The total size of the values a storing slot keeps. */
const MaxTableBytes = 4096;
/** The longest string or bytes value a slot stores. */
const MaxStoredBytes = 64;
/** The longest nested message a slot stores. */
const MaxStoredMessage = 128;
/** The slots that may store values at the same time. */
const MaxStoring = 16;

// Sender limits, not part of the format.

/**
 * The string, bytes and message slots whose would-be hits the sender tracks while they are
 * literal, in shadow tables of their own; slots beyond them only store while they start out
 * storing.
 */
const MaxShadowed = 32;
/** Bounds of a shadow table: enough to see whether a slot's values repeat, which is all it is for. */
const ShadowEntries = 32;
const ShadowBytes = 1024;
/** What a layout field costs the sender's memory, besides the bytes it keeps for it. */
const StepSize = 16;

/**
 * What the sender counts toward what its state holds (FieldEncoder.held) for each slot, each
 * layout and each layout field, and for each stored value beyond its bytes: the table's entry and
 * the index's.
 */
const SlotCost = 192;
const LayoutCost = 96;
const LayoutFieldCost = StepSize + 24;
const EntryCost = 64;

/**
 * The most memory a direction's decoder can hold, in bytes: its stored values, layouts and slots
 * at their limits, with allocation overhead. The stream compression budget reserves it.
 */
export const FieldDecoderMemory =
  MaxStoring * (MaxTableBytes + MaxTableEntries * 40) +
  LayoutCount * (MaxLayoutFields * StepSize + 64) +
  MaxSlots * 128 +
  4096;

/** The scratch buffer of a decoder is dropped after a message larger than this. */
const MaxScratch = 64 * 1024;

/** Why a payload was rejected; the direction cannot continue after it. */
export class FieldError extends Error {
  constructor(message) {
    super(message);
    this.name = "FieldError";
  }
}

/** A message that would be larger than the receiver allows; the direction cannot continue. */
export class FieldTooLargeError extends Error {
  constructor() {
    super("field-compressed message is too large");
    this.name = "FieldTooLargeError";
  }
}

const Bad = "invalid FIELD_MESSAGE payload";

/** The kind of a field, which its tag's wire type and, for wire type 2, its layout entry say. */
const Varint = 0;
const Fixed64 = 1;
const Fixed32 = 2;
const Bytes = 3;
const Message = 4;

/** Integer encodings. */
const IntRaw = 0;
const IntDelta = 1;
const IntDelta2 = 2;
const IntZigzag = 3;
const IntZigzagDelta = 4;

/** Fixed-width encodings: raw and XOR; `FixedDecimal + e` is decimal with exponent `e`. */
const FixedRaw = 0;
const FixedXor = 1;
const FixedDecimal = 2;
/** The largest decimal exponent of a double or float slot. */
const MaxExp = 9;

/** String, bytes and nested message encodings. */
const Literal = 0;
const Stored = 1;

const Pow10 = [1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];

const TwoPow32 = 4294967296;
/** The bounds of an exactly representable integer. */
const TwoPow53 = 9007199254740992;

function stores(kind) {
  return kind === Bytes || kind === Message;
}

/** Whether `mode` is an encoding of slots of `kind`. */
function validMode(kind, mode) {
  switch (kind) {
    case Varint:
      return mode <= IntZigzagDelta;
    case Fixed64:
    case Fixed32:
      return mode <= FixedDecimal + MaxExp;
    default:
      return mode <= Stored;
  }
}

// ---------------------------------------------------------------------------------------------
// 64-bit arithmetic on pairs of words
// ---------------------------------------------------------------------------------------------

/** The high word a helper just computed; the helper returns the low word. */
let high = 0;
/** The value readUvarint just read. */
let readHigh = 0;
let readLow = 0;

/**
 * Reads a protobuf varint at `pos`, ending at `end`, into `readHigh` and `readLow`, and returns
 * the position after it, or -1 for a varint that is cut short or does not fit 64 bits. Any
 * encoding of at most 10 bytes is accepted, non-minimal ones included.
 */
function readUvarint(bytes, pos, end) {
  let lo = 0;
  let hi = 0;
  for (let i = 0, shift = 0; i < 10; i += 1, shift += 7) {
    if (pos >= end) {
      return -1;
    }
    const byte = bytes[pos];
    pos += 1;
    const part = byte & 0x7f;
    if (shift < 32) {
      lo |= part << shift;
      if (shift > 25) {
        hi |= part >>> (32 - shift);
      }
    } else {
      hi |= part << (shift - 32);
    }
    if (byte < 0x80) {
      if (i === 9 && byte > 1) {
        return -1;
      }
      readLow = lo >>> 0;
      readHigh = hi >>> 0;
      return pos;
    }
  }
  return -1;
}

/**
 * Like readUvarint, but refuses an encoding longer than necessary, so writing the value back
 * reproduces it.
 */
function readCanonicalUvarint(bytes, pos, end) {
  const next = readUvarint(bytes, pos, end);
  return next < 0 || next - pos !== varintSize(readHigh, readLow) ? -1 : next;
}

/** The length of the protobuf varint of a 64-bit value. */
function varintSize(hi, lo) {
  if (hi === 0) {
    return lo < 0x80 ? 1 : lo < 0x4000 ? 2 : lo < 0x200000 ? 3 : lo < 0x10000000 ? 4 : 5;
  }
  return Math.ceil((64 - Math.clz32(hi)) / 7);
}

function add64(ah, al, bh, bl) {
  const sum = al + bl;
  high = (ah + bh + (sum > 0xffffffff ? 1 : 0)) >>> 0;
  return sum >>> 0;
}

function sub64(ah, al, bh, bl) {
  high = (ah - bh - (al < bl ? 1 : 0)) >>> 0;
  return (al - bl) >>> 0;
}

/** `(x << 1) ^ (x >> 63)`: maps a two's complement integer to an unsigned one. */
function zigzag64(hi, lo) {
  const sign = hi >> 31;
  high = (((hi << 1) | (lo >>> 31)) ^ sign) >>> 0;
  return ((lo << 1) ^ sign) >>> 0;
}

/** The inverse of zigzag64: `(x >> 1) ^ -(x & 1)`. */
function unzigzag64(hi, lo) {
  const sign = -(lo & 1);
  high = ((hi >>> 1) ^ sign) >>> 0;
  return (((lo >>> 1) | (hi << 31)) ^ sign) >>> 0;
}

/** The integer `value`, whose magnitude is below 2^53, as a pair. */
function fromNumber(value) {
  const hi = Math.floor(value / TwoPow32);
  high = hi >>> 0;
  return value - hi * TwoPow32;
}

/** The 64-bit integer's low word shifted right by one bit, for a code that is shifted. */
function shiftRight1(hi, lo) {
  high = hi >>> 1;
  return ((lo >>> 1) | (hi << 31)) >>> 0;
}

// ---------------------------------------------------------------------------------------------
// Decimals
// ---------------------------------------------------------------------------------------------

const Scratch = new DataView(new ArrayBuffer(8));

/**
 * The value n / 10^exp, with n a 64-bit two's complement pair, as a double's bits (width 8) or a
 * float's (width 4): n converted to binary64, divided in binary64 and, for a float, converted to
 * binary32, all rounding to the nearest, ties to even. Returns the low word.
 */
function unscale(width, nHigh, nLow, exp) {
  const value = ((nHigh | 0) * TwoPow32 + nLow) / Pow10[exp];
  if (width === 8) {
    Scratch.setFloat64(0, value, true);
    high = Scratch.getUint32(4, true);
    return Scratch.getUint32(0, true);
  }
  Scratch.setFloat32(0, value, true);
  high = 0;
  return Scratch.getUint32(0, true);
}

/** Rounds to the nearest integer, halves away from zero, as Go's math.Round does. */
function roundHalfAway(value) {
  return value < 0 ? -Math.round(-value) : Math.round(value);
}

/** The decimal integer exactDecimal found. */
let decimal = 0;

/**
 * Whether a decimal integer unscales exactly to the bits (`hi`, `lo`) at `exp`, and if there is
 * one, sets `decimal` to it.
 */
function exactDecimal(width, hi, lo, exp) {
  let value;
  if (width === 8) {
    Scratch.setUint32(0, lo, true);
    Scratch.setUint32(4, hi, true);
    value = Scratch.getFloat64(0, true);
  } else {
    Scratch.setUint32(0, lo, true);
    value = Scratch.getFloat32(0, true);
  }
  if (!Number.isFinite(value)) {
    return false;
  }
  // Adding zero turns a negative zero into the zero that int64 conversion gives.
  const n = roundHalfAway(value * Pow10[exp]) + 0;
  if (Math.abs(n) >= TwoPow53) {
    return false;
  }
  const bits = fromNumber(n);
  const nHigh = high;
  const low = unscale(width, nHigh, bits, exp);
  if (low !== lo || high !== (width === 8 ? hi : 0)) {
    return false;
  }
  decimal = n;
  return true;
}

// ---------------------------------------------------------------------------------------------
// Bytes
// ---------------------------------------------------------------------------------------------

/** A growable byte buffer, the decoder's output and the encoder's scratch space. */
class Sink {
  bytes = new Uint8Array(256);
  length = 0;

  /** Makes room for `count` more bytes. */
  reserve(count) {
    const needed = this.length + count;
    if (needed > this.bytes.length) {
      const grown = new Uint8Array(Math.max(needed, this.bytes.length * 2));
      grown.set(this.bytes.subarray(0, this.length));
      this.bytes = grown;
    }
  }

  byte(value) {
    this.reserve(1);
    this.bytes[this.length] = value;
    this.length += 1;
  }

  /** Appends the protobuf varint of a 64-bit value. */
  varint(hi, lo) {
    this.reserve(10);
    const bytes = this.bytes;
    let position = this.length;
    while (hi !== 0 || lo > 0x7f) {
      bytes[position] = (lo & 0x7f) | 0x80;
      position += 1;
      lo = ((lo >>> 7) | (hi << 25)) >>> 0;
      hi >>>= 7;
    }
    bytes[position] = lo;
    this.length = position + 1;
  }

  /** Appends the varint of a non-negative integer below 2^53. */
  number(value) {
    if (value < 0x80) {
      this.byte(value);
    } else {
      const hi = Math.floor(value / TwoPow32);
      this.varint(hi, value - hi * TwoPow32);
    }
  }

  /** Appends the low `width` (4 or 8) bytes of a 64-bit value, little-endian. */
  fixed(hi, lo, width) {
    this.reserve(width);
    const bytes = this.bytes;
    const at = this.length;
    bytes[at] = lo;
    bytes[at + 1] = lo >>> 8;
    bytes[at + 2] = lo >>> 16;
    bytes[at + 3] = lo >>> 24;
    if (width === 8) {
      bytes[at + 4] = hi;
      bytes[at + 5] = hi >>> 8;
      bytes[at + 6] = hi >>> 16;
      bytes[at + 7] = hi >>> 24;
    }
    this.length = at + width;
  }

  /** Appends `source[start, end)`. */
  copy(source, start, end) {
    const count = end - start;
    this.reserve(count);
    if (count < 32) {
      // Most values are short, and a view costs more than the loop.
      const bytes = this.bytes;
      for (let i = 0, at = this.length; i < count; i += 1) {
        bytes[at + i] = source[start + i];
      }
    } else {
      this.bytes.set(source.subarray(start, end), this.length);
    }
    this.length += count;
  }

  /** Appends the bytes of another sink. */
  append(other) {
    this.copy(other.bytes, 0, other.length);
  }
}

/** Reads width (4 or 8) bytes at `pos` as a little-endian pair into `readHigh` and `readLow`. */
function readFixed(bytes, pos, width) {
  readLow =
    (bytes[pos] | (bytes[pos + 1] << 8) | (bytes[pos + 2] << 16) | (bytes[pos + 3] << 24)) >>> 0;
  readHigh =
    width === 8
      ? (bytes[pos + 4] |
          (bytes[pos + 5] << 8) |
          (bytes[pos + 6] << 16) |
          (bytes[pos + 7] << 24)) >>>
        0
      : 0;
}

/** The varint of a tag, as protobuf writes it. */
function tagBytes(hi, lo) {
  const sink = new Sink();
  sink.varint(hi, lo);
  return sink.bytes.slice(0, sink.length);
}

/** A 32-bit FNV-1a hash of `bytes[start, end)`. */
function hashBytes(bytes, start, end) {
  let hash = 0x811c9dc5;
  for (let i = start; i < end; i += 1) {
    hash = Math.imul(hash ^ bytes[i], 0x01000193);
  }
  return hash >>> 0;
}

function equalBytes(stored, bytes, start, end) {
  if (stored.length !== end - start) {
    return false;
  }
  for (let i = 0; i < stored.length; i += 1) {
    if (stored[i] !== bytes[start + i]) {
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------------------------------
// State both sides keep
// ---------------------------------------------------------------------------------------------

/**
 * A slot's stored values, oldest first. A reference names a value by its age: 0 is the newest.
 */
class Table {
  /** `entries[head...]` are the values; the ones before `head` were dropped. */
  entries = [];
  head = 0;
  bytes = 0;
  /** The values ever stored, which numbers them from 0. */
  inserted = 0;

  get length() {
    return this.entries.length - this.head;
  }

  clear() {
    this.entries.length = 0;
    this.head = 0;
    this.bytes = 0;
    this.inserted = 0;
  }

  /**
   * Stores a copy of `source[start, end)`, first dropping the oldest values until it has room.
   * The sender, which keeps an index of the table by the values' hashes, passes it to have the
   * dropped values removed from it. A table of at most `entries` values and `bytes` bytes.
   */
  push(source, start, end, index, entries = MaxTableEntries, bytes = MaxTableBytes) {
    const size = end - start;
    let spare;
    while (this.length >= entries || this.bytes + size > bytes) {
      if (this.length === 0) {
        break;
      }
      const old = this.entries[this.head];
      this.entries[this.head] = undefined;
      this.head += 1;
      this.bytes -= old.length;
      this.dropped += 1;
      this.droppedBytes += old.length;
      if (index !== undefined) {
        const number = this.inserted - this.length - 1;
        const hash = hashBytes(old, 0, old.length);
        if (index.get(hash) === number) {
          index.delete(hash);
        }
      }
      spare = old;
    }
    if (this.head >= 64 && this.head * 2 >= this.entries.length) {
      this.entries = this.entries.slice(this.head);
      this.head = 0;
    }
    let value;
    if (spare?.length === size) {
      value = spare;
      value.set(source.subarray(start, end));
    } else {
      value = source.slice(start, end);
    }
    this.entries.push(value);
    this.bytes += size;
    this.inserted += 1;
  }

  /** How many values the last push dropped, and their total size; the sender counts them. */
  dropped = 0;
  droppedBytes = 0;

  /** Starts counting what pushes drop. */
  resetDropped() {
    this.dropped = 0;
    this.droppedBytes = 0;
  }

  /** What the table counts toward what the sender's state holds. */
  cost() {
    return this.bytes + this.length * EntryCost;
  }

  /** The value of age `age`, or undefined. */
  get(age) {
    return age >= this.length ? undefined : this.entries[this.entries.length - 1 - age];
  }

  /** The age of the value numbered `number`, or -1 if it is no longer stored. */
  ageOf(number) {
    if (number >= this.inserted) {
      return -1;
    }
    const age = this.inserted - number - 1;
    return age < this.length ? age : -1;
  }
}

/** A slot's values, as both sides keep them. */
class Slot {
  kind;
  mode;
  child;
  /** The previous value's bits; a varint slot also keeps its previous deltas. */
  prevHigh = 0;
  prevLow = 0;
  deltaHigh = 0;
  deltaLow = 0;
  zigzagDeltaHigh = 0;
  zigzagDeltaLow = 0;
  /** A decimal slot's previous decimal integer, two's complement. */
  nHigh = 0;
  nLow = 0;
  /** A string, bytes or message slot's stored values. */
  table;

  constructor(kind, child, mode) {
    this.kind = kind;
    this.child = child;
    this.mode = mode;
    if (stores(kind)) {
      this.table = new Table();
    }
  }

  get storing() {
    return this.table !== undefined && this.mode === Stored;
  }

  /** Whether the table has no room for a value of the longest size it stores without dropping one. */
  tableFull() {
    if (this.table === undefined) {
      return false;
    }
    const longest = this.kind === Message ? MaxStoredMessage : MaxStoredBytes;
    return this.table.length >= MaxTableEntries || this.table.bytes + longest > MaxTableBytes;
  }

  /** Switches to `mode`, as an announcement says, on both sides. */
  switchMode(mode) {
    if (mode === this.mode) {
      return;
    }
    this.mode = mode;
    if (this.table !== undefined) {
      this.table.clear();
    } else if (this.kind === Fixed64 || this.kind === Fixed32) {
      this.nHigh = 0;
      this.nLow = 0;
    }
  }
}

/** The key of a slot: its kind and tag in a nested message type. */
function slotKey(type, kind, tagHigh, tagLow) {
  const group = type * 5 + kind;
  return tagHigh === 0 ? group * TwoPow32 + tagLow : `${group}:${tagHigh}:${tagLow}`;
}

/** A layout: the tag bytes and the slot of each of its fields, of a message type. */
class Layout {
  type;
  tags;
  slots;

  constructor(type, tags, slots) {
    this.type = type;
    this.tags = tags;
    this.slots = slots;
  }
}

/** The slots and layouts a direction has introduced, which both sides keep alike. */
class Shared {
  slots = [];
  /** Finds a layout entry's slot. */
  keys = new Map();
  types = 1;
  layouts = [];
  nextLayout = 0;
  storing = 0;

  /** The slot of the tag in type `type` with `kind`, introduced if new; -1 if there is no room. */
  slot(type, tagHigh, tagLow, kind) {
    const key = slotKey(type, kind, tagHigh, tagLow);
    const known = this.keys.get(key);
    if (known !== undefined) {
      return known;
    }
    if (this.slots.length >= MaxSlots) {
      return -1;
    }
    let child = 0;
    if (kind === Message) {
      if (this.types >= MaxTypes) {
        return -1;
      }
      this.types += 1;
      child = this.types - 1;
    }
    // A new string, bytes or message slot stores its values while fewer than MaxStoring slots do.
    let mode = Literal;
    if (stores(kind) && this.storing < MaxStoring) {
      mode = Stored;
      this.storing += 1;
    }
    const slot = this.slots.length;
    this.slots.push(new Slot(kind, child, mode));
    this.keys.set(key, slot);
    return slot;
  }

  pushLayout(layout) {
    const position = this.nextLayout;
    this.nextLayout = (position + 1) % LayoutCount;
    this.layouts[position] = layout;
  }

  /**
   * Applies an announcement to a slot, keeping count of the slots that store. An invalid one,
   * including one that would make too many slots store, changes nothing and returns false.
   */
  announce(slot, mode) {
    if (!(slot >= 0 && slot < this.slots.length)) {
      return false;
    }
    const target = this.slots[slot];
    if (!validMode(target.kind, mode)) {
      return false;
    }
    const was = target.storing;
    const will = stores(target.kind) && mode === Stored;
    if (will && !was && this.storing >= MaxStoring) {
      return false;
    }
    target.switchMode(mode);
    if (will && !was) {
      this.storing += 1;
    } else if (was && !will) {
      this.storing -= 1;
    }
    return true;
  }
}

/** The value of an integer slot from its code in encoding `mode`, as a pair. */
function decodeInt(mode, codeHigh, codeLow, slot) {
  if (mode === IntRaw) {
    high = codeHigh;
    return codeLow;
  }
  let low = unzigzag64(codeHigh, codeLow);
  let hi = high;
  switch (mode) {
    case IntDelta:
      return add64(slot.prevHigh, slot.prevLow, hi, low);
    case IntDelta2: {
      low = add64(slot.deltaHigh, slot.deltaLow, hi, low);
      return add64(slot.prevHigh, slot.prevLow, high, low);
    }
    default: {
      const previous = unzigzag64(slot.prevHigh, slot.prevLow);
      const previousHigh = high;
      if (mode === IntZigzagDelta) {
        low = add64(slot.zigzagDeltaHigh, slot.zigzagDeltaLow, hi, low);
        hi = high;
      }
      low = add64(previousHigh, previous, hi, low);
      return zigzag64(high, low);
    }
  }
}

/** Records the value (`hi`, `lo`) in an integer slot: its deltas and previous value. */
function advanceInt(slot, hi, lo) {
  slot.deltaLow = sub64(hi, lo, slot.prevHigh, slot.prevLow);
  slot.deltaHigh = high;
  const value = unzigzag64(hi, lo);
  const valueHigh = high;
  const previous = unzigzag64(slot.prevHigh, slot.prevLow);
  const previousHigh = high;
  slot.zigzagDeltaLow = sub64(valueHigh, value, previousHigh, previous);
  slot.zigzagDeltaHigh = high;
  slot.prevHigh = hi;
  slot.prevLow = lo;
}

// ---------------------------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------------------------

/**
 * One direction's field-compression state, from its receiver's side. After an error it is
 * unusable: every later payload fails.
 */
export class FieldDecoder {
  #shared = new Shared();
  #failed = false;
  /** A scratch list of a new layout's tags and kinds. */
  #entries = [];
  /** The payload being decoded, and the position in it. */
  #input = new Uint8Array(0);
  #position = 0;
  /** The message so far, and how long it may grow. */
  #out = new Sink();
  #max = 0;

  /**
   * Decodes the payload of a FIELD_MESSAGE and returns the message. A message that would be larger
   * than `maxSize` is rejected with a FieldTooLargeError as soon as decoding passes that size;
   * every other fault is a FieldError. The decoder is unusable after either.
   */
  decode(payload, maxSize) {
    if (this.#failed) {
      throw new FieldError("field compression state is unusable after an error");
    }
    this.#input = payload;
    this.#position = 0;
    this.#out.length = 0;
    this.#max = maxSize;
    try {
      this.#message(0, 0);
      if (this.#position !== payload.byteLength) {
        throw new FieldError("FIELD_MESSAGE payload has bytes after its message");
      }
      return this.#out.bytes.slice(0, this.#out.length);
    } catch (error) {
      this.#failed = true;
      throw error;
    } finally {
      this.#input = new Uint8Array(0);
      if (this.#out.bytes.length > MaxScratch) {
        this.#out = new Sink();
      }
    }
  }

  /** Reads a varint of the payload into `readHigh` and `readLow`. */
  #uvarint() {
    const next = readUvarint(this.#input, this.#position, this.#input.byteLength);
    if (next < 0) {
      throw new FieldError(Bad);
    }
    this.#position = next;
  }

  /** Takes `count` bytes off the payload and returns the position they start at. */
  #take(count) {
    const at = this.#position;
    if (!(count >= 0 && count <= this.#input.byteLength - at)) {
      throw new FieldError(Bad);
    }
    this.#position = at + count;
    return at;
  }

  /** Reads a new layout of type `type`, introducing its slots and nested types. */
  #readLayout(type) {
    this.#uvarint();
    if (readHigh !== 0 || readLow > MaxLayoutFields) {
      throw new FieldError("layout has too many fields");
    }
    const count = readLow;
    const entries = this.#entries;
    entries.length = 0;
    for (let i = 0; i < count; i += 1) {
      this.#uvarint();
      const tagHigh = readHigh;
      const tagLow = readLow;
      let kind;
      switch (tagLow & 7) {
        case 0:
          kind = Varint;
          break;
        case 1:
          kind = Fixed64;
          break;
        case 5:
          kind = Fixed32;
          break;
        case 2: {
          const byte = this.#input[this.#take(1)];
          if (byte === 0) {
            kind = Bytes;
          } else if (byte === 1) {
            kind = Message;
          } else {
            throw new FieldError("layout field has an unknown kind");
          }
          break;
        }
        default:
          throw new FieldError("layout field has an unsupported wire type");
      }
      if (tagHigh === 0 && tagLow >>> 3 === 0) {
        throw new FieldError("layout field has field number 0");
      }
      entries.push(tagHigh, tagLow, kind);
    }
    const tags = [];
    const slots = [];
    for (let i = 0; i < entries.length; i += 3) {
      const slot = this.#shared.slot(type, entries[i], entries[i + 1], entries[i + 2]);
      if (slot < 0) {
        throw new FieldError("layout introduces too many slots or types");
      }
      tags.push(tagBytes(entries[i], entries[i + 1]));
      slots.push(slot);
    }
    const layout = new Layout(type, tags, slots);
    this.#shared.pushLayout(layout);
    return layout;
  }

  #announcements() {
    this.#uvarint();
    const count = readHigh * TwoPow32 + readLow;
    for (let i = 0; i < count; i += 1) {
      this.#uvarint();
      const slot = readHigh === 0 ? readLow : -1;
      const mode = this.#input[this.#take(1)];
      if (!this.#shared.announce(slot, mode)) {
        throw new FieldError("announcement names no slot, or an encoding it lacks");
      }
    }
  }

  #message(type, depth) {
    if (depth > MaxDepth) {
      throw new FieldError("messages nest too deeply");
    }
    this.#uvarint();
    let reference;
    let announced = false;
    if (depth === 0) {
      announced = (readLow & 1) === 1;
      reference = readHigh * 2147483648 + (readLow >>> 1);
    } else {
      reference = readHigh * TwoPow32 + readLow;
    }
    let layout;
    if (reference === 0) {
      layout = this.#readLayout(type);
    } else {
      layout = this.#shared.layouts[reference - 1];
      if (layout === undefined) {
        throw new FieldError("reference to a layout that does not exist");
      }
      if (layout.type !== type) {
        throw new FieldError("reference to a layout of another type");
      }
    }
    if (announced) {
      this.#announcements();
    }
    const out = this.#out;
    const { tags, slots } = layout;
    for (let i = 0; i < slots.length; i += 1) {
      out.copy(tags[i], 0, tags[i].length);
      this.#field(this.#shared.slots[slots[i]], depth);
      if (out.length > this.#max) {
        throw new FieldTooLargeError();
      }
    }
  }

  /** Decodes the value of the slot's field and appends it as protobuf writes it. */
  #field(slot, depth) {
    const out = this.#out;
    switch (slot.kind) {
      case Varint: {
        this.#uvarint();
        const lo = decodeInt(slot.mode, readHigh, readLow, slot);
        const hi = high;
        advanceInt(slot, hi, lo);
        out.varint(hi, lo);
        return;
      }
      case Fixed64:
      case Fixed32: {
        const width = slot.kind === Fixed64 ? 8 : 4;
        const lo = this.#fixed(slot, width);
        const hi = high;
        slot.prevHigh = hi;
        slot.prevLow = lo;
        out.fixed(hi, lo, width);
        return;
      }
      case Bytes:
        this.#bytes(slot);
        return;
      default:
        break;
    }
    let code = 0;
    if (slot.mode === Stored) {
      this.#uvarint();
      code = readHigh * TwoPow32 + readLow;
    }
    if (code === 0) {
      this.#nested(slot, depth);
      return;
    }
    const value = slot.table.get(code - 1);
    if (value === undefined) {
      throw new FieldError("reference to a value that does not exist");
    }
    out.number(value.length);
    out.copy(value, 0, value.length);
  }

  /**
   * Decodes a nested message in place behind a one-byte length, which is widened in the rare case
   * the message is 128 bytes or more, and stores it in a storing slot.
   */
  #nested(slot, depth) {
    const out = this.#out;
    const start = out.length;
    out.byte(0);
    this.#message(slot.child, depth + 1);
    const body = start + 1;
    const size = out.length - body;
    if (slot.mode === Stored && size <= MaxStoredMessage) {
      slot.table.push(out.bytes, body, out.length);
    }
    if (size < 0x80) {
      out.bytes[start] = size;
      return;
    }
    const extra = varintSize(0, size) - 1;
    out.reserve(extra);
    out.bytes.copyWithin(body + extra, body, body + size);
    out.length += extra;
    const length = new Sink();
    length.varint(0, size);
    out.bytes.set(length.bytes.subarray(0, extra + 1), start);
  }

  /** Reads a double's or float's bits in the slot's encoding; returns the low word. */
  #fixed(slot, width) {
    const input = this.#input;
    switch (slot.mode) {
      case FixedRaw: {
        readFixed(input, this.#take(width), width);
        high = readHigh;
        return readLow;
      }
      case FixedXor: {
        const control = input[this.#take(1)];
        const lead = control >> 4;
        const trail = control & 15;
        if (lead === width && trail === 0) {
          high = slot.prevHigh;
          return slot.prevLow;
        }
        const mid = width - (lead + trail);
        if (mid <= 0) {
          throw new FieldError("XOR control byte out of range");
        }
        const at = this.#take(mid);
        let xorLow = 0;
        let xorHigh = 0;
        // The bytes are big-endian, and the value's trailing zero bytes are not sent.
        for (let i = 0; i < mid; i += 1) {
          const place = trail + mid - 1 - i;
          if (place < 4) {
            xorLow |= input[at + i] << (place * 8);
          } else {
            xorHigh |= input[at + i] << ((place - 4) * 8);
          }
        }
        high = (slot.prevHigh ^ xorHigh) >>> 0;
        return (slot.prevLow ^ xorLow) >>> 0;
      }
      default:
        break;
    }
    this.#uvarint();
    if (readHigh === 0 && readLow === 1) {
      readFixed(input, this.#take(width), width);
      high = readHigh;
      return readLow;
    }
    if ((readLow & 1) !== 0) {
      throw new FieldError("decimal code is odd");
    }
    const code = shiftRight1(readHigh, readLow);
    const delta = unzigzag64(high, code);
    slot.nLow = add64(slot.nHigh, slot.nLow, high, delta);
    slot.nHigh = high;
    return unscale(width, slot.nHigh, slot.nLow, slot.mode - FixedDecimal);
  }

  /** Reads a string or bytes value in the slot's encoding and appends it length-prefixed. */
  #bytes(slot) {
    this.#uvarint();
    if (slot.mode !== Stored) {
      this.#literal(readHigh === 0 ? readLow : Infinity);
      return;
    }
    if ((readLow & 1) === 1) {
      const size = readHigh * 2147483648 + (readLow >>> 1);
      this.#literal(size);
      if (size <= MaxStoredBytes) {
        // The value is the size bytes just appended.
        slot.table.push(this.#out.bytes, this.#out.length - size, this.#out.length);
      }
      return;
    }
    const value = slot.table.get(readHigh * 2147483648 + (readLow >>> 1));
    if (value === undefined) {
      throw new FieldError("reference to a value that does not exist");
    }
    this.#out.number(value.length);
    this.#out.copy(value, 0, value.length);
  }

  /** Copies `size` bytes of the payload to the message, length-prefixed. */
  #literal(size) {
    const at = this.#take(size);
    this.#out.number(size);
    this.#out.copy(this.#input, at, at + size);
  }
}

// ---------------------------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------------------------

/**
 * How much cheaper, in the units of the costs, a candidate must have been than a slot's encoding
 * before the sender switches to it: about half a byte per value.
 */
const SwitchMargin = 32;
/**
 * A string, bytes or message slot starts storing again once this many of a window of its values
 * would have been found in its table.
 */
const StoreWindow = 8;
const StoreHits = 2;
/**
 * How many values in a row a storing slot whose table is full may miss it before it stops. While
 * the table has room, misses only fill it.
 */
const StopAfter = 32;
/** How many values a fixed-width slot skips looking for a decimal exponent after a search failed. */
const ExpBackoff = 16;
/** The longest length a cost counts; longer ones count as this. */
const MaxCostLength = 0xffffffff >>> 8;

/**
 * What the sender alone tracks about a slot, to choose its encoding: the decaying costs of up to
 * five candidate encodings, in eighths of a byte, decaying by an eighth per value.
 */
class Stats {
  costs = new Uint32Array(5);
  /** A fixed-width slot's decimal exponent, its previous value's decimal integer at it, and how long to skip searching for one. */
  exp = 0;
  expPrevious = 0;
  expPreviousExact = false;
  backoff = 0;
  /**
   * Maps the hash of a value of the active table to its number: the slot's own table while
   * storing, and a shadow table while literal, where would-be hits decide when storing pays.
   */
  index;
  shadow;
  /** Whether the slot keeps a shadow table at all; see MaxShadowed. */
  shadowed;
  seen = 0;
  hits = 0;
  misses = 0;

  constructor(kind, shadowed) {
    this.shadowed = shadowed;
    if (stores(kind)) {
      this.index = new Map();
      this.shadow = new Table();
    }
  }

  /** Counts the length of candidate `i`'s encoding of a value. */
  cost(i, length) {
    const value = length >= 0 && length < MaxCostLength ? length : MaxCostLength;
    const costs = this.costs;
    const decayed = costs[i] - (costs[i] >>> 3);
    costs[i] = Math.min(decayed + value * 8, 0xffffffff);
  }

  /** The candidate among the first `count` to switch to from `current`, if one has been clearly cheaper; else -1. */
  switchTo(count, current) {
    const costs = this.costs;
    let best = 0;
    for (let i = 1; i < count; i += 1) {
      if (costs[i] < costs[best]) {
        best = i;
      }
    }
    return best !== current && costs[best] + SwitchMargin < costs[current] ? best : -1;
  }

  /** Counts a value of a string, bytes or message slot and whether its table had it. */
  observe(mode, hit) {
    if (mode === Stored) {
      this.misses = hit ? 0 : this.misses + 1;
      return;
    }
    this.seen += 1;
    if (hit) {
      this.hits += 1;
    }
  }
}

/** A field of the message being encoded. */
class Node {
  /** The type of the message the field is in, or -1 for one not introduced yet. */
  type = 0;
  kind = Varint;
  tag = 0;
  /** A varint or fixed value. */
  valueHigh = 0;
  valueLow = 0;
  /** A length-delimited field's value in the message. */
  start = 0;
  end = 0;
  /** For a nested message, the range of its own fields. */
  first = 0;
  last = 0;
}

/** Whether `value[start, end)` reads as text: valid UTF-8 without control characters. */
function looksLikeText(value, start, end) {
  if (end === start) {
    return false;
  }
  let i = start;
  while (i < end) {
    const byte = value[i];
    if (byte < 0x80) {
      if (byte < 0x20 || byte === 0x7f) {
        return false;
      }
      i += 1;
      continue;
    }
    // Sequences of two to four bytes, without overlong forms, surrogates or values past U+10FFFF.
    if (byte < 0xc2 || byte > 0xf4) {
      return false;
    }
    const length = byte < 0xe0 ? 2 : byte < 0xf0 ? 3 : 4;
    if (i + length > end) {
      return false;
    }
    const second = value[i + 1];
    if ((second & 0xc0) !== 0x80) {
      return false;
    }
    if (
      (byte === 0xe0 && second < 0xa0) ||
      (byte === 0xed && second >= 0xa0) ||
      (byte === 0xf0 && second < 0x90) ||
      (byte === 0xf4 && second >= 0x90)
    ) {
      return false;
    }
    for (let j = 2; j < length; j += 1) {
      if ((value[i + j] & 0xc0) !== 0x80) {
        return false;
      }
    }
    i += length;
  }
  return true;
}

/** Whether `value[start, end)` parses as a canonical protobuf message, its own fields only. */
function parsesAsMessage(value, start, end) {
  let position = start;
  while (position < end) {
    position = readCanonicalUvarint(value, position, end);
    if (position < 0 || (readHigh === 0 && readLow >>> 3 === 0)) {
      return false;
    }
    switch (readLow & 7) {
      case 0:
        position = readCanonicalUvarint(value, position, end);
        break;
      case 1:
        position = end - position >= 8 ? position + 8 : -1;
        break;
      case 5:
        position = end - position >= 4 ? position + 4 : -1;
        break;
      case 2:
        position = readCanonicalUvarint(value, position, end);
        if (position >= 0) {
          position = readHigh === 0 && readLow <= end - position ? position + readLow : -1;
        }
        break;
      default:
        position = -1;
    }
    if (position < 0) {
      return false;
    }
  }
  return true;
}

/** Hashes a layout's tags and kinds. */
function hashEntries(tags, kinds) {
  let hash = 0;
  for (let i = 0; i < tags.length; i += 1) {
    hash = Math.imul(((hash << 5) | (hash >>> 27)) ^ tags[i], 0x85ebca6b);
    hash = Math.imul(((hash << 5) | (hash >>> 27)) ^ kinds[i], 0x85ebca6b);
  }
  return hash >>> 0;
}

/** The key of a layout in the layout index: its type and the hash of its tags and kinds. */
function layoutKey(type, hash) {
  return type * TwoPow32 + hash;
}

/**
 * One direction's field-compression state, from its sender's side. It is not safe for concurrent
 * use.
 */
export class FieldEncoder {
  #shared = new Shared();
  #stats = [];
  /**
   * Finds a layout the encoder sent, by type and the hash of its tags and kinds; `#layoutKeys`
   * holds each layout's tags and kinds, to confirm a hash match.
   */
  #layoutIndex = new Map();
  #layoutKeys = [];
  #nodes = [];
  #nodeCount = 0;
  /** The range of the fields the latest #parse parsed. */
  #first = 0;
  #last = 0;
  /** The slots that keep a shadow table. */
  #shadowed = 0;
  /** Set when encoding failed partway, after which the state no longer matches the receiver's. */
  #broken = false;

  /**
   * About how much memory the state holds, in bytes: its slots, layouts and stored values, counted
   * as they come and go, so a sender can reserve what it holds as it grows instead of the most it
   * could ever hold.
   */
  held = 0;

  // Scratch space.
  #newKeys = new Set();
  #changeSlots = [];
  #changeModes = [];
  #updates = new Sink();
  #layout = new Sink();
  #out = new Sink();

  /** Whether the state no longer matches the receiver's: the direction sends no more. */
  get broken() {
    return this.#broken;
  }

  /**
   * Encodes `message` as a FIELD_MESSAGE payload and returns it, or returns undefined when it
   * cannot: the message is not canonical protobuf, has too many fields at its top level, or would
   * introduce more slots or types than are left. The caller then sends it in another frame.
   */
  encode(message) {
    if (this.#broken) {
      return undefined;
    }
    this.#nodeCount = 0;
    if (!this.#parse(0, message, 0, message.byteLength, 0) || !this.#fits()) {
      return undefined;
    }
    this.#out.length = 0;
    if (!this.#encodeTop(message, this.#first, this.#last)) {
      // Not reached: #fits checked every limit. The state may have changed without the receiver
      // seeing it, so the direction sends no more field-compressed messages.
      this.#broken = true;
      return undefined;
    }
    const payload = this.#out.bytes.slice(0, this.#out.length);
    if (this.#out.bytes.length > 4 * MaxScratch) {
      this.#out = new Sink();
    }
    return payload;
  }

  #newNode() {
    if (this.#nodeCount === this.#nodes.length) {
      this.#nodes.push(new Node());
    }
    const node = this.#nodes[this.#nodeCount];
    this.#nodeCount += 1;
    return node;
  }

  /**
   * Whether encoding the parsed message stays within the limits on slots and types. A field of a
   * type not introduced yet counts as a new slot every time, so the count may be high, never low.
   */
  #fits() {
    const known = this.#shared.keys;
    const fresh = this.#newKeys;
    fresh.clear();
    let slots = 0;
    let types = 0;
    for (let i = 0; i < this.#nodeCount; i += 1) {
      const node = this.#nodes[i];
      let missing = node.type < 0;
      if (!missing) {
        const key = slotKey(node.type, node.kind, 0, node.tag);
        if (!known.has(key) && !fresh.has(key)) {
          fresh.add(key);
          missing = true;
        }
      }
      if (missing) {
        slots += 1;
        if (node.kind === Message) {
          types += 1;
        }
      }
    }
    return this.#shared.slots.length + slots <= MaxSlots && this.#shared.types + types <= MaxTypes;
  }

  /**
   * The kind of a length-delimited field with tag `tag` of type `type` (-1 if not introduced yet)
   * and the value `buffer[start, end)`. A field the type has only as a string or bytes stays one;
   * otherwise text is a string, a value that parses is a message, and anything else is bytes.
   */
  #classify(type, tag, buffer, start, end) {
    let message = false;
    let bytes = false;
    if (type >= 0) {
      message = this.#shared.keys.has(slotKey(type, Message, 0, tag));
      bytes = this.#shared.keys.has(slotKey(type, Bytes, 0, tag));
    }
    if (bytes && !message) {
      return Bytes;
    }
    if (looksLikeText(buffer, start, end)) {
      return Bytes;
    }
    if (message && parsesAsMessage(buffer, start, end)) {
      return Message;
    }
    if (!bytes && end > start && parsesAsMessage(buffer, start, end)) {
      return Message;
    }
    return Bytes;
  }

  /**
   * Parses the fields of a message of type `type` (-1 for a type not introduced yet) in
   * `buffer[start, end)` into the arena, and then its nested messages, so each message's fields
   * are contiguous; the range of the first is `#first` to `#last`. A value that only looked like a
   * message, or nests too deeply, becomes bytes.
   */
  #parse(type, buffer, start, end, depth) {
    const first = this.#nodeCount;
    let position = start;
    while (position < end) {
      position = this.#parseField(this.#newNode(), type, buffer, position, end);
      if (position < 0) {
        return false;
      }
    }
    const last = this.#nodeCount;
    if (last - first > MaxLayoutFields) {
      return false;
    }
    for (let i = first; i < last; i += 1) {
      const node = this.#nodes[i];
      if (node.kind !== Message) {
        continue;
      }
      let child = -1;
      if (node.type >= 0) {
        const slot = this.#shared.keys.get(slotKey(node.type, Message, 0, node.tag));
        if (slot !== undefined) {
          child = this.#shared.slots[slot].child;
        }
      }
      const mark = this.#nodeCount;
      if (depth < MaxDepth && this.#parse(child, buffer, node.start, node.end, depth + 1)) {
        node.first = this.#first;
        node.last = this.#last;
      } else {
        this.#nodeCount = mark;
        node.kind = Bytes;
      }
    }
    this.#first = first;
    this.#last = last;
    return true;
  }

  /** Parses the field at `position` into `node`, and returns the position after it, or -1. */
  #parseField(node, type, buffer, position, end) {
    position = readCanonicalUvarint(buffer, position, end);
    // A tag of 2^32 or more is a field number protobuf cannot have.
    if (position < 0 || readHigh !== 0 || readLow >>> 3 === 0) {
      return -1;
    }
    const tag = readLow;
    node.type = type;
    node.tag = tag;
    node.kind = Varint;
    node.valueHigh = 0;
    node.valueLow = 0;
    node.first = 0;
    node.last = 0;
    switch (tag & 7) {
      case 0:
        position = readCanonicalUvarint(buffer, position, end);
        if (position < 0) {
          return -1;
        }
        node.valueHigh = readHigh;
        node.valueLow = readLow;
        return position;
      case 1:
      case 5: {
        const width = (tag & 7) === 1 ? 8 : 4;
        if (end - position < width) {
          return -1;
        }
        node.kind = width === 8 ? Fixed64 : Fixed32;
        readFixed(buffer, position, width);
        node.valueHigh = readHigh;
        node.valueLow = readLow;
        return position + width;
      }
      case 2: {
        position = readCanonicalUvarint(buffer, position, end);
        if (position < 0 || readHigh !== 0 || readLow > end - position) {
          return -1;
        }
        node.start = position;
        node.end = position + readLow;
        node.kind = this.#classify(type, tag, buffer, node.start, node.end);
        return node.end;
      }
      default:
        return -1;
    }
  }

  /** The encoding a slot should switch to before the next message, or -1 for none. */
  #propose(slot, stats) {
    switch (slot.kind) {
      case Varint:
        return stats.switchTo(5, slot.mode);
      case Fixed64:
      case Fixed32: {
        const current = Math.min(slot.mode, FixedDecimal);
        let best = stats.switchTo(3, current);
        if (best < 0) {
          best = current;
        }
        const mode = best === FixedDecimal ? FixedDecimal + stats.exp : best;
        return mode === slot.mode ? -1 : mode;
      }
      default:
        if (slot.mode === Literal && stats.seen >= StoreWindow) {
          const store = stats.hits >= StoreHits;
          stats.seen = 0;
          stats.hits = 0;
          return store ? Stored : -1;
        }
        if (slot.mode === Stored && stats.misses >= StopAfter && slot.tableFull()) {
          return Literal;
        }
        return -1;
    }
  }

  /**
   * Decides each slot's encoding for the next message, switches the slots that change, and writes
   * their announcements into `#updates`: their count, then each slot's number and new encoding.
   */
  #announce() {
    const updates = this.#updates;
    updates.length = 0;
    const slots = this.#shared.slots;
    const changeSlots = this.#changeSlots;
    const changeModes = this.#changeModes;
    let count = 0;
    for (let i = 0; i < slots.length; i += 1) {
      const mode = this.#propose(slots[i], this.#stats[i]);
      if (mode >= 0) {
        changeSlots[count] = i;
        changeModes[count] = mode;
        count += 1;
      }
    }
    let kept = 0;
    for (let i = 0; i < count; i += 1) {
      const slot = changeSlots[i];
      // A slot that switches empties its table.
      const table = slots[slot].table?.cost() ?? 0;
      if (this.#shared.announce(slot, changeModes[i])) {
        this.held -= table;
        changeSlots[kept] = slot;
        changeModes[kept] = changeModes[i];
        kept += 1;
      }
    }
    for (let i = 0; i < kept; i += 1) {
      if (stores(slots[changeSlots[i]].kind)) {
        // Both sides start a storing slot from an empty table.
        const stats = this.#stats[changeSlots[i]];
        this.held -= stats.shadow.cost();
        stats.index.clear();
        stats.shadow.clear();
        stats.seen = 0;
        stats.hits = 0;
        stats.misses = 0;
      }
    }
    if (kept === 0) {
      return;
    }
    updates.number(kept);
    for (let i = 0; i < kept; i += 1) {
      updates.number(changeSlots[i]);
      updates.byte(changeModes[i]);
    }
  }

  /** The slot of the tag with `kind` in type `type`, introduced if new, with its sender statistics. */
  #slot(type, tag, kind) {
    const slot = this.#shared.slot(type, 0, tag, kind);
    if (slot < 0) {
      return -1;
    }
    while (this.#stats.length < this.#shared.slots.length) {
      const shadowed = stores(kind) && this.#shadowed < MaxShadowed;
      if (shadowed) {
        this.#shadowed += 1;
      }
      this.#stats.push(new Stats(kind, shadowed));
      this.held += SlotCost;
    }
    return slot;
  }

  /** The position of the layout the encoder sent for the fields `nodes[first, last)` of type `type`, if it still holds it; else -1. */
  #lookupLayout(type, first, last) {
    let hash = 0;
    for (let i = first; i < last; i += 1) {
      const node = this.#nodes[i];
      hash = Math.imul(((hash << 5) | (hash >>> 27)) ^ node.tag, 0x85ebca6b);
      hash = Math.imul(((hash << 5) | (hash >>> 27)) ^ node.kind, 0x85ebca6b);
    }
    const position = this.#layoutIndex.get(layoutKey(type, hash >>> 0));
    if (position === undefined || position >= this.#layoutKeys.length) {
      return -1;
    }
    const { tags, kinds } = this.#layoutKeys[position];
    if (tags.length !== last - first) {
      return -1;
    }
    for (let i = 0; i < tags.length; i += 1) {
      const node = this.#nodes[first + i];
      if (tags[i] !== node.tag || kinds[i] !== node.kind) {
        return -1;
      }
    }
    return position;
  }

  /** Appends the body of a new layout of the fields `nodes[first, last)`: a count, then each field's tag and, for length-delimited fields, kind. */
  #appendLayout(sink, first, last) {
    sink.number(last - first);
    for (let i = first; i < last; i += 1) {
      const node = this.#nodes[i];
      sink.number(node.tag);
      if (node.kind === Bytes) {
        sink.byte(0);
      } else if (node.kind === Message) {
        sink.byte(1);
      }
    }
  }

  /**
   * Makes the new layout of the fields `nodes[first, last)` of type `type` the encoder's own: its
   * slots are introduced and it takes the next position of the layout table, like the receiver
   * does when it reads the layout. Returns undefined when there is no room for its slots.
   */
  #introduce(type, first, last) {
    const tags = [];
    const kinds = [];
    const tagBytesList = [];
    const slots = [];
    for (let i = first; i < last; i += 1) {
      const node = this.#nodes[i];
      tags.push(node.tag);
      kinds.push(node.kind);
      const slot = this.#slot(type, node.tag, node.kind);
      if (slot < 0) {
        return undefined;
      }
      tagBytesList.push(tagBytes(0, node.tag));
      slots.push(slot);
    }
    const position = this.#shared.nextLayout;
    if (position < this.#layoutKeys.length && position < this.#shared.layouts.length) {
      const old = this.#layoutKeys[position];
      this.held -= LayoutCost + old.tags.length * LayoutFieldCost;
      const oldKey = layoutKey(
        this.#shared.layouts[position].type,
        hashEntries(old.tags, old.kinds),
      );
      if (this.#layoutIndex.get(oldKey) === position) {
        this.#layoutIndex.delete(oldKey);
      }
    }
    this.held += LayoutCost + tags.length * LayoutFieldCost;
    const layout = new Layout(type, tagBytesList, slots);
    this.#shared.pushLayout(layout);
    this.#layoutKeys[position] = { tags, kinds };
    this.#layoutIndex.set(layoutKey(type, hashEntries(tags, kinds)), position);
    return layout;
  }

  /**
   * Encodes the direction's message, `nodes[first, last)`. The receiver reads the layout, which
   * may introduce slots, before the announcements, so the encoder introduces them in that order
   * too: an announcement that changes how many slots store would otherwise change the encoding a
   * new slot starts with on one side only.
   */
  #encodeTop(buffer, first, last) {
    let reference = 0;
    let layout;
    const layoutBody = this.#layout;
    layoutBody.length = 0;
    const position = this.#lookupLayout(0, first, last);
    if (position >= 0) {
      reference = position + 1;
      layout = this.#shared.layouts[position];
    } else {
      this.#appendLayout(layoutBody, first, last);
      layout = this.#introduce(0, first, last);
      if (layout === undefined) {
        return false;
      }
    }
    this.#announce();
    this.#out.number(reference * 2 + (this.#updates.length > 0 ? 1 : 0));
    this.#out.append(layoutBody);
    this.#out.append(this.#updates);
    return this.#encodeFields(layout, buffer, first, last);
  }

  /** Encodes a nested message of type `type`, `nodes[first, last)`. */
  #encodeNested(type, buffer, first, last) {
    let layout;
    const position = this.#lookupLayout(type, first, last);
    if (position >= 0) {
      this.#out.number(position + 1);
      layout = this.#shared.layouts[position];
    } else {
      this.#out.byte(0);
      this.#appendLayout(this.#out, first, last);
      layout = this.#introduce(type, first, last);
      if (layout === undefined) {
        return false;
      }
    }
    return this.#encodeFields(layout, buffer, first, last);
  }

  #encodeFields(layout, buffer, first, last) {
    if (layout.slots.length !== last - first) {
      return false;
    }
    for (let i = 0; i < layout.slots.length; i += 1) {
      if (!this.#encodeField(layout.slots[i], this.#nodes[first + i], buffer)) {
        return false;
      }
    }
    return true;
  }

  #encodeField(slotIndex, node, buffer) {
    const slot = this.#shared.slots[slotIndex];
    const stats = this.#stats[slotIndex];
    switch (slot.kind) {
      case Varint:
        this.#encodeInt(slot, stats, node.valueHigh, node.valueLow);
        return true;
      case Fixed64:
        this.#encodeFixed(slot, stats, 8, node.valueHigh, node.valueLow);
        return true;
      case Fixed32:
        this.#encodeFixed(slot, stats, 4, 0, node.valueLow);
        return true;
      default:
        break;
    }
    const out = this.#out;
    const { start, end } = node;
    const size = end - start;
    const limit = slot.kind === Message ? MaxStoredMessage : MaxStoredBytes;
    const hashed = size <= limit;
    const hash = hashed ? hashBytes(buffer, start, end) : 0;
    const mode = slot.mode;
    const table = mode === Stored ? slot.table : stats.shadow;
    let age = 0;
    let hit = false;
    if (hashed) {
      const number = stats.index.get(hash);
      if (number !== undefined) {
        const found = table.ageOf(number);
        if (found >= 0 && equalBytes(table.get(found), buffer, start, end)) {
          age = found;
          hit = true;
        }
      }
    }
    stats.observe(mode, hit);
    if (slot.kind === Bytes) {
      if (mode === Stored && hit) {
        out.number(age * 2);
      } else if (mode === Stored) {
        out.number(size * 2 + 1);
        out.copy(buffer, start, end);
      } else {
        out.number(size);
        out.copy(buffer, start, end);
      }
    } else if (mode === Stored && hit) {
      out.number(age + 1);
    } else {
      if (mode === Stored) {
        out.byte(0);
      }
      // The nested layouts may introduce slots, which only ever grow the slot list.
      if (!this.#encodeNested(slot.child, buffer, node.first, node.last)) {
        return false;
      }
    }
    if (hashed && !hit) {
      this.#remember(slotIndex, mode === Stored, buffer, start, end, hash);
    }
    return true;
  }

  /**
   * Stores a value, which hashes to `hash`, in the slot's table while it stores, or in its shadow
   * table while it is literal, and indexes it.
   */
  #remember(slotIndex, stored, buffer, start, end, hash) {
    const stats = this.#stats[slotIndex];
    if (!stored && !stats.shadowed) {
      return;
    }
    const table = stored ? this.#shared.slots[slotIndex].table : stats.shadow;
    const number = table.inserted;
    table.resetDropped();
    if (stored) {
      table.push(buffer, start, end, stats.index);
    } else {
      table.push(buffer, start, end, stats.index, ShadowEntries, ShadowBytes);
    }
    this.held += end - start + EntryCost - table.droppedBytes - table.dropped * EntryCost;
    stats.index.set(hash, number);
  }

  /** Writes an integer in the slot's encoding, and updates the sender's view. */
  #encodeInt(slot, stats, hi, lo) {
    const out = this.#out;
    // d = v - p, and zd = unzigzag(v) - unzigzag(p).
    const deltaLow = sub64(hi, lo, slot.prevHigh, slot.prevLow);
    const deltaHigh = high;
    const valueLow = unzigzag64(hi, lo);
    const valueHigh = high;
    const previousLow = unzigzag64(slot.prevHigh, slot.prevLow);
    const previousHigh = high;
    const zigzagDeltaLow = sub64(valueHigh, valueLow, previousHigh, previousLow);
    const zigzagDeltaHigh = high;
    // The five candidate codes.
    let low = sub64(deltaHigh, deltaLow, slot.deltaHigh, slot.deltaLow);
    const c2Low = zigzag64(high, low);
    const c2High = high;
    const c1Low = zigzag64(deltaHigh, deltaLow);
    const c1High = high;
    low = sub64(zigzagDeltaHigh, zigzagDeltaLow, slot.zigzagDeltaHigh, slot.zigzagDeltaLow);
    const c4Low = zigzag64(high, low);
    const c4High = high;
    const c3Low = zigzag64(zigzagDeltaHigh, zigzagDeltaLow);
    const c3High = high;
    switch (slot.mode) {
      case IntRaw:
        out.varint(hi, lo);
        break;
      case IntDelta:
        out.varint(c1High, c1Low);
        break;
      case IntDelta2:
        out.varint(c2High, c2Low);
        break;
      case IntZigzag:
        out.varint(c3High, c3Low);
        break;
      default:
        out.varint(c4High, c4Low);
    }
    stats.cost(0, varintSize(hi, lo));
    stats.cost(1, varintSize(c1High, c1Low));
    stats.cost(2, varintSize(c2High, c2Low));
    stats.cost(3, varintSize(c3High, c3Low));
    stats.cost(4, varintSize(c4High, c4Low));
    slot.prevHigh = hi;
    slot.prevLow = lo;
    slot.deltaHigh = deltaHigh;
    slot.deltaLow = deltaLow;
    slot.zigzagDeltaHigh = zigzagDeltaHigh;
    slot.zigzagDeltaLow = zigzagDeltaLow;
  }

  /**
   * Writes a double's or float's bits (`hi`, `lo`) in the slot's encoding, and updates the
   * sender's view.
   */
  #encodeFixed(slot, stats, width, hi, lo) {
    const out = this.#out;
    const xorHigh = (hi ^ slot.prevHigh) >>> 0;
    const xorLow = (lo ^ slot.prevLow) >>> 0;
    // The XOR encoding: the control byte, with leading zero bytes in the high nibble and trailing
    // ones in the low, then the bytes between them, big-endian.
    let control;
    let mid;
    if (xorHigh === 0 && xorLow === 0) {
      control = width === 8 ? 0x80 : 0x40;
      mid = 0;
    } else {
      const leadingBits = xorHigh !== 0 ? Math.clz32(xorHigh) : 32 + Math.clz32(xorLow);
      const trailingBits =
        xorLow !== 0 ? 31 - Math.clz32(xorLow & -xorLow) : 63 - Math.clz32(xorHigh & -xorHigh);
      const lead = Math.max((leadingBits >> 3) - (8 - width), 0);
      const trail = trailingBits >> 3;
      control = (lead << 4) | trail;
      mid = Math.max(width - lead - trail, 0);
    }
    switch (slot.mode) {
      case FixedRaw:
        out.fixed(hi, lo, width);
        break;
      case FixedXor: {
        out.byte(control);
        const trail = control & 15;
        for (let k = mid - 1; k >= 0; k -= 1) {
          const place = trail + k;
          out.byte(((place < 4 ? xorLow : xorHigh) >>> ((place & 3) * 8)) & 0xff);
        }
        break;
      }
      default:
        if (exactDecimal(width, hi, lo, slot.mode - FixedDecimal)) {
          const nLow = fromNumber(decimal);
          const nHigh = high;
          const deltaLow = sub64(nHigh, nLow, slot.nHigh, slot.nLow);
          const code = zigzag64(high, deltaLow);
          // The code is shifted left, so its lowest bit says it is a decimal and not a raw value.
          out.varint(((high << 1) | (code >>> 31)) >>> 0, (code << 1) >>> 0);
          slot.nHigh = nHigh;
          slot.nLow = nLow;
        } else {
          out.byte(1);
          out.fixed(hi, lo, width);
        }
    }
    // The sender's view: the decimal candidate at its own exponent.
    const exact = exactDecimal(width, hi, lo, stats.exp);
    const n = exact ? decimal : 0;
    let decimalLength = width + 1;
    if (exact) {
      const nLow = fromNumber(n);
      const nHigh = high;
      const previousLow = fromNumber(stats.expPreviousExact ? stats.expPrevious : 0);
      const deltaLow = sub64(nHigh, nLow, high, previousLow);
      const code = zigzag64(high, deltaLow);
      decimalLength = varintSize(((high << 1) | (code >>> 31)) >>> 0, (code << 1) >>> 0);
    }
    stats.cost(0, width);
    stats.cost(1, mid + 1);
    stats.cost(2, decimalLength);
    stats.expPrevious = n;
    stats.expPreviousExact = exact;
    if (!exact) {
      if (stats.backoff > 0) {
        stats.backoff -= 1;
      } else {
        let found = false;
        for (let exp = 0; exp <= MaxExp; exp += 1) {
          if (exactDecimal(width, hi, lo, exp)) {
            stats.exp = exp;
            stats.expPrevious = decimal;
            stats.expPreviousExact = true;
            found = true;
            break;
          }
        }
        if (!found) {
          stats.backoff = ExpBackoff;
        }
      }
    }
    slot.prevHigh = hi;
    slot.prevLow = lo;
  }
}
