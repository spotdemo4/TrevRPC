"""The codec of field compression: FIELD_MESSAGE payloads, which encode a serialized protobuf
message field by field against the earlier messages of its direction of a call. The format is the
wire spec's ("Field Compression" in Protocol and Wire Format); `FieldDecoder` is its reference here,
as in the other runtimes, and testdata/fields-golden-vectors.txt locks it.

A payload is the message's layout (its tags and their kinds, or a reference to a layout sent before)
and then each field's value, encoded by the field's slot: integers raw or as deltas, doubles and
floats raw, combined by XOR with the previous value or as decimal deltas, strings, bytes and nested
messages literally or as references to the slot's stored values.

The receiver needs no schema: layouts say what kind each field is, and slots and nested types are
numbered in the order layouts introduce them. It keeps no statistics either: the sender decides each
slot's encoding and announces changes at the start of a message. How it decides is its own business,
so the heuristics of `FieldEncoder` are not part of the format.

Errors are `CompressionError`s: a payload that is invalid, or a message that decodes to more than
the limit. A decoder cannot continue after either.
"""

from __future__ import annotations

import math
import re
import struct
from collections import deque
from collections.abc import Callable

from ._varint import encode_uvarint, read_uvarint
from ._zstd import CompressionError

# Limits, fixed by the format.

MAX_TYPES = 64
"""The nested message types a direction may introduce, the direction's message type included."""
MAX_SLOTS = 256
"""The slots a direction may introduce."""
LAYOUTS = 32
"""The layouts a direction keeps; a new one replaces the oldest."""
MAX_LAYOUT_FIELDS = 128
"""The fields one layout may have."""
MAX_DEPTH = 32
"""How deeply messages may nest, the direction's message being depth 0."""
MAX_TABLE_ENTRIES = 128
"""The values a storing slot keeps; a new value replaces the oldest ones it needs room for."""
MAX_TABLE_BYTES = 4096
"""The total size of the values a storing slot keeps."""
MAX_STORED_BYTES = 64
"""The longest string or bytes value a slot stores."""
MAX_STORED_MESSAGE = 128
"""The longest nested message a slot stores."""
MAX_STORING = 16
"""The slots that may store values at the same time."""
MAX_EXP = 9
"""The largest decimal exponent of a double or float slot."""

# Sender limits, not part of the format.

MAX_SHADOWED = 32
"""The string, bytes and message slots whose would-be hits the sender tracks while they are
literal, in shadow tables of its own; slots beyond them only store while they start out storing."""
SHADOW_ENTRIES = 32
SHADOW_BYTES = 1024
"""Bounds of a shadow table: enough to see whether a slot's values repeat, which is all a shadow
table is for."""
STEP_SIZE = 16
"""The size of a layout step in the other runtimes, for the memory estimates."""

# What the sender counts toward what its state holds (`FieldEncoder.held`) for each slot, each
# layout and each layout field, and for each stored value beyond its bytes: the table's entry and
# the index's. The numbers are the other runtimes', so that every client holds the same.

SLOT_COST = 192
LAYOUT_COST = 96
LAYOUT_FIELD_COST = STEP_SIZE + 24
ENTRY_COST = 64

DECODER_MEMORY = (
    MAX_STORING * (MAX_TABLE_BYTES + MAX_TABLE_ENTRIES * 40)
    + LAYOUTS * (MAX_LAYOUT_FIELDS * STEP_SIZE + 64)
    + MAX_SLOTS * 128
    + 4096
)
"""The most memory a direction's decoder can hold, in bytes, as the runtimes estimate it: its stored
values, layouts and slots at their limits. The stream compression budget reserves it."""

SWITCH_MARGIN = 32
"""How much cheaper, in eighths of a byte of a decaying cost, a candidate encoding must have been
than a slot's before the sender switches to it: about half a byte per value."""
STORE_WINDOW = 8
STORE_HITS = 2
"""A string, bytes or message slot starts storing again once this many of a window of its values
would have been found in its table."""
STOP_AFTER = 32
"""How many values in a row a storing slot whose table is full may miss it before it stops. While
the table has room, misses only fill it."""
EXP_BACKOFF = 16
"""How many values a fixed-width slot skips looking for a decimal exponent after a search failed."""

_MASK = 0xFFFF_FFFF_FFFF_FFFF
_MAX_EXACT = 9_007_199_254_740_992.0
"""2^53: a decimal integer must be below it in magnitude to be exact in a double."""

# Kinds: what a field is, which its tag's wire type and, for wire type 2, its layout entry say.

VARINT = 0
I64 = 1
"""Wire type 1: a double, fixed64 or sfixed64."""
I32 = 2
"""Wire type 5: a float, fixed32 or sfixed32."""
BYTES = 3
"""Wire type 2, kind 0: a string, bytes, or a packed repeated field."""
MESSAGE = 4
"""Wire type 2, kind 1: a nested message, map entries included."""

# Integer encodings.
INT_RAW = 0
INT_DELTA = 1
INT_DELTA2 = 2
INT_ZIGZAG = 3
INT_ZIGZAG_DELTA = 4

# Fixed-width encodings: raw and XOR; DECIMAL + e is decimal with exponent e.
FIXED_RAW = 0
FIXED_XOR = 1
FIXED_DECIMAL = 2

# String, bytes and nested message encodings.
LITERAL = 0
STORED = 1

_POW10 = tuple(10.0**e for e in range(MAX_EXP + 1))
_Q = struct.Struct("<Q")
_D = struct.Struct("<d")
_I = struct.Struct("<I")
_F = struct.Struct("<f")
_CONTROL = re.compile(rb"[\x00-\x1f\x7f]")


def _invalid(reason: str) -> CompressionError:
    return CompressionError("invalid", reason)


def _too_large(limit: int) -> CompressionError:
    return CompressionError(
        "too_large", f"field-compressed message is larger than the {limit}-byte limit"
    )


def zigzag(x: int) -> int:
    """The zigzag encoding of the 64-bit two's complement value `x`."""
    return ((x << 1) ^ -(x >> 63)) & _MASK


def unzigzag(x: int) -> int:
    """The 64-bit two's complement value whose zigzag encoding is `x`."""
    return ((x >> 1) ^ -(x & 1)) & _MASK


def _size(x: int) -> int:
    """The length of the varint of `x`."""
    return (x.bit_length() + 6) // 7 or 1


def _valid_mode(kind: int, mode: int) -> bool:
    if kind == VARINT:
        return mode <= INT_ZIGZAG_DELTA
    if kind <= I32:
        return mode <= FIXED_DECIMAL + MAX_EXP
    return mode <= STORED


def unscale(width: int, n: int, exp: int) -> int:
    """The value n / 10^exp as a double's bits (width 8) or a float's (width 4): `n` converted to
    binary64, divided in binary64 and, for a float, converted to binary32, all rounding to the
    nearest, ties to even. `n` is a 64-bit signed integer."""
    value = float(n) / _POW10[exp]
    if width == 8:
        return _Q.unpack(_D.pack(value))[0]
    return _I.unpack(_F.pack(value))[0]


def _round(x: float) -> int:
    """`x` rounded to an integer, halves away from zero; `x` is finite."""
    magnitude = abs(x)
    whole = math.floor(magnitude)
    if magnitude - whole >= 0.5:
        whole += 1
    return whole if x >= 0 else -whole


def exact_decimal(width: int, raw: int, value: float, exp: int) -> int | None:
    """The decimal integer that `unscale`s exactly to the bits `raw` at `exp`, if there is one.
    `value` is `raw` as a float; it is NaN or infinite when `raw` is."""
    scaled = value * _POW10[exp]
    if not abs(scaled) < _MAX_EXACT:
        return None
    n = _round(scaled)
    if unscale(width, n, exp) != raw:
        return None
    return n


# ---------------------------------------------------------------------------------------------
# State both sides keep
# ---------------------------------------------------------------------------------------------


class _Table:
    """A slot's stored values, oldest first. A reference names a value by its age: 0 is the
    newest."""

    __slots__ = ("entries", "inserted", "size")

    def __init__(self) -> None:
        self.entries: deque[bytes] = deque()
        self.size = 0
        """The total length of the values."""
        self.inserted = 0
        """How many values were ever stored, which numbers them from 0."""

    def clear(self) -> None:
        self.entries.clear()
        self.size = 0
        self.inserted = 0

    def push(
        self,
        value: bytes,
        numbers: dict[bytes, int] | None = None,
        max_entries: int = MAX_TABLE_ENTRIES,
        max_bytes: int = MAX_TABLE_BYTES,
    ) -> tuple[int, int]:
        """Stores `value`, first dropping the oldest values until it has room. The sender, which
        keeps an index of the table by value, passes it to have the dropped values removed from it.
        Returns how many values it dropped and their total size."""
        entries = self.entries
        dropped = 0
        dropped_bytes = 0
        length = len(value)
        while entries and (len(entries) >= max_entries or self.size + length > max_bytes):
            old = entries.popleft()
            self.size -= len(old)
            dropped += 1
            dropped_bytes += len(old)
            if numbers is not None and numbers.get(old) == self.inserted - len(entries) - 1:
                del numbers[old]
        entries.append(value)
        self.size += length
        self.inserted += 1
        return dropped, dropped_bytes

    def cost(self) -> int:
        """What the table counts toward what the sender's state holds."""
        return self.size + len(self.entries) * ENTRY_COST

    def get(self, age: int) -> bytes | None:
        """The value of age `age`, if the table has one."""
        entries = self.entries
        if age >= len(entries):
            return None
        return entries[-1 - age]

    def age(self, number: int) -> int:
        """The age of the value numbered `number`, or -1 if it is not stored."""
        age = self.inserted - number - 1
        return age if 0 <= age < len(self.entries) else -1


class _Slot:
    """A slot's values, as both sides keep them."""

    __slots__ = (
        "child",
        "delta",
        "kind",
        "mode",
        "number",
        "prev",
        "prev_n",
        "table",
        "uprev",
        "zdelta",
    )

    def __init__(self, number: int, kind: int, child: int, mode: int) -> None:
        self.number = number
        self.kind = kind
        self.child = child
        """The nested message type of a message slot."""
        self.mode = mode
        # An integer slot's previous value and its deltas; `uprev` is the previous value
        # unzigzagged, `zdelta` the delta of unzigzagged values.
        self.prev = 0
        self.uprev = 0
        self.delta = 0
        self.zdelta = 0
        self.prev_n = 0
        """A decimal slot's previous decimal integer, signed; `prev` holds the previous bits."""
        self.table: _Table | None = _Table() if kind >= BYTES else None
        """A string, bytes or message slot's stored values."""

    @property
    def storing(self) -> bool:
        return self.kind >= BYTES and self.mode == STORED

    def table_full(self) -> bool:
        """Whether the slot's table has no room for a value of the longest size it stores without
        dropping one."""
        table = self.table
        if table is None:
            return False
        longest = MAX_STORED_MESSAGE if self.kind == MESSAGE else MAX_STORED_BYTES
        return len(table.entries) >= MAX_TABLE_ENTRIES or table.size + longest > MAX_TABLE_BYTES

    def switch_mode(self, mode: int) -> None:
        """Switches to `mode`, as an announcement says, on both sides."""
        if mode == self.mode:
            return
        self.mode = mode
        if self.table is not None:
            self.table.clear()
        elif self.kind <= I32:
            self.prev_n = 0


class _Layout[S: _Slot]:
    """The fields of a message type in one order: for each, the bytes of its tag and its slot."""

    __slots__ = ("steps", "ty")

    def __init__(self, ty: int, steps: list[tuple[bytes, S]]) -> None:
        self.ty = ty
        self.steps = steps


class _Shared[S: _Slot]:
    """The slots and layouts a direction has introduced, which both sides keep alike."""

    __slots__ = ("_new_slot", "keys", "layouts", "next_layout", "slots", "storing", "types")

    def __init__(self, new_slot: Callable[[int, int, int, int], S]) -> None:
        self._new_slot = new_slot
        self.slots: list[S] = []
        self.keys: dict[tuple[int, int, int], S] = {}
        """Finds a layout entry's slot by its message type, tag and kind."""
        self.types = 1
        self.layouts: list[_Layout[S]] = []
        self.next_layout = 0
        self.storing = 0
        """How many slots store."""

    def slot(self, ty: int, tag: int, kind: int) -> S | None:
        """The slot of `tag` in type `ty` with `kind`, introduced if new; `None` when the
        direction has no room for another."""
        key = (ty, tag, kind)
        slot = self.keys.get(key)
        if slot is not None:
            return slot
        if len(self.slots) >= MAX_SLOTS:
            return None
        child = 0
        if kind == MESSAGE:
            if self.types >= MAX_TYPES:
                return None
            self.types += 1
            child = self.types - 1
        # A new string, bytes or message slot stores its values while fewer than MAX_STORING
        # slots do.
        mode = LITERAL
        if kind >= BYTES and self.storing < MAX_STORING:
            mode = STORED
            self.storing += 1
        slot = self._new_slot(len(self.slots), kind, child, mode)
        self.slots.append(slot)
        self.keys[key] = slot
        return slot

    def push_layout(self, layout: _Layout[S]) -> None:
        pos = self.next_layout
        self.next_layout = (pos + 1) % LAYOUTS
        if pos < len(self.layouts):
            self.layouts[pos] = layout
        else:
            self.layouts.append(layout)

    def announce(self, number: int, mode: int) -> bool:
        """Applies an announcement to a slot, keeping count of the slots that store. An invalid
        one, including one that would make too many slots store, changes nothing."""
        if not 0 <= number < len(self.slots):
            return False
        slot = self.slots[number]
        if not _valid_mode(slot.kind, mode):
            return False
        was = slot.storing
        will = slot.kind >= BYTES and mode == STORED
        if will and not was and self.storing >= MAX_STORING:
            return False
        slot.switch_mode(mode)
        if will and not was:
            self.storing += 1
        elif was and not will:
            self.storing -= 1
        return True


# ---------------------------------------------------------------------------------------------
# Decoding
# ---------------------------------------------------------------------------------------------


class FieldDecoder:
    """One direction's field-compression state, from its receiver's side. After an error it is
    unusable: every later payload fails."""

    __slots__ = ("_limit", "_shared", "failed")

    def __init__(self) -> None:
        self._shared = _Shared[_Slot](_Slot)
        self._limit = 0
        self.failed = False

    def decode(self, payload: bytes, max_size: int) -> bytes:
        """Decodes the payload of a FIELD_MESSAGE into its message. A message that would be larger
        than `max_size` is rejected as soon as decoding passes that size."""
        if self.failed:
            raise _invalid("field compression state is unusable after an error")
        self._limit = max_size
        out = bytearray()
        try:
            pos = self._message(payload, 0, out, 0, 0)
            if pos != len(payload):
                raise _invalid("FIELD_MESSAGE payload has bytes after its message")
        except CompressionError:
            self.failed = True
            raise
        except IndexError, ValueError:
            self.failed = True
            raise _invalid("invalid FIELD_MESSAGE payload") from None
        return bytes(out)

    def _read_layout(self, data: bytes, pos: int, ty: int) -> tuple[_Layout[_Slot], int]:
        """Reads a new layout of type `ty`, introducing its slots and nested types."""
        count, pos = read_uvarint(data, pos)
        if count > MAX_LAYOUT_FIELDS:
            raise _invalid("layout has too many fields")
        entries: list[tuple[int, int]] = []
        for _ in range(count):
            tag, pos = read_uvarint(data, pos)
            wire = tag & 7
            if wire == 0:
                kind = VARINT
            elif wire == 1:
                kind = I64
            elif wire == 5:
                kind = I32
            elif wire == 2:
                marker = data[pos]
                pos += 1
                if marker == 0:
                    kind = BYTES
                elif marker == 1:
                    kind = MESSAGE
                else:
                    raise _invalid("layout field has an unknown kind")
            else:
                raise _invalid("layout field has an unsupported wire type")
            if tag >> 3 == 0:
                raise _invalid("layout field has field number 0")
            entries.append((tag, kind))
        shared = self._shared
        steps: list[tuple[bytes, _Slot]] = []
        for tag, kind in entries:
            slot = shared.slot(ty, tag, kind)
            if slot is None:
                raise _invalid("layout introduces too many slots or types")
            steps.append((encode_uvarint(tag), slot))
        layout = _Layout(ty, steps)
        shared.push_layout(layout)
        return layout, pos

    def _announcements(self, data: bytes, pos: int) -> int:
        count, pos = read_uvarint(data, pos)
        announce = self._shared.announce
        for _ in range(count):
            number, pos = read_uvarint(data, pos)
            mode = data[pos]
            pos += 1
            if not announce(number, mode):
                raise _invalid("announcement names no slot, or an encoding it lacks")
        return pos

    def _message(self, data: bytes, pos: int, out: bytearray, ty: int, depth: int) -> int:
        """Decodes a message of type `ty` that starts at `pos` onto `out`; returns where it ends."""
        if depth > MAX_DEPTH:
            raise _invalid("messages nest too deeply")
        reference, pos = read_uvarint(data, pos)
        announced = False
        if depth == 0:
            announced = reference & 1 == 1
            reference >>= 1
        if reference == 0:
            layout, pos = self._read_layout(data, pos, ty)
        else:
            layouts = self._shared.layouts
            if reference > len(layouts):
                raise _invalid("reference to a layout that does not exist")
            layout = layouts[reference - 1]
            if layout.ty != ty:
                raise _invalid("reference to a layout of another type")
        if announced:
            pos = self._announcements(data, pos)
        limit = self._limit
        for tag, slot in layout.steps:
            out += tag
            kind = slot.kind
            if kind == VARINT:
                byte = data[pos]
                if byte < 0x80:
                    code = byte
                    pos += 1
                else:
                    code, pos = read_uvarint(data, pos)
                mode = slot.mode
                prev = slot.prev
                if mode == INT_RAW:
                    value = code
                elif mode == INT_DELTA:
                    value = (prev + unzigzag(code)) & _MASK
                elif mode == INT_DELTA2:
                    value = (prev + slot.delta + unzigzag(code)) & _MASK
                elif mode == INT_ZIGZAG:
                    value = zigzag((slot.uprev + unzigzag(code)) & _MASK)
                else:
                    value = zigzag((slot.uprev + slot.zdelta + unzigzag(code)) & _MASK)
                unzigzagged = unzigzag(value)
                slot.delta = (value - prev) & _MASK
                slot.zdelta = (unzigzagged - slot.uprev) & _MASK
                slot.uprev = unzigzagged
                slot.prev = value
                if value < 0x80:
                    out.append(value)
                else:
                    out += encode_uvarint(value)
            elif kind <= I32:
                pos = self._fixed(slot, data, pos, out, 8 if kind == I64 else 4)
            elif kind == BYTES:
                pos = self._bytes(slot, data, pos, out)
            else:
                pos = self._nested(slot, data, pos, out, depth)
            if len(out) > limit:
                raise _too_large(limit)
        return pos

    def _fixed(self, slot: _Slot, data: bytes, pos: int, out: bytearray, width: int) -> int:
        """Reads a double's or float's bits in the slot's encoding and appends them."""
        mode = slot.mode
        end = pos + width
        if mode == FIXED_RAW:
            if end > len(data):
                raise _invalid("invalid FIELD_MESSAGE payload")
            raw = data[pos:end]
            slot.prev = int.from_bytes(raw, "little")
            out += raw
            return end
        if mode == FIXED_XOR:
            control = data[pos]
            pos += 1
            lead, trail = control >> 4, control & 15
            if lead == width and trail == 0:
                value = slot.prev
            else:
                mid = width - (lead + trail)
                if mid <= 0:
                    raise _invalid("XOR control byte out of range")
                end = pos + mid
                if end > len(data):
                    raise _invalid("invalid FIELD_MESSAGE payload")
                pos = end
                value = slot.prev ^ (int.from_bytes(data[end - mid : end], "big") << (trail * 8))
        else:
            code, pos = read_uvarint(data, pos)
            if code == 1:
                end = pos + width
                if end > len(data):
                    raise _invalid("invalid FIELD_MESSAGE payload")
                value = int.from_bytes(data[pos:end], "little")
                pos = end
            elif code & 1 == 0:
                delta = unzigzag(code >> 1)
                if delta >> 63:
                    delta -= 1 << 64
                # The previous decimal integer is an int64, which wraps.
                n = ((slot.prev_n + delta + (1 << 63)) & _MASK) - (1 << 63)
                slot.prev_n = n
                value = unscale(width, n, mode - FIXED_DECIMAL)
            else:
                raise _invalid("decimal code is odd")
        slot.prev = value
        out += value.to_bytes(width, "little")
        return pos

    def _bytes(self, slot: _Slot, data: bytes, pos: int, out: bytearray) -> int:
        """Reads a string or bytes value in the slot's encoding and appends it length-prefixed."""
        if slot.mode != STORED:
            length, pos = read_uvarint(data, pos)
            end = pos + length
            if end > len(data):
                raise _invalid("invalid FIELD_MESSAGE payload")
            out += encode_uvarint(length)
            out += data[pos:end]
            return end
        table = slot.table
        assert table is not None
        code, pos = read_uvarint(data, pos)
        if code & 1:
            length = code >> 1
            end = pos + length
            if end > len(data):
                raise _invalid("invalid FIELD_MESSAGE payload")
            value = data[pos:end]
            out += encode_uvarint(length)
            out += value
            if length <= MAX_STORED_BYTES:
                table.push(value)
            return end
        value = table.get(code >> 1)
        if value is None:
            raise _invalid("reference to a value that does not exist")
        out += encode_uvarint(len(value))
        out += value
        return pos

    def _nested(self, slot: _Slot, data: bytes, pos: int, out: bytearray, depth: int) -> int:
        """Reads a nested message in the slot's encoding and appends it length-prefixed: decoded in
        place behind a one-byte length, which is widened in the rare case the message is 128 bytes
        or more, and stored in a storing slot."""
        stored = slot.mode == STORED
        code = 0
        if stored:
            code, pos = read_uvarint(data, pos)
        if code:
            table = slot.table
            assert table is not None
            value = table.get(code - 1)
            if value is None:
                raise _invalid("reference to a value that does not exist")
            out += encode_uvarint(len(value))
            out += value
            return pos
        start = len(out)
        out.append(0)
        pos = self._message(data, pos, out, slot.child, depth + 1)
        body = start + 1
        length = len(out) - body
        if stored and length <= MAX_STORED_MESSAGE:
            table = slot.table
            assert table is not None
            table.push(bytes(out[body:]))
        if length < 0x80:
            out[start] = length
        else:
            out[start:body] = encode_uvarint(length)
        return pos


# ---------------------------------------------------------------------------------------------
# Encoding
# ---------------------------------------------------------------------------------------------


def looks_like_text(value: bytes) -> bool:
    """Whether `value` reads as text: valid UTF-8 without control characters. Such a value is sent
    as a string even when it also parses as a message."""
    if not value or _CONTROL.search(value):
        return False
    if value.isascii():
        return True
    try:
        value.decode()
    except UnicodeDecodeError:
        return False
    return True


def _canonical_varint(buf: bytes, pos: int, end: int) -> tuple[int, int] | None:
    """Reads a varint before `end`, refusing encodings longer than necessary, so that writing the
    value back reproduces it; `None` for one that is truncated, overlong or over 64 bits."""
    start = pos
    value = 0
    shift = 0
    while pos < end:
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            if (shift == 63 and byte > 1) or (byte == 0 and pos - start > 1):
                return None
            return value, pos
        shift += 7
        if shift > 63:
            return None
    return None


class _SenderSlot(_Slot):
    """A slot with what the sender alone tracks about it, to choose its encoding."""

    __slots__ = (
        "backoff",
        "costs",
        "exp",
        "exp_prev",
        "exp_prev_ok",
        "hits",
        "misses",
        "numbers",
        "seen",
        "shadow",
        "shadowed",
    )

    def __init__(self, number: int, kind: int, child: int, mode: int) -> None:
        super().__init__(number, kind, child, mode)
        self.costs = [0, 0, 0, 0, 0]
        """The decaying costs of up to five candidate encodings, in eighths of a byte, decaying
        by an eighth per value."""
        self.exp = 0
        """A fixed-width slot's decimal exponent, its previous value's decimal integer at it, and
        how long to skip searching for one."""
        self.exp_prev = 0
        self.exp_prev_ok = False
        self.backoff = 0
        stores = kind >= BYTES
        self.numbers: dict[bytes, int] = {}
        """Maps a value of the active table to its number: the slot's own table while storing, and
        the shadow table while literal, where would-be hits decide when storing pays."""
        self.shadow = _Table() if stores else None
        self.shadowed = False
        """Whether the slot keeps a shadow table at all; see `MAX_SHADOWED`."""
        self.seen = 0
        self.hits = 0
        self.misses = 0


# A parsed message: its type (-1 for one not introduced yet), the tags and kinds of its fields as
# `tag << 3 | kind`, its fields, and whether its layout and those of every message in it are known.
type _Record = tuple[int, tuple[int, ...], list[_Node], bool]
# A parsed field: its tag, kind, value (or where a length-delimited value starts), where it ends,
# a fixed-width value as a float, and for a nested message its record.
type _Node = tuple[int, int, int, int, float, _Record | None]


class _Unencodable(Exception):
    """Encoding failed partway, though the limits said it could not."""


def _switch_to(costs: list[int], n: int, current: int) -> int | None:
    """The candidate among the first `n` to switch to from `current`, if one has been clearly
    cheaper."""
    best = 0
    for i in range(1, n):
        if costs[i] < costs[best]:
            best = i
    if best != current and costs[best] + SWITCH_MARGIN < costs[current]:
        return best
    return None


class FieldEncoder:
    """One direction's field-compression state, from its sender's side."""

    __slots__ = (
        "_layout_index",
        "_layout_keys",
        "_pending",
        "_shadowed",
        "_shared",
        "broken",
        "held",
    )

    def __init__(self) -> None:
        self._shared = _Shared[_SenderSlot](_SenderSlot)
        self._layout_index: dict[tuple[int, tuple[int, ...]], int] = {}
        """Finds a layout the encoder sent, by type and the tags and kinds of its fields."""
        self._layout_keys: list[tuple[int, tuple[int, ...]]] = []
        """Each layout's index key, by position."""
        self._pending: set[int] = set()
        """The slots whose encoding may change at the next message: those it touched since the
        last one, and those whose change was refused."""
        self._shadowed = 0
        """How many slots keep a shadow table."""
        self.held = 0
        """About how much memory the state holds, in bytes: its slots, layouts and stored values,
        counted as they come and go, so a sender can reserve what it holds as it grows instead of
        the most it could ever hold."""
        self.broken = False
        """Set when encoding failed partway, after which the state no longer matches the
        receiver's."""

    def encode(self, message: bytes) -> bytes | None:
        """Encodes `message` as a FIELD_MESSAGE payload, or returns `None` when it cannot: the
        message is not canonical protobuf, has too many fields at its top level, or would
        introduce more slots or types than are left. The caller then sends it in another frame."""
        if self.broken:
            return None
        record = self._parse(0, message, 0, len(message), 0)
        if record is None or not (record[3] or self._fits(record)):
            return None
        out = bytearray()
        try:
            self._encode_top(record, message, out)
        except _Unencodable:
            # Not reached: `_fits` checked every limit. The state may have changed without the
            # receiver seeing it, so the direction sends no more field-compressed messages.
            self.broken = True
            return None
        return bytes(out)

    # Parsing

    def _wants_message(self, ty: int, tag: int, value: bytes) -> bool:
        """Whether a length-delimited field `tag` of type `ty` (-1 if not introduced yet) with
        `value` is a nested message if it parses. A field the type has only as a string or bytes
        stays one; otherwise text is a string, and anything else that is not empty, or that the
        type has as a message, is a message candidate."""
        message = bytes_ = False
        if ty >= 0:
            keys = self._shared.keys
            message = (ty, tag, MESSAGE) in keys
            bytes_ = (ty, tag, BYTES) in keys
        if bytes_ and not message:
            return False
        if looks_like_text(value):
            return False
        return message or (not bytes_ and len(value) > 0)

    def _parse(self, ty: int, buf: bytes, start: int, end: int, depth: int) -> _Record | None:
        """Parses the fields of a message of type `ty` (-1 for a type not introduced yet) in
        `buf[start:end]`, and its nested messages. A value that only looked like a message, which
        is to say one that is not canonical protobuf with at most `MAX_LAYOUT_FIELDS` fields in
        each message, or nests too deeply, becomes bytes. `None` for a message that is not
        canonical protobuf itself."""
        keys = self._shared.keys
        nodes: list[_Node] = []
        key: list[int] = []
        known = ty >= 0
        pos = start
        while pos < end:
            byte = buf[pos]
            if byte < 0x80:
                tag = byte
                pos += 1
            else:
                read = _canonical_varint(buf, pos, end)
                if read is None:
                    return None
                tag, pos = read
            if tag < 8:
                return None
            wire = tag & 7
            if wire == 0:
                if pos >= end:
                    return None
                byte = buf[pos]
                if byte < 0x80:
                    value = byte
                    pos += 1
                else:
                    read = _canonical_varint(buf, pos, end)
                    if read is None:
                        return None
                    value, pos = read
                kind = VARINT
                node: _Node = (tag, VARINT, value, 0, 0.0, None)
            elif wire == 1:
                if pos + 8 > end:
                    return None
                kind = I64
                node = (tag, I64, _Q.unpack_from(buf, pos)[0], 0, _D.unpack_from(buf, pos)[0], None)
                pos += 8
            elif wire == 5:
                if pos + 4 > end:
                    return None
                kind = I32
                node = (tag, I32, _I.unpack_from(buf, pos)[0], 0, _F.unpack_from(buf, pos)[0], None)
                pos += 4
            elif wire == 2:
                if pos >= end:
                    return None
                byte = buf[pos]
                if byte < 0x80:
                    length = byte
                    pos += 1
                else:
                    read = _canonical_varint(buf, pos, end)
                    if read is None:
                        return None
                    length, pos = read
                value_end = pos + length
                if value_end > end:
                    return None
                kind = BYTES
                sub: _Record | None = None
                if self._wants_message(ty, tag, buf[pos:value_end]):
                    child = -1
                    if ty >= 0:
                        slot = keys.get((ty, tag, MESSAGE))
                        if slot is not None:
                            child = slot.child
                    if depth < MAX_DEPTH:
                        sub = self._parse(child, buf, pos, value_end, depth + 1)
                    if sub is not None:
                        kind = MESSAGE
                        known = known and sub[3]
                node = (tag, kind, pos, value_end, 0.0, sub)
                pos = value_end
            else:
                return None
            nodes.append(node)
            key.append(tag << 3 | kind)
        if len(nodes) > MAX_LAYOUT_FIELDS:
            return None
        layout_key = tuple(key)
        return ty, layout_key, nodes, known and (ty, layout_key) in self._layout_index

    def _fits(self, record: _Record) -> bool:
        """Whether encoding the parsed message stays within the limits on slots and types. A field
        of a type not introduced yet counts as a new slot every time, so the count may be high,
        never low."""
        shared = self._shared
        new_keys: set[tuple[int, int, int]] = set()
        slots = 0
        types = 0
        pending = [record]
        while pending:
            ty, _, nodes, _ = pending.pop()
            for node in nodes:
                kind = node[1]
                missing = ty < 0
                if not missing:
                    key = (ty, node[0], kind)
                    if key not in shared.keys and key not in new_keys:
                        new_keys.add(key)
                        missing = True
                if missing:
                    slots += 1
                    if kind == MESSAGE:
                        types += 1
                sub = node[5]
                if sub is not None:
                    pending.append(sub)
        return len(shared.slots) + slots <= MAX_SLOTS and shared.types + types <= MAX_TYPES

    # Layouts

    def _slot(self, ty: int, tag: int, kind: int) -> _SenderSlot:
        """The slot of `tag` with `kind` in type `ty`, introduced if new, with its sender
        statistics."""
        shared = self._shared
        slot = shared.keys.get((ty, tag, kind))
        if slot is not None:
            return slot
        slot = shared.slot(ty, tag, kind)
        if slot is None:
            raise _Unencodable
        if kind >= BYTES and self._shadowed < MAX_SHADOWED:
            slot.shadowed = True
            self._shadowed += 1
        self.held += SLOT_COST
        return slot

    @staticmethod
    def _layout_bytes(nodes: list[_Node]) -> bytes:
        """The body of a new layout of `nodes`: a count, then each field's tag and, for
        length-delimited fields, kind."""
        out = bytearray(encode_uvarint(len(nodes)))
        for node in nodes:
            out += encode_uvarint(node[0])
            kind = node[1]
            if kind >= BYTES:
                out.append(kind - BYTES)
        return bytes(out)

    def _introduce(self, ty: int, key: tuple[int, ...], nodes: list[_Node]) -> _Layout[_SenderSlot]:
        """Makes the new layout of `nodes` of type `ty` the encoder's own: its slots are
        introduced and it takes the next position of the layout table, like the receiver does
        when it reads the layout."""
        steps = [(encode_uvarint(node[0]), self._slot(ty, node[0], node[1])) for node in nodes]
        shared = self._shared
        pos = shared.next_layout
        if pos < len(self._layout_keys) and pos < len(shared.layouts):
            old = self._layout_keys[pos]
            self.held -= LAYOUT_COST + len(old[1]) * LAYOUT_FIELD_COST
            if self._layout_index.get(old) == pos:
                del self._layout_index[old]
        self.held += LAYOUT_COST + len(key) * LAYOUT_FIELD_COST
        layout = _Layout(ty, steps)
        shared.push_layout(layout)
        index_key = (ty, key)
        if pos < len(self._layout_keys):
            self._layout_keys[pos] = index_key
        else:
            self._layout_keys.append(index_key)
        self._layout_index[index_key] = pos
        return layout

    # Encodings

    def _propose(self, slot: _SenderSlot) -> int | None:
        """The encoding a slot should switch to before the next message, if any."""
        kind = slot.kind
        if kind == VARINT:
            return _switch_to(slot.costs, 5, slot.mode)
        if kind <= I32:
            current = min(slot.mode, FIXED_DECIMAL)
            best = _switch_to(slot.costs, 3, current)
            if best is None:
                best = current
            mode = FIXED_DECIMAL + slot.exp if best == FIXED_DECIMAL else best
            return mode if mode != slot.mode else None
        if slot.mode == LITERAL and slot.seen >= STORE_WINDOW:
            store = slot.hits >= STORE_HITS
            slot.seen = slot.hits = 0
            return STORED if store else None
        if slot.mode == STORED and slot.misses >= STOP_AFTER and slot.table_full():
            return LITERAL
        return None

    def _announce(self) -> bytes:
        """Decides each touched slot's encoding for the next message, switches the slots that
        change, and returns their announcements: their count, then each slot's number and new
        encoding."""
        pending = self._pending
        if not pending:
            return b""
        slots = self._shared.slots
        changes: list[tuple[int, int]] = []
        for number in sorted(pending):
            mode = self._propose(slots[number])
            if mode is not None:
                changes.append((number, mode))
        pending.clear()
        announced: list[tuple[int, int]] = []
        for number, mode in changes:
            slot = slots[number]
            # A slot that switches empties its table.
            table = slot.table.cost() if slot.table is not None else 0
            if self._shared.announce(number, mode):
                self.held -= table
                announced.append((number, mode))
            else:
                pending.add(number)
        if not announced:
            return b""
        out = bytearray(encode_uvarint(len(announced)))
        for number, mode in announced:
            slot = slots[number]
            if slot.shadow is not None:
                # Both sides start a storing slot from an empty table.
                self.held -= slot.shadow.cost()
                slot.numbers.clear()
                slot.shadow.clear()
                slot.seen = slot.hits = slot.misses = 0
            out += encode_uvarint(number)
            out.append(mode)
        return bytes(out)

    def _encode_top(self, record: _Record, buf: bytes, out: bytearray) -> None:
        """Encodes the direction's message. The receiver reads the layout, which may introduce
        slots, before the announcements, so the encoder introduces them in that order too: an
        announcement that changes how many slots store would otherwise change the encoding a new
        slot starts with on one side only."""
        _, key, nodes, _ = record
        reference = 0
        body = b""
        pos = self._layout_index.get((0, key))
        if pos is not None:
            reference = pos + 1
            layout = self._shared.layouts[pos]
        else:
            body = self._layout_bytes(nodes)
            layout = self._introduce(0, key, nodes)
        updates = self._announce()
        out += encode_uvarint(reference << 1 | (1 if updates else 0))
        out += body
        out += updates
        self._encode_fields(layout, buf, nodes, out)

    def _encode_nested(self, ty: int, record: _Record, buf: bytes, out: bytearray) -> None:
        """Encodes a nested message of type `ty`."""
        _, key, nodes, _ = record
        pos = self._layout_index.get((ty, key))
        if pos is not None:
            out += encode_uvarint(pos + 1)
            layout = self._shared.layouts[pos]
        else:
            out.append(0)
            out += self._layout_bytes(nodes)
            layout = self._introduce(ty, key, nodes)
        self._encode_fields(layout, buf, nodes, out)

    def _encode_fields(
        self, layout: _Layout[_SenderSlot], buf: bytes, nodes: list[_Node], out: bytearray
    ) -> None:
        steps = layout.steps
        if len(steps) != len(nodes):
            raise _Unencodable
        pending = self._pending
        for (_, slot), node in zip(steps, nodes, strict=True):
            pending.add(slot.number)
            kind = slot.kind
            if kind == VARINT:
                value = node[2]
                prev = slot.prev
                d = (value - prev) & _MASK
                u = ((value >> 1) ^ -(value & 1)) & _MASK
                zd = (u - slot.uprev) & _MASK
                c1 = ((d << 1) ^ -(d >> 63)) & _MASK
                e = (d - slot.delta) & _MASK
                c2 = ((e << 1) ^ -(e >> 63)) & _MASK
                c3 = ((zd << 1) ^ -(zd >> 63)) & _MASK
                e = (zd - slot.zdelta) & _MASK
                c4 = ((e << 1) ^ -(e >> 63)) & _MASK
                mode = slot.mode
                if mode == INT_RAW:
                    code = value
                elif mode == INT_DELTA:
                    code = c1
                elif mode == INT_DELTA2:
                    code = c2
                elif mode == INT_ZIGZAG:
                    code = c3
                else:
                    code = c4
                if code < 0x80:
                    out.append(code)
                else:
                    out += encode_uvarint(code)
                costs = slot.costs
                costs[0] += (_size(value) << 3) - (costs[0] >> 3)
                costs[1] += (_size(c1) << 3) - (costs[1] >> 3)
                costs[2] += (_size(c2) << 3) - (costs[2] >> 3)
                costs[3] += (_size(c3) << 3) - (costs[3] >> 3)
                costs[4] += (_size(c4) << 3) - (costs[4] >> 3)
                slot.delta = d
                slot.zdelta = zd
                slot.uprev = u
                slot.prev = value
            elif kind <= I32:
                self._encode_fixed(slot, 8 if kind == I64 else 4, node[2], node[4], out)
            else:
                self._encode_stored(slot, node, buf, out)

    def _encode_stored(self, slot: _SenderSlot, node: _Node, buf: bytes, out: bytearray) -> None:
        """Encodes a string, bytes or nested message field: literally, as a reference to a stored
        value, or as a new stored value."""
        value = buf[node[2] : node[3]]
        length = len(value)
        is_bytes = slot.kind == BYTES
        stored = slot.mode == STORED
        hashed = length <= (MAX_STORED_BYTES if is_bytes else MAX_STORED_MESSAGE)
        age = -1
        if hashed:
            number = slot.numbers.get(value)
            if number is not None:
                table = slot.table if stored else slot.shadow
                assert table is not None
                age = table.age(number)
        hit = age >= 0
        if stored:
            slot.misses = 0 if hit else slot.misses + 1
        else:
            slot.seen += 1
            if hit:
                slot.hits += 1
        if is_bytes:
            if stored and hit:
                out += encode_uvarint(age << 1)
            elif stored:
                out += encode_uvarint(length << 1 | 1)
                out += value
            else:
                out += encode_uvarint(length)
                out += value
        elif stored and hit:
            out += encode_uvarint(age + 1)
        else:
            if stored:
                out.append(0)
            sub = node[5]
            assert sub is not None
            # The nested layouts may introduce slots.
            self._encode_nested(slot.child, sub, buf, out)
        if hashed and not hit:
            self._remember(slot, stored, value)

    def _remember(self, slot: _SenderSlot, stored: bool, value: bytes) -> None:
        """Stores `value` in the slot's table while it stores, or in its shadow table while it is
        literal, and indexes it."""
        if not stored and not slot.shadowed:
            return
        if stored:
            table = slot.table
            assert table is not None
            number = table.inserted
            dropped, dropped_bytes = table.push(value, slot.numbers)
        else:
            table = slot.shadow
            assert table is not None
            number = table.inserted
            dropped, dropped_bytes = table.push(value, slot.numbers, SHADOW_ENTRIES, SHADOW_BYTES)
        self.held += len(value) + ENTRY_COST - dropped_bytes - dropped * ENTRY_COST
        slot.numbers[value] = number

    def _encode_fixed(
        self, slot: _SenderSlot, width: int, value: int, floating: float, out: bytearray
    ) -> None:
        """Writes a double's or float's bits in the slot's encoding, and updates the sender's
        view. `floating` is `value` as a float."""
        x = value ^ slot.prev
        if x == 0:
            control = 0x80 if width == 8 else 0x40
            mid = 0
        else:
            lead = max((64 - x.bit_length()) // 8 - (8 - width), 0)
            trail = ((x & -x).bit_length() - 1) // 8
            control = lead << 4 | trail
            mid = max(width - lead - trail, 0)
        mode = slot.mode
        exp = slot.exp
        # The decimal integer at the sender's own exponent, which the mode's may be too.
        view = exact_decimal(width, value, floating, exp)
        if mode == FIXED_RAW:
            out += value.to_bytes(width, "little")
        elif mode == FIXED_XOR:
            out.append(control)
            if mid:
                out += (x >> ((control & 15) * 8)).to_bytes(mid, "big")
        else:
            at = mode - FIXED_DECIMAL
            n = view if at == exp else exact_decimal(width, value, floating, at)
            if n is not None:
                out += encode_uvarint(zigzag((n - slot.prev_n) & _MASK) << 1)
                slot.prev_n = n
            else:
                out.append(1)
                out += value.to_bytes(width, "little")
        # The sender's view: the decimal candidate at its own exponent.
        decimal = width + 1
        if view is not None:
            previous = slot.exp_prev if slot.exp_prev_ok else 0
            decimal = _size(zigzag((view - previous) & _MASK) << 1)
        costs = slot.costs
        costs[0] += (width << 3) - (costs[0] >> 3)
        costs[1] += ((mid + 1) << 3) - (costs[1] >> 3)
        costs[2] += (decimal << 3) - (costs[2] >> 3)
        slot.exp_prev = view if view is not None else 0
        slot.exp_prev_ok = view is not None
        if view is None:
            if slot.backoff > 0:
                slot.backoff -= 1
            else:
                for candidate in range(MAX_EXP + 1):
                    n = exact_decimal(width, value, floating, candidate)
                    if n is not None:
                        slot.exp = candidate
                        slot.exp_prev = n
                        slot.exp_prev_ok = True
                        break
                else:
                    slot.backoff = EXP_BACKOFF
        slot.prev = value
