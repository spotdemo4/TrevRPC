"""The field compression codec against testdata/fields-golden-vectors.txt, and round trips through
the encoder."""

from __future__ import annotations

import math
import os
import random
import struct
import unittest
from pathlib import Path

from trevrpc import _fields as fields
from trevrpc._fields import (
    DECODER_MEMORY,
    FieldDecoder,
    FieldEncoder,
    exact_decimal,
    looks_like_text,
    unscale,
    unzigzag,
    zigzag,
)
from trevrpc._varint import encode_uvarint, read_uvarint
from trevrpc._zstd import CompressionError

MAX = 4 * 1024 * 1024


def _golden() -> dict[str, bytes]:
    path = os.environ.get("TREVRPC_FIELDS_GOLDEN") or str(
        Path(__file__).resolve().parents[2] / "testdata" / "fields-golden-vectors.txt"
    )
    vectors: dict[str, bytes] = {}
    for line in Path(path).read_text().splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            vectors[name.strip()] = bytes.fromhex(value.strip())
    return vectors


GOLDEN = _golden()


def sequences(kind: str) -> list[str]:
    """The names of the golden sequences of `kind`, in file order."""
    names: list[str] = []
    for key in GOLDEN:
        parts = key.split(".")
        if parts[0] == kind and parts[1] not in names:
            names.append(parts[1])
    return names


def sequence(prefix: str) -> tuple[list[bytes], list[bytes]]:
    """The payloads and messages of a golden sequence, in order."""
    payloads: list[bytes] = []
    messages: list[bytes] = []
    while (payload := GOLDEN.get(f"{prefix}.{len(payloads)}.payload")) is not None:
        messages.append(GOLDEN.get(f"{prefix}.{len(payloads)}.message", b""))
        payloads.append(payload)
    return payloads, messages


def tag(field: int, wire: int) -> bytes:
    return encode_uvarint(field << 3 | wire)


def length_delimited(field: int, value: bytes) -> bytes:
    return tag(field, 2) + encode_uvarint(len(value)) + value


def varint_field(field: int, value: int) -> bytes:
    return tag(field, 0) + encode_uvarint(value)


def cents(n: int) -> float:
    return n / 100


def double(value: float) -> int:
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def random_message(rng: random.Random, depth: int = 0) -> bytes:
    """A random canonical message: varints, doubles, floats, strings, bytes and nested messages,
    with fields repeated and values that repeat across messages."""
    message = bytearray()
    for _ in range(rng.randrange(8)):
        field = rng.randrange(1, 7)
        match rng.randrange(6 if depth < 3 else 5):
            case 0:
                value = rng.choice(
                    (rng.randrange(4), rng.randrange(1000) + 1_790_000_000_000, rng.getrandbits(64))
                )
                message += varint_field(field, value)
            case 1:
                bits = rng.choice(
                    (
                        double(cents(rng.randrange(100_000))),
                        double(math.nan),
                        double(-0.0),
                        rng.getrandbits(64),
                    )
                )
                message += tag(field, 1) + struct.pack("<Q", bits)
            case 2:
                message += tag(field, 5) + struct.pack("<f", rng.randrange(1000) / 10)
            case 3:
                value = rng.choice(
                    (
                        f"value-{rng.randrange(5)}".encode(),
                        rng.randbytes(rng.randrange(80)),
                        b"line one\nline two",
                    )
                )
                message += length_delimited(field, value)
            case 4:
                # A long string, past every stored-value limit.
                message += length_delimited(field, b"x" * (rng.randrange(200) + 100))
            case _:
                message += length_delimited(field, random_message(rng, depth + 1))
    return bytes(message)


def held_by(encoder: FieldEncoder) -> int:
    """What the encoder's state holds, recounted as `held` counts it as the state changes."""
    shared = encoder._shared
    held = len(shared.slots) * fields.SLOT_COST
    for _, key in encoder._layout_keys:
        held += fields.LAYOUT_COST + len(key) * fields.LAYOUT_FIELD_COST
    for slot in shared.slots:
        if slot.table is not None:
            held += slot.table.cost()
        if slot.shadow is not None:
            held += slot.shadow.cost()
    return held


class CodecTest(unittest.TestCase):
    def round_trip(self, messages: list[bytes]) -> list[int]:
        """Encodes the messages as one direction and decodes them; returns the payload sizes."""
        sender, receiver = FieldEncoder(), FieldDecoder()
        sizes: list[int] = []
        for i, message in enumerate(messages):
            payload = sender.encode(message)
            assert payload is not None, f"message {i} was declined"
            self.assertEqual(receiver.decode(payload, MAX), message, f"message {i}")
            self.assertTrue(0 < sender.held <= 1 << 22, f"message {i}: held {sender.held}")
            sizes.append(len(payload))
        return sizes

    def test_random_messages_round_trip(self) -> None:
        for seed in range(8):
            rng = random.Random(seed)
            sender, receiver = FieldEncoder(), FieldDecoder()
            for i in range(200):
                original = random_message(rng)
                payload = sender.encode(original)
                if payload is None:
                    # Random structures use up the slots; nothing else may decline a canonical
                    # message.
                    shared = sender._shared
                    self.assertFalse(
                        len(shared.slots) + 64 <= fields.MAX_SLOTS
                        and shared.types + 16 <= fields.MAX_TYPES,
                        f"seed {seed}, message {i}: declined with {len(shared.slots)} slots",
                    )
                    continue
                self.assertEqual(receiver.decode(payload, MAX), original, f"seed {seed}, #{i}")

    def test_held_counts_the_state(self) -> None:
        for seed in range(5):
            rng = random.Random(seed)
            encoder = FieldEncoder()
            self.assertEqual(encoder.held, 0)
            for i in range(150):
                if encoder.encode(random_message(rng)) is not None:
                    self.assertEqual(encoder.held, held_by(encoder), f"seed {seed}, message {i}")
        # Values that repeat make slots start and stop storing, which empties their tables.
        rng = random.Random(7)
        encoder = FieldEncoder()
        for i in range(1600):
            value = (i % 4 if 400 <= i < 1200 else rng.getrandbits(64)).to_bytes(8, "little")
            self.assertIsNotNone(encoder.encode(length_delimited(5, value)), f"message {i}")
            self.assertEqual(encoder.held, held_by(encoder), f"message {i}")

    def test_a_correlated_stream_shrinks(self) -> None:
        # A clock, a price in cents, a constant name and a repeated nested label.
        messages: list[bytes] = []
        for i in range(500):
            label = length_delimited(1, b"host") + length_delimited(2, b"web-01")
            messages.append(
                length_delimited(1, b"AAPL1")
                + varint_field(2, 1_790_000_000_000 + i * 1000)
                + tag(3, 1)
                + struct.pack("<d", cents(10_000 + i % 7))
                + length_delimited(4, label)
            )
        sizes = self.round_trip(messages)
        self.assertLessEqual(sizes[499] * 4, len(messages[499]))

    def test_the_encoder_declines_what_it_cannot_reproduce(self) -> None:
        encoder = FieldEncoder()
        # An overlong varint, a group, a truncated field, field number 0.
        for message in (b"\x08\x81\x00", b"\x0b\x0c", b"\x0a\x05a", b"\x00\x01"):
            self.assertIsNone(encoder.encode(message), message.hex())
        self.assertFalse(encoder.broken)
        # It then encodes normally, from the state it had.
        self.assertEqual(
            FieldDecoder().decode(encoder.encode(b"\x08\x01") or b"", MAX), b"\x08\x01"
        )

    def test_a_message_with_too_many_fields_is_declined(self) -> None:
        encoder = FieldEncoder()
        self.assertIsNone(encoder.encode(varint_field(1, 1) * (fields.MAX_LAYOUT_FIELDS + 1)))
        self.assertIsNotNone(encoder.encode(varint_field(1, 1) * fields.MAX_LAYOUT_FIELDS))
        # A nested message with too many fields goes as bytes.
        nested = length_delimited(1, varint_field(1, 1) * (fields.MAX_LAYOUT_FIELDS + 1))
        self.round_trip([nested, nested])

    def test_nesting_past_the_depth_limit_goes_as_bytes(self) -> None:
        message = varint_field(1, 7)
        for _ in range(fields.MAX_DEPTH + 4):
            message = length_delimited(1, message)
        self.round_trip([message, message])

    def test_the_encoder_declines_what_would_not_fit_its_limits(self) -> None:
        encoder = FieldEncoder()
        shared = encoder._shared
        # Fills the slots with the fields of one type, 100 at a time.
        for start in (1, 101, 201):
            message = b"".join(varint_field(f, 1) for f in range(start, min(start + 100, 257)))
            self.assertIsNotNone(encoder.encode(message), start)
        self.assertEqual(len(shared.slots), fields.MAX_SLOTS)
        # A message with a field it has no slot for is declined, and the state stays as it was.
        held = encoder.held
        self.assertIsNone(encoder.encode(varint_field(1, 1) + varint_field(300, 1)))
        self.assertEqual((len(shared.slots), encoder.held, encoder.broken), (256, held, False))
        # One with fields it has slots for is not.
        self.assertIsNotNone(encoder.encode(varint_field(7, 1) + varint_field(256, 1)))

    def test_nested_message_lengths_widen(self) -> None:
        messages = [
            length_delimited(6, length_delimited(1, b"\xff" * n))
            for n in (125, 126, 127, 128, 300, 20_000)
        ]
        self.round_trip(messages)

    def test_storing_starts_and_stops(self) -> None:
        # 400 random IDs, then 800 of four values repeating, then random IDs again.
        rng = random.Random(7)
        messages = [
            length_delimited(
                5, (i % 4 if 400 <= i < 1200 else rng.getrandbits(64)).to_bytes(8, "little")
            )
            for i in range(1600)
        ]
        sizes = self.round_trip(messages)
        # Stored again: a layout reference and a value reference.
        self.assertEqual(sizes[1199], 2, sizes[1190:1200])
        # Back to literals: the reference, the length and eight bytes.
        self.assertEqual(sizes[1599], 10, sizes[1590:])

    def test_announcements_follow_the_layout(self) -> None:
        """Pins the order in which an encoder applies a slot's change of encoding and introduces
        the slots of a new layout: the receiver reads the layout first, and the number of slots
        that store decides the encoding a new slot starts with."""
        for stopping in (True, False):
            with self.subTest(stopping=stopping):
                rng = random.Random(3)
                sender, receiver = FieldEncoder(), FieldDecoder()

                def message(count: int, randomly: bool, rng: random.Random = rng) -> bytes:
                    """Fields 1 to `count`, constant but the sixteenth, whose value is random or
                    the constant "shadow"."""
                    out = b""
                    for field in range(1, count + 1):
                        value = f"constant-{field}".encode()
                        if field == 16:
                            value = (
                                rng.getrandbits(64).to_bytes(8, "little") if randomly else b"shadow"
                            )
                        out += length_delimited(field, value)
                    return out

                def send(
                    m: bytes, sender: FieldEncoder = sender, receiver: FieldDecoder = receiver
                ) -> None:
                    payload = sender.encode(m)
                    assert payload is not None
                    self.assertEqual(receiver.decode(payload, MAX), m)

                # The first sixteen string slots store, the sixteenth of them without a hit,
                # which makes the sender announce that it stops storing it once its table is full,
                # with every value a miss.
                for _ in range(fields.MAX_TABLE_ENTRIES):
                    send(message(16, True))
                slots = sender._shared.slots
                if stopping:
                    # That announcement comes with a message that has a new field, whose slot
                    # starts literal on the receiver's side, where it follows the layout, and on
                    # the sender's, where the slot that stops is still counted.
                    send(message(17, True))
                    self.assertEqual(slots[16].mode, fields.LITERAL)
                    continue
                # The sixteenth slot, now literal, sees its values hit its shadow table, which
                # makes the sender want to announce that it stores again, with a message that has
                # a new field. The new slot starts storing, since only fifteen do when the
                # receiver reads the layout, and the announcement, which would make a seventeenth
                # store, is not made.
                for _ in range(8):
                    send(message(16, False))
                send(message(17, False))
                self.assertEqual(slots[16].mode, fields.STORED)
                self.assertEqual(slots[15].mode, fields.LITERAL)

    def test_a_message_past_the_limit_is_too_large(self) -> None:
        message = b"".join(length_delimited(1, b"z" * 60) for _ in range(50))
        payload = FieldEncoder().encode(message)
        assert payload is not None
        with self.assertRaises(CompressionError) as caught:
            FieldDecoder().decode(payload, 1000)
        self.assertEqual(caught.exception.kind, "too_large")
        self.assertEqual(FieldDecoder().decode(payload, len(message)), message)

    def test_the_decoder_is_unusable_after_an_error(self) -> None:
        encoder, decoder = FieldEncoder(), FieldDecoder()
        payload = encoder.encode(b"\x08\x01")
        assert payload is not None
        with self.assertRaises(CompressionError):
            decoder.decode(payload[:-1], 1 << 10)
        self.assertTrue(decoder.failed)
        with self.assertRaises(CompressionError):
            decoder.decode(payload, 1 << 10)

    def test_corrupt_payloads_never_crash(self) -> None:
        rng = random.Random(99)
        encoder = FieldEncoder()
        payloads: list[bytes] = []
        for i in range(120):
            payload = encoder.encode(random_message(rng))
            assert payload is not None, f"message {i} was declined"
            payloads.append(payload)
        for trial in range(400):
            decoder = FieldDecoder()
            corrupt_at = rng.randrange(len(payloads))
            for i, payload in enumerate(payloads):
                if i == corrupt_at and payload:
                    match trial % 3:
                        case 0:
                            damaged = bytearray(payload)
                            damaged[rng.randrange(len(damaged))] ^= 1 << rng.randrange(8)
                            payload = bytes(damaged)
                        case 1:
                            payload = payload[: rng.randrange(len(payload))]
                        case _:
                            payload += bytes((rng.randrange(256),))
                try:
                    decoder.decode(payload, 1 << 16)
                except CompressionError:
                    break

    def test_varints(self) -> None:
        for x in (0, 1, 127, 128, 300, 2**32 - 1, 2**64 - 1):
            encoded = encode_uvarint(x)
            self.assertEqual(read_uvarint(encoded, 0), (x, len(encoded)))
            self.assertEqual(fields._canonical_varint(encoded, 0, len(encoded)), (x, len(encoded)))
            self.assertEqual(unzigzag(zigzag(x)), x)
        ten = b"\xff" * 9
        cases: dict[str, tuple[bytes, bool, bool]] = {
            # The varint, accepted by `read_uvarint`, and accepted as canonical.
            "overlong": (b"\x80\x00", True, False),
            "too big": (ten + b"\x02", False, False),
            "ten bytes": (ten + b"\x01", True, True),
            "eleven": (b"\x80" * 10 + b"\x00", False, False),
            "truncated": (b"\x80", False, False),
            "empty": (b"", False, False),
        }
        for name, (data, accepted, canonical) in cases.items():
            try:
                read_uvarint(data, 0)
            except ValueError:
                self.assertFalse(accepted, name)
            else:
                self.assertTrue(accepted, name)
            self.assertEqual(
                fields._canonical_varint(data, 0, len(data)) is not None, canonical, name
            )

    def test_zigzag_wraps_at_64_bits(self) -> None:
        self.assertEqual(zigzag(2**64 - 1), 1)
        self.assertEqual(zigzag(2**63), 2**64 - 1)
        self.assertEqual(unzigzag(2**64 - 1), 2**63)
        self.assertEqual(unzigzag(1), 2**64 - 1)

    def test_decimals_use_binary_rounding(self) -> None:
        # n / 10^e in binary64, and for a float rounded again to binary32.
        f32 = struct.Struct("<f")
        for width, n, exp, want in (
            (8, 12345, 2, double(123.45)),
            (8, -1, 9, double(-1e-9)),
            (4, 12345, 2, int.from_bytes(f32.pack(123.45), "little")),
            (4, 1, 1, int.from_bytes(f32.pack(0.1), "little")),
            (8, 0, 3, 0),
        ):
            self.assertEqual(unscale(width, n, exp), want, (width, n, exp))
            value = (
                struct.unpack("<d", struct.pack("<Q", want))[0]
                if width == 8
                else f32.unpack(want.to_bytes(4, "little"))[0]
            )
            self.assertEqual(exact_decimal(width, want, value, exp), n)
        for value in (math.nan, math.inf, -0.0, 1e300):
            self.assertIsNone(exact_decimal(8, double(value), value, 2), value)
        # A tie rounds away from zero, as Go's math.Round does.
        self.assertEqual(fields._round(2.5), 3)
        self.assertEqual(fields._round(-2.5), -3)
        self.assertEqual(fields._round(0.49999999999999994), 0)

    def test_a_decimal_integer_wraps_at_64_bits(self) -> None:
        """A receiver's previous decimal integer is an int64, so deltas that overflow it wrap."""
        decoder = FieldDecoder()
        shared = decoder._shared
        slot = shared.slot(0, tag(1, 1)[0], fields.I64)
        assert slot is not None
        slot.mode = fields.FIXED_DECIMAL + 2
        slot.prev_n = 2**63 - 1
        out = bytearray()
        # A delta of +1 from the largest int64 wraps to the smallest.
        decoder._fixed(slot, encode_uvarint(zigzag(1) << 1), 0, out, 8)
        self.assertEqual(slot.prev_n, -(2**63))

    def test_the_encoder_chooses_a_decimal_encoding_for_cents(self) -> None:
        messages = [tag(3, 1) + struct.pack("<d", cents(10_000 + i % 50)) for i in range(60)]
        sizes = self.round_trip(messages)
        # The layout reference, and a one-byte decimal delta.
        self.assertEqual(sizes[-1], 2, sizes[-8:])
        floats = [tag(3, 5) + struct.pack("<f", (1200 + i % 50) / 10) for i in range(60)]
        self.assertEqual(self.round_trip(floats)[-1], 2)

    def test_the_encoder_chooses_second_order_deltas_for_a_clock(self) -> None:
        messages = [varint_field(1, 1_790_000_000_000 + i * 1000) for i in range(60)]
        # A constant step is a second-order delta of zero: the layout reference and one byte.
        self.assertEqual(self.round_trip(messages)[-1], 2)

    def test_text_is_a_string_even_when_it_parses_as_a_message(self) -> None:
        self.assertTrue(looks_like_text(b"plain text"))
        self.assertTrue(looks_like_text("caf\u00e9".encode()))
        self.assertTrue(looks_like_text("\u0085".encode()))
        self.assertFalse(looks_like_text(b""))
        self.assertFalse(looks_like_text(b"line\nbreak"))
        self.assertFalse(looks_like_text(b"tab\there"))
        self.assertFalse(looks_like_text(b"\x7f"))
        self.assertFalse(looks_like_text(b"\xff\xfe"))
        # "(A" is a varint field 5 holding 65, and text.
        encoder = FieldEncoder()
        encoder.encode(length_delimited(1, b"(A") + length_delimited(2, varint_field(1, 1)))
        keys = encoder._shared.keys
        self.assertIn((0, tag(1, 2)[0], fields.BYTES), keys)
        self.assertNotIn((0, tag(1, 2)[0], fields.MESSAGE), keys)
        self.assertIn((0, tag(2, 2)[0], fields.MESSAGE), keys)

    def test_a_slot_that_was_bytes_stays_bytes(self) -> None:
        encoder = FieldEncoder()
        encoder.encode(length_delimited(1, b"\xff\xfe"))
        # Now a value that parses, in a field the type has only as bytes.
        encoder.encode(length_delimited(1, varint_field(1, 1)))
        keys = encoder._shared.keys
        self.assertIn((0, tag(1, 2)[0], fields.BYTES), keys)
        self.assertNotIn((0, tag(1, 2)[0], fields.MESSAGE), keys)

    def test_the_table_drops_the_oldest_values(self) -> None:
        table = fields._Table()
        numbers: dict[bytes, int] = {}
        for i in range(300):
            value = f"value-{i:03}".encode()
            number = table.inserted
            table.push(value, numbers)
            numbers[value] = number
            self.assertLessEqual(len(table.entries), fields.MAX_TABLE_ENTRIES)
            self.assertLessEqual(table.size, fields.MAX_TABLE_BYTES)
            self.assertEqual(table.get(0), value)
        self.assertEqual(len(table.entries), fields.MAX_TABLE_ENTRIES)
        self.assertEqual(len(numbers), fields.MAX_TABLE_ENTRIES)
        self.assertEqual(table.age(299), 0)
        self.assertEqual(table.age(299 - fields.MAX_TABLE_ENTRIES), -1)
        # Large values drop several at once.
        table.push(b"x" * fields.MAX_TABLE_BYTES, numbers)
        self.assertEqual((len(table.entries), table.size), (1, fields.MAX_TABLE_BYTES))

    def test_the_decoder_memory_is_what_the_other_runtimes_reserve(self) -> None:
        self.assertEqual(DECODER_MEMORY, 251904)


class GoldenTest(unittest.TestCase):
    def test_the_decoder_follows_the_golden_vectors(self) -> None:
        checked = 0
        for name in sequences("fields"):
            payloads, messages = sequence(f"fields.{name}")
            decoder = FieldDecoder()
            for i, payload in enumerate(payloads):
                self.assertEqual(decoder.decode(payload, MAX), messages[i], f"fields.{name}.{i}")
                checked += 1
        for name in sequences("bad"):
            payloads, _ = sequence(f"bad.{name}")
            decoder = FieldDecoder()
            for payload in payloads[:-1]:
                decoder.decode(payload, MAX)
            with self.assertRaises(CompressionError, msg=f"bad.{name}") as caught:
                decoder.decode(payloads[-1], MAX)
            self.assertEqual(caught.exception.kind, "invalid", f"bad.{name}")
            checked += 1
        self.assertGreater(checked, 100)

    def test_a_message_past_the_limit_is_too_large(self) -> None:
        payloads, messages = sequence("fields.nested")
        with self.assertRaises(CompressionError) as caught:
            FieldDecoder().decode(payloads[0], len(messages[0]) - 1)
        self.assertEqual(caught.exception.kind, "too_large")
        self.assertEqual(FieldDecoder().decode(payloads[0], len(messages[0])), messages[0])

    def test_the_encoder_reproduces_the_golden_messages(self) -> None:
        for name in sequences("fields"):
            _, messages = sequence(f"fields.{name}")
            with self.subTest(name):
                sender, receiver = FieldEncoder(), FieldDecoder()
                for i, message in enumerate(messages):
                    payload = sender.encode(message)
                    assert payload is not None, f"fields.{name}.{i} was declined"
                    self.assertEqual(receiver.decode(payload, MAX), message, f"fields.{name}.{i}")

    def test_the_sequences_cover_what_the_format_can_do(self) -> None:
        self.assertGreaterEqual(
            set(sequences("fields")), {"quote", "position", "metric", "ids", "nested", "layouts"}
        )
        self.assertTrue(sequences("zfields"))
        self.assertTrue(sequences("bad"))


if __name__ == "__main__":
    unittest.main()
