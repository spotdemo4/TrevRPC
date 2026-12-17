//! The field compression golden vectors, `testdata/fields-golden-vectors.txt`: receivers follow
//! them, and an ignored test writes them.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use zstd_safe::zstd_sys::ZSTD_EndDirective;

use super::{Inflater, StreamEncoder, compress_chunk};
use crate::compression::fields::FieldEncoder;
use crate::compression::{Accept, Rejected};
use crate::framing::{DEFAULT_MAX_FRAME_SIZE, frame_type};
use crate::varint;

const HEADER: &str = "\
# TrevRPC field compression golden vectors: FIELD_MESSAGE and ZSTD_FIELD_MESSAGE
# payloads. Runtimes that implement field compression consume this file in
# addition to wire-golden-vectors.txt and zstd-golden-vectors.txt.
#
# The payloads were written by trevrpc-rust's sender; the ZSTD_FIELD_MESSAGE
# ones by libzstd at level 1 with a 64 KiB window and no dictionary. Receivers
# must decode them as they are. Senders choose their own encodings, so they are
# not held to these bytes.
#
# Entry kinds (values are lowercase hex; an empty value means zero bytes):
#   fields.<name>.<i>.payload  the i-th FIELD_MESSAGE payload of one direction
#                              of a call, which a receiver must accept
#   fields.<name>.<i>.message  the message it decodes to
#   zfields.<name>.<i>.payload the i-th ZSTD_FIELD_MESSAGE payload of one
#                              direction, which a receiver that takes zstd
#                              stream compression without a dictionary must
#                              accept
#   zfields.<name>.<i>.message the message it decodes to
#   bad.<name>.<i>.payload     a direction whose payloads a receiver must
#                              accept in order but the last, which it must
#                              reject as invalid
";

/// The entries of `testdata/fields-golden-vectors.txt`, hex-decoded, in order.
fn vectors() -> BTreeMap<String, Vec<u8>> {
    include_str!("../../../../testdata/fields-golden-vectors.txt")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once(" ="))
        .map(|(key, value)| (key.to_owned(), hex(value.trim())))
        .collect()
}

fn hex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// The payloads (and messages, when the entries have them) of sequence `prefix`, in order.
fn sequence(vectors: &BTreeMap<String, Vec<u8>>, prefix: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..)
        .map_while(|i| {
            let payload = vectors.get(&format!("{prefix}.{i}.payload"))?;
            let message = vectors
                .get(&format!("{prefix}.{i}.message"))
                .cloned()
                .unwrap_or_default();
            Some((payload.clone(), message))
        })
        .collect()
}

/// The names of the sequences of `kind`.
fn names(vectors: &BTreeMap<String, Vec<u8>>, kind: &str) -> Vec<String> {
    let mut names: Vec<String> = vectors
        .keys()
        .filter_map(|key| key.strip_prefix(&format!("{kind}.")))
        .filter_map(|rest| rest.split('.').next())
        .map(str::to_owned)
        .collect();
    names.dedup();
    names
}

fn new_receiver() -> Inflater {
    let reservation = super::StreamBudget::new(usize::MAX, true)
        .unwrap()
        .reserve(1)
        .unwrap();
    Inflater::new(Accept::None).with_fields(reservation)
}

#[test]
fn receivers_follow_the_golden_vectors() {
    let vectors = vectors();
    assert!(!vectors.is_empty(), "the fixture is empty");
    let mut checked = 0;
    for (kind, frame) in [
        ("fields", frame_type::FIELD_MESSAGE),
        ("zfields", frame_type::ZSTD_FIELD_MESSAGE),
    ] {
        for name in names(&vectors, kind) {
            let mut receiver = new_receiver();
            for (i, (payload, message)) in sequence(&vectors, &format!("{kind}.{name}"))
                .iter()
                .enumerate()
            {
                let decoded = receiver
                    .decode_frame(frame, payload, DEFAULT_MAX_FRAME_SIZE)
                    .unwrap_or_else(|error| panic!("{kind}.{name}.{i}: {error:?}"));
                assert_eq!(decoded.as_ref(), message.as_slice(), "{kind}.{name}.{i}");
                checked += 1;
            }
        }
    }
    for name in names(&vectors, "bad") {
        let sequence = sequence(&vectors, &format!("bad.{name}"));
        let mut receiver = new_receiver();
        let (last, rest) = sequence.split_last().unwrap();
        for (i, (payload, _)) in rest.iter().enumerate() {
            receiver
                .decode_fields(payload, DEFAULT_MAX_FRAME_SIZE)
                .unwrap_or_else(|error| panic!("bad.{name}.{i}: {error:?}"));
        }
        assert!(
            matches!(
                receiver.decode_fields(&last.0, DEFAULT_MAX_FRAME_SIZE),
                Err(Rejected::Invalid(_))
            ),
            "bad.{name} was accepted"
        );
        checked += 1;
    }
    assert!(checked > 100, "{checked}");
}

#[test]
fn a_message_past_the_limit_is_too_large() {
    let vectors = vectors();
    let (payload, message) = sequence(&vectors, "fields.nested").remove(0);
    let mut receiver = new_receiver();
    assert!(matches!(
        receiver.decode_fields(&payload, message.len() - 1),
        Err(Rejected::TooLarge { .. })
    ));
    assert!(
        new_receiver()
            .decode_fields(&payload, message.len())
            .is_ok()
    );
}

// ---------------------------------------------------------------------------------------------
// Writing the vectors
// ---------------------------------------------------------------------------------------------

/// A small seeded generator, so the vectors never change unless the generator does.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next().checked_rem(n).unwrap()
    }
}

/// A protobuf message under construction.
#[derive(Default)]
struct Pb(Vec<u8>);

impl Pb {
    fn varint(mut self, field: u64, value: u64) -> Self {
        put(&mut self.0, field.wrapping_shl(3));
        put(&mut self.0, value);
        self
    }

    fn sint(self, field: u64, value: i64) -> Self {
        self.varint(
            field,
            (value.wrapping_shl(1) ^ value.wrapping_shr(63)).cast_unsigned(),
        )
    }

    fn fixed64(mut self, field: u64, bits: u64) -> Self {
        put(&mut self.0, field.wrapping_shl(3) | 1);
        self.0.extend_from_slice(&bits.to_le_bytes());
        self
    }

    fn fixed32(mut self, field: u64, bits: u32) -> Self {
        put(&mut self.0, field.wrapping_shl(3) | 5);
        self.0.extend_from_slice(&bits.to_le_bytes());
        self
    }

    fn bytes(mut self, field: u64, value: &[u8]) -> Self {
        put(&mut self.0, field.wrapping_shl(3) | 2);
        put(&mut self.0, u64::try_from(value.len()).unwrap());
        self.0.extend_from_slice(value);
        self
    }

    fn message(self, field: u64, value: &Self) -> Self {
        self.bytes(field, &value.0)
    }
}

fn put(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push(x.to_le_bytes()[0] | 0x80);
        x = x.wrapping_shr(7);
    }
    out.push(x.to_le_bytes()[0]);
}

fn cents(n: u64) -> u64 {
    (f64::from(u32::try_from(n).unwrap()) / 100.0).to_bits()
}

/// The message streams the vectors encode, each one direction of a call.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "test data, computed from small numbers that cannot overflow"
)]
fn streams() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let mut rng = Rng(1144);
    let symbols = [&b"AAPL"[..], b"MSFT", b"GOOG"];
    let quote = (0..40_u64)
        .map(|i| {
            let mid = 10_000 + rng.below(50);
            Pb::default()
                .bytes(1, symbols[usize::try_from(i % 3).unwrap()])
                .bytes(2, b"XNAS")
                .fixed64(3, cents(mid - 1))
                .fixed64(4, cents(mid + 1))
                .varint(5, 100 * (1 + rng.below(5)))
                .varint(7, 1_790_000_000_000_000_000 + i * 50_000 + rng.below(1000))
                .varint(8, 77_000 + i)
                .0
        })
        .collect();
    let mut lat = 45.123_456_789_f64;
    let position = (0..40_u64)
        .map(|i| {
            lat += f64::from(u32::try_from(rng.below(1000)).unwrap()) * 1e-7;
            let heading = f32::from(u16::try_from(rng.below(3600)).unwrap()) / 10.0;
            Pb::default()
                .bytes(1, b"veh-000042")
                .varint(2, 1_790_000_000_000 + i * 1000)
                .fixed64(3, lat.to_bits())
                .fixed32(7, heading.to_bits())
                .0
        })
        .collect();
    let routes = [&b"/api/v1/users"[..], b"/api/v1/orders", b"/healthz"];
    let metric = (0..40_u64)
        .map(|i| {
            let label = |key: &[u8], value: &[u8]| Pb::default().bytes(1, key).bytes(2, value);
            Pb::default()
                .bytes(1, b"http_server_requests_total")
                .message(2, &label(b"service.name", b"checkout"))
                .message(
                    2,
                    &label(b"http.route", routes[usize::try_from(i % 3).unwrap()]),
                )
                .fixed64(3, f64::from(u32::try_from(i * 7).unwrap()).to_bits())
                .varint(4, 1_790_000_000_000 + (i / 3) * 15_000)
                .sint(6, -1000 - i64::try_from(i).unwrap() * 3)
                .0
        })
        .collect();
    // Random IDs fill the field's table, then stop it storing; a few values repeating resume it.
    let ids = (0..280_u64)
        .map(|i| {
            let id = if (200..240).contains(&i) {
                (i % 3).to_le_bytes()
            } else {
                rng.next().to_le_bytes()
            };
            Pb::default().bytes(1, &id).varint(2, i).0
        })
        .collect();
    // Nesting three deep, a nested message past 128 bytes, an empty one, a packed field, fixed
    // integers and repeated fields.
    let nested = (0..12_u64)
        .map(|i| {
            let leaf = Pb::default().bytes(1, &vec![b'n'; 100 + usize::try_from(i).unwrap() * 4]);
            let middle = Pb::default().message(1, &leaf).varint(2, i);
            Pb::default()
                .message(1, &Pb::default().message(1, &middle))
                .message(2, &Pb::default())
                .bytes(3, &[1, 2, 3, 0x80, 0x01])
                .fixed32(4, u32::try_from(i).unwrap() * 3)
                .fixed64(5, (-1_i64 - i64::try_from(i).unwrap()).cast_unsigned())
                .varint(6, i)
                .varint(6, i + 1)
                .0
        })
        .collect();
    // More shapes than a direction keeps layouts, cycling.
    let layouts = (0..80_u64)
        .map(|i| {
            let shape = i % 40;
            let mut m = Pb::default();
            for field in 1..=6 {
                if shape & (1 << (field - 1)) != 0 {
                    m = m.varint(field, i);
                }
            }
            m.varint(7, shape).0
        })
        .collect();
    vec![
        ("quote", quote),
        ("position", position),
        ("metric", metric),
        ("ids", ids),
        ("nested", nested),
        ("layouts", layouts),
    ]
}

/// Directions a receiver must reject the last payload of, hand-made.
fn bad() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    // Seventeen string fields: the first sixteen store, so announcing that the last one stores
    // is one too many.
    let mut seventeen = vec![0x00, 17];
    for field in 1..=17_u64 {
        put(&mut seventeen, (field << 3) | 2);
        seventeen.push(0);
    }
    for _ in 0..16 {
        seventeen.extend_from_slice(&[0x03, b'a']);
    }
    seventeen.extend_from_slice(&[0x01, b'b']);
    vec![
        ("unknown_layout", vec![vec![0x0c]]),
        ("kind", vec![vec![0x00, 0x01, 0x0a, 0x02, 0x00]]),
        ("wire_type", vec![vec![0x00, 0x01, 0x0b]]),
        ("field_zero", vec![vec![0x00, 0x01, 0x00, 0x00]]),
        (
            "unknown_slot",
            vec![vec![0x01, 0x01, 0x08, 0x01, 0x05, 0x00, 0x00]],
        ),
        (
            "unknown_mode",
            vec![vec![0x01, 0x01, 0x08, 0x01, 0x00, 0x05, 0x00]],
        ),
        ("missing_value", vec![vec![0x00, 0x01, 0x0a, 0x00, 0x00]]),
        (
            "decimal_odd",
            vec![vec![0x01, 0x01, 0x09, 0x01, 0x00, 0x02, 0x03]],
        ),
        (
            "xor_control",
            vec![vec![0x01, 0x01, 0x09, 0x01, 0x00, 0x01, 0x90]],
        ),
        ("trailing", vec![vec![0x00, 0x01, 0x08, 0x05, 0xff]]),
        ("truncated", vec![vec![0x00, 0x01, 0x09, 0x01, 0x02]]),
        (
            "layout_type",
            vec![
                vec![0x00, 0x01, 0x0a, 0x01, 0x00, 0x00, 0x01, 0x08, 0x01],
                vec![0x02, 0x00, 0x01],
            ],
        ),
        (
            "too_many_storing",
            vec![seventeen, vec![0x03, 0x01, 0x10, 0x01]],
        ),
    ]
}

fn line(out: &mut String, key: &str, value: &[u8]) {
    write!(out, "{key} = ").unwrap();
    for b in value {
        write!(out, "{b:02x}").unwrap();
    }
    out.push('\n');
}

#[test]
#[ignore = "writes testdata/fields-golden-vectors.txt"]
fn write_golden_vectors() {
    let mut out = String::from(HEADER);
    for (name, messages) in streams() {
        out.push('\n');
        let mut encoder = FieldEncoder::new();
        let mut receiver = new_receiver();
        for (i, message) in messages.iter().enumerate() {
            let mut payload = Vec::new();
            assert!(encoder.encode(message, &mut payload), "{name}.{i}");
            let decoded = receiver
                .decode_fields(&payload, DEFAULT_MAX_FRAME_SIZE)
                .unwrap();
            assert_eq!(decoded.as_ref(), message.as_slice(), "{name}.{i}");
            line(&mut out, &format!("fields.{name}.{i}.payload"), &payload);
            line(&mut out, &format!("fields.{name}.{i}.message"), message);
        }
    }
    for (name, messages) in streams()
        .into_iter()
        .filter(|(name, _)| ["quote", "metric"].contains(name))
    {
        out.push('\n');
        let mut encoder = FieldEncoder::new();
        let mut context = StreamEncoder::context(1, None).unwrap();
        let mut receiver = new_receiver();
        for (i, message) in messages.iter().enumerate() {
            let mut inner = Vec::new();
            assert!(encoder.encode(message, &mut inner));
            let mut payload = Vec::new();
            varint::push(&mut payload, u64::try_from(inner.len()).unwrap()).unwrap();
            let payload = compress_chunk(
                &mut context,
                &inner,
                payload,
                ZSTD_EndDirective::ZSTD_e_flush,
            )
            .unwrap();
            let decoded = receiver
                .decode_zstd_fields(&payload, DEFAULT_MAX_FRAME_SIZE)
                .unwrap();
            assert_eq!(decoded.as_ref(), message.as_slice(), "{name}.{i}");
            line(&mut out, &format!("zfields.{name}.{i}.payload"), &payload);
            line(&mut out, &format!("zfields.{name}.{i}.message"), message);
        }
    }
    out.push('\n');
    for (name, payloads) in bad() {
        let mut receiver = new_receiver();
        let (last, rest) = payloads.split_last().unwrap();
        for payload in rest {
            receiver
                .decode_fields(payload, DEFAULT_MAX_FRAME_SIZE)
                .unwrap_or_else(|error| panic!("bad.{name}: {error:?}"));
        }
        assert!(
            matches!(
                receiver.decode_fields(last, DEFAULT_MAX_FRAME_SIZE),
                Err(Rejected::Invalid(_))
            ),
            "bad.{name} was accepted"
        );
        for (i, payload) in payloads.iter().enumerate() {
            line(&mut out, &format!("bad.{name}.{i}.payload"), payload);
        }
    }
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testdata/fields-golden-vectors.txt"
    );
    std::fs::write(path, out).unwrap();
}

#[test]
fn a_payload_past_the_frame_size_stops_field_compression() {
    let budget = super::StreamBudget::new(64 << 20, true).unwrap();
    let fields = super::FieldSender::new(super::StreamEnable::enabled(), &budget);
    let mut encoder = super::MessageEncoder::new(None).with_fields(fields);
    let message = bytes::Bytes::from(Pb::default().varint(1, 1).bytes(2, b"name").0);
    assert_eq!(
        encoder.encode(message.clone(), usize::MAX).0,
        frame_type::FIELD_MESSAGE
    );
    // Too large for the frame: sent as a MESSAGE, and so are the messages after it, since the
    // sender's state now holds a message the receiver never saw.
    assert_eq!(encoder.encode(message.clone(), 1).0, frame_type::MESSAGE);
    assert_eq!(encoder.encode(message, usize::MAX).0, frame_type::MESSAGE);
}

#[test]
fn a_sender_the_budget_cannot_grow_stops_and_gives_its_memory_back() {
    use std::sync::atomic::Ordering;
    let budget = super::StreamBudget::new(40 << 10, true).unwrap();
    let fields = super::FieldSender::new(super::StreamEnable::enabled(), &budget);
    let mut encoder = super::MessageEncoder::new(None).with_fields(fields);
    // Sixteen string fields of random values: their tables grow past the first step, and the
    // budget has no room for a second.
    let mut rng = Rng(9);
    let mut types = Vec::new();
    for _ in 0..200 {
        let mut message = Pb::default();
        for field in 1..=16 {
            let value: Vec<u8> = (0..60).map(|_| rng.next().to_le_bytes()[0]).collect();
            message = message.bytes(field, &value);
        }
        types.push(encoder.encode(bytes::Bytes::from(message.0), usize::MAX).0);
    }
    assert_eq!(types.first(), Some(&frame_type::FIELD_MESSAGE));
    let stopped = types
        .iter()
        .position(|&t| t == frame_type::MESSAGE)
        .expect("the sender never stopped");
    assert!(types[stopped..].iter().all(|&t| t == frame_type::MESSAGE));
    // Stopped, it holds nothing of the budget.
    assert_eq!(budget.available.load(Ordering::Acquire), 40 << 10);
}
