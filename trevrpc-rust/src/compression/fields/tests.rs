use super::*;

/// A small seeded generator for the tests.
struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next().checked_rem(n).unwrap_or(0)
    }

    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(wide(n))).unwrap()
    }

    fn byte(&mut self) -> u8 {
        self.next().to_le_bytes()[0]
    }
}

fn tag(out: &mut Vec<u8>, field: u64, wire: u64) {
    put(out, (field << 3) | wire);
}

fn length_delimited(out: &mut Vec<u8>, field: u64, value: &[u8]) {
    tag(out, field, 2);
    put(out, wide(value.len()));
    out.extend_from_slice(value);
}

/// `n / 100` as a double, from a small integer.
fn cents(n: u32) -> f64 {
    f64::from(n) / 100.0
}

/// A random canonical message: varints, doubles, floats, strings, bytes and nested messages,
/// with fields repeated and values that repeat across messages.
fn message(rng: &mut Rng, depth: usize) -> Vec<u8> {
    let mut m = Vec::new();
    for _ in 0..rng.below(8) {
        let field = rng.below(6).wrapping_add(1);
        match rng.below(if depth < 3 { 6 } else { 5 }) {
            0 => {
                tag(&mut m, field, 0);
                let value = match rng.below(3) {
                    0 => rng.below(4),
                    1 => rng.below(1000).wrapping_add(1_790_000_000_000),
                    _ => rng.next(),
                };
                put(&mut m, value);
            }
            1 => {
                tag(&mut m, field, 1);
                let bits = match rng.below(4) {
                    0 => cents(u32::try_from(rng.below(100_000)).unwrap()).to_bits(),
                    1 => f64::NAN.to_bits(),
                    2 => (-0.0_f64).to_bits(),
                    _ => rng.next(),
                };
                m.extend_from_slice(&bits.to_le_bytes());
            }
            2 => {
                tag(&mut m, field, 5);
                let tenths = f32::from(u16::try_from(rng.below(1000)).unwrap()) / 10.0;
                m.extend_from_slice(&tenths.to_bits().to_le_bytes());
            }
            3 => {
                let value: Vec<u8> = match rng.below(3) {
                    0 => format!("value-{}", rng.below(5)).into_bytes(),
                    1 => (0..rng.below(80)).map(|_| rng.byte()).collect(),
                    _ => b"line one\nline two".to_vec(),
                };
                length_delimited(&mut m, field, &value);
            }
            4 => {
                // A long string, past every stored-value limit.
                let n = rng.index(200).wrapping_add(100);
                length_delimited(&mut m, field, &vec![b'x'; n]);
            }
            _ => {
                let nested = message(rng, depth.wrapping_add(1));
                length_delimited(&mut m, field, &nested);
            }
        }
    }
    m
}

/// Encodes `messages` as one direction and decodes them, checking every message round-trips;
/// returns the payload sizes.
fn round_trip(messages: &[Vec<u8>]) -> Vec<usize> {
    let (mut sender, mut receiver) = (FieldEncoder::new(), FieldDecoder::new());
    messages
        .iter()
        .enumerate()
        .map(|(i, message)| {
            let mut payload = Vec::new();
            assert!(
                sender.encode(message, &mut payload),
                "message {i} was declined"
            );
            let mut output = Vec::new();
            receiver
                .decode(&payload, 1 << 20, &mut output)
                .unwrap_or_else(|e| panic!("message {i}: {e:?}"));
            assert_eq!(&output, message, "message {i}");
            assert!(receiver.memory() <= DECODER_MEMORY);
            payload.len()
        })
        .collect()
}

#[test]
fn random_messages_round_trip() {
    for seed in 0..40 {
        let mut rng = Rng(seed);
        let (mut sender, mut receiver) = (FieldEncoder::new(), FieldDecoder::new());
        for i in 0..300 {
            let original = message(&mut rng, 0);
            let mut payload = Vec::new();
            if !sender.encode(&original, &mut payload) {
                // Random structures use up the slots; nothing else may decline a canonical
                // message.
                assert!(
                    sender.shared.slots.len() + 64 > MAX_SLOTS
                        || sender.shared.types + 16 > MAX_TYPES,
                    "seed {seed}, message {i}: declined with {} slots and {} types",
                    sender.shared.slots.len(),
                    sender.shared.types
                );
                assert_eq!(payload, Vec::<u8>::new());
                continue;
            }
            let mut output = Vec::new();
            receiver
                .decode(&payload, 1 << 20, &mut output)
                .unwrap_or_else(|e| panic!("seed {seed}, message {i}: {e:?}"));
            assert_eq!(output, original, "seed {seed}, message {i}");
            assert!(receiver.memory() <= DECODER_MEMORY);
            assert!(sender.held() > 0 && sender.held() <= ENCODER_MEMORY);
        }
    }
}

#[test]
fn correlated_stream_shrinks() {
    // A clock, a price in cents, a constant name and a repeated nested label.
    let messages: Vec<Vec<u8>> = (0..500_u32)
        .map(|i| {
            let mut m = Vec::new();
            length_delimited(&mut m, 1, b"AAPL1");
            tag(&mut m, 2, 0);
            put(&mut m, 1_790_000_000_000 + u64::from(i) * 1000);
            tag(&mut m, 3, 1);
            m.extend_from_slice(&cents(10_000 + i % 7).to_bits().to_le_bytes());
            let mut label = Vec::new();
            length_delimited(&mut label, 1, b"host");
            length_delimited(&mut label, 2, b"web-01");
            length_delimited(&mut m, 4, &label);
            m
        })
        .collect();
    let sizes = round_trip(&messages);
    let raw = messages[499].len();
    let last = sizes[499];
    assert!(last * 4 <= raw, "{last} of {raw} bytes");
}

#[test]
fn declines_what_it_cannot_reproduce() {
    let mut encoder = FieldEncoder::new();
    let mut out = Vec::new();
    // An overlong varint, a group, a truncated field, field number 0.
    for message in [
        &[0x08, 0x81, 0x00][..],
        &[0x0b, 0x0c],
        &[0x0a, 0x05, b'a'],
        &[0x00, 0x01],
    ] {
        assert!(!encoder.encode(message, &mut out), "{message:?}");
        assert_eq!(out, Vec::<u8>::new());
    }
    // Then encodes normally.
    assert!(encoder.encode(&[0x08, 0x01], &mut out));
}

#[test]
fn nested_message_lengths_widen() {
    let messages: Vec<Vec<u8>> = [125_usize, 126, 127, 128, 300, 20_000]
        .iter()
        .map(|&n| {
            let mut nested = Vec::new();
            length_delimited(&mut nested, 1, &vec![0xff; n]);
            let mut m = Vec::new();
            length_delimited(&mut m, 6, &nested);
            m
        })
        .collect();
    round_trip(&messages);
}

#[test]
fn storing_starts_and_stops() {
    // 400 random IDs, then four values repeating, then random IDs again.
    let mut rng = Rng(7);
    let messages: Vec<Vec<u8>> = (0..1600_u64)
        .map(|i| {
            let value = if (400..1200).contains(&i) {
                (i % 4).to_le_bytes()
            } else {
                rng.next().to_le_bytes()
            };
            let mut m = Vec::new();
            length_delimited(&mut m, 5, &value);
            m
        })
        .collect();
    let sizes = round_trip(&messages);
    // Stored again: a layout reference and a value reference.
    assert_eq!(sizes[1199], 2, "{:?}", &sizes[1190..1200]);
    // Back to literals: the reference, the length and eight bytes.
    assert_eq!(sizes[1599], 10, "{:?}", &sizes[1590..]);
}

#[test]
fn too_large_stops_decoding() {
    let mut message = Vec::new();
    for _ in 0..50 {
        length_delimited(&mut message, 1, &[b'z'; 60]);
    }
    let mut encoder = FieldEncoder::new();
    let mut payload = Vec::new();
    assert!(encoder.encode(&message, &mut payload));
    let mut out = Vec::new();
    assert_eq!(
        FieldDecoder::new().decode(&payload, 1000, &mut out),
        Err(FieldError::TooLarge)
    );
    let mut out = Vec::new();
    assert_eq!(
        FieldDecoder::new().decode(&payload, message.len(), &mut out),
        Ok(())
    );
}

#[test]
fn corrupt_payloads_never_panic() {
    let mut rng = Rng(99);
    let messages: Vec<Vec<u8>> = (0..200).map(|_| message(&mut rng, 0)).collect();
    let mut encoder = FieldEncoder::new();
    let payloads: Vec<Vec<u8>> = messages
        .iter()
        .map(|m| {
            let mut p = Vec::new();
            assert!(encoder.encode(m, &mut p));
            p
        })
        .collect();
    for trial in 0..2000 {
        let mut decoder = FieldDecoder::new();
        let corrupt_at = rng.index(payloads.len());
        for (i, payload) in payloads.iter().enumerate() {
            let mut payload = payload.clone();
            if i == corrupt_at && !payload.is_empty() {
                match trial % 3 {
                    0 => {
                        let at = rng.index(payload.len());
                        payload[at] ^= 1 << rng.below(8);
                    }
                    1 => payload.truncate(rng.index(payload.len())),
                    _ => payload.push(rng.byte()),
                }
            }
            let mut out = Vec::new();
            if decoder.decode(&payload, 1 << 16, &mut out).is_err() {
                break;
            }
            assert!(decoder.memory() <= DECODER_MEMORY);
        }
    }
}

#[test]
fn varints() {
    for x in [0, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
        let mut out = Vec::new();
        put(&mut out, x);
        assert_eq!(out.len(), varint_len(x));
        let (bytes, n) = varint_array(x);
        assert_eq!(&bytes[..usize::from(n)], &out[..]);
        let mut input = &out[..];
        assert_eq!(get_canonical(&mut input), Some(x));
    }
    let mut overlong: &[u8] = &[0x80, 0x00];
    assert_eq!(get_canonical(&mut overlong), None);
    let mut too_big: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02];
    assert_eq!(get(&mut too_big), None);
    for x in [0_i64, 1, -1, i64::MAX, i64::MIN] {
        assert_eq!(unzigzag(zigzag(x.cast_unsigned())), x.cast_unsigned());
    }
}

#[test]
fn announcements_follow_the_layout() {
    for stopping in [true, false] {
        let mut rng = Rng(3);
        let (mut sender, mut receiver) = (FieldEncoder::new(), FieldDecoder::new());
        // Fields 1 to `fields`, constant but the sixteenth, whose value is random or the
        // constant "shadow".
        let mut message = |fields: u64, random: bool| {
            let mut m = Vec::new();
            for field in 1..=fields {
                let value = if field != 16 {
                    format!("constant-{field}").into_bytes()
                } else if random {
                    rng.next().to_le_bytes().to_vec()
                } else {
                    b"shadow".to_vec()
                };
                length_delimited(&mut m, field, &value);
            }
            m
        };
        let mut send = |m: &[u8]| {
            let mut payload = Vec::new();
            assert!(sender.encode(m, &mut payload), "declined");
            let mut output = Vec::new();
            receiver.decode(&payload, 1 << 20, &mut output).unwrap();
            assert_eq!(output, m);
        };
        // The first sixteen string slots store, the sixteenth of them without a hit, which makes
        // the sender announce that it stops storing it once its table is full, with every value
        // a miss.
        for _ in 0..MAX_TABLE_ENTRIES {
            send(&message(16, true));
        }
        if stopping {
            // That announcement comes with a message that has a new field, whose slot starts
            // literal: the receiver introduces it before the announcement, while sixteen store.
            send(&message(17, true));
            assert_eq!(sender.shared.slots[16].mode, LITERAL);
            continue;
        }
        // The sixteenth slot, now literal, sees its values hit its shadow table, which makes
        // the sender want to announce that it stores again, with a message that has a new
        // field. The new slot starts storing, since only fifteen do when the receiver reads the
        // layout, and the announcement, which would make a seventeenth store, is not made.
        for _ in 0..8 {
            send(&message(16, false));
        }
        send(&message(17, false));
        assert_eq!(sender.shared.slots[16].mode, STORED);
        assert_eq!(sender.shared.slots[15].mode, LITERAL);
    }
}
