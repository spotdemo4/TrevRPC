//! Compares TrevRPC's zstd compression with a schema-aware field codec, alone and in front of
//! zstd stream compression, on streams of correlated messages.
//!
//! ```text
//! fieldcodec [--streams 20] [--messages 2000] [--reps 5] [--level 1] [--families a,b] [--variants a,b] [--json FILE]
//! ```

mod codec;
mod corpus;
/// The implementation in trevrpc-rust, which infers field kinds instead of using a schema.
#[path = "../../../../trevrpc-rust/src/compression/fields.rs"]
#[allow(dead_code, clippy::all)]
mod fields;
mod rng;
mod varint;
mod zstd;

use std::hint::black_box;
use std::io::Write as _;
use std::time::Instant;

use codec::{Schema, State};

/// Messages counted as a stream's warm-up.
const WARMUP: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Variant {
    /// The serialized message.
    Raw,
    /// COMPRESSION_MESSAGE: zstd per message, no dictionary, from 256 bytes.
    ZstdMessage,
    /// COMPRESSION_STREAM: one zstd context per direction.
    ZstdStream,
    /// The field codec alone.
    Field,
    /// The field codec, then zstd stream compression.
    FieldZstd,
    /// The field codec, then zstd stream compression for the messages it pays off on, as the
    /// sender judges from its recent messages.
    FieldGated,
    /// trevrpc-rust's field compression, which needs no schema.
    Inferred,
    /// trevrpc-rust's field compression, then zstd where it pays, as `FieldGated`.
    InferredGated,
}

impl Variant {
    const ALL: [Self; 8] = [
        Self::Raw,
        Self::ZstdMessage,
        Self::ZstdStream,
        Self::Field,
        Self::FieldZstd,
        Self::FieldGated,
        Self::Inferred,
        Self::InferredGated,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::ZstdMessage => "zstd-message",
            Self::ZstdStream => "zstd-stream",
            Self::Field => "field",
            Self::FieldZstd => "field+zstd-stream",
            Self::FieldGated => "field+zstd-gated",
            Self::Inferred => "inferred",
            Self::InferredGated => "inferred+zstd-gated",
        }
    }
}

enum Sender {
    Raw,
    ZstdMessage(zstd::MessageEncoder),
    ZstdStream(zstd::StreamEncoder),
    Field(State),
    FieldZstd(State, zstd::StreamEncoder, Vec<u8>),
    FieldGated(State, zstd::StreamEncoder, Vec<u8>, Gate),
    Inferred(fields::FieldEncoder),
    InferredGated(fields::FieldEncoder, zstd::StreamEncoder, Vec<u8>, Gate),
}

/// Whether zstd is worth running on a direction's transformed messages: a decaying average of
/// the bytes it saved on the recent messages it compressed, and a probe every so often while it
/// is off. The choice travels as the frame type (ZSTD_STREAM_MESSAGE or MESSAGE), so it costs no
/// bytes, and messages sent plainly never enter the context, which keeps both sides in step.
struct Gate {
    /// Bytes saved per message, in sixteenths, decaying by an eighth per compressed message.
    savings: i64,
    skipped: u32,
}

const PROBE_EVERY: u32 = 32;

impl Gate {
    const fn new() -> Self {
        Self {
            savings: 16,
            skipped: 0,
        }
    }

    fn compress(&mut self) -> bool {
        if self.savings > 0 || self.skipped >= PROBE_EVERY {
            self.skipped = 0;
            true
        } else {
            self.skipped += 1;
            false
        }
    }

    fn record(&mut self, plain: usize, compressed: usize) {
        let saved = plain as i64 - compressed as i64;
        self.savings = self.savings - self.savings / 8 + saved * 2;
    }
}

enum Receiver {
    Raw,
    ZstdMessage(zstd::MessageDecoder),
    ZstdStream(zstd::StreamDecoder),
    Field(State),
    FieldZstd(State, zstd::StreamDecoder, Vec<u8>),
    FieldGated(State, zstd::StreamDecoder, Vec<u8>),
    Inferred(fields::FieldDecoder),
    InferredGated(fields::FieldDecoder, zstd::StreamDecoder, Vec<u8>),
}

fn pair(variant: Variant, schema: &Schema, level: i32) -> (Sender, Receiver) {
    match variant {
        Variant::Raw => (Sender::Raw, Receiver::Raw),
        Variant::ZstdMessage => (
            Sender::ZstdMessage(zstd::MessageEncoder::new(level)),
            Receiver::ZstdMessage(zstd::MessageDecoder::new()),
        ),
        Variant::ZstdStream => (
            Sender::ZstdStream(zstd::StreamEncoder::new(level)),
            Receiver::ZstdStream(zstd::StreamDecoder::new()),
        ),
        Variant::Field => (
            Sender::Field(State::new(schema)),
            Receiver::Field(State::new(schema)),
        ),
        Variant::FieldZstd => (
            Sender::FieldZstd(
                State::new(schema),
                zstd::StreamEncoder::new(level),
                Vec::new(),
            ),
            Receiver::FieldZstd(State::new(schema), zstd::StreamDecoder::new(), Vec::new()),
        ),
        Variant::FieldGated => (
            Sender::FieldGated(
                State::new(schema),
                zstd::StreamEncoder::new(level),
                Vec::new(),
                Gate::new(),
            ),
            Receiver::FieldGated(State::new(schema), zstd::StreamDecoder::new(), Vec::new()),
        ),
        Variant::Inferred => (
            Sender::Inferred(fields::FieldEncoder::new()),
            Receiver::Inferred(fields::FieldDecoder::new()),
        ),
        Variant::InferredGated => (
            Sender::InferredGated(
                fields::FieldEncoder::new(),
                zstd::StreamEncoder::new(level),
                Vec::new(),
                Gate::new(),
            ),
            Receiver::InferredGated(
                fields::FieldDecoder::new(),
                zstd::StreamDecoder::new(),
                Vec::new(),
            ),
        ),
    }
}

impl Sender {
    fn encode(&mut self, message: &[u8], out: &mut Vec<u8>) {
        match self {
            Self::Raw => out.extend_from_slice(message),
            Self::ZstdMessage(e) => e.encode(message, out),
            Self::ZstdStream(e) => e.encode(message, out),
            Self::Field(s) => s.encode(message, out),
            Self::FieldZstd(s, e, scratch) => {
                scratch.clear();
                s.encode(message, scratch);
                e.encode(scratch, out);
            }
            // The flag byte stands for the frame type: 0 MESSAGE, 1 FIELD_MESSAGE,
            // 2 ZSTD_FIELD_MESSAGE.
            Self::Inferred(e) => {
                out.push(1);
                if !e.encode(message, out) {
                    out.clear();
                    out.push(0);
                    out.extend_from_slice(message);
                }
            }
            Self::InferredGated(f, e, scratch, gate) => {
                scratch.clear();
                if !f.encode(message, scratch) {
                    out.push(0);
                    out.extend_from_slice(message);
                } else if gate.compress() {
                    out.push(2);
                    e.encode(scratch, out);
                    gate.record(scratch.len(), out.len() - 1);
                } else {
                    out.push(1);
                    out.extend_from_slice(scratch);
                }
            }
            Self::FieldGated(s, e, scratch, gate) => {
                scratch.clear();
                s.encode(message, scratch);
                if gate.compress() {
                    out.push(1);
                    e.encode(scratch, out);
                    gate.record(scratch.len(), out.len() - 1);
                } else {
                    out.push(0);
                    out.extend_from_slice(scratch);
                }
            }
        }
    }

    fn memory(&self) -> usize {
        match self {
            Self::Raw => 0,
            Self::ZstdMessage(e) => e.memory(),
            Self::ZstdStream(e) => e.memory(),
            Self::Field(s) => s.memory(),
            Self::FieldZstd(s, e, _) | Self::FieldGated(s, e, _, _) => s.memory() + e.memory(),
            Self::Inferred(f) => f.memory(),
            Self::InferredGated(f, e, _, _) => f.memory() + e.memory(),
        }
    }
}

impl Receiver {
    fn decode(&mut self, payload: &[u8], out: &mut Vec<u8>) -> Option<()> {
        match self {
            Self::Raw => {
                out.extend_from_slice(payload);
                Some(())
            }
            Self::ZstdMessage(d) => d.decode(payload, out),
            Self::ZstdStream(d) => d.decode(payload, out),
            Self::Field(s) => s.decode(payload, out),
            Self::FieldZstd(s, d, scratch) => {
                scratch.clear();
                d.decode(payload, scratch)?;
                s.decode(scratch, out)
            }
            Self::Inferred(f) => {
                let (&flag, rest) = payload.split_first()?;
                if flag == 0 {
                    out.extend_from_slice(rest);
                    return Some(());
                }
                f.decode(rest, 1 << 22, out).ok()
            }
            Self::InferredGated(f, d, scratch) => {
                let (&flag, rest) = payload.split_first()?;
                match flag {
                    0 => {
                        out.extend_from_slice(rest);
                        Some(())
                    }
                    1 => f.decode(rest, 1 << 22, out).ok(),
                    _ => {
                        scratch.clear();
                        d.decode(rest, scratch)?;
                        f.decode(scratch, 1 << 22, out).ok()
                    }
                }
            }
            Self::FieldGated(s, d, scratch) => {
                let (&flag, rest) = payload.split_first()?;
                if flag == 0 {
                    return s.decode(rest, out);
                }
                scratch.clear();
                d.decode(rest, scratch)?;
                s.decode(scratch, out)
            }
        }
    }

    fn memory(&self) -> usize {
        match self {
            Self::Raw => 0,
            Self::ZstdMessage(d) => d.memory(),
            Self::ZstdStream(d) => d.memory(),
            Self::Field(s) => s.memory(),
            Self::FieldZstd(s, d, _) | Self::FieldGated(s, d, _) => s.memory() + d.memory(),
            Self::Inferred(f) => f.memory(),
            Self::InferredGated(f, d, _) => f.memory() + d.memory(),
        }
    }
}

/// What a payload costs on the wire, beyond the frame header every variant pays alike.
fn wire_size(variant: Variant, payload: &[u8]) -> usize {
    match variant {
        // The flag byte stands in for the frame type.
        Variant::ZstdMessage | Variant::FieldGated | Variant::Inferred | Variant::InferredGated => {
            payload.len() - 1
        }
        _ => payload.len(),
    }
}

struct Result {
    family: String,
    messages: usize,
    raw_bytes: usize,
    bytes: usize,
    warmup_bytes: usize,
    warmup_raw: usize,
    encode_ns: f64,
    decode_ns: f64,
    sender_memory: usize,
    receiver_memory: usize,
}

fn median(mut xs: Vec<f64>) -> f64 {
    xs.sort_by(f64::total_cmp);
    xs[xs.len() / 2]
}

fn run(
    family: &str,
    streams: &[Vec<Vec<u8>>],
    variant: Variant,
    level: i32,
    reps: usize,
) -> Result {
    let schema = corpus::schema(family);
    let messages: usize = streams.iter().map(Vec::len).sum();
    let mut result = Result {
        family: family.to_owned(),
        messages,
        raw_bytes: streams.iter().flatten().map(Vec::len).sum(),
        bytes: 0,
        warmup_bytes: 0,
        warmup_raw: 0,
        encode_ns: 0.0,
        decode_ns: 0.0,
        sender_memory: 0,
        receiver_memory: 0,
    };

    // Sizes, memory and a full round-trip check, untimed.
    for stream in streams {
        let (mut sender, mut receiver) = pair(variant, &schema, level);
        for (i, message) in stream.iter().enumerate() {
            let mut payload = Vec::new();
            sender.encode(message, &mut payload);
            let size = wire_size(variant, &payload);
            result.bytes += size;
            if i < WARMUP {
                result.warmup_bytes += size;
                result.warmup_raw += message.len();
            }
            let mut decoded = Vec::new();
            receiver.decode(&payload, &mut decoded).unwrap_or_else(|| {
                panic!("{family} {}: message {i} failed to decode", variant.name())
            });
            assert!(
                decoded == *message,
                "{family} {}: message {i} decoded differently",
                variant.name()
            );
        }
        result.sender_memory = result.sender_memory.max(sender.memory());
        result.receiver_memory = result.receiver_memory.max(receiver.memory());
    }

    // Timing: each repetition encodes every stream from fresh state, then decodes it.
    let mut encode = Vec::with_capacity(reps);
    let mut decode = Vec::with_capacity(reps);
    let mut payloads: Vec<Vec<u8>> = Vec::new();
    let mut out: Vec<u8> = Vec::new();
    for _ in 0..reps {
        let (mut encode_ns, mut decode_ns) = (0u128, 0u128);
        for stream in streams {
            let (mut sender, mut receiver) = pair(variant, &schema, level);
            payloads.clear();
            let start = Instant::now();
            for message in stream {
                let mut payload = Vec::with_capacity(message.len() + 16);
                sender.encode(black_box(message), &mut payload);
                payloads.push(payload);
            }
            encode_ns += start.elapsed().as_nanos();
            // One output buffer, reused, as a runtime would before handing the bytes to protobuf;
            // a fresh buffer per message would grow mid-decode whenever the guess of its size
            // was short, which charges allocation to whichever variant compresses best.
            out.clear();
            let start = Instant::now();
            for payload in &payloads {
                out.clear();
                receiver
                    .decode(black_box(payload), &mut out)
                    .expect("decode");
                black_box(&out);
            }
            decode_ns += start.elapsed().as_nanos();
        }
        encode.push(encode_ns as f64 / messages as f64);
        decode.push(decode_ns as f64 / messages as f64);
    }
    result.encode_ns = median(encode);
    result.decode_ns = median(decode);
    result
}

fn main() {
    let mut streams = 20usize;
    let mut messages = 2000usize;
    let mut reps = 5usize;
    let mut level = 1i32;
    let mut families: Vec<String> = corpus::FAMILIES.iter().map(|f| (*f).to_owned()).collect();
    let mut variants: Vec<Variant> = Variant::ALL.to_vec();
    let mut json: Option<String> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().unwrap_or_else(|| panic!("{arg} needs a value"));
        match arg.as_str() {
            "--streams" => streams = value().parse().expect("--streams"),
            "--messages" => messages = value().parse().expect("--messages"),
            "--reps" => reps = value().parse().expect("--reps"),
            "--level" => level = value().parse().expect("--level"),
            "--families" => families = value().split(',').map(str::to_owned).collect(),
            "--variants" => {
                let names: Vec<String> = value().split(',').map(str::to_owned).collect();
                variants = Variant::ALL
                    .into_iter()
                    .filter(|v| names.iter().any(|n| n == v.name()))
                    .collect();
                assert!(
                    variants.len() == names.len(),
                    "unknown variant in {names:?}"
                );
            }
            "--json" => json = Some(value()),
            _ => panic!("unknown argument {arg}"),
        }
    }

    let mut json_out = json.map(|path| std::fs::File::create(path).expect("--json"));
    println!(
        "streams {streams} x {messages} messages, zstd level {level}, median of {reps} reps\n"
    );
    for family in &families {
        let corpus: Vec<Vec<Vec<u8>>> = (0..streams as u64)
            .map(|i| corpus::stream(family, i, messages))
            .collect();
        println!("## {family}\n");
        println!(
            "| variant | B/msg | ratio | first {WARMUP} B/msg | encode ns | decode ns | memory KiB (send + receive) |"
        );
        println!("| --- | --: | --: | --: | --: | --: | --: |");
        for &variant in &variants {
            let r = run(family, &corpus, variant, level, reps);
            let streams_messages = streams * messages.min(WARMUP);
            println!(
                "| {} | {:.1} | {:.2} | {:.1} | {:.0} | {:.0} | {:.0} + {:.0} |",
                variant.name(),
                r.bytes as f64 / r.messages as f64,
                r.raw_bytes as f64 / r.bytes as f64,
                r.warmup_bytes as f64 / streams_messages as f64,
                r.encode_ns,
                r.decode_ns,
                r.sender_memory as f64 / 1024.0,
                r.receiver_memory as f64 / 1024.0,
            );
            if let Some(out) = json_out.as_mut() {
                writeln!(
                    out,
                    r#"{{"family":"{}","variant":"{}","level":{level},"streams":{streams},"messages":{},"raw_bytes":{},"bytes":{},"warmup_raw":{},"warmup_bytes":{},"encode_ns":{:.1},"decode_ns":{:.1},"sender_memory":{},"receiver_memory":{}}}"#,
                    r.family,
                    variant.name(),
                    r.messages,
                    r.raw_bytes,
                    r.bytes,
                    r.warmup_raw,
                    r.warmup_bytes,
                    r.encode_ns,
                    r.decode_ns,
                    r.sender_memory,
                    r.receiver_memory
                )
                .expect("write json");
            }
        }
        println!();
    }
}
