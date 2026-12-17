//! The field codec: a lossless transform of serialized protobuf messages that encodes each field
//! against the earlier messages of the same stream.
//!
//! Both sides know the schema (here as [`Schema`], in a real runtime generated from the `.proto`),
//! so nothing about the plan travels on the wire:
//!
//! - **Shapes.** A message's sequence of tags (field number and wire type, in order, repeats
//!   included) is its shape. Each message type keeps a table of recent shapes, so a message whose
//!   shape was seen before spends one byte on all its tags.
//! - **Per-field state.** Every field of every message type is a slot that remembers its previous
//!   value: integers encode raw, as a delta, or as a delta of deltas; doubles and floats raw, XORed
//!   with the previous value, or as a delta of decimal integers (`101.25` with 2 decimals is
//!   `10125`); strings and bytes as an index into a table of the slot's recent values, or literally.
//! - **Backward adaptation.** Each slot picks its encoding from the cost every candidate would have
//!   had on the slot's earlier values, which the receiver knows too after decoding them, so the
//!   choice is never sent.
//!
//! The output keeps every value whole and byte-aligned, so a zstd context behind it still finds
//! repeated text. Messages that are not canonical protobuf (overlong varints, groups) travel as
//! they are, escaped by one byte.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::rc::Rc;

use crate::varint::{len, read, read_canonical, unzigzag, write, zigzag};

/// How a field is encoded, from its protobuf type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// int32, int64, uint32, uint64, bool, enum.
    Varint,
    /// sint32, sint64.
    SVarint,
    Double,
    Float,
    /// string, bytes.
    Bytes,
    /// A message, including map entries: the index of its type in the schema.
    Message(usize),
}

/// Message types; type 0 is the stream's message.
pub struct Schema {
    pub types: Vec<Vec<(u32, Kind)>>,
}

/// Recent shapes kept per message type.
const SHAPES: usize = 64;
/// Recent values kept per string or bytes field.
const RING: usize = 256;
/// Longer values are never kept: they rarely repeat whole, and zstd finds their repeated parts.
const MAX_INTERN: usize = 64;
/// Decimal exponents a double may be scaled by.
const MAX_EXP: usize = 9;
/// How many values a float slot skips looking for a decimal exponent after a search failed.
const EXP_BACKOFF: u8 = 16;
const MAX_DEPTH: usize = 32;
/// A string or bytes field whose last this many values all missed its table stops storing them.
const NO_STORE_AFTER: u32 = 64;
/// While a field is not storing, the sender keeps checking its own table over windows of this
/// many values, and resumes storing when at least `RESUME_HITS` of them would have hit.
const SHADOW_WINDOW: u32 = 256;
const RESUME_HITS: u32 = 8;

const POW10: [f64; MAX_EXP + 1] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];

// ---------------------------------------------------------------------------------------------
// Hashing
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Fx(u64);

impl Fx {
    #[inline]
    fn add(&mut self, x: u64) {
        self.0 = (self.0.rotate_left(5) ^ x).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

impl Hasher for Fx {
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for chunk in &mut chunks {
            self.add(u64::from_le_bytes(chunk.try_into().unwrap()));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            let mut b = [0u8; 8];
            b[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(b));
        }
    }
    fn write_u64(&mut self, x: u64) {
        self.add(x);
    }
    fn write_usize(&mut self, x: usize) {
        self.add(x as u64);
    }
    fn finish(&self) -> u64 {
        self.0
    }
}

type FxMap<K, V> = HashMap<K, V, BuildHasherDefault<Fx>>;

// ---------------------------------------------------------------------------------------------
// Candidate selection
// ---------------------------------------------------------------------------------------------

/// Decaying costs of up to three candidate encodings, in eighths of a byte.
#[derive(Clone, Copy, Default)]
struct Costs([u32; 3]);

impl Costs {
    #[inline]
    fn best(&self) -> usize {
        let c = self.0;
        if c[1] < c[0] {
            if c[2] < c[1] { 2 } else { 1 }
        } else if c[2] < c[0] {
            2
        } else {
            0
        }
    }

    #[inline]
    fn update(&mut self, lens: [usize; 3]) {
        for (cost, len) in self.0.iter_mut().zip(lens) {
            *cost = *cost - (*cost >> 3) + (len as u32) * 8;
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Slots
// ---------------------------------------------------------------------------------------------

/// How much cheaper, in the units of [`Costs`], a candidate must have been than the announced
/// encoding before the sender announces a switch to it: about half a byte per value.
const SWITCH_MARGIN: u32 = 32;

/// The candidate the sender should announce instead of `announced`, if one has been clearly
/// cheaper.
#[inline]
fn switch(costs: &Costs, announced: usize) -> Option<usize> {
    let best = costs.best();
    (best != announced && costs.0[best] + SWITCH_MARGIN < costs.0[announced]).then_some(best)
}

#[derive(Default)]
struct IntSlot {
    prev: u64,
    prev_delta: u64,
    /// The sender's costs of the candidates.
    costs: Costs,
    /// The announced encoding: raw, delta or delta of deltas.
    mode: usize,
}

impl IntSlot {
    #[inline]
    fn candidates(&self, wire: u64, signed: bool) -> (u64, u64, [u64; 3]) {
        let value = if signed { unzigzag(wire) as u64 } else { wire };
        let delta = value.wrapping_sub(self.prev);
        let delta2 = delta.wrapping_sub(self.prev_delta);
        (
            value,
            delta,
            [wire, zigzag(delta as i64), zigzag(delta2 as i64)],
        )
    }

    fn encode(&mut self, wire: u64, signed: bool, out: &mut Vec<u8>) {
        let (value, delta, codes) = self.candidates(wire, signed);
        write(out, codes[self.mode]);
        self.costs.update(codes.map(len));
        self.prev = value;
        self.prev_delta = delta;
    }

    #[cfg_attr(feature = "profile", inline(never))]
    /// Decodes with the announced encoding: the receiver keeps no costs.
    fn decode(&mut self, signed: bool, input: &mut &[u8]) -> Option<u64> {
        let code = read(input)?;
        let value = match self.mode {
            0 => {
                if signed {
                    unzigzag(code) as u64
                } else {
                    code
                }
            }
            1 => self.prev.wrapping_add(unzigzag(code) as u64),
            _ => self
                .prev
                .wrapping_add(self.prev_delta)
                .wrapping_add(unzigzag(code) as u64),
        };
        self.prev_delta = value.wrapping_sub(self.prev);
        self.prev = value;
        Some(if signed { zigzag(value as i64) } else { value })
    }

    /// The sender's announcement, if the slot should switch encodings.
    fn propose(&mut self) -> Option<u8> {
        let mode = switch(&self.costs, self.mode)?;
        self.mode = mode;
        Some(mode as u8)
    }

    fn apply(&mut self, code: u8) -> Option<()> {
        (code <= 2).then(|| self.mode = usize::from(code))
    }
}

/// A double (width 8) or float (width 4) field.
struct FloatSlot {
    width: usize,
    prev: u64,
    /// The sender's view of the candidates: the decimal exponent it would use, `prev` as a
    /// decimal integer at it, and the candidates' costs.
    exp: usize,
    prev_n: Option<i64>,
    backoff: u8,
    costs: Costs,
    /// The announced encoding (raw, XOR or decimal), its decimal exponent, and `prev` as a
    /// decimal integer at that exponent, which both sides keep while the encoding is decimal.
    mode: usize,
    plan_exp: usize,
    plan_n: Option<i64>,
}

impl FloatSlot {
    fn new(width: usize) -> Self {
        Self {
            width,
            prev: 0,
            exp: 0,
            prev_n: Some(0),
            backoff: 0,
            costs: Costs::default(),
            mode: 0,
            plan_exp: 0,
            plan_n: Some(0),
        }
    }

    /// The decimal integer `bits` is at exponent `exp`, if scaling it back gives exactly `bits`.
    #[inline]
    fn exact(width: usize, bits: u64, exp: usize) -> Option<i64> {
        let p = POW10[exp];
        let v = if width == 8 {
            f64::from_bits(bits)
        } else {
            f64::from(f32::from_bits(bits as u32))
        };
        if !v.is_finite() {
            return None;
        }
        let n = (v * p).round();
        if n.abs() >= 9_007_199_254_740_992.0 {
            return None;
        }
        (Self::unscale(width, n as i64, exp) == bits).then_some(n as i64)
    }

    #[inline]
    fn unscale(width: usize, n: i64, exp: usize) -> u64 {
        let v = n as f64 / POW10[exp];
        if width == 8 {
            v.to_bits()
        } else {
            u64::from((v as f32).to_bits())
        }
    }

    /// The decimal code of `n` after `prev`: an even zigzag delta, or 1 to escape the raw value.
    #[inline]
    fn decimal_code(n: Option<i64>, prev: Option<i64>) -> u64 {
        n.map_or(1, |n| zigzag(n.wrapping_sub(prev.unwrap_or(0))) << 1)
    }

    #[inline]
    fn xor_parts(&self, bits: u64) -> (u64, usize, usize) {
        let x = bits ^ self.prev;
        if x == 0 {
            return (0, self.width, 0);
        }
        let lead = if self.width == 8 {
            x.leading_zeros() as usize / 8
        } else {
            (x as u32).leading_zeros() as usize / 8
        };
        let trail = x.trailing_zeros() as usize / 8;
        (x, lead, trail)
    }

    fn encode(&mut self, bits: u64, out: &mut Vec<u8>) {
        let (x, lead, trail) = self.xor_parts(bits);
        let mid = self.width - lead - trail;
        let n = Self::exact(self.width, bits, self.exp);
        let decimal = Self::decimal_code(n, self.prev_n);
        match self.mode {
            0 => out.extend_from_slice(&bits.to_le_bytes()[..self.width]),
            1 => {
                out.push(((lead << 4) | trail) as u8);
                out.extend_from_slice(&(x >> (trail * 8)).to_be_bytes()[8 - mid..]);
            }
            _ => {
                let plan_n = if self.plan_exp == self.exp {
                    n
                } else {
                    Self::exact(self.width, bits, self.plan_exp)
                };
                let code = Self::decimal_code(plan_n, self.plan_n);
                write(out, code);
                if code == 1 {
                    out.extend_from_slice(&bits.to_le_bytes()[..self.width]);
                }
                self.plan_n = plan_n;
            }
        }

        // The sender's bookkeeping, which the receiver skips.
        let decimal_len = if decimal == 1 {
            1 + self.width
        } else {
            len(decimal)
        };
        self.costs.update([self.width, 1 + mid, decimal_len]);
        self.prev_n = n;
        if n.is_none() {
            if self.backoff > 0 {
                self.backoff -= 1;
            } else if let Some((exp, n)) =
                (0..=MAX_EXP).find_map(|e| Some((e, Self::exact(self.width, bits, e)?)))
            {
                self.exp = exp;
                self.prev_n = Some(n);
            } else {
                self.backoff = EXP_BACKOFF;
            }
        }
        self.prev = bits;
    }

    #[cfg_attr(feature = "profile", inline(never))]
    /// Decodes with the announced encoding: the receiver keeps no costs and never searches
    /// for an exponent.
    fn decode(&mut self, input: &mut &[u8]) -> Option<u64> {
        let bits = match self.mode {
            0 => take_le(input, self.width)?,
            1 => {
                let (&ctrl, rest) = input.split_first()?;
                *input = rest;
                let (lead, trail) = (usize::from(ctrl >> 4), usize::from(ctrl & 0xf));
                let mid = self.width.checked_sub(lead + trail)?;
                let (bytes, rest) = input.split_at_checked(mid)?;
                *input = rest;
                let m = bytes.iter().fold(0u64, |acc, &b| (acc << 8) | u64::from(b));
                let x = if mid == 0 { 0 } else { m << (trail * 8) };
                self.prev ^ x
            }
            _ => {
                let code = read(input)?;
                if code == 1 {
                    self.plan_n = None;
                    take_le(input, self.width)?
                } else {
                    let n = self.plan_n.unwrap_or(0).wrapping_add(unzigzag(code >> 1));
                    self.plan_n = Some(n);
                    Self::unscale(self.width, n, self.plan_exp)
                }
            }
        };
        self.prev = bits;
        Some(bits)
    }

    /// The sender's announcement, if the slot should switch encodings or decimal exponents:
    /// the encoding in the low two bits, the exponent above them.
    fn propose(&mut self) -> Option<u8> {
        let mode = switch(&self.costs, self.mode).unwrap_or(self.mode);
        let exp = if mode == 2 { self.exp } else { self.plan_exp };
        if (mode, exp) == (self.mode, self.plan_exp) {
            return None;
        }
        let code = (mode | exp << 2) as u8;
        self.apply(code);
        Some(code)
    }

    /// Switches to an announced encoding, on both sides, before the message's fields.
    fn apply(&mut self, code: u8) -> Option<()> {
        let (mode, exp) = (usize::from(code & 3), usize::from(code >> 2));
        if mode > 2 || exp > MAX_EXP {
            return None;
        }
        self.mode = mode;
        self.plan_exp = exp;
        if mode == 2 {
            self.plan_n = Self::exact(self.width, self.prev, exp);
        }
        Some(())
    }
}

fn take_le(input: &mut &[u8], width: usize) -> Option<u64> {
    let (bytes, rest) = input.split_at_checked(width)?;
    *input = rest;
    let mut b = [0u8; 8];
    b[..width].copy_from_slice(bytes);
    Some(u64::from_le_bytes(b))
}

/// A string or bytes field: a ring of its recent values, referred to by position.
///
/// A field whose values never repeat (random IDs) stops storing them, by an announcement, so
/// neither side pays to keep or look them up. The sender keeps its own table up meanwhile, to see
/// whether storing would pay again; when it would, both sides start again from an empty table.
struct BytesSlot {
    ring: Vec<Vec<u8>>,
    next: usize,
    /// The encoder's index of the ring, by hash.
    index: FxMap<u64, u16>,
    /// The announced encoding: 0 stores values, 1 sends every value literally.
    mode: usize,
    /// The sender's count of consecutive misses while storing.
    misses: u32,
    /// The sender's count of values, and of would-be hits, in the current window while not
    /// storing.
    seen: u32,
    shadow_hits: u32,
}

fn bytes_hash(value: &[u8]) -> u64 {
    let mut h = Fx::default();
    h.write(value);
    h.add(value.len() as u64);
    h.finish()
}

impl BytesSlot {
    fn new() -> Self {
        Self {
            ring: Vec::new(),
            next: 0,
            index: FxMap::default(),
            mode: 0,
            misses: 0,
            seen: 0,
            shadow_hits: 0,
        }
    }

    fn clear(&mut self) {
        self.ring.clear();
        self.next = 0;
        self.index.clear();
    }

    /// The sender's announcement, if the field should stop or resume storing its values.
    fn propose(&mut self) -> Option<u8> {
        match self.mode {
            0 if self.misses >= NO_STORE_AFTER => {
                self.mode = 1;
                self.seen = 0;
                self.shadow_hits = 0;
                Some(1)
            }
            1 if self.seen >= SHADOW_WINDOW => {
                let resume = self.shadow_hits >= RESUME_HITS;
                self.seen = 0;
                self.shadow_hits = 0;
                if !resume {
                    return None;
                }
                self.mode = 0;
                self.misses = 0;
                self.clear();
                Some(0)
            }
            _ => None,
        }
    }

    fn apply(&mut self, code: u8) -> Option<()> {
        match code {
            0 => {
                self.mode = 0;
                self.clear();
            }
            1 => self.mode = 1,
            _ => return None,
        }
        Some(())
    }

    #[cfg_attr(feature = "profile", inline(never))]
    /// Keeps `value`; the encoder also indexes it under `hash`.
    fn insert(&mut self, value: &[u8], hash: Option<u64>) {
        let pos = self.next;
        self.next = (self.next + 1) % RING;
        if self.ring.len() < RING {
            self.ring.push(value.to_vec());
        } else {
            if hash.is_some() {
                let old = bytes_hash(&self.ring[pos]);
                if self.index.get(&old) == Some(&(pos as u16)) {
                    self.index.remove(&old);
                }
            }
            self.ring[pos].clear();
            self.ring[pos].extend_from_slice(value);
        }
        if let Some(hash) = hash {
            self.index.insert(hash, pos as u16);
        }
    }

    fn encode(&mut self, value: &[u8], out: &mut Vec<u8>) {
        let hash = (value.len() <= MAX_INTERN).then(|| bytes_hash(value));
        let hit = hash.and_then(|hash| {
            let pos = *self.index.get(&hash)?;
            (self.ring[usize::from(pos)] == value).then_some(pos)
        });
        if self.mode == 0 {
            if let Some(pos) = hit {
                self.misses = 0;
                write(out, u64::from(pos) << 1);
                return;
            }
            self.misses = self.misses.saturating_add(1);
        } else {
            self.seen += 1;
            self.shadow_hits += u32::from(hit.is_some());
        }
        write(out, ((value.len() as u64) << 1) | 1);
        out.extend_from_slice(value);
        if hash.is_some() && hit.is_none() {
            self.insert(value, hash);
        }
    }

    #[cfg_attr(feature = "profile", inline(never))]
    /// Appends the value, length-prefixed, to `out`.
    fn decode(&mut self, input: &mut &[u8], out: &mut Vec<u8>) -> Option<()> {
        let code = read(input)?;
        if code & 1 == 1 {
            let n = usize::try_from(code >> 1).ok()?;
            let (value, rest) = input.split_at_checked(n)?;
            *input = rest;
            write(out, n as u64);
            out.extend_from_slice(value);
            if self.mode == 0 && n <= MAX_INTERN {
                self.insert(value, None);
            }
        } else {
            if self.mode != 0 {
                return None;
            }
            let value = self.ring.get(usize::try_from(code >> 1).ok()?)?;
            write(out, value.len() as u64);
            out.extend_from_slice(value);
        }
        Some(())
    }

    fn memory(&self) -> usize {
        let ring: usize = self.ring.iter().map(|v| v.capacity() + 24).sum();
        let index = self.index.capacity() * 11;
        ring + index
    }
}

enum Slot {
    Int(IntSlot),
    Float(FloatSlot),
    Bytes(BytesSlot),
    None,
}

/// A message type's recent shapes.
struct Shapes {
    /// The encoder's shapes, and its index of them by hash.
    ring: Vec<Vec<u64>>,
    index: FxMap<u64, u16>,
    /// The decoder's shapes, as programs.
    programs: Vec<Rc<[Step]>>,
    next: usize,
}

/// How the decoder handles one field of a shape, worked out once when the shape arrives: the
/// tag's bytes to write back, and the field's slot, nested type, or wire type.
#[derive(Clone, Copy)]
struct Step {
    tag: [u8; 10],
    tag_len: u8,
    op: Op,
}

#[derive(Clone, Copy)]
enum Op {
    /// A field with a slot; for an integer, whether it is a sint.
    Slot(usize, bool),
    Message(usize),
    /// A field the schema does not have with this wire type.
    Generic(u8),
}

fn shape_hash(tags: impl Iterator<Item = u64>) -> u64 {
    let mut h = Fx::default();
    for tag in tags {
        h.add(tag);
    }
    h.finish()
}

impl Shapes {
    fn insert_program(&mut self, program: Rc<[Step]>) {
        let pos = self.next;
        self.next = (self.next + 1) % SHAPES;
        if self.programs.len() < SHAPES {
            self.programs.push(program);
        } else {
            self.programs[pos] = program;
        }
    }

    fn insert(&mut self, tags: &[u64], hash: u64, encoder: bool) {
        let pos = self.next;
        self.next = (self.next + 1) % SHAPES;
        if self.ring.len() < SHAPES {
            self.ring.push(tags.to_vec());
        } else {
            if encoder {
                let old = shape_hash(self.ring[pos].iter().copied());
                if self.index.get(&old) == Some(&(pos as u16)) {
                    self.index.remove(&old);
                }
            }
            self.ring[pos].clear();
            self.ring[pos].extend_from_slice(tags);
        }
        if encoder {
            self.index.insert(hash, pos as u16);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------------------------

/// A parsed field: its tag, and its varint or fixed value or its bytes' span; for a message, the
/// range of its own fields in the arena.
#[derive(Clone, Copy)]
struct Node {
    tag: u64,
    value: u64,
    start: u32,
    end: u32,
    first: u32,
    last: u32,
}

/// One side of one stream: the schema, and what the stream's earlier messages left behind.
pub struct State {
    /// By type, then field number: the field's kind and slot.
    fields: Vec<Vec<Option<(Kind, usize)>>>,
    slots: Vec<Slot>,
    shapes: Vec<Shapes>,
    nodes: Vec<Node>,
    tags: Vec<Vec<u64>>,
    /// The sender's announcements for the next message.
    updates: Vec<u8>,
}

impl State {
    pub fn new(schema: &Schema) -> Self {
        let mut slots = Vec::new();
        let fields = schema
            .types
            .iter()
            .map(|fields| {
                let max = fields.iter().map(|(n, _)| *n).max().unwrap_or(0) as usize;
                let mut by_number = vec![None; max + 1];
                for &(number, kind) in fields {
                    by_number[number as usize] = Some((kind, slots.len()));
                    slots.push(match kind {
                        Kind::Varint | Kind::SVarint => Slot::Int(IntSlot::default()),
                        Kind::Double => Slot::Float(FloatSlot::new(8)),
                        Kind::Float => Slot::Float(FloatSlot::new(4)),
                        Kind::Bytes => Slot::Bytes(BytesSlot::new()),
                        Kind::Message(_) => Slot::None,
                    });
                }
                by_number
            })
            .collect();
        let shapes = schema
            .types
            .iter()
            .map(|_| Shapes {
                ring: Vec::new(),
                index: FxMap::default(),
                programs: Vec::new(),
                next: 0,
            })
            .collect();
        Self {
            fields,
            slots,
            shapes,
            nodes: Vec::new(),
            tags: vec![Vec::new(); MAX_DEPTH + 1],
            updates: Vec::new(),
        }
    }

    /// The field's kind and slot, if the schema has it with a matching wire type.
    #[inline]
    fn field(&self, ty: usize, tag: u64) -> Option<(Kind, usize)> {
        let (kind, slot) = (*self.fields[ty].get(usize::try_from(tag >> 3).ok()?)?)?;
        let matches = match kind {
            Kind::Varint | Kind::SVarint => tag & 7 == 0,
            Kind::Double => tag & 7 == 1,
            Kind::Float => tag & 7 == 5,
            Kind::Bytes | Kind::Message(_) => tag & 7 == 2,
        };
        matches.then_some((kind, slot))
    }

    /// The memory the state holds, roughly.
    pub fn memory(&self) -> usize {
        let slots: usize = self
            .slots
            .iter()
            .map(|slot| match slot {
                Slot::Bytes(b) => b.memory() + 64,
                _ => 32,
            })
            .sum();
        let shapes: usize = self
            .shapes
            .iter()
            .map(|s| {
                s.ring.iter().map(|r| r.capacity() * 8 + 24).sum::<usize>() + s.index.len() * 16
            })
            .sum();
        slots + shapes
    }

    // -----------------------------------------------------------------------------------------
    // Encoding
    // -----------------------------------------------------------------------------------------

    /// Parses the fields of a message of type `ty` in `buf[start..end]` into the arena, and then
    /// its nested messages, so each message's fields are contiguous.
    fn parse(
        &mut self,
        ty: usize,
        buf: &[u8],
        start: usize,
        end: usize,
        depth: usize,
    ) -> Option<(u32, u32)> {
        if depth > MAX_DEPTH {
            return None;
        }
        let first = self.nodes.len();
        let mut input = &buf[start..end];
        while !input.is_empty() {
            let tag = read_canonical(&mut input)?;
            if tag >> 3 == 0 {
                return None;
            }
            let mut node = Node {
                tag,
                value: 0,
                start: 0,
                end: 0,
                first: 0,
                last: 0,
            };
            match tag & 7 {
                0 => node.value = read_canonical(&mut input)?,
                1 => node.value = take_le(&mut input, 8)?,
                5 => node.value = take_le(&mut input, 4)?,
                2 => {
                    let n = usize::try_from(read_canonical(&mut input)?).ok()?;
                    if n > input.len() {
                        return None;
                    }
                    let offset = end - input.len();
                    node.start = offset as u32;
                    node.end = (offset + n) as u32;
                    input = &input[n..];
                }
                _ => return None,
            }
            self.nodes.push(node);
        }
        let last = self.nodes.len();
        for i in first..last {
            let node = self.nodes[i];
            if let Some((Kind::Message(child), _)) = self.field(ty, node.tag) {
                let (f, l) = self.parse(
                    child,
                    buf,
                    node.start as usize,
                    node.end as usize,
                    depth + 1,
                )?;
                self.nodes[i].first = f;
                self.nodes[i].last = l;
            }
        }
        Some((first as u32, last as u32))
    }

    /// Collects the slots whose encoding should change from this message on, as a count and
    /// then each slot's index and announcement.
    fn announce(&mut self) -> Vec<u8> {
        let mut updates = std::mem::take(&mut self.updates);
        updates.clear();
        let mut entries = Vec::new();
        for (i, slot) in self.slots.iter_mut().enumerate() {
            let code = match slot {
                Slot::Int(s) => s.propose(),
                Slot::Float(s) => s.propose(),
                Slot::Bytes(s) => s.propose(),
                Slot::None => None,
            };
            if let Some(code) = code {
                entries.push((i, code));
            }
        }
        if !entries.is_empty() {
            write(&mut updates, entries.len() as u64);
            for (i, code) in entries {
                write(&mut updates, i as u64);
                updates.push(code);
            }
        }
        updates
    }

    #[cfg_attr(feature = "profile", inline(never))]
    fn apply(&mut self, input: &mut &[u8]) -> Option<()> {
        let n = read(input)?;
        for _ in 0..n {
            let slot = usize::try_from(read(input)?).ok()?;
            let (&code, rest) = input.split_first()?;
            *input = rest;
            match self.slots.get_mut(slot)? {
                Slot::Int(s) => s.apply(code)?,
                Slot::Float(s) => s.apply(code)?,
                Slot::Bytes(s) => s.apply(code)?,
                Slot::None => return None,
            }
        }
        Some(())
    }

    /// Encodes `message` onto `out`.
    pub fn encode(&mut self, message: &[u8], out: &mut Vec<u8>) {
        self.nodes.clear();
        match self.parse(0, message, 0, message.len(), 0) {
            Some((first, last)) => {
                let updates = self.announce();
                self.encode_message(0, message, first, last, out, Some(&updates));
                self.updates = updates;
            }
            None => {
                out.push(0);
                out.extend_from_slice(message);
            }
        }
    }

    /// Encodes a message's shape and fields; the stream's message (`top`) also carries the
    /// announcements, flagged in the low bit of its shape reference.
    fn encode_message(
        &mut self,
        ty: usize,
        buf: &[u8],
        first: u32,
        last: u32,
        out: &mut Vec<u8>,
        top: Option<&[u8]>,
    ) {
        let range = first as usize..last as usize;
        let hash = shape_hash(self.nodes[range.clone()].iter().map(|n| n.tag));
        let shapes = &mut self.shapes[ty];
        let known = shapes.index.get(&hash).copied().filter(|&pos| {
            let shape = &shapes.ring[usize::from(pos)];
            shape.len() == range.len()
                && shape
                    .iter()
                    .zip(&self.nodes[range.clone()])
                    .all(|(t, n)| *t == n.tag)
        });
        let flag = |reference: u64| match top {
            Some(updates) => (reference << 1) | u64::from(!updates.is_empty()),
            None => reference,
        };
        match known {
            Some(pos) => write(out, flag(u64::from(pos) + 2)),
            None => {
                write(out, flag(1));
                write(out, range.len() as u64);
                let tags = &mut self.tags[0];
                tags.clear();
                for node in &self.nodes[range.clone()] {
                    write(out, node.tag);
                    tags.push(node.tag);
                }
                let tags = std::mem::take(&mut self.tags[0]);
                self.shapes[ty].insert(&tags, hash, true);
                self.tags[0] = tags;
            }
        }
        if let Some(updates) = top {
            out.extend_from_slice(updates);
        }
        for i in range {
            let node = self.nodes[i];
            match self.field(ty, node.tag) {
                Some((Kind::Message(child), _)) => {
                    self.encode_message(child, buf, node.first, node.last, out, None);
                }
                Some((kind, slot)) => match &mut self.slots[slot] {
                    Slot::Int(s) => s.encode(node.value, kind == Kind::SVarint, out),
                    Slot::Float(s) => s.encode(node.value, out),
                    Slot::Bytes(s) => s.encode(&buf[node.start as usize..node.end as usize], out),
                    Slot::None => unreachable!(),
                },
                None => encode_generic(&node, buf, out),
            }
        }
    }

    // -----------------------------------------------------------------------------------------
    // Decoding
    // -----------------------------------------------------------------------------------------

    /// Decodes one message from `payload` onto `out`.
    pub fn decode(&mut self, payload: &[u8], out: &mut Vec<u8>) -> Option<()> {
        let mut input = payload;
        if input.first() == Some(&0) {
            out.extend_from_slice(&input[1..]);
            return Some(());
        }
        self.decode_message(0, &mut input, out, 0)?;
        input.is_empty().then_some(())
    }

    /// The decoder's program for a new shape of type `ty`.
    fn program(&self, ty: usize, tags: &[u64]) -> Rc<[Step]> {
        tags.iter()
            .map(|&tag| {
                let (bytes, n) = crate::varint::to_array(tag);
                let op = match self.field(ty, tag) {
                    Some((Kind::Message(child), _)) => Op::Message(child),
                    Some((kind, slot)) => Op::Slot(slot, kind == Kind::SVarint),
                    None => Op::Generic((tag & 7) as u8),
                };
                Step {
                    tag: bytes,
                    tag_len: n as u8,
                    op,
                }
            })
            .collect()
    }

    /// Reads a message's shape reference and returns its program.
    #[cfg_attr(feature = "profile", inline(never))]
    fn read_shape(&mut self, ty: usize, reference: u64, input: &mut &[u8]) -> Option<Rc<[Step]>> {
        match reference {
            0 => None,
            1 => {
                let n = usize::try_from(read(input)?).ok()?;
                if n > input.len() {
                    return None;
                }
                let mut tags = std::mem::take(&mut self.tags[0]);
                tags.clear();
                for _ in 0..n {
                    tags.push(read(input)?);
                }
                let program = self.program(ty, &tags);
                self.tags[0] = tags;
                self.shapes[ty].insert_program(Rc::clone(&program));
                Some(program)
            }
            pos => self.shapes[ty]
                .programs
                .get(usize::try_from(pos - 2).ok()?)
                .cloned(),
        }
    }

    /// Decodes a nested message in place behind a one-byte length, which is widened in the rare
    /// case the message turns out to be 128 bytes or longer.
    #[cfg_attr(feature = "profile", inline(never))]
    fn decode_nested(
        &mut self,
        ty: usize,
        input: &mut &[u8],
        out: &mut Vec<u8>,
        depth: usize,
    ) -> Option<()> {
        let start = out.len();
        out.push(0);
        self.decode_message(ty, input, out, depth + 1)?;
        let n = out.len() - start - 1;
        if n < 0x80 {
            out[start] = n as u8;
        } else {
            let (bytes, len) = crate::varint::to_array(n as u64);
            out.splice(start..=start, bytes[..len].iter().copied());
        }
        Some(())
    }

    fn decode_message(
        &mut self,
        ty: usize,
        input: &mut &[u8],
        out: &mut Vec<u8>,
        depth: usize,
    ) -> Option<()> {
        if depth > MAX_DEPTH {
            return None;
        }
        let mut reference = read(input)?;
        let updates = depth == 0 && reference & 1 == 1;
        if depth == 0 {
            reference >>= 1;
        }
        let program = self.read_shape(ty, reference, input)?;
        if updates {
            self.apply(input)?;
        }
        for step in program.iter() {
            out.extend_from_slice(&step.tag[..usize::from(step.tag_len)]);
            match step.op {
                Op::Message(child) => self.decode_nested(child, input, out, depth)?,
                Op::Slot(slot, signed) => match &mut self.slots[slot] {
                    Slot::Int(s) => write(out, s.decode(signed, input)?),
                    Slot::Float(s) => {
                        let bits = s.decode(input)?;
                        out.extend_from_slice(&bits.to_le_bytes()[..s.width]);
                    }
                    Slot::Bytes(s) => s.decode(input, out)?,
                    Slot::None => return None,
                },
                Op::Generic(wire) => decode_generic(u64::from(wire), input, out)?,
            }
        }
        Some(())
    }
}

fn encode_generic(node: &Node, buf: &[u8], out: &mut Vec<u8>) {
    match node.tag & 7 {
        0 => write(out, node.value),
        1 => out.extend_from_slice(&node.value.to_le_bytes()),
        5 => out.extend_from_slice(&node.value.to_le_bytes()[..4]),
        _ => {
            let bytes = &buf[node.start as usize..node.end as usize];
            write(out, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }
    }
}

#[cfg_attr(feature = "profile", inline(never))]
fn decode_generic(tag: u64, input: &mut &[u8], out: &mut Vec<u8>) -> Option<()> {
    let n = match tag & 7 {
        0 => {
            write(out, read(input)?);
            return Some(());
        }
        1 => 8,
        5 => 4,
        _ => {
            let n = usize::try_from(read(input)?).ok()?;
            write(out, n as u64);
            n
        }
    };
    let (bytes, rest) = input.split_at_checked(n)?;
    out.extend_from_slice(bytes);
    *input = rest;
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        Schema {
            types: vec![
                vec![
                    (1, Kind::Varint),
                    (2, Kind::SVarint),
                    (3, Kind::Double),
                    (4, Kind::Float),
                    (5, Kind::Bytes),
                    (6, Kind::Message(1)),
                ],
                vec![(1, Kind::Bytes), (2, Kind::Double)],
            ],
        }
    }

    fn field(out: &mut Vec<u8>, number: u64, wire: u64) {
        write(out, (number << 3) | wire);
    }

    /// Round-trips `messages` as one stream and returns the encoded sizes.
    fn round_trip(messages: &[Vec<u8>]) -> Vec<usize> {
        let schema = schema();
        let (mut sender, mut receiver) = (State::new(&schema), State::new(&schema));
        messages
            .iter()
            .map(|message| {
                let mut payload = Vec::new();
                sender.encode(message, &mut payload);
                let mut decoded = Vec::new();
                receiver.decode(&payload, &mut decoded).expect("decode");
                assert_eq!(&decoded, message);
                payload.len()
            })
            .collect()
    }

    #[test]
    fn edge_values() {
        let mut messages = Vec::new();
        for (i, v) in [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            1.5,
            1.25,
            1e300,
            123.456,
            -7.0,
            f64::MIN_POSITIVE,
        ]
        .into_iter()
        .enumerate()
        {
            let mut m = Vec::new();
            field(&mut m, 1, 0);
            write(&mut m, u64::MAX - i as u64);
            field(&mut m, 2, 0);
            write(&mut m, zigzag(-(i as i64) * 1000));
            field(&mut m, 3, 1);
            m.extend_from_slice(&v.to_le_bytes());
            field(&mut m, 4, 5);
            m.extend_from_slice(&(v as f32).to_le_bytes());
            field(&mut m, 5, 2);
            write(&mut m, i as u64 % 3);
            m.extend(std::iter::repeat_n(b'x', i % 3));
            messages.push(m);
        }
        messages.push(Vec::new());
        round_trip(&messages);
    }

    #[test]
    fn unknown_mismatched_and_nested() {
        let mut m = Vec::new();
        // Unknown field 9 of every wire type.
        field(&mut m, 9, 0);
        write(&mut m, 5);
        field(&mut m, 9, 1);
        m.extend_from_slice(&[1; 8]);
        field(&mut m, 9, 5);
        m.extend_from_slice(&[2; 4]);
        field(&mut m, 9, 2);
        write(&mut m, 3);
        m.extend_from_slice(b"abc");
        // Field 1 packed instead of a varint: a wire type mismatch.
        field(&mut m, 1, 2);
        write(&mut m, 2);
        m.extend_from_slice(&[1, 2]);
        // A nested message, twice (a repeated field), and an empty one.
        for _ in 0..2 {
            let mut nested = Vec::new();
            field(&mut nested, 1, 2);
            write(&mut nested, 2);
            nested.extend_from_slice(b"hi");
            field(&mut nested, 2, 1);
            nested.extend_from_slice(&2.5f64.to_le_bytes());
            field(&mut m, 6, 2);
            write(&mut m, nested.len() as u64);
            m.extend_from_slice(&nested);
        }
        field(&mut m, 6, 2);
        write(&mut m, 0);
        let sizes = round_trip(&[m.clone(), m.clone(), m]);
        assert!(
            sizes[2] < sizes[0],
            "a repeated message should shrink: {sizes:?}"
        );
    }

    #[test]
    fn non_canonical_is_escaped() {
        // An overlong varint, a group start and a truncated message travel as they are.
        let messages = vec![
            vec![0x08, 0x81, 0x00],
            vec![0x0b, 0x0c],
            vec![0x0a, 0x05, b'a'],
            // A nested message that is not valid protobuf.
            vec![0x32, 0x02, 0x0f, 0xff],
        ];
        let sizes = round_trip(&messages);
        for (size, message) in sizes.iter().zip(&messages) {
            assert_eq!(*size, message.len() + 1);
        }
    }

    #[test]
    fn long_nested_message() {
        // Nested messages of 127, 128 and 300 bytes: the decoder's one-byte length widens.
        let messages: Vec<Vec<u8>> = [125usize, 126, 298]
            .iter()
            .map(|&n| {
                let mut nested = Vec::new();
                field(&mut nested, 1, 2);
                write(&mut nested, n as u64);
                nested.extend(std::iter::repeat_n(b'y', n));
                let mut m = Vec::new();
                field(&mut m, 6, 2);
                write(&mut m, nested.len() as u64);
                m.extend_from_slice(&nested);
                m
            })
            .collect();
        round_trip(&messages);
    }

    #[test]
    fn stops_and_resumes_storing() {
        // 300 random values stop the field storing; then 4 values repeating resume it.
        let mut x = 1u64;
        let messages: Vec<Vec<u8>> = (0..1200u64)
            .map(|i| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let value = if i < 300 {
                    x.to_le_bytes().to_vec()
                } else {
                    (i % 4).to_le_bytes().to_vec()
                };
                let mut m = Vec::new();
                field(&mut m, 5, 2);
                write(&mut m, value.len() as u64);
                m.extend_from_slice(&value);
                m
            })
            .collect();
        let sizes = round_trip(&messages);
        // Literal 8-byte values: shape, length and 8 bytes.
        assert_eq!(sizes[299], 10, "{:?}", &sizes[290..300]);
        // Stored again: shape and a reference.
        assert_eq!(sizes[1199], 2, "{:?}", &sizes[1190..]);
    }

    #[test]
    fn decimals_and_deltas_shrink() {
        let messages: Vec<Vec<u8>> = (0..100)
            .map(|i| {
                let mut m = Vec::new();
                field(&mut m, 1, 0);
                write(&mut m, 1_790_000_000_000 + i * 1000);
                field(&mut m, 3, 1);
                m.extend_from_slice(&((10_000 + i as i64 * 3) as f64 / 100.0).to_le_bytes());
                m
            })
            .collect();
        let sizes = round_trip(&messages);
        // A shape reference, a delta of deltas of 0 and a decimal delta of 3.
        assert_eq!(sizes[99], 3, "{sizes:?}");
    }
}
