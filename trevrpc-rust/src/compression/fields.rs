//! Field compression: `FIELD_MESSAGE` payloads, which encode a serialized protobuf message field
//! by field against the earlier messages of its direction of a call.
//!
//! The format is the wire spec's (Protocol and Wire Format, "Field Compression"); this module is
//! its reference. A payload is the message's layout (its tags and their kinds, or a reference to
//! a layout sent before) and then each field's value, encoded by the field's slot: integers raw
//! or as deltas, doubles and floats raw, combined by XOR with the previous value or as decimal deltas,
//! strings, bytes and nested messages literally or as references to the slot's stored values.
//!
//! The receiver needs no schema: layouts say what kind each field is, and slots and nested types
//! are numbered in the order layouts introduce them. It keeps no statistics either: the sender
//! decides each slot's encoding and announces changes at the start of a message. How it decides
//! is its own business, so the heuristics of [`FieldEncoder`] are not part of the format.
//!
//! This module uses only `std`, so the benchmark in `bench/compression/fieldcodec` can include it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

// ---------------------------------------------------------------------------------------------
// Limits, fixed by the format
// ---------------------------------------------------------------------------------------------

/// Nested message types a direction may introduce, the stream's message type included.
pub const MAX_TYPES: usize = 64;
/// Slots a direction may introduce.
pub const MAX_SLOTS: usize = 256;
/// Layouts a direction keeps; a new one replaces the oldest.
pub const LAYOUTS: usize = 32;
/// Fields one layout may have.
pub const MAX_LAYOUT_FIELDS: usize = 128;
/// How deeply messages may nest, the stream's message being depth 0.
pub const MAX_DEPTH: usize = 32;
/// Values a storing slot keeps; a new value replaces the oldest ones it needs room for.
pub const MAX_TABLE_ENTRIES: usize = 128;
/// The total size of the values a storing slot keeps.
pub const MAX_TABLE_BYTES: usize = 4096;
/// The longest string or bytes value a slot stores.
pub const MAX_STORED_BYTES: usize = 64;
/// The longest nested message a slot stores.
pub const MAX_STORED_MESSAGE: usize = 128;
/// Slots that may store values at the same time.
pub const MAX_STORING: usize = 16;
/// The largest decimal exponent of a double or float slot.
pub const MAX_EXP: u8 = 9;

/// The most memory a direction's [`FieldDecoder`] can hold, in bytes: its stored values, layouts
/// and slots at their limits, with allocation overhead.
pub const DECODER_MEMORY: usize = MAX_STORING * (MAX_TABLE_BYTES + MAX_TABLE_ENTRIES * 40)
    + LAYOUTS * (MAX_LAYOUT_FIELDS * std::mem::size_of::<Step>() + 64)
    + MAX_SLOTS * 128
    + 4096;

/// String, bytes and message slots whose would-be hits the sender tracks while they are literal,
/// in shadow tables of its own; slots beyond them only store while they start out storing.
pub const MAX_SHADOWED: usize = 32;

#[allow(dead_code, reason = "the tests hold the sender to it")]
/// The most memory a direction's [`FieldEncoder`] can hold, in bytes: what the receiver holds,
/// its shadow tables and indexes, and its own view of the layouts and slots.
pub const ENCODER_MEMORY: usize = DECODER_MEMORY
    + MAX_SHADOWED * (SHADOW_BYTES + SHADOW_ENTRIES * 64)
    + MAX_STORING * MAX_TABLE_ENTRIES * 32
    + LAYOUTS * MAX_LAYOUT_FIELDS * 24
    + MAX_SLOTS * 96;

/// What the sender counts toward what its state holds ([`FieldEncoder::held`]) for each slot, each
/// layout and each layout field, and for each stored value beyond its bytes: the table's entry and
/// the index's.
const SLOT_COST: usize = 192;
const LAYOUT_COST: usize = 96;
const LAYOUT_FIELD_COST: usize = std::mem::size_of::<Step>() + 24;
const ENTRY_COST: usize = 64;

/// What a table counts toward what the sender's state holds.
fn table_cost(table: &Table) -> usize {
    table
        .bytes
        .saturating_add(table.entries.len().saturating_mul(ENTRY_COST))
}

/// The values a shadow table keeps, and their total size: enough to see whether a slot's values
/// repeat, which is all a shadow table is for.
const SHADOW_ENTRIES: usize = 32;
const SHADOW_BYTES: usize = 1024;

const POW10: [f64; 10] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];

// ---------------------------------------------------------------------------------------------
// Varints and conversions
// ---------------------------------------------------------------------------------------------

/// `n` as a `u64`, which every `usize` fits.
#[inline]
fn wide(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// The low seven bits of `x`.
#[inline]
fn low7(x: u64) -> u8 {
    u8::try_from(x & 0x7f).unwrap_or(0)
}

/// Appends `x` as a protobuf varint.
#[inline]
fn put(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push(low7(x) | 0x80);
        x = x.wrapping_shr(7);
    }
    out.push(low7(x));
}

/// The varint bytes of `x` and their count.
#[inline]
fn varint_array(mut x: u64) -> ([u8; 10], u8) {
    let mut bytes = [0_u8; 10];
    let mut n: u8 = 0;
    for byte in &mut bytes {
        n = n.saturating_add(1);
        if x < 0x80 {
            *byte = low7(x);
            break;
        }
        *byte = low7(x) | 0x80;
        x = x.wrapping_shr(7);
    }
    (bytes, n)
}

/// How many bytes `x` takes as a varint.
#[inline]
const fn varint_len(x: u64) -> usize {
    let zeros = (x | 1).leading_zeros();
    let bits = 64_u32.saturating_sub(zeros);
    let bits = if bits > 64 { 64 } else { bits };
    #[expect(
        clippy::as_conversions,
        reason = "a u32 below 65 fits any usize, and From is not const"
    )]
    let bits = bits as usize;
    bits.div_ceil(7)
}

/// Reads a varint, accepting any encoding of up to 10 bytes whose value fits 64 bits.
#[inline]
fn get(input: &mut &[u8]) -> Option<u64> {
    let mut x = 0_u64;
    for (i, &b) in input.iter().enumerate().take(10) {
        if i == 9 && b > 1 {
            return None;
        }
        let shift = u32::try_from(i).ok()?.wrapping_mul(7);
        x |= u64::from(b & 0x7f).wrapping_shl(shift);
        if b < 0x80 {
            *input = input.get(i.wrapping_add(1)..)?;
            return Some(x);
        }
    }
    None
}

/// Reads a varint, refusing encodings longer than necessary, so writing it back reproduces it.
#[inline]
fn get_canonical(input: &mut &[u8]) -> Option<u64> {
    let before = input.len();
    let x = get(input)?;
    (before.checked_sub(input.len())? == varint_len(x)).then_some(x)
}

#[inline]
fn get_usize(input: &mut &[u8]) -> Option<usize> {
    usize::try_from(get(input)?).ok()
}

#[inline]
fn get_byte(input: &mut &[u8]) -> Option<u8> {
    let (&byte, rest) = input.split_first()?;
    *input = rest;
    Some(byte)
}

#[inline]
const fn zigzag(x: u64) -> u64 {
    let x = x.cast_signed();
    (x.wrapping_shl(1) ^ x.wrapping_shr(63)).cast_unsigned()
}

#[inline]
const fn unzigzag(x: u64) -> u64 {
    (x.wrapping_shr(1).cast_signed() ^ (x & 1).cast_signed().wrapping_neg()).cast_unsigned()
}

#[inline]
fn take<'a>(input: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (bytes, rest) = input.split_at_checked(n)?;
    *input = rest;
    Some(bytes)
}

/// Reads `width` (4 or 8) bytes as a little-endian integer.
#[inline]
fn take_le(input: &mut &[u8], width: usize) -> Option<u64> {
    let bytes = take(input, width)?;
    let mut b = [0_u8; 8];
    b.get_mut(..width)?.copy_from_slice(bytes);
    Some(u64::from_le_bytes(b))
}

/// Appends the low `width` (4 or 8) bytes of `bits`, little-endian.
#[inline]
fn put_le(out: &mut Vec<u8>, bits: u64, width: usize) {
    out.extend_from_slice(bits.to_le_bytes().get(..width).unwrap_or_default());
}

// ---------------------------------------------------------------------------------------------
// Kinds and encodings
// ---------------------------------------------------------------------------------------------

/// What a field is, which its tag's wire type and, for wire type 2, its layout entry say.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    /// Wire type 0.
    Varint,
    /// Wire type 1: a double, fixed64 or sfixed64.
    I64,
    /// Wire type 5: a float, fixed32 or sfixed32.
    I32,
    /// Wire type 2, kind 0: a string, bytes, or a packed repeated field.
    Bytes,
    /// Wire type 2, kind 1: a nested message, map entries included.
    Message,
}

impl Kind {
    const fn width(self) -> usize {
        match self {
            Self::I64 => 8,
            Self::I32 => 4,
            _ => 0,
        }
    }

    const fn code(self) -> u64 {
        match self {
            Self::Varint => 0,
            Self::I64 => 1,
            Self::I32 => 2,
            Self::Bytes => 3,
            Self::Message => 4,
        }
    }

    /// Whether slots of this kind store values.
    const fn stores(self) -> bool {
        matches!(self, Self::Bytes | Self::Message)
    }
}

/// Integer encodings.
const INT_RAW: u8 = 0;
const INT_DELTA: u8 = 1;
const INT_DELTA2: u8 = 2;
const INT_ZIGZAG_DELTA: u8 = 3;
const INT_ZIGZAG_DELTA2: u8 = 4;
/// Fixed-width encodings: raw and XOR; `FIXED_DECIMAL + e` is decimal with exponent `e`.
const FIXED_RAW: u8 = 0;
const FIXED_XOR: u8 = 1;
const FIXED_DECIMAL: u8 = 2;
/// String, bytes and nested message encodings.
const LITERAL: u8 = 0;
const STORED: u8 = 1;

/// Whether `mode` is an encoding of slots of `kind`.
const fn valid_mode(kind: Kind, mode: u8) -> bool {
    match kind {
        Kind::Varint => mode <= INT_ZIGZAG_DELTA2,
        Kind::I64 | Kind::I32 => mode <= FIXED_DECIMAL + MAX_EXP,
        Kind::Bytes | Kind::Message => mode <= STORED,
    }
}

/// `10^exp`.
#[inline]
fn pow10(exp: u8) -> f64 {
    POW10.get(usize::from(exp)).copied().unwrap_or(1.0)
}

/// The value `n / 10^exp` as a double's bits (width 8) or a float's (width 4): `n` converted to
/// binary64, divided in binary64 and, for a float, converted to binary32, all rounding to the
/// nearest, ties to even.
#[inline]
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    reason = "the format defines the value as these IEEE 754 conversions"
)]
fn unscale(width: usize, n: i64, exp: u8) -> u64 {
    let v = n as f64 / pow10(exp);
    if width == 8 {
        v.to_bits()
    } else {
        u64::from((v as f32).to_bits())
    }
}

/// The decimal integer that [`unscale`]s exactly to `bits` at `exp`, if there is one.
#[inline]
#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "n is an integer of magnitude below 2^53"
)]
fn exact(width: usize, bits: u64, exp: u8) -> Option<i64> {
    let v = if width == 8 {
        f64::from_bits(bits)
    } else {
        f64::from(f32::from_bits(u32::try_from(bits).ok()?))
    };
    if !v.is_finite() {
        return None;
    }
    let n = (v * pow10(exp)).round();
    if n.abs() >= 9_007_199_254_740_992.0 {
        return None;
    }
    let n = n as i64;
    (unscale(width, n, exp) == bits).then_some(n)
}

/// The XOR encoding of `x` at `width`: the control byte (leading zero bytes in the high nibble,
/// trailing ones in the low) and how many bytes follow it.
#[inline]
fn xor_control(x: u64, width: usize) -> (u8, usize) {
    if x == 0 {
        return (if width == 8 { 0x80 } else { 0x40 }, 0);
    }
    let lead = (x.leading_zeros() / 8)
        .saturating_sub(8_u32.saturating_sub(u32::try_from(width).unwrap_or(8)));
    let trail = x.trailing_zeros() / 8;
    let control = u8::try_from(lead.wrapping_shl(4) | trail).unwrap_or(0);
    let mid = width
        .saturating_sub(usize::try_from(lead).unwrap_or(0))
        .saturating_sub(usize::try_from(trail).unwrap_or(0));
    (control, mid)
}

// ---------------------------------------------------------------------------------------------
// State both sides keep
// ---------------------------------------------------------------------------------------------

/// Why a payload was rejected. The direction cannot continue after either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldError {
    /// The payload breaks the format.
    Invalid(&'static str),
    /// The message would be larger than the receiver allows.
    TooLarge,
}

const BAD: FieldError = FieldError::Invalid("invalid FIELD_MESSAGE payload");
const MISSING_VALUE: FieldError = FieldError::Invalid("reference to a value that does not exist");

/// One field of a layout, as the decoder handles it: the tag's bytes and the field's slot.
#[derive(Clone, Copy, Debug)]
struct Step {
    tag: [u8; 10],
    tag_len: u8,
    slot: u16,
}

impl Step {
    fn new(tag: u64, slot: u16) -> Self {
        let (bytes, len) = varint_array(tag);
        Self {
            tag: bytes,
            tag_len: len,
            slot,
        }
    }

    fn tag_bytes(&self) -> &[u8] {
        self.tag
            .get(..usize::from(self.tag_len))
            .unwrap_or_default()
    }
}

#[derive(Debug)]
struct Layout {
    ty: u16,
    steps: Box<[Step]>,
}

/// A slot's stored values, oldest first. A reference names a value by its age: 0 is the newest.
#[derive(Debug, Default)]
struct Table {
    entries: VecDeque<Box<[u8]>>,
    bytes: usize,
    /// How many values were ever stored, which numbers them from 0.
    inserted: u64,
}

impl Table {
    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.inserted = 0;
    }

    /// Stores `value`, first dropping the oldest values until it has room, each handed to
    /// `dropped` with its number.
    fn push(&mut self, value: &[u8], dropped: impl FnMut(u64, &[u8])) {
        self.push_within(value, MAX_TABLE_ENTRIES, MAX_TABLE_BYTES, dropped);
    }

    /// Stores `value` in a table of at most `entries` values and `bytes` bytes.
    fn push_within(
        &mut self,
        value: &[u8],
        entries: usize,
        bytes: usize,
        mut dropped: impl FnMut(u64, &[u8]),
    ) {
        while self.entries.len() >= entries || self.bytes.saturating_add(value.len()) > bytes {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(old.len());
            let number = self
                .inserted
                .saturating_sub(wide(self.entries.len()))
                .saturating_sub(1);
            dropped(number, &old);
        }
        self.bytes = self.bytes.saturating_add(value.len());
        self.entries.push_back(value.into());
        self.inserted = self.inserted.saturating_add(1);
    }

    /// The value of age `age`.
    fn get(&self, age: usize) -> Option<&[u8]> {
        let i = self.entries.len().checked_sub(age.checked_add(1)?)?;
        self.entries.get(i).map(|value| &**value)
    }

    /// The age of the value numbered `number`, if it is still stored.
    fn age(&self, number: u64) -> Option<usize> {
        let age = usize::try_from(self.inserted.checked_sub(number.checked_add(1)?)?).ok()?;
        (age < self.entries.len()).then_some(age)
    }

    #[allow(
        dead_code,
        reason = "the tests and bench/compression/fieldcodec measure it"
    )]
    fn memory(&self) -> usize {
        self.bytes
            .saturating_add(self.entries.len().saturating_mul(40))
    }
}

/// A slot's values, as both sides keep them.
#[derive(Debug)]
enum Value {
    Int {
        prev: u64,
        delta: u64,
        zigzag_delta: u64,
    },
    Fixed {
        prev: u64,
        /// The previous decimal integer, in a decimal encoding.
        prev_n: i64,
    },
    /// Stored strings, bytes or nested messages.
    Table(Table),
}

#[derive(Debug)]
struct Slot {
    kind: Kind,
    /// A message slot's nested type.
    child: u16,
    mode: u8,
    value: Value,
}

impl Slot {
    fn new(kind: Kind, child: u16, mode: u8) -> Self {
        let value = match kind {
            Kind::Varint => Value::Int {
                prev: 0,
                delta: 0,
                zigzag_delta: 0,
            },
            Kind::I64 | Kind::I32 => Value::Fixed { prev: 0, prev_n: 0 },
            Kind::Bytes | Kind::Message => Value::Table(Table::default()),
        };
        Self {
            kind,
            child,
            mode,
            value,
        }
    }

    fn storing(&self) -> bool {
        self.kind.stores() && self.mode == STORED
    }

    /// Whether the slot's table has no room for a value of the longest size it stores without
    /// dropping one.
    fn table_full(&self) -> bool {
        let longest = if self.kind == Kind::Bytes {
            MAX_STORED_BYTES
        } else {
            MAX_STORED_MESSAGE
        };
        match &self.value {
            Value::Table(table) => {
                table.entries.len() >= MAX_TABLE_ENTRIES
                    || table.bytes.saturating_add(longest) > MAX_TABLE_BYTES
            }
            _ => false,
        }
    }

    /// Switches to `mode`, as an announcement says, on both sides.
    fn switch(&mut self, mode: u8) {
        if mode == self.mode {
            return;
        }
        self.mode = mode;
        match &mut self.value {
            Value::Fixed { prev_n, .. } => *prev_n = 0,
            Value::Table(table) => table.clear(),
            Value::Int { .. } => {}
        }
    }
}

type FxBuild = BuildHasherDefault<Fx>;

/// The slots and layouts a direction has introduced, which both sides keep alike.
#[derive(Debug, Default)]
struct Shared {
    slots: Vec<Slot>,
    /// Each slot's key, so a layout entry finds its slot.
    keys: HashMap<(u16, u64, Kind), u16, FxBuild>,
    types: usize,
    layouts: Vec<Arc<Layout>>,
    next_layout: usize,
    storing: usize,
}

impl Shared {
    fn new() -> Self {
        Self {
            types: 1,
            ..Self::default()
        }
    }

    /// The slot of `tag` in type `ty` with `kind`, introduced if new.
    fn slot(&mut self, ty: u16, tag: u64, kind: Kind) -> Option<u16> {
        if let Some(&slot) = self.keys.get(&(ty, tag, kind)) {
            return Some(slot);
        }
        if self.slots.len() >= MAX_SLOTS {
            return None;
        }
        let child = if kind == Kind::Message {
            if self.types >= MAX_TYPES {
                return None;
            }
            self.types = self.types.saturating_add(1);
            u16::try_from(self.types.saturating_sub(1)).ok()?
        } else {
            0
        };
        let slot = u16::try_from(self.slots.len()).ok()?;
        // A new string, bytes or message slot stores its values while fewer than
        // `MAX_STORING` slots do.
        let stores = kind.stores() && self.storing < MAX_STORING;
        if stores {
            self.storing = self.storing.saturating_add(1);
        }
        self.slots
            .push(Slot::new(kind, child, if stores { STORED } else { 0 }));
        self.keys.insert((ty, tag, kind), slot);
        Some(slot)
    }

    fn push_layout(&mut self, layout: Arc<Layout>) {
        let pos = self.next_layout;
        self.next_layout = pos.saturating_add(1) % LAYOUTS;
        if let Some(old) = self.layouts.get_mut(pos) {
            *old = layout;
        } else {
            self.layouts.push(layout);
        }
    }

    /// Applies an announcement to `slot`, keeping count of the slots that store. An invalid
    /// one, including one that would make too many slots store, changes nothing.
    fn announce(&mut self, slot: usize, mode: u8) -> Option<()> {
        let s = self.slots.get_mut(slot)?;
        if !valid_mode(s.kind, mode) {
            return None;
        }
        let (was, will) = (s.storing(), s.kind.stores() && mode == STORED);
        if will && !was && self.storing >= MAX_STORING {
            return None;
        }
        s.switch(mode);
        if will && !was {
            self.storing = self.storing.saturating_add(1);
        } else if was && !will {
            self.storing = self.storing.saturating_sub(1);
        }
        Some(())
    }

    #[allow(
        dead_code,
        reason = "the tests and bench/compression/fieldcodec measure it"
    )]
    fn memory(&self) -> usize {
        let slots: usize = self
            .slots
            .iter()
            .map(|s| {
                let table = match &s.value {
                    Value::Table(t) => t.memory(),
                    _ => 0,
                };
                table.saturating_add(96)
            })
            .fold(0, usize::saturating_add);
        let layouts: usize = self
            .layouts
            .iter()
            .map(|l| {
                l.steps
                    .len()
                    .saturating_mul(std::mem::size_of::<Step>())
                    .saturating_add(64)
            })
            .fold(0, usize::saturating_add);
        slots
            .saturating_add(layouts)
            .saturating_add(self.keys.len().saturating_mul(32))
    }
}

// ---------------------------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------------------------

/// One direction's field-compression state, from its receiver's side.
#[derive(Debug)]
pub struct FieldDecoder {
    shared: Shared,
    /// A scratch list of a new layout's tags and kinds.
    entries: Vec<(u64, Kind)>,
}

impl Default for FieldDecoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Where a decoded message goes, and how large it may grow.
struct Output<'a> {
    out: &'a mut Vec<u8>,
    max: usize,
}

impl FieldDecoder {
    pub fn new() -> Self {
        Self {
            shared: Shared::new(),
            entries: Vec::new(),
        }
    }

    #[allow(
        dead_code,
        reason = "the tests and bench/compression/fieldcodec measure it"
    )]
    /// The memory the decoder holds now, roughly; it never exceeds [`DECODER_MEMORY`].
    pub fn memory(&self) -> usize {
        self.shared.memory()
    }

    /// Decodes the payload of a `FIELD_MESSAGE` onto `out`. A message that would be larger than
    /// `max_size` is rejected as soon as decoding passes that size.
    pub fn decode(
        &mut self,
        payload: &[u8],
        max_size: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), FieldError> {
        let mut input = payload;
        let max = out.len().saturating_add(max_size);
        self.message(0, &mut input, &mut Output { out, max }, 0)?;
        if input.is_empty() {
            Ok(())
        } else {
            Err(FieldError::Invalid(
                "FIELD_MESSAGE payload has bytes after its message",
            ))
        }
    }

    /// Reads a new layout of type `ty`, introducing its slots and nested types.
    fn read_layout(&mut self, ty: u16, input: &mut &[u8]) -> Result<Arc<Layout>, FieldError> {
        let count = get_usize(input).ok_or(BAD)?;
        if count > MAX_LAYOUT_FIELDS {
            return Err(FieldError::Invalid("layout has too many fields"));
        }
        self.entries.clear();
        for _ in 0..count {
            let tag = get(input).ok_or(BAD)?;
            let kind = match tag & 7 {
                0 => Kind::Varint,
                1 => Kind::I64,
                5 => Kind::I32,
                2 => match get_byte(input).ok_or(BAD)? {
                    0 => Kind::Bytes,
                    1 => Kind::Message,
                    _ => return Err(FieldError::Invalid("layout field has an unknown kind")),
                },
                _ => {
                    return Err(FieldError::Invalid(
                        "layout field has an unsupported wire type",
                    ));
                }
            };
            if tag.wrapping_shr(3) == 0 {
                return Err(FieldError::Invalid("layout field has field number 0"));
            }
            self.entries.push((tag, kind));
        }
        let mut steps = Vec::with_capacity(count);
        for &(tag, kind) in &self.entries {
            let slot = self.shared.slot(ty, tag, kind).ok_or(FieldError::Invalid(
                "layout introduces too many slots or types",
            ))?;
            steps.push(Step::new(tag, slot));
        }
        let layout = Arc::new(Layout {
            ty,
            steps: steps.into_boxed_slice(),
        });
        self.shared.push_layout(Arc::clone(&layout));
        Ok(layout)
    }

    fn announcements(&mut self, input: &mut &[u8]) -> Result<(), FieldError> {
        let count = get_usize(input).ok_or(BAD)?;
        for _ in 0..count {
            let slot = get_usize(input).ok_or(BAD)?;
            let mode = get_byte(input).ok_or(BAD)?;
            self.shared.announce(slot, mode).ok_or(FieldError::Invalid(
                "announcement names no slot, or an encoding it lacks",
            ))?;
        }
        Ok(())
    }

    fn message(
        &mut self,
        ty: u16,
        input: &mut &[u8],
        out: &mut Output<'_>,
        depth: usize,
    ) -> Result<(), FieldError> {
        if depth > MAX_DEPTH {
            return Err(FieldError::Invalid("messages nest too deeply"));
        }
        let mut reference = get(input).ok_or(BAD)?;
        let announced = depth == 0 && reference & 1 == 1;
        if depth == 0 {
            reference = reference.wrapping_shr(1);
        }
        let layout = if reference == 0 {
            self.read_layout(ty, input)?
        } else {
            let layout = usize::try_from(reference.wrapping_sub(1))
                .ok()
                .and_then(|i| self.shared.layouts.get(i))
                .ok_or(FieldError::Invalid(
                    "reference to a layout that does not exist",
                ))?;
            if layout.ty != ty {
                return Err(FieldError::Invalid("reference to a layout of another type"));
            }
            Arc::clone(layout)
        };
        if announced {
            self.announcements(input)?;
        }
        for step in &layout.steps {
            out.out.extend_from_slice(step.tag_bytes());
            self.field(usize::from(step.slot), input, out, depth)?;
            if out.out.len() > out.max {
                return Err(FieldError::TooLarge);
            }
        }
        Ok(())
    }

    fn field(
        &mut self,
        slot: usize,
        input: &mut &[u8],
        out: &mut Output<'_>,
        depth: usize,
    ) -> Result<(), FieldError> {
        let s = self.shared.slots.get_mut(slot).ok_or(BAD)?;
        let (kind, mode, child) = (s.kind, s.mode, s.child);
        match (&mut s.value, kind) {
            (
                Value::Int {
                    prev,
                    delta,
                    zigzag_delta,
                },
                _,
            ) => {
                let value = decode_int(mode, get(input).ok_or(BAD)?, *prev, *delta, *zigzag_delta);
                *delta = value.wrapping_sub(*prev);
                *zigzag_delta = unzigzag(value).wrapping_sub(unzigzag(*prev));
                *prev = value;
                put(out.out, value);
                Ok(())
            }
            (Value::Fixed { prev, prev_n }, _) => {
                let width = kind.width();
                let bits = decode_fixed(mode, width, input, *prev, prev_n)?;
                *prev = bits;
                put_le(out.out, bits, width);
                Ok(())
            }
            (Value::Table(table), Kind::Bytes) => decode_bytes(mode, table, input, out.out),
            (Value::Table(table), _) => {
                let code = if mode == STORED {
                    get(input).ok_or(BAD)?
                } else {
                    0
                };
                if code == 0 {
                    self.nested(slot, child, mode == STORED, input, out, depth)
                } else {
                    let age = usize::try_from(code.wrapping_sub(1)).map_err(|_| BAD)?;
                    let value = table.get(age).ok_or(MISSING_VALUE)?;
                    put(out.out, wide(value.len()));
                    out.out.extend_from_slice(value);
                    Ok(())
                }
            }
        }
    }

    /// Decodes a nested message in place behind a one-byte length, which is widened in the
    /// rare case the message is 128 bytes or more, and stores it in a storing slot.
    fn nested(
        &mut self,
        slot: usize,
        child: u16,
        store: bool,
        input: &mut &[u8],
        out: &mut Output<'_>,
        depth: usize,
    ) -> Result<(), FieldError> {
        let start = out.out.len();
        out.out.push(0);
        self.message(child, input, out, depth.saturating_add(1))?;
        let body = start.saturating_add(1);
        let n = out.out.len().saturating_sub(body);
        if store
            && n <= MAX_STORED_MESSAGE
            && let Some(Slot {
                value: Value::Table(table),
                ..
            }) = self.shared.slots.get_mut(slot)
        {
            table.push(out.out.get(body..).unwrap_or_default(), |_, _| {});
        }
        if let Ok(len) = u8::try_from(n)
            && len < 0x80
        {
            if let Some(byte) = out.out.get_mut(start) {
                *byte = len;
            }
        } else {
            let (bytes, len) = varint_array(wide(n));
            out.out.splice(
                start..body,
                bytes
                    .get(..usize::from(len))
                    .unwrap_or_default()
                    .iter()
                    .copied(),
            );
        }
        Ok(())
    }
}

/// An integer from its code in encoding `mode`.
#[inline]
fn decode_int(mode: u8, code: u64, prev: u64, delta: u64, zigzag_delta: u64) -> u64 {
    match mode {
        INT_RAW => code,
        INT_DELTA => prev.wrapping_add(unzigzag(code)),
        INT_DELTA2 => prev.wrapping_add(delta.wrapping_add(unzigzag(code))),
        INT_ZIGZAG_DELTA => zigzag(unzigzag(prev).wrapping_add(unzigzag(code))),
        _ => zigzag(unzigzag(prev).wrapping_add(zigzag_delta.wrapping_add(unzigzag(code)))),
    }
}

/// A double's or float's bits, read in encoding `mode`.
#[inline]
fn decode_fixed(
    mode: u8,
    width: usize,
    input: &mut &[u8],
    prev: u64,
    prev_n: &mut i64,
) -> Result<u64, FieldError> {
    match mode {
        FIXED_RAW => take_le(input, width).ok_or(BAD),
        FIXED_XOR => {
            let control = get_byte(input).ok_or(BAD)?;
            let (lead, trail) = (usize::from(control >> 4), usize::from(control & 15));
            if lead == width && trail == 0 {
                return Ok(prev);
            }
            let mid = width
                .checked_sub(lead.saturating_add(trail))
                .filter(|&mid| mid > 0)
                .ok_or(FieldError::Invalid("XOR control byte out of range"))?;
            let bytes = take(input, mid).ok_or(BAD)?;
            let x = bytes
                .iter()
                .fold(0_u64, |acc, &b| acc.wrapping_shl(8) | u64::from(b));
            let shift = u32::try_from(trail).map_err(|_| BAD)?.wrapping_mul(8);
            Ok(prev ^ x.wrapping_shl(shift))
        }
        _ => {
            let code = get(input).ok_or(BAD)?;
            if code == 1 {
                take_le(input, width).ok_or(BAD)
            } else if code & 1 == 0 {
                let n = prev_n.wrapping_add(unzigzag(code.wrapping_shr(1)).cast_signed());
                *prev_n = n;
                Ok(unscale(width, n, mode.saturating_sub(FIXED_DECIMAL)))
            } else {
                Err(FieldError::Invalid("decimal code is odd"))
            }
        }
    }
}

/// A string or bytes value, read in encoding `mode` and appended length-prefixed.
#[inline]
fn decode_bytes(
    mode: u8,
    table: &mut Table,
    input: &mut &[u8],
    out: &mut Vec<u8>,
) -> Result<(), FieldError> {
    if mode != STORED {
        let n = get_usize(input).ok_or(BAD)?;
        let value = take(input, n).ok_or(BAD)?;
        put(out, wide(n));
        out.extend_from_slice(value);
        return Ok(());
    }
    let code = get(input).ok_or(BAD)?;
    let n = usize::try_from(code.wrapping_shr(1)).map_err(|_| BAD)?;
    if code & 1 == 1 {
        let value = take(input, n).ok_or(BAD)?;
        put(out, wide(n));
        out.extend_from_slice(value);
        if n <= MAX_STORED_BYTES {
            table.push(value, |_, _| {});
        }
    } else {
        let value = table.get(n).ok_or(MISSING_VALUE)?;
        put(out, wide(value.len()));
        out.extend_from_slice(value);
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------------------------

/// A fast hash for the sender's indexes.
#[derive(Debug, Default)]
pub struct Fx(u64);

impl Fx {
    #[inline]
    const fn add(&mut self, x: u64) {
        self.0 = (self.0.rotate_left(5) ^ x).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

impl Hasher for Fx {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for chunk in chunks {
            self.add(u64::from_le_bytes(*chunk));
        }
        if !rest.is_empty() {
            let mut b = [0_u8; 8];
            if let Some(head) = b.get_mut(..rest.len()) {
                head.copy_from_slice(rest);
            }
            self.add(u64::from_le_bytes(b));
        }
        self.add(wide(bytes.len()));
    }
    fn write_u8(&mut self, x: u8) {
        self.add(u64::from(x));
    }
    fn write_u16(&mut self, x: u16) {
        self.add(u64::from(x));
    }
    fn write_u64(&mut self, x: u64) {
        self.add(x);
    }
    fn write_usize(&mut self, x: usize) {
        self.add(wide(x));
    }
    fn finish(&self) -> u64 {
        self.0
    }
}

fn hash_bytes(value: &[u8]) -> u64 {
    let mut h = Fx::default();
    h.write(value);
    h.finish()
}

/// A field of the message being encoded: its type, tag and kind, its varint or fixed value or
/// its bytes' span, and for a nested message the range of its own fields.
#[derive(Clone, Copy, Debug)]
struct Node {
    /// The type of the message the field is in, or `None` for one not introduced yet.
    ty: Option<u16>,
    tag: u64,
    kind: Kind,
    value: u64,
    start: usize,
    end: usize,
    first: usize,
    last: usize,
}

/// How much cheaper, in the units of [`Costs`], a candidate must have been than a slot's
/// encoding before the sender switches to it: about half a byte per value.
const SWITCH_MARGIN: u32 = 32;
/// A string, bytes or message slot starts storing again once this many of a window of its
/// values would have been found in its table.
const STORE_WINDOW: u32 = 8;
const STORE_HITS: u32 = 2;
/// A storing slot whose table is full stops after this many values in a row missed it. While the
/// table has room, misses only fill it.
const STOP_AFTER: u32 = 32;
/// How many values a fixed-width slot skips looking for a decimal exponent after a search failed.
const EXP_BACKOFF: u8 = 16;

/// Decaying costs of up to five candidate encodings, in eighths of a byte, decaying by an eighth
/// per value.
#[derive(Clone, Copy, Debug, Default)]
struct Costs([u32; 5]);

impl Costs {
    fn update(&mut self, lens: &[usize]) {
        for (cost, &len) in self.0.iter_mut().zip(lens) {
            let len = u32::try_from(len).unwrap_or(u32::MAX >> 8);
            *cost = cost
                .saturating_sub(*cost >> 3)
                .saturating_add(len.saturating_mul(8));
        }
    }

    /// The candidate among the first `n` to switch to from `current`, if one has been clearly
    /// cheaper.
    fn switch(&self, n: usize, current: usize) -> Option<usize> {
        let costs = self.0.get(..n)?;
        let (best, &cost) = costs.iter().enumerate().min_by_key(|&(_, c)| *c)?;
        let current_cost = *costs.get(current)?;
        (best != current && cost.saturating_add(SWITCH_MARGIN) < current_cost).then_some(best)
    }
}

/// What the sender alone tracks about a slot, to choose its encoding.
#[derive(Debug, Default)]
struct Stats {
    costs: Costs,
    /// A fixed-width slot's decimal exponent, its previous value's decimal integer at it, and
    /// how long to skip searching for one.
    exp: u8,
    exp_prev: Option<i64>,
    backoff: u8,
    /// The index of the active table, by hash, to numbers: the slot's own table while storing,
    /// and a shadow table while literal, where would-be hits decide when storing pays.
    index: HashMap<u64, u64, FxBuild>,
    shadow: Table,
    /// Whether the slot keeps a shadow table at all; see [`MAX_SHADOWED`].
    shadowed: bool,
    seen: u32,
    hits: u32,
    misses: u32,
}

/// One direction's field-compression state, from its sender's side.
#[derive(Debug)]
pub struct FieldEncoder {
    shared: Shared,
    stats: Vec<Stats>,
    /// The encoder's index of its layouts, by type and hash of their tags and kinds.
    layout_index: HashMap<(u16, u64), usize, FxBuild>,
    /// Each layout's tags and kinds, to confirm a hash match.
    layout_keys: Vec<Vec<(u64, Kind)>>,
    nodes: Vec<Node>,
    updates: Vec<u8>,
    /// A scratch buffer for a new layout of the direction's message.
    definition: Vec<u8>,
    /// How many slots keep a shadow table.
    shadowed: usize,
    /// About how much memory the state holds, kept as it changes; see [`FieldEncoder::held`].
    held: usize,
    /// Set when encoding failed partway, after which the state no longer matches the receiver's.
    broken: bool,
}

impl Default for FieldEncoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether `value` reads as text: valid UTF-8 without control characters. Such a value is sent
/// as a string even when it also parses as a message.
fn looks_like_text(value: &[u8]) -> bool {
    !value.is_empty()
        && value.iter().all(|&b| b >= 0x20 && b != 0x7f)
        && std::str::from_utf8(value).is_ok()
}

/// Whether `value` parses as a canonical protobuf message, its own fields only.
fn parses_as_message(value: &[u8]) -> bool {
    let mut input = value;
    while !input.is_empty() {
        let Some(tag) = get_canonical(&mut input) else {
            return false;
        };
        if tag.wrapping_shr(3) == 0 {
            return false;
        }
        let ok = match tag & 7 {
            0 => get_canonical(&mut input).is_some(),
            1 => take(&mut input, 8).is_some(),
            5 => take(&mut input, 4).is_some(),
            2 => get_canonical(&mut input)
                .and_then(|n| usize::try_from(n).ok())
                .and_then(|n| take(&mut input, n))
                .is_some(),
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn layout_hash(fields: impl Iterator<Item = (u64, Kind)>) -> u64 {
    let mut h = Fx::default();
    for (tag, kind) in fields {
        h.add(tag);
        h.add(kind.code());
    }
    h.finish()
}

impl FieldEncoder {
    pub fn new() -> Self {
        Self {
            shared: Shared::new(),
            stats: Vec::new(),
            layout_index: HashMap::default(),
            layout_keys: Vec::new(),
            nodes: Vec::new(),
            updates: Vec::new(),
            definition: Vec::new(),
            shadowed: 0,
            held: 0,
            broken: false,
        }
    }

    #[allow(
        dead_code,
        reason = "the tests and bench/compression/fieldcodec measure it"
    )]
    /// The memory the encoder holds now, roughly; it never exceeds [`ENCODER_MEMORY`].
    pub fn memory(&self) -> usize {
        let stats = self
            .stats
            .iter()
            .map(|s| {
                s.shadow
                    .memory()
                    .saturating_add(s.index.capacity().saturating_mul(16))
                    .saturating_add(64)
            })
            .fold(0, usize::saturating_add);
        let keys = self
            .layout_keys
            .iter()
            .map(|k| k.len().saturating_mul(16).saturating_add(24))
            .fold(0, usize::saturating_add);
        self.shared
            .memory()
            .saturating_add(stats)
            .saturating_add(keys)
    }

    /// About how much memory the state holds, in bytes: its slots, layouts and stored values,
    /// counted as they come and go, so a sender can reserve what it holds as it grows instead of
    /// the most it could ever hold ([`ENCODER_MEMORY`]).
    pub const fn held(&self) -> usize {
        self.held
    }

    /// Encodes `message` as a `FIELD_MESSAGE` payload onto `out`, or returns `false` and changes
    /// nothing when it cannot: the message is not canonical protobuf, has too many fields at its
    /// top level, or would introduce more slots or types than are left. The caller then sends it
    /// in another frame.
    pub fn encode(&mut self, message: &[u8], out: &mut Vec<u8>) -> bool {
        if self.broken {
            return false;
        }
        self.nodes.clear();
        let Some((first, last)) = self.parse(Some(0), message, 0, message.len(), 0) else {
            return false;
        };
        if !self.fits() {
            return false;
        }
        let start = out.len();
        let encoded = self.encode_top(message, first, last, out);
        if encoded.is_none() {
            // Not reached: `fits` checked every limit. The state may have changed without the
            // receiver seeing it, so the direction sends no more field-compressed messages.
            out.truncate(start);
            self.broken = true;
            return false;
        }
        true
    }

    /// Whether encoding the parsed message stays within the limits on slots and types. A field
    /// of a type not introduced yet counts as a new slot every time, so the count may be high,
    /// never low.
    fn fits(&self) -> bool {
        let mut new: HashSet<(u16, u64, Kind), FxBuild> = HashSet::default();
        let (mut slots, mut types) = (0_usize, 0_usize);
        for node in &self.nodes {
            let missing = node.ty.is_none_or(|ty| {
                !self.shared.keys.contains_key(&(ty, node.tag, node.kind))
                    && new.insert((ty, node.tag, node.kind))
            });
            if missing {
                slots = slots.saturating_add(1);
                types = types.saturating_add(usize::from(node.kind == Kind::Message));
            }
        }
        self.shared.slots.len().saturating_add(slots) <= MAX_SLOTS
            && self.shared.types.saturating_add(types) <= MAX_TYPES
    }

    /// The kind of a length-delimited field `tag` of type `ty` with `value`. A field the type
    /// has only as a string or bytes stays one; otherwise text is a string, a value that parses
    /// is a message, and anything else is bytes.
    fn classify(&self, ty: Option<u16>, tag: u64, value: &[u8]) -> Kind {
        let (message, bytes) = ty.map_or((false, false), |ty| {
            (
                self.shared.keys.contains_key(&(ty, tag, Kind::Message)),
                self.shared.keys.contains_key(&(ty, tag, Kind::Bytes)),
            )
        });
        if bytes && !message {
            return Kind::Bytes;
        }
        if looks_like_text(value) {
            return Kind::Bytes;
        }
        if message && parses_as_message(value) {
            return Kind::Message;
        }
        if !bytes && !value.is_empty() && parses_as_message(value) {
            Kind::Message
        } else {
            Kind::Bytes
        }
    }

    /// Parses the fields of a message of type `ty` (`None` for a type not introduced yet) in
    /// `buf[start..end]` into the arena, and then its nested messages, so each message's fields
    /// are contiguous. A value that only looked like a message, or nests too deeply, becomes
    /// bytes.
    fn parse(
        &mut self,
        ty: Option<u16>,
        buf: &[u8],
        start: usize,
        end: usize,
        depth: usize,
    ) -> Option<(usize, usize)> {
        let first = self.nodes.len();
        let mut input = buf.get(start..end)?;
        while !input.is_empty() {
            let node = self.parse_field(ty, &mut input, end)?;
            self.nodes.push(node);
        }
        let last = self.nodes.len();
        if last.saturating_sub(first) > MAX_LAYOUT_FIELDS {
            return None;
        }
        for i in first..last {
            let node = *self.nodes.get(i)?;
            if node.kind != Kind::Message {
                continue;
            }
            let child = node
                .ty
                .and_then(|ty| self.shared.keys.get(&(ty, node.tag, Kind::Message)))
                .and_then(|&slot| self.shared.slots.get(usize::from(slot)))
                .map(|slot| slot.child);
            let mark = self.nodes.len();
            let parsed = (depth < MAX_DEPTH)
                .then(|| self.parse(child, buf, node.start, node.end, depth.saturating_add(1)))
                .flatten();
            if let Some((f, l)) = parsed {
                let n = self.nodes.get_mut(i)?;
                n.first = f;
                n.last = l;
            } else {
                self.nodes.truncate(mark);
                self.nodes.get_mut(i)?.kind = Kind::Bytes;
            }
        }
        Some((first, last))
    }

    /// Parses one field from `input`, which ends at `end` in the message's buffer.
    fn parse_field(&self, ty: Option<u16>, input: &mut &[u8], end: usize) -> Option<Node> {
        let tag = get_canonical(input)?;
        if tag.wrapping_shr(3) == 0 {
            return None;
        }
        let mut node = Node {
            ty,
            tag,
            kind: Kind::Varint,
            value: 0,
            start: 0,
            end: 0,
            first: 0,
            last: 0,
        };
        match tag & 7 {
            0 => node.value = get_canonical(input)?,
            1 => {
                node.kind = Kind::I64;
                node.value = take_le(input, 8)?;
            }
            5 => {
                node.kind = Kind::I32;
                node.value = take_le(input, 4)?;
            }
            2 => {
                let n = usize::try_from(get_canonical(input)?).ok()?;
                node.start = end.checked_sub(input.len())?;
                node.end = node.start.checked_add(n)?;
                let value = take(input, n)?;
                node.kind = self.classify(ty, tag, value);
            }
            _ => return None,
        }
        Some(node)
    }

    /// Decides each slot's encoding for the next message, switches the slots that change, and
    /// writes their announcements: their count, then each slot's number and new encoding.
    fn announce(&mut self) -> Vec<u8> {
        let mut updates = std::mem::take(&mut self.updates);
        updates.clear();
        let mut changes: Vec<(usize, u8)> = Vec::new();
        for (i, (slot, stats)) in self.shared.slots.iter().zip(&mut self.stats).enumerate() {
            if let Some(mode) = propose(slot, stats) {
                changes.push((i, mode));
            }
        }
        let held = &mut self.held;
        changes.retain(|&(i, mode)| {
            // A slot that switches empties its table.
            let table = match self.shared.slots.get(i).map(|slot| &slot.value) {
                Some(Value::Table(table)) => table_cost(table),
                _ => 0,
            };
            let announced = self.shared.announce(i, mode).is_some();
            if announced {
                *held = held.saturating_sub(table);
            }
            announced
        });
        for &(i, _) in &changes {
            if let (Some(slot), Some(stats)) = (self.shared.slots.get(i), self.stats.get_mut(i))
                && slot.kind.stores()
            {
                // Both sides start a storing slot from an empty table.
                self.held = self.held.saturating_sub(table_cost(&stats.shadow));
                stats.index.clear();
                stats.shadow.clear();
                stats.seen = 0;
                stats.hits = 0;
                stats.misses = 0;
            }
        }
        if !changes.is_empty() {
            put(&mut updates, wide(changes.len()));
            for (i, mode) in changes {
                put(&mut updates, wide(i));
                updates.push(mode);
            }
        }
        updates
    }

    /// The slot of `tag` with `kind` in type `ty`, introduced if new, with its sender statistics.
    fn slot(&mut self, ty: u16, tag: u64, kind: Kind) -> Option<u16> {
        let slot = self.shared.slot(ty, tag, kind)?;
        while self.stats.len() < self.shared.slots.len() {
            let shadowed = kind.stores() && self.shadowed < MAX_SHADOWED;
            self.shadowed = self.shadowed.saturating_add(usize::from(shadowed));
            self.stats.push(Stats {
                shadowed,
                ..Stats::default()
            });
            self.held = self.held.saturating_add(SLOT_COST);
        }
        Some(slot)
    }

    /// The position in the layout table of the layout of the message whose fields are
    /// `nodes[first..last]`, if it was sent before.
    fn find_layout(&self, ty: u16, first: usize, last: usize) -> Option<usize> {
        let nodes = self.nodes.get(first..last)?;
        let hash = layout_hash(nodes.iter().map(|n| (n.tag, n.kind)));
        self.layout_index.get(&(ty, hash)).copied().filter(|&pos| {
            self.layout_keys.get(pos).is_some_and(|key| {
                key.len() == nodes.len()
                    && key
                        .iter()
                        .zip(nodes)
                        .all(|(&(tag, kind), n)| tag == n.tag && kind == n.kind)
            })
        })
    }

    /// The layout of the message whose fields are `nodes[first..last]`: the one sent before at
    /// `known`, or a new one, whose definition goes to `out` and whose slots and types are
    /// introduced, as the receiver introduces them when it reads it.
    fn layout(
        &mut self,
        ty: u16,
        first: usize,
        last: usize,
        known: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Option<Arc<Layout>> {
        if let Some(pos) = known {
            return self.shared.layouts.get(pos).map(Arc::clone);
        }
        let nodes = self.nodes.get(first..last)?;
        let key: Vec<(u64, Kind)> = nodes.iter().map(|n| (n.tag, n.kind)).collect();
        put(out, wide(key.len()));
        for &(tag, kind) in &key {
            put(out, tag);
            match kind {
                Kind::Bytes => out.push(0),
                Kind::Message => out.push(1),
                _ => {}
            }
        }
        let mut steps = Vec::with_capacity(key.len());
        for &(tag, kind) in &key {
            steps.push(Step::new(tag, self.slot(ty, tag, kind)?));
        }
        let pos = self.shared.next_layout;
        if let (Some(old), Some(old_layout)) =
            (self.layout_keys.get(pos), self.shared.layouts.get(pos))
        {
            self.held = self.held.saturating_sub(
                LAYOUT_COST.saturating_add(old.len().saturating_mul(LAYOUT_FIELD_COST)),
            );
            let old = (old_layout.ty, layout_hash(old.iter().copied()));
            if self.layout_index.get(&old) == Some(&pos) {
                self.layout_index.remove(&old);
            }
        }
        self.held = self.held.saturating_add(
            LAYOUT_COST.saturating_add(key.len().saturating_mul(LAYOUT_FIELD_COST)),
        );
        let hash = layout_hash(key.iter().copied());
        let layout = Arc::new(Layout {
            ty,
            steps: steps.into_boxed_slice(),
        });
        self.shared.push_layout(Arc::clone(&layout));
        if let Some(old) = self.layout_keys.get_mut(pos) {
            *old = key;
        } else {
            self.layout_keys.push(key);
        }
        self.layout_index.insert((ty, hash), pos);
        Some(layout)
    }

    /// Encodes the direction's message: its reference, then its layout if new, whose slots the
    /// receiver introduces before it reads the announcements, then the announcements, then its
    /// fields.
    fn encode_top(
        &mut self,
        buf: &[u8],
        first: usize,
        last: usize,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        let known = self.find_layout(0, first, last);
        let mut definition = std::mem::take(&mut self.definition);
        definition.clear();
        let layout = self.layout(0, first, last, known, &mut definition);
        let updates = self.announce();
        let reference = known.map_or(0, |pos| wide(pos).saturating_add(1));
        put(
            out,
            reference.wrapping_shl(1) | u64::from(!updates.is_empty()),
        );
        out.extend_from_slice(&definition);
        out.extend_from_slice(&updates);
        self.definition = definition;
        self.updates = updates;
        let layout = layout?;
        self.encode_fields(&layout, buf, first, last, out)
    }

    fn encode_message(
        &mut self,
        ty: u16,
        buf: &[u8],
        first: usize,
        last: usize,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        let known = self.find_layout(ty, first, last);
        put(out, known.map_or(0, |pos| wide(pos).saturating_add(1)));
        let layout = self.layout(ty, first, last, known, out)?;
        self.encode_fields(&layout, buf, first, last, out)
    }

    fn encode_fields(
        &mut self,
        layout: &Layout,
        buf: &[u8],
        first: usize,
        last: usize,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        for (i, step) in (first..last).zip(layout.steps.iter()) {
            let node = *self.nodes.get(i)?;
            self.encode_field(usize::from(step.slot), &node, buf, out)?;
        }
        Some(())
    }

    fn encode_field(
        &mut self,
        slot: usize,
        node: &Node,
        buf: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<()> {
        let s = self.shared.slots.get_mut(slot)?;
        let stats = self.stats.get_mut(slot)?;
        let (kind, mode, child) = (s.kind, s.mode, s.child);
        match &mut s.value {
            Value::Int {
                prev,
                delta,
                zigzag_delta,
            } => {
                let v = node.value;
                let d = v.wrapping_sub(*prev);
                let zd = unzigzag(v).wrapping_sub(unzigzag(*prev));
                let codes = [
                    v,
                    zigzag(d),
                    zigzag(d.wrapping_sub(*delta)),
                    zigzag(zd),
                    zigzag(zd.wrapping_sub(*zigzag_delta)),
                ];
                put(out, *codes.get(usize::from(mode))?);
                stats.costs.update(&codes.map(varint_len));
                *prev = v;
                *delta = d;
                *zigzag_delta = zd;
                Some(())
            }
            Value::Fixed { prev, prev_n } => {
                encode_fixed(mode, kind.width(), node.value, prev, prev_n, stats, out);
                Some(())
            }
            Value::Table(table) => {
                let value = buf.get(node.start..node.end)?;
                let max = if kind == Kind::Bytes {
                    MAX_STORED_BYTES
                } else {
                    MAX_STORED_MESSAGE
                };
                let hash = (value.len() <= max).then(|| hash_bytes(value));
                let hit = lookup(
                    if mode == STORED { table } else { &stats.shadow },
                    &stats.index,
                    hash,
                    value,
                );
                stats.observe(mode, hit.is_some());
                match (kind, mode, hit) {
                    (Kind::Bytes, STORED, Some(age)) => put(out, wide(age).wrapping_shl(1)),
                    (Kind::Bytes, STORED, None) => {
                        put(out, wide(value.len()).wrapping_shl(1) | 1);
                        out.extend_from_slice(value);
                    }
                    (Kind::Bytes, _, _) => {
                        put(out, wide(value.len()));
                        out.extend_from_slice(value);
                    }
                    (_, STORED, Some(age)) => put(out, wide(age).saturating_add(1)),
                    _ => {
                        if mode == STORED {
                            out.push(0);
                        }
                        self.encode_message(child, buf, node.first, node.last, out)?;
                    }
                }
                if let (Some(h), None) = (hash, hit) {
                    self.remember(slot, mode == STORED, value, h)?;
                }
                Some(())
            }
        }
    }

    /// Stores `value`, which hashes to `hash`, in the slot's table while it stores, or in its
    /// shadow table while it is literal, and indexes it.
    fn remember(&mut self, slot: usize, stored: bool, value: &[u8], hash: u64) -> Option<()> {
        let Stats {
            index,
            shadow,
            shadowed,
            ..
        } = self.stats.get_mut(slot)?;
        if !stored && !*shadowed {
            return Some(());
        }
        let target = if stored {
            let Value::Table(table) = &mut self.shared.slots.get_mut(slot)?.value else {
                return None;
            };
            table
        } else {
            shadow
        };
        let number = target.inserted;
        let (entries, bytes) = if stored {
            (MAX_TABLE_ENTRIES, MAX_TABLE_BYTES)
        } else {
            (SHADOW_ENTRIES, SHADOW_BYTES)
        };
        let held = &mut self.held;
        *held = held.saturating_add(value.len().saturating_add(ENTRY_COST));
        target.push_within(value, entries, bytes, |number, old| {
            *held = held.saturating_sub(old.len().saturating_add(ENTRY_COST));
            let old = hash_bytes(old);
            if index.get(&old) == Some(&number) {
                index.remove(&old);
            }
        });
        index.insert(hash, number);
        Some(())
    }
}

impl Stats {
    /// Counts a value of a string, bytes or message slot and whether its table had it.
    fn observe(&mut self, mode: u8, hit: bool) {
        if mode == STORED {
            self.misses = if hit {
                0
            } else {
                self.misses.saturating_add(1)
            };
        } else {
            self.seen = self.seen.saturating_add(1);
            self.hits = self.hits.saturating_add(u32::from(hit));
        }
    }
}

/// The age of `value` in `table`, found through `index` by its `hash`.
fn lookup(
    table: &Table,
    index: &HashMap<u64, u64, FxBuild>,
    hash: Option<u64>,
    value: &[u8],
) -> Option<usize> {
    let age = table.age(*index.get(&hash?)?)?;
    (table.get(age)? == value).then_some(age)
}

/// The encoding a slot should switch to before the next message, if any.
fn propose(slot: &Slot, stats: &mut Stats) -> Option<u8> {
    match slot.kind {
        Kind::Varint => stats
            .costs
            .switch(5, usize::from(slot.mode))
            .and_then(|m| u8::try_from(m).ok()),
        Kind::I64 | Kind::I32 => {
            let current = usize::from(slot.mode.min(FIXED_DECIMAL));
            let best = stats.costs.switch(3, current).unwrap_or(current);
            let mode = if best == usize::from(FIXED_DECIMAL) {
                FIXED_DECIMAL.saturating_add(stats.exp)
            } else {
                u8::try_from(best).unwrap_or(FIXED_RAW)
            };
            (mode != slot.mode).then_some(mode)
        }
        Kind::Bytes | Kind::Message => {
            if slot.mode == LITERAL && stats.seen >= STORE_WINDOW {
                let store = stats.hits >= STORE_HITS;
                stats.seen = 0;
                stats.hits = 0;
                store.then_some(STORED)
            } else if slot.mode == STORED && stats.misses >= STOP_AFTER && slot.table_full() {
                Some(LITERAL)
            } else {
                None
            }
        }
    }
}

/// Writes a double's or float's `bits` in encoding `mode`, and updates the sender's view.
fn encode_fixed(
    mode: u8,
    width: usize,
    bits: u64,
    prev: &mut u64,
    prev_n: &mut i64,
    stats: &mut Stats,
    out: &mut Vec<u8>,
) {
    let x = bits ^ *prev;
    let (control, mid) = xor_control(x, width);
    match mode {
        FIXED_RAW => put_le(out, bits, width),
        FIXED_XOR => {
            out.push(control);
            let shift = u32::from(control & 15).wrapping_mul(8);
            let bytes = x.wrapping_shr(shift).to_be_bytes();
            out.extend_from_slice(bytes.get(8_usize.saturating_sub(mid)..).unwrap_or_default());
        }
        _ => {
            if let Some(n) = exact(width, bits, mode.saturating_sub(FIXED_DECIMAL)) {
                put(
                    out,
                    zigzag(n.wrapping_sub(*prev_n).cast_unsigned()).wrapping_shl(1),
                );
                *prev_n = n;
            } else {
                out.push(1);
                put_le(out, bits, width);
            }
        }
    }
    // The sender's view: the decimal candidate at its own exponent.
    let n = exact(width, bits, stats.exp);
    let decimal_len = n.map_or_else(
        || width.saturating_add(1),
        |n| {
            varint_len(
                zigzag(n.wrapping_sub(stats.exp_prev.unwrap_or(0)).cast_unsigned()).wrapping_shl(1),
            )
        },
    );
    stats
        .costs
        .update(&[width, mid.saturating_add(1), decimal_len]);
    stats.exp_prev = n;
    if n.is_none() {
        if stats.backoff > 0 {
            stats.backoff = stats.backoff.saturating_sub(1);
        } else if let Some((exp, n)) = (0..=MAX_EXP).find_map(|e| Some((e, exact(width, bits, e)?)))
        {
            stats.exp = exp;
            stats.exp_prev = Some(n);
        } else {
            stats.backoff = EXP_BACKOFF;
        }
    }
    *prev = bits;
}

// The path is spelled out so that the module resolves the same where the benchmark includes this
// file.
#[cfg(test)]
#[path = "fields/tests.rs"]
mod tests;
