package trevrpc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// This file is the codec of field compression: FIELD_MESSAGE payloads, which
// encode a serialized protobuf message field by field against the earlier
// messages of its direction of a call. The format is the wire spec's ("Field
// Compression" in Protocol and Wire Format); fieldDecoder is its reference
// here, as it is in the Rust runtime, and the golden vectors in
// testdata/fields-golden-vectors.txt lock it.
//
// A payload is the message's layout (its tags and their kinds, or a reference
// to a layout sent before) and then each field's value, encoded by the field's
// slot: integers raw or as deltas, doubles and floats raw, combined by XOR with
// the previous value or as decimal deltas, strings, bytes and nested messages
// literally or as references to the slot's stored values.
//
// The receiver needs no schema: layouts say what kind each field is, and slots
// and nested types are numbered in the order layouts introduce them. It keeps
// no statistics either: the sender decides each slot's encoding and announces
// changes at the start of a message. How it decides is its own business, so
// the heuristics of fieldEncoder are not part of the format.

// Limits, fixed by the format.
const (
	// fieldMaxTypes is the nested message types a direction may introduce, the
	// direction's message type included.
	fieldMaxTypes = 64
	// fieldMaxSlots is the slots a direction may introduce.
	fieldMaxSlots = 256
	// fieldLayouts is the layouts a direction keeps; a new one replaces the
	// oldest.
	fieldLayouts = 32
	// fieldMaxLayoutFields is the fields one layout may have.
	fieldMaxLayoutFields = 128
	// fieldMaxDepth is how deeply messages may nest, the direction's message
	// being depth 0.
	fieldMaxDepth = 32
	// fieldMaxTableEntries is the values a storing slot keeps; a new value
	// replaces the oldest ones it needs room for.
	fieldMaxTableEntries = 128
	// fieldMaxTableBytes is the total size of the values a storing slot keeps.
	fieldMaxTableBytes = 4096
	// fieldMaxStoredBytes is the longest string or bytes value a slot stores.
	fieldMaxStoredBytes = 64
	// fieldMaxStoredMessage is the longest nested message a slot stores.
	fieldMaxStoredMessage = 128
	// fieldMaxStoring is the slots that may store values at the same time.
	fieldMaxStoring = 16
	// fieldMaxExp is the largest decimal exponent of a double or float slot.
	fieldMaxExp = 9
)

// Sender limits, not part of the format.
const (
	// fieldMaxShadowed is the string, bytes and message slots whose would-be
	// hits the sender tracks while they are literal, in shadow tables of its
	// own; slots beyond them only store while they start out storing.
	fieldMaxShadowed = 32
	// fieldShadowEntries and fieldShadowBytes bound a shadow table: enough to
	// see whether a slot's values repeat, which is all a shadow table is for.
	fieldShadowEntries = 32
	fieldShadowBytes   = 1024
	// fieldStepSize is the size of a fieldStep, for the memory estimates.
	fieldStepSize = 16
)

// What the sender counts toward what its state holds (fieldEncoder.held) for
// each slot, each layout and each layout field, and for each stored value
// beyond its bytes: the table's entry and the index's.
const (
	fieldSlotCost        = 192
	fieldLayoutCost      = 96
	fieldLayoutFieldCost = fieldStepSize + 24
	fieldEntryCost       = 64
)

// fieldDecoderMemory is the most memory a direction's fieldDecoder can hold,
// in bytes: its stored values, layouts and slots at their limits, with
// allocation overhead. The budget of stream compression reserves it.
const fieldDecoderMemory = fieldMaxStoring*(fieldMaxTableBytes+fieldMaxTableEntries*40) +
	fieldLayouts*(fieldMaxLayoutFields*fieldStepSize+64) +
	fieldMaxSlots*128 +
	4096

// fieldEncoderMemory is the most memory a direction's fieldEncoder can hold,
// in bytes: what the receiver holds, its shadow tables and indexes, and its own
// view of the layouts and slots. Senders do not reserve it: they reserve what
// the encoder's state holds, which fieldEncoder.held counts and stays below
// this.
const fieldEncoderMemory = fieldDecoderMemory +
	fieldMaxShadowed*(fieldShadowBytes+fieldShadowEntries*64) +
	fieldMaxStoring*fieldMaxTableEntries*32 +
	fieldLayouts*fieldMaxLayoutFields*24 +
	fieldMaxSlots*96

var fieldPow10 = [10]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9}

// fieldError is why a payload was rejected. The direction cannot continue after
// it, or after errFieldTooLarge.
type fieldError string

func (e fieldError) Error() string { return string(e) }

const (
	errFieldBad           fieldError = "invalid FIELD_MESSAGE payload"
	errFieldMissingValue  fieldError = "reference to a value that does not exist"
	errFieldTrailing      fieldError = "FIELD_MESSAGE payload has bytes after its message"
	errFieldTooManyFields fieldError = "layout has too many fields"
	errFieldKind          fieldError = "layout field has an unknown kind"
	errFieldWireType      fieldError = "layout field has an unsupported wire type"
	errFieldNumber        fieldError = "layout field has field number 0"
	errFieldIntroduces    fieldError = "layout introduces too many slots or types"
	errFieldAnnouncement  fieldError = "announcement names no slot, or an encoding it lacks"
	errFieldNesting       fieldError = "messages nest too deeply"
	errFieldNoLayout      fieldError = "reference to a layout that does not exist"
	errFieldLayoutType    fieldError = "reference to a layout of another type"
	errFieldXOR           fieldError = "XOR control byte out of range"
	errFieldDecimalOdd    fieldError = "decimal code is odd"
	errFieldFailed        fieldError = "field compression state is unusable after an error"
)

// errFieldTooLarge reports a message that would be larger than the receiver
// allows.
var errFieldTooLarge = errors.New("field-compressed message is too large")

// ---------------------------------------------------------------------------
// Varints and conversions
// ---------------------------------------------------------------------------

// getVarint reads a varint from the front of *in, accepting any encoding of up
// to 10 bytes whose value fits 64 bits.
func getVarint(in *[]byte) (uint64, bool) {
	x, n := binary.Uvarint(*in)
	if n <= 0 {
		return 0, false
	}
	*in = (*in)[n:]
	return x, true
}

// getCanonicalVarint reads a varint, refusing encodings longer than necessary,
// so writing it back reproduces it.
func getCanonicalVarint(in *[]byte) (uint64, bool) {
	x, n := binary.Uvarint(*in)
	if n <= 0 || n != protowire.SizeVarint(x) {
		return 0, false
	}
	*in = (*in)[n:]
	return x, true
}

func fieldZigzag(x uint64) uint64 { return x<<1 ^ uint64(int64(x)>>63) }

func fieldUnzigzag(x uint64) uint64 { return x>>1 ^ -(x & 1) }

// fieldTake splits n bytes off the front of *in.
func fieldTake(in *[]byte, n int) ([]byte, bool) {
	if n < 0 || n > len(*in) {
		return nil, false
	}
	head := (*in)[:n]
	*in = (*in)[n:]
	return head, true
}

// fieldTakeLE reads width (4 or 8) bytes as a little-endian integer.
func fieldTakeLE(in *[]byte, width int) (uint64, bool) {
	b, ok := fieldTake(in, width)
	if !ok {
		return 0, false
	}
	if width == 8 {
		return binary.LittleEndian.Uint64(b), true
	}
	return uint64(binary.LittleEndian.Uint32(b)), true
}

// appendFieldLE appends the low width (4 or 8) bytes of x, little-endian.
func appendFieldLE(dst []byte, x uint64, width int) []byte {
	if width == 8 {
		return binary.LittleEndian.AppendUint64(dst, x)
	}
	return binary.LittleEndian.AppendUint32(dst, uint32(x))
}

// fieldLength converts a length read from a payload to an int, which only a
// value past the address space fails.
func fieldLength(n uint64) (int, bool) {
	if n > math.MaxInt {
		return 0, false
	}
	return int(n), true
}

// ---------------------------------------------------------------------------
// Kinds and encodings
// ---------------------------------------------------------------------------

// fieldKind is what a field is, which its tag's wire type and, for wire type 2,
// its layout entry say.
type fieldKind uint8

const (
	// fieldVarint is wire type 0.
	fieldVarint fieldKind = iota
	// fieldI64 is wire type 1: a double, fixed64 or sfixed64.
	fieldI64
	// fieldI32 is wire type 5: a float, fixed32 or sfixed32.
	fieldI32
	// fieldBytes is wire type 2, kind 0: a string, bytes, or a packed repeated
	// field.
	fieldBytes
	// fieldMessage is wire type 2, kind 1: a nested message, map entries
	// included.
	fieldMessage
)

func (k fieldKind) width() int {
	switch k {
	case fieldI64:
		return 8
	case fieldI32:
		return 4
	default:
		return 0
	}
}

// stores reports whether slots of this kind store values.
func (k fieldKind) stores() bool { return k == fieldBytes || k == fieldMessage }

// Integer encodings.
const (
	fieldIntRaw         uint8 = 0
	fieldIntDelta       uint8 = 1
	fieldIntDelta2      uint8 = 2
	fieldIntZigzag      uint8 = 3
	fieldIntZigzagDelta uint8 = 4
)

// Fixed-width encodings: raw and XOR; fieldFixedDecimal + e is decimal with
// exponent e.
const (
	fieldFixedRaw     uint8 = 0
	fieldFixedXOR     uint8 = 1
	fieldFixedDecimal uint8 = 2
)

// String, bytes and nested message encodings.
const (
	fieldLiteral uint8 = 0
	fieldStored  uint8 = 1
)

// validMode reports whether mode is an encoding of slots of kind.
func validMode(kind fieldKind, mode uint8) bool {
	switch kind {
	case fieldVarint:
		return mode <= fieldIntZigzagDelta
	case fieldI64, fieldI32:
		return mode <= fieldFixedDecimal+fieldMaxExp
	default:
		return mode <= fieldStored
	}
}

// pow10 is 10^exp.
func pow10(exp uint8) float64 {
	if int(exp) >= len(fieldPow10) {
		return 1
	}
	return fieldPow10[exp]
}

// unscale is the value n / 10^exp as a double's bits (width 8) or a float's
// (width 4): n converted to binary64, divided in binary64 and, for a float,
// converted to binary32, all rounding to the nearest, ties to even.
func unscale(width int, n int64, exp uint8) uint64 {
	v := float64(n) / pow10(exp)
	if width == 8 {
		return math.Float64bits(v)
	}
	return uint64(math.Float32bits(float32(v)))
}

// exactDecimal is the decimal integer that unscales exactly to the bits raw at
// exp, if there is one.
func exactDecimal(width int, raw uint64, exp uint8) (int64, bool) {
	var v float64
	if width == 8 {
		v = math.Float64frombits(raw)
	} else {
		if raw > math.MaxUint32 {
			return 0, false
		}
		v = float64(math.Float32frombits(uint32(raw)))
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	n := math.Round(v * pow10(exp))
	if math.Abs(n) >= 9_007_199_254_740_992.0 {
		return 0, false
	}
	i := int64(n)
	if unscale(width, i, exp) != raw {
		return 0, false
	}
	return i, true
}

// xorControl is the XOR encoding of x at width: the control byte (leading zero
// bytes in the high nibble, trailing ones in the low) and how many bytes follow
// it.
func xorControl(x uint64, width int) (control uint8, mid int) {
	if x == 0 {
		if width == 8 {
			return 0x80, 0
		}
		return 0x40, 0
	}
	lead := max(bits.LeadingZeros64(x)/8-(8-width), 0)
	trail := bits.TrailingZeros64(x) / 8
	return uint8(lead<<4 | trail), max(width-lead-trail, 0)
}

// ---------------------------------------------------------------------------
// State both sides keep
// ---------------------------------------------------------------------------

// fieldEntry is one field of a layout as it is written: the tag and the kind.
type fieldEntry struct {
	tag  uint64
	kind fieldKind
}

// fieldStep is one field of a layout, as the decoder handles it: the tag's
// bytes and the field's slot.
type fieldStep struct {
	tag    [10]byte
	tagLen uint8
	slot   uint16
}

func newFieldStep(tag uint64, slot uint16) fieldStep {
	step := fieldStep{slot: slot}
	step.tagLen = uint8(binary.PutUvarint(step.tag[:], tag))
	return step
}

type fieldLayout struct {
	ty    uint16
	steps []fieldStep
}

// fieldTable holds a slot's stored values, oldest first. A reference names a
// value by its age: 0 is the newest.
type fieldTable struct {
	// entries[head:] are the values; the ones before head were dropped.
	entries [][]byte
	head    int
	bytes   int
	// inserted counts the values ever stored, which numbers them from 0.
	inserted uint64
}

func (t *fieldTable) clear() {
	for i := range t.entries {
		t.entries[i] = nil
	}
	t.entries = t.entries[:0]
	t.head, t.bytes, t.inserted = 0, 0, 0
}

func (t *fieldTable) len() int { return len(t.entries) - t.head }

// push stores value, first dropping the oldest values until it has room. The
// sender, which keeps an index of the table by the values' hashes, passes it
// to have the dropped values removed from it. It returns how many values it
// dropped and their total size.
func (t *fieldTable) push(value []byte, index map[uint64]uint64) (dropped, droppedBytes int) {
	return t.pushWithin(value, index, fieldMaxTableEntries, fieldMaxTableBytes)
}

// pushWithin is push for a table of at most entries values and bytes bytes.
func (t *fieldTable) pushWithin(value []byte, index map[uint64]uint64, entries, bytes int) (dropped, droppedBytes int) {
	var spare []byte
	for t.len() >= entries || t.bytes+len(value) > bytes {
		if t.len() == 0 {
			break
		}
		old := t.entries[t.head]
		t.entries[t.head] = nil
		t.head++
		t.bytes -= len(old)
		dropped++
		droppedBytes += len(old)
		if index != nil {
			number := t.inserted - uint64(t.len()) - 1
			hash := hashFieldBytes(old)
			if n, ok := index[hash]; ok && n == number {
				delete(index, hash)
			}
		}
		spare = old
	}
	if t.head >= 64 && t.head*2 >= len(t.entries) {
		n := copy(t.entries, t.entries[t.head:])
		clear(t.entries[n:])
		t.entries, t.head = t.entries[:n], 0
	}
	if cap(spare) < len(value) {
		spare = make([]byte, 0, len(value))
	}
	t.entries = append(t.entries, append(spare[:0], value...))
	t.bytes += len(value)
	t.inserted++
	return dropped, droppedBytes
}

// cost is what the table counts toward what the sender's state holds.
func (t *fieldTable) cost() int { return t.bytes + t.len()*fieldEntryCost }

// get returns the value of age age.
func (t *fieldTable) get(age uint64) ([]byte, bool) {
	if age >= uint64(t.len()) {
		return nil, false
	}
	return t.entries[len(t.entries)-1-int(age)], true
}

// age returns the age of the value numbered number, if it is still stored.
func (t *fieldTable) age(number uint64) (uint64, bool) {
	if number >= t.inserted {
		return 0, false
	}
	age := t.inserted - number - 1
	return age, age < uint64(t.len())
}

// memory estimates the table's memory, roughly.
func (t *fieldTable) memory() int { return t.bytes + t.len()*40 }

// fieldSlot is a slot's values, as both sides keep them.
type fieldSlot struct {
	kind  fieldKind
	mode  uint8
	child uint16
	// A varint slot's previous value and its deltas.
	prev        uint64
	delta       uint64
	zigzagDelta uint64
	// A decimal slot's previous decimal integer; prev holds the previous bits.
	prevN int64
	// A string, bytes or message slot's stored values.
	table *fieldTable
}

func newFieldSlot(kind fieldKind, child uint16, mode uint8) fieldSlot {
	slot := fieldSlot{kind: kind, child: child, mode: mode}
	if kind.stores() {
		slot.table = &fieldTable{}
	}
	return slot
}

func (s *fieldSlot) storing() bool { return s.kind.stores() && s.mode == fieldStored }

// tableFull reports whether the slot's table has no room for a value of the
// longest size it stores without dropping one.
func (s *fieldSlot) tableFull() bool {
	if s.table == nil {
		return false
	}
	longest := fieldMaxStoredBytes
	if s.kind == fieldMessage {
		longest = fieldMaxStoredMessage
	}
	return s.table.len() >= fieldMaxTableEntries || s.table.bytes+longest > fieldMaxTableBytes
}

// switchMode switches to mode, as an announcement says, on both sides.
func (s *fieldSlot) switchMode(mode uint8) {
	if mode == s.mode {
		return
	}
	s.mode = mode
	switch {
	case s.table != nil:
		s.table.clear()
	case s.kind == fieldI64 || s.kind == fieldI32:
		s.prevN = 0
	}
}

// fieldKey names a slot: the tag and kind in a nested message type.
type fieldKey struct {
	ty   uint16
	kind fieldKind
	tag  uint64
}

// fieldShared is the slots and layouts a direction has introduced, which both
// sides keep alike.
type fieldShared struct {
	slots []fieldSlot
	// keys finds a layout entry's slot.
	keys       map[fieldKey]uint16
	types      int
	layouts    []*fieldLayout
	nextLayout int
	storing    int
}

func newFieldShared() fieldShared {
	return fieldShared{types: 1, keys: map[fieldKey]uint16{}}
}

// slot returns the slot of tag in type ty with kind, introduced if new.
func (s *fieldShared) slot(ty uint16, tag uint64, kind fieldKind) (uint16, bool) {
	if slot, ok := s.keys[fieldKey{ty, kind, tag}]; ok {
		return slot, true
	}
	if len(s.slots) >= fieldMaxSlots {
		return 0, false
	}
	var child uint16
	if kind == fieldMessage {
		if s.types >= fieldMaxTypes {
			return 0, false
		}
		s.types++
		child = uint16(s.types - 1)
	}
	slot := uint16(len(s.slots))
	// A new string, bytes or message slot stores its values while fewer than
	// fieldMaxStoring slots do.
	mode := fieldLiteral
	if kind.stores() && s.storing < fieldMaxStoring {
		mode = fieldStored
		s.storing++
	}
	s.slots = append(s.slots, newFieldSlot(kind, child, mode))
	s.keys[fieldKey{ty, kind, tag}] = slot
	return slot, true
}

func (s *fieldShared) pushLayout(layout *fieldLayout) {
	pos := s.nextLayout
	s.nextLayout = (pos + 1) % fieldLayouts
	if pos < len(s.layouts) {
		s.layouts[pos] = layout
	} else {
		s.layouts = append(s.layouts, layout)
	}
}

// announce applies an announcement to slot, keeping count of the slots that
// store. An invalid one, including one that would make too many slots store,
// changes nothing.
func (s *fieldShared) announce(slot int, mode uint8) bool {
	if slot < 0 || slot >= len(s.slots) {
		return false
	}
	sl := &s.slots[slot]
	if !validMode(sl.kind, mode) {
		return false
	}
	was, will := sl.storing(), sl.kind.stores() && mode == fieldStored
	if will && !was && s.storing >= fieldMaxStoring {
		return false
	}
	sl.switchMode(mode)
	switch {
	case will && !was:
		s.storing++
	case was && !will:
		s.storing--
	}
	return true
}

// memory estimates the memory of the state, roughly.
func (s *fieldShared) memory() int {
	total := len(s.keys) * 32
	for i := range s.slots {
		total += 96
		if t := s.slots[i].table; t != nil {
			total += t.memory()
		}
	}
	for _, layout := range s.layouts {
		total += len(layout.steps)*fieldStepSize + 64
	}
	return total
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

// fieldDecoder is one direction's field-compression state, from its
// receiver's side. After an error it is unusable: every later payload fails.
type fieldDecoder struct {
	shared fieldShared
	// entries is a scratch list of a new layout's tags and kinds.
	entries []fieldEntry
	failed  bool

	// in is what is left of the payload being decoded, out the message so far,
	// and max how long out may grow.
	in  []byte
	out []byte
	max int
}

func newFieldDecoder() *fieldDecoder {
	return &fieldDecoder{shared: newFieldShared()}
}

// memory estimates the memory the decoder holds now, roughly; it never exceeds
// fieldDecoderMemory.
func (d *fieldDecoder) memory() int { return d.shared.memory() }

// decode decodes the payload of a FIELD_MESSAGE onto out and returns it. A
// message that would be larger than maxSize is rejected with errFieldTooLarge
// as soon as decoding passes that size; the returned slice then holds what was
// decoded.
func (d *fieldDecoder) decode(payload []byte, maxSize int, out []byte) ([]byte, error) {
	if d.failed {
		return out, errFieldFailed
	}
	d.in, d.out = payload, out
	d.max = math.MaxInt
	if maxSize < math.MaxInt-len(out) {
		d.max = len(out) + maxSize
	}
	err := d.message(0, 0)
	if err == nil && len(d.in) != 0 {
		err = errFieldTrailing
	}
	out = d.out
	d.in, d.out = nil, nil
	if err != nil {
		d.failed = true
	}
	return out, err
}

func (d *fieldDecoder) uvarint() (uint64, bool) { return getVarint(&d.in) }

func (d *fieldDecoder) take(n int) ([]byte, bool) { return fieldTake(&d.in, n) }

// readLayout reads a new layout of type ty, introducing its slots and nested
// types.
func (d *fieldDecoder) readLayout(ty uint16) (*fieldLayout, error) {
	count, ok := d.uvarint()
	if !ok {
		return nil, errFieldBad
	}
	if count > fieldMaxLayoutFields {
		return nil, errFieldTooManyFields
	}
	d.entries = d.entries[:0]
	for range count {
		tag, ok := d.uvarint()
		if !ok {
			return nil, errFieldBad
		}
		var kind fieldKind
		switch tag & 7 {
		case 0:
			kind = fieldVarint
		case 1:
			kind = fieldI64
		case 5:
			kind = fieldI32
		case 2:
			b, ok := d.take(1)
			if !ok {
				return nil, errFieldBad
			}
			switch b[0] {
			case 0:
				kind = fieldBytes
			case 1:
				kind = fieldMessage
			default:
				return nil, errFieldKind
			}
		default:
			return nil, errFieldWireType
		}
		if tag>>3 == 0 {
			return nil, errFieldNumber
		}
		d.entries = append(d.entries, fieldEntry{tag, kind})
	}
	steps := make([]fieldStep, len(d.entries))
	for i, entry := range d.entries {
		slot, ok := d.shared.slot(ty, entry.tag, entry.kind)
		if !ok {
			return nil, errFieldIntroduces
		}
		steps[i] = newFieldStep(entry.tag, slot)
	}
	layout := &fieldLayout{ty: ty, steps: steps}
	d.shared.pushLayout(layout)
	return layout, nil
}

func (d *fieldDecoder) announcements() error {
	count, ok := d.uvarint()
	if !ok {
		return errFieldBad
	}
	for range count {
		slot, ok := d.uvarint()
		if !ok {
			return errFieldBad
		}
		b, ok := d.take(1)
		if !ok {
			return errFieldBad
		}
		if slot > math.MaxInt || !d.shared.announce(int(slot), b[0]) {
			return errFieldAnnouncement
		}
	}
	return nil
}

func (d *fieldDecoder) message(ty uint16, depth int) error {
	if depth > fieldMaxDepth {
		return errFieldNesting
	}
	reference, ok := d.uvarint()
	if !ok {
		return errFieldBad
	}
	announced := depth == 0 && reference&1 == 1
	if depth == 0 {
		reference >>= 1
	}
	var layout *fieldLayout
	if reference == 0 {
		var err error
		if layout, err = d.readLayout(ty); err != nil {
			return err
		}
	} else {
		if reference-1 >= uint64(len(d.shared.layouts)) {
			return errFieldNoLayout
		}
		layout = d.shared.layouts[reference-1]
		if layout.ty != ty {
			return errFieldLayoutType
		}
	}
	if announced {
		if err := d.announcements(); err != nil {
			return err
		}
	}
	for i := range layout.steps {
		step := &layout.steps[i]
		d.out = append(d.out, step.tag[:step.tagLen]...)
		if err := d.field(int(step.slot), depth); err != nil {
			return err
		}
		if len(d.out) > d.max {
			return errFieldTooLarge
		}
	}
	return nil
}

// field decodes the value of the slot's field and appends it as protobuf
// writes it.
func (d *fieldDecoder) field(slot, depth int) error {
	if slot >= len(d.shared.slots) {
		return errFieldBad
	}
	s := &d.shared.slots[slot]
	switch s.kind {
	case fieldVarint:
		code, ok := d.uvarint()
		if !ok {
			return errFieldBad
		}
		value := decodeFieldInt(s.mode, code, s.prev, s.delta, s.zigzagDelta)
		s.delta = value - s.prev
		s.zigzagDelta = fieldUnzigzag(value) - fieldUnzigzag(s.prev)
		s.prev = value
		d.out = binary.AppendUvarint(d.out, value)
		return nil
	case fieldI64, fieldI32:
		width := s.kind.width()
		value, err := d.fixed(s, width)
		if err != nil {
			return err
		}
		s.prev = value
		d.out = appendFieldLE(d.out, value, width)
		return nil
	case fieldBytes:
		return d.bytes(s)
	}
	var code uint64
	if s.mode == fieldStored {
		var ok bool
		if code, ok = d.uvarint(); !ok {
			return errFieldBad
		}
	}
	if code == 0 {
		return d.nested(slot, s.child, s.mode == fieldStored, depth)
	}
	value, ok := s.table.get(code - 1)
	if !ok {
		return errFieldMissingValue
	}
	d.out = binary.AppendUvarint(d.out, uint64(len(value)))
	d.out = append(d.out, value...)
	return nil
}

// nested decodes a nested message in place behind a one-byte length, which is
// widened in the rare case the message is 128 bytes or more, and stores it in a
// storing slot.
func (d *fieldDecoder) nested(slot int, child uint16, store bool, depth int) error {
	start := len(d.out)
	d.out = append(d.out, 0)
	if err := d.message(child, depth+1); err != nil {
		return err
	}
	body := start + 1
	n := len(d.out) - body
	if store && n <= fieldMaxStoredMessage {
		// The slots may have grown meanwhile, so the slot is found again.
		d.shared.slots[slot].table.push(d.out[body:], nil)
	}
	if n < 0x80 {
		d.out[start] = byte(n)
		return nil
	}
	var length [binary.MaxVarintLen64]byte
	width := binary.PutUvarint(length[:], uint64(n))
	extra := width - 1
	d.out = append(d.out, length[:extra]...)
	copy(d.out[body+extra:], d.out[body:body+n])
	copy(d.out[start:], length[:width])
	return nil
}

// decodeFieldInt is an integer from its code in encoding mode.
func decodeFieldInt(mode uint8, code, prev, delta, zigzagDelta uint64) uint64 {
	switch mode {
	case fieldIntRaw:
		return code
	case fieldIntDelta:
		return prev + fieldUnzigzag(code)
	case fieldIntDelta2:
		return prev + (delta + fieldUnzigzag(code))
	case fieldIntZigzag:
		return fieldZigzag(fieldUnzigzag(prev) + fieldUnzigzag(code))
	default:
		return fieldZigzag(fieldUnzigzag(prev) + (zigzagDelta + fieldUnzigzag(code)))
	}
}

// fixed reads a double's or float's bits in the slot's encoding.
func (d *fieldDecoder) fixed(s *fieldSlot, width int) (uint64, error) {
	switch s.mode {
	case fieldFixedRaw:
		value, ok := fieldTakeLE(&d.in, width)
		if !ok {
			return 0, errFieldBad
		}
		return value, nil
	case fieldFixedXOR:
		b, ok := d.take(1)
		if !ok {
			return 0, errFieldBad
		}
		lead, trail := int(b[0]>>4), int(b[0]&15)
		if lead == width && trail == 0 {
			return s.prev, nil
		}
		mid := width - (lead + trail)
		if mid <= 0 {
			return 0, errFieldXOR
		}
		raw, ok := d.take(mid)
		if !ok {
			return 0, errFieldBad
		}
		var x uint64
		for _, b := range raw {
			x = x<<8 | uint64(b)
		}
		return s.prev ^ x<<(trail*8), nil
	}
	code, ok := d.uvarint()
	if !ok {
		return 0, errFieldBad
	}
	switch {
	case code == 1:
		value, ok := fieldTakeLE(&d.in, width)
		if !ok {
			return 0, errFieldBad
		}
		return value, nil
	case code&1 == 0:
		s.prevN += int64(fieldUnzigzag(code >> 1))
		return unscale(width, s.prevN, s.mode-fieldFixedDecimal), nil
	default:
		return 0, errFieldDecimalOdd
	}
}

// bytes reads a string or bytes value in the slot's encoding and appends it
// length-prefixed.
func (d *fieldDecoder) bytes(s *fieldSlot) error {
	if s.mode != fieldStored {
		n, ok := d.uvarint()
		if !ok {
			return errFieldBad
		}
		return d.literal(n)
	}
	code, ok := d.uvarint()
	if !ok {
		return errFieldBad
	}
	if code&1 == 1 {
		n := code >> 1
		if err := d.literal(n); err != nil {
			return err
		}
		if n <= fieldMaxStoredBytes {
			// The value is the n bytes literal just appended.
			s.table.push(d.out[len(d.out)-int(n):], nil)
		}
		return nil
	}
	value, ok := s.table.get(code >> 1)
	if !ok {
		return errFieldMissingValue
	}
	d.out = binary.AppendUvarint(d.out, uint64(len(value)))
	d.out = append(d.out, value...)
	return nil
}

// literal copies n bytes of the payload to the message, length-prefixed.
func (d *fieldDecoder) literal(n uint64) error {
	length, ok := fieldLength(n)
	if !ok {
		return errFieldBad
	}
	value, ok := d.take(length)
	if !ok {
		return errFieldBad
	}
	d.out = binary.AppendUvarint(d.out, n)
	d.out = append(d.out, value...)
	return nil
}

// ---------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------

var fieldHashSeed = maphash.MakeSeed()

func hashFieldBytes(value []byte) uint64 { return maphash.Bytes(fieldHashSeed, value) }

// fieldMix mixes x into the hash h.
func fieldMix(h, x uint64) uint64 {
	return (bits.RotateLeft64(h, 5) ^ x) * 0x517c_c1b7_2722_0a95
}

// fieldNode is a field of the message being encoded: its type, tag and kind,
// its varint or fixed value or its bytes' span, and for a nested message the
// range of its own fields.
type fieldNode struct {
	// ty is the type of the message the field is in, or -1 for one not
	// introduced yet.
	ty    int32
	kind  fieldKind
	tag   uint64
	value uint64
	// start and end span a length-delimited field's value in the message.
	start, end int
	// first and last range the nodes of a nested message's fields.
	first, last int
}

const (
	// fieldSwitchMargin is how much cheaper, in the units of fieldCosts, a
	// candidate must have been than a slot's encoding before the sender
	// switches to it: about half a byte per value.
	fieldSwitchMargin = 32
	// fieldStoreWindow and fieldStoreHits: a string, bytes or message slot
	// starts storing again once this many of a window of its values would have
	// been found in its table.
	fieldStoreWindow = 8
	fieldStoreHits   = 2
	// fieldStopAfter is how many values in a row a storing slot whose table is
	// full may miss it before it stops. While the table has room, misses only
	// fill it.
	fieldStopAfter = 32
	// fieldExpBackoff is how many values a fixed-width slot skips looking for
	// a decimal exponent after a search failed.
	fieldExpBackoff = 16
)

// fieldCosts holds the decaying costs of up to five candidate encodings, in
// eighths of a byte, decaying by an eighth per value.
type fieldCosts [5]uint32

func (c *fieldCosts) update(lens ...int) {
	for i, n := range lens {
		length := uint32(math.MaxUint32 >> 8)
		if n >= 0 && n < math.MaxUint32>>8 {
			length = uint32(n)
		}
		cost := c[i]
		cost -= cost >> 3
		sum := uint64(cost) + uint64(length)*8
		c[i] = uint32(min(sum, math.MaxUint32))
	}
}

// switchTo returns the candidate among the first n to switch to from current,
// if one has been clearly cheaper.
func (c *fieldCosts) switchTo(n, current int) (int, bool) {
	best := 0
	for i := 1; i < n; i++ {
		if c[i] < c[best] {
			best = i
		}
	}
	if best != current && uint64(c[best])+fieldSwitchMargin < uint64(c[current]) {
		return best, true
	}
	return 0, false
}

// fieldStats is what the sender alone tracks about a slot, to choose its
// encoding.
type fieldStats struct {
	costs fieldCosts
	// A fixed-width slot's decimal exponent, its previous value's decimal
	// integer at it, and how long to skip searching for one.
	exp       uint8
	expPrev   int64
	expPrevOK bool
	backoff   uint8
	// index maps the hash of a value of the active table to its number: the
	// slot's own table while storing, and a shadow table while literal, where
	// would-be hits decide when storing pays.
	index  map[uint64]uint64
	shadow fieldTable
	// shadowed says whether the slot keeps a shadow table at all; see
	// fieldMaxShadowed.
	shadowed bool
	seen     uint32
	hits     uint32
	misses   uint32
}

// observe counts a value of a string, bytes or message slot and whether its
// table had it.
func (s *fieldStats) observe(mode uint8, hit bool) {
	if mode == fieldStored {
		if hit {
			s.misses = 0
		} else {
			s.misses++
		}
		return
	}
	s.seen++
	if hit {
		s.hits++
	}
}

type fieldLayoutKey struct {
	ty   uint16
	hash uint64
}

type fieldModeChange struct {
	slot int
	mode uint8
}

// fieldEncoder is one direction's field-compression state, from its sender's
// side. It is not safe for concurrent use.
type fieldEncoder struct {
	shared fieldShared
	stats  []*fieldStats
	// layoutIndex finds a layout the encoder sent, by type and the hash of its
	// tags and kinds; layoutKeys holds each layout's tags and kinds, to confirm
	// a hash match.
	layoutIndex map[fieldLayoutKey]int
	layoutKeys  [][]fieldEntry
	nodes       []fieldNode
	// shadowed counts the slots that keep a shadow table.
	shadowed int
	// held is about how much memory the state holds, in bytes: its slots,
	// layouts and stored values, counted as they come and go, so a sender can
	// reserve what it holds as it grows instead of the most it could ever hold
	// (fieldEncoderMemory).
	held int
	// broken is set when encoding failed partway, after which the state no
	// longer matches the receiver's.
	broken bool

	// Scratch space.
	newKeys map[fieldKey]struct{}
	changes []fieldModeChange
	updates []byte
	layout  []byte
}

func newFieldEncoder() *fieldEncoder {
	return &fieldEncoder{
		shared:      newFieldShared(),
		layoutIndex: map[fieldLayoutKey]int{},
	}
}

// memory estimates the memory the encoder holds now, roughly; it never exceeds
// fieldEncoderMemory.
func (e *fieldEncoder) memory() int {
	total := e.shared.memory()
	for _, stats := range e.stats {
		total += stats.shadow.memory() + len(stats.index)*16 + 64
	}
	for _, key := range e.layoutKeys {
		total += len(key)*16 + 24
	}
	return total
}

// looksLikeText reports whether value reads as text: valid UTF-8 without
// control characters. Such a value is sent as a string even when it also
// parses as a message.
func looksLikeText(value []byte) bool {
	if len(value) == 0 {
		return false
	}
	for _, b := range value {
		if b < 0x20 || b == 0x7f {
			return false
		}
	}
	return utf8.Valid(value)
}

// parsesAsMessage reports whether value parses as a canonical protobuf
// message, its own fields only.
func parsesAsMessage(value []byte) bool {
	input := value
	for len(input) > 0 {
		tag, ok := getCanonicalVarint(&input)
		if !ok || tag>>3 == 0 {
			return false
		}
		switch tag & 7 {
		case 0:
			_, ok = getCanonicalVarint(&input)
		case 1:
			_, ok = fieldTake(&input, 8)
		case 5:
			_, ok = fieldTake(&input, 4)
		case 2:
			var n uint64
			if n, ok = getCanonicalVarint(&input); ok {
				var length int
				if length, ok = fieldLength(n); ok {
					_, ok = fieldTake(&input, length)
				}
			}
		default:
			ok = false
		}
		if !ok {
			return false
		}
	}
	return true
}

// hashFieldEntries hashes a layout's tags and kinds.
func hashFieldEntries(entries []fieldEntry) uint64 {
	var h uint64
	for _, entry := range entries {
		h = fieldMix(fieldMix(h, entry.tag), uint64(entry.kind))
	}
	return h
}

// hashFieldNodes hashes the tags and kinds of nodes, as hashFieldEntries does
// the same entries.
func hashFieldNodes(nodes []fieldNode) uint64 {
	var h uint64
	for i := range nodes {
		h = fieldMix(fieldMix(h, nodes[i].tag), uint64(nodes[i].kind))
	}
	return h
}

// encode encodes message as a FIELD_MESSAGE payload appended to out, or
// returns out unchanged and false when it cannot: the message is not canonical
// protobuf, has too many fields at its top level, or would introduce more slots
// or types than are left. The caller then sends it in another frame.
func (e *fieldEncoder) encode(message, out []byte) ([]byte, bool) {
	if e.broken {
		return out, false
	}
	e.nodes = e.nodes[:0]
	first, last, ok := e.parse(0, message, 0, len(message), 0)
	if !ok || !e.fits() {
		return out, false
	}
	start := len(out)
	out, ok = e.encodeTop(message, first, last, out)
	if !ok {
		// Not reached: fits checked every limit. The state may have changed
		// without the receiver seeing it, so the direction sends no more
		// field-compressed messages.
		e.broken = true
		return out[:start], false
	}
	return out, true
}

// fits reports whether encoding the parsed message stays within the limits on
// slots and types. A field of a type not introduced yet counts as a new slot
// every time, so the count may be high, never low.
func (e *fieldEncoder) fits() bool {
	if e.newKeys == nil {
		e.newKeys = map[fieldKey]struct{}{}
	} else if len(e.newKeys) > 0 {
		clear(e.newKeys)
	}
	slots, types := 0, 0
	for i := range e.nodes {
		node := &e.nodes[i]
		missing := node.ty < 0
		if !missing {
			key := fieldKey{uint16(node.ty), node.kind, node.tag}
			if _, known := e.shared.keys[key]; !known {
				if _, seen := e.newKeys[key]; !seen {
					e.newKeys[key] = struct{}{}
					missing = true
				}
			}
		}
		if missing {
			slots++
			if node.kind == fieldMessage {
				types++
			}
		}
	}
	return len(e.shared.slots)+slots <= fieldMaxSlots && e.shared.types+types <= fieldMaxTypes
}

// classify returns the kind of a length-delimited field tag of type ty (-1 if
// not introduced yet) with value. A field the type has only as a string or
// bytes stays one; otherwise text is a string, a value that parses is a
// message, and anything else is bytes.
func (e *fieldEncoder) classify(ty int32, tag uint64, value []byte) fieldKind {
	var message, bytes bool
	if ty >= 0 {
		_, message = e.shared.keys[fieldKey{uint16(ty), fieldMessage, tag}]
		_, bytes = e.shared.keys[fieldKey{uint16(ty), fieldBytes, tag}]
	}
	if bytes && !message {
		return fieldBytes
	}
	if looksLikeText(value) {
		return fieldBytes
	}
	if message && parsesAsMessage(value) {
		return fieldMessage
	}
	if !bytes && len(value) > 0 && parsesAsMessage(value) {
		return fieldMessage
	}
	return fieldBytes
}

// parse parses the fields of a message of type ty (-1 for a type not
// introduced yet) in buf[start:end] into the arena, and then its nested
// messages, so each message's fields are contiguous. A value that only looked
// like a message, or nests too deeply, becomes bytes.
func (e *fieldEncoder) parse(ty int32, buf []byte, start, end, depth int) (first, last int, ok bool) {
	first = len(e.nodes)
	input := buf[start:end]
	for len(input) > 0 {
		node, ok := e.parseField(ty, &input, end)
		if !ok {
			return 0, 0, false
		}
		e.nodes = append(e.nodes, node)
	}
	last = len(e.nodes)
	if last-first > fieldMaxLayoutFields {
		return 0, 0, false
	}
	for i := first; i < last; i++ {
		node := e.nodes[i]
		if node.kind != fieldMessage {
			continue
		}
		child := int32(-1)
		if node.ty >= 0 {
			if slot, known := e.shared.keys[fieldKey{uint16(node.ty), fieldMessage, node.tag}]; known {
				child = int32(e.shared.slots[slot].child)
			}
		}
		mark := len(e.nodes)
		var f, l int
		parsed := false
		if depth < fieldMaxDepth {
			f, l, parsed = e.parse(child, buf, node.start, node.end, depth+1)
		}
		if parsed {
			e.nodes[i].first, e.nodes[i].last = f, l
		} else {
			e.nodes = e.nodes[:mark]
			e.nodes[i].kind = fieldBytes
		}
	}
	return first, last, true
}

// parseField parses one field from input, which ends at end in the message's
// buffer.
func (e *fieldEncoder) parseField(ty int32, input *[]byte, end int) (fieldNode, bool) {
	tag, ok := getCanonicalVarint(input)
	if !ok || tag>>3 == 0 {
		return fieldNode{}, false
	}
	node := fieldNode{ty: ty, tag: tag, kind: fieldVarint}
	switch tag & 7 {
	case 0:
		if node.value, ok = getCanonicalVarint(input); !ok {
			return fieldNode{}, false
		}
	case 1:
		node.kind = fieldI64
		if node.value, ok = fieldTakeLE(input, 8); !ok {
			return fieldNode{}, false
		}
	case 5:
		node.kind = fieldI32
		if node.value, ok = fieldTakeLE(input, 4); !ok {
			return fieldNode{}, false
		}
	case 2:
		n, ok := getCanonicalVarint(input)
		length, fits := fieldLength(n)
		if !ok || !fits {
			return fieldNode{}, false
		}
		node.start = end - len(*input)
		value, ok := fieldTake(input, length)
		if !ok {
			return fieldNode{}, false
		}
		node.end = node.start + length
		node.kind = e.classify(ty, tag, value)
	default:
		return fieldNode{}, false
	}
	return node, true
}

// proposeFieldMode returns the encoding a slot should switch to before the next
// message, if any.
func proposeFieldMode(slot *fieldSlot, stats *fieldStats) (uint8, bool) {
	switch slot.kind {
	case fieldVarint:
		m, ok := stats.costs.switchTo(5, int(slot.mode))
		return uint8(m), ok
	case fieldI64, fieldI32:
		current := int(min(slot.mode, fieldFixedDecimal))
		best, ok := stats.costs.switchTo(3, current)
		if !ok {
			best = current
		}
		mode := uint8(best)
		if best == int(fieldFixedDecimal) {
			mode = fieldFixedDecimal + stats.exp
		}
		return mode, mode != slot.mode
	default:
		switch {
		case slot.mode == fieldLiteral && stats.seen >= fieldStoreWindow:
			store := stats.hits >= fieldStoreHits
			stats.seen, stats.hits = 0, 0
			return fieldStored, store
		case slot.mode == fieldStored && stats.misses >= fieldStopAfter && slot.tableFull():
			return fieldLiteral, true
		}
		return 0, false
	}
}

// announce decides each slot's encoding for the next message, switches the
// slots that change, and writes their announcements into e.updates: their
// count, then each slot's number and new encoding.
func (e *fieldEncoder) announce() {
	e.updates = e.updates[:0]
	e.changes = e.changes[:0]
	for i := range e.shared.slots {
		if mode, ok := proposeFieldMode(&e.shared.slots[i], e.stats[i]); ok {
			e.changes = append(e.changes, fieldModeChange{i, mode})
		}
	}
	e.changes = slices.DeleteFunc(e.changes, func(c fieldModeChange) bool {
		// A slot that switches empties its table.
		var table int
		if t := e.shared.slots[c.slot].table; t != nil {
			table = t.cost()
		}
		announced := e.shared.announce(c.slot, c.mode)
		if announced {
			e.held -= table
		}
		return !announced
	})
	for _, c := range e.changes {
		if e.shared.slots[c.slot].kind.stores() {
			// Both sides start a storing slot from an empty table.
			stats := e.stats[c.slot]
			e.held -= stats.shadow.cost()
			clear(stats.index)
			stats.shadow.clear()
			stats.seen, stats.hits, stats.misses = 0, 0, 0
		}
	}
	if len(e.changes) == 0 {
		return
	}
	e.updates = binary.AppendUvarint(e.updates, uint64(len(e.changes)))
	for _, c := range e.changes {
		e.updates = binary.AppendUvarint(e.updates, uint64(c.slot))
		e.updates = append(e.updates, c.mode)
	}
}

// slot returns the slot of tag with kind in type ty, introduced if new, with
// its sender statistics.
func (e *fieldEncoder) slot(ty uint16, tag uint64, kind fieldKind) (uint16, bool) {
	slot, ok := e.shared.slot(ty, tag, kind)
	if !ok {
		return 0, false
	}
	for len(e.stats) < len(e.shared.slots) {
		shadowed := kind.stores() && e.shadowed < fieldMaxShadowed
		if shadowed {
			e.shadowed++
		}
		stats := &fieldStats{shadowed: shadowed}
		if kind.stores() {
			stats.index = map[uint64]uint64{}
		}
		e.stats = append(e.stats, stats)
		e.held += fieldSlotCost
	}
	return slot, true
}

// lookupLayout returns the position of the layout the encoder sent for the
// fields nodes[first:last] of type ty, if it still holds it.
func (e *fieldEncoder) lookupLayout(ty uint16, first, last int) (int, bool) {
	nodes := e.nodes[first:last]
	hash := hashFieldNodes(nodes)
	pos, ok := e.layoutIndex[fieldLayoutKey{ty, hash}]
	if !ok || pos >= len(e.layoutKeys) {
		return 0, false
	}
	key := e.layoutKeys[pos]
	if len(key) != len(nodes) {
		return 0, false
	}
	for i := range nodes {
		if key[i].tag != nodes[i].tag || key[i].kind != nodes[i].kind {
			return 0, false
		}
	}
	return pos, true
}

// appendLayout appends the body of a new layout of the fields nodes[first:last]:
// a count, then each field's tag and, for length-delimited fields, kind.
func (e *fieldEncoder) appendLayout(dst []byte, first, last int) []byte {
	nodes := e.nodes[first:last]
	dst = binary.AppendUvarint(dst, uint64(len(nodes)))
	for i := range nodes {
		dst = binary.AppendUvarint(dst, nodes[i].tag)
		switch nodes[i].kind {
		case fieldBytes:
			dst = append(dst, 0)
		case fieldMessage:
			dst = append(dst, 1)
		}
	}
	return dst
}

// introduce makes the new layout of the fields nodes[first:last] of type ty the
// encoder's own: its slots are introduced and it takes the next position of the
// layout table, like the receiver does when it reads the layout.
func (e *fieldEncoder) introduce(ty uint16, first, last int) (*fieldLayout, bool) {
	nodes := e.nodes[first:last]
	key := make([]fieldEntry, len(nodes))
	steps := make([]fieldStep, len(nodes))
	for i := range nodes {
		key[i] = fieldEntry{nodes[i].tag, nodes[i].kind}
		slot, ok := e.slot(ty, nodes[i].tag, nodes[i].kind)
		if !ok {
			return nil, false
		}
		steps[i] = newFieldStep(nodes[i].tag, slot)
	}
	pos := e.shared.nextLayout
	if pos < len(e.layoutKeys) && pos < len(e.shared.layouts) {
		old := e.layoutKeys[pos]
		e.held -= fieldLayoutCost + len(old)*fieldLayoutFieldCost
		oldKey := fieldLayoutKey{e.shared.layouts[pos].ty, hashFieldEntries(old)}
		if e.layoutIndex[oldKey] == pos {
			delete(e.layoutIndex, oldKey)
		}
	}
	e.held += fieldLayoutCost + len(key)*fieldLayoutFieldCost
	layout := &fieldLayout{ty: ty, steps: steps}
	e.shared.pushLayout(layout)
	if pos < len(e.layoutKeys) {
		e.layoutKeys[pos] = key
	} else {
		e.layoutKeys = append(e.layoutKeys, key)
	}
	e.layoutIndex[fieldLayoutKey{ty, hashFieldEntries(key)}] = pos
	return layout, true
}

// encodeTop encodes the direction's message, nodes[first:last]. The receiver
// reads the layout, which may introduce slots, before the announcements, so the
// encoder introduces them in that order too: an announcement that changes how
// many slots store would otherwise change the encoding a new slot starts with
// on one side only.
func (e *fieldEncoder) encodeTop(buf []byte, first, last int, out []byte) ([]byte, bool) {
	var reference uint64
	var layout *fieldLayout
	e.layout = e.layout[:0]
	if pos, known := e.lookupLayout(0, first, last); known {
		reference = uint64(pos) + 1
		layout = e.shared.layouts[pos]
	} else {
		e.layout = e.appendLayout(e.layout, first, last)
		var ok bool
		if layout, ok = e.introduce(0, first, last); !ok {
			return out, false
		}
	}
	e.announce()
	flag := reference << 1
	if len(e.updates) > 0 {
		flag |= 1
	}
	out = binary.AppendUvarint(out, flag)
	out = append(out, e.layout...)
	out = append(out, e.updates...)
	return e.encodeFields(layout, buf, first, last, out)
}

// encodeNested encodes a nested message of type ty, nodes[first:last].
func (e *fieldEncoder) encodeNested(ty uint16, buf []byte, first, last int, out []byte) ([]byte, bool) {
	var layout *fieldLayout
	if pos, known := e.lookupLayout(ty, first, last); known {
		out = binary.AppendUvarint(out, uint64(pos)+1)
		layout = e.shared.layouts[pos]
	} else {
		out = binary.AppendUvarint(out, 0)
		out = e.appendLayout(out, first, last)
		var ok bool
		if layout, ok = e.introduce(ty, first, last); !ok {
			return out, false
		}
	}
	return e.encodeFields(layout, buf, first, last, out)
}

func (e *fieldEncoder) encodeFields(layout *fieldLayout, buf []byte, first, last int, out []byte) ([]byte, bool) {
	if len(layout.steps) != last-first {
		return out, false
	}
	for i := range layout.steps {
		var ok bool
		if out, ok = e.encodeField(int(layout.steps[i].slot), e.nodes[first+i], buf, out); !ok {
			return out, false
		}
	}
	return out, true
}

func (e *fieldEncoder) encodeField(slot int, node fieldNode, buf, out []byte) ([]byte, bool) {
	s := &e.shared.slots[slot]
	stats := e.stats[slot]
	switch s.kind {
	case fieldVarint:
		v := node.value
		d := v - s.prev
		zd := fieldUnzigzag(v) - fieldUnzigzag(s.prev)
		codes := [5]uint64{v, fieldZigzag(d), fieldZigzag(d - s.delta), fieldZigzag(zd), fieldZigzag(zd - s.zigzagDelta)}
		out = binary.AppendUvarint(out, codes[s.mode])
		stats.costs.update(
			protowire.SizeVarint(codes[0]), protowire.SizeVarint(codes[1]), protowire.SizeVarint(codes[2]),
			protowire.SizeVarint(codes[3]), protowire.SizeVarint(codes[4]),
		)
		s.prev, s.delta, s.zigzagDelta = v, d, zd
		return out, true
	case fieldI64, fieldI32:
		return encodeFieldFixed(s, stats, s.kind.width(), node.value, out), true
	}
	value := buf[node.start:node.end]
	limit := fieldMaxStoredBytes
	if s.kind == fieldMessage {
		limit = fieldMaxStoredMessage
	}
	var hash uint64
	hashed := len(value) <= limit
	if hashed {
		hash = hashFieldBytes(value)
	}
	table, mode, kind, child := s.table, s.mode, s.kind, s.child
	if mode != fieldStored {
		table = &stats.shadow
	}
	age, hit := uint64(0), false
	if hashed {
		if number, found := stats.index[hash]; found {
			if a, live := table.age(number); live {
				if stored, _ := table.get(a); bytes.Equal(stored, value) {
					age, hit = a, true
				}
			}
		}
	}
	stats.observe(mode, hit)
	switch {
	case kind == fieldBytes && mode == fieldStored && hit:
		out = binary.AppendUvarint(out, age<<1)
	case kind == fieldBytes && mode == fieldStored:
		out = binary.AppendUvarint(out, uint64(len(value))<<1|1)
		out = append(out, value...)
	case kind == fieldBytes:
		out = binary.AppendUvarint(out, uint64(len(value)))
		out = append(out, value...)
	case mode == fieldStored && hit:
		out = binary.AppendUvarint(out, age+1)
	default:
		if mode == fieldStored {
			out = append(out, 0)
		}
		var ok bool
		// The nested layouts may introduce slots, so the slots are found
		// again afterwards.
		if out, ok = e.encodeNested(child, buf, node.first, node.last, out); !ok {
			return out, false
		}
	}
	if hashed && !hit {
		e.remember(slot, mode == fieldStored, value, hash)
	}
	return out, true
}

// remember stores value, which hashes to hash, in the slot's table while it
// stores, or in its shadow table while it is literal, and indexes it.
func (e *fieldEncoder) remember(slot int, stored bool, value []byte, hash uint64) {
	stats := e.stats[slot]
	if !stored && !stats.shadowed {
		return
	}
	table := &stats.shadow
	if stored {
		table = e.shared.slots[slot].table
	}
	number := table.inserted
	var dropped, droppedBytes int
	if stored {
		dropped, droppedBytes = table.push(value, stats.index)
	} else {
		dropped, droppedBytes = table.pushWithin(value, stats.index, fieldShadowEntries, fieldShadowBytes)
	}
	e.held += len(value) + fieldEntryCost - droppedBytes - dropped*fieldEntryCost
	stats.index[hash] = number
}

// encodeFieldFixed writes a double's or float's bits in the slot's encoding,
// and updates the sender's view.
func encodeFieldFixed(s *fieldSlot, stats *fieldStats, width int, value uint64, out []byte) []byte {
	x := value ^ s.prev
	control, mid := xorControl(x, width)
	switch s.mode {
	case fieldFixedRaw:
		out = appendFieldLE(out, value, width)
	case fieldFixedXOR:
		out = append(out, control)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], x>>(uint(control&15)*8))
		out = append(out, b[8-mid:]...)
	default:
		if n, ok := exactDecimal(width, value, s.mode-fieldFixedDecimal); ok {
			out = binary.AppendUvarint(out, fieldZigzag(uint64(n-s.prevN))<<1)
			s.prevN = n
		} else {
			out = append(out, 1)
			out = appendFieldLE(out, value, width)
		}
	}
	// The sender's view: the decimal candidate at its own exponent.
	n, exact := exactDecimal(width, value, stats.exp)
	decimalLen := width + 1
	if exact {
		prev := int64(0)
		if stats.expPrevOK {
			prev = stats.expPrev
		}
		decimalLen = protowire.SizeVarint(fieldZigzag(uint64(n-prev)) << 1)
	}
	stats.costs.update(width, mid+1, decimalLen)
	stats.expPrev, stats.expPrevOK = n, exact
	if !exact {
		if stats.backoff > 0 {
			stats.backoff--
		} else {
			found := false
			for exp := uint8(0); exp <= fieldMaxExp; exp++ {
				if n, ok := exactDecimal(width, value, exp); ok {
					stats.exp, stats.expPrev, stats.expPrevOK = exp, n, true
					found = true
					break
				}
			}
			if !found {
				stats.backoff = fieldExpBackoff
			}
		}
	}
	s.prev = value
	return out
}
