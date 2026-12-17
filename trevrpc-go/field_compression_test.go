package trevrpc

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func fieldTag(dst []byte, field, wire uint64) []byte {
	return binary.AppendUvarint(dst, field<<3|wire)
}

func fieldLengthDelimited(dst []byte, field uint64, value []byte) []byte {
	dst = fieldTag(dst, field, 2)
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

// cents is n / 100 as a double, from a small integer.
func cents(n uint32) float64 { return float64(n) / 100 }

// randomFieldMessage returns a random canonical message: varints, doubles,
// floats, strings, bytes and nested messages, with fields repeated and values
// that repeat across messages.
func randomFieldMessage(rng *rand.Rand, depth int) []byte {
	var m []byte
	for range rng.IntN(8) {
		field := uint64(rng.IntN(6) + 1)
		kinds := 5
		if depth < 3 {
			kinds = 6
		}
		switch rng.IntN(kinds) {
		case 0:
			m = fieldTag(m, field, 0)
			var value uint64
			switch rng.IntN(3) {
			case 0:
				value = uint64(rng.IntN(4))
			case 1:
				value = uint64(rng.IntN(1000)) + 1_790_000_000_000
			default:
				value = rng.Uint64()
			}
			m = binary.AppendUvarint(m, value)
		case 1:
			m = fieldTag(m, field, 1)
			var bits uint64
			switch rng.IntN(4) {
			case 0:
				bits = math.Float64bits(cents(uint32(rng.IntN(100_000))))
			case 1:
				bits = math.Float64bits(math.NaN())
			case 2:
				bits = math.Float64bits(math.Copysign(0, -1))
			default:
				bits = rng.Uint64()
			}
			m = binary.LittleEndian.AppendUint64(m, bits)
		case 2:
			m = fieldTag(m, field, 5)
			tenths := float32(rng.IntN(1000)) / 10
			m = binary.LittleEndian.AppendUint32(m, math.Float32bits(tenths))
		case 3:
			var value []byte
			switch rng.IntN(3) {
			case 0:
				value = fmt.Appendf(nil, "value-%d", rng.IntN(5))
			case 1:
				value = make([]byte, rng.IntN(80))
				for i := range value {
					value[i] = byte(rng.Uint32())
				}
			default:
				value = []byte("line one\nline two")
			}
			m = fieldLengthDelimited(m, field, value)
		case 4:
			// A long string, past every stored-value limit.
			m = fieldLengthDelimited(m, field, bytes.Repeat([]byte{'x'}, rng.IntN(200)+100))
		default:
			m = fieldLengthDelimited(m, field, randomFieldMessage(rng, depth+1))
		}
	}
	return m
}

// fieldRoundTrip encodes messages as one direction and decodes them, checking
// every message round-trips; it returns the payload sizes.
func fieldRoundTrip(t *testing.T, messages [][]byte) []int {
	t.Helper()
	sender, receiver := newFieldEncoder(), newFieldDecoder()
	sizes := make([]int, len(messages))
	for i, message := range messages {
		payload, ok := sender.encode(message, nil)
		if !ok {
			t.Fatalf("message %d was declined", i)
		}
		output, err := receiver.decode(payload, 1<<20, nil)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if !bytes.Equal(output, message) {
			t.Fatalf("message %d: decoded %x, want %x", i, output, message)
		}
		if receiver.memory() > fieldDecoderMemory || sender.memory() > fieldEncoderMemory {
			t.Fatalf("message %d: memory %d and %d exceed %d and %d", i, receiver.memory(), sender.memory(), fieldDecoderMemory, fieldEncoderMemory)
		}
		if sender.held <= 0 || sender.held > fieldEncoderMemory {
			t.Fatalf("message %d: the sender holds %d bytes, past %d", i, sender.held, fieldEncoderMemory)
		}
		sizes[i] = len(payload)
	}
	return sizes
}

func TestFieldRandomMessagesRoundTrip(t *testing.T) {
	for seed := range uint64(40) {
		rng := rand.New(rand.NewPCG(seed, 1))
		sender, receiver := newFieldEncoder(), newFieldDecoder()
		for i := range 300 {
			original := randomFieldMessage(rng, 0)
			payload, ok := sender.encode(original, nil)
			if !ok {
				// Random structures use up the slots; nothing else may decline a
				// canonical message.
				if len(sender.shared.slots)+64 <= fieldMaxSlots && sender.shared.types+16 <= fieldMaxTypes {
					t.Fatalf("seed %d, message %d: declined with %d slots and %d types", seed, i, len(sender.shared.slots), sender.shared.types)
				}
				if len(payload) != 0 {
					t.Fatalf("seed %d, message %d: declined with output %x", seed, i, payload)
				}
				continue
			}
			output, err := receiver.decode(payload, 1<<20, nil)
			if err != nil {
				t.Fatalf("seed %d, message %d: %v", seed, i, err)
			}
			if !bytes.Equal(output, original) {
				t.Fatalf("seed %d, message %d: decoded %x, want %x", seed, i, output, original)
			}
			if receiver.memory() > fieldDecoderMemory || sender.memory() > fieldEncoderMemory {
				t.Fatalf("seed %d, message %d: memory %d and %d", seed, i, receiver.memory(), sender.memory())
			}
			if sender.held <= 0 || sender.held > fieldEncoderMemory {
				t.Fatalf("seed %d, message %d: the sender holds %d bytes, past %d", seed, i, sender.held, fieldEncoderMemory)
			}
		}
	}
}

func TestFieldCorrelatedStreamShrinks(t *testing.T) {
	// A clock, a price in cents, a constant name and a repeated nested label.
	messages := make([][]byte, 500)
	for i := range messages {
		var m []byte
		m = fieldLengthDelimited(m, 1, []byte("AAPL1"))
		m = fieldTag(m, 2, 0)
		m = binary.AppendUvarint(m, 1_790_000_000_000+uint64(i)*1000)
		m = fieldTag(m, 3, 1)
		m = binary.LittleEndian.AppendUint64(m, math.Float64bits(cents(uint32(10_000+i%7))))
		var label []byte
		label = fieldLengthDelimited(label, 1, []byte("host"))
		label = fieldLengthDelimited(label, 2, []byte("web-01"))
		messages[i] = fieldLengthDelimited(m, 4, label)
	}
	sizes := fieldRoundTrip(t, messages)
	if raw, last := len(messages[499]), sizes[499]; last*4 > raw {
		t.Fatalf("%d of %d bytes", last, raw)
	}
}

func TestFieldEncoderDeclinesWhatItCannotReproduce(t *testing.T) {
	encoder := newFieldEncoder()
	// An overlong varint, a group, a truncated field, field number 0.
	for _, message := range [][]byte{{0x08, 0x81, 0x00}, {0x0b, 0x0c}, {0x0a, 0x05, 'a'}, {0x00, 0x01}} {
		out, ok := encoder.encode(message, nil)
		if ok || len(out) != 0 {
			t.Fatalf("%x: ok %v, output %x", message, ok, out)
		}
	}
	// Then encodes normally.
	if _, ok := encoder.encode([]byte{0x08, 0x01}, nil); !ok {
		t.Fatal("a later message was declined")
	}
	// A failed encode leaves what the caller had in out alone.
	prefix := []byte("keep")
	out, ok := encoder.encode([]byte{0x0b, 0x0c}, slices.Clone(prefix))
	if ok || !bytes.Equal(out, prefix) {
		t.Fatalf("ok %v, output %q", ok, out)
	}
}

func TestFieldNestedMessageLengthsWiden(t *testing.T) {
	var messages [][]byte
	for _, n := range []int{125, 126, 127, 128, 300, 20_000} {
		nested := fieldLengthDelimited(nil, 1, bytes.Repeat([]byte{0xff}, n))
		messages = append(messages, fieldLengthDelimited(nil, 6, nested))
	}
	fieldRoundTrip(t, messages)
}

func TestFieldStoringStartsAndStops(t *testing.T) {
	// 400 random IDs, then four values repeating, then random IDs again.
	rng := rand.New(rand.NewPCG(7, 1))
	messages := make([][]byte, 1600)
	for i := range messages {
		var value [8]byte
		if i >= 400 && i < 1200 {
			binary.LittleEndian.PutUint64(value[:], uint64(i%4))
		} else {
			binary.LittleEndian.PutUint64(value[:], rng.Uint64())
		}
		messages[i] = fieldLengthDelimited(nil, 5, value[:])
	}
	sizes := fieldRoundTrip(t, messages)
	// Stored again: a layout reference and a value reference.
	if sizes[1199] != 2 {
		t.Fatalf("size %d, sizes %v", sizes[1199], sizes[1190:1200])
	}
	// Back to literals: the reference, the length and eight bytes.
	if sizes[1599] != 10 {
		t.Fatalf("size %d, sizes %v", sizes[1599], sizes[1590:])
	}
}

// TestFieldAnnouncementsFollowTheLayout pins the order in which an encoder
// applies a slot's change of encoding and introduces the slots of a new
// layout: the receiver reads the layout first, and the number of slots that
// store decides the encoding a new slot starts with.
func TestFieldAnnouncementsFollowTheLayout(t *testing.T) {
	for _, stopping := range []bool{true, false} {
		t.Run(fmt.Sprintf("stopping=%v", stopping), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(3, 3))
			sender, receiver := newFieldEncoder(), newFieldDecoder()
			// message has fields 1 to fields, which are constant but the
			// sixteenth, whose value is random or the constant "shadow".
			message := func(fields int, random bool) []byte {
				var m []byte
				for field := 1; field <= fields; field++ {
					value := []byte("constant-" + strconv.Itoa(field))
					if field == 16 {
						value = []byte("shadow")
						if random {
							value = binary.LittleEndian.AppendUint64(nil, rng.Uint64())
						}
					}
					m = fieldLengthDelimited(m, uint64(field), value)
				}
				return m
			}
			send := func(m []byte) {
				t.Helper()
				payload, ok := sender.encode(m, nil)
				if !ok {
					t.Fatal("declined")
				}
				output, err := receiver.decode(payload, 1<<20, nil)
				if err != nil || !bytes.Equal(output, m) {
					t.Fatalf("decoded %x, %v; want %x", output, err, m)
				}
			}
			// The first sixteen string slots store, the sixteenth of them
			// without a hit, which makes the sender announce that it stops
			// storing it once its table is full, with every value a miss.
			for range fieldMaxTableEntries {
				send(message(16, true))
			}
			if stopping {
				// That announcement comes with a message that has a new field,
				// whose slot starts literal on the receiver's side, where it
				// follows the layout, and on the sender's, where the slot that
				// stops is still counted.
				send(message(17, true))
				if mode := sender.shared.slots[16].mode; mode != fieldLiteral {
					t.Fatalf("the new slot started in mode %d, want literal", mode)
				}
				return
			}
			// The sixteenth slot, now literal, sees its values hit its shadow
			// table, which makes the sender want to announce that it stores
			// again, with a message that has a new field. The new slot starts
			// storing, since only fifteen do when the receiver reads the layout,
			// and the announcement, which would make a seventeenth store, is
			// not made.
			for range 8 {
				send(message(16, false))
			}
			send(message(17, false))
			if mode := sender.shared.slots[16].mode; mode != fieldStored {
				t.Fatalf("the new slot started in mode %d, want stored", mode)
			}
			if mode := sender.shared.slots[15].mode; mode != fieldLiteral {
				t.Fatalf("the sixteenth slot is in mode %d, want literal", mode)
			}
		})
	}
}

func TestFieldTooLargeStopsDecoding(t *testing.T) {
	var message []byte
	for range 50 {
		message = fieldLengthDelimited(message, 1, bytes.Repeat([]byte{'z'}, 60))
	}
	payload, ok := newFieldEncoder().encode(message, nil)
	if !ok {
		t.Fatal("declined")
	}
	if _, err := newFieldDecoder().decode(payload, 1000, nil); !errors.Is(err, errFieldTooLarge) {
		t.Fatalf("limit 1000: %v", err)
	}
	if output, err := newFieldDecoder().decode(payload, len(message), nil); err != nil || !bytes.Equal(output, message) {
		t.Fatalf("limit %d: %v", len(message), err)
	}
	// The limit counts from where the output starts.
	prefix := []byte("prefix")
	output, err := newFieldDecoder().decode(payload, len(message), slices.Clone(prefix))
	if err != nil || !bytes.Equal(output, append(prefix, message...)) {
		t.Fatalf("with a prefix: %v", err)
	}
}

func TestFieldDecoderIsUnusableAfterAnError(t *testing.T) {
	encoder, decoder := newFieldEncoder(), newFieldDecoder()
	payload, _ := encoder.encode([]byte{0x08, 0x01}, nil)
	if _, err := decoder.decode(payload[:len(payload)-1], 1<<10, nil); err == nil {
		t.Fatal("a truncated payload decoded")
	}
	if _, err := decoder.decode(payload, 1<<10, nil); err == nil {
		t.Fatal("a payload decoded after an error")
	}
}

func TestFieldCorruptPayloadsNeverPanic(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 1))
	payloads := make([][]byte, 200)
	encoder := newFieldEncoder()
	for i := range payloads {
		payload, ok := encoder.encode(randomFieldMessage(rng, 0), nil)
		if !ok {
			t.Fatalf("message %d was declined", i)
		}
		payloads[i] = payload
	}
	for trial := range 2000 {
		decoder := newFieldDecoder()
		corruptAt := rng.IntN(len(payloads))
		for i, payload := range payloads {
			payload = slices.Clone(payload)
			if i == corruptAt && len(payload) > 0 {
				switch trial % 3 {
				case 0:
					payload[rng.IntN(len(payload))] ^= 1 << rng.IntN(8)
				case 1:
					payload = payload[:rng.IntN(len(payload))]
				default:
					payload = append(payload, byte(rng.Uint32()))
				}
			}
			if _, err := decoder.decode(payload, 1<<16, nil); err != nil {
				break
			}
			if decoder.memory() > fieldDecoderMemory {
				t.Fatalf("trial %d: memory %d", trial, decoder.memory())
			}
		}
	}
}

func TestFieldVarints(t *testing.T) {
	for _, x := range []uint64{0, 1, 127, 128, 300, math.MaxUint32, math.MaxUint64} {
		encoded := binary.AppendUvarint(nil, x)
		input := encoded
		if got, ok := getCanonicalVarint(&input); !ok || got != x || len(input) != 0 {
			t.Fatalf("%d: got %d, %v", x, got, ok)
		}
		if fieldUnzigzag(fieldZigzag(x)) != x {
			t.Fatalf("%d does not survive zigzag", x)
		}
	}
	for name, test := range map[string]struct {
		in        []byte
		canonical bool
		value     uint64
		ok        bool
	}{
		"overlong":  {[]byte{0x80, 0x00}, false, 0, true},
		"too big":   {[]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, false, 0, false},
		"ten bytes": {[]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, true, math.MaxUint64, true},
		"eleven":    {[]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}, false, 0, false},
		"truncated": {[]byte{0x80}, false, 0, false},
		"empty":     {nil, false, 0, false},
	} {
		input := test.in
		value, ok := getVarint(&input)
		if ok != test.ok || (ok && value != test.value) {
			t.Fatalf("%s: getVarint = %d, %v", name, value, ok)
		}
		input = test.in
		if _, ok := getCanonicalVarint(&input); ok != (test.ok && test.canonical) {
			t.Fatalf("%s: getCanonicalVarint ok = %v", name, ok)
		}
	}
}

func TestFieldDecimalsUseBinaryRounding(t *testing.T) {
	// n / 10^e in binary64, and for a float rounded again to binary32.
	for _, test := range []struct {
		width int
		n     int64
		exp   uint8
		want  uint64
	}{
		{8, 12345, 2, math.Float64bits(123.45)},
		{8, -1, 9, math.Float64bits(-1e-9)},
		{4, 12345, 2, uint64(math.Float32bits(float32(123.45)))},
		{4, 1, 1, uint64(math.Float32bits(float32(0.1)))},
		{8, 0, 3, 0},
	} {
		if got := unscale(test.width, test.n, test.exp); got != test.want {
			t.Fatalf("unscale(%d, %d, %d) = %x, want %x", test.width, test.n, test.exp, got, test.want)
		}
		if n, ok := exactDecimal(test.width, test.want, test.exp); !ok || n != test.n {
			t.Fatalf("exactDecimal(%d, %x, %d) = %d, %v; want %d", test.width, test.want, test.exp, n, ok, test.n)
		}
	}
	for _, bits := range []uint64{math.Float64bits(math.NaN()), math.Float64bits(math.Inf(1)), math.Float64bits(math.Copysign(0, -1)), math.Float64bits(1e300)} {
		if n, ok := exactDecimal(8, bits, 2); ok {
			t.Fatalf("exactDecimal(%x) = %d", bits, n)
		}
	}
}

func TestFieldTableDropsTheOldestValues(t *testing.T) {
	var table fieldTable
	index := map[uint64]uint64{}
	for i := range 300 {
		value := fmt.Appendf(nil, "value-%03d", i)
		number := table.inserted
		table.push(value, index)
		index[hashFieldBytes(value)] = number
		if table.len() > fieldMaxTableEntries || table.bytes > fieldMaxTableBytes {
			t.Fatalf("after %d values: %d entries, %d bytes", i+1, table.len(), table.bytes)
		}
		if got, ok := table.get(0); !ok || !bytes.Equal(got, value) {
			t.Fatalf("newest = %q, %v", got, ok)
		}
	}
	if table.len() != fieldMaxTableEntries || len(index) != fieldMaxTableEntries {
		t.Fatalf("%d entries, %d indexed", table.len(), len(index))
	}
	if age, ok := table.age(299); !ok || age != 0 {
		t.Fatalf("age(299) = %d, %v", age, ok)
	}
	if _, ok := table.age(299 - fieldMaxTableEntries); ok {
		t.Fatal("a dropped value is still found")
	}
	// Large values drop several at once.
	table.push(bytes.Repeat([]byte{'x'}, fieldMaxTableBytes), index)
	if table.len() != 1 || table.bytes != fieldMaxTableBytes {
		t.Fatalf("%d entries, %d bytes", table.len(), table.bytes)
	}
}

// ---------------------------------------------------------------------------
// Golden vectors
// ---------------------------------------------------------------------------

// loadFieldVectors reads testdata/fields-golden-vectors.txt: the entry names in
// file order and their values.
func loadFieldVectors(t testing.TB) (names []string, vectors map[string][]byte) {
	t.Helper()
	data, err := os.ReadFile("../testdata/fields-golden-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	vectors = map[string][]byte{}
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, " =")
		if !ok {
			t.Fatalf("malformed line %q", line)
		}
		decoded, err := hex.DecodeString(strings.TrimSpace(value))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		names = append(names, name)
		vectors[name] = decoded
	}
	if len(vectors) == 0 {
		t.Fatal("the fixture is empty")
	}
	return names, vectors
}

// fieldVectorNames returns the names of the sequences of kind, in file order.
func fieldVectorNames(names []string, kind string) []string {
	var sequences []string
	for _, name := range names {
		parts := strings.Split(name, ".")
		if parts[0] == kind && !slices.Contains(sequences, parts[1]) {
			sequences = append(sequences, parts[1])
		}
	}
	return sequences
}

// fieldVectorSequence returns the payloads and messages of sequence prefix, in
// order; a sequence without messages has none.
func fieldVectorSequence(vectors map[string][]byte, prefix string) (payloads, messages [][]byte) {
	for i := 0; ; i++ {
		payload, ok := vectors[fmt.Sprintf("%s.%d.payload", prefix, i)]
		if !ok {
			return payloads, messages
		}
		payloads = append(payloads, payload)
		messages = append(messages, vectors[fmt.Sprintf("%s.%d.message", prefix, i)])
	}
}

func TestFieldDecoderFollowsTheGoldenVectors(t *testing.T) {
	names, vectors := loadFieldVectors(t)
	checked := 0
	for _, name := range fieldVectorNames(names, "fields") {
		payloads, messages := fieldVectorSequence(vectors, "fields."+name)
		decoder := newFieldDecoder()
		for i, payload := range payloads {
			got, err := decoder.decode(payload, DefaultMaxFrameSize, nil)
			if err != nil {
				t.Fatalf("fields.%s.%d: %v", name, i, err)
			}
			if !bytes.Equal(got, messages[i]) {
				t.Fatalf("fields.%s.%d: decoded %x, want %x", name, i, got, messages[i])
			}
			checked++
		}
	}
	for _, name := range fieldVectorNames(names, "bad") {
		payloads, _ := fieldVectorSequence(vectors, "bad."+name)
		decoder := newFieldDecoder()
		for i, payload := range payloads[:len(payloads)-1] {
			if _, err := decoder.decode(payload, DefaultMaxFrameSize, nil); err != nil {
				t.Fatalf("bad.%s.%d: %v", name, i, err)
			}
		}
		_, err := decoder.decode(payloads[len(payloads)-1], DefaultMaxFrameSize, nil)
		if _, invalid := errors.AsType[fieldError](err); !invalid {
			t.Fatalf("bad.%s: the last payload was accepted or failed otherwise: %v", name, err)
		}
		checked++
	}
	if checked <= 100 {
		t.Fatalf("checked only %d vectors", checked)
	}
}

func TestFieldMessagePastTheLimitIsTooLarge(t *testing.T) {
	_, vectors := loadFieldVectors(t)
	payloads, messages := fieldVectorSequence(vectors, "fields.nested")
	if _, err := newFieldDecoder().decode(payloads[0], len(messages[0])-1, nil); !errors.Is(err, errFieldTooLarge) {
		t.Fatalf("one byte below: %v", err)
	}
	if _, err := newFieldDecoder().decode(payloads[0], len(messages[0]), nil); err != nil {
		t.Fatalf("at the limit: %v", err)
	}
}

// TestFieldEncoderStreamsDecodeWithTheGoldenMessages runs the golden vectors'
// messages through the Go sender, which must reproduce every one of them
// through the decoder.
func TestFieldEncoderReproducesTheGoldenMessages(t *testing.T) {
	names, vectors := loadFieldVectors(t)
	for _, name := range fieldVectorNames(names, "fields") {
		_, messages := fieldVectorSequence(vectors, "fields."+name)
		t.Run(name, func(t *testing.T) { fieldRoundTrip(t, messages) })
	}
}

// BenchmarkFieldCodec measures the codec on the golden metric messages, which
// repeat labels and counters: encoding and decoding one message of a long
// direction, and the allocations each takes.
func BenchmarkFieldCodec(b *testing.B) {
	names, vectors := loadFieldVectors(b)
	if !slices.Contains(fieldVectorNames(names, "fields"), "metric") {
		b.Skip("no metric vectors")
	}
	_, messages := fieldVectorSequence(vectors, "fields.metric")
	b.Run("encode", func(b *testing.B) {
		encoder := newFieldEncoder()
		var out []byte
		for _, message := range messages {
			out, _ = encoder.encode(message, out[:0])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			out, _ = encoder.encode(messages[i%len(messages)], out[:0])
		}
	})
	b.Run("decode", func(b *testing.B) {
		encoder, decoder := newFieldEncoder(), newFieldDecoder()
		payloads := make([][]byte, b.N)
		for i := range payloads {
			payloads[i], _ = encoder.encode(messages[i%len(messages)], nil)
		}
		out := make([]byte, 0, 1<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for _, payload := range payloads {
			var err error
			if out, err = decoder.decode(payload, DefaultMaxFrameSize, out[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// heldBy recounts what the encoder's state holds, as fieldEncoder.held counts
// it as the state changes.
func heldBy(e *fieldEncoder) int {
	held := len(e.stats) * fieldSlotCost
	for _, key := range e.layoutKeys {
		held += fieldLayoutCost + len(key)*fieldLayoutFieldCost
	}
	for i := range e.shared.slots {
		if table := e.shared.slots[i].table; table != nil {
			held += table.cost()
		}
		held += e.stats[i].shadow.cost()
	}
	return held
}

func TestFieldEncoderHeldCountsItsState(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 5))
		encoder := newFieldEncoder()
		if encoder.held != 0 {
			t.Fatalf("a new encoder holds %d bytes", encoder.held)
		}
		for i := range 400 {
			if _, ok := encoder.encode(randomFieldMessage(rng, 0), nil); !ok {
				continue
			}
			if want := heldBy(encoder); encoder.held != want {
				t.Fatalf("seed %d, message %d: held %d, state holds %d", seed, i, encoder.held, want)
			}
		}
	}
	// Values that repeat make slots start and stop storing, which empties
	// their tables.
	rng := rand.New(rand.NewPCG(7, 7))
	encoder := newFieldEncoder()
	for i := range 1600 {
		var value [8]byte
		if i >= 400 && i < 1200 {
			binary.LittleEndian.PutUint64(value[:], uint64(i%4))
		} else {
			binary.LittleEndian.PutUint64(value[:], rng.Uint64())
		}
		if _, ok := encoder.encode(fieldLengthDelimited(nil, 5, value[:]), nil); !ok {
			t.Fatalf("message %d was declined", i)
		}
		if want := heldBy(encoder); encoder.held != want {
			t.Fatalf("message %d: held %d, state holds %d", i, encoder.held, want)
		}
	}
}
