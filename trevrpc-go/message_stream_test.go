package trevrpc

import (
	"bytes"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/quic-go/quic-go/quicvarint"
)

// decodeMessageStreamIncrementally decodes a message stream the way a receiver
// of a QUIC stream does: the prefix first, a byte at a time without reading
// ahead, and then the frames from the rest of the stream, which the reader
// hands out in the pieces wrap makes of it. limit is as for decodeMessageStream.
func decodeMessageStreamIncrementally(stream []byte, limit int, wrap func(io.Reader) io.Reader) (uint64, frame, int, error) {
	reader := wrap(bytes.NewReader(stream))
	flow, err := readMessageStreamPrefix(quicvarint.NewReader(reader))
	if err != nil {
		return 0, frame{}, 0, err
	}
	frames := newFrameReader(reader, DefaultMaxFrameSize, limit)
	frames.chargeMessages = true
	message, err := frames.readMessageStreamMessage()
	return flow, message, frames.chargedBytes(), err
}

// TestWireGoldenMessageStreams checks every message_stream.* vector. Each is
// exactly one of: .stream, which the real sender writes for its flow and
// message, byte for byte, and a receiver decodes to them; .received, which a
// receiver only decodes to its flow and message; .invalid, a protocol error;
// and .ignored, a stream that belongs to no call. Every stream is decoded whole
// and incrementally, over readers that hand out one byte, half the bytes, or
// all of them at a time. A .charge is what the stream costs against the call's
// cumulative limit: decoding with exactly that much left succeeds and reports
// it, and with one less, unless it is 0, fails as ResourceExhausted.
func TestWireGoldenMessageStreams(t *testing.T) {
	entries := loadGoldenEntries(t)
	vectors := map[string]bool{}
	kinds := map[string]bool{"flow": true, "message": true, "stream": true, "received": true, "invalid": true, "ignored": true, "charge": true}
	for name := range entries {
		vector, ok := strings.CutPrefix(name, "message_stream.")
		if !ok {
			continue
		}
		dot := strings.LastIndexByte(vector, '.')
		if dot < 0 || !kinds[vector[dot+1:]] {
			t.Fatalf("unknown message stream golden entry %q", name)
		}
		vectors["message_stream."+vector[:dot]] = true
	}
	if len(vectors) == 0 {
		t.Fatal("no message stream golden vectors were found")
	}

	for vector := range vectors {
		t.Run(vector, func(t *testing.T) {
			var wire string
			var kind string
			for _, candidate := range []string{"stream", "received", "invalid", "ignored"} {
				if value, ok := entries[vector+"."+candidate]; ok {
					if kind != "" {
						t.Fatalf("%s has both .%s and .%s", vector, kind, candidate)
					}
					wire, kind = value, candidate
				}
			}
			if kind == "" {
				t.Fatalf("%s has none of .stream, .received, .invalid and .ignored", vector)
			}
			stream := decodeGoldenHex(t, vector+"."+kind, wire)
			_, hasFlow := entries[vector+".flow"]
			_, hasMessage := entries[vector+".message"]
			chargeValue, hasCharge := entries[vector+".charge"]
			if hasCharge && !hasFlow {
				t.Fatalf("%s has a .charge but no message", vector)
			}
			if hasFlow != (kind == "stream" || kind == "received") || hasMessage != hasFlow {
				t.Fatalf("%s has .flow %v and .message %v with .%s", vector, hasFlow, hasMessage, kind)
			}

			var wantFlow uint64
			var wantMessage []byte
			if hasFlow {
				flow, err := strconv.ParseUint(entries[vector+".flow"], 16, 64)
				if err != nil {
					t.Fatalf("%s.flow: %v", vector, err)
				}
				wantFlow, wantMessage = flow, decodeGoldenHex(t, vector+".message", entries[vector+".message"])
			}
			if kind == "stream" {
				if sent := appendMessageStream(nil, wantFlow, rawMessage(wantMessage)); !bytes.Equal(sent, stream) {
					t.Errorf("sent message stream = %x, want %x", sent, stream)
				}
			}

			check := func(t *testing.T, flow uint64, message frame, err error) {
				t.Helper()
				switch kind {
				case "stream", "received":
					if err != nil {
						t.Fatalf("decode = %v, want flow %d and message %x", err, wantFlow, wantMessage)
					}
					if flow != wantFlow || message.typ != frameTypeMessage || !bytes.Equal(message.payload, wantMessage) {
						t.Fatalf("decode = flow %d, %v %x; want flow %d, MESSAGE %x", flow, message.typ, message.payload, wantFlow, wantMessage)
					}
				case "invalid":
					if _, ok := errors.AsType[*frameDecodeError](err); !ok {
						t.Fatalf("decode = %v, want a protocol error", err)
					}
				case "ignored":
					if !errors.Is(err, errMessageStreamIgnored) {
						t.Fatalf("decode = %v, want the stream ignored", err)
					}
				}
			}
			var wantCharge uint64
			if hasCharge {
				var err error
				if wantCharge, err = strconv.ParseUint(chargeValue, 16, 31); err != nil {
					t.Fatalf("%s.charge: %v", vector, err)
				}
			}
			decoders := map[string]func(limit int) (uint64, frame, int, error){
				"whole": func(limit int) (uint64, frame, int, error) {
					return decodeMessageStream(stream, DefaultMaxFrameSize, limit, nil)
				},
			}
			for name, wrap := range map[string]func(io.Reader) io.Reader{
				"incremental":           func(r io.Reader) io.Reader { return r },
				"incremental/one byte":  iotest.OneByteReader,
				"incremental/half read": iotest.HalfReader,
			} {
				decoders[name] = func(limit int) (uint64, frame, int, error) {
					return decodeMessageStreamIncrementally(stream, limit, wrap)
				}
			}
			for name, decode := range decoders {
				t.Run(name, func(t *testing.T) {
					flow, message, charged, err := decode(-1)
					check(t, flow, message, err)
					if !hasCharge {
						return
					}
					if charged != int(wantCharge) {
						t.Fatalf("charged %d bytes, want %d", charged, wantCharge)
					}
					flow, message, charged, err = decode(int(wantCharge))
					check(t, flow, message, err)
					if charged != int(wantCharge) {
						t.Fatalf("with a limit of %d, charged %d bytes", wantCharge, charged)
					}
					if wantCharge > 0 {
						if _, _, _, err := decode(int(wantCharge) - 1); StatusFromError(err).Code != CodeResourceExhausted {
							t.Fatalf("with a limit of %d, decode = %v, want ResourceExhausted", wantCharge-1, err)
						}
					}
				})
			}
		})
	}
}

func TestMessageStreamPrefix(t *testing.T) {
	if got := appendMessageStreamPrefix([]byte{0xaa}, 300); !bytes.Equal(got, []byte{0xaa, 0x00, 0x41, 0x2c}) {
		t.Fatalf("prefix of flow 300 = %x, want aa00412c", got)
	}
	for _, tt := range []struct {
		name   string
		stream []byte
		flow   uint64
		err    error
	}{
		{"a flow", []byte{0x00, 0x05, 0x00}, 5, nil},
		{"a non-minimal type and flow", []byte{0x40, 0x00, 0x80, 0x00, 0x00, 0x05}, 5, nil},
		{"an empty stream", nil, 0, errMessageStreamIgnored},
		{"a stream cut inside its type", []byte{0x40}, 0, errMessageStreamIgnored},
		{"a stream that ends after its type", []byte{0x00}, 0, errMessageStreamIgnored},
		{"a stream cut inside its flow", []byte{0x00, 0x40}, 0, errMessageStreamIgnored},
		{"flow 0", []byte{0x00, 0x00, 0x00, 0x00}, 0, errMessageStreamIgnored},
		{"an unknown type", []byte{0x01, 0x05}, 0, errUnknownStreamType},
		{"an unknown type that ends at once", []byte{0x21}, 0, errUnknownStreamType},
	} {
		t.Run(tt.name, func(t *testing.T) {
			flow, err := readMessageStreamPrefix(bytes.NewReader(tt.stream))
			if flow != tt.flow || !errors.Is(err, tt.err) {
				t.Fatalf("readMessageStreamPrefix = %d, %v; want %d, %v", flow, err, tt.flow, tt.err)
			}
		})
	}
	// An unknown type is told from a short stream, since only it is stopped.
	if _, err := readMessageStreamPrefix(bytes.NewReader([]byte{0x00})); errors.Is(err, errUnknownStreamType) {
		t.Fatalf("a stream that ends after its type is reported as of an unknown type: %v", err)
	}

	// An error of the stream itself is not the stream ending.
	reset := errors.New("stream reset")
	_, err := readMessageStreamPrefix(quicvarint.NewReader(io.MultiReader(bytes.NewReader([]byte{0x00}), iotest.ErrReader(reset))))
	if !errors.Is(err, reset) || errors.Is(err, errMessageStreamIgnored) {
		t.Fatalf("a stream reset inside the prefix = %v, want the reset itself", err)
	}
}

func TestMessageStreamMessage(t *testing.T) {
	message := rawMessage([]byte("hi"))
	grease := []byte{0x21, 0x01, 0xff}
	body := func(parts ...[]byte) []byte {
		return append(appendMessageStreamPrefix(nil, 1), bytes.Join(parts, nil)...)
	}

	t.Run("skips unknown frames around its message", func(t *testing.T) {
		flow, got, _, err := decodeMessageStream(body(grease, message.frame, grease, []byte{0x40, 0x40, 0x00}), DefaultMaxFrameSize, -1, nil)
		if err != nil || flow != 1 || got.typ != frameTypeMessage || string(got.payload) != "hi" {
			t.Fatalf("decode = %d, %v %q, %v; want flow 1 and MESSAGE \"hi\"", flow, got.typ, got.payload, err)
		}
	})

	for name, stream := range map[string][]byte{
		"no frames":                      body(),
		"only unknown frames":            body(grease),
		"two messages":                   body(message.frame, message.frame),
		"a message and an empty message": body(message.frame, rawMessage(nil).frame),
		"HEADERS":                        body(appendFrameHeader(nil, frameTypeHeaders, 0), message.frame),
		"STATUS after the message":       body(message.frame, appendFrameHeader(nil, frameTypeStatus, 0)),
		"ZSTD_STREAM_MESSAGE":            body(appendFrameHeader(nil, frameTypeZstdStreamMessage, 0), message.frame),
		"DATAGRAM_COUNT":                 body(message.frame, appendDatagramCountFrame(nil, 1)),
		"STREAM_COUNT":                   body(message.frame, appendStreamCountFrame(nil, 1)),
		"a truncated payload":            body(message.frame[:len(message.frame)-1]),
		"a truncated header":             body(message.frame, []byte{0x40}),
		"a truncated unknown frame":      body(message.frame, []byte{0x21, 0x05, 0x00}),
		"ZSTD_MESSAGE without a dictionary": body(
			appendFrameHeader(nil, frameTypeZstdMessage, 1), []byte{0x00}),
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			_, _, _, err := decodeMessageStream(stream, DefaultMaxFrameSize, -1, nil)
			if _, ok := errors.AsType[*frameDecodeError](err); !ok {
				t.Fatalf("decode = %v, want a protocol error", err)
			}
		})
	}

	t.Run("checks the declared length before reading the payload", func(t *testing.T) {
		stream := body(appendFrameHeader(nil, frameTypeMessage, 100))
		_, _, _, err := decodeMessageStream(stream, 16, -1, nil)
		if tooLarge, ok := errors.AsType[*FrameTooLargeError](err); !ok || tooLarge.Len != 100 || tooLarge.Max != 16 {
			t.Fatalf("decode = %v, want a FrameTooLargeError of 100 over 16", err)
		}
		// An unknown frame is held to the limit as well.
		stream = body(appendFrameHeader(nil, 0x21, 100))
		if _, _, _, err := decodeMessageStream(stream, 16, -1, nil); !errors.As(err, new(*FrameTooLargeError)) {
			t.Fatalf("decode with a large unknown frame = %v, want a FrameTooLargeError", err)
		}
	})

	t.Run("rejects the second message without reading it", func(t *testing.T) {
		// Its payload is missing, so reading it would fail as a truncation.
		stream := body(message.frame, appendFrameHeader(nil, frameTypeMessage, 8))
		_, _, _, err := decodeMessageStream(stream, DefaultMaxFrameSize, -1, nil)
		decodeError, ok := errors.AsType[*frameDecodeError](err)
		if !ok || !strings.Contains(decodeError.Error(), "more than one message") {
			t.Fatalf("decode = %v, want the second message rejected", err)
		}
	})

	t.Run("returns the error of the stream", func(t *testing.T) {
		reset := errors.New("stream reset")
		reader := newFrameReader(io.MultiReader(bytes.NewReader(message.frame), iotest.ErrReader(reset)), DefaultMaxFrameSize, -1)
		if _, err := reader.readMessageStreamMessage(); !errors.Is(err, reset) {
			t.Fatalf("read = %v, want the reset", err)
		}
	})
}
