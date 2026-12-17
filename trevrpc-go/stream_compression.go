package trevrpc

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/quic-go/quic-go/quicvarint"
	"google.golang.org/protobuf/proto"

	"trev.zip/llc/trevrpc/trevrpc-go/internal/zstd"
)

// StreamCompression marks the directions of a streaming method whose messages
// may be compressed with one zstd context per direction of a call
// (ZSTD_STREAM_MESSAGE), so that later messages compress against earlier
// ones, and encoded field by field against the direction's earlier messages
// (FIELD_MESSAGE and ZSTD_FIELD_MESSAGE; see DialOptions.DisableFieldCompression
// and ServerOptions.DisableFieldCompression). Generated code passes it for
// methods whose schema sets COMPRESSION_STREAM, with a direction left out when
// its message type has a field marked debug_redact; hand-written code can pass
// it to WithStreamCompression (clients) and RouteStreamCompression (servers).
//
// Requests applies to client-streaming and bidirectional methods and Responses
// to server-streaming and bidirectional ones; a flag for a direction that does
// not stream has no effect. Both peers must allow a direction, and each call
// negotiates it, within the memory budget of the channel
// (DialOptions.StreamCompressionMemory) and of the server
// (ServerOptions.StreamCompressionMemory). A direction that is DeliveryDroppable
// or DeliveryUnreliable keeps compressing per message, since its messages may
// travel on message streams or in datagrams, which cannot carry
// stream-compressed messages.
//
// Clients stream-compress requests optimistically, without waiting for the
// server's answer, except on calls with a datagram flow. A server that cannot
// decode them on a call (a route without Requests, stream compression off, or
// the budget spent) refuses the call once it is authorized, before the
// handler runs, and the client replays it without stream compression,
// transparently; the authorizer then runs again for the replay, while
// interceptors, which run after the refusal, see the call once. After a
// refusal, calls on that connection wait for the server's answer again until
// one is answered.
//
// Field-compressed requests are never optimistic: a client sends them once the
// server's answer says it decodes them, from the next message on. Responses are
// field-compressed from the first message, when the client's offer asked for it.
//
// A server sends its ANSWER at dispatch, before the handler runs, on calls to
// a route whose request messages may be stream-compressed, so that a
// client-streaming client learns it while it is still uploading. Response
// headers are unaffected.
//
// Compressed sizes depend on earlier messages of the call, so do not mark a
// method whose streams carry data an attacker can influence together with
// secrets.
type StreamCompression struct {
	// Requests lets the request messages be stream-compressed.
	Requests bool
	// Responses lets the response messages be stream-compressed.
	Responses bool
}

// effective returns the flags that apply to a call of kind.
func (s StreamCompression) effective(kind RPCKind) StreamCompression {
	return StreamCompression{Requests: s.Requests && kind.streamsRequests(), Responses: s.Responses && kind.streamsResponses()}
}

// any reports whether either direction is marked.
func (s StreamCompression) any() bool { return s.Requests || s.Responses }

// WithStreamCompression lets the call stream-compress the directions s marks;
// see StreamCompression. Generated clients pass the method's schema option.
func WithStreamCompression(s StreamCompression) CallOption {
	return func(config *callConfig) {
		config.streamCompression = s
	}
}

// RouteStreamCompression lets the route's calls stream-compress the
// directions s marks; see StreamCompression. Generated registration passes the
// method's schema option. With Requests, the route's calls send their ANSWER
// at dispatch.
func RouteStreamCompression(s StreamCompression) RouteOption {
	return func(config *routeConfig) {
		config.streamCompression = s
	}
}

// Default stream compression memory budgets; see ServerOptions and
// DialOptions.
const (
	defaultServerStreamCompressionMemory = 256 << 20
	defaultClientStreamCompressionMemory = 64 << 20
)

// streamCompressionStart is the message of a direction from which it is
// stream-compressed: the first ones go per message, so short streams never
// hold a context.
const streamCompressionStart = 3

// streamBudget bounds the memory of the stream compression contexts of one
// server or channel. A nil budget allows none.
type streamBudget struct {
	limit int64
	used  atomic.Int64
	// fields says whether calls within the budget may use field compression as
	// well as zstd.
	fields bool
	// level is the zstd level of the compressing contexts, and encoderCost
	// and decoderCost what libzstd estimates one context of each to take.
	level       int
	encoderCost int64
	decoderCost int64
}

// newStreamBudget returns the budget of memory bytes, fallback when it is
// zero, or nil when it is negative. Contexts
// compress at the level of compression, or 1 without it.
func newStreamBudget(memory, fallback int64, compression *compressionConfig) *streamBudget {
	if memory < 0 {
		return nil
	}
	if memory == 0 {
		memory = fallback
	}
	level := 1
	if compression != nil {
		level = compression.level
	}
	return &streamBudget{
		limit:       memory,
		fields:      true,
		level:       level,
		encoderCost: zstd.StreamEncoderCost(level, zstd.StreamWindowLog),
		decoderCost: zstd.StreamDecoderCost(zstd.StreamWindowLog),
	}
}

// withFields sets whether calls within the budget may use field compression,
// which a new budget allows, and returns the budget; it is safe on nil.
func (b *streamBudget) withFields(fields bool) *streamBudget {
	if b != nil {
		b.fields = fields
	}
	return b
}

// reserve takes n bytes from the budget, or returns nil when they do not fit.
func (b *streamBudget) reserve(n int64) *streamReservation {
	if b == nil || !b.take(n) {
		return nil
	}
	return &streamReservation{budget: b, n: n}
}

// take takes n bytes from the budget, and reports whether they fit.
func (b *streamBudget) take(n int64) bool {
	for {
		used := b.used.Load()
		if used+n > b.limit {
			return false
		}
		if b.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

// streamReservation is memory taken from a streamBudget. It is released at
// most once, however many paths try.
type streamReservation struct {
	budget *streamBudget
	n      int64
	once   sync.Once
}

// grow reserves n more bytes from the budget for the reservation, which one
// goroutine at a time may do, and reports whether they fit. It must not race
// with release.
func (r *streamReservation) grow(n int64) bool {
	if !r.budget.take(n) {
		return false
	}
	r.n += n
	return true
}

// release returns the reservation; it is safe on nil.
func (r *streamReservation) release() {
	if r != nil {
		r.once.Do(func() { r.budget.used.Add(-r.n) })
	}
}

// streamCompressor encodes the messages of one direction of a call. The first
// messages, and every message when the direction is not enabled or the budget
// is spent, go through per, the per-message compressor (nil for none). From
// streamCompressionStart on, once the direction is enabled, they go through
// one zstd context as ZSTD_STREAM_MESSAGE frames, for the rest of the call.
// Once the receiver enabled field compression, a message that field
// compression takes goes as a FIELD_MESSAGE frame first, or as a
// ZSTD_FIELD_MESSAGE frame while the zstd context runs and pays. One goroutine
// encodes; close may come from another.
type streamCompressor struct {
	budget *streamBudget
	per    *messageCompressor
	// enabled is set once the peer enabled the direction's zstd stream
	// compression, and fieldsEnabled once it enabled its field compression. A
	// client learns both from ANSWER, on another goroutine.
	enabled       atomic.Bool
	fieldsEnabled atomic.Bool

	mu          sync.Mutex
	sent        int
	encoder     *zstd.StreamEncoder
	reservation *streamReservation
	// fields is the direction's field compression, nil when it has none.
	fields *fieldSender
	// stopped is set once the direction stays per message: the budget was
	// spent, the encoder failed, or the call ended.
	stopped bool
}

func newStreamCompressor(budget *streamBudget, per *messageCompressor) *streamCompressor {
	return &streamCompressor{budget: budget, per: per}
}

// enable lets the direction be stream-compressed.
func (c *streamCompressor) enable() {
	c.enabled.Store(true)
}

// fieldSender is field compression of one direction of a call, from its
// sender's side.
type fieldSender struct {
	encoder *fieldEncoder
	gate    fieldGate
	// scratch holds the payload being encoded.
	scratch []byte
	// maxFrame is the largest payload the receiver takes.
	maxFrame int
	// reservation is what the encoder's state holds, reserved in steps as it
	// grows (see cover); given back when the direction stops.
	reservation *streamReservation
	// stopped is set once the direction sends no more field-compressed
	// messages: a payload came out too large to send, so the encoder's state
	// has a message the receiver never sees, or the budget could not grow to
	// cover what the state holds.
	stopped bool
}

// fieldReservationStep is the steps in which a field sender reserves memory
// for what its state holds.
const fieldReservationStep = 32 << 10

// stop stops field compression for the rest of the direction, freeing the
// encoder's state and its reservation.
func (f *fieldSender) stop() {
	f.stopped = true
	f.encoder = newFieldEncoder()
	f.scratch = nil
	f.reservation.release()
	f.reservation = nil
}

// cover grows the reservation to cover what the encoder's state holds, or stops
// the direction when the budget cannot: the message just encoded still goes
// out, and the ones after it in other frames.
func (f *fieldSender) cover() {
	covered := f.reservation != nil
	for covered && f.reservation.n < int64(f.encoder.held) {
		covered = f.reservation.grow(fieldReservationStep)
	}
	if !covered {
		f.stop()
	}
}

// fieldGate decides whether zstd is worth running on a direction's
// field-compressed messages: a decaying average of the bytes it saved on the
// recent messages it compressed, and a probe every so often while it is off. The
// choice travels as the frame type, so it costs no bytes, and messages sent
// without zstd never enter its context.
type fieldGate struct {
	// savings is the bytes saved per message, in sixteenths, decaying by an
	// eighth per compressed message.
	savings int64
	skipped int
}

// fieldProbeEvery is how many messages a gated direction sends without zstd
// before it tries it again.
const fieldProbeEvery = 32

func newFieldGate() fieldGate { return fieldGate{savings: 16} }

// compress reports whether the next message should be compressed with zstd.
func (g *fieldGate) compress() bool {
	if g.savings > 0 || g.skipped >= fieldProbeEvery {
		g.skipped = 0
		return true
	}
	g.skipped++
	return false
}

// record counts a message of plain bytes that zstd made compressed bytes.
func (g *fieldGate) record(plain, compressed int) {
	g.savings = g.savings - g.savings/8 + int64(plain-compressed)*2
}

// attachFields gives the direction field compression, if the budget has room
// for its first step of memory, and reports whether it does; the sender reserves
// more as its state grows, up to what it holds, and gives it all back when the
// direction ends or the budget cannot grow. maxFrame is the largest payload the
// receiver takes. The direction does not use it until enableFields.
func (c *streamCompressor) attachFields(budget *streamBudget, maxFrame int) bool {
	reservation := budget.reserve(fieldReservationStep)
	if reservation == nil {
		return false
	}
	c.fields = &fieldSender{encoder: newFieldEncoder(), gate: newFieldGate(), maxFrame: maxFrame, reservation: reservation}
	return true
}

// enableFields lets the direction be field-compressed, if it can be.
func (c *streamCompressor) enableFields() {
	if c.fields != nil {
		c.fieldsEnabled.Store(true)
	}
}

// fieldsActive reports whether messages may be field-compressed; mu must be
// held.
func (c *streamCompressor) fieldsActive() bool {
	return c.fields != nil && c.fieldsEnabled.Load() && !c.fields.stopped && !c.fields.encoder.broken
}

// encode marshals message into its frame. A message is converted for the
// protobuf runtime at most once, and only when something needs it: the
// direction's field or zstd compression, or its dictionary.
func (c *streamCompressor) encode(message ProtoMessage) (encodedMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent++
	if c.fieldsActive() || c.encoder != nil || c.startDue() {
		return withMarshalled(message, c.encodeMarshalledLocked)
	}
	return c.per.encode(message)
}

// startDue reports whether the next message is the first the direction
// compresses with its zstd context.
func (c *streamCompressor) startDue() bool {
	return c.encoder == nil && !c.stopped && c.sent >= streamCompressionStart && c.enabled.Load()
}

// startIfDue starts the direction's context if message is the first it
// compresses with it.
func (c *streamCompressor) startIfDue(message proto.Message) {
	if c.startDue() {
		c.start(message)
	}
}

// start creates the direction's context, starting from the dictionary the
// per-message compressor would use for message, if the budget allows it.
func (c *streamCompressor) start(message proto.Message) {
	reservation := c.budget.reserve(c.budget.encoderCost)
	if reservation == nil {
		c.stopped = true
		return
	}
	var dict *zstd.Dict
	if d := c.per.dictFor(message); d != nil {
		dict = d.Dict
	}
	encoder, err := zstd.NewStreamEncoder(dict, c.budget.level, zstd.StreamWindowLog)
	if err != nil {
		reservation.release()
		c.stopped = true
		return
	}
	c.encoder, c.reservation = encoder, reservation
}

// streamFrameHeaderRoom is the room left before a chunk for the frame header
// and the message size varint.
const streamFrameHeaderRoom = compressedFrameHeaderRoom + 8

// encodeMarshalled is encode for a message already marshalled into payload,
// which it does not keep.
func (c *streamCompressor) encodeMarshalled(payload []byte, message proto.Message) (encodedMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent++
	return c.encodeMarshalledLocked(payload, message)
}

// encodeMarshalledLocked encodes the marshalled message that was just counted
// in sent; mu must be held.
func (c *streamCompressor) encodeMarshalledLocked(payload []byte, message proto.Message) (encodedMessage, error) {
	if c.fieldsActive() {
		if encoded, ok, err := c.encodeFields(payload, message); ok || err != nil {
			return encoded, err
		}
	}
	c.startIfDue(message)
	if c.encoder == nil {
		return encodePayload(payload, c.per.compressorFor(message)), nil
	}
	return c.compressStream(payload, frameTypeZstdStreamMessage, len(payload))
}

// encodeFields encodes the marshalled message with field compression, as a
// ZSTD_FIELD_MESSAGE while the zstd context runs and pays, else as a
// FIELD_MESSAGE. It reports false, and changes nothing, when the field encoder
// declines the message; the caller then sends it another way.
func (c *streamCompressor) encodeFields(payload []byte, message proto.Message) (encodedMessage, bool, error) {
	f := c.fields
	fields, ok := f.encoder.encode(payload, f.scratch[:0])
	f.scratch = fields
	if !ok {
		return encodedMessage{}, false, nil
	}
	if f.maxFrame > 0 && len(fields) > f.maxFrame {
		// The receiver would refuse the frame, and has not seen the message,
		// so the direction sends no more field-compressed messages.
		f.stop()
		return encodedMessage{}, false, nil
	}
	f.cover()
	if f.gate.compress() {
		c.startIfDue(message)
		if c.encoder != nil {
			encoded, length, err := c.compressChunk(fields, frameTypeZstdFieldMessage, len(payload))
			if err != nil {
				return encodedMessage{}, false, err
			}
			f.gate.record(len(fields), length)
			return encoded, true, nil
		}
	}
	frame := make([]byte, 0, frameHeaderLen(frameTypeFieldMessage, len(fields))+len(fields))
	frame = appendFrameHeader(frame, frameTypeFieldMessage, len(fields))
	return encodedMessage{frame: append(frame, fields...), size: len(payload)}, true, nil
}

// reset makes the direction start over for a new call that has already sent
// sent messages per message: its context is freed and the direction is not
// enabled until the new call's answer.
func (c *streamCompressor) reset(sent int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.encoder != nil {
		c.encoder.Close()
		c.encoder = nil
	}
	c.reservation.release()
	c.reservation = nil
	c.enabled.Store(false)
	c.fieldsEnabled.Store(false)
	if c.fields != nil {
		c.fields.encoder, c.fields.gate = newFieldEncoder(), newFieldGate()
	}
	c.sent = sent
	c.stopped = false
}

// withMarshalled marshals message into scratch space and passes the payload to
// encode, which must not keep it.
func withMarshalled(message ProtoMessage, encode func(payload []byte, message proto.Message) (encodedMessage, error)) (encodedMessage, error) {
	scratch := marshalScratch.Get().(*[]byte)
	defer func() {
		if cap(*scratch) <= maxRetainedMarshalScratch {
			marshalScratch.Put(scratch)
		}
	}()
	protoMessage := protoMessageV2(message)
	payload, err := proto.MarshalOptions{}.MarshalAppend((*scratch)[:0], protoMessage)
	if err != nil {
		return encodedMessage{}, err
	}
	*scratch = payload[:0]
	return encode(payload, protoMessage)
}

// compressStream compresses payload with the context into a
// ZSTD_STREAM_MESSAGE frame.
func (c *streamCompressor) compressStream(payload []byte, typ frameType, size int) (encodedMessage, error) {
	encoded, _, err := c.compressChunk(payload, typ, size)
	return encoded, err
}

// compressChunk compresses payload with the context into a frame of type typ,
// a ZSTD_STREAM_MESSAGE or ZSTD_FIELD_MESSAGE, whose message is size bytes. It
// also returns the length of the frame's payload.
func (c *streamCompressor) compressChunk(payload []byte, typ frameType, size int) (encodedMessage, int, error) {
	buffer := make([]byte, streamFrameHeaderRoom, streamFrameHeaderRoom+zstd.CompressBound(len(payload))+32)
	compressed, err := c.encoder.Encode(buffer, payload)
	if err != nil {
		// The context is unusable, and the peer's is now ahead of it.
		return encodedMessage{}, 0, Internal("stream compression failed: " + err.Error())
	}
	chunk := len(compressed) - streamFrameHeaderRoom
	sizeLen := quicvarint.Len(uint64(len(payload)))
	length := sizeLen + chunk
	start := streamFrameHeaderRoom - sizeLen - frameHeaderLen(typ, length)
	frame := appendFrameHeader(compressed[start:start], typ, length)
	quicvarint.Append(frame, uint64(len(payload)))
	return encodedMessage{frame: compressed[start:], size: size}, length, nil
}

// close ends the direction: its context is freed and its memory returned.
func (c *streamCompressor) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped = true
	if c.encoder != nil {
		c.encoder.Close()
		c.encoder = nil
	}
	c.reservation.release()
	if c.fields != nil {
		c.fields.reservation.release()
		c.fieldsEnabled.Store(false)
	}
}

// errUnenabledStreamCompression reports a ZSTD_STREAM_MESSAGE or
// ZSTD_FIELD_MESSAGE frame on a direction that did not enable stream
// compression, and errUnenabledFieldCompression a FIELD_MESSAGE or
// ZSTD_FIELD_MESSAGE one on a direction that did not enable field compression.
var (
	errUnenabledStreamCompression = errors.New("stream-compressed message where stream compression is not enabled")
	errUnenabledFieldCompression  = errors.New("field-compressed message where field compression is not enabled")
)

// streamInflater decodes the compressed messages of one direction of a call, in
// order: the ZSTD_STREAM_MESSAGE frames with the direction's zstd context,
// which the first one creates, and the FIELD_MESSAGE and ZSTD_FIELD_MESSAGE
// frames with its field state. One goroutine reads; close may come from
// another.
type streamInflater struct {
	// dicts holds the dictionaries a frame may start from, nil for none.
	dicts dictionaryLookup
	// reservation is the memory the receiver set aside when it enabled the
	// direction's zstd context, nil for a direction that takes no
	// ZSTD_STREAM_MESSAGE or ZSTD_FIELD_MESSAGE frames; fieldReservation is that
	// of its field state.
	reservation      *streamReservation
	fieldReservation *streamReservation
	// received counts the messages decoded, and fieldReceived those of them
	// that were field-compressed.
	received      atomic.Int64
	fieldReceived atomic.Int64

	mu      sync.Mutex
	decoder *zstd.StreamDecoder
	inFrame bool
	closed  bool
	failed  bool
	// zstd says the direction takes ZSTD_STREAM_MESSAGE and ZSTD_FIELD_MESSAGE
	// frames.
	zstd bool
	// fields is the direction's field state, nil when it takes no field
	// messages or after one failed.
	fields *fieldDecoder
}

// newStreamInflater returns the decoder of a direction that takes
// ZSTD_STREAM_MESSAGE frames, holding reservation.
func newStreamInflater(dicts dictionaryLookup, reservation *streamReservation) *streamInflater {
	return &streamInflater{dicts: dicts, reservation: reservation, zstd: true}
}

// newFieldInflater returns the decoder of a direction that takes field
// messages only, holding reservation.
func newFieldInflater(reservation *streamReservation) *streamInflater {
	return (&streamInflater{}).withFields(reservation)
}

// withFields makes the direction take FIELD_MESSAGE frames too, and
// ZSTD_FIELD_MESSAGE if it takes zstd, holding reservation for their state.
func (s *streamInflater) withFields(reservation *streamReservation) *streamInflater {
	s.fields, s.fieldReservation = newFieldDecoder(), reservation
	return s
}

// inflate decodes the payload of a frame of type typ, a ZSTD_STREAM_MESSAGE,
// FIELD_MESSAGE or ZSTD_FIELD_MESSAGE. The message size is checked against
// maxSize, and passed to charge, before a ZSTD_STREAM_MESSAGE is decompressed;
// that of a field message is checked as decoding goes, which stops as soon as
// the message passes maxSize, and passed to charge after it. A size above
// maxSize is a FrameTooLargeError. Every other fault is a frameDecodeError,
// after which the direction cannot continue.
func (s *streamInflater) inflate(typ frameType, payload []byte, maxSize int, charge func(int) error) ([]byte, error) {
	var size uint64
	if typ != frameTypeFieldMessage {
		var n int
		var err error
		if size, n, err = quicvarint.Parse(payload); err != nil {
			return nil, &frameDecodeError{Err: zstd.ErrInvalid}
		}
		if size > uint64(maxSize) {
			return nil, &FrameTooLargeError{Len: int(min(size, math.MaxInt)), Max: maxSize}
		}
		payload = payload[n:]
		if typ == frameTypeZstdStreamMessage {
			if err := charge(int(size)); err != nil {
				return nil, err
			}
		}
	}
	message, err := s.decodeFrame(typ, payload, int(size), maxSize)
	if err != nil {
		return nil, err
	}
	if typ != frameTypeZstdStreamMessage {
		if err := charge(len(message)); err != nil {
			return nil, err
		}
	}
	s.received.Add(1)
	if typ != frameTypeZstdStreamMessage {
		s.fieldReceived.Add(1)
	}
	return message, nil
}

// decodeFrame decodes the chunk of a ZSTD_STREAM_MESSAGE or
// ZSTD_FIELD_MESSAGE, which decompresses to size bytes, or the payload of a
// FIELD_MESSAGE.
func (s *streamInflater) decodeFrame(typ frameType, payload []byte, size, maxSize int) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.failed || (typ != frameTypeFieldMessage && !s.zstd) {
		return nil, &frameDecodeError{Err: errUnenabledStreamCompression}
	}
	if typ != frameTypeZstdStreamMessage && s.fields == nil {
		return nil, &frameDecodeError{Err: errUnenabledFieldCompression}
	}
	if typ != frameTypeFieldMessage {
		message, err := s.decode(payload, size)
		if err != nil {
			s.failed = true
			return nil, &frameDecodeError{Err: err}
		}
		if typ == frameTypeZstdStreamMessage {
			return message, nil
		}
		payload = message
	}
	message, err := s.fields.decode(payload, maxSize, make([]byte, 0, min(len(payload)*2, maxSize)))
	if err != nil {
		s.fields = nil
		if errors.Is(err, errFieldTooLarge) {
			return nil, &FrameTooLargeError{Len: len(message), Max: maxSize}
		}
		return nil, &frameDecodeError{Err: err}
	}
	return message, nil
}

func (s *streamInflater) decode(chunk []byte, size int) ([]byte, error) {
	info, err := zstd.ParseStreamChunk(chunk, !s.inFrame, zstd.StreamWindowLog)
	if err != nil {
		return nil, err
	}
	var dict *zstd.Dict
	if info.StartsFrame && info.DictID != 0 {
		if s.dicts != nil {
			dict = s.dicts.lookup(info.DictID)
		}
		if dict == nil {
			return nil, fmt.Errorf("stream-compressed message uses dictionary %d, which is not accepted", info.DictID)
		}
	}
	if s.decoder == nil {
		if s.decoder, err = zstd.NewStreamDecoder(zstd.StreamWindowLog); err != nil {
			return nil, err
		}
	}
	message, err := s.decoder.Decode(nil, chunk, info, dict, size)
	if err != nil {
		return nil, err
	}
	if len(chunk) > 0 {
		s.inFrame = !info.EndsFrame
	}
	return message, nil
}

// close ends the direction: its context is freed and its memory returned. It
// is safe on nil.
func (s *streamInflater) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.decoder != nil {
		s.decoder.Close()
		s.decoder = nil
	}
	s.fields = nil
	s.reservation.release()
	s.fieldReservation.release()
}

// serverStreams is the server's stream compression of one call.
type serverStreams struct {
	// requests decodes the request messages when the server decodes
	// stream-compressed or field-compressed requests, which its ANSWER then
	// says; nil otherwise.
	requests *streamInflater
	// responses encodes the response messages when they may be
	// stream-compressed or field-compressed, and is nil otherwise.
	responses *streamCompressor
}

// streamCompressesRequests reports whether the route's request messages may
// be stream-compressed. A direction that is droppable or unreliable is left out:
// its messages may leave the call's stream, which stream-compressed messages
// cannot.
// The calls of such a route send their ANSWER at dispatch, so a client learns
// it while it is still uploading.
func (rt route) streamCompressesRequests() bool {
	return rt.streamCompression.Requests && rt.delivery.requestsMayStreamCompress()
}

// negotiateStreams answers the request's stream_compression and
// field_compression, if it has either, for the directions its route allows. It
// returns nil when nothing is enabled. A direction that is droppable or
// unreliable is left out: its messages may leave the call's stream, which
// stream-compressed messages cannot.
//
// refused is set for an optimistic request to a route the server finds, whose
// stream-compressed requests it does not decode on this call: the route does
// not allow them, stream compression is off, or the budget is spent. The
// call must then be refused before anything else runs for it, with
// refusedStreamCompression. Field-compressed requests are never optimistic.
func (r *serverRuntime) negotiateStreams(request *wireRequest) (streams *serverStreams, refused bool) {
	offer := request.StreamCompression
	zstdOffered := offer != streamCompressionNone
	if !zstdOffered && !request.FieldCompression {
		return nil, false
	}
	optimistic := offer == streamCompressionOptimistic
	route, ok := r.routes[request.Method]
	if !ok || route.kind != request.rpcKind() {
		// The call fails with the status of an unknown route or kind.
		return nil, false
	}
	if r.streams == nil {
		return nil, optimistic
	}
	fieldsOffered := request.FieldCompression && r.streams.fields
	streams = &serverStreams{}
	if route.streamCompressesRequests() {
		var zstd, fields *streamReservation
		if zstdOffered {
			zstd = r.streams.reserve(r.streams.decoderCost)
		}
		if fieldsOffered {
			fields = r.streams.reserve(fieldDecoderMemory)
		}
		switch {
		case zstd != nil && fields != nil:
			streams.requests = newStreamInflater(r.compression.lookupOrNil(), zstd).withFields(fields)
		case zstd != nil:
			streams.requests = newStreamInflater(r.compression.lookupOrNil(), zstd)
		case fields != nil:
			streams.requests = newFieldInflater(fields)
		}
	}
	if optimistic && !streams.decodesRequests() {
		streams.close()
		return nil, true
	}
	if route.streamCompression.Responses && route.delivery.responsesMayStreamCompress() {
		var per *messageCompressor
		if request.compression != nil {
			per = request.compression.responses
		}
		responses := newStreamCompressor(r.streams, per)
		// The sender reserves its memory as its state grows.
		fields := fieldsOffered && responses.attachFields(r.streams, r.options.MaxFrameSize)
		if zstdOffered || fields {
			streams.responses = responses
			if zstdOffered {
				responses.enable()
			}
			if fields {
				responses.enableFields()
			}
		}
	}
	if streams.requests == nil && streams.responses == nil {
		return nil, false
	}
	return streams, false
}

// refusedStreamCompression is the STATUS of an optimistic call the server
// refused: ResourceExhausted, marked so that the client knows no application
// code ran and replays the call without optimistic stream compression.
func refusedStreamCompression() *Status {
	status := ResourceExhausted("stream-compressed requests refused")
	status.refusedStreamCompression = true
	return status
}

// decodesRequests reports whether the server decodes the call's
// stream-compressed requests, which its ANSWER says; nil-safe.
func (s *serverStreams) decodesRequests() bool {
	return s != nil && s.requests != nil && s.requests.zstd
}

// decodesFieldRequests reports whether the server decodes the call's
// field-compressed requests, which its ANSWER says; nil-safe.
func (s *serverStreams) decodesFieldRequests() bool {
	return s != nil && s.requests != nil && s.requests.fields != nil
}

// requestInflater returns the decompressor of the request messages; nil-safe.
func (s *serverStreams) requestInflater() *streamInflater {
	if s == nil {
		return nil
	}
	return s.requests
}

// responseCompressor returns the encoder of the response messages; nil-safe.
func (s *serverStreams) responseCompressor() *streamCompressor {
	if s == nil {
		return nil
	}
	return s.responses
}

// close ends the call's stream compression; it is safe on nil.
func (s *serverStreams) close() {
	if s != nil {
		s.requests.close()
		s.responses.close()
	}
}

// clientStreams is a client's stream compression of one call.
type clientStreams struct {
	// requests encodes the request messages, nil when they are never
	// stream-compressed; it is enabled by the server's answer.
	requests *streamCompressor
	// responses decodes the response messages, nil when the client did not
	// enable them.
	responses *streamInflater
}

// prepareStreams offers stream compression on request for the directions the
// call may stream-compress, within the channel's budget, and field compression
// along with it unless the channel turned it off. accept holds the
// dictionaries the call accepts on its responses. It returns nil when it
// offers nothing. A direction that is droppable or unreliable is left out, as on
// servers.
func (c *streamClient) prepareStreams(request *wireRequest, accept *dictSet) *clientStreams {
	allowed := request.streamCompression
	if c.streams == nil || !allowed.any() {
		return nil
	}
	delivery := request.delivery.effective(request.rpcKind())
	streams := &clientStreams{}
	// The offer says the client decodes field-compressed responses, so a call
	// whose responses stream offers it only with a response decoder that takes
	// them: not when this side does not stream-compress them, whatever the
	// server's route says.
	decodesResponses := allowed.Responses && delivery.responsesMayStreamCompress()
	fields := c.streams.fields && (decodesResponses || !request.rpcKind().streamsResponses())
	if decodesResponses {
		// The server may start sending as soon as it reads the offer, so the
		// memory is set aside now; without it the call offers nothing.
		reservation := c.streams.reserve(c.streams.decoderCost)
		if reservation == nil {
			return nil
		}
		streams.responses = newStreamInflater(accept.lookupOrNil(), reservation)
		if fields {
			// Without room for the field state the call offers none, in
			// either direction.
			if reservation := c.streams.reserve(fieldDecoderMemory); reservation != nil {
				streams.responses.withFields(reservation)
			} else {
				fields = false
			}
		}
	}
	if allowed.Requests && delivery.requestsMayStreamCompress() {
		streams.requests = newStreamCompressor(c.streams, c.compression.requestCompressor(request.plainCompression.Requests))
		if fields && !streams.requests.attachFields(c.streams, c.maxFrameSize) && streams.responses == nil {
			fields = false
		}
	}
	if streams.requests == nil && streams.responses == nil {
		return nil
	}
	request.StreamCompression = streamCompressionEnabled
	request.FieldCompression = fields
	return streams
}

// learn enables the request direction when the server's ANSWER accepts
// stream-compressed or field-compressed requests; it is safe on nil.
func (s *clientStreams) learn(answer wireAnswer) {
	if s == nil || s.requests == nil {
		return
	}
	if answer.StreamCompression {
		s.requests.enable()
	}
	if answer.FieldCompression {
		s.requests.enableFields()
	}
}

// requestCompressor returns the encoder of the request messages; nil-safe.
func (s *clientStreams) requestCompressor() *streamCompressor {
	if s == nil {
		return nil
	}
	return s.requests
}

// responseInflater returns the decompressor of the response messages;
// nil-safe.
func (s *clientStreams) responseInflater() *streamInflater {
	if s == nil {
		return nil
	}
	return s.responses
}

// close ends the call's stream compression; it is safe on nil.
func (s *clientStreams) close() {
	if s != nil {
		s.requests.close()
		s.responses.close()
	}
}
