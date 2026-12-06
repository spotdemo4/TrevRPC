package trevrpc

import (
	"io"
	"time"
)

// MessageTiming says when a received response message arrived, and how many
// bytes it took on the wire. RecvTimed returns it with each message of a call
// started with WithMessageTiming, and the zero MessageTiming on other calls.
//
// The times are monotonic: they are taken when the runtime read the bytes from
// the transport, and only their differences, and differences to other times
// taken in this process, mean anything. A message that arrived as a datagram
// arrived at once, so its two times are equal. A message on the call's stream
// is read when Recv asks for it, unless the call reads its response ahead (as
// it does while it streams its request, or when it has a datagram flow): a
// caller that falls behind finds the bytes already buffered and reads them in
// quick succession, which delays both times and squeezes them together, so a
// rate estimated from them comes out too high. Messages on message streams
// (DeliveryDroppable responses, and DeliveryUnreliable ones that do not fit a
// datagram) are read as they arrive.
//
// To estimate how fast the network delivers, divide LaterBytes by the time
// from FirstByteAt to LastByteAt: the bytes of the first read may have waited
// in a buffer, so they say nothing about how long they took to arrive. A
// message that arrived in one read has no later bytes, and gives no estimate.
type MessageTiming struct {
	// FirstByteAt is when the read that brought the first byte of the
	// message's frame returned.
	FirstByteAt time.Time
	// LastByteAt is when the read that brought the last byte of the message's
	// frame returned.
	LastByteAt time.Time
	// WireSize is the size of the message's frame as it arrived, header
	// included, and compressed if the message was. The prefix of a message
	// stream and the flow ID of a datagram are not part of it.
	WireSize int
	// LaterBytes is how many of the WireSize bytes arrived after the read that
	// brought the first byte.
	LaterBytes int
}

// WithMessageTiming makes the call record how its response messages arrive,
// which RecvTimed returns with each one; see MessageTiming. Recording reads the
// clock once per read of the call's stream that returns bytes, which a call
// that does not use the times need not pay for. It has no effect on unary and
// client-streaming calls, which have no RecvTimed.
func WithMessageTiming() CallOption {
	return func(config *callConfig) {
		config.timeMessages = true
	}
}

// arrivalEpoch is the origin of the monotonic times an arrival holds. Adding
// to it keeps its monotonic clock reading, which MessageTiming's times carry.
var arrivalEpoch = time.Now()

// arrivalNow returns the current monotonic time as an offset from
// arrivalEpoch.
func arrivalNow() int64 {
	return int64(time.Since(arrivalEpoch))
}

// arrival is the compact form of a MessageTiming that travels with a received
// message until the caller takes it. The zero arrival means no times were
// recorded: every frame has a header, so a recorded one has a WireSize.
type arrival struct {
	// first and last are offsets from arrivalEpoch, in nanoseconds.
	first, last int64
	wireSize    uint32
	laterBytes  uint32
}

// datagramArrival is the arrival of a message frame of wireSize bytes in a
// datagram that arrived at at.
func datagramArrival(at int64, wireSize int) arrival {
	return arrival{first: at, last: at, wireSize: uint32(wireSize)}
}

// timing returns the MessageTiming of the arrival, the zero MessageTiming for
// one that recorded nothing.
func (a arrival) timing() MessageTiming {
	if a.wireSize == 0 {
		return MessageTiming{}
	}
	return MessageTiming{
		FirstByteAt: arrivalEpoch.Add(time.Duration(a.first)),
		LastByteAt:  arrivalEpoch.Add(time.Duration(a.last)),
		WireSize:    int(a.wireSize),
		LaterBytes:  int(a.laterBytes),
	}
}

// arrivalReader records when the reads of a stream return their bytes, for the
// frameReader that reads it. Bytes reach the frame reader in stream order and
// it reads only once it has used up what it buffered, so the last byte it took
// always came from the latest read, and the next byte it takes comes from the
// latest read if it buffered any, and from the next read otherwise.
type arrivalReader struct {
	r io.Reader
	// at is when the latest read that returned bytes returned, and received
	// the bytes read so far.
	at       int64
	received int64
	// frameStart is the stream offset of the frame being read. firstAt is
	// when the read that brought its first byte returned, and firstEnd the
	// stream offset after that read; firstPending says the frame's first byte
	// is yet to be read.
	frameStart   int64
	firstAt      int64
	firstEnd     int64
	firstPending bool
}

func (a *arrivalReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if n > 0 {
		a.at = arrivalNow()
		a.received += int64(n)
		if a.firstPending {
			a.firstPending = false
			a.firstAt, a.firstEnd = a.at, a.received
		}
	}
	return n, err
}

// begin starts timing a frame, whose first byte is the next one the frame
// reader takes; it holds buffered bytes read ahead.
func (a *arrivalReader) begin(buffered int) {
	a.frameStart = a.received - int64(buffered)
	if buffered > 0 {
		a.firstPending = false
		a.firstAt, a.firstEnd = a.at, a.received
	} else {
		a.firstPending = true
	}
}

// frame returns the arrival of the frame begin started, which ended with the
// last byte the frame reader took; it holds buffered bytes read ahead.
func (a *arrivalReader) frame(buffered int) arrival {
	end := a.received - int64(buffered)
	return arrival{
		first:      a.firstAt,
		last:       a.at,
		wireSize:   uint32(end - a.frameStart),
		laterBytes: uint32(max(0, end-a.firstEnd)),
	}
}
