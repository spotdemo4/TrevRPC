package trevrpc

import (
	"context"
	"sync"
	"sync/atomic"
)

// This file is the sending half of message streams (see "Sending Message
// Streams" in the protocol specification): each message of a droppable
// direction, and each message of an unreliable one that did not travel as a
// datagram, goes on a unidirectional stream of its own, written and finished
// in one go. The application can then abandon the streams that went stale, with
// SupersedeResponses and the SupersedeRequests method of the client calls.

// messageStreamScratch is the largest buffer a sender keeps between messages,
// and the largest that goes back to messageStreamBuffers.
const messageStreamScratch = 64 * 1024

// messageStreamBuffers holds the buffers of message streams that were written
// on a goroutine of their own (see writeSlow), for the senders to take the
// place of the scratch buffer they gave away. The pointers travel with their
// buffers, so that putting one back allocates nothing.
var messageStreamBuffers = sync.Pool{New: func() any { return new([]byte) }}

// releaseMessageStreamBuffer empties buf and puts it in messageStreamBuffers,
// unless its buffer is larger than messageStreamScratch. Nothing may refer to
// the buffer any more.
func releaseMessageStreamBuffer(buf *[]byte) {
	if cap(*buf) <= messageStreamScratch {
		*buf = (*buf)[:0]
		messageStreamBuffers.Put(buf)
	}
}

// messageStreamSender sends the messages of one direction of one call on
// message streams. The messages are sent by one goroutine at a time, the one
// that writes the direction; supersede and priority changes may come from any.
type messageStreamSender struct {
	flow *datagramFlow
	// enabled says the call may use message streams in this direction: a
	// server accepts them from the REQUEST on, a client once the ANSWER
	// accepted its request message streams.
	enabled atomic.Bool
	// free holds the indexes of the slots that no unfinished stream occupies.
	// A stream takes a slot from the moment it is opened until its message is
	// written and it is finished, so at most messageStreamLimit are open at
	// once, and a sender that finds none waits.
	free chan int
	// scratch holds the stream being sent, between messages, when the transport
	// accepts the write at once. A stream written on a goroutine of its own
	// takes it along, and one from messageStreamBuffers takes its place.
	scratch *[]byte

	mu sync.Mutex
	// active are the streams still being written, by slot: the ones supersede
	// resets. A stream leaves it before it is finished with FIN, so a stream
	// that is reset never had its FIN sent, and STREAM_COUNT counts exactly the
	// streams the receiver can read to FIN. quic-go does not report when the
	// peer acknowledged a stream, so a stream whose whole message was handed to
	// QUIC is left alone rather than reset after the receiver may have read it.
	// The transport takes a message larger than a packet only as it sends it
	// (see uniSendStream.tryWrite), so the streams that wait behind the
	// congestion window are still here.
	active [messageStreamLimit]uniSendStream
	// options are the options of the message of each stream in active, which
	// supersede selects the streams it resets by.
	options [messageStreamLimit]MessageOptions
	// groupFloor is the highest group a supersede has abandoned the groups
	// below: a message of a lower group that the sender takes afterwards is
	// dropped too, so the messages read ahead of it, or queued in a batch or
	// by the application, do not go out after the supersede.
	groupFloor uint64
	// finished counts the streams that were finished with FIN and not
	// abandoned: what STREAM_COUNT announces.
	finished uint64
	// closed is set when the direction ends; no stream is opened after it.
	closed bool
}

func newMessageStreamSender(flow *datagramFlow) *messageStreamSender {
	s := &messageStreamSender{
		flow:    flow,
		free:    make(chan int, messageStreamLimit),
		scratch: messageStreamBuffers.Get().(*[]byte),
	}
	for i := range messageStreamLimit {
		s.free <- i
	}
	return s
}

// enableMessageStreamSending lets the call send message streams in its sending
// direction, from the moment enabled is set: that is, when the call may use them
// at all, which needs a connection that has them.
func (f *datagramFlow) enableMessageStreamSending(enabled bool) {
	if f == nil || f.mux.uni == nil {
		return
	}
	f.out = newMessageStreamSender(f)
	f.out.enabled.Store(enabled)
}

// sendsMessageStreams reports whether the call's messages may go on message
// streams now.
func (f *datagramFlow) sendsMessageStreams() bool {
	return f != nil && f.out != nil && f.out.enabled.Load()
}

// acceptMessageStreams records that the peer accepts the call's message streams
// (the ANSWER said so).
func (f *datagramFlow) acceptMessageStreams() {
	if f != nil && f.out != nil {
		f.out.enabled.Store(true)
	}
}

// setPriority records the call's priority, which its message streams opened
// from now on take, except those whose message has an urgency of its own (see
// messagePriority). It is safe to call from any goroutine.
func (f *datagramFlow) setPriority(priority callPriority) {
	if f == nil {
		return
	}
	value := uint32(1)<<16 | uint32(priority.Urgency)<<8
	if priority.Incremental {
		value |= 1
	}
	f.priority.Store(value)
}

// messagePriority returns the priority of the stream of a message whose own
// priority is own: the call's, unless the message has an urgency of its own,
// which it then takes with the call's incremental flag. ok is false for a
// message that takes the call's priority on a call without one.
func (f *datagramFlow) messagePriority(own MessagePriority) (priority callPriority, ok bool) {
	call, ok := f.callPriority()
	urgency, set := own.Urgency()
	if !set {
		return call, ok
	}
	// A call without a priority ranks as incremental.
	return callPriority{Urgency: urgency, Incremental: !ok || call.Incremental}, true
}

// callPriority returns the priority set with setPriority, and false for none.
func (f *datagramFlow) callPriority() (callPriority, bool) {
	value := f.priority.Load()
	if value == 0 {
		return callPriority{}, false
	}
	return callPriority{Urgency: uint8(value >> 8), Incremental: value&1 != 0}, true
}

// send writes each message of batch, which are encoded MESSAGE or ZSTD_MESSAGE
// frames, on a message stream of its own. It waits for a slot while the call has
// as many streams open as it may, and for the peer's stream credit while it has
// none; ctx ends the wait. The error is the call's, not a stream's: a stream the
// peer stopped drops its message, as the specification says, and is not an
// error.
func (s *messageStreamSender) send(ctx context.Context, batch []encodedMessage) error {
	for i := range batch {
		if err := s.sendOne(ctx, batch[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *messageStreamSender) sendOne(ctx context.Context, message encodedMessage) error {
	// A direction that ended has taken every slot, so this checks first.
	s.mu.Lock()
	closed, dropped := s.closed, message.options.Group < s.groupFloor
	s.mu.Unlock()
	if closed {
		return Cancelled("the direction ended")
	}
	if dropped {
		// Its group was superseded before the sender took it.
		return nil
	}
	var slot int
	select {
	case slot = <-s.free:
	case <-ctx.Done():
		return statusFromContextError(ctx.Err())
	}
	// A supersede may have come while it waited for the slot.
	s.mu.Lock()
	dropped = message.options.Group < s.groupFloor
	s.mu.Unlock()
	if dropped {
		s.free <- slot
		return nil
	}
	stream, err := s.flow.mux.uni.openUniStream(ctx)
	if err != nil {
		s.free <- slot
		if ctx.Err() != nil {
			return statusFromContextError(ctx.Err())
		}
		return err
	}
	if priority, ok := s.flow.messagePriority(message.options.Priority); ok {
		stream.setPriority(priority)
	}
	s.mu.Lock()
	// Or while it waited for stream credit: the stream is reset at once.
	dropped = message.options.Group < s.groupFloor
	if !dropped {
		s.active[slot] = stream
		s.options[slot] = message.options
	}
	s.mu.Unlock()
	if dropped {
		stream.abandon()
		s.finish(slot, false)
		return nil
	}

	buf := appendMessageStream((*s.scratch)[:0], s.flow.id, message)
	if stream.tryWrite(buf) {
		// The transport took the message and the stream is as good as
		// finished: no goroutine is needed for it.
		counted := s.commit(slot) && stream.Close() == nil
		if cap(buf) <= messageStreamScratch {
			*s.scratch = buf[:0]
		}
		s.finish(slot, counted)
		return nil
	}
	// The write may have to wait for flow control, or for QUIC to send it: a
	// goroutine of its own, so the messages behind it do not wait. buf goes
	// with it, and a pooled buffer takes its place.
	given := s.scratch
	*given = buf
	s.scratch = messageStreamBuffers.Get().(*[]byte)
	go s.writeSlow(ctx, slot, stream, given)
	return nil
}

// writeSlow writes buf, a whole message stream, and finishes the stream. It
// releases buf to messageStreamBuffers once the write returned, after which
// the transport no longer refers to it, even if the write failed.
func (s *messageStreamSender) writeSlow(ctx context.Context, slot int, stream uniSendStream, buf *[]byte) {
	// The call ending abandons the stream, which unblocks the write.
	stop := context.AfterFunc(ctx, stream.abandon)
	_, err := stream.Write(*buf)
	releaseMessageStreamBuffer(buf)
	counted := err == nil && s.commit(slot)
	if counted {
		err = stream.Close()
		counted = err == nil
	}
	stop()
	if err != nil {
		// The peer stopped the stream, the call ended, or the connection is
		// gone: the message is dropped, and the call has its own way to end.
		stream.abandon()
	}
	s.finish(slot, counted)
}

// commit takes the stream in slot, whose whole message was handed to QUIC, out
// of the ones supersede resets, right before it is finished with FIN. It
// returns false if supersede reset it first.
func (s *messageStreamSender) commit(slot int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active[slot] == nil {
		return false
	}
	s.active[slot] = nil
	return true
}

// finish releases the slot of a stream, counted if it was finished with FIN
// and not abandoned.
func (s *messageStreamSender) finish(slot int, counted bool) {
	s.mu.Lock()
	if counted {
		s.finished++
	}
	// A stream whose write failed is still in the slot; it is out of reach now.
	s.active[slot] = nil
	s.mu.Unlock()
	s.free <- slot
}

// supersede abandons the streams of the direction that are still being
// written and whose messages filters select (see SupersedeFilter): they are
// reset with code 1, and do not count toward STREAM_COUNT. Streams whose whole
// message was handed to QUIC are not reset (see active). Messages the sender
// takes after it are not affected, except that a BeforeGroup filter also
// drops those of the groups below its group (see groupFloor).
func (s *messageStreamSender) supersede(filters []SupersedeFilter) {
	var streams [messageStreamLimit]uniSendStream
	n := 0
	s.mu.Lock()
	s.groupFloor = max(s.groupFloor, supersedeGroupFloor(filters))
	for i, stream := range s.active {
		if stream != nil && supersedeMatches(filters, s.options[i]) {
			streams[n] = stream
			n++
			s.active[i] = nil
		}
	}
	s.mu.Unlock()
	for _, stream := range streams[:n] {
		stream.abandon()
	}
}

// finishStreams waits until every stream the sender opened was written and
// finished, and stops it from opening more. It returns the call's error if ctx
// ends first.
func (s *messageStreamSender) finishStreams(ctx context.Context) error {
	s.mu.Lock()
	already := s.closed
	s.closed = true
	s.mu.Unlock()
	if already {
		return nil
	}
	// Taking every slot waits for the streams that hold one.
	for range messageStreamLimit {
		select {
		case <-s.free:
		case <-ctx.Done():
			return statusFromContextError(ctx.Err())
		}
	}
	return nil
}

// count returns how many streams were finished with FIN and not abandoned.
func (s *messageStreamSender) count() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finished
}

// sendMessageStreams sends batch on message streams; see
// messageStreamSender.send.
func (f *datagramFlow) sendMessageStreams(ctx context.Context, batch []encodedMessage) error {
	return f.out.send(ctx, batch)
}

// finishMessageStreams ends the sending direction's message streams: it waits
// for the ones still being written and opens no more. It is safe on a flow that
// sends none.
func (f *datagramFlow) finishMessageStreams(ctx context.Context) error {
	if f == nil || f.out == nil {
		return nil
	}
	return f.out.finishStreams(ctx)
}

// appendStreamCount appends the STREAM_COUNT that ends the sending direction of
// the call, if it ended any message stream with FIN and did not abandon it. It
// is safe on a nil flow. Call finishMessageStreams first.
func (f *datagramFlow) appendStreamCount(dst []byte) []byte {
	if f == nil || f.out == nil {
		return dst
	}
	if count := f.out.count(); count > 0 {
		return appendStreamCountFrame(dst, count)
	}
	return dst
}

// supersedeMessageStreams abandons the unfinished message streams of the call's
// sending direction whose messages filters select. It is safe on a flow that
// sends none.
func (f *datagramFlow) supersedeMessageStreams(filters []SupersedeFilter) {
	if f != nil && f.out != nil {
		f.out.supersede(filters)
	}
}

// SupersedeResponses abandons the response messages of the call that ctx, a
// handler's context, belongs to that the runtime is still writing: every
// message stream of the response direction whose message QUIC has not sent
// yet is reset (QUIC RESET_STREAM with code 1), so the client drops those
// messages and the server stops sending them. Use it when a newer message makes
// the older ones worthless, such as a fresh snapshot of state or a newer video
// frame, before sending it.
//
// With filters, it abandons only the messages that one of them selects by the
// options they were sent with (see SetMessageOptions and SupersedeFilter), such
// as the older groups of pictures with BeforeGroup, or the frames that no
// other frame needs with FromLayer. Without, it abandons every one. BeforeGroup
// also drops the messages of the older groups that the runtime takes later,
// which reaches the ones read ahead of the supersede; see BeforeGroup.
//
// It affects only the messages the runtime has already taken from the
// handler's response stream and put on message streams, which is to say the
// responses of a method whose response delivery is DeliveryDroppable or
// DeliveryUnreliable, on a call whose client takes message streams. Messages
// that are still queued in the handler's own stream, or that the handler returns
// afterwards, are sent as usual (unless a BeforeGroup filter selects them), and so are messages that travel as datagrams
// or on the call's stream. quic-go does not report when the peer acknowledged a
// stream, so a message is not reset once QUIC has sent all of it but at most its
// last packet, or queued the whole of a message that fits in one: QUIC keeps
// retransmitting what of it is lost, and the client gets it. Streams reset this
// way are left out of the STREAM_COUNT that ends the response.
//
// It does nothing where the call does not use message streams, and ErrNoHandlerContext
// is returned for a context that is not a handler's.
func SupersedeResponses(ctx context.Context, filters ...SupersedeFilter) error {
	state, ok := ctx.Value(handlerContextKey{}).(*callState)
	if !ok {
		return ErrNoHandlerContext
	}
	if state.request != nil {
		state.request.flow.supersedeMessageStreams(filters)
	}
	return nil
}

// requestSuperseder is implemented by the response streams of client calls
// that can abandon their request message streams.
type requestSuperseder interface {
	supersedeRequests(filters []SupersedeFilter)
}
