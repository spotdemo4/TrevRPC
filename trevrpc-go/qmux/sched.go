package qmux

import "slices"

// Streams are scheduled by priority, with the meaning of RFC 9218's urgency
// and incremental parameters, as quic-go schedules QUIC streams: urgency runs
// from 0, most urgent, to 7, least urgent, and a more urgent stream always
// sends first. At one urgency, streams that are not incremental send one at a
// time, in the order they were given their priority, ahead of the incremental
// streams, which take turns of streamQuantum bytes. Priority only orders the
// data that may be sent: a stream blocked on flow control lets the next one
// send.

const (
	// defaultUrgency and defaultIncremental are the priority of a stream that
	// was given none, as in quic-go.
	defaultUrgency     = 3
	defaultIncremental = true
	// urgencies is the number of urgency levels.
	urgencies = 8
)

// sendQueue holds the streams that may have something to send, by urgency.
// A stream is queued while its inReady is set.
type sendQueue struct {
	levels [urgencies]sendLevel
	// order numbers the streams that are given a non-incremental priority.
	order uint64
	// scratch is reused for the streams that take another turn.
	scratch []*Stream
}

// sendLevel is the queued streams of one urgency.
type sendLevel struct {
	// sequential is the non-incremental streams, by order.
	sequential []*Stream
	// shared is the incremental streams, in turn order.
	shared []*Stream
}

// empty reports whether no stream is queued.
func (q *sendQueue) empty() bool {
	for i := range q.levels {
		if len(q.levels[i].sequential) > 0 || len(q.levels[i].shared) > 0 {
			return false
		}
	}
	return true
}

// push queues st by its priority.
func (q *sendQueue) push(st *Stream) {
	level := &q.levels[st.urgency]
	if st.incremental {
		level.shared = append(level.shared, st)
		return
	}
	i, _ := slices.BinarySearchFunc(level.sequential, st.order, func(queued *Stream, order uint64) int {
		return compareOrder(queued.order, order)
	})
	level.sequential = slices.Insert(level.sequential, i, st)
}

// remove takes st out of the queue.
func (q *sendQueue) remove(st *Stream) {
	level := &q.levels[st.urgency]
	if st.incremental {
		level.shared = slices.DeleteFunc(level.shared, func(queued *Stream) bool { return queued == st })
	} else {
		level.sequential = slices.DeleteFunc(level.sequential, func(queued *Stream) bool { return queued == st })
	}
}

// contains reports whether st is queued; for tests.
func (q *sendQueue) contains(st *Stream) bool {
	return q.count(st) > 0
}

// count reports how many times st is queued; for tests.
func (q *sendQueue) count(st *Stream) int {
	n := 0
	for i := range q.levels {
		for _, queued := range q.levels[i].sequential {
			if queued == st {
				n++
			}
		}
		for _, queued := range q.levels[i].shared {
			if queued == st {
				n++
			}
		}
	}
	return n
}

func compareOrder(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// SetPriority sets the priority of the stream's sending direction, with the
// meaning of RFC 9218's urgency and incremental parameters. Urgency is clipped
// to 0 through 7, lower values sending first. At one urgency, streams that are
// not incremental send one at a time, in the order SetPriority was called for
// them, ahead of the incremental streams, which take turns. A stream starts
// at urgency 3, incremental, as in quic-go. The new priority applies to the
// data not yet sent.
func (st *Stream) SetPriority(urgency int8, incremental bool) {
	urgency = max(0, min(urgency, urgencies-1))
	s := st.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if st.urgency == uint8(urgency) && st.incremental == incremental {
		return
	}
	if st.inReady {
		s.queue.remove(st)
	}
	st.urgency, st.incremental = uint8(urgency), incremental
	if !incremental {
		s.queue.order++
		st.order = s.queue.order
	}
	if st.inReady {
		s.queue.push(st)
		s.wakeWriter()
	}
}

// Priority returns the stream's priority, as SetPriority last set it.
func (st *Stream) Priority() (urgency int8, incremental bool) {
	st.session.mu.Lock()
	defer st.session.mu.Unlock()
	return int8(st.urgency), st.incremental
}

// sendResult is what sendStreamLocked did with a stream.
type sendResult uint8

const (
	// sendNoRoom: the record is full. The stream stays queued.
	sendNoRoom sendResult = iota
	// sendMore: the stream sent and has more to send. It stays queued.
	sendMore
	// sendBlocked: the stream is blocked on the connection's flow control
	// limit, which MAX_DATA lifts. It stays queued.
	sendBlocked
	// sendDequeued: the stream left the queue, having sent everything, been
	// reset or run into its own flow control limit. Write, Close or
	// MAX_STREAM_DATA queues it again.
	sendDequeued
)

// appendStreamDataLocked appends STREAM frames of the queued streams by
// priority until the record is full or nothing more may be sent. It reports
// whether another record has data to send.
func (s *Session) appendStreamDataLocked(b []byte, limit int) ([]byte, bool) {
	for i := range s.queue.levels {
		level := &s.queue.levels[i]
		var full bool
		if b, full = s.appendSequentialLocked(b, limit, level); full {
			return b, true
		}
		if b, full = s.appendSharedLocked(b, limit, level); full {
			return b, true
		}
	}
	return b, false
}

// appendSequentialLocked sends the non-incremental streams of level one at a
// time, each as much as it may before the next. It reports whether the record
// is full.
func (s *Session) appendSequentialLocked(b []byte, limit int, level *sendLevel) ([]byte, bool) {
	kept := level.sequential[:0]
	for i, stream := range level.sequential {
		result := sendMore
		for result == sendMore {
			b, result = s.sendStreamLocked(b, limit, stream, uint64(limit))
		}
		switch result {
		case sendNoRoom:
			level.sequential = append(kept, level.sequential[i:]...)
			return b, true
		case sendBlocked:
			kept = append(kept, stream)
		}
	}
	clear(level.sequential[len(kept):])
	level.sequential = kept
	return b, false
}

// appendSharedLocked sends the incremental streams of level in turns of
// streamQuantum bytes, taking turns until the record is full or none of them
// may send more. It reports whether the record is full.
func (s *Session) appendSharedLocked(b []byte, limit int, level *sendLevel) ([]byte, bool) {
	for len(level.shared) > 0 {
		again := s.queue.scratch[:0]
		kept := level.shared[:0]
		for i, stream := range level.shared {
			var result sendResult
			b, result = s.sendStreamLocked(b, limit, stream, streamQuantum)
			switch result {
			case sendNoRoom:
				kept = append(kept, level.shared[i:]...)
				level.shared = append(kept, again...)
				clear(again)
				s.queue.scratch = again[:0]
				return b, true
			case sendMore:
				again = append(again, stream)
			case sendBlocked:
				kept = append(kept, stream)
			}
		}
		n := len(kept) + len(again)
		clear(level.shared[n:])
		// Streams that took their turn go after those that could not.
		level.shared = append(kept, again...)
		clear(again)
		s.queue.scratch = again[:0]
		if len(again) == 0 {
			return b, false
		}
	}
	return b, false
}

// sendStreamLocked appends one STREAM frame of at most quantum bytes of
// stream, or its FIN.
func (s *Session) sendStreamLocked(b []byte, limit int, stream *Stream, quantum uint64) ([]byte, sendResult) {
	const minFrame = 32
	if limit-len(b) < minFrame {
		return b, sendNoRoom
	}
	if stream.resetSent {
		stream.inReady = false
		return b, sendDequeued
	}
	pending := len(stream.sendBuf) - stream.sendHead
	credit := min(stream.sendMax-stream.sent, s.connSendMax-s.connSent)
	n := min(uint64(pending), credit, quantum)
	room := max(limit-len(b)-streamFrameOverhead(stream.id, stream.sent, int(n)), 0)
	if uint64(room) < n {
		n = uint64(room)
	}
	fin := stream.finRequested && n == uint64(pending)
	if n == 0 && !fin {
		switch {
		case pending == 0 || stream.sent == stream.sendMax:
			// Nothing to send, or blocked on the stream's own limit.
			stream.inReady = false
			return b, sendDequeued
		case credit == 0:
			return b, sendBlocked
		default:
			return b, sendNoRoom
		}
	}
	data := stream.sendBuf[stream.sendHead : stream.sendHead+int(n)]
	b = appendStreamFrame(b, stream.id, stream.sent, data, fin)
	stream.sendHead += int(n)
	if stream.sendHead == len(stream.sendBuf) {
		stream.sendBuf, stream.sendHead = stream.sendBuf[:0], 0
	}
	stream.sent += n
	s.connSent += n
	stream.writeNotify.notify()
	switch {
	case fin:
		stream.finSent = true
		stream.inReady = false
		stream.maybeRemoveLocked()
		return b, sendDequeued
	case len(stream.sendBuf) > stream.sendHead || stream.finRequested:
		return b, sendMore
	default:
		stream.inReady = false
		return b, sendDequeued
	}
}
