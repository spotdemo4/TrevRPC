package trevrpc

import (
	"io"
	"sync"
)

// priorityUpdater is a response stream whose call can change its priority
// while it runs; see ServerStreamingCall.SetPriority.
type priorityUpdater interface {
	updatePriority(callPriority)
	// closePriorityUpdates refuses later changes, as the call's requests
	// end; one made before still goes out.
	closePriorityUpdates()
}

// priorityUpdates sends the PRIORITY_UPDATE frames of a client call on its
// request stream, in order with the call's other writes (see "Priority
// Updates" in the wire format).
//
// A change never waits on the network: it records the latest priority as
// pending, and a goroutine writes it once writeMu is free, or whoever holds
// writeMu, the call's writer or an earlier change's goroutine, writes it once
// its own write is done. So the frames carry the latest priority, and the
// changes that came in meanwhile are dropped.
type priorityUpdates struct {
	// writeMu is held by whoever writes the request stream.
	writeMu sync.Mutex
	// write writes a frame on the request stream, and apply gives the call's
	// own streams a priority.
	write func([]byte) error
	apply func(callPriority)

	// mu guards the fields below, and orders the applied priorities.
	mu         sync.Mutex
	pending    callPriority
	hasPending bool
	// open is set once the REQUEST went out, and ended once the request side
	// ended: updates are written only in between. closed is set when the
	// caller ends the requests: changes are refused from then on, and the
	// pending one still goes out. writing is set while an update is written.
	open    bool
	ended   bool
	closed  bool
	writing bool
}

func newPriorityUpdates(write func([]byte) error, apply func(callPriority)) *priorityUpdates {
	return &priorityUpdates{write: write, apply: apply}
}

// set gives the call priority: its own streams right away, and the server
// with a PRIORITY_UPDATE as soon as the request stream is free, written on a
// goroutine of its own. It does nothing once the requests were closed or the
// request side ended.
func (u *priorityUpdates) set(priority callPriority) {
	u.mu.Lock()
	if u.ended || u.closed {
		u.mu.Unlock()
		return
	}
	u.apply(priority)
	u.pending, u.hasPending = priority, true
	u.mu.Unlock()
	go u.flush()
}

// close refuses later changes, as the caller ends the requests. The pending
// change, if any, still goes out before the end.
func (u *priorityUpdates) close() {
	if u == nil {
		return
	}
	u.mu.Lock()
	u.closed = true
	u.mu.Unlock()
}

// takePending returns the pending priority if it may be written now, and
// marks it as being written; the caller calls written after the write.
func (u *priorityUpdates) takePending() (callPriority, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.hasPending || !u.open || u.ended {
		return callPriority{}, false
	}
	u.hasPending, u.writing = false, true
	return u.pending, true
}

// writePending writes the pending priority, if it may be written now. The
// caller holds writeMu. It reports whether it wrote.
func (u *priorityUpdates) writePending() bool {
	priority, ok := u.takePending()
	if !ok {
		return false
	}
	// A write that fails fails the call, which reports why.
	_ = u.write(appendPriorityUpdateFrame(nil, priority))
	u.mu.Lock()
	u.writing = false
	u.mu.Unlock()
	return true
}

// flush writes the pending priority unless someone else holds writeMu, in
// which case that one writes it after its own write.
func (u *priorityUpdates) flush() {
	for u.writeMu.TryLock() {
		wrote := u.writePending()
		u.writeMu.Unlock()
		if !wrote && !u.writable() {
			return
		}
	}
}

// writable reports whether a priority waits that may be written now, after
// whoever held writeMu released it.
func (u *priorityUpdates) writable() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.hasPending && u.open && !u.ended
}

// opened records that the REQUEST went out. The caller holds writeMu and
// flushes after releasing it.
func (u *priorityUpdates) opened() {
	u.mu.Lock()
	u.open = true
	u.mu.Unlock()
}

// endLocked writes the pending priority, if any, and ends the updates, as the
// request side is about to end. The caller holds writeMu.
func (u *priorityUpdates) endLocked() {
	u.writePending()
	u.stop()
}

// finishHeld ends the updates and the request side a server-streaming call
// held open for them, once its response ended: with end, a FIN, unless an
// update is being written, which may be blocked and leave half a frame, in
// which case with reset.
func (u *priorityUpdates) finishHeld(end func() error, reset func()) {
	u.mu.Lock()
	u.ended, u.hasPending = true, false
	writing := u.writing
	u.mu.Unlock()
	if writing {
		reset()
		return
	}
	// Whoever holds writeMu now writes nothing, and releases it at once.
	u.writeMu.Lock()
	// The server stops the request side after its STATUS, so a FIN that
	// fails then is no error.
	_ = end()
	u.writeMu.Unlock()
}

// stop ends the updates without writing anything: the request side was
// aborted or is no longer read.
func (u *priorityUpdates) stop() {
	if u == nil {
		return
	}
	u.mu.Lock()
	u.ended, u.hasPending = true, false
	u.mu.Unlock()
}

// updatingSink is the request sink of a streaming call that sends priority
// updates: it orders the writer's writes with them, and ends them before the
// counts and the FIN that end the requests.
type updatingSink struct {
	sink    requestSink
	updates *priorityUpdates
}

// Write writes data after the pending change, so that a change goes out
// ahead of the requests sent after it.
func (s *updatingSink) Write(data []byte) (int, error) {
	s.updates.writeMu.Lock()
	s.updates.writePending()
	n, err := s.sink.Write(data)
	s.updates.opened()
	s.updates.writeMu.Unlock()
	s.updates.flush()
	return n, err
}

func (s *updatingSink) writeMessageFrames(header []byte, messages []encodedMessage) error {
	s.updates.writeMu.Lock()
	s.updates.writePending()
	err := writeMessageFrames(s.sink, header, messages)
	s.updates.opened()
	s.updates.writeMu.Unlock()
	s.updates.flush()
	return err
}

// endPriorityUpdates implements priorityUpdateEnder.
func (s *updatingSink) endPriorityUpdates() {
	s.updates.writeMu.Lock()
	s.updates.endLocked()
	s.updates.writeMu.Unlock()
}

func (s *updatingSink) Close() error {
	s.endPriorityUpdates()
	return s.sink.Close()
}

func (s *updatingSink) cancelWrite() {
	s.updates.stop()
	s.sink.cancelWrite()
}

// priorityUpdateEnder is a request writer that sends priority updates, which
// end before the DATAGRAM_COUNT and STREAM_COUNT that end the requests.
type priorityUpdateEnder interface {
	endPriorityUpdates()
}

// endPriorityUpdates ends the priority updates of writer, if it sends any.
func endPriorityUpdates(writer io.Writer) {
	if ender, ok := writer.(priorityUpdateEnder); ok {
		ender.endPriorityUpdates()
	}
}
