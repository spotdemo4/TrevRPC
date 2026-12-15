package qmux

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

// schedSession is a session with only what the scheduler reads: a large
// connection flow control limit and no writer.
func schedSession() *Session {
	return &Session{ctx: context.Background(), connSendMax: 1 << 30, version: &Draft02}
}

// queueStream makes stream id of s with size bytes to send and queues it,
// with the priority urgency and incremental unless urgency is negative.
func queueStream(s *Session, id uint64, size int, urgency int8, incremental bool) *Stream {
	st := newStream(s, id, 1<<30, 1<<20)
	s.streams = map[uint64]*Stream{}
	st.sendBuf = make([]byte, size)
	if urgency >= 0 {
		st.SetPriority(urgency, incremental)
	}
	st.markReadyLocked()
	return st
}

// contains reports whether st is queued.
func (q *sendQueue) contains(st *Stream) bool { return q.count(st) > 0 }

// count reports how many times st is queued.
func (q *sendQueue) count(st *Stream) int {
	n := 0
	for i := range q.levels {
		for _, queued := range slices.Concat(q.levels[i].sequential, q.levels[i].shared) {
			if queued == st {
				n++
			}
		}
	}
	return n
}

// sendOrder builds records of limit bytes until nothing more is sent, and
// returns the stream of each STREAM frame with its length, as "id:length".
func sendOrder(t *testing.T, s *Session, limit int) []string {
	t.Helper()
	var order []string
	for range 1000 {
		b, more := s.appendStreamDataLocked(make([]byte, 0, limit), limit)
		parser := frameParser{buf: b, version: s.version}
		for parser.more() {
			f, err := parser.next()
			if err != nil {
				t.Fatal(err)
			}
			order = append(order, fmt.Sprintf("%d:%d", f.streamID, len(f.data)))
		}
		if !more {
			return order
		}
	}
	t.Fatal("the scheduler never ran out of data")
	return nil
}

func TestEqualPrioritiesTakeTurns(t *testing.T) {
	s := schedSession()
	queueStream(s, 0, 2*streamQuantum, -1, false)
	queueStream(s, 4, 2*streamQuantum, -1, false)
	got := sendOrder(t, s, 1<<20)
	want := []string{"0:16384", "4:16384", "0:16384", "4:16384"}
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestMoreUrgentStreamsSendFirst(t *testing.T) {
	s := schedSession()
	queueStream(s, 0, 2*streamQuantum, 6, true)
	queueStream(s, 4, 2*streamQuantum, -1, false) // the default, urgency 3
	queueStream(s, 8, 2*streamQuantum, 1, true)
	got := sendOrder(t, s, 1<<20)
	want := []string{"8:16384", "8:16384", "4:16384", "4:16384", "0:16384", "0:16384"}
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestUrgencyHoldsAcrossRecords checks that a less urgent stream waits for
// the more urgent one even when the more urgent one fills several records.
func TestUrgencyHoldsAcrossRecords(t *testing.T) {
	s := schedSession()
	queueStream(s, 0, 4096, 7, true)
	queueStream(s, 4, 3000, 0, true)
	got := sendOrder(t, s, 1100)
	for i, frame := range got {
		if frame[0] == '0' {
			if sent := got[:i]; len(sent) == 0 || sent[len(sent)-1][0] != '4' {
				t.Fatalf("order = %v", got)
			}
			for _, rest := range got[i:] {
				if rest[0] == '4' {
					t.Fatalf("the urgent stream sent after the background one started: %v", got)
				}
			}
			return
		}
	}
	t.Fatalf("order = %v", got)
}

func TestNonIncrementalStreamsSendOneAtATimeAheadOfIncrementalOnes(t *testing.T) {
	s := schedSession()
	queueStream(s, 0, 2*streamQuantum, 3, true)
	queueStream(s, 4, 3*streamQuantum, 3, false)
	queueStream(s, 8, streamQuantum, 3, false)
	got := sendOrder(t, s, 1<<20)
	want := []string{"4:49152", "8:16384", "0:16384", "0:16384"}
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestSetPriorityMovesAQueuedStream(t *testing.T) {
	s := schedSession()
	queueStream(s, 0, streamQuantum, -1, false)
	late := queueStream(s, 4, streamQuantum, -1, false)
	late.SetPriority(0, true)
	if got, want := sendOrder(t, s, 1<<20), []string{"4:16384", "0:16384"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
	if !s.queue.empty() {
		t.Fatal("streams stayed queued after sending everything")
	}
}

// TestSetPrioritySameNonIncrementalKeepsOrder checks that repeating a
// non-incremental priority does not send the stream behind the others.
func TestSetPrioritySameNonIncrementalKeepsOrder(t *testing.T) {
	s := schedSession()
	first := queueStream(s, 0, streamQuantum, 5, false)
	queueStream(s, 4, streamQuantum, 5, false)
	first.SetPriority(5, false)
	if got, want := sendOrder(t, s, 1<<20), []string{"0:16384", "4:16384"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestSetPriorityClipsUrgency(t *testing.T) {
	s := schedSession()
	st := queueStream(s, 0, 1, -1, false)
	if urgency, incremental := st.Priority(); urgency != 3 || !incremental {
		t.Fatalf("Priority() = %d, %v; want the default 3, true", urgency, incremental)
	}
	st.SetPriority(100, false)
	if urgency, incremental := st.Priority(); urgency != 7 || incremental {
		t.Fatalf("Priority() = %d, %v; want 7, false", urgency, incremental)
	}
	st.SetPriority(-5, true)
	if urgency, _ := st.Priority(); urgency != 0 {
		t.Fatalf("urgency = %d, want 0", urgency)
	}
}

// TestBlockedStreamLetsTheNextSend checks that priority never holds data
// back: a more urgent stream blocked on its own flow control limit lets a
// less urgent one use the record.
func TestBlockedStreamLetsTheNextSend(t *testing.T) {
	s := schedSession()
	blocked := queueStream(s, 0, streamQuantum, 0, false)
	blocked.sendMax = 100
	queueStream(s, 4, 200, 7, true)
	if got, want := sendOrder(t, s, 1<<20), []string{"0:100", "4:200"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestConnectionBlockedStreamsStayQueued checks that streams blocked on the
// connection limit keep their place for when MAX_DATA arrives.
func TestConnectionBlockedStreamsStayQueued(t *testing.T) {
	s := schedSession()
	s.connSendMax = 10
	a := queueStream(s, 0, 100, 2, false)
	b := queueStream(s, 4, 100, 2, true)
	if got, want := sendOrder(t, s, 1<<20), []string{"0:10"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
	if !s.queue.contains(a) || !s.queue.contains(b) {
		t.Fatal("blocked streams left the queue")
	}
	s.connSendMax = 1 << 30
	if got, want := sendOrder(t, s, 1<<20), []string{"0:90", "4:100"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}
