package trevrpc

import (
	"context"
	"sync"
)

// A call's priority is how it ranks against the other calls on its
// connection, with the meaning of RFC 9218's urgency and incremental
// parameters: urgency runs from 0, most urgent, to 7, least urgent, and an
// incremental call shares bandwidth with the other incremental calls of its
// urgency, while a call that is not incremental goes ahead of them, one at a
// time. A call without a priority ranks as urgency 3, incremental.

const (
	// defaultUrgency is the urgency of a call without a priority, and of an
	// RpcPriority without an urgency.
	defaultUrgency uint8 = 3
	// maxUrgency is the least urgent urgency; larger values count as it.
	maxUrgency uint8 = 7
)

// callPriority is a call's priority, normalized: Urgency is at most
// maxUrgency.
type callPriority struct {
	Urgency     uint8
	Incremental bool
}

// newCallPriority returns the priority with urgency clamped to maxUrgency.
func newCallPriority(urgency uint8, incremental bool) callPriority {
	return callPriority{Urgency: min(urgency, maxUrgency), Incremental: incremental}
}

// wire returns the RpcPriority a sender writes for p: urgency always, and
// incremental only when set.
func (p callPriority) wire() *wirePriority {
	urgency := uint32(p.Urgency)
	info := &wirePriority{Urgency: &urgency}
	if p.Incremental {
		incremental := true
		info.Incremental = &incremental
	}
	return info
}

// WithPriority's documentation, in client.go, describes priorities to
// applications.

// rfc9218Stream is a stream whose transport takes RFC 9218 priorities, as
// quic-go's and the in-tree QMux streams do.
type rfc9218Stream interface {
	SetPriority(urgency int8, incremental bool)
}

// setStreamPriority gives stream a call's priority.
func setStreamPriority(stream rfc9218Stream, priority callPriority) {
	// Urgency is at most maxUrgency, so it fits.
	stream.SetPriority(int8(priority.Urgency), priority.Incremental)
}

// prioritizedServerStream is implemented by the server streams whose
// transport schedules streams by priority.
type prioritizedServerStream interface {
	// trevrpcPriorityStream returns the transport stream whose send direction
	// carries the response, or nil when it has no stream priorities.
	trevrpcPriorityStream() rfc9218Stream
}

// responsePriority orders the changes of the priority of a call's response on
// the server while the call runs, so that the latest change wins. The handler
// makes them with SetResponsePriority, and the client with the PRIORITY_UPDATE
// frames of its request stream, which whatever reads that stream applies.
type responsePriority struct {
	mu sync.Mutex
	// client is the latest priority a PRIORITY_UPDATE gave, if updated.
	client  callPriority
	updated bool
	// changed is closed by the next PRIORITY_UPDATE, if someone waits for it;
	// see changes.
	changed chan struct{}
}

// set gives the response stream of request and the call's message streams
// priority.
func (p *responsePriority) set(request *wireRequest, priority callPriority) {
	p.mu.Lock()
	defer p.mu.Unlock()
	applyResponsePriority(request, priority)
}

// update applies a priority the client sent in a PRIORITY_UPDATE, and keeps it
// as the client's.
func (p *responsePriority) update(request *wireRequest, priority callPriority) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.client, p.updated = priority, true
	applyResponsePriority(request, priority)
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

// changes returns a channel that the next PRIORITY_UPDATE closes. Nothing is
// allocated for the calls whose updates nobody waits for.
func (p *responsePriority) changes() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}

// applyResponsePriority gives the response stream of request, where the server
// reaches it, and the call's message streams priority.
func applyResponsePriority(request *wireRequest, priority callPriority) {
	if request.priorityStream != nil {
		setStreamPriority(request.priorityStream, priority)
	}
	request.flow.setPriority(priority)
}

// clientUpdate returns the latest priority the client sent in a
// PRIORITY_UPDATE, and false before the first.
func (p *responsePriority) clientUpdate() (callPriority, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.client, p.updated
}

// prioritizeResponse gives the response stream of request the priority the
// request carries, or else fallback, the route's default, and keeps the
// stream on the request for SetResponsePriority and the client's updates.
// Without either, the stream stays at the transport's default, which ranks as
// urgency 3, incremental.
func prioritizeResponse(stream rpcStream, request *wireRequest, fallback *callPriority) {
	prioritized, ok := stream.(prioritizedServerStream)
	if !ok {
		return
	}
	request.priorityStream = prioritized.trevrpcPriorityStream()
	if request.priorityStream == nil {
		return
	}
	if priority, ok := request.priority(); ok {
		setStreamPriority(request.priorityStream, priority)
	} else if fallback != nil {
		setStreamPriority(request.priorityStream, *fallback)
	}
}

// updatePriority applies a PRIORITY_UPDATE of the call's request stream.
func (s *callState) updatePriority(priority callPriority) {
	s.priority.update(s.request, priority)
}

// RoutePriority sets the default priority of the route's responses, which
// applies to calls whose request carries no priority; see WithPriority for
// what priorities mean. Generated registration passes the method's schema
// option.
func RoutePriority(urgency uint8, incremental bool) RouteOption {
	priority := newCallPriority(urgency, incremental)
	return func(config *routeConfig) {
		config.priority = &priority
	}
}

// SetResponsePriority changes the priority of the response stream of the call
// that ctx, a handler's context, belongs to; see WithPriority for what
// priorities mean. It applies to the response data not yet sent, so it
// matters to streaming responses, and it may be called any number of times.
// The client can change the priority too while the call runs, and the latest
// change wins.
//
// It has no effect where the server cannot reach the call's stream: in a
// context that NewHandlerContext built, on WebTransport, whose Go
// implementation has no stream priorities, and on the ordinary HTTP mapping,
// where the HTTP/3 server applies the client's RFC 9218 Priority header
// instead.
func SetResponsePriority(ctx context.Context, urgency uint8, incremental bool) error {
	state, ok := ctx.Value(handlerContextKey{}).(*callState)
	if !ok {
		return ErrNoHandlerContext
	}
	priority := newCallPriority(urgency, incremental)
	if state.request == nil {
		return nil
	}
	// The call's message streams take the new priority too.
	state.priority.set(state.request, priority)
	return nil
}

// RequestPriority returns the priority the client gave the call that ctx, a
// handler's context, belongs to; see WithPriority for what priorities mean:
// the latest one the client sent while the call runs, or else the one its
// request carries. An urgency above 7 reads as 7. ok is false for a call whose
// client gave no priority, whatever the route's default, for a context that
// NewHandlerContext built, and outside a handler.
func RequestPriority(ctx context.Context) (urgency uint8, incremental bool, ok bool) {
	state, found := ctx.Value(handlerContextKey{}).(*callState)
	if !found || state.request == nil {
		return 0, false, false
	}
	priority, ok := state.priority.clientUpdate()
	if !ok {
		priority, ok = state.request.priority()
	}
	return priority.Urgency, priority.Incremental, ok
}

// priority returns the priority the request carries, and false for a request
// without one. An absent urgency is 3, and urgencies above 7 count as 7.
func (m *wireRequest) priority() (callPriority, bool) {
	if m.Priority == nil {
		return callPriority{}, false
	}
	return m.Priority.normalized(), true
}

// normalized returns the priority m carries: an absent urgency is 3, and
// urgencies above 7 count as 7. An absent incremental is false.
func (m *wirePriority) normalized() callPriority {
	p := callPriority{Urgency: defaultUrgency}
	if m.Urgency != nil {
		p.Urgency = uint8(min(*m.Urgency, uint32(maxUrgency)))
	}
	if m.Incremental != nil {
		p.Incremental = *m.Incremental
	}
	return p
}
