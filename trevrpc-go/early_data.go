package trevrpc

import (
	"context"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// 0-RTT early data lets a client that resumes a session send calls before
// the handshake completes, one round trip sooner. Anyone on the path can
// replay early data, and it is not forward secret, so only the methods the
// schema opts in may run from it: those with the early_data method option,
// which generated code passes as WithEarlyData and RouteEarlyData.
//
// The server enforces it with its own routes, whatever the client claims: a
// call whose route does not have RouteEarlyData waits until the handshake of
// its connection completes. A replayed flight never completes the handshake,
// since the attacker does not hold the keys, so a replayed call of any other
// method never runs.

// WithEarlyData lets a channel dialed with DialOptions.EarlyData send the
// call as 0-RTT early data, which can be replayed and is not forward secret;
// see the early_data method option. Only unary and server-streaming calls
// without datagram messages, message streams or priority updates
// (WithPriorityUpdates) go early; other calls wait for the handshake.
// Generated clients pass the method's schema option.
func WithEarlyData() CallOption {
	return func(config *callConfig) {
		config.earlyData = true
	}
}

// RouteEarlyData lets a listener with ListenOptions.EarlyData run the route's
// calls as they arrive in 0-RTT early data, where a replay can run them again,
// from any source address; see the early_data method option. Calls of every
// other route wait until the handshake completes. Registering a
// client-streaming or bidirectional route with it panics. Generated
// registration passes the method's schema option.
func RouteEarlyData() RouteOption {
	return func(config *routeConfig) {
		config.earlyData = true
	}
}

// handshakeStream is a server stream whose connection may not have completed
// its handshake.
type handshakeStream interface {
	// trevrpcHandshake returns a channel closed once the handshake of the
	// stream's connection completes, or nil when it had completed when the
	// stream was accepted.
	trevrpcHandshake() <-chan struct{}
}

// awaitHandshake holds a call of route that arrived on stream until the
// handshake of its connection completes, unless the route takes early data.
// It reports whether the call runs before the handshake completed, from 0-RTT
// early data, and fails when ctx ends first.
func awaitHandshake(ctx context.Context, stream rpcStream, route route) (early bool, err error) {
	handshakeStream, ok := stream.(handshakeStream)
	if !ok {
		return false, nil
	}
	handshake := handshakeStream.trevrpcHandshake()
	if handshake == nil {
		return false, nil
	}
	if route.earlyData {
		select {
		case <-handshake:
			return false, nil
		default:
			return true, nil
		}
	}
	if testHookHandshakeHeld != nil {
		testHookHandshakeHeld()
	}
	select {
	case <-handshake:
		return false, nil
	case <-ctx.Done():
		return false, statusFromContextError(ctx.Err())
	}
}

// testHookHandshakeHeld, when set by a test, runs each time awaitHandshake
// starts holding a call until the handshake completes.
var testHookHandshakeHeld func()

// pendingHandshake returns conn's HandshakeComplete channel, or nil when the
// handshake has completed.
func pendingHandshake(conn *quic.Conn) <-chan struct{} {
	handshake := conn.HandshakeComplete()
	select {
	case <-handshake:
		return nil
	default:
		return handshake
	}
}

// waitForHandshake waits until conn completes its handshake, and reports
// whether it did before the connection closed.
func waitForHandshake(conn *quic.Conn) bool {
	select {
	case <-conn.HandshakeComplete():
		return true
	case <-conn.Context().Done():
		return false
	}
}

// earlyHandshake is the handshake of a client connection that sent 0-RTT
// early data. Calls with side effects wait for it to settle; so do the
// early calls whose responses failed, to learn whether the server rejected
// 0-RTT, which discards everything sent early.
type earlyHandshake struct {
	// settled is closed once the handshake completed, and the connection is
	// usable again after a rejection, or the connection failed first.
	settled chan struct{}
	// rejected and failed are written before settled is closed.
	rejected bool
	failed   bool
}

// earlySettleTimeout bounds how long a rejected connection may take to become
// usable again once its handshake completed.
const earlySettleTimeout = 10 * time.Second

// newEarlyHandshake watches the handshake of conn, a connection that holds
// 0-RTT keys, and runs onSettled, once it settles successfully and before
// calls that wait for it proceed.
func newEarlyHandshake(conn *quic.Conn, onSettled func()) *earlyHandshake {
	h := &earlyHandshake{settled: make(chan struct{})}
	go func() {
		defer close(h.settled)
		if !waitForHandshake(conn) {
			h.failed = true
			return
		}
		if !conn.ConnectionState().Used0RTT {
			// The server rejected 0-RTT: the streams opened before are
			// gone, and the connection takes new ones once switched over.
			h.rejected = true
			ctx, cancel := context.WithTimeout(context.Background(), earlySettleTimeout)
			_, err := conn.NextConnection(ctx)
			cancel()
			if err != nil {
				h.failed = true
				return
			}
		}
		onSettled()
	}()
	return h
}

// wait waits until the handshake settles, and fails when it failed or when
// ctx ends first.
func (h *earlyHandshake) wait(ctx context.Context) error {
	select {
	case <-h.settled:
	case <-ctx.Done():
		return statusFromContextError(ctx.Err())
	}
	if h.failed {
		return Unavailable("transport unavailable: the QUIC handshake failed")
	}
	return nil
}

// wasRejected waits until the handshake settles and reports whether the
// server rejected 0-RTT. It returns false when ctx ends first.
func (h *earlyHandshake) wasRejected(ctx context.Context) bool {
	select {
	case <-h.settled:
		return h.rejected && !h.failed
	case <-ctx.Done():
		return false
	}
}

// pending reports whether the handshake has yet to settle.
func (h *earlyHandshake) pending() bool {
	select {
	case <-h.settled:
		return false
	default:
		return true
	}
}

// sendsEarly reports whether request may go out as early data: its method
// takes early data, and its request is complete when sent, without
// datagram messages or message streams, which the connection sets up only
// once the handshake settled, and without priority updates, which a resent
// call would not carry over.
func sendsEarly(request *wireRequest) bool {
	kind := request.rpcKind()
	if !request.earlyData || request.priorityUpdates || (kind != RPCKindUnary && kind != RPCKindServerStreaming) {
		return false
	}
	return request.delivery.effective(kind) == MethodDelivery{}
}

// earlyDataRejectedMessage is the message of the Unavailable status of a
// stream that the server's rejection of 0-RTT discarded.
const earlyDataRejectedMessage = "transport unavailable: 0-RTT rejected"

// rejectedEarly reports whether err failed a stream that the server's
// rejection of 0-RTT discarded, which the server never saw.
func rejectedEarly(err error) bool {
	status := StatusFromError(err)
	return status.Code == CodeUnavailable && status.Message == earlyDataRejectedMessage
}

// earlyCall sends a call as early data on generation, and sends it again on
// the 1-RTT connection when the server rejected 0-RTT. A rejection discards
// every stream opened early before the server sees any of it, so the call
// runs once, unless an attacker replays the early flight.
func (g *streamGeneration) earlyCall(ctx context.Context, request *wireRequest, message ProtoMessage) (frameStream, error) {
	// Sending prepares request for its connection; a resend starts afresh.
	resend := *request
	response, err := g.client.call(ctx, request, message)
	if err != nil {
		if !rejectedEarly(err) || !g.early.wasRejected(ctx) {
			return nil, err
		}
		retry := resend
		return g.client.call(ctx, &retry, message)
	}
	return &earlyResponse{ctx: ctx, generation: g, request: resend, message: message, current: response}, nil
}

// earlyResponse is the response of a call sent as early data. When it fails
// before delivering a frame because the server rejected 0-RTT, it sends the
// call again and reads that call's response instead.
type earlyResponse struct {
	ctx        context.Context
	generation *streamGeneration
	request    wireRequest
	message    ProtoMessage

	mu        sync.Mutex
	current   frameStream
	closed    bool
	delivered bool
	resent    bool
	// deadline is the read deadline set on the response, which a resent
	// call's response takes over.
	deadline time.Time
}

func (r *earlyResponse) stream() frameStream {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.current
}

func (r *earlyResponse) Recv() (responseFrame, error) {
	frame, err := r.stream().Recv()
	if err == nil {
		r.delivered = true
		return frame, nil
	}
	if r.delivered || r.resent || !rejectedEarly(err) || !r.generation.early.wasRejected(r.ctx) {
		return frame, err
	}
	r.resent = true
	request := r.request
	response, callErr := r.generation.client.call(r.ctx, &request, r.message)
	if callErr != nil {
		return responseFrame{}, callErr
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = response.Close()
		return responseFrame{}, Cancelled("call closed")
	}
	r.current = response
	deadline := r.deadline
	r.mu.Unlock()
	if !deadline.IsZero() {
		if stream, ok := response.(readDeadlineStream); ok {
			_ = stream.SetReadDeadline(deadline)
		}
	}
	return r.Recv()
}

func (r *earlyResponse) Close() error {
	r.mu.Lock()
	r.closed = true
	current := r.current
	r.mu.Unlock()
	return current.Close()
}

func (r *earlyResponse) trevrpcContextCancelsRecv() bool { return true }

func (r *earlyResponse) SetReadDeadline(deadline time.Time) error {
	r.mu.Lock()
	r.deadline = deadline
	r.mu.Unlock()
	if stream, ok := r.stream().(readDeadlineStream); ok {
		return stream.SetReadDeadline(deadline)
	}
	return nil
}

func (r *earlyResponse) updatePriority(priority callPriority) {
	if stream, ok := r.stream().(interface{ updatePriority(callPriority) }); ok {
		stream.updatePriority(priority)
	}
}

func (r *earlyResponse) closePriorityUpdates() {
	if stream, ok := r.stream().(interface{ closePriorityUpdates() }); ok {
		stream.closePriorityUpdates()
	}
}

func (r *earlyResponse) endHeldRequest(afterStatus bool) {
	if stream, ok := r.stream().(interface{ endHeldRequest(bool) }); ok {
		stream.endHeldRequest(afterStatus)
	}
}

func (r *earlyResponse) supersedeRequests(filters []SupersedeFilter) {
	if stream, ok := r.stream().(interface{ supersedeRequests([]SupersedeFilter) }); ok {
		stream.supersedeRequests(filters)
	}
}
