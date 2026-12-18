package trevrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

const maxMessageFrameBatch = 16

// writeRequestFrames writes header, the already encoded REQUEST frame, and
// then the messages of requests as MESSAGE frames until requests ends. When
// requests never blocks, header and the messages share batched writes;
// otherwise header goes out first, because the server must see the request
// before the caller has anything to send.
//
// A non-nil datagrams sends the messages that fit as datagrams instead, and
// those that do not on message streams once the call has them, and only the
// others as frames. Its header always goes out first, on its own, because a
// datagram must not overtake the REQUEST by more than the network reorders it,
// and a message stream must come after the REQUEST it belongs to.
func writeRequestFrames(ctx context.Context, writer io.Writer, header []byte, requests encodedStream, datagrams *datagramSender, maxFrameSize int) error {
	nonBlocking := isNonBlockingStream(requests)
	if (!nonBlocking || datagrams != nil) && len(header) > 0 {
		if _, err := writer.Write(header); err != nil {
			return err
		}
		header = nil
	}

	// A sender that sends datagrams takes the messages that are ready along
	// with the one it waited for, so that they share datagrams.
	var ready readyReceiver[encodedMessage]
	if datagrams != nil && !nonBlocking {
		ready, _ = requests.(readyReceiver[encodedMessage])
	}

	var batch [maxMessageFrameBatch]encodedMessage
	for {
		count := 0
		done := false
		for count < len(batch) {
			message, err := recvRequestBody(ctx, requests)
			if errors.Is(err, io.EOF) {
				done = true
				break
			}
			if err != nil {
				return err
			}
			if message.size > maxFrameSize {
				return &FrameTooLargeError{Len: message.size, Max: maxFrameSize}
			}

			batch[count] = message
			count++
			if !nonBlocking {
				for ready != nil && count < len(batch) {
					next, ok, err := ready.recvReady()
					if err != nil {
						return err
					}
					if !ok {
						break
					}
					if next.size > maxFrameSize {
						return &FrameTooLargeError{Len: next.size, Max: maxFrameSize}
					}
					batch[count] = next
					count++
				}
				break
			}
		}

		if datagrams != nil && count > 0 {
			// The REQUEST was written above. What does not travel as a
			// datagram stays in the batch.
			kept, err := datagrams.send(batch[:count])
			if err != nil {
				return err
			}
			count = len(kept)
		}
		if count > 0 || len(header) > 0 {
			if err := writeMessageFrames(writer, header, batch[:count]); err != nil {
				return err
			}
			header = nil
			clear(batch[:count])
		}
		if done {
			endPriorityUpdates(writer)
			return writeFlowCounts(ctx, writer, datagrams)
		}
	}
}

// writeFlowCounts writes the DATAGRAM_COUNT and the STREAM_COUNT that end a
// request whose messages went out as datagrams or on message streams, if any
// did, before the caller ends the stream. It first waits for the message
// streams that are still being written, so that the count is final.
func writeFlowCounts(ctx context.Context, writer io.Writer, datagrams *datagramSender) error {
	counts, err := datagrams.finish(ctx)
	if err != nil || len(counts) == 0 {
		return err
	}
	_, err = writer.Write(counts)
	return err
}

// messageFramesWriter is a writer that decides itself how header and messages
// are written; see optimisticUpload.
type messageFramesWriter interface {
	writeMessageFrames(header []byte, messages []encodedMessage) error
}

// writeMessageFrames writes header and messages, through writer's own
// writeMessageFrames if it has one.
func writeMessageFrames(writer io.Writer, header []byte, messages []encodedMessage) error {
	if framesWriter, ok := writer.(messageFramesWriter); ok {
		return framesWriter.writeMessageFrames(header, messages)
	}
	return writeFrames(writer, header, messages)
}

// writeFrames writes header and messages in one Write, without copying when
// that is only one message.
func writeFrames(writer io.Writer, header []byte, messages []encodedMessage) error {
	if len(header) == 0 && len(messages) == 1 {
		_, err := writer.Write(messages[0].frame)
		return err
	}
	total := len(header)
	for _, message := range messages {
		total += len(message.frame)
	}
	frames := make([]byte, 0, total)
	frames = append(frames, header...)
	for _, message := range messages {
		frames = append(frames, message.frame...)
	}
	_, err := writer.Write(frames)
	return err
}

func recvRequestBody(ctx context.Context, requests encodedStream) (encodedMessage, error) {
	if err := ctx.Err(); err != nil {
		return encodedMessage{}, statusFromContextError(err)
	}
	if isNonBlockingStream(requests) || streamContextCancelsRecv(requests) {
		message, err := requests.Recv()
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return encodedMessage{}, statusFromContextError(ctxErr)
			}
		}

		return message, err
	}

	type recvResult struct {
		message encodedMessage
		err     error
	}

	results := make(chan recvResult, 1)
	go func() {
		message, err := requests.Recv()
		results <- recvResult{message: message, err: err}
	}()

	select {
	case result := <-results:
		if result.err != nil {
			if err := ctx.Err(); err != nil {
				return encodedMessage{}, statusFromContextError(err)
			}
		}

		return result.message, result.err
	case <-ctx.Done():
		return encodedMessage{}, statusFromContextError(ctx.Err())
	}
}

type rpcStream interface {
	io.Reader
	io.Writer
	Close() error
}

// openMessageStreams gives the call's flow its message streams, on a connection
// that has them, when the client asked for them (RpcRequest.message_streams).
// A call whose requests stream then takes request message streams, sharing the
// call's cumulative body limit with the reader of its stream, and answers so
// (see wireRequest.answer); the responses go on message streams in a direction
// the route sends as droppable or unreliable. The flow's priority is the
// response's.
func openMessageStreams(flow *datagramFlow, request *wireRequest, route route, reader *frameReader, options ServerOptions) {
	kind := request.rpcKind()
	if request.MessageStreams && kind.streamsRequests() {
		budget := newBodyBudget(options.MaxStreamBodySize, reader.chargedBytes())
		reader.budget = budget
		flow.enableMessageStreams(options.MaxFrameSize, budget)
	}
	if request.MessageStreams && route.delivery.effective(kind).Responses != DeliveryReliable {
		flow.enableMessageStreamSending(true)
	}
	if priority, ok := request.priority(); ok {
		flow.setPriority(priority)
	} else if route.priority != nil {
		flow.setPriority(*route.priority)
	}
}

// handleRPCStream runs one RPC on stream. slot is the connection's stream slot
// the RPC occupies, or nil. It is released before the terminal STATUS is
// written, so a client that sees the call complete finds the slot free.
func handleRPCStream(ctx, serveCtx context.Context, server *Server, stream rpcStream, slot *streamSlot, workers *streamWorkers) {
	defer slot.release()
	runtime := server.freeze()
	options := runtime.options
	startedAt := time.Now()
	reader := newFrameReader(stream, options.MaxFrameSize, options.MaxStreamBodySize)
	// One watcher cancels the request's reads, REQUEST and single MESSAGE,
	// when ctx is: a context.AfterFunc per read cost each call several
	// allocations. Their read deadlines cover the call's deadline. It stays
	// until the call ends, and also interrupts a write of the response that
	// waits for the client when ctx ends, such as by a shutdown.
	stopAbort := abortOnContext(ctx, stream)
	defer stopAbort()
	request, err := readRequestFrame(ctx, options, startedAt, stream, reader)
	if err != nil {
		status := requestFrameStatus(err)
		runtime.recordPreHandlerFailure(startedAt, status, streamPeer(stream).transport)
		writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
		return
	}
	request.peer = streamPeer(stream)
	request.serveCtx = serveCtx
	route := runtime.resolveRoute(request)
	// A call that may have arrived as 0-RTT early data, which can be a
	// replay, runs only once the handshake completes, unless its method opts
	// in to early data. Before it, the server only read the request.
	early, err := awaitHandshake(ctx, stream, route)
	if err != nil {
		status := runtime.failRequest(ctx, startedAt, request, 0, err)
		writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
		return
	}
	request.earlyData = early
	// The connection's metadata joins the call's before anything reads it.
	err = streamConnectionMetadata(stream).resolve(request)
	if err == nil {
		err = validateRequest(request)
	}
	if err != nil {
		status := runtime.failRequest(ctx, startedAt, request, 0, err)
		writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
		return
	}
	// The server accepts every dictionary it holds on request messages, and
	// messages without a dictionary. Routes are fixed once the server runs,
	// so the call's own decides whether its responses may go without one.
	request.compression = runtime.compression.negotiate(request, route.plainCompression.Responses)
	prioritizeResponse(stream, request, route.priority)
	inflate := runtime.compression.requestLookup(request)
	reader.inflate = inflate
	// Stream compression, negotiated once the call is authorized and routed,
	// ends with the call, whichever way it ends.
	defer func() { request.streams.close() }()
	if request.DatagramFlow != 0 {
		// A connection without datagrams ignores the flow.
		if datagrams, ok := stream.(datagramStream); ok {
			if mux := datagrams.trevrpcDatagrams(); mux != nil {
				flow, err := mux.register(request.DatagramFlow, request.rpcKind().streamsRequests(), options.MaxFrameSize, inflate)
				if err != nil {
					status := runtime.failRequest(ctx, startedAt, request, 0, err)
					writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
					return
				}
				// The flow ends with the call, whichever way it ends.
				defer flow.release()
				request.flow = flow
				openMessageStreams(flow, request, route, reader, options)
			}
		}
	}
	// A server-streaming call runs while its request stream is still open, so
	// a protocol error or reset on what is left of it fails the call through
	// the cause of its context.
	callCtx := ctx
	var failCall context.CancelCauseFunc
	if request.rpcKind() == RPCKindServerStreaming {
		callCtx, failCall = context.WithCancelCause(ctx)
		defer failCall(nil)
	}
	requestCtx, cancelRequest := requestLifetimeContext(callCtx, request)
	defer cancelRequest()
	// The client's PRIORITY_UPDATE frames change the response's priority as
	// they are read, wherever that is.
	reader.priorityUpdate = requestCtx.Value(handlerContextKey{}).(*callState).updatePriority
	boundResponseWrites(ctx, requestCtx, stream)
	// The rest of a call that ends after its message is read in any case.
	reader.readAhead = requestEndsAfterMessage(request.rpcKind())

	var body []byte
	if requestEndsAfterMessage(request.rpcKind()) {
		// A unary call is dispatched once its request stream ended, a
		// server-streaming one at its message.
		untilEnd := request.rpcKind() == RPCKindUnary
		body, err = readRequestMessage(requestCtx, options, startedAt, stream, reader, untilEnd)
		if err != nil {
			status := runtime.failRequest(requestCtx, startedAt, request, 0, err)
			writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
			return
		}
	}

	lease, ok := runtime.tryRequestLease(request)
	if !ok {
		status := Unavailable("too many concurrent RPCs")
		runtime.recordRejectedRequest(startedAt, request, len(body), status)
		writeStatusAndAbort(stream, status, options.MaxFrameSize, slot)
		return
	}
	lease.workers = workers

	var response responseWriter
	// upload is the request stream of a call that the client keeps uploading
	// to after the request; nil for calls whose request is a single message.
	var upload *rpcRequestStream
	// tail reads the rest of a server-streaming request while the call runs.
	var tail *requestTail
	if request.rpcKind() == RPCKindUnary {
		response = runtime.handleRequest(requestCtx, request, body, lease)
		// The handler is done. Free the lease before the response goes out,
		// as the other kinds do when they finish, so a client that sees the
		// status finds the request limit free.
		lease.release()
	} else {
		reader.chargeMessages = true
		reader.readAhead = true
		if failCall != nil {
			// The reader is the tail's alone from here.
			tail = readRequestTail(requestCtx, reader, failCall)
			defer tail.stop(stream)
		}
		requests := &rpcRequestStream{ctx: requestCtx, reader: reader}
		if request.flow != nil && request.flow.sink != nil {
			requests.merge = newRequestMerge(requestCtx, request.flow)
		}
		if request.rpcKind() == RPCKindClientStreaming || request.rpcKind() == RPCKindBidirectionalStreaming {
			upload = requests
			if requests.merge != nil {
				// Ends the goroutine that reads the request ahead of a call
				// with a flow, however the call ends.
				defer func() { _ = requests.Close() }()
			}
			if cancellable, ok := stream.(contextCancelReadStream); ok {
				requests.cancelReadOnContext = cancellable.trevrpcCancelReadOnContext
			}
			if cancellable, ok := stream.(immediateCancelReadStream); ok {
				requests.cancelRead = cancellable.trevrpcCancelRead
			}
		}
		response = runtime.handleStreamingRequest(requestCtx, request, body, requests, lease, stream)
	}
	defer discardMessageStream(response)

	for {
		done, err := response.writeNext(ctx, stream, options.MaxFrameSize, slot.release)
		if err != nil {
			discardMessageStream(response)
			slot.release()
			tail.abort(stream)
			return
		}
		if done {
			break
		}
	}

	slot.release()
	// A handler that finished without consuming every request leaves the
	// client's upload unread. Stop it, or the client's writes block on flow
	// control until its deadline.
	if upload != nil && !upload.finished() {
		cancelStreamRead(stream)
	}
	tail.stop(stream)
	_ = stream.Close()
}

// requestTail reads what is left of a server-streaming request once the call
// is dispatched at its message: the client's PRIORITY_UPDATE frames, which the
// reader applies, until the client ends the request side when the response
// ended. A second message, a malformed frame or a reset fails the call.
type requestTail struct {
	done chan struct{}
	// ended says the client ended the request side, so nothing is left to stop.
	ended atomic.Bool
	// stopping says the call is over, so a failed read is the call's own stop.
	stopping atomic.Bool
	once     sync.Once
}

// readRequestTail starts reading the rest of a server-streaming request. A
// request whose end the reader already holds, as when the client sent FIN with
// the message, needs no reading.
func readRequestTail(ctx context.Context, reader *frameReader, fail context.CancelCauseFunc) *requestTail {
	tail := &requestTail{done: make(chan struct{})}
	if reader.atEnd() {
		tail.ended.Store(true)
		close(tail.done)
		return tail
	}
	go func() {
		defer close(tail.done)
		next, err := reader.next()
		switch {
		case errors.Is(err, io.EOF):
			tail.ended.Store(true)
		case tail.stopping.Load() || ctx.Err() != nil:
		case err != nil:
			fail(requestReadStatus(ctx, err))
		default:
			fail(InvalidArgument(fmt.Sprintf("request stream carried %s after the request message", next.typ)))
		}
	}()
	return tail
}

// abort aborts stream after a failed write of the response, which also stops
// the read of a tail, and waits for that read to return. It works on a nil
// tail too.
func (t *requestTail) abort(stream rpcStream) {
	if t == nil {
		abortRPCStream(stream)
		return
	}
	t.once.Do(func() {
		t.stopping.Store(true)
		abortRPCStream(stream)
		<-t.done
	})
}

// stop ends the read once the call is over, stopping the request side if the
// client has not ended it, and waits for the read to return, so nothing
// applies an update to the call after it. It does nothing on a nil tail.
func (t *requestTail) stop(stream rpcStream) {
	if t == nil {
		return
	}
	t.once.Do(func() {
		t.stopping.Store(true)
		if !t.ended.Load() {
			cancelStreamRead(stream)
		}
		<-t.done
	})
}

func requestFrameStatus(err error) *Status {
	if err == nil {
		return OK()
	}

	if status, ok := errors.AsType[*Status](err); ok {
		return status
	}
	if frameTooLarge, ok := errors.AsType[*FrameTooLargeError](err); ok {
		return ResourceExhausted(frameTooLarge.Error())
	}
	// No handler has run, so the client may retry the call elsewhere.
	if errors.Is(err, errServerShutdown) {
		return serverShutdownStatus()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return statusFromContextError(err)
	}
	if isTimeoutError(err) {
		return DeadlineExceeded("initial request frame timeout")
	}
	if _, ok := errors.AsType[*frameDecodeError](err); ok {
		return InvalidArgument("invalid RPC request frame: " + err.Error())
	}

	// Anything else failed the transport, such as a connection that a shutdown
	// closed before the stream's context saw it.
	return Unavailable("transport unavailable: " + err.Error())
}

func isTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}

	netError, ok := errors.AsType[net.Error](err)
	return ok && netError.Timeout()
}

func waitForWaitGroup(group *sync.WaitGroup, timeout time.Duration, onTimeout func()) {
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()

	if timeout <= 0 {
		<-done
		return
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		onTimeout()
	}
}

type readDeadlineStream interface {
	SetReadDeadline(time.Time) error
}

// readRequestFrame reads the REQUEST frame that opens a request stream. The
// caller cancels the read when ctx is (see cancelReadOnContext).
func readRequestFrame(ctx context.Context, options ServerOptions, startedAt time.Time, stream rpcStream, reader *frameReader) (*wireRequest, error) {
	if deadline, ok := readDeadline(ctx, startedAt, options.InitialRequestTimeout); ok {
		if deadlineStream, ok := stream.(readDeadlineStream); ok {
			_ = deadlineStream.SetReadDeadline(deadline)
			defer func() { _ = deadlineStream.SetReadDeadline(time.Time{}) }()
		}
	}

	request := &wireRequest{}
	first, err := reader.next()
	if err == nil && first.typ != frameTypeRequest {
		err = InvalidArgument(fmt.Sprintf("request stream must start with REQUEST, not %s", first.typ))
	}
	if err == nil {
		err = decodeRequest(first.payload, request)
	}
	if ctx.Err() != nil {
		// errServerShutdown when the listener is shutting down.
		return nil, context.Cause(ctx)
	}
	if err != nil {
		return nil, err
	}
	return request, nil
}

func readDeadline(ctx context.Context, startedAt time.Time, timeout time.Duration) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if timeout > 0 {
		requestDeadline := startedAt.Add(timeout)
		if !ok || requestDeadline.Before(deadline) {
			deadline = requestDeadline
			ok = true
		}
	}

	return deadline, ok
}

// readRequestMessage reads the single MESSAGE of a unary or server-streaming
// request and, with untilEnd, then waits for the end of the request stream.
// Frames of unknown type are skipped, and the reader applies PRIORITY_UPDATE
// frames; a missing message, a second one, or any other known frame is
// InvalidArgument. The caller cancels the read when its own context, which
// ctx derives from, is; ctx adds the call's deadline, which a read deadline
// enforces where the stream has one and a watcher on ctx otherwise.
func readRequestMessage(ctx context.Context, options ServerOptions, startedAt time.Time, stream rpcStream, reader *frameReader, untilEnd bool) ([]byte, error) {
	_, watch := ctx.Deadline()
	if deadline, ok := readDeadline(ctx, startedAt, options.InitialRequestTimeout); ok {
		if deadlineStream, ok := stream.(readDeadlineStream); ok && deadlineStream.SetReadDeadline(deadline) == nil {
			defer func() { _ = deadlineStream.SetReadDeadline(time.Time{}) }()
			watch = false
		}
	}
	if watch {
		stopCancelRead := cancelReadOnContext(ctx, stream)
		defer stopCancelRead()
	}

	body, err := readSingleMessage(reader, untilEnd)
	if err != nil {
		if _, ok := errors.AsType[*Status](err); !ok && ctx.Err() == nil && errors.Is(err, os.ErrDeadlineExceeded) {
			return nil, DeadlineExceeded("initial request completion timeout")
		}
		return nil, requestReadStatus(ctx, err)
	}
	return body, nil
}

func readSingleMessage(reader *frameReader, untilEnd bool) ([]byte, error) {
	message, err := reader.next()
	if errors.Is(err, io.EOF) {
		return nil, InvalidArgument("request stream ended before the request message")
	}
	if err != nil {
		return nil, err
	}
	if message.typ != frameTypeMessage {
		return nil, InvalidArgument(fmt.Sprintf("request stream carried %s where the request message belongs", message.typ))
	}
	if !untilEnd {
		return message.payload, nil
	}

	extra, err := reader.next()
	if errors.Is(err, io.EOF) {
		return message.payload, nil
	}
	if err != nil {
		return nil, err
	}
	return nil, InvalidArgument(fmt.Sprintf("request stream carried %s after the request message", extra.typ))
}

// requestEndsAfterMessage reports whether the request of kind is exactly one
// message, which the server reads before dispatching.
func requestEndsAfterMessage(kind RPCKind) bool {
	return kind == RPCKindUnary || kind == RPCKindServerStreaming
}

func abortRPCStream(stream rpcStream) {
	_ = stream.Close()
	cancelStreamRead(stream)
}

func cancelReadOnContext(ctx context.Context, stream rpcStream) func() {
	if cancellable, ok := stream.(contextCancelReadStream); ok {
		return cancellable.trevrpcCancelReadOnContext(ctx)
	}
	return func() {}
}

// writeStatusAndAbort answers a request that failed before any response with a
// lone STATUS and aborts the stream. It releases slot, if any, before writing.
func writeStatusAndAbort(stream rpcStream, status *Status, maxFrameSize int, slot *streamSlot) {
	frames, err := appendStatusFrame(nil, status, maxFrameSize)
	slot.release()
	if err == nil {
		_, _ = stream.Write(frames)
	}
	abortRPCStream(stream)
}

// rpcRequestStream yields the MESSAGE payloads of a client-streaming or
// bidirectional request, until the request side ends. Any other known frame is
// InvalidArgument.
type rpcRequestStream struct {
	// ctx is the call's context, which decides how a failed read ends the
	// call; see requestReadStatus.
	ctx                 context.Context
	reader              *frameReader
	cancelReadOnContext func(context.Context) func()
	cancelRead          func()
	// merge is set for a call that receives its request messages as datagrams
	// as well; see requestMerge.
	merge *requestMerge
	// done and ended are atomic because Close may run on another goroutine
	// than Recv, and the connection handler reads ended after the response.
	done atomic.Bool
	// ended is set once the client finished its request side: the stream
	// reached its end.
	ended atomic.Bool
	// err is how the request ended, once it did before the stream was closed:
	// every Recv after that returns it, so a failure is not mistaken for a
	// clean end. Only Recv, which does not run concurrently with itself, reads
	// and writes it.
	err error
}

// finished reports whether the client finished its upload, so that nothing is
// left to read or stop.
func (s *rpcRequestStream) finished() bool { return s.ended.Load() }

func (s *rpcRequestStream) trevrpcContextCancelsRecv() bool {
	return s.cancelReadOnContext != nil
}

func (s *rpcRequestStream) trevrpcCancelReadOnContext(ctx context.Context) func() {
	if s.cancelReadOnContext == nil {
		return func() {}
	}

	return s.cancelReadOnContext(ctx)
}

func (s *rpcRequestStream) trevrpcCancelRead() {
	if s.cancelRead != nil {
		s.cancelRead()
	}
}

func (s *rpcRequestStream) Recv() ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.done.Load() {
		return nil, io.EOF
	}
	if s.merge != nil {
		return s.recvMerged()
	}

	next, err := s.reader.next()
	return s.receive(next, err)
}

// receive turns the frame the reader returned into the result of Recv.
func (s *rpcRequestStream) receive(next frame, err error) ([]byte, error) {
	switch {
	case errors.Is(err, io.EOF):
		s.ended.Store(true)
		return nil, s.end(io.EOF)
	case err != nil:
		return nil, s.end(requestReadStatus(s.ctx, err))
	case next.typ != frameTypeMessage:
		return nil, s.end(InvalidArgument(fmt.Sprintf("request stream carried %s after REQUEST", next.typ)))
	}
	return next.payload, nil
}

// end ends the request with err, which every later Recv returns.
func (s *rpcRequestStream) end(err error) error {
	s.err = err
	s.done.Store(true)
	return err
}

func (s *rpcRequestStream) Close() error {
	s.done.Store(true)
	if s.merge != nil {
		s.merge.stopOnce.Do(func() { close(s.merge.stop) })
	}
	return nil
}

// requestMerge merges the request messages of a call that arrive as datagrams
// with its stream frames. The stream is read by a goroutine of its own, so
// that a pending Recv wakes on a datagram without waiting for the next frame.
type requestMerge struct {
	// ctx is the call's context.
	ctx  context.Context
	flow *datagramFlow
	// items carries what the goroutine read; it is unbuffered, so the goroutine
	// is at most one frame ahead of Recv. It is created, with the goroutine,
	// by the first Recv.
	items chan requestItem
	// stop ends the goroutine; Close closes it.
	stop     chan struct{}
	stopOnce sync.Once
	// terminal is the frame that ended the request, held back until the
	// datagram messages queued before it were delivered.
	terminal *requestItem
}

type requestItem struct {
	frame frame
	err   error
}

func newRequestMerge(ctx context.Context, flow *datagramFlow) *requestMerge {
	return &requestMerge{ctx: ctx, flow: flow, stop: make(chan struct{})}
}

// readLoop reads the request frames. Once the request ended, the datagram
// direction ends with it, after the datagrams a clean end counted arrived:
// later datagrams are dropped.
func (m *requestMerge) readLoop(reader *frameReader) {
	for {
		next, err := reader.next()
		terminal := err != nil || next.typ != frameTypeMessage
		if terminal {
			var datagrams, streams uint64
			if errors.Is(err, io.EOF) {
				datagrams, streams = reader.datagramCount(), reader.streamCount()
			}
			m.flow.endReceiveCounts(m.ctx, datagrams, streams, m.stop)
		}
		select {
		case m.items <- requestItem{frame: next, err: err}:
		case <-m.stop:
			return
		}
		if terminal {
			return
		}
	}
}

// recvMerged returns the next request message, whether it came as a frame or
// as a datagram, in the order they arrive. The messages queued when the
// request ends are delivered before it ends. The call's message and byte
// limits and idle timer apply to the result, as to any other.
func (s *rpcRequestStream) recvMerged() ([]byte, error) {
	m := s.merge
	sink := m.flow.sink
	if m.items == nil {
		m.items = make(chan requestItem)
		go m.readLoop(s.reader)
	}
	for {
		if err := sink.failed(); err != nil {
			// A message stream broke the protocol: the call fails, and what is
			// queued is not delivered.
			return nil, s.end(requestReadStatus(s.ctx, err))
		}
		if m.terminal != nil {
			if message, ok := m.flow.takeMessage(); ok {
				return message, nil
			}
			item := *m.terminal
			m.terminal = nil
			return s.receive(item.frame, item.err)
		}
		select {
		case item := <-m.items:
			switch {
			case item.err == nil && item.frame.typ == frameTypeMessage:
				return item.frame.payload, nil
			case item.err != nil && !errors.Is(item.err, io.EOF):
				// The stream failed: what is queued is not delivered.
				return s.receive(item.frame, item.err)
			}
			m.terminal = &item
		case <-sink.wake:
			if message, ok := m.flow.takeMessage(); ok {
				return message, nil
			}
		case <-m.stop:
			s.done.Store(true)
			return nil, io.EOF
		}
	}
}

func transportStatus(err error) error {
	if err == nil {
		return nil
	}

	if status, ok := errors.AsType[*Status](err); ok {
		return status
	}

	if frameDecode, ok := errors.AsType[*frameDecodeError](err); ok {
		return InvalidArgument(frameDecode.Error())
	}

	if frameTooLarge, ok := errors.AsType[*FrameTooLargeError](err); ok {
		return ResourceExhausted(frameTooLarge.Error())
	}

	if errors.Is(err, context.Canceled) {
		return Cancelled("transport closed locally")
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return DeadlineExceeded("transport deadline exceeded")
	}

	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return Unavailable("transport unavailable: " + err.Error())
	}

	if errors.Is(err, quic.Err0RTTRejected) {
		return Unavailable(earlyDataRejectedMessage)
	}

	return Unavailable("transport unavailable: " + err.Error())
}

type semaphore chan struct{}

func newSemaphore(limit int) semaphore {
	if limit <= 0 {
		return nil
	}

	return make(semaphore, limit)
}

func tryAcquire(limit semaphore) bool {
	if limit == nil {
		return true
	}

	select {
	case limit <- struct{}{}:
		return true
	default:
		return false
	}
}

func release(limit semaphore) {
	if limit == nil {
		return
	}

	<-limit
}

// streamSlot is a slot taken from a connection's stream limit. It is released
// at most once, however many paths try.
type streamSlot struct {
	limit    semaphore
	released atomic.Bool
}

// acquireStreamSlot takes a slot from limit. It returns false when the limit
// is reached. An unlimited connection yields a nil slot, which is valid.
func acquireStreamSlot(limit semaphore) (*streamSlot, bool) {
	if limit == nil {
		return nil, true
	}
	if !tryAcquire(limit) {
		return nil, false
	}
	return &streamSlot{limit: limit}, true
}

// release frees the slot. It is safe on a nil slot and to call repeatedly.
func (s *streamSlot) release() {
	if s != nil && s.released.CompareAndSwap(false, true) {
		release(s.limit)
	}
}
