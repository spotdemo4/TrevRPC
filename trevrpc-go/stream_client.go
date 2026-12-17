package trevrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
)

// clientStream is the stream surface the RPC client needs from a transport.
// Close closes only the send direction.
type clientStream interface {
	io.ReadWriteCloser
	SetReadDeadline(time.Time) error
	// cancelRead aborts the receive direction.
	cancelRead()
	// cancelWrite aborts the send direction.
	cancelWrite()
}

// streamOpener opens one bidirectional stream per RPC.
type streamOpener interface {
	openStream(context.Context) (clientStream, error)
}

// streamClient runs RPCs over bidirectional streams, one stream per call.
type streamClient struct {
	opener       streamOpener
	maxFrameSize int
	// datagrams carries the datagram flows of the calls, or is nil when the
	// connection has none. It is set before the client is used.
	datagrams *datagramMux
	// compression is the connection's compression state, or nil without
	// dictionaries. It is set before the client is used.
	compression *clientCompression
	// streams is the channel's stream compression budget, nil when stream
	// compression is off. It is set before the client is used.
	streams *streamBudget
	// connectionMetadata is the connection's view of the channel's connection
	// metadata, or nil. It is set before the client is used.
	connectionMetadata *clientConnectionMetadata
	// pessimistic is set while calls on the connection do not stream-compress
	// their requests optimistically: from a refusal until a call's HEADERS
	// answer stream compression again.
	pessimistic atomic.Bool
	// priorityUpdates says calls send PRIORITY_UPDATE frames, as they do
	// where the server schedules the response stream itself; server-streaming
	// calls then hold their request FIN back until the response ends. Clients
	// of the ordinary HTTP mapping clear it.
	priorityUpdates bool
}

// prioritizedStream is a clientStream whose transport schedules streams by
// priority.
type prioritizedStream interface {
	setPriority(callPriority)
}

// openStream opens the stream of a call and gives it the request's priority,
// where the transport has stream priorities. A request without a priority
// leaves the stream at the transport's default, which ranks as urgency 3,
// incremental.
func (c *streamClient) openStream(ctx context.Context, request *wireRequest) (clientStream, error) {
	stream, err := c.opener.openStream(ctx)
	if err != nil {
		return nil, err
	}
	if priority, ok := request.priority(); ok {
		prioritizeClientStream(stream, priority)
	}
	return stream, nil
}

// prioritizeClientStream gives stream priority, where its transport has
// stream priorities.
func prioritizeClientStream(stream clientStream, priority callPriority) {
	if prioritized, ok := stream.(prioritizedStream); ok {
		prioritized.setPriority(priority)
	}
}

// writeFrame returns a function that writes a frame on stream.
func writeFrame(stream io.Writer) func([]byte) error {
	return func(frame []byte) error {
		_, err := stream.Write(frame)
		return err
	}
}

func newStreamClient(opener streamOpener, maxFrameSize int) *streamClient {
	if maxFrameSize <= 0 {
		maxFrameSize = DefaultMaxFrameSize
	}
	return &streamClient{opener: opener, maxFrameSize: maxFrameSize, priorityUpdates: true}
}

// call sends the request and its single message in one write, finishes the
// request side, and returns the response frames. A server-streaming call that
// asked for priority updates (WithPriorityUpdates) holds the request side
// open instead, and finishes it when the response ends.
func (c *streamClient) call(
	ctx context.Context,
	request *wireRequest,
	message ProtoMessage,
) (frameStream, error) {
	protoMessage := protoMessageV2(message)
	accept, queried := c.compression.prepare(request)
	offered := c.connectionMetadata.prepare(request, c.connectionMetadata.current())
	// A server-streaming call may stream-compress its responses.
	streams := c.prepareStreams(request, accept)
	// A message that may be compressed is encoded on its own; any other is
	// marshalled straight behind the request.
	var compressed encodedMessage
	if compressor := c.compression.requestCompressor(request.plainCompression.Requests); compressor.compressorFor(protoMessage) != nil {
		var err error
		if compressed, err = compressor.encode(message); err != nil {
			streams.close()
			return nil, err
		}
	}
	messageSize, messageFrameLen := compressed.size, len(compressed.frame)
	if compressed.frame == nil {
		messageSize = proto.Size(protoMessage)
		messageFrameLen = frameHeaderLen(frameTypeMessage, messageSize) + messageSize
	}
	flow := c.openFlow(request, accept)
	requestSize, _ := request.payloadSize()
	// The frames are built in one allocation.
	frames := make([]byte, 0, frameHeaderSize+requestSize+messageFrameLen)
	frames, err := appendRequestFrame(frames, request, c.maxFrameSize)
	if err != nil {
		flow.release()
		streams.close()
		return nil, err
	}
	if messageSize > c.maxFrameSize {
		flow.release()
		streams.close()
		return nil, &FrameTooLargeError{Len: messageSize, Max: c.maxFrameSize}
	}
	if compressed.frame != nil {
		frames = append(frames, compressed.frame...)
	} else if frames, err = appendProtoFrame(frames, frameTypeMessage, protoMessage, messageSize); err != nil {
		flow.release()
		streams.close()
		return nil, err
	}

	stream, err := c.openStream(ctx, request)
	if err != nil {
		flow.release()
		streams.close()
		return nil, callStatus(ctx, err)
	}
	response := &transportResponseStream{
		ctx:          ctx,
		stream:       stream,
		reader:       newResponseFrameReader(stream, c.maxFrameSize, accept, streams.responseInflater(), request.timeMessages),
		timed:        request.timeMessages,
		stopCancel:   cancelStreamOnContext(ctx, stream),
		maxFrameSize: c.maxFrameSize,
		flow:         flow,
		compression:  c.compression,
		queried:      queried,
		streams:      streams,
		connection:   c.connectionMetadata,
		offered:      offered,
	}

	if _, err := stream.Write(frames); err != nil {
		stream.cancelWrite()
		response.finish(true)
		return nil, callStatus(ctx, err)
	}
	if c.priorityUpdates && request.priorityUpdates {
		response.updates = newPriorityUpdates(writeFrame(stream), func(priority callPriority) {
			prioritizeClientStream(stream, priority)
			flow.setPriority(priority)
		})
		response.updates.opened()
		response.heldEnd = true
	} else if err := stream.Close(); err != nil {
		response.finish(true)
		return nil, callStatus(ctx, err)
	}
	if flow != nil {
		// A call with a flow reads its response ahead, so that a pending Recv
		// wakes on a datagram as well as on a frame.
		response.startPump()
	}
	return response, nil
}

// openFlow gives the call a flow if the connection has datagrams or message
// streams and the call asks for them, and records its ID in request. The
// decision is made here, inside the connection that carries the call. It returns
// nil for a call without a flow.
//
// A call on a connection with message streams also asks to receive them, which
// is how the server learns it may send them, and takes them for its responses
// right away. It sends its own request message streams only once the server's
// ANSWER accepted them (see acceptMessageStreams).
func (c *streamClient) openFlow(request *wireRequest, accept *dictSet) *datagramFlow {
	mux := c.datagrams
	if mux == nil {
		return nil
	}
	kind := request.rpcKind()
	delivery := request.delivery.effective(kind)
	usesDatagrams := delivery.anyUnreliable() && !mux.noDatagrams
	usesStreams := delivery.anyOffStream() && mux.uni != nil
	if !usesDatagrams && !usesStreams {
		return nil
	}
	flow := mux.allocate(kind.streamsResponses(), c.maxFrameSize, accept.lookupOrNil())
	if flow == nil {
		return nil
	}
	request.DatagramFlow = flow.id
	if mux.uni != nil {
		request.MessageStreams = true
		flow.enableMessageStreams(c.maxFrameSize, nil)
		if delivery.Requests != DeliveryReliable {
			flow.enableMessageStreamSending(false)
		}
	}
	if priority, ok := request.priority(); ok {
		flow.setPriority(priority)
	}
	return flow
}

func (c *streamClient) streamingCall(
	ctx context.Context,
	request *wireRequest,
	requests encodedStream,
) (frameStream, error) {
	accept, queried := c.compression.prepare(request)
	connectionSet := c.connectionMetadata.current()
	offered := c.connectionMetadata.prepare(request, connectionSet)
	streams := c.prepareStreams(request, accept)
	setter, _ := requests.(compressorSetter)
	if setter != nil {
		setter.setCompressors(c.compression.requestCompressor(request.plainCompression.Requests), streams.requestCompressor())
	}
	flow := c.openFlow(request, accept)
	// A call that may stream-compress its requests starts without waiting for
	// the server's answer, unless the server of this connection refused that
	// since it last answered. A call with a datagram flow waits: a replay
	// would have to move its flow to the new call.
	optimistic := setter != nil && streams.requestCompressor() != nil && flow == nil && !c.pessimistic.Load()
	if optimistic {
		request.StreamCompression = streamCompressionOptimistic
		streams.requests.enable()
	}
	header, err := appendRequestFrame(nil, request, c.maxFrameSize)
	if err != nil {
		flow.release()
		streams.close()
		return nil, err
	}

	streamCtx, cancel := context.WithCancel(ctx)
	stream, err := c.openStream(streamCtx, request)
	if err != nil {
		statusErr := callStatus(streamCtx, err)
		cancel()
		flow.release()
		streams.close()
		return nil, statusErr
	}

	// The requests of an optimistic call go through its upload, which may
	// replace the stream.
	var sink requestSink = stream
	var upload *optimisticUpload
	stopCancel := cancelStreamOnContext
	if optimistic {
		upload = newOptimisticUpload(streamCtx, c, stream, request, connectionSet, accept, streams.requests)
		setter.setUpload(upload)
		sink = upload
		stopCancel = func(ctx context.Context, _ clientStream) func() { return watchContextCancellation(ctx, upload.cancel) }
	}
	var updates *priorityUpdates
	if c.priorityUpdates {
		write, apply := writeFrame(stream), func(priority callPriority) {
			prioritizeClientStream(stream, priority)
			flow.setPriority(priority)
		}
		if upload != nil {
			write, apply = upload.writePriorityUpdate, func(priority callPriority) {
				upload.setPriority(priority)
				flow.setPriority(priority)
			}
		}
		updates = newPriorityUpdates(write, apply)
		sink = &updatingSink{sink: sink, updates: updates}
	}

	// The upload has a context of its own, so it can be stopped when the
	// response ends while the response stream stays readable.
	uploadCtx, cancelUpload := context.WithCancel(streamCtx)
	writerDone := make(chan error, 1)
	response := &transportResponseStream{
		ctx:          streamCtx,
		stream:       stream,
		reader:       newResponseFrameReader(stream, c.maxFrameSize, accept, streams.responseInflater(), request.timeMessages),
		timed:        request.timeMessages,
		writerDone:   writerDone,
		cancelUpload: cancelUpload,
		cancel:       cancel,
		stopCancel:   stopCancel(streamCtx, stream),
		maxFrameSize: c.maxFrameSize,
		frames:       make(chan pumpedFrame, responseReadAheadFrames),
		drained:      make(chan struct{}, 1),
		pumpStop:     make(chan struct{}),
		outcome:      make(chan struct{}),
		flow:         flow,
		compression:  c.compression,
		queried:      queried,
		connection:   c.connectionMetadata,
		offered:      offered,
		streams:      streams,
		optimistic:   upload,
		pessimistic:  &c.pessimistic,
		updates:      updates,
	}
	if aborter, ok := requests.(uploadAborter); ok {
		response.abortUpload = aborter.abortUpload
	}
	var sender *datagramSender
	if flow != nil {
		response.sink = flow.sink
		// The requests leave the call's stream only if the connection can
		// carry them another way.
		if delivery := request.delivery.effective(request.rpcKind()).Requests; delivery != DeliveryReliable &&
			(flow.out != nil || (delivery == DeliveryUnreliable && !flow.mux.noDatagrams)) {
			sender = &datagramSender{flow: flow, ctx: uploadCtx, delivery: delivery}
		}
	}
	go func() {
		err := c.writeStreamingRequest(uploadCtx, sink, header, requests, sender, response.outcome)
		// The writer was the only user of the request compressor.
		streams.requestCompressor().close()
		writerDone <- err
	}()
	// The response is read while the upload runs, so that a terminal status
	// reaches a caller that is only sending.
	go response.pump()
	return response, nil
}

// newResponseFrameReader returns the reader of the response frames of a call,
// which accepts the dictionaries of accept on compressed messages and
// decompresses stream-compressed ones with inflater, if the call enabled them,
// and records how its messages arrive if timed is set.
func newResponseFrameReader(stream io.Reader, maxFrameSize int, accept *dictSet, inflater *streamInflater, timed bool) *frameReader {
	reader := newFrameReader(stream, maxFrameSize, -1)
	reader.readAhead = true
	reader.inflate = accept.lookupOrNil()
	reader.stream = inflater
	if timed {
		reader.recordArrivals()
	}
	return reader
}

// writeStreamingRequest uploads the request and then the messages of requests.
// It closes requests when it returns, which fails the Send calls blocked on
// them. When the stream itself refuses the upload, because the server stopped
// reading, it first waits for outcome: the server's terminal status explains
// the failure, and Send reports it instead of a closed pipe.
func (c *streamClient) writeStreamingRequest(
	ctx context.Context,
	stream requestSink,
	header []byte,
	requests encodedStream,
	sender *datagramSender,
	outcome <-chan struct{},
) error {
	requests = closeStreamOnContext(ctx, requests)
	defer discardMessageStream(requests)

	writer := &trackedWriter{writer: stream}
	if err := writeRequestFrames(ctx, writer, header, requests, sender, c.maxFrameSize); err != nil {
		stream.cancelWrite()
		if writer.failed {
			select {
			case <-outcome:
			case <-ctx.Done():
			}
		}
		return callStatus(ctx, err)
	}
	if err := stream.Close(); err != nil {
		return callStatus(ctx, err)
	}
	return nil
}

// trackedWriter records whether a write to the stream failed, as opposed to
// the source of the data failing.
type trackedWriter struct {
	writer io.Writer
	failed bool
}

func (w *trackedWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	if err != nil {
		w.failed = true
	}
	return n, err
}

func (w *trackedWriter) writeMessageFrames(header []byte, messages []encodedMessage) error {
	err := writeMessageFrames(w.writer, header, messages)
	if err != nil {
		w.failed = true
	}
	return err
}

// endPriorityUpdates implements priorityUpdateEnder.
func (w *trackedWriter) endPriorityUpdates() { endPriorityUpdates(w.writer) }

// callStatus maps a transport failure observed during a call to a status. A
// finished call context always wins so cancellations and deadlines are never
// reported as transport failures.
func callStatus(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return statusFromContextError(ctx.Err())
	}
	// A read deadline set from the call deadline can fire before the context
	// reports that the deadline passed.
	if deadline, ok := ctx.Deadline(); ok && isTimeoutError(err) && !time.Now().Before(deadline) {
		return statusFromContextError(context.DeadlineExceeded)
	}
	// A client decodes only responses, so a frame it cannot decode is the
	// server's fault, not the caller's: Internal, where transportStatus gives
	// a server InvalidArgument for a malformed request.
	if frameDecode, ok := errors.AsType[*frameDecodeError](err); ok {
		return Internal(frameDecode.Error())
	}
	return transportStatus(err)
}

// uploadAborter is implemented by request streams that can tell a blocked or
// later Send why the upload ended: the server's terminal status.
type uploadAborter interface {
	// abortUpload makes Send fail with err. io.EOF reports that the server
	// finished the call successfully.
	abortUpload(err error)
}

// pumpedFrame is what the pump read from the response: a frame, a decoded
// STATUS or ANSWER, or the error that ended the stream. arrival is how a
// MESSAGE frame arrived.
type pumpedFrame struct {
	frame     frame
	arrival   arrival
	status    *Status
	statusErr error
	answer    wireAnswer
	answerErr error
	err       error
}

// readFrame reads the next frame and decodes it if it is a STATUS or an
// ANSWER.
func readFrame(reader *frameReader) pumpedFrame {
	next, err := reader.next()
	item := pumpedFrame{frame: next, err: err}
	if err == nil {
		switch next.typ {
		case frameTypeMessage:
			item.arrival = reader.lastArrival()
		case frameTypeStatus:
			item.status, item.statusErr = decodeStatus(next.payload)
		case frameTypeAnswer:
			item.answer, item.answerErr = decodeAnswer(next.payload)
		}
	}
	return item
}

// acceptsOptimistic reports whether item may be the first frame of the
// response to an optimistic call that was not refused: a STATUS, or an ANSWER
// accepting its stream-compressed requests.
func (item pumpedFrame) acceptsOptimistic() bool {
	switch item.frame.typ {
	case frameTypeStatus:
		return true
	case frameTypeAnswer:
		return item.answerErr == nil && item.answer.StreamCompression
	default:
		return false
	}
}

// transportResponseStream reads the response frames of one call from its
// stream. A call that streams its request has a writer goroutine, whose
// result is reported together with the response, and a pump that reads the
// response ahead of Recv.
type transportResponseStream struct {
	ctx          context.Context
	stream       clientStream
	reader       *frameReader
	cancelUpload context.CancelFunc // set while the request is streamed
	cancel       context.CancelFunc
	stopCancel   func()
	maxFrameSize int
	// Close may run concurrently with Recv, and with Recv's own end of the
	// stream. finishOnce makes the teardown run once, and done lets Recv see it.
	finishOnce sync.Once
	done       atomic.Bool
	// writerDone carries the result of the writer goroutine. writerMu lets the
	// callers that report it, Close and Recv, take it in turn: the first takes
	// it, and writerDone is nil from then on.
	writerMu      sync.Mutex
	writerDone    <-chan error
	writerIgnored atomic.Bool
	// compression is the connection's compression state, and queried says
	// the request asked the server for its dictionaries, so that the ANSWER
	// of the response answers it.
	compression *clientCompression
	queried     bool
	// connection is the connection's connection metadata state, and offered
	// the set the request offered, which the ANSWER of the response confirms.
	// A replay sets offered in the pump before delivering any frame, so Recv
	// reads the replay's.
	connection *clientConnectionMetadata
	offered    uint32
	// timed says the call records how its response messages arrive (see
	// WithMessageTiming): its MESSAGE frames carry their arrival.
	timed bool
	// answerClosed is set once a frame other than ANSWER was delivered: the
	// response may not carry an ANSWER from then on.
	answerClosed bool
	// streams is the call's stream compression, nil without it. ANSWER
	// enables its request direction.
	streams *clientStreams
	// optimistic is the upload of a call that stream-compresses its requests
	// optimistically, nil otherwise; it may replace stream. pessimistic is
	// the connection's streamClient.pessimistic.
	optimistic  *optimisticUpload
	pessimistic *atomic.Bool
	// updates sends the call's priority updates, nil where it sends none.
	// heldEnd says the call is server-streaming and held its request FIN back
	// for them; endOnce ends that request side once the response ended.
	updates *priorityUpdates
	heldEnd bool
	endOnce sync.Once

	// The fields below are set for calls that stream their request.
	//
	// frames carries the pump's frames to Recv. The pump closes it after
	// delivering the error that ended the stream. queued counts the payload
	// bytes in it, and drained is signalled whenever Recv takes a frame.
	frames  chan pumpedFrame
	queued  atomic.Int64
	drained chan struct{}
	// pumpStop ends the pump when the call is finished.
	pumpStop chan struct{}
	stopPump sync.Once
	// outcome is closed once the terminal status or the failure that ended
	// the response is known.
	outcome        chan struct{}
	outcomeReached sync.Once
	// abortUpload reports why the upload ended to Send.
	abortUpload func(error)

	// flow is the call's datagram flow, nil without one. A call with a flow
	// is pumped, and its sink, if any, holds the response messages that
	// arrived as datagrams. The remaining fields belong to the consumer of
	// nextFrame.
	flow *datagramFlow
	sink *datagramSink
	// gateOpen is set once the first frame of the response was delivered:
	// datagram messages follow HEADERS, never precede it.
	gateOpen bool
	// held is the terminal frame that waits for the datagram messages queued
	// before it.
	held *pumpedFrame
}

func (s *transportResponseStream) trevrpcContextCancelsRecv() bool { return true }

// updatePriority implements priorityUpdater.
func (s *transportResponseStream) updatePriority(priority callPriority) {
	if s.updates != nil {
		s.updates.set(priority)
	}
}

// closePriorityUpdates implements priorityUpdater.
func (s *transportResponseStream) closePriorityUpdates() {
	s.updates.close()
}

// endHeldRequest ends the request side that a server-streaming call held open
// for its priority updates, once the response ended: with a FIN after the
// STATUS, unless an update is being written, and a reset otherwise.
func (s *transportResponseStream) endHeldRequest(afterStatus bool) {
	if !s.heldEnd {
		return
	}
	s.endOnce.Do(func() {
		if !afterStatus {
			s.updates.stop()
			s.stream.cancelWrite()
			return
		}
		s.updates.finishHeld(s.stream.Close, s.stream.cancelWrite)
	})
}

// supersedeRequests implements requestSuperseder.
func (s *transportResponseStream) supersedeRequests(filters []SupersedeFilter) {
	s.flow.supersedeMessageStreams(filters)
}

// startPump makes the stream a pumped one, for a call whose response is read
// ahead of Recv without a writer goroutine.
func (s *transportResponseStream) startPump() {
	s.sink = s.flow.sink
	s.frames = make(chan pumpedFrame, responseReadAheadFrames)
	s.drained = make(chan struct{}, 1)
	s.pumpStop = make(chan struct{})
	s.outcome = make(chan struct{})
	go s.pump()
}

// SetReadDeadline sets the stream's read deadline. A pumped stream is read by
// the pump alone, and the call context bounds it through cancellation.
func (s *transportResponseStream) SetReadDeadline(deadline time.Time) error {
	if s.frames != nil {
		return nil
	}
	return s.stream.SetReadDeadline(deadline)
}

const (
	// responseReadAheadBytes and responseReadAheadFrames bound how much of a
	// response the pump reads ahead of Recv. Beyond that it stops reading, so
	// the transport's flow control applies to a caller that does not receive.
	responseReadAheadBytes  = 1 << 20
	responseReadAheadFrames = 32
)

// pump reads the response while the caller is busy uploading. As soon as the
// terminal STATUS arrives it stops the upload and tells Send why, even though
// Recv has not asked for the frame yet. Frames wait in a bounded queue.
func (s *transportResponseStream) pump() {
	defer close(s.frames)
	for {
		for s.queued.Load() >= responseReadAheadBytes {
			select {
			case <-s.drained:
			case <-s.pumpStop:
				return
			case <-s.ctx.Done():
				return
			}
		}
		item := readFrame(s.reader)
		if upload := s.optimistic; upload != nil && upload.undecided() {
			if item.err == nil && item.statusErr == nil && item.frame.typ == frameTypeStatus && item.status.refusedStreamCompression {
				// The server ran nothing for the call: it is replayed, and
				// the refusal is not delivered.
				err := s.replayRefused(upload)
				if err == nil {
					continue
				}
				item = pumpedFrame{err: err}
			} else {
				upload.decide(false)
				upload.settle()
				if item.err == nil && !item.acceptsOptimistic() {
					item = pumpedFrame{err: Internal(fmt.Sprintf("response to an optimistic call started with %s, not an ANSWER accepting it", item.frame.typ))}
				}
			}
		}
		err := item.err
		if err == nil && item.frame.typ == frameTypeAnswer && item.answerErr == nil && item.answer.MessageStreams {
			// The server takes the call's request message streams, from now on.
			s.flow.acceptMessageStreams()
		}
		switch {
		case err == nil && item.frame.typ == frameTypeAnswer && item.answerErr == nil && s.streams.requestCompressor() != nil:
			// The answer enables compressed requests, so it is read here, as
			// soon as it arrives, not when Recv gets to it.
			s.streams.learn(item.answer)
			if item.answer.StreamCompression {
				// The server decodes again: later calls are optimistic.
				s.pessimistic.Store(false)
			}
		case err != nil:
			// The response direction ended: late datagrams are dropped.
			s.flow.endReceive(s.ctx, 0, s.pumpStop)
			if !errors.Is(err, io.EOF) {
				s.endUpload(callStatus(s.ctx, err))
			} else {
				s.endUpload(nil)
			}
		case item.frame.typ == frameTypeStatus:
			if item.statusErr == nil {
				s.endUpload(uploadEndError(item.status))
			}
			s.endHeldRequest(true)
			// The response direction ends once the datagrams and message
			// streams the STATUS counted arrived: later ones are dropped.
			s.flow.endReceiveCounts(s.ctx, s.reader.datagramCount(), s.reader.streamCount(), s.pumpStop)
		}
		s.queued.Add(int64(len(item.frame.payload)))
		select {
		case s.frames <- item:
		case <-s.pumpStop:
			return
		case <-s.ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

// replayRefused replays an optimistic call the server refused, and reads the
// response of the new call from then on. Calls on the connection stop being
// optimistic until a server answer.
func (s *transportResponseStream) replayRefused(upload *optimisticUpload) error {
	upload.decide(true)
	s.pessimistic.Store(true)
	stream, offered, err := upload.replay()
	if err != nil {
		return err
	}
	// The refusal carried no ANSWER: the replay's answers its own REQUEST.
	s.offered = offered
	s.reader = newResponseFrameReader(stream, s.maxFrameSize, upload.accept, s.streams.responseInflater(), s.timed)
	return nil
}

// currentStream returns the stream the call uses, which a replay may have
// replaced.
func (s *transportResponseStream) currentStream() clientStream {
	if s.optimistic != nil {
		return s.optimistic.stream()
	}
	return s.stream
}

// uploadEndError is the error Send reports once the server ended the call
// with status.
func uploadEndError(status *Status) error {
	if status.IsOK() {
		return io.EOF
	}
	return status
}

// endUpload stops uploading because the response has ended. err is why Send
// should fail, or nil if the stream gave no reason.
func (s *transportResponseStream) endUpload(err error) {
	if err != nil && s.abortUpload != nil {
		s.abortUpload(err)
	}
	s.stopUpload()
	s.outcomeReached.Do(func() { close(s.outcome) })
}

// nextFrame returns the next known frame of the response.
func (s *transportResponseStream) nextFrame() (pumpedFrame, error) {
	if s.frames == nil {
		return readFrame(s.reader), nil
	}
	if s.sink != nil {
		return s.nextMergedFrame()
	}
	select {
	case item, ok := <-s.frames:
		if !ok {
			// The pump stopped without a final frame because the call ended.
			if err := s.ctx.Err(); err != nil {
				return pumpedFrame{}, statusFromContextError(err)
			}
			return pumpedFrame{err: io.EOF}, nil
		}
		s.takeFrame(item)
		return item, nil
	case <-s.ctx.Done():
		return pumpedFrame{}, statusFromContextError(s.ctx.Err())
	}
}

// takeFrame accounts for a frame the consumer took from the pump.
func (s *transportResponseStream) takeFrame(item pumpedFrame) {
	s.queued.Add(-int64(len(item.frame.payload)))
	select {
	case s.drained <- struct{}{}:
	default:
	}
}

// nextMergedFrame returns the next frame of a call that also receives its
// response messages as datagrams: the pumped stream frames and the datagram
// messages in the order they arrive. The messages wait until the first frame
// after any ANSWER, HEADERS if there is any, was delivered, and the messages
// queued when the terminal frame arrives go before it. Messages that arrive after the stream
// ended were dropped by the pump.
func (s *transportResponseStream) nextMergedFrame() (pumpedFrame, error) {
	for {
		if err := s.sink.failed(); err != nil {
			// A message stream broke the protocol: the call fails, and what is
			// queued is not delivered. The failure is the item's error.
			return pumpedFrame{err: err}, nil //nolint:nilerr // the failure is the item's error
		}
		if s.held != nil {
			if entry, ok := s.sink.popEntry(); ok {
				return sinkMessageFrame(entry), nil
			}
			item := *s.held
			s.held = nil
			return item, nil
		}
		var wake <-chan struct{}
		if s.gateOpen {
			wake = s.sink.wake
		}
		select {
		case item, ok := <-s.frames:
			if !ok {
				// The pump stopped without a final frame because the call ended.
				if err := s.ctx.Err(); err != nil {
					return pumpedFrame{}, statusFromContextError(err)
				}
				return pumpedFrame{err: io.EOF}, nil
			}
			s.takeFrame(item)
			if item.err != nil || item.frame.typ != frameTypeAnswer {
				s.gateOpen = true
			}
			if item.err == nil && item.frame.typ != frameTypeStatus {
				return item, nil
			}
			if item.err != nil && !errors.Is(item.err, io.EOF) {
				// The stream failed: what is queued is not delivered.
				return item, nil
			}
			s.held = &item
		case <-wake:
			if entry, ok := s.sink.popEntry(); ok {
				return sinkMessageFrame(entry), nil
			}
		case <-s.sink.failedSignal:
		case <-s.ctx.Done():
			return pumpedFrame{}, statusFromContextError(s.ctx.Err())
		}
	}
}

// sinkMessageFrame is the MESSAGE frame of a message the sink queued.
func sinkMessageFrame(entry sinkEntry) pumpedFrame {
	return pumpedFrame{frame: frame{typ: frameTypeMessage, payload: entry.message}, arrival: entry.arrival}
}

// nextResponseFrame returns the next frame after any ANSWER, which it takes:
// at most one ANSWER, before every other frame.
func (s *transportResponseStream) nextResponseFrame() (pumpedFrame, error) {
	for {
		item, err := s.nextFrame()
		if err != nil || item.err != nil || item.frame.typ != frameTypeAnswer {
			if err == nil && item.err == nil {
				s.answerClosed = true
			}
			return item, err
		}
		if s.answerClosed {
			return pumpedFrame{}, Internal("response stream contained ANSWER after another frame")
		}
		s.answerClosed = true
		if item.answerErr != nil {
			return pumpedFrame{}, item.answerErr
		}
		if s.queried {
			s.queried = false
			s.compression.learn(item.answer.Dictionaries)
		}
		s.connection.learn(s.offered, item.answer)
		s.offered = 0
	}
}

// Recv returns the next known response frame other than ANSWER, whose answers
// it records. After the STATUS frame it keeps reading, skipping unknown
// frames, so the end of the stream can be told from more data: the next call
// returns io.EOF when the stream ended cleanly.
func (s *transportResponseStream) Recv() (responseFrame, error) {
	if s.done.Load() {
		return responseFrame{}, io.EOF
	}

	item, err := s.nextResponseFrame()
	if err != nil {
		return responseFrame{}, err
	}
	next := item.frame
	if item.err != nil {
		statusErr := io.EOF
		if !errors.Is(item.err, io.EOF) {
			statusErr = callStatus(s.ctx, item.err)
		}
		s.finish(false)
		// A response that failed for a reason of its own, such as a protocol
		// error, cancelled the upload: that cancellation is not the cause.
		ownCause := !errors.Is(statusErr, io.EOF) && StatusFromError(statusErr).Code != CodeCancelled
		if writerErr := s.writerError(ownCause); writerErr != nil {
			return responseFrame{}, writerErr
		}
		return responseFrame{}, statusErr
	}

	switch next.typ {
	case frameTypeMessage:
		message := responseFrame{kind: frameTypeMessage, body: next.payload}
		if s.timed {
			// Messages of the call's flow arrive timed either way.
			message.arrival = item.arrival
		}
		return message, nil
	case frameTypeHeaders:
		headers, err := decodeHeaders(next.payload)
		if err != nil {
			return responseFrame{}, err
		}
		return responseFrame{kind: frameTypeHeaders, headers: headers}, nil
	case frameTypeStatus:
		if item.statusErr != nil {
			return responseFrame{}, item.statusErr
		}
		status := item.status
		// The call is over: stop uploading and settle the writer. The context
		// watcher keeps guarding the wait for the end of the stream.
		s.stopUpload()
		s.endHeldRequest(true)
		if status.IsOK() {
			if err := s.writerError(true); err != nil {
				return responseFrame{}, err
			}
		} else {
			s.ignoreWriterError()
		}
		return responseFrame{kind: frameTypeStatus, status: status}, nil
	default:
		return responseFrame{kind: next.typ}, nil
	}
}

// stopUpload cancels the request side of a streamed request. The response
// side stays readable.
func (s *transportResponseStream) stopUpload() {
	s.updates.stop()
	if s.cancelUpload != nil {
		s.cancelUpload()
		s.currentStream().cancelWrite()
	}
}

func (s *transportResponseStream) Close() error {
	s.finish(true)
	return s.writerError(true)
}

// finish tears the call down once. A concurrent caller waits for the teardown
// the first one runs, so a Close that unblocks a pending Recv and the Recv that
// then ends the stream cannot run it twice. Only the first caller decides
// whether the read side is cancelled.
func (s *transportResponseStream) finish(cancelRead bool) {
	s.finishOnce.Do(func() {
		s.done.Store(true)
		if s.pumpStop != nil {
			s.stopPump.Do(func() { close(s.pumpStop) })
		}
		if s.stopCancel != nil {
			s.stopCancel()
		}
		s.stopUpload()
		s.endHeldRequest(false)
		if s.cancel != nil {
			s.cancel()
		}
		s.flow.release()
		if s.optimistic != nil {
			s.optimistic.end()
		}
		s.streams.close()
		if cancelRead {
			s.currentStream().cancelRead()
		}
	})
}

// writerError waits for the writer and reports its error to the first caller;
// later and concurrent callers get nil. A cancelled upload is not an error
// when ignoreCancelled is set, which is for the callers that stopped it.
func (s *transportResponseStream) writerError(ignoreCancelled bool) error {
	s.writerMu.Lock()
	defer s.writerMu.Unlock()
	if s.writerDone == nil || s.writerIgnored.Load() {
		return nil
	}
	err := <-s.writerDone
	s.writerDone = nil
	if err == nil {
		return nil
	}
	if ignoreCancelled && StatusFromError(err).Code == CodeCancelled {
		return nil
	}
	return err
}

// ignoreWriterError drops the writer's error: the call ended with a status
// that explains it. It does not wait for a writerError call in progress.
func (s *transportResponseStream) ignoreWriterError() {
	s.writerIgnored.Store(true)
}

func cancelStreamOnContext(ctx context.Context, stream clientStream) func() {
	return watchContextCancellation(ctx, func() {
		stream.cancelRead()
		stream.cancelWrite()
	})
}

// watchContextCancellation calls cancel, on a goroutine of its own, once ctx
// is done. The returned function stops the watch. Waiting costs no goroutine.
func watchContextCancellation(ctx context.Context, cancel func()) func() {
	if ctx.Done() == nil {
		return func() {}
	}

	stop := context.AfterFunc(ctx, cancel)
	return func() { stop() }
}
