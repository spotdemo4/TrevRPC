package trevrpc

import (
	"context"
	"errors"
	"io"
	"iter"
	"sync"
)

// MessageStream yields messages until Recv returns io.EOF.
type MessageStream[T any] interface {
	// Recv returns the next message or io.EOF when the stream is complete.
	Recv() (T, error)
	// Close releases stream resources and cancels any pending work. It may be
	// called concurrently with Recv, including to unblock a pending Recv, so
	// implementations must be safe for that; the server closes a handler's
	// response stream that way when the call is cancelled or times out.
	Close() error
}

// Messages returns a single-use iterator over stream. It closes stream when
// iteration ends, including when the loop exits early. Close errors are not
// yielded; use Recv and Close directly when close errors must be observed.
func Messages[T any](stream MessageStream[T]) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		defer func() { _ = stream.Close() }()
		for {
			message, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if !yield(message, err) || err != nil {
				return
			}
		}
	}
}

// byteStream is a stream of received message payloads.
type byteStream = MessageStream[[]byte]

// encodedStream is a stream of messages ready to send.
type encodedStream = MessageStream[encodedMessage]

// responseFrame is one known frame received on a response stream.
type responseFrame struct {
	kind frameType
	// body is the payload of a MESSAGE frame, and arrival how it arrived.
	body    []byte
	arrival arrival
	// headers is the metadata of a HEADERS frame.
	headers Metadata
	// status is the content of a STATUS frame.
	status *Status
}

// frameStream is a stream of the known frames of one response.
type frameStream = MessageStream[responseFrame]

type nonBlockingStream interface {
	trevrpcNonBlockingStream() bool
}

type contextCancelsRecvStream interface {
	trevrpcContextCancelsRecv() bool
}

type contextCancelReadStream interface {
	trevrpcCancelReadOnContext(context.Context) func()
}

// messagePipe is a sendable message stream.
type messagePipe[T any] struct {
	ctx       context.Context
	messages  chan pipedMessage[T]
	done      chan struct{}
	closeOnce sync.Once
	errMu     sync.Mutex
	err       error
	// uploadErr is why the receiving side ended the upload, if it did.
	uploadErr error
	// check, when set, vets each message before Send queues it; a message
	// it reports on is not sent, and the pipe stays open.
	check func(T) error
}

// newMessagePipe returns a stream that yields messages sent with Send until closed.
func newMessagePipe[T any](ctx context.Context) *messagePipe[T] {
	if ctx == nil {
		ctx = context.Background()
	}

	return &messagePipe[T]{ctx: ctx, messages: make(chan pipedMessage[T]), done: make(chan struct{})}
}

// newBufferedMessagePipe is newMessagePipe with room for buffer messages, so
// that a sender can run ahead of the goroutine that writes them and the writer
// finds several messages ready at once. Messages in the buffer when the pipe
// is closed without an error are still yielded.
func newBufferedMessagePipe[T any](ctx context.Context, buffer int) *messagePipe[T] {
	pipe := newMessagePipe[T](ctx)
	pipe.messages = make(chan pipedMessage[T], buffer)
	return pipe
}

// readyReceiver is implemented by the streams that can hand out a message that
// is already there without waiting.
type readyReceiver[T any] interface {
	// recvReady returns the next message if one is ready.
	recvReady() (T, bool, error)
}

// pipedMessage is a message in a messagePipe, with the options it was sent
// with.
type pipedMessage[T any] struct {
	message T
	options MessageOptions
}

func (s *messagePipe[T]) recvReady() (T, bool, error) {
	message, _, ok, err := s.recvReadyWithOptions()
	return message, ok, err
}

// recvReadyWithOptions implements optionsReceiver.
func (s *messagePipe[T]) recvReadyWithOptions() (T, MessageOptions, bool, error) {
	select {
	case piped := <-s.messages:
		return piped.message, piped.options, true, nil
	default:
		var zero T
		return zero, MessageOptions{}, false, nil
	}
}

// Send adds one message to the stream.
func (s *messagePipe[T]) Send(message T) error {
	return s.SendWithOptions(message, MessageOptions{})
}

// SendWithOptions adds one message to the stream, sent with options.
func (s *messagePipe[T]) SendWithOptions(message T, options MessageOptions) error {
	if err := s.uploadError(); err != nil {
		return err
	}
	select {
	case <-s.done:
		return s.closedError()
	default:
	}
	if s.check != nil {
		if err := s.check(message); err != nil {
			return err
		}
	}

	select {
	case s.messages <- pipedMessage[T]{message: message, options: options}:
		return nil
	case <-s.done:
		return s.closedError()
	case <-s.ctx.Done():
		return statusFromContextError(s.ctx.Err())
	}
}

func (s *messagePipe[T]) Recv() (T, error) {
	message, _, err := s.recvWithOptions()
	return message, err
}

// recvWithOptions implements optionsReceiver.
func (s *messagePipe[T]) recvWithOptions() (T, MessageOptions, error) {
	var zero T
	select {
	case piped := <-s.messages:
		return piped.message, piped.options, nil
	case <-s.done:
		if err := s.closeError(); err != nil {
			return zero, MessageOptions{}, err
		}
		select {
		case piped := <-s.messages:
			return piped.message, piped.options, nil
		default:
		}
		return zero, MessageOptions{}, io.EOF
	case <-s.ctx.Done():
		return zero, MessageOptions{}, statusFromContextError(s.ctx.Err())
	}
}

// Close completes the stream successfully.
func (s *messagePipe[T]) Close() error {
	return s.CloseWithError(nil)
}

// CloseWithError completes the stream with err.
func (s *messagePipe[T]) CloseWithError(err error) error {
	s.closeOnce.Do(func() {
		s.errMu.Lock()
		s.err = err
		s.errMu.Unlock()
		close(s.done)
	})
	return nil
}

func (s *messagePipe[T]) closeError() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

// abortUpload records why the consumer ended the upload. Send reports it from
// then on, in place of a closed pipe. The first reason wins.
func (s *messagePipe[T]) abortUpload(err error) {
	s.errMu.Lock()
	if s.uploadErr == nil {
		s.uploadErr = err
	}
	s.errMu.Unlock()
}

func (s *messagePipe[T]) uploadError() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.uploadErr
}

func (s *messagePipe[T]) closedError() error {
	if err := s.uploadError(); err != nil {
		return err
	}
	if err := s.closeError(); err != nil {
		return err
	}
	// The call's upload closes the pipe when the call ends, which can be seen
	// before the reason reaches abortUpload.
	if err := s.ctx.Err(); err != nil {
		return statusFromContextError(err)
	}
	return io.ErrClosedPipe
}

// StreamOf returns a stream that yields items in order, such as the fixed
// responses of a server-streaming handler.
func StreamOf[T any](items ...T) MessageStream[T] {
	return &sliceStream[T]{items: items}
}

type sliceStream[T any] struct {
	mu    sync.Mutex
	items []T
	next  int
}

func (s *sliceStream[T]) trevrpcNonBlockingStream() bool { return true }

func (s *sliceStream[T]) Recv() (T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next >= len(s.items) {
		var zero T
		return zero, io.EOF
	}

	item := s.items[s.next]
	s.next++
	return item, nil
}

func (s *sliceStream[T]) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next = len(s.items)
	return nil
}

// StreamFromSeq returns a stream that yields the values of seq, pulling each
// one when Recv is called, so a server-streaming handler can produce its
// responses as the client reads them:
//
//	return trevrpc.StreamFromSeq(func(yield func(*Reply, error) bool) {
//		defer rows.Close()
//		for rows.Next() {
//			... if !yield(reply, nil) { return }
//		}
//		if err := rows.Err(); err != nil {
//			yield(nil, err)
//		}
//	}), nil
//
// The stream ends when seq returns. A value yielded with an error is returned
// by Recv as is, and the server ends the call with that error, so seq should
// return after yielding one. Close stops seq: the yield that is waiting for the
// next Recv returns false, so seq's deferred cleanup runs exactly once however
// the stream ends. Close does not interrupt a Recv that is waiting for seq to
// yield, which then stops seq when it does; seq should watch the handler's
// context, which is done when the call is cancelled or times out.
func StreamFromSeq[T any](seq iter.Seq2[T, error]) MessageStream[T] {
	next, stop := iter.Pull2(seq)
	return &seqStream[T]{next: next, stop: stop}
}

// seqStream is a MessageStream that pulls from an iter.Seq2. Close may run
// concurrently with Recv, but iter.Pull2's next and stop must not, so a Close
// during a Recv leaves stop to that Recv.
type seqStream[T any] struct {
	// recvMu serializes Recv calls.
	recvMu sync.Mutex
	next   func() (T, error, bool)
	stop   func()

	mu sync.Mutex
	// receiving is whether a Recv is in next.
	receiving bool
	// done is whether the stream ended or was closed; stop has been called or
	// will be by the Recv in next.
	done bool
}

func (s *seqStream[T]) Recv() (T, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()

	var zero T
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return zero, io.EOF
	}
	s.receiving = true
	s.mu.Unlock()

	ended := true
	defer func() {
		s.mu.Lock()
		s.receiving = false
		closed := s.done
		s.done = s.done || ended
		s.mu.Unlock()
		if closed || ended {
			s.stop()
		}
	}()
	value, err, ok := s.next()
	if !ok {
		return zero, io.EOF
	}
	ended = false
	return value, err
}

func (s *seqStream[T]) Close() error {
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return nil
	}
	s.done = true
	receiving := s.receiving
	s.mu.Unlock()
	if !receiving {
		s.stop()
	}
	return nil
}

type encodeStream[T ProtoMessage] struct {
	inner MessageStream[T]
	// compressor compresses the messages, or is nil.
	compressor *messageCompressor
	// stream, when set, stream-compresses the messages and falls back to its
	// own per-message compressor; see streamCompressor.
	stream *streamCompressor
	// upload, when set, encodes the messages of an optimistic call instead;
	// see optimisticUpload.
	upload *optimisticUpload
	// tagged is inner when it yields its messages with their options, which
	// the requests of a client call do.
	tagged optionsReceiver[T]
	// handlerOptions, when set, are the options that the handler whose
	// responses these are set with SetMessageOptions.
	handlerOptions *handlerMessageOptions
}

// optionsReceiver is implemented by the streams whose messages carry their own
// MessageOptions, such as the request pipe of a client call.
type optionsReceiver[T any] interface {
	// recvWithOptions is Recv that also returns the message's options.
	recvWithOptions() (T, MessageOptions, error)
	// recvReadyWithOptions is recvReady that also returns the message's
	// options.
	recvReadyWithOptions() (T, MessageOptions, bool, error)
}

// newEncodeStream wraps a protobuf message stream and yields messages encoded
// as MESSAGE frames.
func newEncodeStream[T ProtoMessage](inner MessageStream[T]) encodedStream {
	tagged, _ := inner.(optionsReceiver[T])
	return &encodeStream[T]{inner: inner, tagged: tagged}
}

// newCompressedEncodeStream is newEncodeStream whose messages compressor may
// compress; a nil compressor compresses none.
func newCompressedEncodeStream[T ProtoMessage](inner MessageStream[T], compressor *messageCompressor) encodedStream {
	return &encodeStream[T]{inner: inner, compressor: compressor}
}

// newResponseEncodeStream is newEncodeStream for the streamed response
// messages of the handler whose context is ctx, compressed as the call
// negotiated.
func newResponseEncodeStream[T ProtoMessage](ctx contextValuer, inner MessageStream[T]) encodedStream {
	return &encodeStream[T]{
		inner:          inner,
		compressor:     responseCompressorFromContext(ctx),
		stream:         responseStreamsFromContext(ctx).responseCompressor(),
		handlerOptions: handlerMessageOptionsFromContext(ctx),
	}
}

// setCompressors implements compressorSetter.
func (s *encodeStream[T]) setCompressors(compressor *messageCompressor, stream *streamCompressor) {
	s.compressor, s.stream = compressor, stream
}

// setUpload implements compressorSetter.
func (s *encodeStream[T]) setUpload(upload *optimisticUpload) {
	s.upload = upload
}

// compressorSetter is implemented by the encoded streams of client requests,
// whose compressors the connection that carries the call provides: the
// per-message one, and the call's stream compressor, either of which may be
// nil, or the optimistic upload that encodes with them.
type compressorSetter interface {
	setCompressors(*messageCompressor, *streamCompressor)
	setUpload(*optimisticUpload)
}

// encode encodes message as the stream's compressors decide.
func (s *encodeStream[T]) encode(message T) (encodedMessage, error) {
	if s.upload != nil {
		return s.upload.encode(message)
	}
	if s.stream != nil {
		return s.stream.encode(message)
	}
	return s.compressor.encode(message)
}

func (s *encodeStream[T]) trevrpcNonBlockingStream() bool {
	return isNonBlockingStream(s.inner)
}

func (s *encodeStream[T]) trevrpcContextCancelsRecv() bool {
	return streamContextCancelsRecv(s.inner)
}

func (s *encodeStream[T]) Recv() (encodedMessage, error) {
	if s.tagged != nil {
		message, options, err := s.tagged.recvWithOptions()
		if err != nil {
			return encodedMessage{}, err
		}
		return s.encodeWithOptions(message, options)
	}
	message, err := s.inner.Recv()
	if err != nil {
		return encodedMessage{}, err
	}
	// The handler sets the options before its stream yields the message, and
	// the stream is read on this goroutine, so they are the message's.
	return s.encodeWithOptions(message, s.handlerOptions.load())
}

// encodeWithOptions encodes message, which was sent with options.
func (s *encodeStream[T]) encodeWithOptions(message T, options MessageOptions) (encodedMessage, error) {
	encoded, err := s.encode(message)
	encoded.options = options
	return encoded, err
}

func (s *encodeStream[T]) recvReady() (encodedMessage, bool, error) {
	if s.tagged != nil {
		message, options, ok, err := s.tagged.recvReadyWithOptions()
		if !ok || err != nil {
			return encodedMessage{}, false, err
		}
		encoded, err := s.encodeWithOptions(message, options)
		return encoded, err == nil, err
	}
	ready, ok := s.inner.(readyReceiver[T])
	if !ok {
		return encodedMessage{}, false, nil
	}
	message, ok, err := ready.recvReady()
	if !ok || err != nil {
		return encodedMessage{}, false, err
	}
	encoded, err := s.encodeWithOptions(message, s.handlerOptions.load())
	return encoded, err == nil, err
}

func (s *encodeStream[T]) Close() error {
	return closeMessageStream(s.inner)
}

// abortUpload passes the reason the upload ended to the wrapped stream.
func (s *encodeStream[T]) abortUpload(err error) {
	if aborter, ok := s.inner.(uploadAborter); ok {
		aborter.abortUpload(err)
	}
}

type decodeStream[T ProtoMessage] struct {
	inner      byteStream
	newMessage func() T
	validate   validateFunc
}

// newDecodeStream wraps a byte stream and yields decoded protobuf messages,
// checked with validate when there is one.
func newDecodeStream[T ProtoMessage](inner byteStream, newMessage func() T, validate validateFunc) MessageStream[T] {
	return &decodeStream[T]{inner: inner, newMessage: newMessage, validate: validate}
}

func (s *decodeStream[T]) Recv() (T, error) {
	body, err := s.inner.Recv()
	if err != nil {
		var zero T
		return zero, err
	}

	message := s.newMessage()
	if err := unmarshalMessage(body, message); err != nil {
		var zero T
		return zero, InvalidArgument("failed to decode message: " + err.Error())
	}
	if err := checkRequest(s.validate, message); err != nil {
		var zero T
		return zero, err
	}

	return message, nil
}

func (s *decodeStream[T]) Close() error {
	return closeMessageStream(s.inner)
}

func (s *decodeStream[T]) trevrpcNonBlockingStream() bool {
	return isNonBlockingStream(s.inner)
}

func (s *decodeStream[T]) trevrpcContextCancelsRecv() bool {
	return streamContextCancelsRecv(s.inner)
}

type contextCloseStream[T any] struct {
	inner     MessageStream[T]
	done      chan struct{}
	closeOnce sync.Once
}

func closeStreamOnContext[T any](ctx context.Context, inner MessageStream[T]) MessageStream[T] {
	if inner == nil || isNonBlockingStream(inner) || streamContextCancelsRecv(inner) {
		return inner
	}

	stream := &contextCloseStream[T]{inner: inner, done: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.Close()
		case <-stream.done:
		}
	}()

	return stream
}

func (s *contextCloseStream[T]) trevrpcContextCancelsRecv() bool { return true }

func (s *contextCloseStream[T]) Recv() (T, error) {
	return s.inner.Recv()
}

func (s *contextCloseStream[T]) recvReady() (T, bool, error) {
	if ready, ok := s.inner.(readyReceiver[T]); ok {
		return ready.recvReady()
	}
	var zero T
	return zero, false, nil
}

func (s *contextCloseStream[T]) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.done)
		err = closeMessageStream(s.inner)
	})
	return err
}

func isNonBlockingStream(stream any) bool {
	if stream == nil {
		return false
	}
	nonBlocking, ok := stream.(nonBlockingStream)
	return ok && nonBlocking.trevrpcNonBlockingStream()
}

func streamContextCancelsRecv(stream any) bool {
	if stream == nil {
		return false
	}
	cancellable, ok := stream.(contextCancelsRecvStream)
	return ok && cancellable.trevrpcContextCancelsRecv()
}

// discardMessageStream closes stream where the close error cannot be acted on,
// such as when the call has already failed or the peer is gone.
func discardMessageStream(stream any) {
	_ = closeMessageStream(stream)
}

func closeMessageStream(stream any) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = Internal("stream close panicked")
		}
	}()

	if closer, ok := stream.(io.Closer); ok {
		return closer.Close()
	}

	return nil
}
