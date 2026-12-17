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
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Transport carries RPCs for generated clients. *Channel implements it; the
// interface is sealed because requests and responses use the internal wire
// format.
type Transport interface {
	// call sends a request and its single message, as unary and
	// server-streaming RPCs do, and returns the response frames.
	call(context.Context, *wireRequest, ProtoMessage) (frameStream, error)
	// streamingCall sends a request followed by the messages of the stream, as
	// client-streaming and bidirectional RPCs do, and returns the response frames.
	streamingCall(context.Context, *wireRequest, encodedStream) (frameStream, error)
}

// requestValidating is implemented by the transports that check the requests
// of their clients before sending them; see DialOptions.Validator. The others
// send them unchecked.
type requestValidating interface {
	requestValidator() *MessageValidator
}

// transportValidator returns the validator that checks the requests sent over
// transport, or nil.
func transportValidator(transport Transport) *MessageValidator {
	if validating, ok := transport.(requestValidating); ok {
		return validating.requestValidator()
	}
	return nil
}

// ServerStreamingCall is the response stream of a server-streaming RPC.
type ServerStreamingCall[Res ProtoMessage] interface {
	ResponseStream[Res]
	// Headers returns the response headers. It blocks until the first response
	// frame (headers, a message, or the final status) arrives and returns empty
	// metadata if the server sent no headers. It does not consume a message:
	// Recv still returns it. If the call failed or was closed before its first
	// frame, Headers returns that failure, again on every call, and Recv
	// returns it too.
	//
	// Recv returns io.EOF only after the server's OK status, or after Close.
	// A failed call returns its error from every Recv call, not just the
	// first.
	Headers() (Metadata, error)
	// RecvTimed is Recv that also returns when the message arrived, and how
	// many bytes it took on the wire; see MessageTiming. The timing is zero
	// unless the call was started with WithMessageTiming.
	RecvTimed() (Res, MessageTiming, error)
	// SetPriority changes the call's priority while it runs, with the
	// meaning of WithPriority: the client schedules what it still sends of
	// the call by it at once, and tells the server with a PRIORITY_UPDATE,
	// which reprioritizes what the server has not sent yet of the responses.
	// The latest change wins, the server's handler's included: a later
	// SetResponsePriority replaces it. Changes that come in while the request
	// stream is busy go out as one, the latest. It never blocks on the
	// network. Priority is advisory, and a server may ignore the change.
	//
	// It needs WithPriorityUpdates, which holds the call's request side open
	// for the changes until the response ends; without it, and once the
	// call ended, SetPriority does nothing.
	SetPriority(urgency uint8, incremental bool)
}

// ClientStreamingCall sends request messages and receives the final response.
type ClientStreamingCall[Req ProtoMessage, Res ProtoMessage] interface {
	// Send sends one request message. Once the server has ended the call, Send
	// stops uploading and fails promptly instead of blocking until the call
	// deadline. It returns the terminal status as the error when that status is
	// not OK, so Send(...) and the final error agree, and io.EOF when the
	// server finished the call successfully without reading every message.
	// The same applies to blocked Send calls.
	Send(Req) error
	// SendWithOptions is Send for a message sent with options: a tag, which
	// SupersedeRequests can select it by, and a priority of its own for its
	// message stream; see MessageOptions. Send sends a message with the zero
	// options.
	SendWithOptions(Req, MessageOptions) error
	// CloseAndRecv closes the request stream and returns the unary response.
	// Response headers and trailing metadata are reported through
	// CaptureResponseHeaders and CaptureResponseMetadata.
	CloseAndRecv() (Res, error)
	// Close releases call resources without waiting for a response.
	Close() error
	// SupersedeRequests abandons the request messages that the runtime is
	// still writing: every message stream of the request direction whose
	// message QUIC has not sent yet is reset (QUIC RESET_STREAM with code 1),
	// so the server drops those messages and the client stops sending them.
	// Use it when a newer message makes the older ones worthless, before
	// sending it.
	//
	// It affects only the messages Send already handed to the runtime and that
	// went on message streams, which is to say the requests of a method whose
	// request delivery is DeliveryDroppable or DeliveryUnreliable, once the
	// server accepted message streams. Messages Send is given afterwards are
	// sent as usual, and so are those that travel as datagrams or on the call's
	// stream. quic-go does not report when the peer acknowledged a stream, so a
	// message is not reset once QUIC has sent all of it but at most its last
	// packet, or queued the whole of a message that fits in one: QUIC keeps
	// retransmitting what of it is lost, and the server gets it. Streams reset
	// this way are left out of the STREAM_COUNT that ends the requests. It does
	// nothing where the call does not use message streams.
	//
	// With filters, it abandons only the messages that one of them selects by
	// the options they were sent with (see SendWithOptions and
	// SupersedeFilter). Without, it abandons every one. BeforeGroup also drops
	// the messages of the older groups sent afterwards; see BeforeGroup.
	SupersedeRequests(filters ...SupersedeFilter)
	// Headers returns the response headers. It blocks until the first response
	// frame (headers, the response, or the final status) arrives and returns
	// empty metadata if the server sent no headers. It does not consume the
	// response: CloseAndRecv still returns it. It returns while the requests
	// are still being sent if the server sends headers before reading them
	// all. If the call failed or was closed before its first frame, Headers
	// returns that failure, again on every call.
	Headers() (Metadata, error)
	// SetPriority changes the call's priority while it runs, as
	// ServerStreamingCall.SetPriority does, until the request side is closed:
	// the change goes to the server on the request stream, after the messages
	// sent before it. It does nothing once the request side was closed.
	SetPriority(urgency uint8, incremental bool)
}

// BidirectionalStreamingCall sends request messages and receives response messages.
type BidirectionalStreamingCall[Req ProtoMessage, Res ProtoMessage] interface {
	// Send sends one request message. Once the server has ended the call, Send
	// stops uploading and fails promptly instead of blocking until the call
	// deadline. It returns the terminal status as the error when that status is
	// not OK, so Send(...) and the final error agree, and io.EOF when the
	// server finished the call successfully without reading every message.
	// The same applies to blocked Send calls.
	Send(Req) error
	// SendWithOptions is Send for a message sent with options: a tag, which
	// SupersedeRequests can select it by, and a priority of its own for its
	// message stream; see MessageOptions. Send sends a message with the zero
	// options.
	SendWithOptions(Req, MessageOptions) error
	// Recv receives one response message. It returns io.EOF after the server's
	// OK status, or after Close; any other end is an error, which every later
	// Recv call returns again.
	Recv() (Res, error)
	// RecvTimed is Recv that also returns when the message arrived, and how
	// many bytes it took on the wire; see MessageTiming. The timing is zero
	// unless the call was started with WithMessageTiming.
	RecvTimed() (Res, MessageTiming, error)
	// CloseSend closes the request stream while keeping the response stream readable.
	CloseSend() error
	// Close releases call resources without waiting for more responses.
	Close() error
	// SupersedeRequests abandons the request messages that the runtime is
	// still writing: every message stream of the request direction whose
	// message QUIC has not sent yet is reset (QUIC RESET_STREAM with code 1),
	// so the server drops those messages and the client stops sending them.
	// Use it when a newer message makes the older ones worthless, before
	// sending it.
	//
	// It affects only the messages Send already handed to the runtime and that
	// went on message streams, which is to say the requests of a method whose
	// request delivery is DeliveryDroppable or DeliveryUnreliable, once the
	// server accepted message streams. Messages Send is given afterwards are
	// sent as usual, and so are those that travel as datagrams or on the call's
	// stream. quic-go does not report when the peer acknowledged a stream, so a
	// message is not reset once QUIC has sent all of it but at most its last
	// packet, or queued the whole of a message that fits in one: QUIC keeps
	// retransmitting what of it is lost, and the server gets it. Streams reset
	// this way are left out of the STREAM_COUNT that ends the requests. It does
	// nothing where the call does not use message streams.
	//
	// With filters, it abandons only the messages that one of them selects by
	// the options they were sent with (see SendWithOptions and
	// SupersedeFilter). Without, it abandons every one. BeforeGroup also drops
	// the messages of the older groups sent afterwards; see BeforeGroup.
	SupersedeRequests(filters ...SupersedeFilter)
	// TerminalStatus returns the server's final status, including its
	// metadata, once the status frame has been consumed.
	TerminalStatus() (*Status, bool)
	// Headers returns the response headers. It blocks until the first response
	// frame (headers, a message, or the final status) arrives and returns empty
	// metadata if the server sent no headers. It does not consume a message:
	// Recv still returns it. If the call failed or was closed before its first
	// frame, Headers returns that failure, again on every call, and Recv
	// returns it too.
	Headers() (Metadata, error)
	// SetPriority changes the call's priority while it runs, as
	// ServerStreamingCall.SetPriority does, until the request side is closed:
	// the change goes to the server on the request stream, after the messages
	// sent before it. It does nothing once the request side was closed.
	SetPriority(urgency uint8, incremental bool)
}

// callConfig holds the resolved options of one RPC call.
type callConfig struct {
	timeout          time.Duration
	hasTimeout       bool
	maxResponseSize  int
	metadata         Metadata
	responseHeaders  *Metadata
	responseMetadata *Metadata
	delivery         MethodDelivery
	// streamCompression is what the call may stream-compress.
	streamCompression StreamCompression
	// plainCompression is what the call may compress without a dictionary.
	plainCompression PlainCompression
	// priority is the call's priority, or nil for the default.
	priority *callPriority
	// timeMessages records how the call's response messages arrive; see
	// WithMessageTiming.
	timeMessages bool
	// priorityUpdates lets a server-streaming call change its priority while
	// it runs; see WithPriorityUpdates.
	priorityUpdates bool
	// earlyData says the call may go as 0-RTT early data; see
	// WithEarlyData.
	earlyData bool
}

// CallOption customizes a single RPC call.
type CallOption func(*callConfig)

func defaultCallConfig() callConfig {
	return callConfig{maxResponseSize: DefaultMaxFrameSize}
}

// WithTimeout bounds the RPC by timeout. The earlier of this and any deadline
// on the call context applies; there is no timeout by default.
func WithTimeout(timeout time.Duration) CallOption {
	return func(config *callConfig) {
		config.timeout = timeout
		config.hasTimeout = true
	}
}

// WithPriority sets how the call ranks against the other calls on its
// connection, with the meaning of RFC 9218's urgency and incremental
// parameters: urgency runs from 0, most urgent, to 7, least urgent, and
// larger values count as 7. At one urgency, calls that are not incremental go
// one at a time, in the order they started, ahead of the incremental calls,
// which share what is left in turns. A call without a priority ranks as
// urgency 3, incremental, or as its method's schema default.
//
// The client schedules the call's request stream by it, and the server its
// response stream; a handler can change its side with SetResponsePriority.
// Priority is advisory: it orders the data a sender has queued, and never
// holds data back while the connection has room.
func WithPriority(urgency uint8, incremental bool) CallOption {
	priority := newCallPriority(urgency, incremental)
	return func(config *callConfig) {
		config.priority = &priority
	}
}

// WithPriorityUpdates lets a server-streaming call change its priority while
// it runs, with ServerStreamingCall.SetPriority. The call holds its request
// side open for the changes until the response ends, instead of finishing it
// with the request message, which costs an open stream and, on the server, a
// reader for the rest of the request. Servers of TrevRPC 1.14 and earlier
// wait for the end of the request before they run the call, so a call with
// this option stalls there until their request timeout. Client-streaming and
// bidirectional calls can change their priority without it, until they close
// their requests, and unary calls cannot.
func WithPriorityUpdates() CallOption {
	return func(config *callConfig) {
		config.priorityUpdates = true
	}
}

// WithMetadata adds one request metadata entry. Keys are lowercased; repeating
// a key replaces its value.
func WithMetadata(key string, value []byte) CallOption {
	key = NormalizeMetadataKey(key)
	value = append([]byte(nil), value...)
	return func(config *callConfig) {
		metadata := cloneMetadata(config.metadata)
		metadata[key] = append([]byte(nil), value...)
		config.metadata = metadata
	}
}

// WithMetadataEntries adds every entry of metadata as WithMetadata adds one,
// for entries that something else computes, such as trace context a
// propagator injects.
func WithMetadataEntries(metadata Metadata) CallOption {
	entries := make(Metadata, len(metadata))
	for key, value := range metadata {
		entries[NormalizeMetadataKey(key)] = append([]byte(nil), value...)
	}
	return func(config *callConfig) {
		if len(entries) == 0 {
			return
		}
		merged := cloneMetadata(config.metadata)
		for key, value := range entries {
			merged[key] = append([]byte(nil), value...)
		}
		config.metadata = merged
	}
}

// WithMaxFrameSize bounds the encoded size of each response message in bytes.
// It defaults to DefaultMaxFrameSize; the channel's own frame size limit still applies.
func WithMaxFrameSize(size int) CallOption {
	return func(config *callConfig) {
		config.maxResponseSize = size
	}
}

// CaptureResponseHeaders stores the response headers of a successful unary or
// client-streaming call in *dst, replacing its previous value. It is written
// before the call returns (for client streaming, before CloseAndRecv returns)
// and is not touched when the call fails. Streaming responses report headers
// through Headers instead, so server- and bidirectional-streaming calls ignore
// this option.
func CaptureResponseHeaders(dst *Metadata) CallOption {
	return func(config *callConfig) {
		config.responseHeaders = dst
	}
}

// CaptureResponseMetadata stores the trailing metadata of a successful unary or
// client-streaming call in *dst, replacing its previous value. It is written
// before the call returns (for client streaming, before CloseAndRecv returns)
// and is not touched when the call fails; the metadata of a failed call is on
// the returned *Status. Streaming responses report trailing metadata through
// TerminalStatus instead, so server- and bidirectional-streaming calls ignore
// this option.
func CaptureResponseMetadata(dst *Metadata) CallOption {
	return func(config *callConfig) {
		config.responseMetadata = dst
	}
}

// Unary calls the unary RPC at method, the full method path
// "/package.Service/Method", and decodes the protobuf response.
func Unary[Req ProtoMessage, Res ProtoMessage](ctx context.Context, transport Transport, method string, request Req, newResponse func() Res, options ...CallOption) (Res, error) {
	var zero Res
	config := applyCallOptions(options)
	deadline, err := resolveClientDeadline(ctx, config, time.Now)
	if err != nil {
		return zero, err
	}

	rpcRequest, err := prepareClientRequest(method, RPCKindUnary, config, deadline, time.Now)
	if err != nil {
		return zero, err
	}
	rpcRequest.responseType = messageTypeName[Res]()
	if err := transportValidator(transport).check(request); err != nil {
		return zero, err
	}

	ctx, cancel := callContextWithoutLocalCancel(ctx, deadline)
	defer cancel()

	frames, err := transport.call(ctx, rpcRequest, request)
	if err != nil {
		return zero, err
	}

	return readSingleResponse(newResponseMessageStream(ctx, frames, newResponse, config, cancel))
}

// ServerStreaming calls the server-streaming RPC at method, the full method
// path "/package.Service/Method", and returns its response stream.
// The terminal status and trailing metadata are available from TerminalStatus
// after Recv reports io.EOF or the stream's error, and the response headers
// from Headers. Recv keeps returning the error that ended the call, and
// io.EOF only follows an OK status or Close. A Close that finds the stream
// waiting for its end after the final status reports that status.
func ServerStreaming[Req ProtoMessage, Res ProtoMessage](ctx context.Context, transport Transport, method string, request Req, newResponse func() Res, options ...CallOption) (ServerStreamingCall[Res], error) {
	config := applyCallOptions(options)
	deadline, err := resolveClientDeadline(ctx, config, time.Now)
	if err != nil {
		return nil, err
	}

	rpcRequest, err := prepareClientRequest(method, RPCKindServerStreaming, config, deadline, time.Now)
	if err != nil {
		return nil, err
	}
	rpcRequest.responseType = messageTypeName[Res]()
	if err := transportValidator(transport).check(request); err != nil {
		return nil, err
	}

	ctx, cancel := callContextWithoutLocalCancel(ctx, deadline)
	frames, err := transport.call(ctx, rpcRequest, request)
	if err != nil {
		cancel()
		return nil, err
	}

	return newResponseMessageStream(ctx, frames, newResponse, config, cancel), nil
}

// ClientStreaming starts the client-streaming RPC at method, the full method
// path "/package.Service/Method".
func ClientStreaming[Req ProtoMessage, Res ProtoMessage](ctx context.Context, transport Transport, method string, newResponse func() Res, options ...CallOption) (ClientStreamingCall[Req, Res], error) {
	config := applyCallOptions(options)
	requests, responses, cancel, err := startStreamingCall[Req](ctx, transport, method, RPCKindClientStreaming, newResponse, config)
	if err != nil {
		return nil, err
	}

	return &clientStreamingCall[Req, Res]{requests: requests, responses: responses, cancel: cancel}, nil
}

// BidirectionalStreaming starts the bidirectional-streaming RPC at method, the
// full method path "/package.Service/Method".
func BidirectionalStreaming[Req ProtoMessage, Res ProtoMessage](ctx context.Context, transport Transport, method string, newResponse func() Res, options ...CallOption) (BidirectionalStreamingCall[Req, Res], error) {
	requests, responses, _, err := startStreamingCall[Req](ctx, transport, method, RPCKindBidirectionalStreaming, newResponse, applyCallOptions(options))
	if err != nil {
		return nil, err
	}

	return &bidirectionalStreamingCall[Req, Res]{requests: requests, responses: responses}, nil
}

// startStreamingCall opens a streaming RPC whose requests are sent through the
// returned pipe.
func startStreamingCall[Req ProtoMessage, Res ProtoMessage](ctx context.Context, transport Transport, method string, kind RPCKind, newResponse func() Res, config callConfig) (*messagePipe[Req], *responseMessageStream[Res], context.CancelFunc, error) {
	deadline, err := resolveClientDeadline(ctx, config, time.Now)
	if err != nil {
		return nil, nil, nil, err
	}

	rpcRequest, err := prepareClientRequest(method, kind, config, deadline, time.Now)
	if err != nil {
		return nil, nil, nil, err
	}
	rpcRequest.responseType = messageTypeName[Res]()

	ctx, cancel := callContext(ctx, deadline)
	requests := newMessagePipe[Req](ctx)
	if validator := transportValidator(transport); validator != nil {
		requests.check = func(request Req) error { return validator.check(request) }
	}
	if config.delivery.effective(kind).unreliableRequests() {
		// Unreliable requests may share datagrams, which needs several of them
		// ready at once; see writeRequestFrames.
		requests = newBufferedMessagePipe[Req](ctx, maxMessageFrameBatch)
	}
	response, err := transport.streamingCall(ctx, rpcRequest, newEncodeStream(requests))
	if err != nil {
		cancel()
		return nil, nil, nil, err
	}

	return requests, newResponseMessageStream(ctx, response, newResponse, config, cancel), cancel, nil
}

type clientStreamingCall[Req ProtoMessage, Res ProtoMessage] struct {
	requests  *messagePipe[Req]
	responses *responseMessageStream[Res]
	cancel    context.CancelFunc
}

func (c *clientStreamingCall[Req, Res]) Send(request Req) error {
	return c.requests.Send(request)
}

func (c *clientStreamingCall[Req, Res]) SendWithOptions(request Req, options MessageOptions) error {
	return c.requests.SendWithOptions(request, options)
}

func (c *clientStreamingCall[Req, Res]) CloseAndRecv() (Res, error) {
	c.responses.closePriorityUpdates()
	var zero Res
	if err := c.requests.Close(); err != nil {
		return zero, err
	}

	return readSingleResponse(c.responses)
}

func (c *clientStreamingCall[Req, Res]) SupersedeRequests(filters ...SupersedeFilter) {
	c.responses.supersedeRequests(filters)
}

func (c *clientStreamingCall[Req, Res]) Close() error {
	c.responses.closePriorityUpdates()
	c.cancel()
	return errors.Join(c.requests.Close(), closeMessageStream(c.responses))
}

func (c *clientStreamingCall[Req, Res]) SetPriority(urgency uint8, incremental bool) {
	c.responses.SetPriority(urgency, incremental)
}

func (c *clientStreamingCall[Req, Res]) Headers() (Metadata, error) {
	return c.responses.Headers()
}

type bidirectionalStreamingCall[Req ProtoMessage, Res ProtoMessage] struct {
	requests  *messagePipe[Req]
	responses *responseMessageStream[Res]
}

func (c *bidirectionalStreamingCall[Req, Res]) Send(request Req) error {
	return c.requests.Send(request)
}

func (c *bidirectionalStreamingCall[Req, Res]) SendWithOptions(request Req, options MessageOptions) error {
	return c.requests.SendWithOptions(request, options)
}

func (c *bidirectionalStreamingCall[Req, Res]) Recv() (Res, error) {
	return c.responses.Recv()
}

func (c *bidirectionalStreamingCall[Req, Res]) RecvTimed() (Res, MessageTiming, error) {
	return c.responses.RecvTimed()
}

func (c *bidirectionalStreamingCall[Req, Res]) SupersedeRequests(filters ...SupersedeFilter) {
	c.responses.supersedeRequests(filters)
}

func (c *bidirectionalStreamingCall[Req, Res]) CloseSend() error {
	c.responses.closePriorityUpdates()
	return c.requests.Close()
}

func (c *bidirectionalStreamingCall[Req, Res]) Close() error {
	c.responses.closePriorityUpdates()
	return errors.Join(c.requests.Close(), closeMessageStream(c.responses))
}

func (c *bidirectionalStreamingCall[Req, Res]) TerminalStatus() (*Status, bool) {
	return c.responses.TerminalStatus()
}

func (c *bidirectionalStreamingCall[Req, Res]) SetPriority(urgency uint8, incremental bool) {
	c.responses.SetPriority(urgency, incremental)
}

func (c *bidirectionalStreamingCall[Req, Res]) Headers() (Metadata, error) {
	return c.responses.Headers()
}

func applyCallOptions(options []CallOption) callConfig {
	config := defaultCallConfig()
	for _, option := range options {
		option(&config)
	}

	return config
}

type clientDeadline struct {
	at  time.Time
	set bool
}

func resolveClientDeadline(ctx context.Context, config callConfig, now func() time.Time) (clientDeadline, error) {
	if config.hasTimeout && config.timeout < 0 {
		return clientDeadline{}, InvalidArgument("RPC timeout is negative")
	}

	deadline, hasDeadline := ctx.Deadline()
	if config.hasTimeout {
		optionDeadline := now().Add(config.timeout)
		if !hasDeadline || optionDeadline.Before(deadline) {
			deadline = optionDeadline
			hasDeadline = true
		}
	}

	return clientDeadline{at: deadline, set: hasDeadline}, nil
}

func prepareClientRequest(method string, kind RPCKind, config callConfig, deadline clientDeadline, now func() time.Time) (*wireRequest, error) {
	// The request is sent asynchronously, so it gets its own copy.
	var metadata Metadata
	if len(config.metadata) > 0 {
		metadata = cloneMetadata(config.metadata)
	}
	if err := validateMetadata(metadata); err != nil {
		return nil, err
	}
	var priority *wirePriority
	if config.priority != nil {
		priority = config.priority.wire()
	}

	return &wireRequest{
		Method:       method,
		Metadata:     metadata,
		Kind:         kind,
		TimeoutNanos: deadlineTimeoutNanos(deadline, now),
		delivery:     config.delivery,
		// The kind decides which directions stream.
		streamCompression: config.streamCompression.effective(kind),
		plainCompression:  config.plainCompression,
		Priority:          priority,
		// Only the calls whose responses stream have RecvTimed.
		timeMessages:    config.timeMessages && (kind == RPCKindServerStreaming || kind == RPCKindBidirectionalStreaming),
		priorityUpdates: config.priorityUpdates && kind == RPCKindServerStreaming,
		earlyData:       config.earlyData,
	}, nil
}

// messageTypeName returns the full name of the protobuf message type T, or ""
// for a type that is not a generated protobuf message.
func messageTypeName[T ProtoMessage]() protoreflect.FullName {
	var zero T
	if message, ok := any(zero).(proto.Message); ok {
		return message.ProtoReflect().Descriptor().FullName()
	}
	return ""
}

func deadlineTimeoutNanos(deadline clientDeadline, now func() time.Time) uint64 {
	if !deadline.set {
		return 0
	}

	remaining := deadline.at.Sub(now())
	if remaining <= 0 {
		return 1
	}

	return uint64(remaining)
}

func callContext(ctx context.Context, deadline clientDeadline) (context.Context, context.CancelFunc) {
	if deadline.set {
		// A context that already ends at the deadline needs no timer of its own.
		if parent, ok := ctx.Deadline(); !ok || !parent.Equal(deadline.at) {
			return context.WithDeadline(ctx, deadline.at)
		}
	}

	return context.WithCancel(ctx)
}

// callContextWithoutLocalCancel is callContext for a call that nothing but
// ctx cancels: it adds a context only for a deadline ctx does not already end
// at. The call stops watching ctx when it ends, so a child context would cost
// each call a registration on ctx and a cancel for nothing.
func callContextWithoutLocalCancel(ctx context.Context, deadline clientDeadline) (context.Context, context.CancelFunc) {
	if deadline.set {
		if parent, ok := ctx.Deadline(); !ok || !parent.Equal(deadline.at) {
			return context.WithDeadline(ctx, deadline.at)
		}
	}

	return ctx, func() {}
}

func invokeResponseFactory[T ProtoMessage](factory func() T) (message T, err error) {
	defer func() {
		if recover() != nil {
			var zero T
			message = zero
			err = Internal("response factory panicked")
		}
	}()

	return factory(), nil
}

type responseStreamFailure struct {
	reason string
	status *Status
	cause  error
}

func (e *responseStreamFailure) Error() string { return e.status.Error() }
func (e *responseStreamFailure) Unwrap() error { return e.status }

func newResponseStreamFailure(reason string, status *Status, cause error) error {
	return &responseStreamFailure{reason: reason, status: status, cause: cause}
}

// responsePhase is how far a response stream has come in the response grammar:
// optional HEADERS, then messages, then one STATUS, then the end of the stream.
type responsePhase uint32

const (
	// phaseAwaitingFirst: no frame has arrived, so HEADERS may still come.
	phaseAwaitingFirst responsePhase = iota
	// phaseStreaming: the first frame arrived, so the headers are settled.
	// Messages and the STATUS follow.
	phaseStreaming
	// phaseAwaitingEnd: the STATUS arrived and the transport must end the
	// stream right after it.
	phaseAwaitingEnd
	// phaseEnded: the outcome is known. It never changes, and every later call
	// reports it.
	phaseEnded
)

// responseOutcome is how a response stream ended.
type responseOutcome struct {
	// status is the terminal status the server ended the call with. It is nil
	// when the stream failed, or was closed, before a STATUS arrived.
	status *Status
	// err is what Recv returns from then on: io.EOF after an OK status or a
	// local Close, the failure otherwise. It is never nil.
	err error
	// closedLocally is set when Close ended the stream before a STATUS arrived.
	closedLocally bool
}

// statusOutcome is the outcome of a call the server ended with status.
func statusOutcome(status *Status) responseOutcome {
	if status.IsOK() {
		return responseOutcome{status: status, err: io.EOF}
	}
	return responseOutcome{status: status, err: newResponseStreamFailure("remote_status", status, nil)}
}

// headersError is why Headers fails when the stream ended before any frame.
func (o responseOutcome) headersError() error {
	if o.closedLocally {
		return Cancelled("response stream closed")
	}
	return o.err
}

// responseMessageStream decodes the response frames of one call and enforces
// the response grammar. It implements ServerStreamingCall.
//
// The stream moves through responsePhase forward only. Whatever ends it, a
// STATUS, a failure or Close, stores the outcome once and every later Headers
// and Recv call replays it, so a failed call never looks like a clean one. A
// Close that arrives while the end of the stream is awaited after the STATUS
// reports that STATUS: the server's status already decided the outcome.
type responseMessageStream[T ProtoMessage] struct {
	inner      frameStream
	newMessage func() T
	config     callConfig
	ctx        context.Context
	cancel     context.CancelFunc
	finishOnce sync.Once

	// readMu serializes frame reads by Recv and Headers, and guards pending.
	readMu sync.Mutex
	// pending is the first frame, when it is not HEADERS, that Headers read
	// ahead for Recv.
	pending *responseFrame

	// phase is written under mu and may be loaded without it, which keeps the
	// per-message path free of mu.
	phase atomic.Uint32

	mu sync.Mutex
	// ready is closed, once Headers has had to wait on it, when the headers
	// are known: the first response frame has arrived or the stream ended.
	ready   chan struct{}
	headers Metadata
	// headersErr is why Headers fails: the stream ended before its first frame.
	headersErr error
	// status is the STATUS that waits for the end of the stream.
	status *Status
	// outcome is set when the phase becomes phaseEnded.
	outcome responseOutcome
	// closeErr is the error of closing the transport, reported once.
	closeErr error
}

func newResponseMessageStream[T ProtoMessage](ctx context.Context, inner frameStream, newMessage func() T, config callConfig, cancel context.CancelFunc) *responseMessageStream[T] {
	return &responseMessageStream[T]{inner: inner, newMessage: newMessage, config: config, ctx: ctx, cancel: cancel}
}

// supersedeRequests abandons the call's unfinished request message streams, if
// the transport has any.
// SetPriority implements ServerStreamingCall.
func (s *responseMessageStream[T]) SetPriority(urgency uint8, incremental bool) {
	if updater, ok := s.inner.(priorityUpdater); ok {
		updater.updatePriority(newCallPriority(urgency, incremental))
	}
}

// closePriorityUpdates ends the priority changes of a call whose requests
// end: later ones do nothing, and one made before still goes out, ahead of
// the end of the requests.
func (s *responseMessageStream[T]) closePriorityUpdates() {
	if updater, ok := s.inner.(priorityUpdater); ok {
		updater.closePriorityUpdates()
	}
}

func (s *responseMessageStream[T]) supersedeRequests(filters []SupersedeFilter) {
	if superseder, ok := s.inner.(requestSuperseder); ok {
		superseder.supersedeRequests(filters)
	}
}

func (s *responseMessageStream[T]) loadPhase() responsePhase {
	return responsePhase(s.phase.Load())
}

// Recv returns the next message. Once the stream ended it returns the same
// result every time: io.EOF after a clean end or a local Close, the failure
// after a failed call.
func (s *responseMessageStream[T]) Recv() (T, error) {
	message, _, err := s.recv()
	return message, err
}

// RecvTimed is Recv that also returns how the message arrived.
func (s *responseMessageStream[T]) RecvTimed() (T, MessageTiming, error) {
	message, arrived, err := s.recv()
	return message, arrived.timing(), err
}

// recv returns the next message and its arrival, as Recv describes.
func (s *responseMessageStream[T]) recv() (T, arrival, error) {
	var zero T
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.loadPhase() == phaseEnded {
		return zero, arrival{}, s.endedError()
	}

	for {
		frame, err := s.nextFrame()
		if err != nil {
			return zero, arrival{}, err
		}

		switch frame.kind {
		case frameTypeHeaders:
			continue
		case frameTypeMessage:
			if len(frame.body) > s.config.maxResponseSize {
				return zero, arrival{}, s.abort(&FrameTooLargeError{Len: len(frame.body), Max: s.config.maxResponseSize})
			}

			message, err := invokeResponseFactory(s.newMessage)
			if err != nil {
				return zero, arrival{}, s.abort(err)
			}
			if err := unmarshalMessage(frame.body, message); err != nil {
				return zero, arrival{}, s.abort(newResponseStreamFailure(
					"malformed_protobuf",
					Internal("failed to decode response: "+err.Error()),
					err,
				))
			}

			return message, frame.arrival, nil
		case frameTypeStatus:
			return zero, arrival{}, s.finishWithStatus(frame.status)
		default:
			return zero, arrival{}, s.abort(newResponseStreamFailure(
				"unsupported_frame_kind",
				Internal(fmt.Sprintf("response stream contained %s", frame.kind)),
				nil,
			))
		}
	}
}

// finishWithStatus completes the stream with its terminal status. The
// transport must end right after it; frames of unknown type are skipped
// before that. The caller holds readMu.
func (s *responseMessageStream[T]) finishWithStatus(status *Status) error {
	if err := validateMetadata(status.Metadata); err != nil {
		return s.abort(newResponseStreamFailure(
			"invalid_metadata",
			Internal("invalid response metadata: "+err.Error()),
			err,
		))
	}
	if err := s.awaitEnd(status); err != nil {
		return err
	}

	_, trailingErr := recvClientFrame(s.ctx, s.inner)
	if trailingErr == nil {
		return s.abort(newResponseStreamFailure(
			"trailing_frame",
			Internal("response stream contained data after final status"),
			nil,
		))
	}
	cleanEnd := errors.Is(trailingErr, io.EOF)
	if !cleanEnd && s.ctx.Err() == nil {
		return s.abort(newResponseStreamFailure(
			"trailing_frame",
			Internal("response stream did not end cleanly after final status"),
			trailingErr,
		))
	}

	// The server's status decides the outcome whether the stream ended or the
	// call's own deadline, cancellation or Close cut the wait short.
	outcome, ended := s.end(statusOutcome(status))
	if ended {
		closeErr := s.finish()
		if cleanEnd && closeErr != nil && status.IsOK() {
			return closeErr
		}
	}
	return outcome.err
}

// Headers returns the response headers, reading ahead to the first response
// frame if it has not arrived yet. A message or status read this way is kept
// for Recv. If the call failed or was closed before its first frame, Headers
// returns the failure, which Recv returns as well.
func (s *responseMessageStream[T]) Headers() (Metadata, error) {
	for {
		if headers, resolved, err := s.resolvedHeaders(); resolved {
			return headers, err
		}
		if !s.readMu.TryLock() {
			// Recv is waiting for a frame. It records the headers when they
			// arrive, so Headers does not have to wait for a message.
			<-s.readySignal()
			continue
		}
		s.readAhead()
	}
}

// readAhead reads the first response frame for Headers. The caller holds
// readMu; readAhead releases it. Whether the read worked, the headers are
// resolved afterwards: it either settled them or ended the stream.
func (s *responseMessageStream[T]) readAhead() {
	defer s.readMu.Unlock()
	if s.loadPhase() != phaseAwaitingFirst {
		return
	}
	frame, err := s.readFrame()
	if err == nil && frame.kind != frameTypeHeaders {
		s.pending = &frame
	}
}

// readySignal returns a channel that is closed once the headers are known.
func (s *responseMessageStream[T]) readySignal() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready == nil {
		s.ready = make(chan struct{})
		if s.loadPhase() != phaseAwaitingFirst {
			close(s.ready)
		}
	}
	return s.ready
}

// signalReadyLocked wakes the Headers calls that wait for the headers. The
// caller holds mu.
func (s *responseMessageStream[T]) signalReadyLocked() {
	if s.ready == nil {
		return
	}
	select {
	case <-s.ready:
	default:
		close(s.ready)
	}
}

// resolvedHeaders reports whether the headers are known, either because the
// first frame arrived, which gives the headers or none, or because the stream
// ended without one, which gives the reason.
func (s *responseMessageStream[T]) resolvedHeaders() (Metadata, bool, error) {
	if s.loadPhase() == phaseAwaitingFirst {
		return nil, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headersErr != nil {
		return nil, true, s.headersErr
	}
	return cloneMetadata(s.headers), true, nil
}

// nextFrame returns the frame to process next: one Headers read ahead, or the
// next frame of the transport. The caller holds readMu.
func (s *responseMessageStream[T]) nextFrame() (responseFrame, error) {
	if s.pending != nil {
		frame := *s.pending
		s.pending = nil
		return frame, nil
	}
	return s.readFrame()
}

// readFrame receives the next frame from the transport. It validates and
// records HEADERS, and fails the stream when HEADERS comes second or after
// another frame. On failure the stream has ended and the returned error is the
// one to report. The caller holds readMu.
func (s *responseMessageStream[T]) readFrame() (responseFrame, error) {
	frame, err := recvClientFrame(s.ctx, s.inner)
	if err != nil {
		switch {
		case errors.Is(err, io.EOF):
			err = newResponseStreamFailure(
				"missing_terminal_status",
				Internal("response stream ended before final status"),
				err,
			)
		default:
			if _, ok := errors.AsType[*frameDecodeError](err); ok {
				err = newResponseStreamFailure(
					"malformed_protobuf",
					Internal("failed to decode response frame: "+err.Error()),
					err,
				)
			}
		}
		// A stream closed locally has ended already, as io.EOF, and abort
		// reports that instead of the error the close caused.
		return responseFrame{}, s.abort(err)
	}

	first := s.loadPhase() == phaseAwaitingFirst
	if frame.kind == frameTypeHeaders {
		if !first {
			return responseFrame{}, s.abort(newResponseStreamFailure(
				"unexpected_headers",
				Internal("response stream contained HEADERS after another frame"),
				nil,
			))
		}
		if err := validateMetadata(frame.headers); err != nil {
			return responseFrame{}, s.abort(newResponseStreamFailure(
				"invalid_metadata",
				Internal("invalid response headers: "+err.Error()),
				err,
			))
		}
	}
	if first {
		if err := s.settleHeaders(frame); err != nil {
			return responseFrame{}, err
		}
	}
	return frame, nil
}

// settleHeaders moves the stream out of phaseAwaitingFirst because frame, its
// first, arrived, and records its headers. It returns the error to report if
// the stream ended meanwhile.
func (s *responseMessageStream[T]) settleHeaders(frame responseFrame) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadPhase() == phaseEnded {
		return s.outcome.err
	}
	if frame.kind == frameTypeHeaders {
		s.headers = frame.headers
	}
	s.phase.Store(uint32(phaseStreaming))
	s.signalReadyLocked()
	return nil
}

// awaitEnd moves the stream to phaseAwaitingEnd because status arrived. It
// returns the error to report if the stream ended meanwhile.
func (s *responseMessageStream[T]) awaitEnd(status *Status) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.loadPhase() == phaseEnded {
		return s.outcome.err
	}
	s.status = status
	s.phase.Store(uint32(phaseAwaitingEnd))
	return nil
}

// endedError is the error the ended stream reports.
func (s *responseMessageStream[T]) endedError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outcome.err
}

// end ends the stream with outcome unless it has ended already. It returns the
// outcome that stands and whether this call ended the stream, which makes it
// the one to tear it down.
func (s *responseMessageStream[T]) end(outcome responseOutcome) (responseOutcome, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.endLocked(outcome)
}

func (s *responseMessageStream[T]) endLocked(outcome responseOutcome) (responseOutcome, bool) {
	switch s.loadPhase() {
	case phaseEnded:
		return s.outcome, false
	case phaseAwaitingFirst:
		s.headersErr = outcome.headersError()
	}
	s.outcome = outcome
	s.phase.Store(uint32(phaseEnded))
	s.signalReadyLocked()
	return outcome, true
}

// abort ends the stream with failure and tears it down, then returns the error
// to report: failure, or the outcome that stood already, for instance because
// Close ended the stream first. The caller discards the cleanup error because
// it reports a more specific one.
func (s *responseMessageStream[T]) abort(failure error) error {
	outcome, ended := s.end(responseOutcome{err: failure})
	if ended {
		_ = s.finish()
	}
	return outcome.err
}

func (s *responseMessageStream[T]) TerminalStatus() (*Status, bool) {
	status := s.terminalStatus()
	if status == nil {
		return nil, false
	}

	return cloneStatus(status), true
}

// terminalStatus returns the terminal status itself, which the caller must not
// change or keep, or nil if the stream has none yet.
func (s *responseMessageStream[T]) terminalStatus() *Status {
	if s.loadPhase() != phaseEnded {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outcome.status
}

// finish tears the transport down once, and returns the error of that, once.
func (s *responseMessageStream[T]) finish() error {
	s.finishOnce.Do(func() {
		s.cancel()
		err := closeMessageStream(s.inner)

		s.mu.Lock()
		s.closeErr = err
		s.mu.Unlock()
	})

	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.closeErr
	s.closeErr = nil
	return err
}

// Close ends the stream. A Recv blocked on it returns the outcome of the
// stream: io.EOF, or the received status if Close finds the stream waiting for
// its end after the STATUS.
func (s *responseMessageStream[T]) Close() error {
	s.mu.Lock()
	if s.loadPhase() == phaseAwaitingEnd {
		s.endLocked(statusOutcome(s.status))
	} else {
		s.endLocked(responseOutcome{err: io.EOF, closedLocally: true})
	}
	s.mu.Unlock()
	return s.finish()
}

// recvClientFrame receives the next response frame, ending early with a
// status when ctx is cancelled or its deadline passes.
func recvClientFrame(ctx context.Context, stream frameStream) (responseFrame, error) {
	return recvWithContext(ctx, stream)
}

// recvWithContext receives from stream so that ctx cancellation and its
// deadline interrupt it. Streams that support read deadlines or cancel reads
// on context avoid the helper goroutine.
func recvWithContext[T any](ctx context.Context, stream MessageStream[T]) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, statusFromContextError(err)
	}
	deadline, hasDeadline := ctx.Deadline()
	if deadlineStream, ok := stream.(readDeadlineStream); ok && (hasDeadline || streamContextCancelsRecv(stream)) {
		// A stream that cancels a pending read when ctx ends also covers the
		// deadline, without a timer in the transport.
		if hasDeadline && !streamContextCancelsRecv(stream) {
			_ = deadlineStream.SetReadDeadline(deadline)
			defer func() { _ = deadlineStream.SetReadDeadline(time.Time{}) }()
		}

		value, err := stream.Recv()
		if err != nil {
			if deadlineErr := readDeadlineError(ctx, hasDeadline, err); deadlineErr != nil {
				return zero, deadlineErr
			}
		}

		return value, err
	}
	if isNonBlockingStream(stream) || streamContextCancelsRecv(stream) {
		value, err := stream.Recv()
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return zero, statusFromContextError(ctxErr)
			}
		}

		return value, err
	}

	type recvResult struct {
		value T
		err   error
	}

	results := make(chan recvResult, 1)
	go func() {
		value, err := stream.Recv()
		results <- recvResult{value: value, err: err}
	}()

	select {
	case result := <-results:
		if result.err != nil {
			if err := ctx.Err(); err != nil {
				return zero, statusFromContextError(err)
			}
		}

		return result.value, result.err
	case <-ctx.Done():
		return zero, statusFromContextError(ctx.Err())
	}
}

func readDeadlineError(ctx context.Context, hasDeadline bool, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return statusFromContextError(ctxErr)
	}
	if hasDeadline && isTimeoutError(err) {
		return statusFromContextError(context.DeadlineExceeded)
	}
	return nil
}

// readSingleResponse drains the response of a unary or client-streaming call
// and returns its only message. It stores the response headers and trailing
// metadata where the call options asked for them. The whole stream is read
// first so a server-reported failure takes precedence over a cardinality error.
func readSingleResponse[Res ProtoMessage](responses *responseMessageStream[Res]) (Res, error) {
	var first, zero Res
	responseCount := 0
	for {
		response, err := responses.Recv()
		if err == nil {
			responseCount++
			if responseCount == 1 {
				first = response
			}
			continue
		}
		if !errors.Is(err, io.EOF) {
			return zero, err
		}
		break
	}

	status := responses.terminalStatus()
	if status == nil {
		return zero, Internal("response stream ended before final status")
	}
	if responseCount != 1 {
		return zero, newResponseStreamFailure(
			"response_cardinality",
			Internal(fmt.Sprintf("RPC returned %d response messages; expected exactly one", responseCount)),
			nil,
		)
	}
	if dst := responses.config.responseHeaders; dst != nil {
		headers, err := responses.Headers()
		if err != nil {
			return zero, err
		}
		*dst = headers
	}
	if dst := responses.config.responseMetadata; dst != nil {
		*dst = cloneMetadata(status.Metadata)
	}
	return first, nil
}
