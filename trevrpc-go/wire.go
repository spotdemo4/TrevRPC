package trevrpc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	// ALPN is the QUIC application protocol negotiated by TrevRPC peers.
	ALPN = "trevrpc/1"
	// QMuxALPN identifies TrevRPC over QMux (draft-ietf-quic-qmux-02). It is the
	// TLS application protocol of QMux over TLS and the WebSocket subprotocol of
	// QMux over WebSocket.
	QMuxALPN = "qmux-02.trevrpc-1"

	// maxMetadataEntries is the maximum number of metadata entries per message.
	maxMetadataEntries = 64
	// maxMetadataKeyLen is the maximum metadata key length in bytes.
	maxMetadataKeyLen = 128
	// maxMetadataValueLen is the maximum metadata value length in bytes.
	maxMetadataValueLen = 8 * 1024
	// maxMetadataTotalSize is the maximum combined metadata key and value size in bytes.
	maxMetadataTotalSize = 64 * 1024

	// reservedMetadataPrefix is reserved for runtime-owned metadata keys.
	reservedMetadataPrefix = "trevrpc-"
)

// Metadata stores request or response metadata as byte values.
//
// Keys are non-empty lowercase ASCII (letters, digits, '.', '_' and '-') of at
// most 128 bytes and must not start with the reserved prefix "trevrpc-";
// NormalizeMetadataKey lowercases a key. A message carries at most 64 entries,
// each value is at most 8 KiB, and keys and values total at most 64 KiB.
type Metadata map[string][]byte

// Clone returns a copy of m that shares nothing with it, never nil.
func (m Metadata) Clone() Metadata {
	return cloneMetadata(m)
}

// RPCKind identifies the shape of an RPC.
type RPCKind int32

const (
	// RPCKindUnary is a single request and a single response.
	RPCKindUnary RPCKind = 0
	// RPCKindClientStreaming is a request stream and a single response.
	RPCKindClientStreaming RPCKind = 1
	// RPCKindServerStreaming is a single request and a response stream.
	RPCKindServerStreaming RPCKind = 2
	// RPCKindBidirectionalStreaming is a request stream and a response stream.
	RPCKindBidirectionalStreaming RPCKind = 3
)

// String returns the kind's name, such as "server_streaming".
func (k RPCKind) String() string {
	switch k {
	case RPCKindUnary:
		return "unary"
	case RPCKindClientStreaming:
		return "client_streaming"
	case RPCKindServerStreaming:
		return "server_streaming"
	case RPCKindBidirectionalStreaming:
		return "bidirectional_streaming"
	default:
		return "RPCKind(" + strconv.Itoa(int(k)) + ")"
	}
}

// wireRequest is the payload of a REQUEST frame.
type wireRequest struct {
	// Method is the method path "/package.Service/Method".
	Method       string   `protobuf:"bytes,1,opt,name=method,proto3" json:"method,omitempty"`
	Metadata     Metadata `protobuf:"bytes,2,rep,name=metadata,proto3" json:"metadata,omitempty" protobuf_key:"bytes,1,opt,name=key,proto3" protobuf_val:"bytes,2,opt,name=value,proto3"`
	Kind         RPCKind  `protobuf:"varint,3,opt,name=kind,proto3,enum=trevrpc.RpcKind" json:"kind,omitempty"`
	TimeoutNanos uint64   `protobuf:"varint,4,opt,name=timeout_nanos,json=timeoutNanos,proto3" json:"timeout_nanos,omitempty"`
	// DatagramFlow is the datagram flow ID of the call (field 5), or zero for
	// a call without one.
	DatagramFlow uint64 `protobuf:"varint,5,opt,name=datagram_flow,json=datagramFlow,proto3" json:"datagram_flow,omitempty"`
	// AcceptDictionaries lists the dictionaries the client accepts on the
	// call's response messages (field 6).
	AcceptDictionaries []uint32 `protobuf:"varint,6,rep,packed,name=accept_dictionaries,json=acceptDictionaries,proto3" json:"accept_dictionaries,omitempty"`
	// DictionaryQuery asks the server which of these dictionaries it holds
	// (field 7).
	DictionaryQuery []*dictionaryInfo `protobuf:"bytes,7,rep,name=dictionary_query,json=dictionaryQuery,proto3" json:"dictionary_query,omitempty"`
	// StreamCompression says whether the client takes part in stream
	// compression (field 8).
	StreamCompression streamCompressionMode `protobuf:"varint,8,opt,name=stream_compression,json=streamCompression,proto3,enum=trevrpc.StreamCompression" json:"stream_compression,omitempty"`
	// ConnectionMetadata offers the connection's metadata set, or refers to
	// one the server confirmed (field 9); see connection_metadata.go.
	ConnectionMetadata *connectionMetadataInfo `protobuf:"bytes,9,opt,name=connection_metadata,json=connectionMetadata,proto3" json:"connection_metadata,omitempty"`
	// Priority is how the client ranks the call against its other calls
	// (field 10), or nil for the default; see priority.go.
	Priority *wirePriority `protobuf:"bytes,10,opt,name=priority,proto3" json:"priority,omitempty"`
	// MessageStreams says the client takes part in message streams on the
	// call's flow (field 11).
	MessageStreams bool `protobuf:"varint,11,opt,name=message_streams,json=messageStreams,proto3" json:"message_streams,omitempty"`
	// FieldCompression says the client implements field compression: it
	// decodes FIELD_MESSAGE frames on the response stream, and
	// ZSTD_FIELD_MESSAGE frames when it also offers stream compression, and
	// would send them once answered (field 12).
	FieldCompression bool `protobuf:"varint,12,opt,name=field_compression,json=fieldCompression,proto3" json:"field_compression,omitempty"`

	// The fields below are not on the wire.
	//
	// delivery is what the client asks for; the connection generation that
	// carries the call decides whether it gets a flow.
	delivery MethodDelivery
	// flow is the server's registration of DatagramFlow on the connection, or
	// nil for a call without datagrams.
	flow *datagramFlow
	// responseType is the full name of the response message type, which picks
	// the dictionary the client accepts; empty when it is not known.
	responseType protoreflect.FullName
	// method is the descriptor of the registered method the call names, on the
	// server; nil for an unknown method and for a route registered without
	// a descriptor.
	methodDescriptor protoreflect.MethodDescriptor
	// compression is the server's negotiation result for the call.
	compression *callCompression
	// streamCompression is the directions the client may stream-compress.
	streamCompression StreamCompression
	// plainCompression is the directions the client may compress without a
	// dictionary.
	plainCompression PlainCompression
	// timeMessages says the client records how the call's response messages
	// arrive; see WithMessageTiming.
	timeMessages bool
	// priorityUpdates says a server-streaming call holds its request side
	// open for priority updates; see WithPriorityUpdates.
	priorityUpdates bool
	// earlyData says, on the client, that it may send the call as 0-RTT early
	// data (see WithEarlyData), and on the server, that the call runs from
	// early data, before the handshake of its connection completed (see
	// HandlerContext.EarlyData).
	earlyData bool
	// plainRequests counts the request messages that arrived compressed
	// without a dictionary, on the server.
	plainRequests *atomic.Int64
	// streams is the server's stream compression of the call, nil without.
	streams *serverStreams
	// connectionMetadataConfirmed is the connection metadata set the server
	// stored from this call's offer, which its ANSWER confirms; zero for
	// none.
	connectionMetadataConfirmed uint32
	// peer is the client of the call's connection or session, on the
	// server; the zero callPeer when it is not known.
	peer callPeer
	// intercepted holds the finish functions of the call's interceptors, nil
	// on a server without interceptors.
	intercepted *interceptedCall
	// serveCtx is the context passed to Listener.Serve, whose values the
	// call's context carries; nil for a call served otherwise.
	serveCtx context.Context
	// priorityStream is the transport stream that carries the call's
	// response, on the server; nil where the transport has no stream
	// priorities.
	priorityStream rfc9218Stream
}

// answer returns the call's ANSWER, and whether it has one: the answer to the
// dictionary query, the connection metadata set the call offered and the
// server stored, whether the server decodes stream-compressed and
// field-compressed requests, and whether it accepts request message streams.
func (m *wireRequest) answer() (wireAnswer, bool) {
	var answer wireAnswer
	answered := false
	if compression := m.compression; compression != nil && compression.answered {
		answer.Dictionaries, answered = compression.answer, true
	}
	if m.connectionMetadataConfirmed != 0 {
		answer.ConnectionMetadata, answered = m.connectionMetadataConfirmed, true
	}
	if m.streams.decodesRequests() {
		answer.StreamCompression, answered = true, true
	}
	if m.streams.decodesFieldRequests() {
		answer.FieldCompression, answered = true, true
	}
	if m.flow.receivesMessageStreams() {
		answer.MessageStreams, answered = true, true
	}
	return answer, answered
}

// splitMethodPath splits a method path "/service/method" into its parts, which
// are substrings of path. A path is well-formed when it has exactly two
// slashes, the first at index 0, and both parts are non-empty.
func splitMethodPath(path string) (service, method string, ok bool) {
	if path == "" || path[0] != '/' {
		return "", "", false
	}
	rest := path[1:]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 || strings.IndexByte(rest[slash+1:], '/') >= 0 {
		return "", "", false
	}
	return rest[:slash], rest[slash+1:], true
}

// serviceAndMethod returns the service and method parts of the request's
// method path, or empty strings when the path is malformed.
func (m *wireRequest) serviceAndMethod() (service, method string) {
	service, method, _ = splitMethodPath(m.Method)
	return service, method
}

// Reset clears the request for protobuf compatibility.
func (m *wireRequest) Reset() { *m = wireRequest{} }

// String returns the request as a debug string for protobuf compatibility.
func (m *wireRequest) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wireRequest as a protobuf message.
func (*wireRequest) ProtoMessage() {}

// validateProtocol validates the request method path and RPC kind.
func (m *wireRequest) validateProtocol() error {
	if _, _, ok := splitMethodPath(m.Method); !ok {
		return InvalidArgument("malformed RPC method path; expected /<service>/<method>")
	}

	if !m.Kind.isValid() {
		return InvalidArgument(fmt.Sprintf("unsupported TrevRPC RPC kind %d", m.Kind))
	}

	if m.StreamCompression < streamCompressionNone || m.StreamCompression > streamCompressionOptimistic {
		return InvalidArgument(fmt.Sprintf("unsupported TrevRPC stream compression %d", m.StreamCompression))
	}

	return nil
}

// isValid reports whether k is a supported RPC kind.
func (k RPCKind) isValid() bool {
	switch k {
	case RPCKindUnary, RPCKindClientStreaming, RPCKindServerStreaming, RPCKindBidirectionalStreaming:
		return true
	default:
		return false
	}
}

// streamCompressionMode is the request's stream_compression: whether the
// client takes part in stream compression, and whether it does so
// optimistically.
type streamCompressionMode int32

const (
	// streamCompressionNone: the client neither decodes nor sends
	// stream-compressed messages.
	streamCompressionNone streamCompressionMode = 0
	// streamCompressionEnabled: the client decodes stream-compressed
	// responses, and sends stream-compressed requests once answered.
	streamCompressionEnabled streamCompressionMode = 1
	// streamCompressionOptimistic: as streamCompressionEnabled, and the client
	// already sends them, before the server's answer.
	streamCompressionOptimistic streamCompressionMode = 2
)

// rpcKind returns the request RPC kind, defaulting to unary for invalid values.
func (m *wireRequest) rpcKind() RPCKind {
	if m.Kind.isValid() {
		return m.Kind
	}

	return RPCKindUnary
}

// wireHeaders is the payload of a HEADERS frame: the response header
// metadata.
type wireHeaders struct {
	Metadata Metadata `protobuf:"bytes,1,rep,name=metadata,proto3" json:"metadata,omitempty" protobuf_key:"bytes,1,opt,name=key,proto3" protobuf_val:"bytes,2,opt,name=value,proto3"`
}

// Reset clears the headers for protobuf compatibility.
func (m *wireHeaders) Reset() { *m = wireHeaders{} }

// String returns the headers as a debug string for protobuf compatibility.
func (m *wireHeaders) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wireHeaders as a protobuf message.
func (*wireHeaders) ProtoMessage() {}

// wireAnswer is the payload of an ANSWER frame: the server's answer to the
// negotiation fields of the REQUEST. A field it leaves out means no, or none.
type wireAnswer struct {
	// Dictionaries answers the request's DictionaryQuery (field 1).
	Dictionaries []*dictionaryInfo `protobuf:"bytes,1,rep,name=dictionaries,proto3" json:"dictionaries,omitempty"`
	// StreamCompression says the server decodes the call's stream-compressed
	// requests (field 2).
	StreamCompression bool `protobuf:"varint,2,opt,name=stream_compression,json=streamCompression,proto3" json:"stream_compression,omitempty"`
	// ConnectionMetadata confirms that the server stored the connection
	// metadata set the request offered (field 3).
	ConnectionMetadata uint32 `protobuf:"varint,3,opt,name=connection_metadata,json=connectionMetadata,proto3" json:"connection_metadata,omitempty"`
	// MessageStreams says the server accepts the call's request message
	// streams (field 4).
	MessageStreams bool `protobuf:"varint,4,opt,name=message_streams,json=messageStreams,proto3" json:"message_streams,omitempty"`
	// FieldCompression says the server decodes the call's field-compressed
	// requests: FIELD_MESSAGE frames, and ZSTD_FIELD_MESSAGE frames when it
	// also answers StreamCompression (field 5).
	FieldCompression bool `protobuf:"varint,5,opt,name=field_compression,json=fieldCompression,proto3" json:"field_compression,omitempty"`
}

// Reset clears the answer for protobuf compatibility.
func (m *wireAnswer) Reset() { *m = wireAnswer{} }

// String returns the answer as a debug string for protobuf compatibility.
func (m *wireAnswer) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wireAnswer as a protobuf message.
func (*wireAnswer) ProtoMessage() {}

// dictionaryInfo identifies a compression dictionary in the negotiation
// fields: its Dictionary_ID and its fingerprint, the first 8 bytes of its
// SHA-256 digest.
type dictionaryInfo struct {
	ID          uint32 `protobuf:"varint,1,opt,name=id,proto3" json:"id,omitempty"`
	Fingerprint []byte `protobuf:"bytes,2,opt,name=fingerprint,proto3" json:"fingerprint,omitempty"`
}

// Reset clears the dictionary for protobuf compatibility.
func (m *dictionaryInfo) Reset() { *m = dictionaryInfo{} }

// String returns the dictionary as a debug string for protobuf compatibility.
func (m *dictionaryInfo) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks dictionaryInfo as a protobuf message.
func (*dictionaryInfo) ProtoMessage() {}

// connectionMetadataInfo is a request's connection metadata: with Metadata,
// an offer of the connection's set ID; without, a reference to the set ID the
// server confirmed.
type connectionMetadataInfo struct {
	ID       uint32   `protobuf:"varint,1,opt,name=id,proto3" json:"id,omitempty"`
	Metadata Metadata `protobuf:"bytes,2,rep,name=metadata,proto3" json:"metadata,omitempty" protobuf_key:"bytes,1,opt,name=key,proto3" protobuf_val:"bytes,2,opt,name=value,proto3"`
}

// Reset clears the info for protobuf compatibility.
func (m *connectionMetadataInfo) Reset() { *m = connectionMetadataInfo{} }

// String returns the info as a debug string for protobuf compatibility.
func (m *connectionMetadataInfo) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks connectionMetadataInfo as a protobuf message.
func (*connectionMetadataInfo) ProtoMessage() {}

// wirePriority is RpcPriority. Its fields are pointers, which makes the
// protobuf runtime keep their presence: an absent urgency means 3.
type wirePriority struct {
	Urgency     *uint32 `protobuf:"varint,1,opt,name=urgency" json:"urgency,omitempty"`
	Incremental *bool   `protobuf:"varint,2,opt,name=incremental" json:"incremental,omitempty"`
}

// Reset clears the priority for protobuf compatibility.
func (m *wirePriority) Reset() { *m = wirePriority{} }

// String returns the priority as a debug string for protobuf compatibility.
func (m *wirePriority) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wirePriority as a protobuf message.
func (*wirePriority) ProtoMessage() {}

// wireStatus is the payload of a STATUS frame.
type wireStatus struct {
	Code     uint32   `protobuf:"varint,1,opt,name=code,proto3" json:"code,omitempty"`
	Message  string   `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	Metadata Metadata `protobuf:"bytes,3,rep,name=metadata,proto3" json:"metadata,omitempty" protobuf_key:"bytes,1,opt,name=key,proto3" protobuf_val:"bytes,2,opt,name=value,proto3"`
	// RefusedStreamCompression says the server refused an optimistic call
	// before any application code ran (field 4), so the client may replay it.
	RefusedStreamCompression bool `protobuf:"varint,4,opt,name=refused_stream_compression,json=refusedStreamCompression,proto3" json:"refused_stream_compression,omitempty"`
	// Details are the status details (field 5); see Detail.
	Details []*wireDetail `protobuf:"bytes,5,rep,name=details,proto3" json:"details,omitempty"`
}

// Reset clears the status for protobuf compatibility.
func (m *wireStatus) Reset() { *m = wireStatus{} }

// String returns the status as a debug string for protobuf compatibility.
func (m *wireStatus) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wireStatus as a protobuf message.
func (*wireStatus) ProtoMessage() {}

// wireDetail is one status detail: a message's full name and its encoding.
type wireDetail struct {
	Type  string `protobuf:"bytes,1,opt,name=type,proto3" json:"type,omitempty"`
	Value []byte `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
}

// Reset clears the detail for protobuf compatibility.
func (m *wireDetail) Reset() { *m = wireDetail{} }

// String returns the detail as a debug string for protobuf compatibility.
func (m *wireDetail) String() string { return fmt.Sprintf("%+v", *m) }

// ProtoMessage marks wireDetail as a protobuf message.
func (*wireDetail) ProtoMessage() {}

// NormalizeMetadataKey lowercases a metadata key, as the runtime requires of
// keys in Metadata maps it receives.
func NormalizeMetadataKey(key string) string {
	return strings.ToLower(key)
}

// validateMetadata validates metadata key syntax, value sizes, and total metadata limits.
func validateMetadata(metadata Metadata) error {
	if len(metadata) > maxMetadataEntries {
		return InvalidArgument(fmt.Sprintf("metadata has %d entries, maximum is %d", len(metadata), maxMetadataEntries))
	}

	totalSize := 0
	for key, value := range metadata {
		if err := validateMetadataKey(key); err != nil {
			return err
		}

		if len(value) > maxMetadataValueLen {
			return InvalidArgument(fmt.Sprintf("metadata value %q is %d bytes, maximum is %d", key, len(value), maxMetadataValueLen))
		}

		totalSize += len(key) + len(value)
	}

	if totalSize > maxMetadataTotalSize {
		return InvalidArgument(fmt.Sprintf("metadata is %d bytes, maximum is %d", totalSize, maxMetadataTotalSize))
	}

	return nil
}

func validateMetadataKey(key string) error {
	if key == "" {
		return InvalidArgument("metadata key is empty")
	}

	if len(key) > maxMetadataKeyLen {
		return InvalidArgument(fmt.Sprintf("metadata key %q is %d bytes, maximum is %d", key, len(key), maxMetadataKeyLen))
	}

	if strings.HasPrefix(key, reservedMetadataPrefix) {
		return InvalidArgument(fmt.Sprintf("metadata key %q uses reserved prefix %q", key, reservedMetadataPrefix))
	}

	for i := 0; i < len(key); i++ {
		if !isMetadataKeyByte(key[i]) {
			return InvalidArgument(fmt.Sprintf("metadata key %q must use lowercase ASCII letters, digits, '.', '_' or '-'", key))
		}
	}

	return nil
}

func isMetadataKeyByte(value byte) bool {
	return (value >= 'a' && value <= 'z') || (value >= '0' && value <= '9') || value == '.' || value == '_' || value == '-'
}
