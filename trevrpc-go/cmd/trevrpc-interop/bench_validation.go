package main

import (
	"context"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// benchValidation is what one --validation value calls: the paths of the
// ValidationBench methods whose request type carries its rules, and the
// operations that send that type, as --client-validation on does so that
// the client's validator finds its rules.
type benchValidation struct {
	unary        string
	clientStream string
	// checkedUnary and checkedClientStream build a worker's operation with the
	// request type of the rule set instead of BenchRequest.
	checkedUnary        operationBuilder
	checkedClientStream operationBuilder
}

// operationBuilder builds the operation of one worker of a validation
// scenario.
type operationBuilder func(clients benchClients, config benchConfig, payload benchPayload) benchOperation

// benchValidations are the --validation values: which rules the request type
// of the methods they call carries.
var benchValidations = map[string]benchValidation{
	"none": {
		interoppb.ValidationBench_Unary_FullMethodName, interoppb.ValidationBench_ClientStream_FullMethodName,
		validationUnary(interoppb.ValidationBench_Unary_FullMethodName, newBenchRequest),
		validationClientStream(interoppb.ValidationBench_ClientStream_FullMethodName, newBenchRequest),
	},
	"standard": {
		interoppb.ValidationBench_StandardUnary_FullMethodName, interoppb.ValidationBench_StandardClientStream_FullMethodName,
		validationUnary(interoppb.ValidationBench_StandardUnary_FullMethodName, newStandardBenchRequest),
		validationClientStream(interoppb.ValidationBench_StandardClientStream_FullMethodName, newStandardBenchRequest),
	},
	"cel": {
		interoppb.ValidationBench_CelUnary_FullMethodName, interoppb.ValidationBench_CelClientStream_FullMethodName,
		validationUnary(interoppb.ValidationBench_CelUnary_FullMethodName, newCelBenchRequest),
		validationClientStream(interoppb.ValidationBench_CelClientStream_FullMethodName, newCelBenchRequest),
	},
}

// unaryOperation returns the operation of a validation-unary worker. Without
// --client-validation every rule set sends a BenchRequest, whose encoding is
// the other types', so that only the server's work differs between them.
func (v benchValidation) unaryOperation(clients benchClients, config benchConfig, payload benchPayload) benchOperation {
	if config.clientValidation == "on" {
		return v.checkedUnary(clients, config, payload)
	}
	return validationUnary(v.unary, newBenchRequest)(clients, config, payload)
}

// clientStreamOperation is unaryOperation for validation-client-stream.
func (v benchValidation) clientStreamOperation(clients benchClients, config benchConfig, payload benchPayload) benchOperation {
	if config.clientValidation == "on" {
		return v.checkedClientStream(clients, config, payload)
	}
	return validationClientStream(v.clientStream, newBenchRequest)(clients, config, payload)
}

// validationUnary returns the builder of the operations that call the unary
// ValidationBench method at path with the requests that request builds.
func validationUnary[Req trevrpc.ProtoMessage](path string, request func(message string) Req) operationBuilder {
	return func(clients benchClients, config benchConfig, payload benchPayload) benchOperation {
		call := func(ctx context.Context, request Req, options ...trevrpc.CallOption) (*interoppb.EchoResponse, error) {
			return trevrpc.Unary(ctx, clients.channel, path, request, newEchoResponse, options...)
		}
		return &unaryOperation[Req]{call: call, request: request, options: config.callOptions(), payload: payload}
	}
}

// validationClientStream is validationUnary for a ClientStream method.
func validationClientStream[Req trevrpc.ProtoMessage](path string, request func(message string) Req) operationBuilder {
	return func(clients benchClients, config benchConfig, payload benchPayload) benchOperation {
		open := func(ctx context.Context, options ...trevrpc.CallOption) (trevrpc.ClientStreamingCall[Req, *interoppb.EchoResponse], error) {
			return trevrpc.ClientStreaming[Req](ctx, clients.channel, path, newEchoResponse, options...)
		}
		return &clientStreamOperation[Req]{open: open, request: request, options: config.callOptions(), payload: payload, count: config.messages}
	}
}

// benchRequestFields are the values of the requests the validation scenarios
// send: values that keep every rule of StandardBenchRequest and
// CelBenchRequest, and the payload in message. The Rust and Android clients
// send the same values.
type benchRequestFields struct {
	requestID, email, region string
	quantity                 uint32
	tags                     []string
	startMS, endMS           int64
	message                  string
}

func newBenchRequestFields(message string) benchRequestFields {
	return benchRequestFields{
		requestID: "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20",
		email:     "alice@example.com",
		region:    "eu-west-1",
		quantity:  3,
		tags:      []string{"checkout", "mobile", "beta"},
		startMS:   1_790_000_000_000,
		endMS:     1_790_000_060_000,
		message:   message,
	}
}

// newBenchRequest returns the request the validation scenarios send. The two
// types with rules, which --client-validation sends, have the same fields and
// encoding.
func newBenchRequest(message string) *interoppb.BenchRequest {
	f := newBenchRequestFields(message)
	return &interoppb.BenchRequest{RequestId: f.requestID, Email: f.email, Region: f.region, Quantity: f.quantity, Tags: f.tags, StartMs: f.startMS, EndMs: f.endMS, Message: f.message}
}

// newStandardBenchRequest is newBenchRequest as a StandardBenchRequest.
func newStandardBenchRequest(message string) *interoppb.StandardBenchRequest {
	f := newBenchRequestFields(message)
	return &interoppb.StandardBenchRequest{RequestId: f.requestID, Email: f.email, Region: f.region, Quantity: f.quantity, Tags: f.tags, StartMs: f.startMS, EndMs: f.endMS, Message: f.message}
}

// newCelBenchRequest is newBenchRequest as a CelBenchRequest.
func newCelBenchRequest(message string) *interoppb.CelBenchRequest {
	f := newBenchRequestFields(message)
	return &interoppb.CelBenchRequest{RequestId: f.requestID, Email: f.email, Region: f.region, Quantity: f.quantity, Tags: f.tags, StartMs: f.startMS, EndMs: f.endMS, Message: f.message}
}
