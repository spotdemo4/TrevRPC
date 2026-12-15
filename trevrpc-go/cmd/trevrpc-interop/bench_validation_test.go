package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
	"trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc"
)

// benchValidationSizes are the message sizes of the validation microbenchmarks:
// the load benchmarks' small and large sizes.
var benchValidationSizes = []int{64, 4096}

// asRequestType decodes the encoding of request as the message type of into,
// as a server routing it to the method of that type does.
func asRequestType[T proto.Message](tb testing.TB, request *interoppb.BenchRequest, into T) T {
	tb.Helper()
	encoded, err := proto.Marshal(request)
	if err != nil {
		tb.Fatal(err)
	}
	if err := proto.Unmarshal(encoded, into); err != nil {
		tb.Fatal(err)
	}
	return into
}

// validateFunc returns the protovalidatetrevrpc check of message's type.
func validateFunc(tb testing.TB, message proto.Message) func(proto.Message) error {
	tb.Helper()
	validate, err := protovalidatetrevrpc.New(nil).ValidateFunc(message.ProtoReflect().Descriptor())
	if err != nil || validate == nil {
		tb.Fatalf("ValidateFunc(%T) = check %t, %v; want a check", message, validate != nil, err)
	}
	return validate
}

// TestBenchRequestKeepsEveryRule checks that the request the validation
// scenarios send passes the rules of every ValidationBench request type, that
// BenchRequest has none, and that each CEL rule really runs.
func TestBenchRequestKeepsEveryRule(t *testing.T) {
	request := newBenchRequest("hello")
	for _, message := range []proto.Message{&interoppb.StandardBenchRequest{}, &interoppb.CelBenchRequest{}} {
		if err := validateFunc(t, message)(asRequestType(t, request, message)); err != nil {
			t.Errorf("%T: %v", message, err)
		}
	}
	if validate, err := protovalidatetrevrpc.New(nil).ValidateFunc((&interoppb.BenchRequest{}).ProtoReflect().Descriptor()); validate != nil || err != nil {
		t.Errorf("BenchRequest: ValidateFunc = check %t, %v; want no check", validate != nil, err)
	}

	for _, tc := range []struct {
		rule, field string
		breakIt     func(*interoppb.BenchRequest)
	}{
		{"window.ordered", "", func(r *interoppb.BenchRequest) { r.EndMs = r.StartMs }},
		{"tags.not_region", "", func(r *interoppb.BenchRequest) { r.Tags = append(r.Tags, r.Region) }},
		{"string.email", "email", func(r *interoppb.BenchRequest) { r.Email = "alice" }},
	} {
		broken := newBenchRequest("hello")
		tc.breakIt(broken)
		cel := &interoppb.CelBenchRequest{}
		if err := expectViolation(tc.rule, validateFunc(t, cel)(asRequestType(t, broken, cel)), tc.rule, tc.field); err != nil {
			t.Error(err)
		}
	}
}

// BenchmarkValidateBenchRequest measures protovalidatetrevrpc's check of the
// request the validation scenarios send, against the rules of
// StandardBenchRequest and of CelBenchRequest, which a server runs after it
// decodes the request. BenchmarkDecodeBenchRequest is that decoding, for
// scale.
func BenchmarkValidateBenchRequest(b *testing.B) {
	for _, rules := range []struct {
		name    string
		message proto.Message
	}{
		{"standard", &interoppb.StandardBenchRequest{}},
		{"cel", &interoppb.CelBenchRequest{}},
	} {
		for _, size := range benchValidationSizes {
			b.Run(fmt.Sprintf("rules=%s/size=%d", rules.name, size), func(b *testing.B) {
				message := asRequestType(b, newBenchRequest(strings.Repeat("x", size)), rules.message)
				validate := validateFunc(b, message)
				b.ReportAllocs()
				for b.Loop() {
					if err := validate(message); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkDecodeBenchRequest(b *testing.B) {
	for _, size := range benchValidationSizes {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			encoded, err := proto.Marshal(newBenchRequest(strings.Repeat("x", size)))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))
			for b.Loop() {
				if err := proto.Unmarshal(encoded, &interoppb.StandardBenchRequest{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestBenchRequestTypesEncodeAlike checks that the request types of the rule
// sets, which --client-validation on sends, encode to the bytes of
// BenchRequest, which every client sends without it.
func TestBenchRequestTypesEncodeAlike(t *testing.T) {
	encode := func(message proto.Message) []byte {
		t.Helper()
		encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	want := encode(newBenchRequest("hello"))
	for _, message := range []proto.Message{newStandardBenchRequest("hello"), newCelBenchRequest("hello")} {
		if got := encode(message); string(got) != string(want) {
			t.Errorf("%T encodes to %x, want BenchRequest's %x", message, got, want)
		}
	}
}

// TestBenchRequestValidatorIsOnlyForClientValidation checks that
// --client-validation off dials without a validator, so calls pay nothing.
func TestBenchRequestValidatorIsOnlyForClientValidation(t *testing.T) {
	for clientValidation, want := range map[string]bool{"off": false, "on": true} {
		config := benchConfig{scenario: "validation-unary", clientValidation: clientValidation}
		if got := config.requestValidator() != nil; got != want {
			t.Errorf("--client-validation %s: validator = %t, want %t", clientValidation, got, want)
		}
	}
}

// countingValidationBench is a ValidationBench server that counts the unary
// requests that reach it. It installs no validator, so a request that breaks
// its rules gets through unless the client has refused it.
type countingValidationBench struct {
	validationBenchServer
	unary *atomic.Int64
}

func (s countingValidationBench) Unary(ctx context.Context, request *interoppb.BenchRequest) (*interoppb.EchoResponse, error) {
	s.unary.Add(1)
	return s.validationBenchServer.Unary(ctx, request)
}

func (s countingValidationBench) StandardUnary(ctx context.Context, request *interoppb.StandardBenchRequest) (*interoppb.EchoResponse, error) {
	s.unary.Add(1)
	return s.validationBenchServer.StandardUnary(ctx, request)
}

func (s countingValidationBench) CelUnary(ctx context.Context, request *interoppb.CelBenchRequest) (*interoppb.EchoResponse, error) {
	s.unary.Add(1)
	return s.validationBenchServer.CelUnary(ctx, request)
}

// TestBenchClientValidationChecksRequestsBeforeSending runs the validation
// operations with requests that break the rules of their rule set, against a
// server that does not check them: with --client-validation on they fail with
// InvalidArgument before reaching it, except where the rule set has no rules,
// and with off they get through.
func TestBenchClientValidationChecksRequestsBeforeSending(t *testing.T) {
	certFile, keyFile := writeTestCertificate(t)
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	var reached atomic.Int64
	server := trevrpc.NewServer()
	interoppb.RegisterValidationBenchServer(server, countingValidationBench{unary: &reached})
	listener, err := trevrpc.Listen("127.0.0.1:0", server, trevrpc.ListenOptions{TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan struct{})
	go func() { defer close(served); _ = listener.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-served
		_ = listener.Close()
	})

	// Each rule set's requests break its rules: the standard rule of email,
	// and the CEL rule that tags must not repeat the region. BenchRequest has
	// no rules to break.
	const messages = 3
	type rules struct {
		unary, clientStream operationBuilder
		wantRejected        bool
	}
	brokenEmail := func(message string) *interoppb.StandardBenchRequest {
		request := newStandardBenchRequest(message)
		request.Email = "alice"
		return request
	}
	brokenTags := func(message string) *interoppb.CelBenchRequest {
		request := newCelBenchRequest(message)
		request.Tags = append(request.Tags, request.Region)
		return request
	}
	brokenNone := func(message string) *interoppb.BenchRequest {
		request := newBenchRequest(message)
		request.Email = "alice"
		return request
	}
	for name, tc := range map[string]rules{
		"none": {
			validationUnary(interoppb.ValidationBench_Unary_FullMethodName, brokenNone),
			validationClientStream(interoppb.ValidationBench_ClientStream_FullMethodName, brokenNone), false,
		},
		"standard": {
			validationUnary(interoppb.ValidationBench_StandardUnary_FullMethodName, brokenEmail),
			validationClientStream(interoppb.ValidationBench_StandardClientStream_FullMethodName, brokenEmail), true,
		},
		"cel": {
			validationUnary(interoppb.ValidationBench_CelUnary_FullMethodName, brokenTags),
			validationClientStream(interoppb.ValidationBench_CelClientStream_FullMethodName, brokenTags), true,
		},
	} {
		for _, clientValidation := range []string{"off", "on"} {
			t.Run(name+"/client-"+clientValidation, func(t *testing.T) {
				config := benchConfig{
					connectionConfig: connectionConfig{addr: listener.Addr().String(), caFile: certFile, serverName: "localhost", transport: "quic"},
					scenario:         "validation-unary",
					validation:       name,
					clientValidation: clientValidation,
					size:             16,
					messages:         messages,
				}
				channel, err := config.dial(ctx, trevrpc.DialOptions{Validator: config.requestValidator()})
				if err != nil {
					t.Fatal(err)
				}
				defer closeQuietly(channel)
				clients := benchClients{channel: channel}
				rejected := clientValidation == "on" && tc.wantRejected
				for kind, build := range map[string]operationBuilder{"unary": tc.unary, "client-stream": tc.clientStream} {
					before := reached.Load()
					operation := build(clients, config, newBenchPayload("repeat", config.size, 0))
					_, err := operation.run(ctx, newBenchMoments(new(benchWorker), time.Now))
					operation.close()
					switch {
					case rejected && trevrpc.StatusFromError(err).Code != trevrpc.CodeInvalidArgument:
						t.Errorf("%s: err = %v, want InvalidArgument from the client", kind, err)
					case !rejected && err != nil:
						t.Errorf("%s: %v, want the request to reach the server", kind, err)
					}
					if got := reached.Load() - before; kind == "unary" && (got == 1) == rejected {
						t.Errorf("unary: %d requests reached the server, rejected on the client = %t", got, rejected)
					}
				}
			})
		}
	}
}
