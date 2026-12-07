package main

import (
	"context"
	"errors"
	"io"
	"testing"

	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// echoRequests is a request stream that yields its requests, then io.EOF.
type echoRequests []*interoppb.EchoRequest

func (r *echoRequests) Recv() (*interoppb.EchoRequest, error) {
	if len(*r) == 0 {
		return nil, io.EOF
	}
	request := (*r)[0]
	*r = (*r)[1:]
	return request, nil
}

func (*echoRequests) Close() error { return nil }

// TestBidiEchoReportingPriorityIgnoresTheRequestFields checks that Echo.Bidi
// with interop-priority-update answers each request with exactly one response,
// even when it asks for more echoes or a failure, as interop/README.md says.
func TestBidiEchoReportingPriorityIgnoresTheRequestFields(t *testing.T) {
	requests := echoRequests{
		{Message: "a", Count: 3},
		{Message: "b", FailCode: 13},
	}
	echo := &bidiEcho{ctx: context.Background(), requests: &requests, reportPriority: true}
	for index := range uint32(2) {
		response, err := echo.Recv()
		if err != nil {
			t.Fatalf("response %d: %v", index, err)
		}
		if response.Message != "none" || response.Index != index {
			t.Fatalf("response %d = (%q, %d), want (\"none\", %d)", index, response.Message, response.Index, index)
		}
	}
	if response, err := echo.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the requests ended: (%v, %v), want io.EOF", response, err)
	}
}
