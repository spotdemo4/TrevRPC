package trevrpc

import (
	"math"
	"math/bits"
	"testing"
)

func TestStreamLimitsLeaveRoomForReturningCreditOnlyWhereItLags(t *testing.T) {
	options := ServerOptions{MaxConcurrentStreamsPerConnection: 10}
	if got := serverStreamLimit(options); got != 40 {
		t.Errorf("serverStreamLimit = %d, want 40: QUIC, WebTransport, and QMux return a stream's credit two round trips after it opens", got)
	}
	if got := http2StreamLimit(options); got != 11 {
		t.Errorf("http2StreamLimit = %d, want 11: HTTP/2 frees streams at once and needs only a rejection slot", got)
	}
}

func TestStreamLimitsSaturate(t *testing.T) {
	options := ServerOptions{MaxConcurrentStreamsPerConnection: math.MaxInt}
	// A 32-bit int stays below the QUIC maximum even with spare credit.
	hi, product := bits.Mul64(uint64(math.MaxInt), streamCreditFactor)
	if hi != 0 {
		product = maxStreamCount
	}
	wantStreams := int64(min(product, maxStreamCount))
	if got := serverStreamLimit(options); got != wantStreams {
		t.Errorf("serverStreamLimit = %d, want %d, at most the QUIC maximum", got, wantStreams)
	}
	wantHTTP2 := int(min(uint64(math.MaxUint32), math.MaxInt))
	if got := http2StreamLimit(options); got != wantHTTP2 {
		t.Errorf("http2StreamLimit = %d, want the HTTP/2 maximum %d that fits in int", got, wantHTTP2)
	}
}

func TestClientConnectionWindowHoldsManyFramesUpTo16MiB(t *testing.T) {
	for _, tc := range []struct {
		maxFrameSize int
		want         uint64
	}{
		// The default 4 MiB frames: four of them fill the bound.
		{DefaultMaxFrameSize, defaultConnectionReceiveWindow},
		// Small frames: 64 of them.
		{1024, 64 * 1040},
		// A frame larger than the bound still fits.
		{32 << 20, 32<<20 + frameHeaderSize},
	} {
		if got := clientConnectionReceiveWindow(frameReceiveWindow(tc.maxFrameSize)); got != tc.want {
			t.Errorf("clientConnectionReceiveWindow for %d-byte frames = %d, want %d", tc.maxFrameSize, got, tc.want)
		}
	}
	if got := clientConnectionReceiveWindow(math.MaxUint64); got != math.MaxUint64 {
		t.Errorf("clientConnectionReceiveWindow saturates to %d, want %d", got, uint64(math.MaxUint64))
	}
	qmux := clientQMuxConfig(1024).Parameters
	if qmux.InitialMaxStreamDataBidiLocal != 1040 || qmux.InitialMaxData != 64*1040 {
		t.Errorf("QMux client windows = %d per stream, %d per connection, want the QUIC client's 1040 and %d", qmux.InitialMaxStreamDataBidiLocal, qmux.InitialMaxData, 64*1040)
	}
}
