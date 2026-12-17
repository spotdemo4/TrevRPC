package trevrpc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/quic-go/quic-go/quicvarint"
)

// This file is the codec of message streams (see "Message Streams" in the
// protocol specification): the unidirectional streams that each carry one
// message of a droppable direction. It does not open, accept or deliver them.
//
// A message stream is a type (messageStreamType), the call's flow ID, and the
// frames of one message to FIN. A receiver reads it in two steps, the prefix
// and then the frames, so it can decide what to do with the stream, and stop
// it, as soon as it knows the flow.

// messageStreamType is the stream type of a message stream, the first varint of
// its stream. Every other type is reserved, and ignored by receivers.
const messageStreamType = 0

// errMessageStreamIgnored is why a received unidirectional stream is not a
// message stream of any call, whether or not it is stopped: its type is
// unknown, it ends before its flow ID, or it names flow 0.
var errMessageStreamIgnored = errors.New("unidirectional stream is not a message stream")

// errUnknownStreamType is wrapped by the error readMessageStreamPrefix returns
// for a stream of a type other than messageStreamType, which receivers stop
// with code 1 as well as ignore.
var errUnknownStreamType = fmt.Errorf("%w: unknown stream type", errMessageStreamIgnored)

// appendMessageStreamPrefix appends the start of the message stream of a call's
// flow: the stream type and the flow ID.
func appendMessageStreamPrefix(dst []byte, flow uint64) []byte {
	dst = quicvarint.Append(dst, messageStreamType)
	return quicvarint.Append(dst, flow)
}

// appendMessageStream appends a whole message stream carrying message, which
// is an encoded MESSAGE or ZSTD_MESSAGE frame, to be written together with FIN.
func appendMessageStream(dst []byte, flow uint64, message encodedMessage) []byte {
	return append(appendMessageStreamPrefix(dst, flow), message.frame...)
}

// readMessageStreamPrefix reads the stream type and the flow ID from the start
// of a received unidirectional stream. It returns an error that wraps
// errMessageStreamIgnored for a stream that is not a message stream of any
// call: one of an unknown type (errUnknownStreamType), one that ends before
// its flow ID, or one on flow 0, which no call has. Any other error is the stream's own, such as a reset, and
// leaves the stream's fate to the caller. Varints need not be minimal.
func readMessageStreamPrefix(r io.ByteReader) (flow uint64, err error) {
	typ, err := quicvarint.Read(r)
	if err != nil {
		return 0, endedBeforeFlow(err)
	}
	if typ != messageStreamType {
		return 0, errUnknownStreamType
	}
	flow, err = quicvarint.Read(r)
	if err != nil {
		return 0, endedBeforeFlow(err)
	}
	if flow == 0 {
		return 0, fmt.Errorf("%w: flow 0 belongs to no call", errMessageStreamIgnored)
	}
	return flow, nil
}

// endedBeforeFlow turns the end of a stream inside its prefix into
// errMessageStreamIgnored and leaves every other error as it is.
func endedBeforeFlow(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: ends before its flow ID", errMessageStreamIgnored)
	}
	return err
}

// readMessageStreamMessage reads the frames of a message stream, after its
// prefix, to the end of the stream, and returns its message as a MESSAGE frame.
// Unknown frames are skipped and a ZSTD_MESSAGE is decompressed as everywhere
// else. A stream that ends without exactly one message frame, or inside a
// frame, or that holds any other known frame (ZSTD_STREAM_MESSAGE,
// FIELD_MESSAGE, ZSTD_FIELD_MESSAGE, DATAGRAM_COUNT and STREAM_COUNT
// included), is a protocol error, reported as a
// frameDecodeError, which the caller maps to a status by the direction of the
// stream. A frame whose declared length exceeds the frame size is a
// FrameTooLargeError before any of its payload is read, and a second message
// frame is rejected without reading it. Any other error is the underlying
// stream's, such as a reset, and is returned as it is.
func (fr *frameReader) readMessageStreamMessage() (frame, error) {
	var message frame
	received := false
	for {
		typ, length, headerLen, err := fr.readHeader()
		if err != nil {
			switch {
			case errors.Is(err, io.EOF) && received:
				return message, nil
			case errors.Is(err, io.EOF):
				return frame{}, &frameDecodeError{Err: errors.New("message stream carries no message")}
			case errors.Is(err, io.ErrUnexpectedEOF):
				return frame{}, &frameDecodeError{Err: errors.New("message stream ends inside a frame")}
			}
			return frame{}, err
		}
		if length > uint64(fr.maxFrameSize) {
			return frame{}, &FrameTooLargeError{Len: int(min(length, math.MaxInt)), Max: fr.maxFrameSize}
		}
		size := int(length)

		switch {
		case !typ.known():
			if err := fr.charge(headerLen + size); err != nil {
				return frame{}, err
			}
			err = fr.discard(size)
		case typ != frameTypeMessage && typ != frameTypeZstdMessage:
			return frame{}, &frameDecodeError{Err: fmt.Errorf("%s on a message stream, which carries one message", typ)}
		case received:
			return frame{}, &frameDecodeError{Err: errors.New("message stream carries more than one message")}
		case typ == frameTypeZstdMessage:
			message, err = fr.readCompressed(size)
			if received = err == nil; received {
				fr.markArrival()
			}
		default:
			if fr.chargeMessages {
				if err := fr.charge(size); err != nil {
					return frame{}, err
				}
			}
			message.typ = frameTypeMessage
			message.payload, err = fr.readPayload(size)
			if received = err == nil; received {
				fr.markArrival()
			}
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return frame{}, &frameDecodeError{Err: errors.New("message stream ends inside a frame")}
		}
		if err != nil {
			return frame{}, err
		}
	}
}

// decodeMessageStream decodes a complete received message stream, from its
// type to its end. It returns the call's flow and the message as a MESSAGE
// frame. The error wraps errMessageStreamIgnored for a stream that belongs to
// no call, and is a frameDecodeError for a protocol error, or a
// FrameTooLargeError, as readMessageStreamMessage describes.
//
// limit is what is left of the call's cumulative limit, or negative for none:
// the stream's unknown frames (header and payload) and its message (its size)
// are charged against it, and the stream is rejected with ResourceExhausted
// when they exceed it. charged is what the stream cost, to deduct from the
// call's limit; it is meaningful whether or not decoding succeeded, and holds
// the charge that went over the limit. inflate holds the dictionaries accepted
// on ZSTD_MESSAGE frames, if any.
func decodeMessageStream(stream []byte, maxFrameSize, limit int, inflate dictionaryLookup) (flow uint64, message frame, charged int, err error) {
	reader := bytes.NewReader(stream)
	flow, err = readMessageStreamPrefix(reader)
	if err != nil {
		return 0, frame{}, 0, err
	}
	frames := newFrameReader(reader, maxFrameSize, limit)
	frames.chargeMessages = true
	frames.inflate = inflate
	message, err = frames.readMessageStreamMessage()
	if err != nil {
		return flow, frame{}, frames.chargedBytes(), err
	}
	return flow, message, frames.chargedBytes(), nil
}
