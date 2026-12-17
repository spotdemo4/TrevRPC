# Streaming Media

TrevRPC can carry live audio and video, such as a camera feed, a screen share or a game stream, as ordinary protobuf messages. It does not encode or decode media: the sender's encoder produces frames, TrevRPC carries each one as a `bytes` field, and the receiver hands them to the platform's decoder (WebCodecs in the browser, VideoToolbox on Apple platforms, MediaCodec on Android, or a library such as FFmpeg elsewhere). This page shows a schema for that, how to choose a delivery for each direction, and how to feed what arrives to each platform's decoder.

## Overhead

A protobuf `bytes` field is a tag, a length and the bytes themselves, with no escaping. A [MESSAGE frame](Protocol-and-Wire-Format.md#frame-encoding) adds a type and a length. For a 25 KB frame of 1080p video at 6 Mbit/s and 30 frames a second, the schema below adds about 20 bytes: the frame's tag and length (4 bytes), a sequence number and a timestamp (about 10), and the frame header (5). That is under 0.1%, far less than the QUIC packet headers and authentication tags that carry it. Encoding the field copies the frame once, and most protobuf libraries copy it once more when decoding.

The [maximum frame size](Protocol-and-Wire-Format.md#frame-size) is 4 MiB by default. Encoded frames fit with room to spare. Raw frames mostly do not (4K in YUV 4:2:0 is about 12 MB a frame), and at hundreds of megabits a second they do not belong on most networks anyway: encode first.

## Schema

```proto
syntax = "proto3";

package media.v1;

import "trevrpc/options.proto";

service Camera {
  // The client starts the call and asks for keyframes; the server streams frames.
  rpc Watch(stream WatchRequest) returns (stream VideoFrame) {
    option (trevrpc.method) = {response_delivery: DELIVERY_DROPPABLE};
  }
}

message WatchRequest {
  oneof request {
    Start start = 1; // the first request
    KeyframeRequest keyframe = 2;
  }
}

message Start {
  string camera_id = 1;
  // The codecs the client can decode, as WebCodecs codec strings, best first.
  repeated string codecs = 2;
}

message KeyframeRequest {}

message VideoConfig {
  // A WebCodecs codec string, such as "avc1.64001f", "hvc1.1.6.L93.B0" or "av01.0.04M.08".
  string codec = 1;
  // The codec's decoder configuration record: avcC for H.264, hvcC for H.265, av1C for AV1.
  bytes configuration_record = 2;
  uint32 width = 3;
  uint32 height = 4;
}

message VideoFrame {
  // Counts every frame the encoder produced, so the receiver can tell which ones it missed.
  uint64 sequence = 1;
  // Presentation time in microseconds, on a clock the call's audio shares.
  int64 timestamp_us = 2;
  bool keyframe = 3;
  // Set on every keyframe, so a keyframe is all a receiver needs to start decoding.
  VideoConfig config = 4;
  // One encoded frame (an access unit). H.264 and H.265 use length-prefixed NAL units (AVCC), as `configuration_record` describes.
  bytes data = 5;
}
```

A few choices in it matter more than they look:

- **The configuration travels with each keyframe.** A droppable direction can lose any message, so a configuration sent once at the start could be lost, while the keyframe that needs it arrives. An avcC record is a few dozen bytes.
- **Sequence numbers.** A droppable direction can drop and reorder messages, so the receiver needs them to know whether it can decode a delta frame.
- **Codec strings and configuration records** are what WebCodecs takes as they are, and what VideoToolbox and MediaCodec take with a little conversion (see [Decoding](#decoding)). AVCC rather than Annex B start codes for H.264 and H.265 for the same reason.
- **The requests stay reliable.** `Start` and keyframe requests are small and must not be lost, so `request_delivery` stays at its default.
- **No compression.** Encoded video is already compressed, so zstd only costs time. Leave `compression` unset and keep `VideoFrame` out of any [dictionary](Compression.md).

Audio packets are small (an Opus packet is a few hundred bytes) and each is useful on its own, so a separate `Listen` method with `response_delivery: DELIVERY_UNRELIABLE` sends them as [datagrams](Protocol-and-Wire-Format.md#datagram-messages) where the transport has them. A separate call also gets a priority of its own: give audio a lower urgency number than video, such as `priority: {urgency: 2}`, so that a sender that schedules by priority sends it first when the link is short of bandwidth (see [Priority](Protocol-and-Wire-Format.md#priority)). Not every sender does: the Go server over WebTransport ignores call priority, browsers may ignore the `sendOrder` it maps to, the Python and Swift clients' QUIC stacks and Cronet have no stream priorities, and Erlang ranks by urgency only (see [Current Limitations](Current-Limitations.md#call-priority)). A browser talking to a Go server over WebTransport, for example, gets no audio-before-video ordering in either direction. An application that carries audio and video on one call, such as a browser client with one WebTransport call per session, can give the audio frames an urgency of their own instead (see [Sending](#sending)), on the same senders. Use the same clock for `timestamp_us` in both calls to keep them in sync.

## Delivery

| Delivery               | Use it for                             | What happens under loss                                                                                                  |
| ---------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `DELIVERY_UNSPECIFIED` | Recordings, uploads, anything archived | Every frame arrives, in order, but a lost packet holds back every frame behind it                                        |
| `DELIVERY_DROPPABLE`   | Live video                             | Each frame arrives on its own [message stream](Protocol-and-Wire-Format.md#message-streams); stale ones can be abandoned |
| `DELIVERY_UNRELIABLE`  | Live audio, small frames               | Frames that fit travel as datagrams and may be lost; larger ones travel as with `DELIVERY_DROPPABLE`                     |

Message streams and datagrams exist only on native QUIC and WebTransport. Over the TCP fallbacks, HTTP/3 and HTTP/2 request streams, and from the Kotlin client, which runs on Cronet, every frame travels reliably and in order on the call's stream, so the same code works there, with the latency of a reliable stream.

The [live frames benchmark](Benchmarks.md#live-frames) shows what droppable delivery buys for frames that are each useful on their own, such as state snapshots, where the sender supersedes before every frame. Over a link losing about 3% of its packets in bursts, with 16 KiB frames at 60 a second from the Go and Rust servers, the newest frame a client had was 30-49 ms old at the median, against 133 ms to almost 4 s on the call's stream, and the sender abandoned 24-37% of the frames. Video gains less from superseding only before keyframes, which keeps the stale delta frames between keyframes queued. The [video frames benchmark](Benchmarks.md#video-frames) sends a 64 KiB keyframe and 59 delta frames of 16 KiB a second over the same link. There, superseding older groups before each keyframe left the newest decodable frame 214 ms to 2 s old at the median from the Go and Rust servers, and 10-40% of the keyframes never arrived, abandoned with their groups. Shedding layer 1 before each delta frame as well, as below, brought it to 42-186 ms without losing a keyframe, and giving keyframes an urgency of their own on top to 39-106 ms, while 22-43% of the frames never became decodable.

## Sending

A sender abandons frames with **supersede**: `trevrpc.SupersedeResponses(ctx)` in a Go handler, `supersede_responses()` in Rust, `trevrpc_call:supersede/1` in Erlang, and `supersedeRequests()` and its equivalents on the clients. It resets every message stream of the direction that the runtime is still writing, so the newest frame no longer waits behind them. The receiver may still get some of the older frames: a stream whose message the QUIC stack has already taken is not reset (in Go, once all of it but at most its last packet has been sent), and in Go supersede does not reach the frames the runtime has read from the handler but not yet put on a message stream (see below). The receiving rules below drop such frames when they arrive after newer ones.

On its own, supersede does not know which frames depend on which: it abandons every frame still being written, which is safe only right before a keyframe. Superseding before a delta frame would abandon the frames it depends on, and the receiver could decode nothing until the next keyframe. So tag each frame as you send it with its **group** and **layer** (`SetMessageOptions` in a Go handler, `set_message_options` in Rust, `trevrpc_call:send/3` in Erlang, and the clients' send options), and supersede by tag. The tags stay with the sender, and nothing changes on the wire:

- **Group:** count the keyframes, and give each frame the number of the keyframe it follows. Superseding before group `g` (`BeforeGroup(g)` in Go) abandons what is left of the older groups, and spares the frames of group `g`, its keyframe included, however far along they are. It lasts: the sender also drops the frames of the older groups that it takes afterwards, such as those still in the runtime's read-ahead or in a buffer of the application's. Call it right before a keyframe: nothing after a keyframe depends on the frames before it. Tag every frame then, since an untagged frame is group 0.
- **Layer:** 0 for the frames others depend on, higher for the frames fewer others need. With temporal scalability (SVC, or an encoder that marks the frames no other frame refers to), superseding from layer 1 (`FromLayer(1)`) sheds the disposable frames still being written and keeps the base layer decodable, without waiting for a keyframe. An encoder without layers can still give its non-reference frames layer 1.
- **Urgency:** a frame can also carry an urgency of its own (`MessageUrgency` in Go, `with_urgency` in Rust, `urgency` in the other runtimes' options), which its message stream takes instead of the call's. Give a keyframe a lower urgency number than the call's, and it goes ahead of the delta frames still waiting to be sent, on the senders that schedule by priority. A frame without one keeps following the call's priority, and a frame with one keeps it when the call's priority changes.

```go
func (s *camera) Watch(ctx context.Context, requests trevrpc.MessageStream[*mediav1.WatchRequest]) (trevrpc.MessageStream[*mediav1.VideoFrame], error) {
	first, err := requests.Recv()
	if err != nil {
		return nil, err
	}
	encoder, err := s.openEncoder(ctx, first.GetStart())
	if err != nil {
		return nil, err
	}
	go func() {
		for request, err := range trevrpc.Messages(requests) {
			if err != nil {
				return
			}
			if request.GetKeyframe() != nil {
				encoder.ForceKeyframe()
			}
		}
	}()
	return trevrpc.StreamFromSeq(func(yield func(*mediav1.VideoFrame, error) bool) {
		defer encoder.Close()
		var group uint64
		for frame := range encoder.Frames(ctx) {
			if frame.GetKeyframe() {
				// What is left of the older groups is worthless once a keyframe follows it.
				group++
				_ = trevrpc.SupersedeResponses(ctx, trevrpc.BeforeGroup(group))
			} else if encoder.Behind() {
				// Shed the frames that nothing depends on, and keep the group decodable.
				_ = trevrpc.SupersedeResponses(ctx, trevrpc.FromLayer(1))
			}
			// The runtime takes the frame right as it is yielded, so the options are the frame's.
			options := trevrpc.MessageOptions{Group: group, Layer: encoder.Layer(frame)}
			if frame.GetKeyframe() {
				// Ahead of the call's delta frames still waiting to be sent.
				options.Priority = trevrpc.MessageUrgency(2)
			}
			_ = trevrpc.SetMessageOptions(ctx, options)
			if !yield(frame, nil) {
				return
			}
		}
	}), nil
}
```

`openEncoder`, `ForceKeyframe`, `Frames`, `Behind` and `Layer` stand for the application's encoder (`Layer` returning 0 for every frame of an encoder without layers). Pick its settings for live use: no B-frames, a low-latency rate control, and a keyframe at least every few seconds, so that a receiver recovers even when the keyframes it asked for are abandoned or lost.

When a handler produces frames faster than the network takes them, the Go runtime reads its responses ahead, up to 32 messages or 64 KiB, on a goroutine of its own, and only then waits for one of the call's 16 message stream slots per direction. So the `SupersedeResponses` in the example runs when the runtime reads the keyframe, before the frames it read ahead of the keyframe are on message streams. Superseding before a group lasts, so the sender drops those frames too when it takes them: they belong to an older group, since each frame keeps the options it was read with. A supersede from a layer reaches only the frames already on message streams.

A sender that falls behind finds out late: the handler's next frame waits only once the read-ahead and the message stream slots are full. Do not queue more delta frames then: shed the top layer, and ask the encoder for a lower bit rate. Receivers can tell sooner: a call made with the [message timing](Connection-Lifecycle.md#message-arrival-timing) option reports how fast each frame arrived, which a client can turn into a bit rate to ask the sender for.

## Receiving

A receiver of a droppable direction gets each frame once or not at all, in the order the frames arrive, which is not always the order they were sent. Before decoding a frame it checks that the decoder can take it:

1. A frame no newer than the last one decoded arrived late: drop it.
2. A keyframe can always be decoded. Reconfigure the decoder if its `config` changed.
3. A delta frame can be decoded only if it is the one right after the last one decoded. Otherwise a frame it depends on is missing: drop it, and every frame after it, until the next keyframe, and ask the sender for one. The request travels reliably, but the keyframe it brings can be abandoned or lost too, so ask again if none has arrived a few frame intervals later.

A frame that arrives one or two frames early, because the stream of the one before it lost a packet that is being sent again, is common under loss. A receiver that would rather wait than skip to a keyframe can hold such frames for a frame interval or two before it gives up on the missing one.

In the browser, with protobuf-es messages:

```js
const camera = createClient(Camera, channel);
const call = await camera.watch();
await call.send({
  request: {
    case: "start",
    value: { cameraId: "front", codecs: ["av01.0.04M.08", "avc1.64001f"] },
  },
});

const decoder = new VideoDecoder({
  output: (picture) => {
    draw(picture);
    picture.close();
  },
  error: (error) => console.error(error),
});
let config; // the configuration the decoder has
let last = -1n; // the sequence number of the last frame decoded
let waiting = true; // waiting for a keyframe
let asked = -Infinity; // when the last keyframe request went out, from performance.now()
const askAgainMs = 100; // a few frame intervals

for await (const frame of call) {
  if (frame.sequence <= last) continue;
  if (frame.keyframe) {
    if (frame.config && !sameConfig(frame.config, config)) {
      config = frame.config;
      decoder.configure({
        codec: config.codec,
        description: config.configurationRecord,
        optimizeForLatency: true,
      });
    }
    waiting = false;
  } else if (waiting || frame.sequence !== last + 1n) {
    // A frame this one depends on is missing, or the first keyframe has not arrived.
    waiting = true;
    if (performance.now() - asked > askAgainMs) {
      asked = performance.now();
      call.send({ request: { case: "keyframe", value: {} } }).catch(console.error);
    }
    continue;
  }
  decoder.decode(
    new EncodedVideoChunk({
      type: frame.keyframe ? "key" : "delta",
      timestamp: Number(frame.timestampUs),
      data: frame.data,
    }),
  );
  last = frame.sequence;
}

function sameConfig(a, b) {
  const [x, y] = [a.configurationRecord, b?.configurationRecord ?? new Uint8Array()];
  return a.codec === b?.codec && x.length === y.length && x.every((byte, i) => byte === y[i]);
}
```

## Decoding

Each platform's decoder takes the same three things: the configuration, the frame's bytes, and its timestamp. Only their shapes differ.

### WebCodecs

`VideoDecoder.configure()` takes the codec string and the configuration record as they are, and `EncodedVideoChunk` takes the frame's bytes and its timestamp in microseconds, as the example above shows. Check what the browser decodes before sending `Start`, with `VideoDecoder.isConfigSupported({ codec })`.

### VideoToolbox

Core Media takes the configuration record as a sample description extension atom, so one function covers H.264 (`"avcC"`), H.265 (`"hvcC"`) and AV1 (`"av1C"`), and takes AVCC frames as they are:

```swift
import AVFoundation
import CoreMedia

func formatDescription(_ config: Media_V1_VideoConfig, codecType: CMVideoCodecType, atom: String) throws -> CMVideoFormatDescription {
    let extensions = [
        kCMFormatDescriptionExtension_SampleDescriptionExtensionAtoms as String: [atom: config.configurationRecord as NSData],
    ] as CFDictionary
    var format: CMVideoFormatDescription?
    let status = CMVideoFormatDescriptionCreate(
        allocator: nil, codecType: codecType, width: Int32(config.width), height: Int32(config.height),
        extensions: extensions, formatDescriptionOut: &format)
    guard status == noErr, let format else { throw DecodeError.format(status) }
    return format
}

func sampleBuffer(_ frame: Media_V1_VideoFrame, format: CMVideoFormatDescription) throws -> CMSampleBuffer {
    var block: CMBlockBuffer?
    var status = CMBlockBufferCreateWithMemoryBlock(
        allocator: nil, memoryBlock: nil, blockLength: frame.data.count, blockAllocator: nil,
        customBlockSource: nil, offsetToData: 0, dataLength: frame.data.count,
        flags: kCMBlockBufferAssureMemoryNowFlag, blockBufferOut: &block)
    guard status == noErr, let block else { throw DecodeError.block(status) }
    status = frame.data.withUnsafeBytes { bytes in
        CMBlockBufferReplaceDataBytes(with: bytes.baseAddress!, blockBuffer: block, offsetIntoDestination: 0, dataLength: bytes.count)
    }
    guard status == noErr else { throw DecodeError.block(status) }
    var timing = CMSampleTimingInfo(
        duration: .invalid, presentationTimeStamp: CMTime(value: frame.timestampUs, timescale: 1_000_000), decodeTimeStamp: .invalid)
    var size = frame.data.count
    var sample: CMSampleBuffer?
    status = CMSampleBufferCreateReady(
        allocator: nil, dataBuffer: block, formatDescription: format, sampleCount: 1, sampleTimingEntryCount: 1,
        sampleTimingArray: &timing, sampleSizeEntryCount: 1, sampleSizeArray: &size, sampleBufferOut: &sample)
    guard status == noErr, let sample else { throw DecodeError.sample(status) }
    if !frame.keyframe, let attachments = CMSampleBufferGetSampleAttachmentsArray(sample, createIfNecessary: true) {
        let attachment = unsafeBitCast(CFArrayGetValueAtIndex(attachments, 0), to: CFMutableDictionary.self)
        CFDictionarySetValue(
            attachment, Unmanaged.passUnretained(kCMSampleAttachmentKey_NotSync).toOpaque(),
            Unmanaged.passUnretained(kCFBooleanTrue).toOpaque())
    }
    return sample
}
```

Enqueue the sample buffers on an `AVSampleBufferDisplayLayer` (its `sampleBufferRenderer` on recent releases) to show them, or pass them to `VTDecompressionSessionDecodeFrame` for the decoded pixel buffers. Make a new format description when a keyframe's `config` changes. `VTIsHardwareDecodeSupported` tells which codecs to list in `Start`. The Swift client receives the call's frames with `receive()`, as in its [README](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift/README.md).

### MediaCodec

MediaCodec takes H.264 in Annex B form: the parameter sets as codec-specific data (`csd-0` for the SPS, `csd-1` for the PPS) and each frame's NAL units behind start codes. The avcC record holds the parameter sets, and an AVCC frame whose NAL unit lengths take 4 bytes, the usual size, becomes Annex B by overwriting each length with a start code:

```kotlin
import android.media.MediaCodec
import android.media.MediaFormat
import android.os.Build
import java.nio.ByteBuffer

private val startCode = byteArrayOf(0, 0, 0, 1)

/** Splits an avcC record into its SPS and PPS, each behind a start code, for csd-0 and csd-1. Throws on a truncated record. */
fun avcCParameterSets(avcC: ByteArray): Pair<ByteArray, ByteArray> {
    var at = 5
    fun next(): ByteArray {
        val length = ((avcC[at].toInt() and 0xff) shl 8) or (avcC[at + 1].toInt() and 0xff)
        return (startCode + avcC.copyOfRange(at + 2, at + 2 + length)).also { at += 2 + length }
    }
    val spsCount = avcC[at++].toInt() and 0x1f
    val sps = (0 until spsCount).map { next() }.reduce(ByteArray::plus)
    val ppsCount = avcC[at++].toInt() and 0xff
    val pps = (0 until ppsCount).map { next() }.reduce(ByteArray::plus)
    return sps to pps
}

/** Rewrites an AVCC frame with 4-byte NAL unit lengths as Annex B, in place, or returns null if a length runs past the frame. */
fun avccToAnnexB(frame: ByteArray): ByteArray? {
    var at = 0
    while (at < frame.size) {
        if (frame.size - at < 4) return null
        val length = ByteBuffer.wrap(frame, at, 4).int
        if (length < 0 || length > frame.size - at - 4) return null
        startCode.copyInto(frame, at)
        at += 4 + length
    }
    return frame
}

fun h264Decoder(config: VideoConfig, surface: android.view.Surface): MediaCodec {
    val (sps, pps) = avcCParameterSets(config.configurationRecord.toByteArray())
    val format = MediaFormat.createVideoFormat(MediaFormat.MIMETYPE_VIDEO_AVC, config.width, config.height).apply {
        setByteBuffer("csd-0", ByteBuffer.wrap(sps))
        setByteBuffer("csd-1", ByteBuffer.wrap(pps))
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) setInteger(MediaFormat.KEY_LOW_LATENCY, 1) // API 30
    }
    return MediaCodec.createDecoderByType(MediaFormat.MIMETYPE_VIDEO_AVC).apply {
        configure(format, surface, null, 0)
        start()
    }
}

/**
 * Decodes a frame and renders what the decoder has ready. Returns false if the frame is malformed
 * or the decoder had no room for it: wait for a keyframe then, as for a missing frame.
 */
fun decode(codec: MediaCodec, frame: VideoFrame): Boolean {
    val bytes = avccToAnnexB(frame.data.toByteArray()) ?: return false
    val input = codec.dequeueInputBuffer(10_000)
    if (input < 0) return false
    codec.getInputBuffer(input)!!.put(bytes)
    val flags = if (frame.keyframe) MediaCodec.BUFFER_FLAG_KEY_FRAME else 0
    codec.queueInputBuffer(input, 0, bytes.size, frame.timestampUs, flags)
    val info = MediaCodec.BufferInfo()
    while (true) {
        val output = codec.dequeueOutputBuffer(info, 0)
        if (output < 0) break
        codec.releaseOutputBuffer(output, true) // render to the surface
    }
    return true
}
```

H.265 puts its VPS, SPS and PPS, each behind a start code, together in `csd-0`, from the arrays of the hvcC record. AV1 takes the av1C record itself as `csd-0`, and its frames as they are. `MediaCodecList` tells which codecs to list in `Start`.

The Kotlin client runs on Cronet, which has no message streams, so every frame arrives reliably and in order: the receiver never misses a frame, but a lost packet delays every frame behind it.

## Current Limitations

- **Tags are a group and a layer.** A supersede selects older groups or higher layers; it cannot express other dependencies, such as spatial layers that depend on each other across groups. The runtime never infers dependencies itself, since it cannot read the application's frames.
- **Priorities need a sender that schedules by them.** A frame's own urgency, like a call's, does nothing from the Go server over WebTransport or the Python and Swift clients, browsers may ignore it, and Erlang ranks by urgency only ([Current Limitations](Current-Limitations.md#call-priority)). Datagrams, such as the audio of the `Listen` method above, have no priority at all.
- Message streams from the Erlang server can be abandoned less often than from Go and Rust, and the Erlang server over WebTransport, the Kotlin client and the JavaScript client's Effect adapter do not use them at all; see [Current Limitations](Current-Limitations.md#message-delivery).
