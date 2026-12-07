// Limits shared by the framing layer and the transports, in a module of their own so that a
// transport can read them without importing the framing codecs.

/** The default largest frame, header excluded, that a call sends or accepts. */
export const DefaultMaxFrameSize = 4 * 1024 * 1024;

/** The largest frame header: a type and a length, each a QUIC varint of at most 8 bytes. */
export const MaxFrameHeaderSize = 16;

/**
 * How many streams' windows a client's connection receive window holds, up to 16 MiB.
 *
 * One stream must not be able to take all of the connection's credit. A stream that may hold a
 * whole frame unread otherwise fills the connection window by itself, and then every other
 * response on the connection waits for credit: some QUIC stacks, Quinn among them, admit a write
 * against the connection's credit before they apply stream priorities, so a server writing a bulk
 * response keeps winning the credit each MAX_DATA frame brings, and the other calls' responses wait
 * for as long as it runs.
 */
const ClientReceiveStreams = 64;

/** The largest connection receive window derived from stream windows. */
const MaxConnectionWindow = 16 * 1024 * 1024;

/**
 * The connection receive window of a client whose largest frame is `maxFrameSize`: room for
 * `ClientReceiveStreams` stream windows of one frame and its header, at most 16 MiB, and never
 * less than one stream window.
 *
 * @param {number} maxFrameSize
 * @returns {number}
 */
export function clientConnectionWindow(maxFrameSize) {
  const streamWindow = maxFrameSize + MaxFrameHeaderSize;
  return Math.max(streamWindow, Math.min(MaxConnectionWindow, streamWindow * ClientReceiveStreams));
}
