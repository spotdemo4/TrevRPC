import { isFieldSet } from "@bufbuild/protobuf";

import { ViolationsSchema } from "../build/interop/gen/buf/validate/validate_pb.js";
// The Echo service of interop/README.md, served over fake streams. Behavior must match what the
// Go and Rust interop servers do.
import {
  CompressedEcho,
  PlainMessageSchema,
  RefusingEcho,
} from "../build/interop/gen/compressed_pb.js";
import { EarlyDataEcho } from "../build/interop/gen/early_data_pb.js";
import {
  EditionsEcho,
  EditionsRequestSchema,
  EditionsResponseSchema,
} from "../build/interop/gen/editions_pb.js";
import { Echo, EchoRequestSchema, EchoResponseSchema } from "../build/interop/gen/interop_pb.js";
import { DroppableEcho, UnreliableEcho } from "../build/interop/gen/unreliable_pb.js";
import { ValidatedEcho, ValidatedRequestSchema } from "../build/interop/gen/validated_pb.js";
import { encodeMessage, inflateMessage } from "../src/compression.js";
import { decodeDatagram, encodeDatagram } from "../src/datagram.js";
import {
  FrameType,
  encodeOutgoingFrame,
  marshalMessage,
  unmarshalMessage,
} from "../src/framing.js";
import { validateMetadata } from "../src/metadata.js";
import { Code, TrevRpcError, invalidArgument } from "../src/status.js";
import { StreamCompression } from "../src/wire.js";
import { createCompression } from "../src/zstd.js";
import { ServerStreams, parseMethodPath, readMessageStream, readerOf } from "./support.js";
import { RpcPriority, encodeStatusFrame } from "./wire-server.js";

const EchoService = Echo.typeName;
const UnreliableEchoService = UnreliableEcho.typeName;
const DroppableEchoService = DroppableEcho.typeName;
const CompressedEchoService = CompressedEcho.typeName;
const RefusingEchoService = RefusingEcho.typeName;
const ValidatedEchoService = ValidatedEcho.typeName;
const EditionsEchoService = EditionsEcho.typeName;
const EarlyDataEchoService = EarlyDataEcho.typeName;
/** The server's stream compression; it holds no dictionaries. */
const compression = await createCompression();
/** Responses up to this size are sent as datagrams when the call has a flow. */
const MaxDatagramResponse = 1000;

/**
 * Serves Echo streams. Tests can replace the unary implementation to simulate a faulty server.
 * `transport` is the transport name the server answers `interop-transport` with: the fake streams
 * stand in for a WebTransport session unless a test says otherwise. The handler takes the stream
 * and, for UnreliableEcho and DroppableEcho, the session whose `datagrams` and unidirectional
 * streams (`uni`, see fakeUnidirectionalStreams()) it serves.
 */
export function createEchoHandler({ unary = echoUnary, transport = "webtransport" } = {}) {
  return async (stream, session) => {
    const request = await stream.readRequest();
    await serve(stream, request, unary, session, transport);
  };
}

export const echoHandler = createEchoHandler();

const text = new TextDecoder();

/** How many connection metadata sets the server keeps per session. */
const MaxConnectionMetadataSets = 4;
/** The connection metadata sets the server stored, per session, oldest first. */
const connectionMetadataSets = new WeakMap();

/**
 * Merges the connection metadata a REQUEST offers or refers to into its metadata, the call's own
 * entries winning, as real servers do before running the call. An offer is stored for the session
 * and confirmed in the call's ANSWER (see `negotiationAnswer`); without a session, as over the
 * ordinary HTTP mapping, nothing is stored or confirmed and a reference is unknown. Throws
 * InvalidArgument for an invalid set and for a reference to an unknown one.
 */
function resolveConnectionMetadata(request, session) {
  const info = request.connectionMetadata;
  if (info == null) {
    return;
  }
  let set = info.metadata;
  if (Object.keys(set).length > 0) {
    validateMetadata(set);
    if (session !== undefined) {
      const sets = connectionMetadataSets.get(session) ?? new Map();
      connectionMetadataSets.set(session, sets);
      // Map order is insertion order: re-inserting an ID makes it the newest.
      sets.delete(info.id);
      sets.set(info.id, set);
      if (sets.size > MaxConnectionMetadataSets) {
        sets.delete(sets.keys().next().value);
      }
      request.connectionMetadataConfirmed = info.id;
    }
  } else {
    set = connectionMetadataSets.get(session)?.get(info.id);
    if (set === undefined) {
      throw invalidArgument(`unknown connection metadata set ${info.id}`);
    }
  }
  for (const [key, value] of Object.entries(set)) {
    request.metadata[key] ??= value;
  }
}

/**
 * The ANSWER fields answering the call's dictionary query and confirming the connection metadata
 * it offered. This server holds no dictionaries but decodes messages without one, so it confirms
 * ID 0 when asked, as real servers do in every ANSWER to a query.
 */
function negotiationAnswer(request) {
  const answer = {};
  const query = request.dictionaryQuery ?? [];
  if (query.length > 0) {
    answer.dictionaries = query.some(({ id }) => id === 0) ? [{}] : [];
  }
  if (request.connectionMetadataConfirmed !== undefined) {
    answer.connectionMetadata = request.connectionMetadataConfirmed;
  }
  return answer;
}

/**
 * The detail every ResourceExhausted failure of the interop servers carries: a
 * google.rpc.RetryInfo of 1.5 seconds.
 */
const RetryInfo1500ms = {
  type: "google.rpc.RetryInfo",
  value: Uint8Array.of(0x0a, 0x08, 0x08, 0x01, 0x10, 0x80, 0xca, 0xb5, 0xee, 0x01),
};

async function serve(stream, request, unary, session, transport) {
  try {
    resolveConnectionMetadata(request, session);
  } catch (error) {
    if (!(error instanceof TrevRpcError)) {
      throw error;
    }
    await stream.writeStatus(error.code, error.statusMessage);
    await stream.finish();
    await stream.stopSending();
    return;
  }
  // A malformed path is a protocol error; a well-formed path with no handler is unimplemented.
  const path = parseMethodPath(request.method);
  if (path === null) {
    await stream.writeStatus(Code.InvalidArgument, `malformed method path "${request.method}"`);
    await stream.finish();
    await stream.stopSending();
    return;
  }

  // An optimistic call is accepted or refused at dispatch, before anything else is sent for it.
  // RefusingEcho is registered without stream compression, as by a server built from a schema
  // without COMPRESSION_STREAM: it never answers, so it refuses every optimistic call.
  const answer = negotiationAnswer(request);
  let streams;
  if (path.service === CompressedEchoService && path.method !== "Plain") {
    streams = new ServerStreams(compression, request);
    Object.assign(answer, streams.answer);
  }
  if (
    streams?.refuses ||
    (path.service === RefusingEchoService &&
      request.streamCompression === StreamCompression.Optimistic)
  ) {
    streams?.close();
    await stream.refuse();
    return;
  }
  // DroppableEcho accepts message streams, at dispatch and before anything else.
  if (path.service === DroppableEchoService && request.messageStreams && session?.uni) {
    answer.messageStreams = true;
  }
  // The server answers at dispatch, so a client-streaming call learns the answer while uploading.
  if (Object.keys(answer).length > 0) {
    await stream.writeAnswer(answer);
  }
  // The interop-header rule: echo the value as response header and, on success, as trailer.
  // UnreliableEcho.Bidi sends HEADERS before its first datagram even without it, and so does
  // DroppableEcho.Bidi.
  const marker = request.metadata["interop-header"];
  const trailers = marker === undefined ? {} : { "interop-trailer": new Uint8Array(marker) };
  // The interop-transport rule: Echo.Unary names the transport the call arrived over.
  if (
    request.metadata["interop-transport"] !== undefined &&
    path.service === EchoService &&
    path.method === "Unary"
  ) {
    trailers["interop-transport"] = new TextEncoder().encode(transport);
  }
  // The interop-priority rule: Echo.Unary reads back the priority the request carries.
  if (
    request.metadata["interop-priority"] !== undefined &&
    path.service === EchoService &&
    path.method === "Unary"
  ) {
    trailers["interop-priority"] = new TextEncoder().encode(describePriority(request.priority));
  }
  // The interop-priority-update rule: Echo.ServerStream and Echo.Bidi read back the call's latest
  // priority.
  const priorityTarget = request.metadata["interop-priority-update"];
  if (
    marker !== undefined ||
    ((path.service === UnreliableEchoService || path.service === DroppableEchoService) &&
      path.method === "Bidi")
  ) {
    await stream.writeHeaders(
      marker === undefined ? {} : { "interop-header": new Uint8Array(marker) },
    );
  }
  const done = (code = Code.Ok, message = "", metadata = {}) =>
    code === Code.ResourceExhausted
      ? stream.write(encodeStatusFrame({ code, message, metadata: {}, details: [RetryInfo1500ms] }))
      : stream.writeStatus(code, message, code === Code.Ok ? { ...trailers, ...metadata } : {});

  if (path.service === CompressedEchoService && path.method === "Plain") {
    await compressedPlain(stream, request);
  } else if (streams !== undefined) {
    await (path.method === "ClientStream" ? compressedClientStream : compressedBidi)(
      stream,
      streams,
      done,
    );
  } else if (path.service === RefusingEchoService && path.method === "ClientStream") {
    await clientStream(stream, done);
  } else if (path.service === UnreliableEchoService && path.method === "Bidi") {
    await unreliableBidi(stream, request, session);
  } else if (path.service === DroppableEchoService && path.method === "Bidi") {
    await droppableBidi(stream, request, session);
  } else if (path.service === EditionsEchoService && path.method === "Unary") {
    await editionsUnary(stream, done);
  } else if (path.service === EarlyDataEchoService && path.method === "Unary") {
    await earlyDataUnary(stream, done);
  } else if (path.service === ValidatedEchoService && path.method === "Unary") {
    await validatedUnary(stream, done);
  } else if (path.service === ValidatedEchoService && path.method === "ClientStream") {
    await validatedClientStream(stream, done);
  } else if (
    priorityTarget !== undefined &&
    path.service === EchoService &&
    (path.method === "ServerStream" || path.method === "Bidi")
  ) {
    await (path.method === "ServerStream" ? priorityServerStream : priorityBidi)(
      stream,
      request.priority,
      text.decode(priorityTarget),
      done,
    );
  } else {
    switch (path.service === EchoService ? path.method : undefined) {
      case "Unary":
        await unary(stream, request, await stream.readMessage(EchoRequestSchema), done);
        break;
      case "ClientStream":
        await clientStream(stream, done);
        break;
      case "ServerStream":
        await serverStream(stream, await stream.readMessage(EchoRequestSchema), done);
        break;
      case "Bidi":
        await bidi(stream, done);
        break;
      default:
        await stream.writeStatus(Code.Unimplemented, `unknown method ${request.method}`);
    }
  }
  await stream.finish();
  await stream.stopSending();
}

/**
 * The violation of ValidatedRequest's rules, as protovalidate reports it, or undefined: its
 * standard rule on the `message` field, or its CEL rule on the message itself.
 */
function violation(request) {
  if (request.message === "") {
    return {
      field: { elements: [{ fieldNumber: 1, fieldName: "message", fieldType: 9 }] },
      ruleId: "string.min_len",
      message: "value length must be at least 1 characters",
    };
  }
  if (request.message === "forbidden") {
    return { ruleId: "message.not_forbidden", message: 'message must not be "forbidden"' };
  }
  return undefined;
}

/** Fails the call with InvalidArgument and a buf.validate.Violations detail, as servers do. */
async function rejectRequest(stream, broken) {
  await stream.write(
    encodeStatusFrame({
      code: Code.InvalidArgument,
      message: `validation error: ${broken.ruleId}`,
      details: [
        {
          type: ViolationsSchema.typeName,
          value: marshalMessage(ViolationsSchema, { violations: [broken] }),
        },
      ],
    }),
  );
}

/**
 * EditionsEcho.Unary: the request's fields changed so that one the server failed to read cannot
 * come back unchanged, and the explicit ones set only when the request's were.
 */
async function editionsUnary(stream, done) {
  const request = await stream.readMessage(EditionsRequestSchema);
  const set = (name) => isFieldSet(request, EditionsRequestSchema.field[name]);
  const response = {
    textPresent: set("text"),
    count: request.count + 1,
    packed: request.expanded,
    expanded: request.packed,
    points: request.points.toReversed(),
  };
  if (set("text")) {
    response.text = request.text;
  }
  if (set("point")) {
    response.point = { x: request.point.y, y: request.point.x };
  }
  if (set("openLevel")) {
    response.openLevel = request.openLevel;
  }
  if (set("closedLevel")) {
    response.closedLevel = request.closedLevel;
  }
  await stream.writeMessage(EditionsResponseSchema, response);
  await done();
}

/**
 * EarlyDataEcho.Unary: echoes the message, and reports in `interop-early-data` whether the call ran
 * from 0-RTT early data. The fake streams stand in for a connection whose handshake completed
 * first, so it is always "0".
 */
async function earlyDataUnary(stream, done) {
  const request = await stream.readMessage(EchoRequestSchema);
  await stream.writeMessage(EchoResponseSchema, { message: request.message, index: 0 });
  await done(Code.Ok, "", { "interop-early-data": new TextEncoder().encode("0") });
}

async function validatedUnary(stream, done) {
  const request = await stream.readMessage(ValidatedRequestSchema);
  const broken = violation(request);
  if (broken !== undefined) {
    await rejectRequest(stream, broken);
    return;
  }
  await stream.writeMessage(EchoResponseSchema, { message: request.message, index: 0 });
  await done();
}

async function validatedClientStream(stream, done) {
  let message = "";
  let count = 0;
  for (
    let request;
    (request = await stream.readMessage(ValidatedRequestSchema)) !== null;
    count += 1
  ) {
    const broken = violation(request);
    if (broken !== undefined) {
      await rejectRequest(stream, broken);
      return;
    }
    message += request.message;
  }
  await stream.writeMessage(EchoResponseSchema, { message, index: count });
  await done();
}

async function echoUnary(stream, request, message, done) {
  if (message.failCode !== 0) {
    await done(message.failCode, message.failMessage);
    return;
  }
  const suffix = text.decode(request.metadata["interop-suffix"] ?? new Uint8Array());
  await stream.writeMessage(EchoResponseSchema, { message: message.message + suffix, index: 0 });
  await done();
}

async function clientStream(stream, done) {
  let message = "";
  let count = 0;
  for (let request; (request = await stream.readMessage(EchoRequestSchema)) !== null; count += 1) {
    if (request.failCode !== 0) {
      await done(request.failCode, request.failMessage);
      return;
    }
    message += request.message;
  }
  await stream.writeMessage(EchoResponseSchema, { message, index: count });
  await done();
}

async function serverStream(stream, request, done) {
  for (let index = 0; index < request.count; index += 1) {
    await stream.writeMessage(EchoResponseSchema, { message: request.message, index });
  }
  await done(request.failCode, request.failMessage);
}

/** A priority as the interop servers read it back: `u=<urgency>`, `, i` if incremental, or `none`. */
function describePriority(priority) {
  return priority === undefined
    ? "none"
    : `u=${priority.urgency}${priority.incremental ? ", i" : ""}`;
}

/** How long Echo.ServerStream waits for the priority it was told to wait for. */
const PriorityUpdateWaitMs = 5000;

/**
 * Echo.ServerStream with `interop-priority-update`: it answers with the call's priority, waits for
 * up to PriorityUpdateWaitMs until a PRIORITY_UPDATE makes it read `target`, and answers with the
 * priority then. It reads the request side, which the client holds open for its updates, in the
 * background, and ignores the request message.
 */
async function priorityServerStream(stream, priority, target, done) {
  let current = describePriority(priority);
  let reached;
  const changed = new Promise((resolve) => {
    reached = resolve;
  });
  const reading = (async () => {
    for (let frame; (frame = await stream.readFrame()) !== null;) {
      if (frame.type === FrameType.PriorityUpdate) {
        current = describePriority(RpcPriority.decode(frame.payload));
        if (current === target) {
          reached();
        }
      }
    }
  })();
  // The stream ends with the call, which may cancel this read.
  reading.catch(() => {});
  await stream.writeMessage(EchoResponseSchema, { message: current, index: 0 });
  if (current !== target) {
    let timer;
    await Promise.race([
      changed,
      reading.catch(() => {}),
      new Promise((resolve) => {
        timer = setTimeout(resolve, PriorityUpdateWaitMs);
      }),
    ]);
    clearTimeout(timer);
  }
  await stream.writeMessage(EchoResponseSchema, { message: current, index: 1 });
  await done();
}

/**
 * Echo.Bidi with `interop-priority-update`: it answers each request with the call's priority as it
 * read the request, which a PRIORITY_UPDATE before it changed, and its position.
 */
async function priorityBidi(stream, priority, _target, done) {
  let current = describePriority(priority);
  let index = 0;
  for (let frame; (frame = await stream.readFrame()) !== null;) {
    if (frame.type === FrameType.PriorityUpdate) {
      current = describePriority(RpcPriority.decode(frame.payload));
    } else if (frame.type === FrameType.Message) {
      await stream.writeMessage(EchoResponseSchema, { message: current, index });
      index += 1;
    }
  }
  await done();
}

/** How many echoes Echo.Bidi sends for a request: its count, but at least one. */
function echoes(request) {
  return Math.max(request.count, 1);
}

async function bidi(stream, done) {
  for (
    let index = 0, request;
    (request = await stream.readMessage(EchoRequestSchema)) !== null;
    index += 1
  ) {
    if (request.failCode !== 0) {
      await done(request.failCode, request.failMessage);
      return;
    }
    for (let i = 0; i < echoes(request); i += 1) {
      await stream.writeMessage(EchoResponseSchema, { message: request.message, index });
    }
  }
  await done();
}

/**
 * CompressedEcho.Bidi as the interop README specifies: Echo.Bidi with stream compression, whose
 * OK status reports how many requests arrived stream-compressed.
 */
async function compressedBidi(stream, streams, done) {
  try {
    for (let index = 0, frame; (frame = await stream.readFrame()) !== null; index += 1) {
      const message = unmarshalMessage(EchoRequestSchema, streams.receive(frame));
      if (message.failCode !== 0) {
        await stream.writeStatus(message.failCode, message.failMessage);
        return;
      }
      for (let i = 0; i < echoes(message); i += 1) {
        const response = marshalMessage(EchoResponseSchema, { message: message.message, index });
        await stream.write(encodeOutgoingFrame(streams.encode(response)));
      }
    }
    await done(Code.Ok, "", {
      "interop-stream-compressed-received": new TextEncoder().encode(String(streams.received)),
    });
  } finally {
    streams.close();
  }
}

/**
 * CompressedEcho.Plain as the interop README specifies: it echoes the text, decodes messages
 * without a dictionary (answering the query for ID 0), compresses the response so where the call
 * accepts it, and reports whether the request arrived compressed.
 */
async function compressedPlain(stream, request) {
  const frame = await stream.readFrame();
  const plain = new Map([[0, compression.plain]]);
  const compressed = frame.type === FrameType.ZstdMessage;
  const payload = compressed ? inflateMessage(plain, frame.payload, 1 << 22) : frame.payload;
  const { text: echoed } = unmarshalMessage(PlainMessageSchema, payload);
  const accepted = (request.acceptDictionaries ?? []).includes(0);
  const response = marshalMessage(PlainMessageSchema, { text: echoed });
  await stream.write(
    encodeOutgoingFrame(encodeMessage(response, accepted ? compression.plain : undefined)),
  );
  await stream.writeStatus(Code.Ok, "", {
    "interop-plain-compressed-received": new TextEncoder().encode(compressed ? "1" : "0"),
  });
}

/**
 * CompressedEcho.ClientStream as the interop README specifies: Echo.ClientStream with stream
 * compression.
 */
async function compressedClientStream(stream, streams, done) {
  try {
    let message = "";
    let count = 0;
    for (let frame; (frame = await stream.readFrame()) !== null; count += 1) {
      message += unmarshalMessage(EchoRequestSchema, streams.receive(frame)).message;
    }
    const response = marshalMessage(EchoResponseSchema, { message, index: count });
    await stream.write(encodeOutgoingFrame(streams.encode(response)));
    await done(Code.Ok, "", {
      "interop-stream-compressed-received": new TextEncoder().encode(String(streams.received)),
    });
  } finally {
    streams.close();
  }
}

/**
 * UnreliableEcho.Bidi as the interop README specifies. Requests arrive on the stream or, for a call
 * with a datagram flow, as datagrams from the session; responses to small requests go out as
 * datagrams on such a call, after the HEADERS serve() sends.
 */
async function unreliableBidi(stream, request, session) {
  const flow = Number(request.datagramFlow);
  const datagrams = flow === 0 ? undefined : session?.datagrams;
  const counts = { received: 0, datagrams: 0 };
  let work = Promise.resolve();

  const handle = (message, viaDatagram) => {
    counts.received += 1;
    counts.datagrams += viaDatagram ? 1 : 0;
    work = work.then(async () => {
      const responses = Array.from({ length: message.count }, (_, index) => ({
        message: message.message,
        index,
      }));
      if (datagrams !== undefined && message.message.length <= MaxDatagramResponse) {
        // One datagram holds all the responses to a request.
        datagrams.push(
          encodeDatagram(
            flow,
            responses.map((response) =>
              encodeMessage(marshalMessage(EchoResponseSchema, response)),
            ),
          ),
        );
        return;
      }
      for (const response of responses) {
        await stream.writeMessage(EchoResponseSchema, response);
      }
    });
  };

  const previousListener = datagrams?.onSend;
  if (datagrams !== undefined) {
    datagrams.onSend = (datagram) => {
      const decoded = decodeDatagram(datagram);
      if (decoded?.flow === flow) {
        for (const { payload } of decoded.messages) {
          handle(unmarshalMessage(EchoRequestSchema, payload), true);
        }
      }
    };
  }
  for (let message; (message = await stream.readMessage(EchoRequestSchema)) !== null;) {
    handle(message, false);
  }
  if (datagrams !== undefined) {
    datagrams.onSend = previousListener;
  }
  await work;
  await stream.writeStatus(Code.Ok, "", {
    "interop-received": new TextEncoder().encode(String(counts.received)),
    "interop-datagrams-received": new TextEncoder().encode(String(counts.datagrams)),
  });
}

/**
 * DroppableEcho.Bidi as the interop README specifies, for a call whose requests arrive on the
 * call's stream and on the message streams the client opens on `session.uni`. Nothing of the
 * responses is still being written when a request asks to supersede them, so that has nothing to
 * drop, and the responses all go on the call's stream, as the Erlang server's do over WebTransport.
 * A message stream the client reset is dropped, and the request ends once every one it ended was
 * read, which is what its STREAM_COUNT announces. A session carries the message streams of every
 * call on it, so the call reads only those of its own flow.
 */
async function droppableBidi(stream, request, session) {
  const counts = { received: 0, streams: 0 };
  let work = Promise.resolve();
  const handle = (message, onMessageStream) => {
    counts.received += 1;
    counts.streams += onMessageStream ? 1 : 0;
    work = work.then(async () => {
      for (let index = 0; index < message.count; index += 1) {
        await stream.writeMessage(EchoResponseSchema, { message: message.message, index });
      }
    });
  };

  const uni = session?.uni;
  const readers = [];
  const watch = (record) =>
    readers.push(
      record.ended.then(async () => {
        if (!record.closed) {
          return;
        }
        const result = await readMessageStream(readerOf([record.bytes]));
        if (result.kind === "message" && result.flow === Number(request.datagramFlow)) {
          handle(unmarshalMessage(EchoRequestSchema, result.frame.payload), true);
        }
      }),
    );
  if (uni !== undefined) {
    uni.opened.forEach(watch);
    uni.onOpen = watch;
  }
  for (let message; (message = await stream.readMessage(EchoRequestSchema)) !== null;) {
    handle(message, false);
  }
  await Promise.all(readers);
  if (uni !== undefined) {
    uni.onOpen = undefined;
  }
  await work;
  await stream.writeStatus(Code.Ok, "", {
    "interop-received": new TextEncoder().encode(String(counts.received)),
    "interop-message-streams-received": new TextEncoder().encode(String(counts.streams)),
  });
}
