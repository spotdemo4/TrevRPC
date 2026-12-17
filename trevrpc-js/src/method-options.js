// How a client calls each method of a protobuf-es service descriptor: the method's kind, and how its
// `(trevrpc.method)` option (proto/trevrpc/options.proto) has its messages delivered, lets it
// compress them and ranks its calls. protoc-gen-es keeps the option in the descriptors it embeds,
// where protobuf-es leaves it as an unknown field of the method's options, so it is read from there without the generated
// extension.
import { BinaryReader, WireType } from "@bufbuild/protobuf/wire";

import { DefaultUrgency, MaxUrgency } from "./priority.js";
import { invalidArgument } from "./status.js";
import { RpcKind } from "./wire.js";

/** The field number of the `trevrpc.method` extension of google.protobuf.MethodOptions. */
const MethodOptionField = 58247;
/** The field number of `priority` in trevrpc.MethodOptions. */
const PriorityField = 6;

/** The fields of `trevrpc.MethodOptions` this runtime reads, by number; all are varints. */
const OptionFields = Object.freeze({
  __proto__: null,
  5: "compression",
  7: "requestDelivery",
  8: "responseDelivery",
  9: "earlyData",
});

/** `trevrpc.Compression` values. */
const Compression = Object.freeze({ Unspecified: 0, Message: 1, Stream: 2 });

/**
 * How a direction's messages travel, named for the `trevrpc.Delivery` values that select them
 * (see "Delivery" in the wiki's Protocol and Wire Format). A value this runtime does not know is
 * reliable.
 */
export const Delivery = Object.freeze({
  Reliable: "reliable",
  Droppable: "droppable",
  Unreliable: "unreliable",
});

/** `trevrpc.Delivery` values by number. */
const DeliveryByNumber = Object.freeze({
  __proto__: null,
  1: Delivery.Droppable,
  2: Delivery.Unreliable,
});

/**
 * Each protobuf-es `methodKind`: its kind as calls and interceptors name it, its `RpcKind` on the
 * wire, and which of its directions stream.
 */
const Kinds = Object.freeze({
  __proto__: null,
  unary: kind("unary", RpcKind.Unary, false, false),
  server_streaming: kind("serverStreaming", RpcKind.ServerStreaming, false, true),
  client_streaming: kind("clientStreaming", RpcKind.ClientStreaming, true, false),
  bidi_streaming: kind("bidirectionalStreaming", RpcKind.BidirectionalStreaming, true, true),
});

function kind(name, rpcKind, streamsRequest, streamsResponse) {
  return Object.freeze({ name, rpcKind, streamsRequest, streamsResponse });
}

/**
 * The call settings of `method`, a protobuf-es DescMethod, as calls read them:
 *
 * - `kind`, as calls and interceptors name it, `rpcKind`, its value on the wire, and
 *   `streamsRequest` and `streamsResponse`, whether the request and the response side stream.
 * - `requestDelivery` and `responseDelivery`, how each direction's messages travel, as a
 *   `Delivery`. The direction of a method that does not stream it is always reliable.
 * - `datagrams`, `{ send, receive }` for a method that marks a direction unreliable, else
 *   undefined: `send` for request messages, which needs `request_delivery: DELIVERY_UNRELIABLE`,
 *   and `receive` for response messages, which every such method with a streaming response
 *   accepts. A droppable direction has no datagrams.
 * - `messageStreams`, `{ send, receive }` for a method that marks a direction droppable or
 *   unreliable, else undefined: `send` for request messages, which need `request_delivery` other
 *   than reliable, and `receive` for response messages, which every such method with a streaming
 *   response accepts. A direction that is unreliable sends a message that does not fit a
 *   datagram on a message stream as well.
 * - `compressStream`, `{ requests, responses }`, the directions it may stream-compress, else
 *   undefined.
 * - `compress`, `{ requests, responses }`, the directions whose messages it may compress without a
 *   dictionary, else undefined.
 * - `priority`, `{ urgency, incremental }`, the default priority of its calls, else undefined.
 *
 * An option the method's kind cannot use throws InvalidArgument, as do an urgency above 7 and
 * `early_data` on a method whose requests stream.
 */
export function methodSettings(method) {
  const shape = Kinds[method.methodKind];
  const name = method.parent?.typeName ? `${method.parent.typeName}.${method.name}` : method.name;
  if (shape === undefined) {
    throw invalidArgument(`${name}: unsupported RPC kind ${JSON.stringify(method.methodKind)}`);
  }
  const options = trevrpcMethodOptions(method, name);
  checkDelivery(name, shape, options);
  const requestDelivery = deliveryOf(options.requestDelivery);
  const responseDelivery = deliveryOf(options.responseDelivery);
  const unreliableRequests = requestDelivery === Delivery.Unreliable;
  const unreliableResponses = responseDelivery === Delivery.Unreliable;
  const compression = compressionDirections(name, shape, options, method);
  if (options.priority !== undefined && options.priority.urgency > MaxUrgency) {
    throw invalidArgument(
      `${name}: priority urgency ${options.priority.urgency} is above ${MaxUrgency}`,
    );
  }
  // Browsers send no 0-RTT early data for WebTransport, so the option is only checked.
  if (options.earlyData !== 0 && shape.streamsRequest) {
    throw invalidArgument(`${name}: early_data requires a unary or server-streaming method`);
  }
  return {
    kind: shape.name,
    rpcKind: shape.rpcKind,
    streamsRequest: shape.streamsRequest,
    streamsResponse: shape.streamsResponse,
    requestDelivery,
    responseDelivery,
    datagrams:
      unreliableRequests || unreliableResponses
        ? { send: unreliableRequests, receive: shape.streamsResponse }
        : undefined,
    messageStreams:
      requestDelivery !== Delivery.Reliable || responseDelivery !== Delivery.Reliable
        ? { send: requestDelivery !== Delivery.Reliable, receive: shape.streamsResponse }
        : undefined,
    // Directions that are not reliable travel out of order, so they are not stream-compressed.
    compressStream: directions(
      compression.streamRequests && requestDelivery === Delivery.Reliable,
      compression.streamResponses && responseDelivery === Delivery.Reliable,
    ),
    compress: directions(compression.requests, compression.responses),
    priority: options.priority,
  };
}

/** `{ requests, responses }`, or undefined if neither is set. */
function directions(requests, responses) {
  return requests || responses ? { requests, responses } : undefined;
}

/** The `Delivery` of a `trevrpc.Delivery` number; reliable for zero and for values not known. */
function deliveryOf(number) {
  return DeliveryByNumber[number] ?? Delivery.Reliable;
}

/**
 * The method's `(trevrpc.method)` option, with unset fields zero, and `priority` undefined unless
 * it is set.
 */
function trevrpcMethodOptions(method, name) {
  const options = {
    requestDelivery: 0,
    responseDelivery: 0,
    compression: 0,
    earlyData: 0,
    priority: undefined,
  };
  for (const field of method.proto?.options?.$unknown ?? []) {
    if (field.no !== MethodOptionField) {
      continue;
    }
    try {
      if (field.wireType !== WireType.LengthDelimited) {
        throw new Error(`wire type ${field.wireType}`);
      }
      // A message-typed option may be split over several fields, which merge in order.
      const reader = new BinaryReader(new BinaryReader(field.data).bytes());
      while (reader.pos < reader.len) {
        const [number, wireType] = reader.tag();
        const key = OptionFields[number];
        if (key !== undefined) {
          if (wireType !== WireType.Varint) {
            throw new Error(`field ${number} has wire type ${wireType}`);
          }
          options[key] = reader.int32();
        } else if (number === PriorityField) {
          if (wireType !== WireType.LengthDelimited) {
            throw new Error(`field ${number} has wire type ${wireType}`);
          }
          options.priority = readPriority(reader.bytes(), options.priority);
        } else {
          reader.skip(wireType, number);
        }
      }
    } catch (error) {
      throw invalidArgument(`${name}: malformed trevrpc.method option: ${error.message}`, error);
    }
  }
  return options;
}

/**
 * A trevrpc.Priority message, merged over `previous` as protobuf merges a message field that
 * occurs again: urgency 1 (3 while unset) and incremental 2.
 */
function readPriority(bytes, previous = { urgency: DefaultUrgency, incremental: false }) {
  const priority = { ...previous };
  const reader = new BinaryReader(bytes);
  while (reader.pos < reader.len) {
    const [number, wireType] = reader.tag();
    if (number === 1 || number === 2) {
      if (wireType !== WireType.Varint) {
        throw new Error(`priority field ${number} has wire type ${wireType}`);
      }
      if (number === 1) {
        priority.urgency = reader.uint32();
      } else {
        priority.incremental = reader.bool();
      }
    } else {
      reader.skip(wireType, number);
    }
  }
  return priority;
}

/** Throws if a delivery other than reliable marks a direction that does not stream. */
function checkDelivery(name, shape, options) {
  if (deliveryOf(options.requestDelivery) !== Delivery.Reliable && !shape.streamsRequest) {
    throw invalidArgument(
      `${name}: request_delivery requires a client-streaming or bidirectional method`,
    );
  }
  if (deliveryOf(options.responseDelivery) !== Delivery.Reliable && !shape.streamsResponse) {
    throw invalidArgument(
      `${name}: response_delivery requires a server-streaming or bidirectional method`,
    );
  }
}

/**
 * The directions `compression` lets compress, `{ requests, responses, streamRequests,
 * streamResponses }`, leaving out message types with a field marked `debug_redact`.
 * `COMPRESSION_MESSAGE` compresses messages without a dictionary in both directions.
 * `COMPRESSION_STREAM` does too, for the messages outside the stream, and stream-compresses the
 * directions that stream; on a unary method it throws, as does a value this runtime does not know.
 */
function compressionDirections(name, shape, { compression }, method) {
  const none = { requests: false, responses: false, streamRequests: false, streamResponses: false };
  if (compression === Compression.Unspecified) {
    return none;
  }
  if (compression !== Compression.Message && compression !== Compression.Stream) {
    throw invalidArgument(`${name}: unknown compression ${compression}`);
  }
  const stream = compression === Compression.Stream;
  if (stream && !shape.streamsRequest && !shape.streamsResponse) {
    throw invalidArgument(`${name}: COMPRESSION_STREAM requires a streaming method`);
  }
  const requests = !hasRedactedField(method.input);
  const responses = !hasRedactedField(method.output);
  return {
    requests,
    responses,
    streamRequests: stream && requests && shape.streamsRequest,
    streamResponses: stream && responses && shape.streamsResponse,
  };
}

/** Whether each message type checked so far has a redacted field. */
const redacted = new WeakMap();

/**
 * Whether `message`, a DescMessage, has a field marked `debug_redact`, directly or in a
 * message-typed field (singular, repeated or a map value), however deeply nested.
 */
function hasRedactedField(message) {
  let found = redacted.get(message);
  if (found !== undefined) {
    return found;
  }
  // Every message type reachable from this one; a cycle is visited once.
  const reachable = new Set([message]);
  found = false;
  for (const type of reachable) {
    for (const field of type.fields) {
      if (field.proto?.options?.debugRedact === true) {
        found = true;
        break;
      }
      if (field.message !== undefined) {
        reachable.add(field.message);
      }
    }
    if (found) {
      break;
    }
  }
  redacted.set(message, found);
  return found;
}
