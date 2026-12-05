// A call's priority: how it ranks against the other calls on its connection, with the meaning of
// RFC 9218's urgency and incremental parameters. Urgency runs from 0, most urgent, to 7, least
// urgent; at one urgency, calls that are not incremental go one at a time, in the order they
// started, ahead of the incremental calls, which share what is left in turns. A call without a
// priority ranks as urgency 3, incremental.
import { invalidArgument } from "./status.js";

/** The urgency of a priority that sets none, and the least urgent one. */
export const DefaultUrgency = 3;
export const MaxUrgency = 7;

/** The width of one urgency's band of send orders. */
const Band = 2 ** 24;
/** How many non-incremental calls a band orders before its sequence wraps. */
const Span = Band - 1;

/**
 * The priority `priority` describes, `{ urgency, incremental }`, with urgency an integer from 0
 * to 7 (larger values count as 7) and incremental false when left out, as in RFC 9218; undefined
 * for none. Anything else throws InvalidArgument.
 */
export function checkPriority(priority) {
  if (priority == null) {
    return undefined;
  }
  const { urgency = DefaultUrgency, incremental = false } = priority;
  if (typeof priority !== "object" || !Number.isInteger(urgency) || urgency < 0) {
    throw invalidArgument("priority urgency must be an integer from 0 to 7");
  }
  if (typeof incremental !== "boolean") {
    throw invalidArgument("priority incremental must be a boolean");
  }
  return { urgency: Math.min(urgency, MaxUrgency), incremental };
}

/** The non-incremental calls each transport ordered so far. */
const sequences = new WeakMap();

/**
 * The WebTransport `sendOrder` of a stream of `priority` on `transport`, a WebTransport session
 * or a Channel, whose streams send highest first and take turns at one send order. An urgency is
 * a band of 2^24 send orders, with urgency 3 at 0, the default, so a stream left alone ranks as
 * urgency 3, incremental. Incremental calls take the bottom of their band and share it; each
 * non-incremental call takes a send order above it that decreases with every non-incremental call
 * the transport orders, so they go one at a time in that order. The sequence wraps after 2^24 - 1
 * of them, and runs across a Channel's sessions, decreasing within each.
 */
export function sendOrder(transport, priority) {
  const band = (DefaultUrgency - priority.urgency) * Band;
  if (priority.incremental) {
    return band;
  }
  const n = sequences.get(transport) ?? 0;
  sequences.set(transport, (n + 1) % Span);
  return band + (Span - n);
}
