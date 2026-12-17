// Message options and supersede filters (see "Message Streams" in the wiki's Protocol and Wire
// Format): a sender tags each message of a droppable or unreliable direction with a group and a
// layer, so that a supersede can abandon some of the unfinished messages instead of all of them,
// and may give it an urgency of its own for its message stream. The options stay with the sender
// and are never sent.
import { MaxUrgency } from "./priority.js";

/** The highest layer: it is a byte. */
export const MaxLayer = 255;

/** The selection of a supersede without filters: every message, whatever its options. */
export const everything = Object.freeze({ beforeGroup: 0, fromLayer: 0 });

/**
 * The message options `options` describes, `{ group, layer }` and, with an urgency, `{ group, layer, urgency }`, with `group` and `layer`
 * non-negative integers (a safe one for the group, at most 255 for the layer) and 0 when left out,
 * and `urgency`, when given, an integer from 0, most urgent, to 7 (larger values count as 7, as a
 * call priority's urgency does) that the message's own stream takes in place of the call's, else
 * undefined. Undefined for the plain message, which is group 0 and layer 0 with the call's
 * priority, so that such a send allocates nothing. `undefined` and `null` mean no options, and
 * so does an `urgency` of either. Throws TypeError for what is not an options object or has a
 * field that is not an integer, and RangeError for a field out of range, a negative urgency
 * included.
 */
export function checkMessageOptions(options) {
  if (options == null) {
    return undefined;
  }
  if (typeof options !== "object") {
    throw new TypeError("message options must be an object like { group, layer }");
  }
  const { group = 0, layer = 0, urgency } = options;
  checkInteger("message options group", group, Number.MAX_SAFE_INTEGER);
  checkInteger("message options layer", layer, MaxLayer);
  if (urgency == null) {
    return group === 0 && layer === 0 ? undefined : { group, layer };
  }
  if (typeof urgency !== "number" || !Number.isInteger(urgency)) {
    throw new TypeError("message options urgency must be an integer");
  }
  if (urgency < 0) {
    throw new RangeError("message options urgency must be at least 0");
  }
  return { group, layer, urgency: Math.min(urgency, MaxUrgency) };
}

/**
 * The selection that `filters` make of the messages a supersede abandons, as `{ beforeGroup,
 * fromLayer }`: a message is selected when its group is below `beforeGroup` or its layer is
 * `fromLayer` or higher. Each filter is `{ beforeGroup: n }`, which selects the messages of the
 * groups below n, or `{ fromLayer: n }`, which selects those of layer n and above in every
 * group. Several filters select what any of them does, and none select every message. Throws
 * TypeError for a filter that is neither, and RangeError for a number out of range.
 */
export function supersedeSelection(filters) {
  if (filters.length === 0) {
    return everything;
  }
  // Nothing is below group 0, and no layer is 256 or higher.
  let beforeGroup = 0;
  let fromLayer = MaxLayer + 1;
  for (const filter of filters) {
    if (filter === null || typeof filter !== "object") {
      throw new TypeError("a supersede filter must be { beforeGroup: n } or { fromLayer: n }");
    }
    const keys = Object.keys(filter);
    if (keys.length !== 1 || (keys[0] !== "beforeGroup" && keys[0] !== "fromLayer")) {
      throw new TypeError("a supersede filter must be { beforeGroup: n } or { fromLayer: n }");
    }
    if (keys[0] === "beforeGroup") {
      checkInteger("supersede filter beforeGroup", filter.beforeGroup, Number.MAX_SAFE_INTEGER);
      beforeGroup = Math.max(beforeGroup, filter.beforeGroup);
    } else {
      checkInteger("supersede filter fromLayer", filter.fromLayer, MaxLayer);
      fromLayer = Math.min(fromLayer, filter.fromLayer);
    }
  }
  return { beforeGroup, fromLayer };
}

/**
 * Whether `selection`, from supersedeSelection(), selects a message sent with `options`, from
 * checkMessageOptions(), where undefined is group 0 and layer 0.
 */
export function selects(selection, options) {
  const { group = 0, layer = 0 } = options ?? {};
  return group < selection.beforeGroup || layer >= selection.fromLayer;
}

function checkInteger(name, value, max) {
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`${name} must be an integer`);
  }
  if (value < 0 || value > max) {
    throw new RangeError(`${name} must be from 0 to ${max}`);
  }
}
