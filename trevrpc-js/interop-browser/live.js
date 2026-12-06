// What the live scenarios of the load benchmark (bench/README.md, "Live frames") measure, computed
// after the run from the frames each call received, so that nothing but the receiving runs during
// it. Times are microseconds since the Unix epoch by the wall clock, as integers.

/** The interval of the staleness samples, in microseconds: one per millisecond of the window. */
export const SampleUs = 1000;

/**
 * The staleness of the newest frame, in microseconds, at every millisecond of the window
 * [startUs, endUs): the instant minus the largest due time among the frames that arrived by it.
 * arrivals are [arrivedUs, dueUs] pairs, in any order. A frame older than one already received
 * changes nothing, and an instant before the first arrival has no sample.
 */
export function stalenessSamples(arrivals, startUs, endUs) {
  const ordered = [...arrivals].sort((a, b) => a[0] - b[0]);
  const samples = [];
  let newest;
  let next = 0;
  for (let at = startUs; at < endUs; at += SampleUs) {
    while (next < ordered.length && ordered[next][0] <= at) {
      newest = newest === undefined ? ordered[next][1] : Math.max(newest, ordered[next][1]);
      next++;
    }
    if (newest !== undefined) {
      samples.push(at - newest);
    }
  }
  return samples;
}

/**
 * The frames of a call that were due inside the window [startUs, endUs) and never arrived. call is
 * { began, ended, arrivals }: when it began and ended, if it did, and its frames as [arrivedUs,
 * dueUs, index]. Frame i was due i / rate seconds after the server started the call, which any
 * frame that arrived gives away (the call's own start, if none did). A call that ended early is
 * held to the frames due before it ended: the frames a failed call would have sent are not the
 * next call's.
 */
export function framesLost(call, rate, startUs, endUs) {
  const [, due, index] = call.arrivals[0] ?? [];
  const origin = call.arrivals.length > 0 ? due - (index * 1e6) / rate : call.began;
  const last = call.ended === undefined ? endUs : Math.min(endUs, call.ended);
  const first = Math.max(Math.ceil(((startUs - origin) * rate) / 1e6), 0);
  const after = Math.ceil(((last - origin) * rate) / 1e6);
  if (after <= first) {
    return 0;
  }
  const received = new Set();
  for (const [, , frame] of call.arrivals) {
    if (frame >= first && frame < after) {
      received.add(frame);
    }
  }
  return after - first - received.size;
}

/**
 * What one worker's calls measured in the window [startUs, endUs): the staleness samples in
 * microseconds, which follow the newest frame across the calls; the arrival times inside the
 * window, in order; and the frames lost.
 */
export function measureCalls(calls, rate, startUs, endUs) {
  const arrivals = calls.flatMap((call) => call.arrivals.map(([arrived, due]) => [arrived, due]));
  return {
    samples: stalenessSamples(arrivals, startUs, endUs),
    arrived: arrivals
      .map(([arrived]) => arrived)
      .filter((arrived) => arrived >= startUs && arrived < endUs)
      .sort((a, b) => a - b),
    lost: calls.reduce((lost, call) => lost + framesLost(call, rate, startUs, endUs), 0),
  };
}
