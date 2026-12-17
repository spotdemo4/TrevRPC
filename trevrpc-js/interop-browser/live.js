// What the live scenarios of the load benchmark (bench/README.md, "Live frames" and "Video frames")
// ask for and measure, computed after the run from the frames each call received, so that nothing
// but the receiving runs during it. Times are microseconds since the Unix epoch by the wall clock,
// as integers.
import { LiveShed } from "../build/interop/gen/live_bench_pb.js";
import { KeyframeScale, VideoScenarios } from "./bench-lanes.js";

/** Whether scenario is one of the video scenarios, whose frames are video-shaped. */
export function isVideo(scenario) {
  return VideoScenarios.includes(scenario);
}

/**
 * The frames of a group of pictures of the video scenarios at rate frames per second: a keyframe
 * a second, at least one.
 */
export function videoGop(rate) {
  return Math.max(Math.round(rate), 1);
}

/**
 * The LiveRequest of a live scenario's calls, as init for the client. The video scenarios ask for
 * a keyframe a second, KeyframeScale times as large as a delta frame: live-video supersedes only
 * the groups before each keyframe, live-video-layers sheds layer 1 before each delta frame too,
 * and live-video-urgent also sends keyframes at urgency 0.
 */
export function liveRequest({ scenario, size, rate }) {
  if (!isVideo(scenario)) {
    return { size, rate };
  }
  return {
    size,
    rate,
    gop: videoGop(rate),
    keyframeSize: size * KeyframeScale,
    shed: scenario === "live-video" ? LiveShed.KEYFRAMES : LiveShed.LAYERS,
    ...(scenario === "live-video-urgent" && { keyframeUrgency: 0 }),
  };
}

/**
 * The payload length of frame index of a call that made request: keyframeSize for the first frame
 * of each group of pictures, size for every other.
 */
export function liveFrameSize({ size, gop = 0, keyframeSize = 0 }, index) {
  return gop !== 0 && keyframeSize !== 0 && index % gop === 0 ? keyframeSize : size;
}

/**
 * The mean payload of the scenario's messages: size, but for the video scenarios, whose keyframes
 * are larger, the mean over a group of pictures.
 */
export function meanFrameSize({ scenario, size, rate }) {
  if (!isVideo(scenario)) {
    return size;
  }
  const gop = videoGop(rate);
  return (size * (gop - 1 + KeyframeScale)) / gop;
}

/** The interval of the staleness samples, in microseconds: one per millisecond of the window. */
const SampleUs = 1000;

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
 * Which of a call's frames were due inside the window [startUs, endUs): the call's origin, when
 * the server started it, and the indices [first, after) of the frames due inside. call is
 * { began, ended, arrivals }: when it began and ended, if it did, and its frames as [arrivedUs,
 * dueUs, index]. Frame i was due i / rate seconds after the server started the call, which any
 * frame that arrived gives away (the call's own start, if none did). A call that ended early is
 * held to the frames due before it ended: the frames a failed call would have sent are not the
 * next call's.
 */
function dueRange(call, rate, startUs, endUs) {
  const [, due, index] = call.arrivals[0] ?? [];
  const origin = call.arrivals.length > 0 ? due - (index * 1e6) / rate : call.began;
  const last = call.ended === undefined ? endUs : Math.min(endUs, call.ended);
  const first = Math.max(Math.ceil(((startUs - origin) * rate) / 1e6), 0);
  const after = Math.max(Math.ceil(((last - origin) * rate) / 1e6), first);
  return { origin, first, after };
}

/**
 * The frames of a call that were due inside the window [startUs, endUs) and never arrived, with
 * the frames due as dueRange says.
 */
export function framesLost(call, rate, startUs, endUs) {
  const { first, after } = dueRange(call, rate, startUs, endUs);
  const received = new Set();
  for (const [, , frame] of call.arrivals) {
    if (frame >= first && frame < after) {
      received.add(frame);
    }
  }
  return after - first - received.size;
}

/**
 * The frames of a call's arrivals, [arrivedUs, dueUs, index], that can be decoded, in the order
 * they could be, each as of the time it could be: when it and every frame it depends on had
 * arrived. The frames are video-shaped, in groups of pictures of gop frames (LiveRequest.gop in
 * interop/proto/live_bench.proto): a keyframe depends on nothing, a layer 0 delta frame on the
 * layer 0 frames before it in its group, back to the keyframe, and a layer 1 one on those up to the
 * layer 0 frame right before it. Frames that arrived at the same time keep their order of arrival.
 */
export function decodable(arrivals, gop) {
  const at = new Map(arrivals.map(([arrived, , index]) => [index, arrived]));
  const ready = new Map();
  const grouped = new Set();
  for (const index of at.keys()) {
    const first = index - (index % gop);
    if (grouped.has(first)) {
      continue;
    }
    grouped.add(first);
    // A frame is ready when it and the layer 0 frames before it in its group, the even positions,
    // have arrived: the latest of their arrivals. Frames after one that never arrived are not.
    let dependsOn = -Infinity;
    for (let position = 0; position < gop; position++) {
      const arrived = at.get(first + position);
      if (arrived === undefined && position % 2 === 0) {
        break;
      }
      if (arrived !== undefined) {
        const decoded = Math.max(arrived, dependsOn);
        ready.set(first + position, decoded);
        if (position % 2 === 0) {
          dependsOn = decoded;
        }
      }
    }
  }
  return arrivals
    .filter(([, , index]) => ready.has(index))
    .map(([, due, index]) => [ready.get(index), due, index])
    .sort((a, b) => a[0] - b[0]);
}

/**
 * How long after it was due each keyframe due inside the window [startUs, endUs) arrived, in
 * microseconds, and how many of those keyframes never arrived, from call's decodable arrivals,
 * [arrivedUs, dueUs, index], of frames in groups of gop. A keyframe that never arrived counts at
 * the end of its call less its due time, a lower bound: when the call ended, or cutoffUs for a
 * call that did not end by then. Its frames are due as dueRange says.
 */
export function keyframeLatencies(call, gop, rate, startUs, endUs, cutoffUs = endUs) {
  const { origin, first, after } = dueRange(call, rate, startUs, endUs);
  const arrived = new Map();
  for (const [at, , index] of call.arrivals) {
    if (index % gop === 0) {
      arrived.set(index, at);
    }
  }
  const ended = Math.min(call.ended ?? cutoffUs, cutoffUs);
  const latencies = [];
  let lost = 0;
  for (let index = Math.ceil(first / gop) * gop; index < after; index += gop) {
    const due = origin + (index * 1e6) / rate;
    const at = arrived.get(index);
    if (at === undefined) {
      lost++;
    }
    latencies.push((at ?? ended) - due);
  }
  return { latencies, lost };
}

/**
 * What one worker's calls measured in the window [startUs, endUs): the staleness samples in
 * microseconds, which follow the newest frame across the calls; the arrival times inside the
 * window, in order; and the frames lost. With gop, the frames are video-shaped (see decodable)
 * and count only once they can be decoded, so the samples, arrivals and frames lost are of the
 * frames that could be; then the result also has keyframes, how long after it was due each
 * keyframe due inside the window arrived, in microseconds, and keyframesLost, how many of them
 * never arrived (see keyframeLatencies, with cutoffUs).
 */
export function measureCalls(calls, rate, startUs, endUs, gop = 0, cutoffUs = endUs) {
  if (gop > 0) {
    const video = calls.map((call) => ({ ...call, arrivals: decodable(call.arrivals, gop) }));
    const measured = video.map((call) =>
      keyframeLatencies(call, gop, rate, startUs, endUs, cutoffUs),
    );
    return {
      ...measureCalls(video, rate, startUs, endUs),
      keyframes: measured.flatMap(({ latencies }) => latencies),
      keyframesLost: measured.reduce((lost, call) => lost + call.lost, 0),
    };
  }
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
