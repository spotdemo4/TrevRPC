# Load benchmarks

`bench/` measures end-to-end throughput and latency of every native client
(Go, Rust, Erlang, Python and Swift) against every server over QUIC and QMux over TLS, plus each
of those languages' stock gRPC and Connect libraries over HTTP/2 as [baselines](baseline/README.md), and the browser client in Chromium next to connect-web,
gRPC-Web and plain JSON over `fetch` ([Browsers](#browsers)). Per-function microbenchmarks live in each runtime (`go test -bench` in
`trevrpc-go`, `cargo bench` in `trevrpc-rust`), which `bench/micro.py`
(`nix run .#trevrpc-bench-micro`) runs and compares across commits with
benchstat; see the wiki's Benchmarks page.

```text
nix run .#trevrpc-bench              # every pair, default matrix
nix run .#trevrpc-bench -- --scenarios unary,bidi --sizes 64,4096 --duration 10
nix run .#trevrpc-bench -- --netem 'delay 10ms' --netem 'delay 10ms loss 1%'
nix run .#trevrpc-bench -- --payload records --compressions none,gzip,zstd,dictionary,stream,stream-dictionary \
  --scenarios unary,client-stream,bidi --sizes 256,1024,4096
nix run .#trevrpc-bench -- --table comparison --repeat 3 --tolerance 3
nix run .#trevrpc-bench -- --scenarios unreliable-paced --concurrency 64 --rates 100,1000,10000
nix run .#trevrpc-bench -- --table browser --repeat 3 --tolerance 3
nix run .#trevrpc-bench -- --table validation --repeat 3 --tolerance 3
bench/run.py --server NAME=CMD... --client NAME=CMD... [--baseline LANGUAGE=CMD...] [--browser NAME...]
             [--table NAME]
             [--scenarios LIST] [--sizes LIST] [--concurrency LIST] [--connections LIST]
             [--metadata-sizes LIST] [--metadata-scopes LIST] [--payload repeat|records]
             [--compressions LIST] [--duration SECONDS] [--warmup SECONDS]
             [--messages N] [--rates LIST] [--pause SECONDS] [--validations LIST]
             [--client-validations LIST] [--repeat N] [--tolerance PERCENT] [--netem PROFILE...]
             [--out DIR]
bench/run.py ... --client android=CMD --android-emulator
bench/run.py --remote NAME=HOST:PORT --ca FILE [--server-name NAME] [--round-trip-ms MS]
             --client NAME=CMD... [--table NAME] [matrix options as above, but --netem]
```

The packaged `trevrpc-bench` runs the packaged Go and Rust servers and clients,
the Python client (`trevrpc-interop-python`, which has no server), the Swift client (`trevrpc-interop-swift`, which has no server either), the Go, Rust, Python and Swift [baselines](baseline/README.md), and on Linux Chromium's lanes, unless the command line names any
`--server`, `--client`, `--baseline`, or `--browser`, which then replace all four. Each baseline runs its gRPC client
against its gRPC server and its Connect client against its Connect server, and the Python and Swift baselines, which have
no server, run against the Go baseline's, which `--baseline go=CMD` must then name. Baseline clients and servers are named
after the protocol and the language, as `grpc-go` or `connect-rust`. The Erlang baseline (`trevrpc-bench-baseline-erlang`)
is not packaged in either, so name it as `--baseline erlang=trevrpc-bench-baseline-erlang`.
The Erlang interop executable (the `trevrpc-erlang-interop` package's
`trevrpc-interop-erlang`) is not packaged in, so name it, as in
`--server erlang=trevrpc-interop-erlang --client erlang=trevrpc-interop-erlang`. Its
client runs every scenario and compression mode, and reports no `wire_B/msg`. A browser
lane is skipped against a server that does not serve its transport.
`run.py` starts each server once, then runs every client over every transport
for every combination of scenario, size, metadata size and scope, and concurrency, and
runs the paced scenarios (`paced`, `unreliable-paced`, `paced-bulk` and `paced-background`) and the [live](#live-frames) ones once per rate in `--rates` (default 1000), `burst-stream` with the pause of `--pause` (default 1 second), and the
[validation scenarios](#validation) once per rule set in `--validations` (default `none`) and per value of `--client-validations` (default `off`). It prints a summary
table and writes one JSON object per run to `DIR/results.jsonl`; without
`--out`, `DIR` is a new `trevrpc-bench.*` directory under `$TMPDIR`. A run fails
when its client exits non-zero or reports errors. A run in which no operation completed and no message moved inside
the measured window, whether its calls failed or stalled, or whose client could not
connect, runs again up to twice, since on a machine busy with other work a short window may not fit
a single call, and over a lossy link one burst can hold a TCP handshake past a client's connect
timeout; every bench client says `could not connect` when connecting fails. A cell that
fails either way on every attempt still fails. Each retry prints why the run before it failed. Each run's client stderr is kept in `DIR/CELL.log`, and each
retry's in `DIR/CELL-retryN.log`; the baseline client logs the first failed call of each worker,
the Rust and Erlang clients how many operations failed with each of the five most frequent
reasons, and the Erlang client every time a channel loses its connection or gets a new one, with
its time from the start of the measured window.
Each server's stderr is kept in `DIR/server-NAME.log`. A benchmark with failed runs
ends with every failed cell, why it failed, the last lines of its log, and what the server logged
while it ran, so the reason survives logs cut to their last lines, as CI and Nix print them. A
server that does not exit within 10 seconds of the end of its cells gets `SIGQUIT`, on which a Go
server prints every goroutine's stack, and the end of its log is printed. A client still running
at its deadline, its warmup and duration plus 80 seconds, gets `SIGQUIT` too, and 5 seconds to print its goroutines to
its log before the runner kills it and fails the run as timed out; a timed-out run is not retried.

Timings depend on the machine and on whatever else is running; compare runs
from the same machine only. `--repeat N` (default 1) runs each cell up to N
times and reports the run with the median messages per second; its JSON object
adds `repeats`, every run's rate as `msgs_per_sec_runs`, and `failed_runs`, how
many runs had failed operations, and the summary's `spread%` column is the
range of those rates as a share of the median. The median comes from the runs
without failed operations when there are any: a run whose calls were still in
flight when its window ended counts them as failed and leaves them out of its
latencies. Each run logs to `CELL-rI.log`. Single runs on a shared machine can
be a third off, so use at least 3 before reading anything into one cell.
`--tolerance PERCENT` stops repeating a cell as soon as two of its runs without
failed operations differ by at most that share of the lower one, so steady
cells take two runs and noisy ones up to N.

`--table NAME` runs only the cells that one table of the wiki's Benchmarks page
reads, with that table's options (scenarios, sizes, concurrency, payload,
compression modes, netem profiles, messages, pause, duration) as defaults; explicit
flags still override them. The tables are in [`tables.py`](tables.py):
`comparison`, `compression`, `link`, `lossy`, `metadata`, `datagrams`,
`validation`, `browser`, `browser-compression`, `browser-lossy`, `access`, `coverage`, `priority`, `live` and `burst`.
`burst` runs `burst-stream` with `--pause 1` and `--messages 100`, for 20 s after 2 s of warmup
(see [`burst-stream`](#client)).
They refer to the packaged servers and clients
by name (`go`, `rust`, `python`, `swift`, the baselines' `grpc-go`, `connect-go`, `grpc-rust` and so on, and
`chromium`) and run each native TrevRPC client against its own runtime's server only, and the Python and Swift
clients against the Go server, and the baselines likewise. `comparison` and `lossy` run every language's
baselines, `link` Go's and Rust's, and the other tables Go's only. The Android client, `android` when named, also runs against
the Go server, and only the cells it runs. Nothing in CI gates on these numbers: the flake
check runs a very short matrix only to keep the tool working.

## Compression

`--payload records` replaces the default payload, the letter `x` repeated, with
[realistic messages](#payload) that differ from each other, so compression has
something real to work on. `--compressions LIST` (default `none`) then runs
every cell once per compression mode, on the transports that have it:

| Mode                | Transports        | What compresses                                                                                                                                                                                                                                                    |
| ------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `none`              | all               | nothing                                                                                                                                                                                                                                                            |
| `gzip`              | `grpc`, `connect` | each message on its own, with the library's gzip                                                                                                                                                                                                                   |
| `zstd`              | `grpc`, `connect` | each message on its own, with the library's zstd, or for Go a third-party codec (see [`baseline/go`](baseline/go/README.md))                                                                                                                                       |
| `dictionary`        | TrevRPC           | each message on its own, with TrevRPC's [dictionary compression](../wiki/Compression.md) and a trained dictionary                                                                                                                                                  |
| `stream`            | TrevRPC           | each streamed direction of a call with one zstd context ([stream compression](../wiki/Compression.md#stream-compression)), and every other message of 256 bytes or more on its own [without a dictionary](../wiki/Compression.md#compression-without-a-dictionary) |
| `stream-zstd`       | `quic`, `tcp`     | as `stream`, with [field compression](../wiki/Compression.md#field-compression) off, which `stream` adds where both peers implement it; only the Go, Rust, Python and Erlang clients run it                                                                        |
| `stream-dictionary` | TrevRPC           | stream compression, starting from the trained dictionary, and the other messages with it                                                                                                                                                                           |

Compression modes other than `none` run `unary`, `client-stream` and `bidi`
only; the `stream` modes call `CompressedEcho`, whose streaming methods allow
stream compression and whose `Unary` allows compression without a dictionary.
`server-stream` echoes one request message for every
response, and the `unreliable-*` scenarios carry their messages as datagrams,
so neither would show anything real. A mode never runs on a transport that
lacks it, nor on a baseline client whose library lacks it (`tables.BASELINE_CLIENTS` lists each
one's modes). The TrevRPC transports are `quic`, `tcp`, and the browsers'
`webtransport` and `websocket` lanes.

The trained dictionary comes from `payload.py`: `run.py` generates its training
samples, trains an 8 KiB dictionary with ID 2 using `zstd --train` (the result
is the same on every run), starts every TrevRPC server with `--dictionary`, and
passes it to the `dictionary` modes' clients. `wire_bytes_per_msg` is the
number to compare across modes: it counts what the client's connection actually
carried, framing and TLS included.

## Validation

`validation-unary` and `validation-client-stream` measure what
[request validation](../wiki/Go-Guide.md#request-validation) with `buf.validate` rules costs.
They are `unary` and `client-stream` against `trevrpc.interop.v1.ValidationBench`
([`validation_bench.proto`](../interop/proto/validation_bench.proto)), whose three request types
have the same fields and differ only in their rules. `--validations LIST` (default `none`) runs
each cell once per rule set:

| Rule set   | Request type           | Rules                                                                                                                                  |
| ---------- | ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `none`     | `BenchRequest`         | none, so the route is the same as on a server without a validator                                                                      |
| `standard` | `StandardBenchRequest` | standard rules on every field: a UUID, an email address, a value from a list, a range, labels with a length each, and a maximum length |
| `cel`      | `CelBenchRequest`      | the same standard rules and two CEL rules: one compares two fields, the other iterates over the labels                                 |

- Every request is the same realistic request around a `--size`-byte `message`, which keeps
  every rule; `--payload` fills `message` as it fills `EchoRequest.message`. The three request
  types have the same encoding, so every client sends the same bytes on the method of its rule
  set, and only the server's work differs between them: a `BenchRequest`, or with
  `--client-validation on`, the rule set's own type, which the client checks against its rules.
- The Go server checks each decoded request with `protovalidatetrevrpc`. The Rust server checks
  the encoded request with `trevrpc-protovalidate`, which decodes it a second time, into a
  dynamic message, to evaluate the rules. The Erlang server checks the encoded request with
  `trevrpc_protovalidate`, which decodes only the fields the rules read.
- Only the TrevRPC clients run them, natively over `quic` and `tcp` and in the browser over
  `webtransport` and `websocket`, without compression; the baselines and the browsers' fetch
  lanes have no validation.
- `--client-validations LIST` (default `off`) also runs each cell with `on`, for the clients that
  check requests themselves, as an application with client-side validation does. Each request is
  then checked twice, by the client before it sends it and by the server, so the difference from
  `off` is what checking on the client costs. Every TrevRPC client checks them with its runtime's
  request validation, as an application does: the Go client with `protovalidatetrevrpc` as its
  `DialOptions.Validator`, the Rust client with `trevrpc-protovalidate`'s request check, the
  Erlang client with `trevrpc_protovalidate` as its channel's `validator`, the Python client with
  `trevrpc.protovalidate.RequestValidator`, the Swift client with `TrevRPCProtoValidate`'s
  `ProtoValidateValidator` as its `ChannelOptions.validator`, the browser client with
  `@trevrpc/protovalidate`, and the Android client with
  [`zip.trev.trevrpc:protovalidate-javalite`](../trevrpc-kotlin/protovalidate-javalite), whose
  rules `protoc-gen-protovalidate-javalite` compiled with the client. The summary marks those
  cells `+client` in the `rules` column, as in `cel+client`.

## Live frames

`live` and `live-droppable` measure [message streams](../wiki/Protocol-and-Wire-Format.md#message-streams)
the way live video or state snapshots use them: a server sends a large frame on a fixed schedule,
each new frame makes the older ones worthless, and what counts is how stale the newest frame the
client has is, not how many frames arrive. They call `trevrpc.interop.v1.LiveBench`
([`live_bench.proto`](../interop/proto/live_bench.proto)) with `LiveRequest {size, rate}` from
`--size` and `--rate`: `live` its `Frames` method, whose frames stay on the call's stream, and
`live-droppable` its `DroppableFrames` method, whose frames are droppable.

- The server sends frame `i`, `Frame {index: i, due_unix_us, payload: size bytes}`, at `i / rate`
  seconds after the call started, `due_unix_us` being that time by its wall clock. A server
  behind its schedule sends the frames it owes at once, in order, each with its own
  `due_unix_us`; on `Frames` a send that waits for flow control holds the frames behind it back,
  as a live application writing to a reliable stream does. On `DroppableFrames` it supersedes
  the frames still being written right before sending each frame, so a frame that a loss holds
  up is abandoned once a newer one is due. It sends until the client cancels the call, and
  never ends it with a status of its own. It refuses a `rate` outside 0.001 to 1,000,000 frames
  per second, or a `size` above 4 MiB, with `INVALID_ARGUMENT`.
- Each worker makes one call for the whole run, from the start of the warmup until 500 ms after
  the end of the window, so that the frames due at the end of the window can still arrive, then
  cancels it. A call that fails counts one error, and the worker makes a new one.
- The client records, for every frame it receives, when it arrived by its wall clock and the
  frame's `due_unix_us`. After the run it computes the newest frame's staleness at every
  millisecond `t` of the measured window: `t` minus the largest `due_unix_us` among the frames
  that arrived by `t`. A frame older than one already received does not change it, and the
  instants before a worker's first frame arrived give no sample. So
  staleness is the age of the freshest frame the application could show, including the link's
  delay and the time a 100 KB frame takes to cross it, and a loss shows as a ramp that lasts
  until a newer frame gets through. The client and the server must share a wall clock, so these
  scenarios run on one machine only: `run.py` refuses them with `--remote`.
- `latency_us` holds the percentiles of those staleness samples, one per millisecond of the
  window per worker. `ops` and `msgs` count the frames that arrived inside the window, `lost`
  every frame due inside the window that had not arrived when the call was cancelled, whether it
  was superseded, reset, or still queued behind others (with the indices, over every call the
  worker made), and `slow` the samples staler than `--slow-us`. `rate` echoes `--rate`. `timeline` counts the frames that
  arrived in each interval. The result has no `wire_bytes_per_msg`.
- They run over `quic` and `tcp` and in the browsers' `webtransport` and `websocket` lanes,
  with `--compression none` and `--payload repeat` only. Over `tcp` and `websocket`, and from
  the Android client, which refuses them, frames have no message streams: `live-droppable`
  stays on the call's stream there and measures what `live` does. The baselines do not run
  them.

The `live` table runs both with one worker at two loads that one connection on these links carries
on average, about 1 MB/s, so that loss bursts rather than overload decide how stale frames get:
100 KiB frames at 10 per second and 16 KiB frames at 60 per second. It runs the TrevRPC
native clients over `quic` against their own server and Chromium over `webtransport`, over
`delay 10ms` and the `lossy` table's two burst-loss profiles; see the wiki's Benchmarks page
for what they show.

### Video frames

`live-video`, `live-video-layers` and `live-video-urgent` are `live-droppable` with frames shaped
like live video, where most frames depend on others. They call `DroppableFrames` with
`LiveRequest {size, rate, gop, keyframe_size, shed, keyframe_urgency}`: a group of pictures a
second (`gop` is `--rate` rounded, at least 1), whose first frame is a keyframe of four times
`--size` (`keyframe_size`), the others delta frames of `--size`. A delta frame at an odd position
in its group is of layer 1, which nothing depends on, and one at an even position of layer 0, which
depends on the layer 0 frames before it in the group, back to the keyframe; a layer 1 frame
depends on those up to the layer 0 frame right before it. The server sends each frame with its
group and layer as [message options](../wiki/Protocol-and-Wire-Format.md#sending-message-streams),
and supersedes as the scenario says:

- `live-video` (`LIVE_SHED_KEYFRAMES`): only the groups before a keyframe, right before sending it,
  as a sender without layers can.
- `live-video-layers` (`LIVE_SHED_LAYERS`): that, and layer 1 and above right before every delta
  frame, so the frames nothing depends on give way.
- `live-video-urgent`: `live-video-layers` with `keyframe_urgency: 0`, so that keyframes go on
  message streams of urgency 0, ahead of the delta frames the call still has queued, where the
  sender schedules streams by priority.

The client counts a frame only once it can be decoded: when it and every frame it depends on have
arrived, at the latest of their arrivals. Staleness (`latency_us`) is the age of the newest frame
that could be decoded, `ops` and `msgs` count the frames that could be decoded inside the window,
and `lost` every frame due inside the window that could not be decoded by the end of the call,
whether it, or a frame it depends on, was superseded, reset or still queued. They also report
`keyframe_us`, the percentiles of how long after it was due each keyframe due inside the window
arrived, which `run.py` shows as `key_p99us`. A keyframe that never arrived counts there at the
end of its call less its due time, a lower bound: when the call failed, or when the client
cancelled it 500 ms after the window (see above). `keyframes` counts the keyframes due inside the
window and `keyframes_lost` those of them that never arrived, which `run.py` shows as
`key_lost%`, and `bytes_per_sec` counts the mean frame of a group. A window needs to hold a
keyframe: a result whose window counted frames but holds no keyframe is refused.

The `video` table runs the three with one worker at 16 KiB frames and 60 a second, so 64 KiB
keyframes, on the cells and links of the `live` table; see the wiki's Benchmarks page for what
they show.

## Network emulation

Loopback has no loss and almost no latency, so on its own it cannot show what
QUIC is for. `--netem PROFILE` runs the whole benchmark inside new user and
network namespaces (Linux only, without root) whose loopback link applies
[netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html) with
`PROFILE`'s arguments, such as `delay 10ms loss 1%`. Given more than once, it
runs the matrix once per profile against the same servers. The summary prints
one table per profile, and each JSON record carries the profile as `netem`.

- Only what goes to and from the servers' ports, over IPv4 or IPv6, crosses
  the emulated link: everything else on the namespace's loopback, such as
  adb's traffic to an [Android emulator](#android-emulator), or a browser
  loading its page, goes past it.
- Every packet crosses the link once, in either direction, so `delay 10ms`
  is a 20 ms round trip and `loss 1%` drops 1% of the packets each way.
- `loss 1%` drops packets independently, which real links rarely do: Wi-Fi
  and cellular retransmit below IP, so their losses show up as delay, and what
  is lost goes in bursts. netem's Gilbert-Elliott model, `loss gemodel P R
  1-H 1-K`, drops in bursts: it enters a bad state with probability `P` per
  packet, leaves it with probability `R`, and loses `1-H` of the packets in it
  (`1-K` in the good state). The `lossy` table runs two such profiles, of
  about 1% and 3% loss, as stress tests of loss recovery.
- The link has a 1500-byte MTU. A `tbf` qdisc in front of netem segments TCP
  and UDP offload (TSO and GSO) super-packets into frames, as a NIC does, so
  loss applies to each frame. Otherwise netem would drop up to 64 KB of TCP,
  or a QUIC stack's whole batch of datagrams, as one packet. Segmenting caps
  the link at roughly 8 Gbit/s.
- netem's queue holds 1,000,000 packets, so delay alone never drops any. A
  `limit` in the profile overrides it, which matters with `rate`: a queue
  that deep in front of a slow rate adds seconds of delay.
- Both directions share one queue, so a `rate` caps what they carry
  together, as on Wi-Fi, where they share the medium. A profile splits them
  with sections that add arguments for one direction, after the shared ones:
  `delay 30ms up rate 5mbit limit 450 down rate 20mbit limit 1700` is a
  60 ms round trip with 5 Mbit/s from client to server and 20 Mbit/s back,
  each behind its own queue, as on a cellular link. netem takes the last of a
  repeated option, so a section can also override a shared one. Packets the
  servers send go to the `down` queue by their source port, and the
  namespace reserves the servers' ports so that no client sends from one.
- Three timed sections, anywhere in a profile, act for `DURATION` out of each
  `PERIOD`, the first starting half a period after the client does; those
  that would end after the measured window are left out:
  - `outage DURATION every PERIOD` drops every packet to and from the servers,
    as when a laptop roams between access points: `outage 400ms every 5s`.
  - `pause DURATION every PERIOD` holds every packet in both directions and
    lets them go when it ends, as a cellular handover does when the network
    forwards what the old cell held to the new one: `pause 170ms every 5s`.
    The profile gets a `plug` qdisc under each netem.
  - `episode DURATION every PERIOD NETEM_ARGS` adds `NETEM_ARGS` to both
    directions for the duration, up to the next section, by changing the
    netems in place, which keeps the packets they hold: `episode 4s every
    10s slot distribution pareto 10ms 60ms`. A change keeps the options netem
    sends as attributes of their own when new arguments leave them out: a
    `rate`, `slot`s, a `delay`'s `distribution` (a `slot`'s is part of the
    slot), a loss model (`gemodel` or `state`) and `ecn`. So an episode may only change those where the profile
    sets them, which its end restores. Its arguments end at the next section,
    after which words go where they went before it.
- `trace NAME [from OFFSET]` steps each direction's rate, every 100 ms,
  through a recorded trace of a link's capacity, starting `OFFSET` into it
  (default 0) when the client starts, and repeating it, until the runner's
  deadline for the client: calls still running after the measured window
  meet the link the trace has then, rather than its rate at the window's end,
  which may carry nothing for good (the profile in the `access` table ends
  its window inside a 4.7 s uplink gap, which would never end). `NAME.up` and
  `NAME.down` are in the directory of `$TREVRPC_BENCH_TRACES`, as Mahimahi
  writes them: each line is the millisecond of an opportunity to carry
  1500 bytes. The packaged runner has Mahimahi's `Verizon-LTE-driving`
  ([`traces.nix`](traces.nix)). The rates go to a `tbf`, the shaper, under
  each direction's netem, not to the netem: netem gives each packet its time
  to leave when it arrives, behind the packets queued ahead of it, so what
  queued while the trace's capacity was near zero would keep that pace after
  it rose, while a tbf lets the packets it holds go at the rate of the
  moment. The netem delays each packet before the shaper queues it, so the
  wait in the queue adds to the delay, and counts what the shaper holds
  against its `limit`, which so bounds the direction's queue. A step without
  capacity carries almost nothing. tc runs no qdisc when it changes one, so
  each change also releases a `plug` under the shaper, which runs them: a
  tbf holding a packet would otherwise wait for a timer set at the old rate.
  A trace splits the directions, sets their rates, so its profile has no
  `rate`, and cannot go with an episode or, as it uses the plugs, a pause.
- The runner builds the profile's qdiscs anew before each run of a client,
  so no run starts behind the queue, or at the trace's rate, that the run
  before it left.
- `Link.configure` tries every profile's changes once before any benchmark
  runs: blocking and releasing its plugs, an episode and its end, and its
  trace's first step, as it adds and deletes each kind of filter once.
- The `access` table runs profiles of Wi-Fi, roaming Wi-Fi, LTE, LTE on the
  road (the trace) and 5G on the move ([`tables.py`](tables.py) cites the
  measurements behind each), with the same cells as `lossy`. Both, and
  `browser-lossy`, run 20 s windows after 3 s of warmup: deep queues take
  seconds to settle, and in 10 s windows, cells with outages swung by up to a
  quarter between runs, and cells over TCP at about 3% burst loss by up to 15
  times. The `coverage` table runs LTE at its 5th percentile, where 64
  workers complete nothing, with one and four.
- Over a link with a delay, the runner asks every client for its `slow` count
  with `--slow-us` set to twice the link's round trip (the delays of both
  directions, without jitter, slots or queueing), and the summary's `late%`
  column is the share of operations that took longer, or for the paced
  scenarios the share of messages that did or never arrived in time. Only
  the scenarios whose operation is one round trip (`unary`, `bidi`,
  `validation-unary` and the paced ones) count late operations: a streaming
  call takes as long as its messages need.
- Over a link with outages or pauses, the runner also asks for a `timeline` and
  records when each ran, by the wall clock. The summary's `recov_ms` column is
  the median, over the outages, of how long the client took to get back to
  full throughput: from the end of the outage to the start of the first
  quarter second whose rate is 90% of the rate in the second before the
  outage. An outage without a second of the window before it is left out, and
  one the client does not recover from before the next outage, or the end of
  the window, counts as lasting until then. The JSON adds `recovery_ms` and
  every outage's as `recoveries_ms`.
- Size streaming operations to the link. With loss one connection carries
  far less: at a 20 ms round trip and 1% loss, roughly 1 MB/s. The default
  100 messages per call from 64 workers is 6.4 MB per round at 1 KiB, which
  outlasts a 5 s window. The run still counts the messages that moved inside
  it, but no call finishes there, so it reports `ops` 0 and no latency. Lower
  `--messages` or raise `--duration` to measure whole calls.
- Under loss, `unreliable-server-stream` and `unreliable-client-stream` lose
  far more than the link drops. Loss shrinks the congestion window, and a
  sender that blasts datagrams faster than the window allows has the excess
  dropped by its QUIC stack. `unreliable-paced` sends at a fixed rate instead,
  so as long as the window carries that rate, what it loses is what the link
  drops, twice over, since each message crosses it there and back. Keep
  `concurrency × rate × size` well under what one connection carries: at
  roughly 1 MB/s, 64 workers sending 25 messages of 1 KiB a second queue until
  every echo is late, over TCP as well.

### Android emulator

`--android-emulator` boots an Android emulator for the client named
`android`, inside the namespace of `--netem`, so that the Android client runs
over the emulated link like the others. It runs the client's command with
`emulator`, which `trevrpc-bench-android` from
`.#trevrpc-kotlin.benchAndroidEmulator` has (x86_64 Linux with KVM; the
emulator SDK and its system image take about 8 GB):

```sh
EMULATOR=$(nix build --no-link --print-out-paths .#trevrpc-kotlin.benchAndroidEmulator)/bin/trevrpc-bench-android
nix run .#trevrpc-bench -- --table access \
  --server go=$GO_INTEROP --client go=$GO_INTEROP --client android=$EMULATOR --android-emulator
```

- The emulator boots once per run of the runner, before the servers start:
  a cold boot, two reboots to trust the runner's certificate, which is then
  also valid for `10.0.2.2`, the emulator's alias for its host, and installing
  the client's APKs. That takes a few minutes, and the scratch directory needs
  6 GiB free. Its logs go to `DIR/android-emulator` and its command's stderr to
  `DIR/emulator-android.log`.
- The command prints the environment the client runs with: the emulator's adb
  server and serial, and the alias, which the client dials in place of
  `127.0.0.1`. It runs until its stdin reaches EOF, as a server does, then
  shuts the emulator down.
- The client calls over HTTP/3 and HTTP/2, so it gets the server's `http3` and
  `http2` ports, and skips the transport whose port the server does not
  report.
- adb's traffic to the emulator stays off the emulated link, so it costs the
  link nothing and runs at loopback speed even at the `coverage` profile's
  38 kbit/s.
- The emulator adds its own path: QEMU's user-mode networking, which carries
  the guest's packets over sockets on the host, and a guest on a software GPU.
  So the emulated Android numbers measure the emulator as well as Cronet.

### Real networks

The `access` and `coverage` profiles come from published measurements. Now
and then, check them against real networks: run their cells over real Wi-Fi
and cellular, then again under the matching profile with its delay set to the
round trip you measured, and see whether the emulated results land where the
real ones do. Real networks change with the time of day, the place and other
people's traffic, so this checks the profiles and gates nothing. Runs from
different days or places can't be compared with each other.

Run the real cells from a phone with the Android client,
`trevrpc-bench-android` (`.#trevrpc-kotlin.benchAndroid`, built on x86_64
Linux), which calls through Cronet as an app does. On Wi-Fi, connect the phone
to the access point; on cellular, turn its Wi-Fi off. Without a phone, run the
Go client from a laptop: on Wi-Fi, connect the laptop to the access point; on
cellular, tether it to a phone over USB, not the phone's Wi-Fi hotspot, which
would put a Wi-Fi link in front of the cellular one. That measures the
network, but not what an app sees through Cronet, and some plans throttle
tethered traffic apart from the phone's own, so note the plan.

1. Serve from a public host close to the client, so that the path beyond the
   access network adds little, with a certificate for the host's name that
   the phone trusts without root, such as one from ACME. The Go server serves
   QUIC and QMux, HTTP/3 and HTTP/2 on the same port number, over UDP and TCP,
   so open both. It runs until its stdin reaches EOF, so under `nohup`,
   systemd or `ssh -f`, where stdin is closed or `/dev/null`, it would stop
   at once; feed it a stdin that stays open:

   ```sh
   GO_INTEROP=$(nix build --no-link --print-out-paths .#trevrpc-go-interop)/bin/trevrpc-interop-go
   sleep infinity | $GO_INTEROP server --cert fullchain.pem --key privkey.pem --host 0.0.0.0 --port 4433
   ```

2. From the client, measure the idle round trip, with nothing else using the
   network: the minimum of `ping -c 200 -i 0.2 HOST`, on a phone through
   `adb shell`, is the base round trip `R`. Note the access network: the
   Wi-Fi standard and signal strength, or the cellular technology (LTE, 5G NSA
   or SA) and the RSRP the phone shows. On cellular, also measure what each
   direction carries, for example with `iperf3 -c HOST` and `iperf3 -c HOST -R`
   against `iperf3 -s` on the host, from a laptop tethered to the phone.

3. Run the profile's cells against the server with `--remote`, which replaces
   the servers the runner would start, at least three times, at different
   times, each into an `--out` of its own. Pass `--ca` a CA bundle that holds
   the certificate's issuer, such as the system's (the Android client takes
   it but trusts what the phone trusts), and `--round-trip-ms` `R`, from which
   the runner counts late operations as it does over an emulated link. Connect
   the phone over USB with USB debugging on (`ANDROID_SERIAL` picks one of
   several devices), keep its screen on, and install the client's APKs first,
   which takes longer than a cell may the first time. With `R` = 34 ms:

   ```sh
   ANDROID=$(nix build --no-link --print-out-paths .#trevrpc-kotlin.benchAndroid)/bin/trevrpc-bench-android
   adb shell svc power stayon usb
   $ANDROID install
   nix run .#trevrpc-bench -- --table access --remote go=HOST:4433 \
     --ca /etc/ssl/certs/ca-certificates.crt --round-trip-ms 34 \
     --client android=$ANDROID --out real-wifi-1
   ```

   For the Go client, name `--client go=$GO_INTEROP` instead, or as well. The
   Android client runs every scenario of the table but `unreliable-paced`
   (Cronet has no datagrams), over HTTP/3 for `quic` and over HTTP/2 with
   QUIC off for `tcp`, which its records name `http3` and `http2`. Before each
   run it checks that Cronet calls over the protocol asked for, since Cronet
   falls back to HTTP/2 silently where UDP is blocked; if not, the cell fails
   as one that could not connect. Where the signal is poor, run
   `--table coverage` the same way.

4. Run the same cells under the profile, with its `delay` set to `R / 2`,
   which each direction adds. For cellular, also set each direction's `rate`
   to what it carried. An explicit `--netem` replaces the table's profiles,
   and naming only the Go server and client leaves out the others:

   ```sh
   nix run .#trevrpc-bench -- --table access --repeat 3 \
     --server go=$GO_INTEROP --client go=$GO_INTEROP \
     --netem 'delay 17ms rate 100mbit limit 1000 slot distribution pareto 0.2ms 1ms episode 4s every 10s slot distribution pareto 10ms 60ms'
   ```

   Name the Android client too, on an emulator the runner boots inside its
   namespace (see [Android emulator](#android-emulator)), so that Cronet is
   compared with Cronet: the Go client alone would mix Cronet's behavior with
   quic-go's. The emulator adds its own path, so compare the Go client's
   numbers on both sides too.

5. For each cell, compare the messages per second, the p50, p90 and p99, and
   `late%`. Both sides write `results.jsonl` in their `--out` directory, whose
   records have the percentiles in `latency_us`, and print the summary table,
   which has `late%` but no p90. A real run's records also carry the server's
   address as `remote` and `R` as `round_trip_ms`; an emulated cell's record is
   the run with the median messages per second of its repeats. If a profile's
   numbers fall outside the range of the real runs by more than the real runs
   differ from each other, file an issue with both sets of results, the access
   network, where and when the runs were made, and `R`.

## Browsers

`--browser chromium` (or `firefox`) runs a browser's lanes through
`trevrpc-interop-browser bench` from `trevrpc-js`, which opens a page in the
browser with Playwright, runs one cell there, and prints the [client](#client)
result line. Its lanes, as the `transport` column names them:

| Lane             | Client                         | Server                                          | Scenarios                                     |
| ---------------- | ------------------------------ | ----------------------------------------------- | --------------------------------------------- |
| `webtransport`   | trevrpc-js over WebTransport   | every TrevRPC server                            | the four Echo, burst-stream, live, validation |
| `websocket`      | trevrpc-js, QMux on WebSocket  | every TrevRPC server                            | the four Echo, burst-stream, live, validation |
| `connect-web`    | connect-web, HTTP/2            | the Go baseline's Connect server (`connect-go`) | unary, server-stream                          |
| `connect-web-h3` | connect-web, HTTP/3            | the Go baseline's Connect server (`connect-go`) | unary, server-stream                          |
| `grpc-web`       | connect-web's gRPC-Web, HTTP/2 | the Go baseline's Connect server (`connect-go`) | unary, server-stream                          |
| `json`           | `fetch` and JSON, HTTP/2       | the Go baseline's JSON API (`connect-go`)       | unary, server-stream                          |
| `json-h3`        | `fetch` and JSON, HTTP/3       | the Go baseline's JSON API (`connect-go`)       | unary, server-stream                          |

- The four Echo scenarios are `unary`, `server-stream`, `client-stream`, and
  `bidi`; the TrevRPC lanes also run `burst-stream`, the [live](#live-frames) scenarios and the
  [validation](#validation) scenarios, with or without the client checking the requests. connect-web, gRPC-Web and JSON call through `fetch`, which cannot
  stream a request, so they run `unary` and `server-stream` only.
- The JSON lanes are how most web apps get data from their server, with no RPC
  framework: the page posts `JSON.stringify` of the request and reads
  `response.json()`, and the server is a `net/http` handler with
  `encoding/json`. `server-stream` answers with newline-delimited JSON, one
  line per message, which the page parses as the body arrives. The message is a
  JSON string, so the `records` payload's quotes are escaped on the wire. Browsers run no
  datagram or paced cells, and send metadata per call only.
- Both payloads run on every lane. Only the TrevRPC lanes compress, in the
  `dictionary`, `stream` and `stream-dictionary` [modes](#compression) as the
  native clients do (with `--dictionary`), with the zstd codec trevrpc-js runs
  as WebAssembly on the page's thread.
- Every worker shares one channel, or one connect-web transport, in one page;
  the JSON lanes' `fetch` calls share the browser's connection to the server.
  Before warming up, each run checks that it really runs over its lane: the
  channel's transport, or the HTTP version of a first call.
- Chromium reaches the Connect server and its JSON API over HTTP/3 because it is told to
  (`--origin-to-force-quic-on`) and trusts the certificate by its public key;
  it ignores Alt-Svc from a server whose certificate it does not trust.
- The page is served from a loopback origin of its own, so the Connect server
  answers CORS requests. It is cross-origin isolated, which gives its timers
  5 µs resolution instead of 100 µs.
- Browsers expose no byte counts, so the lanes report no `wire_B/msg`.
- The numbers measure the browser as much as the protocol: Chromium's network
  service runs in a process of its own, and the client runs on the page's one
  JavaScript thread.

## Server

Servers are the interop executables' `server` subcommand (see
[`interop/README.md`](../interop/README.md)) serving `trevrpc.interop.v1.Echo`, `trevrpc.interop.v1.UnreliableEcho`, `trevrpc.interop.v1.CompressedEcho`, `trevrpc.interop.v1.ValidationBench` and `trevrpc.interop.v1.LiveBench`,
started with `--dictionary` and the [trained dictionary](#compression).
The [baselines](baseline/README.md) with a server, Go's, Rust's and Erlang's, follow the same
contract: each serves the same `Echo` service over gRPC and, except Erlang's, over the Connect
protocol (both HTTP/2 over TLS, on separate ports), prints its ports as `{"grpc":<port>,"connect":<port>}`
once it is accepting, and exits when its stdin reaches EOF. It accepts its library's compressions and
compresses its responses with the encoding of the request. Go's also serves Connect over HTTP/3 on the
UDP port of the same number, which it reports as `connect_h3`, for browsers.

Servers must not log per RPC while benchmarking, and must not cap the message
count or cumulative size of a stream, since `bidi` workers keep one stream open
for the whole run.

## Client

```text
<binary> bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>
               [--server-name localhost] --transport quic|tcp|grpc|connect
               --scenario unary|server-stream|client-stream|bidi|unreliable-server-stream|unreliable-client-stream|paced|unreliable-paced|paced-bulk|paced-background|burst-stream|validation-unary|validation-client-stream|live|live-droppable|live-video|live-video-layers|live-video-urgent
               [--size BYTES] [--concurrency N] [--connections N] [--duration SECONDS]
               [--warmup SECONDS] [--messages N] [--rate N] [--pause SECONDS] [--metadata-size BYTES]
               [--metadata-scope call|connection] [--payload repeat|records] [--compression MODE] [--dictionary FILE]
               [--validation none|standard|cel] [--client-validation off|on]
               [--slow-us MICROSECONDS] [--timeline-ms MILLISECONDS]
```

- `--transport quic` dials native QUIC at `--addr`. `--transport tcp` dials
  QMux over TLS at `--tcp-addr`. `--transport grpc` and `--transport connect`
  are a baseline's gRPC and Connect clients at `--addr`. Every worker shares
  one channel, which uses one connection, except that a TrevRPC client uses
  its runtime's defaults: the Rust, Erlang and Swift channels spread QUIC
  calls over several connections (see the Rust guide).
- The Python client runs every worker as a task on one asyncio event loop,
  which also runs its connections: aioquic processes every QUIC packet in
  Python, so its cells measure what one Python thread carries. Its QUIC
  connections count their UDP payload bytes for `wire_B/msg`; over QMux it
  reports none, like the other QMux clients.
- The Swift client, `trevrpc-interop-swift bench` from `trevrpc-swift`, runs every
  worker as a task on Swift's global concurrent executor, and its connections on
  swift-nio's event loops, over native QUIC with swift-nio-quic and QMux with
  swift-nio-ssl. It runs every scenario and compression mode, and reports no
  `wire_B/msg`: its connection stats count no bytes received.
- The Android client, `trevrpc-bench-android` from `trevrpc-kotlin`, runs the
  cell on a phone or emulator that adb reaches, over Cronet: `--transport quic`
  is HTTP/3 and `tcp` HTTP/2 with QUIC off. It needs a server whose
  certificate the device trusts, so it runs against `--remote` servers (see
  [Real networks](#real-networks)), where it connects to `--server-name`,
  which must be the host of the address, or on an emulator the runner boots
  (see [Android emulator](#android-emulator)). It runs `unary`, `server-stream`,
  `client-stream`, `bidi`, `paced`, `burst-stream`, `validation-unary` and
  `validation-client-stream` over one connection with the `repeat` payload and no compression,
  refuses other cells with exit status 2, and reports no `wire_B/msg`.
- `--size` (default 64) is the length of `EchoRequest.message` in bytes.
- `--concurrency` (default 1) is the number of workers, each with exactly one
  call or stream in flight.
- `--connections` (default 1) gives the workers that many channels, each
  with its own endpoint and connections, which they take in turn, as that
  many clients would. One connection measures what one connection carries:
  quic-go and the Go QMux session process each connection's packets on one
  goroutine. Several measure what the server carries. It must not exceed
  `--concurrency`; the baselines take only 1, and `run.py --connections`
  runs other counts on the TrevRPC transports only.
- `--warmup` (default 1) seconds run before measuring; `--duration` (default 5) seconds are measured. Durations accept fractions. An operation
  counts (`ops`, its latency, `errors`, `lost`, `slow`) when it finishes inside the
  measured window, whenever it started. A message counts in `msgs` when it moves inside
  the window, whenever its operation started or finished, provided the operation
  succeeds: a `server-stream` or `unreliable-server-stream` response when it is
  received, a `client-stream` or `validation-client-stream` request when it is sent.
  The messages of the other scenarios move when their operation finishes: a `unary`
  call and a `bidi` round trip carry one, and an `unreliable-client-stream` call
  learns how many it delivered only from its status. So a streaming call longer than
  the window still counts what it moved there, as a worker's operations in lockstep
  with other workers' do, all finishing together.
- `--metadata-size` (default 0) adds one request metadata entry, `bench-pad`,
  with a value of that many bytes to every call, to measure the cost of
  per-call metadata such as a bearer token. The baselines send it as gRPC
  metadata or as a Connect request header. With `0`, calls carry no metadata. The maximum is 8192, the
  TrevRPC per-value metadata limit.
- `--metadata-scope` (default `call`) says where `bench-pad` goes: with
  `connection`, a TrevRPC client sets it as the channel's
  [connection metadata](../wiki/Protocol-and-Wire-Format.md#connection-metadata),
  which crosses each connection in its first calls instead of in every call.
  The baselines only take `call`. `run.py --metadata-scopes` runs
  `connection` only for cells with metadata, on the TrevRPC transports, and
  marks their metadata size with a `c` in its summary.
- `--messages` (default 100) is the number of messages per streaming call, and
  per burst of `burst-stream`. The `client-stream` response is
  `messages × size` bytes, so that product must stay under the 4 MiB frame limit.
- `--min-quic-connections` (Rust, Erlang and Swift clients, default 1) sets
  `ChannelConfig::with_min_quic_connections`, the Erlang channel's
  `min_quic_connections`, or the Swift channel's `minQUICConnections`: the
  channel opens that many QUIC connections when it connects and spreads every
  call over them.
- `--max-quic-connections` (Erlang and Swift clients) sets the Erlang
  channel's `max_quic_connections`, or the Swift channel's
  `maxQUICConnections`, the connections its pool grows to under load: by
  default the schedulers online, from one to four, in Erlang, and half the
  processors online, from one to four, in Swift. (The Rust channel's default
  is half the available parallelism.)
- `--rate` (default 100) is the number of messages per second each
  worker of a paced scenario sends. Fractions are allowed. A worker sends on a
  schedule, message `i` at `i / rate` seconds after it starts, as precisely as
  its runtime's timers allow: tokio's tick every millisecond, so faster rates
  leave in bursts. A worker that falls behind sends the messages it owes at
  once.
- `--pause` (default 1) is the number of seconds a `burst-stream` worker
  leaves its stream idle after each burst, before it asks for the next.
  Fractions are allowed, and so is 0; the most is 86400, a day. A pause that
  would outlast the window ends with it.
- `--validation` (default `none`) is the rule set of the
  [validation scenarios](#validation): which `ValidationBench` methods they call. A client exits
  non-zero for a value other than `none` with any other scenario.
- `--client-validation` (default `off`) makes the validation scenarios check each request against
  the rules of its rule set before sending it, as an application with client-side validation
  does. Every TrevRPC client takes it; `run.py` passes it only with `on`, so a client without it
  runs every other cell. A client exits non-zero for `on` with any other scenario.
- `--slow-us` (default 0) turns on the `slow` count: with a positive value, the
  result counts how many of the operations the window counts took longer than
  that many microseconds, and for the paced scenarios, how many of the messages
  delivered in time did. `run.py` passes twice an emulated link's round trip.
- `--timeline-ms` (default 0) turns on the `timeline`: with a positive value,
  the result counts the messages delivered in each interval of that many
  milliseconds of the measured window, so `run.py` can line them up against a
  profile's outages. A message counts in the interval in which it moved, as `msgs` counts it,
  and a paced message in the one in which its echo arrived in time. `run.py` passes 50 for
  profiles with outages.
- `--payload` (default `repeat`) is what `EchoRequest.message` holds: `repeat`
  is `size` times the letter `x`, the same in every request; `records` is a
  new [records](#payload) message for every request.
- `--compression` (default `none`) is one of the [compression modes](#compression)
  the client's transport has; a client exits non-zero for a mode, or a mode and
  scenario, it does not run. The TrevRPC clients run `dictionary` and
  `stream-dictionary` with the zstd dictionary in `--dictionary` for
  `EchoRequest` and `EchoResponse`, and the `stream` modes against
  `CompressedEcho.Bidi` and `CompressedEcho.ClientStream`, which allow stream
  compression, instead of `Echo`.

| Scenario                   | One operation                                                                                                                  | Messages per operation |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------ | ---------------------- |
| `unary`                    | `Unary {message}`                                                                                                              | 1                      |
| `server-stream`            | `ServerStream {message, count: messages}`, reading every response                                                              | `messages`             |
| `client-stream`            | `ClientStream` sending `messages` requests, then reading the response (`messages × size` bytes)                                | `messages`             |
| `bidi`                     | One round trip on a `Bidi` stream that each worker keeps open: send `{message}`, read its echo                                 | 1                      |
| `unreliable-server-stream` | `UnreliableEcho.Bidi` sending `{message, count: messages}`, closing the send side, and reading every response until the status | responses delivered    |
| `unreliable-client-stream` | `UnreliableEcho.Bidi` sending `messages` requests `{message, count: 0}`, closing the send side, and reading the status         | `interop-received`     |
| `paced`                    | One message on a `Bidi` stream that each worker keeps open: send `{message, count: 1}` on schedule, read its echo              | 1 if echoed in time    |
| `unreliable-paced`         | `paced` on `UnreliableEcho.Bidi`                                                                                               | 1 if echoed in time    |
| `paced-bulk`               | `paced`, next to a bulk call on every connection at the default priority                                                       | 1 if echoed in time    |
| `paced-background`         | `paced-bulk` with the bulk call at urgency 7, incremental                                                                      | 1 if echoed in time    |
| `burst-stream`             | One burst on a `Bidi` stream that each worker keeps open: send `{message, count: messages}`, read its echoes, then `--pause`   | `messages`             |
| `validation-unary`         | `unary` on the `ValidationBench` unary method of `--validation`, with a `BenchRequest` (see [Validation](#validation))         | 1                      |
| `validation-client-stream` | `client-stream` on the `ValidationBench` client-streaming method of `--validation`, sending `BenchRequest`s                    | `messages`             |
| `live`                     | `LiveBench.Frames {size, rate}` for the whole run, reading every frame (see [Live frames](#live-frames))                       | frames received        |
| `live-droppable`           | `live` on `LiveBench.DroppableFrames`                                                                                          | frames received        |
| `live-video`               | `live-droppable` with video-shaped frames (see [Video frames](#video-frames))                                                  | decodable frames       |
| `live-video-layers`        | `live-video`, shedding layer 1 before delta frames                                                                             | decodable frames       |
| `live-video-urgent`        | `live-video-layers`, keyframes at urgency 0                                                                                    | decodable frames       |

`paced-bulk` and `paced-background` measure [call priority](../wiki/Protocol-and-Wire-Format.md#priority): how much a bulk call on the same connection delays the paced calls' echoes. Next to the paced workers, each channel keeps one bulk call running, `ServerStream {message: "b" × 16384, count: 2^20}`, reading its responses as fast as they arrive and starting another if it ends, so the server always has bulk data queued for the connection. The bulk call counts only in `bulk_msgs`. In `paced-bulk` it has the default priority, urgency 3, incremental, as the paced calls do, so the server's stack shares the connection between them in turns; in `paced-background` it asks for urgency 7, so the server sends the paced echoes first. Compare their `p99us` with `paced`'s at the same rate, which has no bulk call. Each channel uses one connection, so that the bulk call shares it with the paced calls: the Rust, Erlang and Swift channels, which spread calls over several QUIC connections, keep to one in these scenarios. They report no `wire_bytes_per_msg`, which the bulk call's bytes would swamp. The bulk call takes a stream of its own on each channel, and the servers allow 64 concurrent streams by default, so `run.py` runs these scenarios with at most 63 workers and skips their cells above. The `priority` table runs them with one worker, at 64 bytes and 100 messages per second, and at 64 KiB and 10, over a 50 Mbit/s link; see the wiki's Benchmarks page for what they show. It leaves out Erlang's `paced-bulk` over QUIC, where no paced echo arrives in the window next to a bulk call of the same urgency ([#893](https://trev.zip/llc/TrevRPC/issues/893)).

`burst-stream` measures how a transport delivers a burst after an idle pause on a warm stream, the way a watch that is quiet for seconds delivers a batch of changes, or a feed a page at a time. `Echo.Bidi` answers a request with `count` echoes (see [`interop/README.md`](../interop/README.md#service)), so one request asks for the whole burst, and the stream is idle in both directions during the pause. Each worker opens its stream when it starts and keeps it until the end of the window, opening a new one after a failed burst, which counts one error. A stream is opened before its first burst begins, but where a call sends its headers with its first request, as Python's does, that burst carries them; the first burst on a stream normally falls in the warmup. A burst is one operation, from its request to its last echo, and counts when it finishes inside the window; each echo counts in `msgs` when it arrives inside the window, and its latency is the time from the request to its arrival, so `latency_us` is per message, with `p50` about half a burst. Only the time in bursts counts towards `msgs_per_sec`: the part of each successful burst inside the window adds to the workers' `busy_s`, and `msgs_per_sec` is `msgs` over each worker's mean busy time, `msgs / (busy_s / concurrency)`: a worker's rate within its bursts, times the workers. That is what the workers carry together only while their bursts overlap; they start together, but bursts of different lengths drift apart. `ops_per_sec` counts bursts over the whole window. The baselines do not run `burst-stream`, and the browsers run it on their TrevRPC lanes. The `burst` table runs it over loopback with one worker and with 64, at 64 bytes and 4 KiB, in bursts of 100 messages a second apart, for 20 s after 2 s of warmup, so that each worker bursts about 20 times in a window; see the wiki's Benchmarks page for what it shows.

The `unreliable-*` scenarios measure [datagram messages](../wiki/Protocol-and-Wire-Format.md#datagram-messages): over `quic` the streamed messages travel as datagrams and may be lost, while over `tcp` they stay on the QMux stream. The baselines have no equivalent and do not run them.

The paced scenarios measure traffic the way real-time applications such as game
state, voice or telemetry send it: at a fixed rate, where what counts is how
many messages arrive and how late, not how many fit through. `unreliable-paced`
sends datagrams; `paced` sends the same messages on a reliable stream, so over
`quic` it shows what a QUIC stream does with them (a loss stalls only its own
stream) and over `tcp` what a QMux stream does (a loss stalls every stream on
the connection). The other unreliable scenarios send as fast as they can, so
they measure overload. The baselines do not run the paced scenarios: over
HTTP/2 they would show what `tcp` does.

- Each worker opens one stream when it starts and sends `--rate` requests per
  second on it from the start of the warmup until 500 ms after the end of the
  window, so the last messages are echoed under the same load. It reads the
  echoes as they arrive, while it sends.
- A request's message is its number, counting from 0 per worker, in decimal,
  then a space, then the payload cut so the message stays `--size` bytes (a
  number longer than `--size` makes the message longer).
- Each message scheduled inside the window is one operation. It is delivered
  if its echo arrives within 500 ms of its send, and lost otherwise: an echo
  that late is no use to real-time traffic. Its latency is the time from its
  send to its echo, not from its scheduled time, so a late timer does not count.
- A failed stream counts one error, and the worker opens a new one. The
  messages whose time passed in between are lost, not sent late.
- Every worker holds one stream for the whole run, so a run needs one stream
  per worker. TrevRPC servers allow 64 concurrent streams per connection by
  default: 256 workers on one connection fail to open most of theirs, unless
  the client spreads its calls over several connections, as the Rust, Erlang
  and Swift channels do over QUIC.

The client prints exactly one JSON line to stdout and exits 0, or exits
non-zero if it could not connect or measure:

```json
{
  "scenario": "unary",
  "transport": "quic",
  "size": 64,
  "metadata_size": 0,
  "metadata_scope": "call",
  "concurrency": 1,
  "connections": 1,
  "duration_s": 5.0,
  "ops": 81234,
  "msgs": 81234,
  "errors": 0,
  "ops_per_sec": 16246.8,
  "msgs_per_sec": 16246.8,
  "bytes_per_sec": 1039795.2,
  "latency_us": { "p50": 58.1, "p90": 66.0, "p99": 101.3, "p999": 240.7 },
  "wire_bytes_per_msg": 141.2,
  "lost": 0,
  "payload": "repeat",
  "compression": "none"
}
```

- `transport` is `quic`, `qmux`, `grpc`, or `connect`, or for the Android
  client `http3` or `http2`: what the client connected over before the warmup,
  not what it is on when the run ends, which it may be reconnecting. The Go
  and Erlang clients check every channel before the warmup: one that is not
  on the transport `--transport` pins (`quic` for `--transport quic`, `qmux`
  for `--transport tcp`) makes the client exit non-zero without measuring,
  which `run.py` does not retry, and one that already lost its connection
  makes it say `could not connect`, which `run.py` retries.
- `connections` echoes `--connections`; a result without it counts as 1.
- `payload` and `compression` echo `--payload` and `--compression`, and
  `metadata_scope` echoes `--metadata-scope`; a result without it counts as
  `call`.
- `msgs` counts application messages: responses for `unary` and
  `server-stream`, requests for `client-stream`, round trips for `bidi`,
  messages echoed in time for the paced scenarios, echoes for `burst-stream`.
- `msgs_per_sec` is `msgs` over the window, except for `burst-stream`, which
  counts only the time in bursts (see `busy_s`).
- `bytes_per_sec` is `msgs_per_sec × size`, with the video scenarios' mean
  frame size (see [Video frames](#video-frames)).
- `keyframe_us`, for the video scenarios only, holds percentiles of how long
  after it was due each keyframe due inside the window arrived, in
  microseconds, counting one that never arrived at the end of its call.
  `keyframes` and `keyframes_lost` count the keyframes due inside the window
  and those of them that never arrived.
- `latency_us` holds percentiles of whole-operation latency in microseconds,
  of the operations that finished inside the window; for the paced scenarios, of
  each delivered message's round trip; for `burst-stream`, of each echo of the
  bursts that finished inside the window, from the burst's request. It is omitted when no operation finished
  inside the window but messages moved there, as when every call is longer than
  the window; `ops` is then 0.
- `wire_bytes_per_msg` is the bytes the client's connection sent and received
  during the measured window (UDP payload for QUIC), divided by the messages
  of the same interval. The bytes are sampled at the start and the end of the
  window, which a busy machine can delay, so the messages are those that moved
  between the same two samples, whether or not their operation succeeded, not
  `msgs`, unless none did, when `msgs` is the only count there is. For the paced
  scenarios, which count `msgs` by when each message was scheduled, they are
  the echoes that arrived in time between the samples, since a message sent
  before the end sample, by a worker behind its schedule or a stalled
  process, can reach the wire after it. It is omitted where the transport
  stack does not expose connection statistics.
- `errors` counts failed operations. Workers carry on after an error.
- `lost` counts messages sent but not delivered, for the `unreliable-*` and
  paced scenarios only (`0` elsewhere). Loss is not an error. For the paced
  scenarios it includes echoes that arrived too late, so even a reliable stream
  can lose messages.
- `rate` echoes `--rate`, for the paced and live scenarios only.
- `pause_s` echoes `--pause`, and `busy_s` is the seconds the workers spent in
  bursts inside the window, summed over the workers, for `burst-stream` only.
  A burst is busy from its request to its last echo, and a failed one not at
  all.
- `slow`, with `--slow-us`, counts the operations the window counts, or for
  the paced scenarios the messages delivered in time, that took longer than
  `--slow-us`. Without it the field is omitted.
- `timeline`, with `--timeline-ms`, is
  `{"start_unix_us": START, "bucket_ms": N, "msgs": [COUNT, ...]}`: `START` is
  when the measured window started, in microseconds since the Unix epoch by
  the wall clock (the runner times outages by the same clock), and `msgs`
  holds `ceil(duration × 1000 / N)` counts, the messages delivered in each
  N-millisecond interval of the window, as `--timeline-ms` describes. Without
  it the field is omitted.
- `validation` echoes `--validation`, for the validation scenarios only.
- `client_validation` echoes `--client-validation`, for the validation scenarios only. A client
  that leaves it out did not check the requests itself.
- `bulk_msgs` counts the responses the bulk calls received over the whole run,
  warmup included, for `paced-bulk` and `paced-background` only. `run.py`
  fails a result of theirs without any: it measured `paced` alone.

## Payload

The `records` payload is log records, one JSON object per line, generated by
[`payload.py`](payload.py); the Go, Rust, Erlang, Python, Swift and baseline clients implement the
same generator byte for byte and check it against `payload.GOLDEN_SHA256`. A record
looks like this:

```json
{
  "ts": 1790000000011,
  "service": "gateway",
  "region": "us-east-1",
  "method": "GET",
  "route": "/api/v1/cart",
  "status": 201,
  "latency_ms": 368,
  "trace": "abe53deff85f9dfaed43fdd75acd2693",
  "user": 938593
}
```

- A generator is an xorshift64 state (`x ^= x << 13; x ^= x >> 7; x ^= x << 17`,
  on 64 bits), stepped once per random value. Each worker has its own,
  seeded with `0x9E3779B97F4A7C15` plus the worker's index from 0.
- A record draws, in this order: `ts`, the base `1790000000000` plus 13 times
  the generator's record count plus a value from 0 to 12, after which the count
  goes up; `service`, `region`, `method`, `route` and `status` from the fixed
  lists in `payload.py` (`status` weighted, by repeating 200); `latency_ms`
  from 1 to 2000; `trace`, 32 hex digits, one draw each; `user`, from 1 to 1000000. A value from a list is `list[x % len]`, a number from `low` to `high`
  is `low + x % (high - low + 1)`.
- A message of `size` bytes is records appended until they reach `size` bytes,
  cut to exactly `size`. The rest of the last record is discarded; the next
  message starts with a new record.

Every request is a new message, so no two in a run are the same, while the
fields that repeat (keys, services, regions, routes) are what a dictionary or a
stream context can learn.
