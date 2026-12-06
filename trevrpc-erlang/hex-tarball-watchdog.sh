# shellcheck shell=bash
# Sourced by hex-tarball.nix. runWithWatchdog runs a command with its output in the build log as it
# comes, and stops it when it outlasts a time limit, first printing what it was doing, so that the
# failed build's log shows the step that stalled: each of its processes' state and kernel wait
# channel, each process's threads, the threads that use CPU, each Erlang VM's threads' stacks from
# gdb, then each Erlang VM's schedulers, run queues and processes, from the crash dump the VM
# writes on SIGUSR1.

# A process and its descendants, from /proc on Linux; without /proc/<pid>/task/*/children, the
# process alone.
watchdogProcesses() {
  local child
  echo "$1"
  for child in $(cat /proc/"$1"/task/*/children 2>/dev/null || true); do
    watchdogProcesses "$child"
  done
}

watchdogState() {
  sed 's/.*) //' /proc/"$1"/stat 2>/dev/null | cut -d ' ' -f 1 || true
}

# The threads of process $1, one line per kind of thread, state, kernel wait channel and system
# call number (where /proc lets the watchdog read it), with how many threads share them. The
# numbers in Erlang's thread names (erts_sched_1, erts_dios_10) are dropped, and the names cut to
# 11 bytes, so that a VM's threads of one kind group together whatever the 15-byte limit on thread
# names leaves of them.
watchdogThreads() {
  local task
  for task in /proc/"$1"/task/*; do
    [ -r "$task/comm" ] || continue
    echo "$(sed -E 's/^[0-9]+_//; s/_[0-9]+$//' "$task/comm" 2>/dev/null | cut -c 1-11)" \
      "$(sed 's/.*) //' "$task/stat" 2>/dev/null | cut -d ' ' -f 1)" \
      "$(cat "$task/wchan" 2>/dev/null)" \
      "$(cut -d ' ' -f 1 "$task/syscall" 2>/dev/null)"
  done | sort | uniq -c | sed 's/^ */    /'
}

# Each thread of the processes $@ with the CPU time it has used, in clock ticks: process, thread,
# name and state, then the ticks.
watchdogCpuTimes() {
  local pid task
  for pid in "$@"; do
    for task in /proc/"$pid"/task/*; do
      [ -r "$task/stat" ] || continue
      # The name, which can hold spaces, comes from comm; stat's fields after it are counted from
      # the state, the third.
      echo "$pid ${task##*/} $(tr ' ' _ <"$task/comm" 2>/dev/null)" \
        "$(sed 's/.*) //' "$task/stat" 2>/dev/null | awk '{ print $1, $12 + $13 }')"
    done
  done
}

# The threads of the processes $2... that use at least 1% of a CPU over $1 seconds, one line each
# with its process, its name, its state at the end and the share of a CPU it used, then how many
# used less but some. A scheduler that sleeps while its run queue has work uses none; one that
# spins without making progress uses all of it.
watchdogBusyThreads() {
  local seconds=$1 before
  shift
  before=$(watchdogCpuTimes "$@")
  sleep "$seconds"
  # /proc counts CPU time in USER_HZ ticks, which Linux fixes at 100 a second.
  watchdogCpuTimes "$@" | awk -v before="$before" -v ticks=100 -v seconds="$seconds" '
    BEGIN {
      n = split(before, lines, "\n")
      for (i = 1; i <= n; i++) {
        split(lines[i], f, " ")
        cpu[f[1] " " f[2]] = f[5]
      }
    }
    ($1 " " $2) in cpu && $5 > cpu[$1 " " $2] {
      # Up to 100, which rounding to whole ticks can overshoot.
      share = 100 * ($5 - cpu[$1 " " $2]) / (ticks * seconds)
      if (share < 1) {
        idle++
        next
      }
      printf "    %s %s %s, %d%% of a CPU\n", $1, $3, $4, (share > 100 ? 100 : share)
      busy = 1
    }
    END {
      if (idle) printf "    %s%d %sunder 1%% of a CPU\n", (busy ? "and " : ""), idle, (busy ? "more " : "")
      else if (!busy) print "    none"
    }
  '
}

# The stacks of process $1's threads, from gdb: one line per thread name and stack, the stack's
# functions innermost first, with how many threads share it and the numbers their names end in,
# such as erts_sched 1-3,5-24. gdb attaches only to a process that lets it, as one that preloads
# the library in watchdogPreload does; otherwise the line says why it could not.
watchdogBacktraces() {
  local trace
  if ! command -v gdb >/dev/null; then
    echo "    no gdb"
    return
  fi
  # Killed if it ignores the TERM, as a gdb stuck attaching to a wedged process could, so that the
  # report, and the kill after it, cannot wait on it.
  trace=$(timeout -k 5 60 gdb -p "$1" -batch -nx -iex 'set auto-load off' -ex 'set pagination off' \
    -ex 'thread apply all bt 12' </dev/null 2>&1)
  awk '
    # 1,2,3,5 as 1-3,5.
    function ranges(list, n, a, i, j, t, out, start) {
      n = split(list, a, ",")
      for (i = 2; i <= n; i++) {
        for (j = i; j > 1 && a[j - 1] + 0 > a[j] + 0; j--) {
          t = a[j]; a[j] = a[j - 1]; a[j - 1] = t
        }
      }
      out = ""
      for (i = 1; i <= n; i = j + 1) {
        for (j = i; j < n && a[j + 1] == a[j] + 1; j++) {}
        out = out (out == "" ? "" : ",") a[i] (j > i ? "-" a[j] : "")
      }
      return out
    }
    function flush(base, number, key) {
      if (name == "") return
      base = name
      number = ""
      if (match(base, /_[0-9]+$/)) {
        number = substr(base, RSTART + 1)
        base = substr(base, 1, RSTART - 1)
      }
      key = base ": " (stack == "" ? "no stack" : stack)
      if (!(key in count)) order[++keys] = key
      count[key]++
      if (number != "") numbers[key] = numbers[key] (numbers[key] == "" ? "" : ",") number
      name = ""
    }
    /^Thread [0-9]+ \(/ {
      flush()
      name = $0
      sub(/^[^"]*"/, "", name)
      sub(/".*/, "", name)
      stack = ""
      next
    }
    name != "" && /^#[0-9]+ / {
      frame = $0
      sub(/^#[0-9]+ +(0x[0-9a-f]+ in )?/, "", frame)
      sub(/ .*/, "", frame)
      stack = stack (stack == "" ? "" : " < ") frame
    }
    END {
      flush()
      for (i = 1; i <= keys; i++) {
        key = order[i]
        colon = index(key, ": ")
        printf "    %d %s%s%s\n", count[key], substr(key, 1, colon - 1),
          (key in numbers ? " " ranges(numbers[key]) : ""), substr(key, colon)
      }
      if (keys == 0) print "    no stacks"
    }
  ' <<<"$trace"
  # Why gdb read no stacks, such as ptrace refusing it.
  grep -q '^Thread [0-9]' <<<"$trace" || grep -m 3 -iE 'ptrace|denied|not permitted|error' <<<"$trace" |
    sed 's/^/    /'
}

# What the crash dump $1 says about the Erlang VM: one line per scheduler, with its sleep flags,
# the process it is running and, for a normal scheduler, its run queue lengths that are not 0;
# the dirty run queues' lengths; then one line per Erlang process, for at most 300 processes: its
# state, registered name or initial call, message queue length, current function and the first
# return addresses on its stack, and, when it is not waiting, its internal state, which shows
# whether it is in a run queue and of which kind.
watchdogErlangProcesses() {
  awk -v limit=300 '
    function fn(line) {
      sub(/^[^(]*\(/, "", line)
      sub(/\)$/, "", line)
      return line
    }
    function runQueue(line) {
      if (line ~ /^Run Queue .*Length: / && line !~ / 0$/) {
        sub(/^Run Queue /, "", line)
        sub(/ Length:/, "", line)
        sched[sid] = sched[sid] ", " tolower(line)
      }
      if (line ~ /^Run Queue Flags: ./) sched[sid] = sched[sid] ", flags " substr(line, 18)
    }
    /^=/ {
      kind = $0
      sub(/:.*/, "", kind)
      id = $0
      sub(/^[^:]*:/, "", id)
      if (kind == "=proc") order[++n] = id
      if (kind ~ /^=(dirty_(cpu|io)_)?scheduler$|^=dirty_(cpu|io)_run_queue$/) {
        sid = ++m
        skind[sid] = substr(kind, 2)
        sno[sid] = (kind ~ /scheduler/ ? id : "")
        sched[sid] = ""
      }
      next
    }
    kind ~ /scheduler$/ && /^Scheduler Sleep Info Flags: ./ {
      sched[sid] = sched[sid] ", " substr($0, 29)
    }
    kind ~ /scheduler$/ && /^Current Process: ./ { sched[sid] = sched[sid] ", running " substr($0, 18) }
    kind ~ /scheduler$|run_queue$/ { runQueue($0) }
    kind == "=proc" && /^State: / { state[id] = substr($0, 8) }
    kind == "=proc" && /^Internal State: / { internal[id] = substr($0, 17) }
    kind == "=proc" && /^Name: / { name[id] = substr($0, 7) }
    kind == "=proc" && /^Spawned as: / { spawned[id] = substr($0, 13) }
    kind == "=proc" && /^Message queue length: / { queue[id] = substr($0, 23) }
    kind == "=proc" && /^Program counter: / { pc[id] = fn($0) }
    kind == "=proc_stack" && /Return addr/ && !/terminate process normally/ && depth[id] < 6 {
      stack[id] = stack[id] " < " fn($0)
      depth[id]++
    }
    END {
      # Schedulers of a kind that report the same, as one line with their numbers.
      for (i = 1; i <= m; i++) {
        key = skind[i] (sched[i] == "" ? "" : ":" substr(sched[i], 2))
        if (!(key in seen)) {
          seen[key] = 1
          keys[++k] = key
        }
        if (sno[i] == "") continue
        if (key in last && sno[i] == last[key] + 1) {
          sub(/(-[0-9]+)?$/, "-" sno[i], nos[key])
        } else {
          nos[key] = nos[key] (nos[key] == "" ? " " : ",") sno[i]
        }
        last[key] = sno[i]
      }
      for (i = 1; i <= k; i++) {
        key = keys[i]
        colon = index(key, ":")
        if (colon == 0) colon = length(key) + 1
        printf "    %s%s%s\n", substr(key, 1, colon - 1), nos[key], substr(key, colon)
      }
      for (i = 1; i <= n && i <= limit; i++) {
        id = order[i]
        printf "    %s %s %s, queue %s: %s%s%s\n", id, state[id],
          (id in name ? name[id] : spawned[id]), queue[id], pc[id], stack[id],
          (state[id] == "Waiting" ? "" : " [" internal[id] "]")
      }
      if (n > limit) printf "    and %d more processes\n", n - limit
    }
  ' "$1"
}

# Has the Erlang VM $1, stopped or not, write its crash dump to ERL_CRASH_DUMP, which halts it, and
# prints its processes.
watchdogDumpErlang() {
  local i state
  # Before the wait for the dump, so that the build log does not go quiet.
  echo "  Erlang processes in $1, from its crash dump:"
  rm -f "$ERL_CRASH_DUMP"
  kill -USR1 "$1" 2>/dev/null || true
  kill -CONT "$1" 2>/dev/null || true
  # The VM halts once the dump is written; its parent, stopped or not waiting, leaves it a zombie.
  for ((i = 0; i < 60; i++)); do
    state=$(watchdogState "$1")
    if [ -z "$state" ] || [ "$state" = Z ]; then
      break
    fi
    sleep 1
  done
  if [ -s "$ERL_CRASH_DUMP" ]; then
    watchdogErlangProcesses "$ERL_CRASH_DUMP"
  else
    echo "    no crash dump"
  fi
}

# Runs in the background: after $2 seconds, marks the run as stalled, prints what the process group
# $1, running the command $3, is doing, and kills it.
watchdog() {
  local sleeper="" pid pids
  # The report is best effort; a failure in it must not skip the kill that ends the stalled build.
  set +e
  trap 'kill "$sleeper" 2>/dev/null; exit 0' TERM
  # Without the build's output, so that it cannot hold the log open after the build.
  sleep "$2" >/dev/null 2>&1 &
  sleeper=$!
  wait "$sleeper"
  touch "$TMPDIR/watchdog.stalled"
  echo "$3 is still running after $2 seconds:"
  mapfile -t pids < <(watchdogProcesses "$1")
  for pid in "${pids[@]}"; do
    echo "  $pid $(watchdogState "$pid" || true) $(cat /proc/"$pid"/wchan 2>/dev/null || true):" \
      "$(tr '\0' ' ' </proc/"$pid"/cmdline 2>/dev/null || true)"
  done
  # Before the stop, which would leave every thread waiting in it.
  for pid in "${pids[@]}"; do
    if [ "$(find /proc/"$pid"/task -mindepth 1 -maxdepth 1 2>/dev/null | wc -l)" -gt 1 ]; then
      echo "  Threads of $pid:"
      watchdogThreads "$pid"
    fi
  done
  echo "  Threads that used CPU in 5 seconds:"
  watchdogBusyThreads 5 "${pids[@]}"
  for pid in "${pids[@]}"; do
    if [ "$(cat /proc/"$pid"/comm 2>/dev/null)" = beam.smp ]; then
      echo "  Stacks of $pid's threads, from gdb:"
      watchdogBacktraces "$pid"
    fi
  done
  # The kill that ends the stalled build runs when this subshell exits, however the report ends.
  # The group holds every process wherever /proc cannot list them; the processes found add any
  # that left it.
  # shellcheck disable=SC2064 # The process IDs are expanded now.
  trap "kill -KILL -- -$1 ${pids[*]} 2>/dev/null" EXIT
  # Stopped, nothing reacts to a VM halting while the others are dumped.
  kill -STOP -- "-$1" "${pids[@]}" 2>/dev/null
  for pid in "${pids[@]}"; do
    if [ "$(cat /proc/"$pid"/comm 2>/dev/null)" = beam.smp ]; then
      watchdogDumpErlang "$pid" || true
    fi
  done
}

# runWithWatchdog SECONDS LOG COMMAND...: runs COMMAND with its output in the build log and in LOG,
# and returns its status. When it outlasts SECONDS, the watchdog stops it and the build fails.
# COMMAND runs with the library watchdogPreload names, where set, preloaded: one that lets the
# watchdog's gdb attach to the processes COMMAND starts, which Yama's ptrace_scope 1 allows only to
# their ancestors.
runWithWatchdog() {
  local seconds=$1 log=$2 commandPid watchdogPid status=0
  shift 2
  # Where an Erlang VM the command starts writes its crash dump.
  export ERL_CRASH_DUMP=$TMPDIR/erl_crash.dump
  # With job control on, the command runs in a process group of its own, which the watchdog
  # kills whole.
  set -m
  (
    set +m -o pipefail
    if [ -n "${watchdogPreload:-}" ]; then
      export LD_PRELOAD=$watchdogPreload${LD_PRELOAD:+ $LD_PRELOAD}
    fi
    "$@" 2>&1 | tee "$log"
  ) &
  commandPid=$!
  set +m
  watchdog "$commandPid" "$seconds" "$*" &
  watchdogPid=$!
  wait "$commandPid" || status=$?
  kill "$watchdogPid" 2>/dev/null || true
  wait "$watchdogPid" || true
  if [ -e "$TMPDIR/watchdog.stalled" ]; then
    echo "$* stalled; the build fails"
    exit 1
  fi
  return "$status"
}
