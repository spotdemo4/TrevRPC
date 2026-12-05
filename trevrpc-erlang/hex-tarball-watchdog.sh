# shellcheck shell=bash
# Sourced by hex-tarball.nix. runWithWatchdog runs a command with its output in the build log as it
# comes, and stops it when it outlasts a time limit, first printing what it was doing, so that the
# failed build's log shows the step that stalled: each of its processes' state and kernel wait
# channel, each process's threads, then each Erlang VM's schedulers, run queues and processes, from
# the crash dump the VM writes on SIGUSR1.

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
