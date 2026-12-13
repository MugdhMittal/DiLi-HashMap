#!/bin/bash
# Server & client launcher for DiLi H2 netns harness.
# Usage:
#   launcher.sh start <cluster.conf> <run_dir> <bin_dir> [--system dili|sol] [--counters]
#   launcher.sh stop <run_dir>
#   launcher.sh exec <cmd...>          (runs inside dili-s0)
#   launcher.sh qdisc-stats <out_file> (records tc -s qdisc for all active dili-s* namespaces)
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
export LD_LIBRARY_PATH="${HOME}/.local/grpc/lib:${LD_LIBRARY_PATH:-}"

parse_cluster() {
  local conf="$1"
  awk '
    {
      sub(/#.*/, "")
      gsub(/^[ \t]+|[ \t]+$/, "")
      if ($0 == "") next
      print $1, $2, $3
    }
  ' "$conf" | sort -n -k1,1
}

do_start() {
  if [ "$#" -lt 3 ]; then
    echo "Usage: $0 start <cluster.conf> <run_dir> <bin_dir> [--system dili|sol] [--counters]" >&2
    exit 1
  fi
  local conf="$1" run_dir="$2" bin_dir="$3"
  shift 3
  local use_counters=0
  local system="dili"
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --counters) use_counters=1 ;;
      --system)
        shift
        system="${1:-}"
        if [ "$system" != "dili" ] && [ "$system" != "sol" ]; then
          echo "Error: --system must be dili or sol (got '$system')" >&2
          exit 1
        fi
        ;;
      *)
        echo "Error: unknown option '$1'" >&2
        exit 1
        ;;
    esac
    shift
  done

  local b="$run_dir/cmake/build"
  local pid_dir="$run_dir/pids"
  mkdir -p "$b/results/server" "$b/results/experiment" "$b/results/load" "$b/logs" "$pid_dir"

  local entries
  entries=$(parse_cluster "$conf")
  local n
  n=$(echo "$entries" | wc -l)
  if [ "$n" -lt 1 ] || [ "$n" -gt 4 ]; then
    echo "Error: cluster must have 1..4 servers (got $n)" >&2
    exit 1
  fi

  # Write server_config in <run_dir>/server_config (binaries open ../../server_config)
  echo "$n" > "$run_dir/server_config"
  echo "$entries" | awk '{ printf "%d  %s %d %d\n", $1, $2, $3, $3 + 1 }' >> "$run_dir/server_config"

  [ -x "$bin_dir/server" ] || { echo "Error: missing executable $bin_dir/server" >&2; exit 1; }
  cp "$bin_dir/server" "$b/server"
  [ -f "$bin_dir/constants.txt" ] && cp "$bin_dir/constants.txt" "$b/constants.txt" || true
  [ -x "$bin_dir/client" ] && cp "$bin_dir/client" "$b/client" || true
  [ -x "$bin_dir/oracle_client" ] && cp "$bin_dir/oracle_client" "$b/oracle_client" || true
  [ -x "$bin_dir/reshard" ] && cp "$bin_dir/reshard" "$b/reshard" || true

  # Verify namespaces exist
  local sid host port
  while read -r sid host port; do
    if ! ip netns list | awk '{print $1}' | grep -qx "dili-s$sid"; then
      echo "Error: namespace dili-s$sid does not exist. Run netns.sh setup first." >&2
      exit 1
    fi
  done <<< "$entries"

  # Start servers in reverse ID order (n-1 .. 0), matching results/final/e3.sh
  local rev_entries
  rev_entries=$(echo "$entries" | tac)
  while read -r sid host port; do
    local ns="dili-s$sid"
    local log="$b/logs/server$sid.out"
    local pidfile="$pid_dir/server$sid.pid"
    if [ "$system" = "sol" ]; then
      (
        cd "$b"
        exec ip netns exec "$ns" ./server "$sid" 16 > "$log" 2>&1
      ) &
    else
      local extra_args=()
      if [ "$use_counters" -eq 1 ]; then
        extra_args+=("--counters" "results/server/counters_server${sid}.csv")
      fi
      (
        cd "$b"
        exec ip netns exec "$ns" ./server "$sid" 8 8 "${extra_args[@]}" > "$log" 2>&1
      ) &
    fi
    echo "$!" > "$pidfile"
  done <<< "$rev_entries"

  # Wait for readiness: clientPort (and serverPort for dili) listening in each server's namespace
  local deadline=$((SECONDS + 30))
  while read -r sid host port; do
    local ns="dili-s$sid"
    local sport=$((port + 1))
    while true; do
      local pid
      pid=$(cat "$pid_dir/server$sid.pid")
      if ! kill -0 "$pid" 2>/dev/null; then
        echo "Error: server $sid (pid $pid) exited during startup. Log:" >&2
        cat "$b/logs/server$sid.out" >&2 || true
        exit 1
      fi
      if [ "$system" = "sol" ]; then
        if ip netns exec "$ns" ss -ltn | grep -q ":${port} "; then
          break
        fi
      else
        if ip netns exec "$ns" ss -ltn | grep -q ":${port} " && \
           ip netns exec "$ns" ss -ltn | grep -q ":${sport} "; then
          break
        fi
      fi
      if [ "$SECONDS" -ge "$deadline" ]; then
        echo "Error: timeout waiting for server $sid ($ns $host:$port/$sport)" >&2
        exit 1
      fi
      sleep 0.2
    done
  done <<< "$entries"

  echo "All $n servers ready (run_dir=$run_dir)"
}

do_stop() {
  local run_dir="$1"
  local pid_dir="$run_dir/pids"
  if [ ! -d "$pid_dir" ]; then
    echo "No pids directory in $run_dir"
    return 0
  fi
  local pidfile pid
  for pidfile in "$pid_dir"/server*.pid; do
    [ -e "$pidfile" ] || continue
    pid=$(cat "$pidfile")
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  local deadline=$((SECONDS + 10))
  for pidfile in "$pid_dir"/server*.pid; do
    [ -e "$pidfile" ] || continue
    pid=$(cat "$pidfile")
    while [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; do
      if [ "$SECONDS" -ge "$deadline" ]; then
        kill -KILL "$pid" 2>/dev/null || true
        break
      fi
      sleep 0.1
    done
    wait "$pid" 2>/dev/null || true
    rm -f "$pidfile"
  done
  echo "Stopped servers for $run_dir"
}

do_exec() {
  if [ "$#" -lt 1 ]; then
    echo "Usage: $0 exec <cmd...>" >&2
    exit 1
  fi
  exec ip netns exec dili-s0 "$@"
}

do_qdisc_stats() {
  local out="${1:-/dev/stdout}"
  : > "$out"
  local i
  for i in 0 1 2 3; do
    if ip netns list | awk '{print $1}' | grep -qx "dili-s$i"; then
      echo "=== dili-s$i ===" >> "$out"
      ip netns exec "dili-s$i" tc -s qdisc show dev dili-eth0 >> "$out"
    fi
  done
}

case "${1:-}" in
  start)       shift; do_start "$@" ;;
  stop)        shift; do_stop "$@" ;;
  exec)        shift; do_exec "$@" ;;
  qdisc-stats) shift; do_qdisc_stats "$@" ;;
  *)
    echo "Usage: $0 {start <cluster.conf> <run_dir> <bin_dir> [--system dili|sol] [--counters]|stop <run_dir>|exec <cmd...>|qdisc-stats [out_file]}" >&2
    exit 1
    ;;
esac
