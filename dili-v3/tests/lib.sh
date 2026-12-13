#!/bin/bash
# Shared helpers for the Section 11 scripts. Each test runs in its own tree
# tests/run/<name>/{server_config,parameters,cmake/build/} laid out like the project,
# because the binaries open ../../server_config, ../../parameters and constants.txt.
TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJ_DIR="$(cd "$TESTS_DIR/.." && pwd)"
export LD_LIBRARY_PATH="$HOME/.local/grpc/lib:$LD_LIBRARY_PATH"
PIDS=()

# make_rundir <name> <numServers> <binDir>: binDir holds server and client
make_rundir() {
  local name=$1 n=$2 bindir=$3 i
  RUN="$TESTS_DIR/run/$name"
  B="$RUN/cmake/build"
  rm -rf "$RUN"
  mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
  echo "$n" > "$RUN/server_config"
  for ((i = 0; i < n; i++)); do
    echo "$i  localhost $((5000 + 1000 * i)) $((5001 + 1000 * i))" >> "$RUN/server_config"
  done
  cp "$PROJ_DIR/parameters" "$RUN/parameters"
  cp "$bindir/server" "$bindir/client" "$PROJ_DIR/constants.txt" "$B/"
  [ -x "$TESTS_DIR/build/oracle_client" ] && cp "$TESTS_DIR/build/oracle_client" "$B/"
  return 0
}

# set_param <line> <value>: 1-based line of the parameters file (see Config.hpp)
#   10 number_of_clients 11 sublist_split_threshold 12 threshold_for_move
#   13 load_diff_percent_for_move 14 load_balance_periodicity_ms 15 load_balance
#   16 wait_time_for_others 17 sublist_merge_threshold
set_param() { sed -i "${1}s/.*/$2/" "$RUN/parameters"; }

wait_ports_free() {
  local t
  for t in $(seq 1 50); do
    ss -ltn 2>/dev/null | grep -qE ':(5000|5001|6000|6001|7000|7001) ' || return 0
    sleep 0.2
  done
}

# start_servers <n>: highest id first, as run_smoke.sh does
start_servers() {
  local n=$1 i
  wait_ports_free
  PIDS=()
  for ((i = n - 1; i >= 0; i--)); do
    (cd "$B" && exec ./server "$i" 8 8 > "logs/server$i.out" 2>&1) &
    PIDS+=($!)
  done
}

# servers_alive: 0 if every started server is still running
servers_alive() {
  local p
  for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null || return 1; done
  return 0
}

stop_servers() {
  local p
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null; done
  PIDS=()
}

# codes <clientOutput>: the response codes printed by the debug client, one line
codes() { sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -o 'returned: \[[0-9]\]' | grep -o '[0-9]' | tr -d '\n'; }
