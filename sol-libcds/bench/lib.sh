#!/bin/bash
# Shared helpers for the E1-E3 comparison scripts (SOL baseline spec 2.4).
# Every run gets a tree out/<exp>/<config>/{server_config,parameters,cmake/build/} laid out like
# a project (the binaries open ../../server_config, ../../parameters and files in their cwd).
BENCH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$BENCH/../.." && pwd)"
WORKLOADS="$BENCH/workloads"
export LD_LIBRARY_PATH="$HOME/.local/grpc/lib:$LD_LIBRARY_PATH"
PIDS=()
# PORT_BASE: server i listens on PORT_BASE + 1000 i (clients) and + 1 (servers); set it per
# script so E2 and E3 can run at the same time
PORT_BASE=${PORT_BASE:-5000}
# VARIANT=fix: the fixed dili-v3 / dili-so (FIX-R5, FIX-R2) from each project's cmake/build-fix
# (EXPERIMENT=2) and cmake/build-fix-exp1; results go to *_fix.csv. Default: the unfixed
# Release builds in bench/build/.
VARIANT=${VARIANT:-}
SUFFIX=$([ "$VARIANT" == fix ] && echo _fix || echo "")

# make_tree <dir> <system> <experiment> <numServers> <runFile>
#   system: sol-libcds | dili-v3 | dili-so. Parameters come from the system's own file.
make_tree() {
  local dir=$1 sys=$2 exp=$3 n=$4 run=$5 i
  RUN="$dir"; B="$RUN/cmake/build"; SYS=$sys
  rm -rf "$RUN"; mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
  echo "$n" > "$RUN/server_config"
  for ((i = 0; i < n; i++)); do echo "$i  localhost $((PORT_BASE + 1000 * i)) $((PORT_BASE + 1 + 1000 * i))" >> "$RUN/server_config"; done
  cp "$REPO/$sys/parameters" "$RUN/parameters"
  local bin="$BENCH/build/$sys-exp$exp"
  if [ "$VARIANT" == fix ] && [ "$sys" != sol-libcds ]; then
    bin="$REPO/$sys/cmake/build-fix$([ $exp == 1 ] && echo -exp1)"
  fi
  cp "$bin/server" "$bin/client" "$bin/libraryRun" "$B/"
  [ -f "$REPO/$sys/constants.txt" ] && cp "$REPO/$sys/constants.txt" "$B/"
  ln -s "$WORKLOADS/ycsb_load.txt" "$B/ycsb_load.txt"
  ln -s "$WORKLOADS/$run" "$B/ycsb_run.txt"
  return 0
}
# set_param <line> <value> (1-based; DiLi: 10 clients, 11 split, 12 move threshold,
# 14 LB period, 15 LB on, 16 wait_time_for_others; sol-libcds: 10 clients)
set_param() { sed -i "${1}s/.*/$2/" "$RUN/parameters"; }

ports_free() { # waits until none of this tree's ports is still bound
  local t ports
  ports=$(awk 'NR > 1 {printf ":%s |:%s |", $3, $4}' "$RUN/server_config" | sed 's/|$//')
  for t in $(seq 1 100); do
    ss -ltn | grep -qE "$ports" || return 0
    sleep 0.2
  done
}
# start_servers <n>: sol-libcds: ./server <id> 16 (exp_server.sh); DiLi: ./server <id> 8 8 (run_smoke.sh, exp_server.sh)
start_servers() {
  local n=$1 i
  ports_free; PIDS=()
  for ((i = n - 1; i >= 0; i--)); do
    if [ "$SYS" == "sol-libcds" ]; then (cd "$B" && exec ./server "$i" 16 > "logs/server$i.out" 2>&1) &
    else (cd "$B" && exec ./server "$i" 8 8 > "logs/server$i.out" 2>&1) & fi
    PIDS+=($!)
  done
}
servers_alive() { local p; for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null || return 1; done; return 0; }
stop_servers() { local p; PEAK_RSS_KB=0; for p in "${PIDS[@]}"; do local r; r=$(awk '/VmHWM/ {print $2}' /proc/$p/status 2>/dev/null); [ -n "$r" ] && [ "$r" -gt "$PEAK_RSS_KB" ] && PEAK_RSS_KB=$r; done; for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done; for p in "${PIDS[@]}"; do wait "$p" 2>/dev/null; done; PIDS=(); }

# run_clients <count> <mode> [dir=$B] [firstId=0] [step=1]: v1 clients, mode 1 = load, 2 = run
run_clients() {
  local c=$1 mode=$2 dir=${3:-$B} first=${4:-0} step=${5:-1} i pids=() flags=()
  if [ -n "${DILI_RPC_TIMEOUT_MS:-}" ]; then
    flags=(--rpc-timeout-ms "$DILI_RPC_TIMEOUT_MS")
  fi
  for ((i = 0; i < c; i++)); do
    local id=$((first + i * step))
    (cd "$dir" && exec ./client "$id" "$mode" "${flags[@]}" > logs/client${id}_m$mode.out 2>&1) & pids+=($!)
  done
  wait "${pids[@]}"
}

# throughput <resultsDir>: ops, span (s) and ops/s over v1 client result files
#   (span = last finish epoch - first start epoch, start = finish - TimeTaken)
throughput() { python3 -I "$BENCH/throughput.py" "$@"; }

# rpc_result <loadDir> <runDir>: run metrics, combined errors, load throughput and validity.
rpc_result() {
  local load_result run_result ops secs run errors load load_errors state=ok
  load_result=$(throughput "$1" --errors) || return
  run_result=$(throughput "$2" --errors) || return
  read -r _ _ _ _ _ load _ load_errors <<< "$load_result"
  read -r _ ops _ secs _ run _ errors <<< "$run_result"
  errors=$((errors + load_errors))
  if ((errors > 0)); then
    state=INVALID
  fi
  printf 'ops %s seconds %s throughput %s errors %s load_throughput %s status %s\n' \
    "$ops" "$secs" "$run" "$errors" "$load" "$state"
}

# rpc_output_dir <scriptDir> <experiment>: protect original result paths.
rpc_output_dir() {
  if [ -n "${DILI_RESULTS_DIR:-}" ]; then
    mkdir -p -- "$DILI_RESULTS_DIR" || return
    (cd -- "$DILI_RESULTS_DIR" && pwd)
  else
    mktemp -d "$1/$2-rpc.XXXXXXXX"
  fi
}

# prepare_rpc_csv <path> <header>: resume only files with the new schema.
prepare_rpc_csv() {
  if [ -e "$1" ]; then
    if [ "$(head -n 1 -- "$1")" != "$2" ]; then
      printf 'Unexpected CSV header in %s; choose a fresh output directory.\n' "$1" >&2
      return 1
    fi
  else
    printf '%s\n' "$2" > "$1"
  fi
}

# archive <name> [outputDir]: keep the v1-format result files as results_<name>.tar.gz, as exp.sh does
archive() { (cd "$B" && tar -zcf "${2:-$BENCH/out}/archives/results_$1.tar.gz" results logs 2>/dev/null); rm -rf "$RUN"; }
