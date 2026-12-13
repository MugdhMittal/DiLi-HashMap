#!/bin/bash
# Shared helpers for the sol-libcds tests. Each test runs in tests/run/<name>/, laid out like
# the project (server_config, parameters, cmake/build/) because the binaries open
# ../../server_config and ../../parameters. The project's own server_config is not touched.
TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJ_DIR="$(cd "$TESTS_DIR/.." && pwd)"
export LD_LIBRARY_PATH="$HOME/.local/grpc/lib:$LD_LIBRARY_PATH"
PIDS=()

# make_rundir <name> <binDir>: one server on localhost 5000
make_rundir() {
  RUN="$TESTS_DIR/run/$1"; B="$RUN/cmake/build"
  rm -rf "$RUN"; mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
  printf '1\n0  localhost 5000 5001\n' > "$RUN/server_config"
  cp "$PROJ_DIR/parameters" "$RUN/parameters"
  cp "$2/server" "$2/client" "$B/"
}
# set_param <line> <value>: 1-based line of the parameters file (10 = number_of_clients)
set_param() { sed -i "${1}s/.*/$2/" "$RUN/parameters"; }
wait_port_free() { local t; for t in $(seq 1 50); do ss -ltn | grep -q ':5000 ' || return 0; sleep 0.2; done; }
# start_server <threads>
start_server() { wait_port_free; (cd "$B" && exec ./server 0 "$1" > logs/server0.out 2>&1) & PIDS=($!); sleep 2; }
server_alive() { kill -0 "${PIDS[0]}" 2>/dev/null; }
stop_server() { kill "${PIDS[@]}" 2>/dev/null; wait "${PIDS[@]}" 2>/dev/null; PIDS=(); }
