#!/bin/bash
# Run from ~/Projects/DiLi/Distributed_Lock_Free:  bash run_smoke.sh
# Starts 2 servers (server_config: localhost 5000/5001 and 6000/6001), runs the built-in client test, stops the servers.
export LD_LIBRARY_PATH="$HOME/.local/grpc/lib:$LD_LIBRARY_PATH"
cd "$(dirname "$0")/cmake/build"
mkdir -p results/server results/experiment logs
./server 1 8 8 > logs/server1.out 2>&1 &
P1=$!
./server 0 8 8 > logs/server0.out 2>&1 &
P0=$!
sleep 20
./client 0 3
./client 1 3
kill $P0 $P1
