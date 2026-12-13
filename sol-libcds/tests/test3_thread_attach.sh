#!/bin/bash
# SOL baseline spec 2.3 test 3: every gRPC completion-queue thread attaches to libcds before
# its first set access. 32 v1 clients (mode 2) against one server with 16 completion-queue
# threads. The packaged libcds is a release build: a thread that never attached gets a null
# hp::smr::tls() and the server crashes on its first guard. Pass = no assertion / abort /
# "not attached" message, the server is still alive, and all 32 result files are complete.
source "$(dirname "$0")/lib.sh"
make_rundir test3 "${1:-$PROJ_DIR/cmake/build}"
CLIENTS=32
set_param 10 $CLIENTS
python3 -I "$TESTS_DIR/gen_ycsb.py" "$B" 20000 64000 50 3
start_server 16
for ((c = 0; c < CLIENTS; c++)); do (cd "$B" && ./client $c 2 > logs/client$c.out 2>&1) & done
wait $(jobs -p | tail -n $CLIENTS)
sleep 1
alive=1; server_alive || alive=0
stop_server
bad=$(grep -ciE "assert|not attached|abort|terminate|segmentation" "$B/logs/server0.out")
files=$(ls "$B/results/experiment" | wc -l)
lines=$(awk 'FNR == 1 {has_status = ($5 == "status"); next} (has_status && $5 == "ok") || (!has_status && NF == 4)' "$B"/results/experiment/* | wc -l)
echo "[test 3] server alive $alive, assertion/abort lines $bad, result files $files, operations logged $lines"
[ $alive -eq 1 ] && [ "$bad" -eq 0 ] && [ "$files" -eq $CLIENTS ] && [ "$lines" -ge 64000 ] && { echo "[test 3] PASS"; exit 0; }
echo "[test 3] FAIL"; exit 1
