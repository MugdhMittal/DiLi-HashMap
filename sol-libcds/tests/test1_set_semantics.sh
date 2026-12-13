#!/bin/bash
# SOL baseline spec 2.3 test 1: set semantics through the gRPC client (client mode 3).
# Mode 3 runs L I L I L R L R L I L R L (I R)x5 L on one key. Expected replies:
# find missing -> false, insert -> true, insert again -> false, remove -> true, remove again -> false.
source "$(dirname "$0")/lib.sh"
make_rundir test1 "${1:-$PROJ_DIR/cmake/build}"
start_server 8
(cd "$B" && timeout 60 ./client 0 3 > logs/client0.out 2>&1)
got=$(sed 's/\x1b\[[0-9;]*m//g' "$B/logs/client0.out" | grep -o 'returned: \[[01]' | grep -o '[01]$' | tr -d '\n')
expected="0110110001110""1111111111""0"
alive=1; server_alive || alive=0
stop_server
if [ "$got" == "$expected" ] && [ $alive -eq 1 ]; then echo "[test 1] PASS ($got)"; exit 0; fi
echo "[test 1] FAIL: got '$got' expected '$expected', server alive $alive"; exit 1
