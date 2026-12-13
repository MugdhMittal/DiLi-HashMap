#!/bin/bash
# Section 11 test 1 (and the run_smoke.sh check): set semantics with client mode 3.
#   test1_set_semantics.sh <binDir> <label>     binDir: a Debug build (EXPERIMENT=1 or 2)
# Runs one server + client 0, then two servers + clients 0 and 1 (client 1 goes through
# server 1, so its operations are delegated). Expected codes for mode 3's sequence
# L I L I L R L R L I L R L (I R)x5 L: 2 1 1 2 1 1 2 2 2 1 1 1 2 (1 1)x5 2.
source "$(dirname "$0")/lib.sh"
BIN=${1:-$PROJ_DIR/cmake/build}; LABEL=${2:-exp2}
EXPECTED="2112112221112""1111111111""2"
fail=0
for n in 1 2; do
  make_rundir "test1_${LABEL}_${n}srv" "$n" "$BIN"
  start_servers "$n"
  sleep 12   # 5 s start-up sleep, RegisterSublist, and with EXPERIMENT=1 the split + moves
  for ((c = 0; c < n; c++)); do
    (cd "$B" && timeout 60 ./client "$c" 3 > "logs/client$c.out" 2>&1)
    got=$(codes "$B/logs/client$c.out")
    if [ "$got" == "$EXPECTED" ]; then
      echo "[test 1] $LABEL, $n server(s), client $c: PASS ($got)"
    else
      echo "[test 1] $LABEL, $n server(s), client $c: FAIL got '$got' expected '$EXPECTED'"; fail=1
    fi
  done
  servers_alive || { echo "[test 1] $LABEL: a server died"; fail=1; }
  stop_servers
done
exit $fail
