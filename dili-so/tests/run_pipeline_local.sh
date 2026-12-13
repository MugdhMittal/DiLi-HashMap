#!/bin/bash
# Section 11 test 7 (and Verification step 3): the v1 benchmark pipeline on localhost.
#   run_pipeline_local.sh <binDir> <label> [clients=8] [loadCount=20000] [runCount=40000]
# Follows exp.sh / exp_server.sh / exp_client.sh without ssh: start 2 servers, run the v1
# client in mode 1 (ycsb_load.txt) and then mode 2 (ycsb_run.txt), kill the servers and
# check the results/ files: names, headers and column layout of v1.
source "$(dirname "$0")/lib.sh"
BIN=${1:-$PROJ_DIR/cmake/build}; LABEL=${2:-exp2}; CLIENTS=${3:-8}; NLOAD=${4:-20000}; NRUN=${5:-40000}
make_rundir "pipeline_${LABEL}" 2 "$BIN"
set_param 10 $CLIENTS
set_param 12 1000    # threshold_for_move: low enough that the local run moves sublists
set_param 14 1000    # load_balance_periodicity_ms
set_param 16 2000    # wait_time_for_others
python3 -I "$TESTS_DIR/gen_ycsb.py" "$B" "$NLOAD" "$NRUN" 50 7
start_servers 2
sleep 7
for ((c = 0; c < CLIENTS; c++)); do (cd "$B" && ./client $c 1 > logs/client${c}_load.out 2>&1) & done
wait $(jobs -p | tail -n $CLIENTS)
sleep 2
for ((c = 0; c < CLIENTS; c++)); do (cd "$B" && ./client $c 2 > logs/client${c}_expt.out 2>&1) & done
wait $(jobs -p | tail -n $CLIENTS)
sleep 3
alive=1; servers_alive || alive=0
stop_servers
fail=0
check() { # check <dir> <expectedFiles> <header> <awkLineCheck>
  local n; n=$(ls "$B/results/$1" | wc -l)
  [ "$n" -eq "$2" ] || { echo "  results/$1: $n files, expected $2"; fail=1; }
  for f in "$B/results/$1"/*; do
    [[ "$(head -1 "$f")" =~ ^($3)$ ]] || { echo "  $f: header '$(head -1 "$f")'"; fail=1; }
    tail -n +2 "$f" | awk -v columns="$(head -1 "$f" | awk '{print NF}')" "$4" || { echo "  $f: bad line format"; fail=1; }
  done
}
check load $CLIENTS "Operation TimeTaken\(ms\) Epochs\(ns\) Retries( status)?" \
  '!($1 ~ /^(Lookup|InsertAfter|Remove)$/ && $2 ~ /^[0-9.e+-]+$/ && $3 ~ /^[0-9]+$/ && $4 == "-1" && NF == columns && (NF == 4 || (NF == 5 && $5 == "ok"))) {exit 1}'
check experiment $CLIENTS "Operation TimeTaken\(ms\) Epochs\(ns\) Retries( status)?" \
  '!($1 ~ /^(Lookup|InsertAfter|Remove)$/ && $2 ~ /^[0-9.e+-]+$/ && $3 ~ /^[0-9]+$/ && $4 == "-1" && NF == columns && (NF == 4 || (NF == 5 && $5 == "ok"))) {exit 1}'
# v1 header: server_exp2.cpp writes ReplicationCount/Redos, server_exp.cpp DelegationCount/Redos. Lines: v1's Split / Move /
# Merge lines (6 fields), plus one MoveBreakdown line per Move (since 677e2b0: MoveBreakdown items dummies copy_ms quiesce_ms
# cas_attempts switch_ms total_ms, 8 fields)
check server 2 "Operation StartEpoch\(ns\) EndEpoch\(ns\) Duration\(ms\) (Replication|Delegation)Count/Redos SublistSize" \
  '!(($1 ~ /^(Split|Move|Merge)$/ && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ && $4 ~ /^[0-9.e+-]+$/ && $5 ~ /^-?[0-9]+$/ && $6 ~ /^[0-9]+$/ && NF == 6) ||
     ($1 == "MoveBreakdown" && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ && $4 ~ /^[0-9.e+-]+$/ && $5 ~ /^[0-9.e+-]+$/ && $6 ~ /^[0-9]+$/ &&
      $7 ~ /^[0-9.e+-]+$/ && $8 ~ /^[0-9.e+-]+$/ && NF == 8)) {exit 1}'
lines() { awk 'FNR > 1' "$B/results/$1"/* | wc -l; }
echo "[test 7] $LABEL: load lines $(lines load), experiment lines $(lines experiment)," \
  "Splits $(cat "$B"/results/server/* | grep -c '^Split '), Moves $(cat "$B"/results/server/* | grep -c '^Move '), MoveBreakdown lines $(cat "$B"/results/server/* | grep -c '^MoveBreakdown '), servers alive: $alive"
[ $alive -eq 1 ] || fail=1
[ $fail -eq 0 ] && echo "[test 7] $LABEL: PASS" || echo "[test 7] $LABEL: FAIL"
exit $fail
