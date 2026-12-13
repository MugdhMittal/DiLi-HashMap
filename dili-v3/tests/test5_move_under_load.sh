#!/bin/bash
# Section 11 test 5: Move under load, against a sequential oracle.
#   test5_move_under_load.sh <binDir> <label> [mergeThreshold=0] [loadCount=4000] [runCount=80000] [writePercent=50] [insertShare=0.5]
# Two servers, EXPERIMENT=2 build. 4 oracle clients run a YCSB-format 50%-write workload
# (load, then run) while server 0's balancer splits and moves. Every logged result and the
# final membership of every touched key are checked against the sequential oracle
# (oracle_client verify). Mismatches are reported as evidence for TODO-R2 / TODO-R3, not fixed.
source "$(dirname "$0")/lib.sh"
BIN=${1:-$PROJ_DIR/cmake/build}; LABEL=${2:-exp2}; MERGE=${3:-0}; NLOAD=${4:-4000}; NRUN=${5:-80000}; WPCT=${6:-50}; ISHARE=${7:-0.5}
CLIENTS=4
make_rundir "test5_${LABEL}_m${MERGE}" 2 "$BIN"
set_param 10 $CLIENTS
set_param 11 50      # sublist_split_threshold
set_param 12 300     # threshold_for_move
set_param 13 50      # load_diff_percent_for_move
set_param 14 1000    # load_balance_periodicity_ms
set_param 15 1       # load_balance
set_param 16 2000    # wait_time_for_others
set_param 17 $MERGE  # sublist_merge_threshold
python3 -I "$TESTS_DIR/gen_ycsb.py" "$B" "$NLOAD" "$NRUN" "$WPCT" 5 "$ISHARE"
start_servers 2
sleep 7
t0=$(date +%s.%N)
for ((c = 0; c < CLIENTS; c++)); do
  (cd "$B" && ./oracle_client run $c $CLIENTS ycsb_load.txt logs/oracle_load_$c.log > logs/oracle_load_$c.out 2>&1) &
done
wait $(jobs -p | tail -n $CLIENTS)
for ((c = 0; c < CLIENTS; c++)); do
  (cd "$B" && ./oracle_client run $c $CLIENTS ycsb_run.txt logs/oracle_run_$c.log > logs/oracle_run_$c.out 2>&1) &
done
wait $(jobs -p | tail -n $CLIENTS)
t1=$(date +%s.%N)
sleep 3   # let in-flight Moves finish before the final lookups
alive=1; servers_alive || alive=0
logs=""
for ((c = 0; c < CLIENTS; c++)); do logs="$logs logs/oracle_load_$c.log logs/oracle_run_$c.log"; done
# Each key belongs to one client, so concatenating that client's load and run logs keeps its order.
for ((c = 0; c < CLIENTS; c++)); do cat "$B/logs/oracle_load_$c.log" "$B/logs/oracle_run_$c.log" > "$B/logs/oracle_$c.log"; done
(cd "$B" && timeout 300 ./oracle_client verify logs/oracle_0.log logs/oracle_1.log logs/oracle_2.log logs/oracle_3.log) | tee "$B/logs/verify.out"
stop_servers
moves=$(cat "$B"/results/server/*server_0.txt | grep -c '^Move ')
splits=$(cat "$B"/results/server/*.txt | grep -c '^Split ')
merges=$(cat "$B"/results/server/*.txt | grep -c '^Merge ')
echo "[test 5] $LABEL merge=$MERGE: workload ran $(echo "$t1 - $t0" | bc) s; Moves $moves, Splits $splits, Merges $merges; servers alive at end: $alive"
grep -h '^Move ' "$B"/results/server/*server_0.txt | head -20
ok=1
grep -q "ORACLE MATCH" "$B/logs/verify.out" || ok=0
[ "$moves" -ge 1 ] || { echo "[test 5] no Move happened"; ok=0; }
[ $alive -eq 1 ] || ok=0
[ $ok -eq 1 ] && echo "[test 5] $LABEL merge=$MERGE: PASS" || echo "[test 5] $LABEL merge=$MERGE: FAIL"
exit $((1 - ok))
