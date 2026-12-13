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
export DILI_VERIFY_D9=1 # D9 (A.11 test 3): each Phase-1 pass walks every entry that became local (Move-in, Split right half) or was merged into
export DILI_VERIFY_FILL=1 # D8 F1+ (A.10 test 3): each period, after Phase 0, every local index (moved-in ones too) must be filled
export DILI_VERIFY_ORDER=1 # D6: each server's background loop reports order violations and duplicate identities of its sublists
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
# The servers write the check lines to their own files, logs/checks_server<N>.txt (one complete line per write, so the debug
# output on stdout cannot split them); they are collected into logs/check_lines.txt and parsed from there (every number at least
# one digit, the whole line).
CHK="$B/logs/check_lines.txt"
cat "$B"/logs/checks_server*.txt 2>/dev/null | grep -aE "^(ORDER-CHECK server [0-9]+ violations [0-9]+ dummies [0-9]+|FILL-CHECK server [0-9]+ entries [0-9]+ moved-in [0-9]+ unfilled [0-9]+ skipped [0-9]+ pending-unfilled [0-9]+|D9-CHECK server [0-9]+ required [0-9]+ walked [0-9]+)$" > "$CHK"
badFmt=$(cat "$B"/logs/checks_server*.txt 2>/dev/null | grep -avcE "^(ORDER-CHECK server [0-9]+ violations [0-9]+ dummies [0-9]+|FILL-CHECK server [0-9]+ entries [0-9]+ moved-in [0-9]+ unfilled [0-9]+ skipped [0-9]+ pending-unfilled [0-9]+|D9-CHECK server [0-9]+ required [0-9]+ walked [0-9]+)$")
orderLines=$(grep -c "^ORDER-CHECK " "$CHK")
orderBad=$(grep "^ORDER-CHECK " "$CHK" | awk '$5 > 0 {b++} END {print b + 0}')
dummies0=$(grep "^ORDER-CHECK server 0 violations [0-9]* dummies " "$CHK" | tail -n 1 | awk '{print $7}')
dummies1=$(grep "^ORDER-CHECK server 1 violations [0-9]* dummies " "$CHK" | tail -n 1 | awk '{print $7}')
echo "[test 5] $LABEL merge=$MERGE: order checks $orderLines, with violations $orderBad (strict order, unique identities, every sublist, every period, both servers); dummies in the last check: server 0 ${dummies0:-0}, server 1 ${dummies1:-0}"
fillLines=$(grep "^FILL-CHECK " "$CHK")
fillN=$(echo "$fillLines" | grep -c FILL-CHECK); fillBad=$(echo "$fillLines" | awk '$13 > 0 {b++} END {print b + 0}')
fillMovedIn=$(echo "$fillLines" | awk '$7 > 0 {m++} END {print m + 0}')
fillUnf=$(echo "$fillLines" | awk '{u += $9} END {print u + 0}'); fillSkip=$(echo "$fillLines" | awk '{k += $11} END {print k + 0}')
echo "[test 5] $LABEL merge=$MERGE: fill checks $fillN: unfilled after Phase 0 $fillUnf, switched in after Phase 0 (checked next period) $fillSkip, still unfilled one period later $fillBad; checks that saw a moved-in sublist $fillMovedIn"
d9Lines=$(grep "^D9-CHECK " "$CHK")
d9N=$(echo "$d9Lines" | grep -c D9-CHECK); d9Bad=$(echo "$d9Lines" | awk '$5 != $7 {b++} END {print b + 0}')
d9Req1=$(echo "$d9Lines" | awk '$3 == 1 {r += $5} END {print r + 0}'); d9Req=$(echo "$d9Lines" | awk '{r += $5} END {print r + 0}')
echo "[test 5] $LABEL merge=$MERGE: D9 checks $d9N, required walks $d9Req (server 1, i.e. Move-ins: $d9Req1), passes with a required entry not walked $d9Bad"
ok=1
[ "$badFmt" -eq 0 ] || { echo "[test 5] $badFmt check line(s) with a bad format"; ok=0; }
[ "$d9Bad" -eq 0 ] && [ "$d9N" -gt 0 ] && [ "$d9Req1" -gt 0 ] || { echo "[test 5] D9: a fresh entry was not walked (or no Move-in was checked)"; ok=0; }
[ "$fillBad" -eq 0 ] && [ "$fillN" -gt 0 ] && [ "$fillMovedIn" -gt 0 ] || { echo "[test 5] D8 F1+: an index was still not filled one period after Phase 0 (or no moved-in sublist was checked)"; ok=0; }
[ "$orderBad" -eq 0 ] && [ "$orderLines" -gt 0 ] || ok=0
grep -q "ORACLE MATCH" "$B/logs/verify.out" || ok=0
[ "$moves" -ge 1 ] || { echo "[test 5] no Move happened"; ok=0; }
[ $alive -eq 1 ] || ok=0
[ $ok -eq 1 ] && echo "[test 5] $LABEL merge=$MERGE: PASS" || echo "[test 5] $LABEL merge=$MERGE: FAIL"
exit $((1 - ok))
