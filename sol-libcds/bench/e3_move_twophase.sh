#!/bin/bash
# E3 two-phase Move run (DiLi v3 VII Move experiment), dili-v3 and dili-so, 2 servers,
# EXPERIMENT=1 start-up, size-driven balancing off (load_balance = 0), Split still on.
#   e3_move_twophase.sh [clients=16] [opsPhase1=300000] [opsPhase2=900000] [moveAfterS=3]
# 1M-key YCSB load, then phase 1 (each server's clients use local keys), then phase 2 (S1's
# clients switch to a hot quarter of S0's keys); moveAfterS seconds into phase 2 the script
# drops move_request into server 0's directory and server 0 Moves the hot sublists to S1.
# Output: out/e3_move.csv and out/e3_move_<system>_timeline.txt (ops per second)
source "$(dirname "$0")/lib.sh"
C=${1:-16}; N1=${2:-300000}; N2=${3:-900000}; AFTER=${4:-3}
mkdir -p "$BENCH/out" || exit 1
OUT=$(rpc_output_dir "$BENCH/out" "e3_move_twophase") || exit 1
mkdir -p "$OUT/archives"; CSV="$OUT/e3_move$SUFFIX.csv"
prepare_rpc_csv "$CSV" "system,clients,phase1_throughput,phase2_before_move,phase2_during_move,phase2_after_move,moves,move_ms_total,moved_items,servers_alive,status,errors" || exit 1
half=$((C / 2))
for sys in dili-v3 dili-so; do
  grep -q "^$sys,$C," "$CSV" && continue   # resume
  make_tree "$OUT/run/e3move" $sys 1 2 ycsb_run_w10.txt
  set_param 10 $C
  set_param 15 0
  G1="$RUN/g1/cmake/build"; mkdir -p "$G1/results/experiment" "$G1/results/load" "$G1/logs"
  cp "$RUN/server_config" "$RUN/parameters" "$RUN/g1/"; cp "$B/client" "$G1/"
  python3 -I "$BENCH/gen_twophase.py" $sys "$WORKLOADS/ycsb_load.txt" "$RUN/phases" $N1 $N2
  start_servers 2; sleep 12          # EXPERIMENT=1: split and move at 5 s
  run_clients $C 1                   # 1M-key load through both servers
  for p in 1 2; do
    rm -f "$B/ycsb_run.txt" "$G1/ycsb_run.txt"
    ln -s "$RUN/phases/g0_phase$p.txt" "$B/ycsb_run.txt"; ln -s "$RUN/phases/g1_phase$p.txt" "$G1/ycsb_run.txt"
    mkdir -p "$B/results/phase$p" "$G1/results/phase$p"
    ( run_clients $half 2 "$B" 0 2 ) &
    g0=$!
    ( run_clients $half 2 "$G1" 1 2 ) &
    g1=$!
    if [ $p -eq 2 ]; then sleep $AFTER; cp "$RUN/phases/move_request" "$B/move_request"; fi
    wait $g0 $g1
    mv "$B"/results/experiment/* "$B/results/phase$p/"; mv "$G1"/results/experiment/* "$G1/results/phase$p/"
  done
  sleep 2
  alive=1; servers_alive || alive=0
  stop_servers
  python3 -I "$BENCH/twophase_summary.py" "$B" "$G1" "$OUT/e3_move${SUFFIX}_${sys}_timeline.txt" --errors > "$RUN/summary.txt" || exit 1
  cat "$RUN/summary.txt"
  summary=$(tail -1 "$RUN/summary.txt")
  load_metrics=$(throughput "$B/results/load" --errors) || exit 1
  read -r _ _ _ _ _ _ _ load_errors <<< "$load_metrics"
  errors=$((load_errors + ${summary##*,}))
  status=ok
  [ "$alive" -eq 1 ] || status=server_died
  [ "$errors" -eq 0 ] || status=INVALID
  echo "$sys,$C,${summary%,*},$alive,$status,$errors" | tee -a "$CSV"
  (cd "$RUN" && tar -zcf "$OUT/archives/results_e3_move${SUFFIX}_${sys}.tar.gz" cmake/build/results cmake/build/logs g1/cmake/build/results)
  rm -rf "$RUN"
done
