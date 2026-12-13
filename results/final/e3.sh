#!/bin/bash
# Final E3 (localhost, tag final): dili-so (B = 256) and dili-v3, 2 and 4 servers, EXPERIMENT=2, 10 % writes (bench/workloads: 1M-key
# load, 2M-op run), 32 v1 clients, 3 reps. Procedure as e3_move_breakdown.sh: balancer on (server 0), wait_time_for_others 5 s,
# Merge off; load, then wait until no Move for 5 s (cap 300 s: the balance settle time), then the run. Every Move writes a
# MoveBreakdown line (items dummies copy_ms quiesce_ms cas_attempts switch_ms total_ms). Release, unpinned, one run at a time.
#   e3.sh <finalTree> [reps=3]   -> e3.csv in DILI_RESULTS_DIR or a fresh e3-rpc.* directory (per run), e3_moves_raw.csv (every Move), archives/
FT=$1; REPS=${2:-3}; C=32
HERE="$(cd "$(dirname "$0")" && pwd)"; source "$HERE/../../sol-libcds/bench/lib.sh"
OUT=$(rpc_output_dir "$HERE" "e3") || exit 1
WORKLOADS="$BENCH/workloads"; CSV="$OUT/e3.csv"; RAW="$OUT/e3_moves_raw.csv"; mkdir -p "$OUT/archives"
prepare_rpc_csv "$CSV" "system,servers,rep,load_throughput,run_throughput,run_seconds,moves,balance_settle_s,balance_capped,splits,mean_items,mean_dummies,mean_copy_ms,mean_quiesce_ms,mean_switch_ms,mean_total_ms,max_total_ms,peak_rss_mb,servers_alive,status,start_time,errors" || exit 1
[ -f "$RAW" ] || echo "system,servers,rep,items,dummies,copy_ms,quiesce_ms,cas_attempts,switch_ms,total_ms" > "$RAW"
for rep in $(seq 1 $REPS); do for n in 2 4; do for sys in dili-so dili-v3; do
  grep -q "^$sys,$n,$rep," "$CSV" && continue
  while [ "$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)" -lt 1536 ]; do echo "LOWMEM $(date +%T): available below 1.5 GB, paused"; sleep 60; done
  RUN=$(mktemp -d "$OUT/.run.XXXXXXXX") || exit 1; B="$RUN/cmake/build"; SYS=$sys
  rm -rf "$RUN"; mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
  echo "$n" > "$RUN/server_config"
  for ((i = 0; i < n; i++)); do echo "$i  localhost $((PORT_BASE + 1000 * i)) $((PORT_BASE + 1 + 1000 * i))" >> "$RUN/server_config"; done
  cp "$FT/$sys/parameters" "$RUN/parameters"; set_param 10 $C; set_param 16 5000
  [ "$(sed -n 17p "$RUN/parameters")" == 0 ] && [ "$(sed -n 15p "$RUN/parameters")" == 1 ] || { echo "Merge not off or balancer off"; exit 1; }
  cp "$FT/$sys/cmake/build-release/server" "$FT/$sys/cmake/build-release/client" "$B/"
  [ -f "$FT/$sys/constants.txt" ] && cp "$FT/$sys/constants.txt" "$B/"
  ln -s "$WORKLOADS/ycsb_load.txt" "$B/ycsb_load.txt"; ln -s "$WORKLOADS/ycsb_run_w10.txt" "$B/ycsb_run.txt"
  st0=$(date +%T)
  start_servers $n; sleep 8
  run_clients $C 1
  waited=0; last=-1; stable=0
  while [ $waited -lt 300 ] && [ $stable -lt 5 ]; do
    m=$(cat "$B"/results/server/*.txt 2>/dev/null | grep -c '^Move ')
    [ "$m" == "$last" ] && stable=$((stable + 1)) || stable=0
    last=$m; sleep 1; waited=$((waited + 1))
  done
  capped=$([ $stable -lt 5 ] && echo 1 || echo 0)
  run_clients $C 2
  metrics=$(rpc_result "$B/results/load" "$B/results/experiment") || { stop_servers; exit 1; }
  read -r _ _ _ secs _ run _ errors _ load _ rpc_state <<< "$metrics"
  alive=1; servers_alive || alive=0
  stop_servers
  cat "$B"/results/server/*.txt | grep '^MoveBreakdown ' | awk -v s=$sys -v n=$n -v r=$rep '{print s","n","r","$2","$3","$4","$5","$6","$7","$8}' >> "$RAW"
  moves=$(cat "$B"/results/server/*.txt | grep -c '^Move ')
  splits=$(cat "$B"/results/server/*.txt | grep -c '^Split ')
  stats=$(cat "$B"/results/server/*.txt | grep '^MoveBreakdown ' | awk '{n++; it+=$2; du+=$3; co+=$4; qu+=$5; sw+=$7; to+=$8; if ($8 > mx) mx = $8}
    END {if (n) printf "%.1f,%.1f,%.2f,%.3f,%.3f,%.2f,%.2f", it/n, du/n, co/n, qu/n, sw/n, to/n, mx; else printf ",,,,,,"}')
  st=$([ $alive -eq 1 ] && [ -n "$run" ] && echo ok || echo server_died)
  [ "$rpc_state" != INVALID ] || st=INVALID
  echo "$sys,$n,$rep,$load,$run,$secs,$moves,$waited,$capped,$splits,$stats,$((PEAK_RSS_KB / 1024)),$alive,$st,$st0,$errors" | tee -a "$CSV"
  (cd "$B" && tar -zcf "$OUT/archives/e3_${sys}_n${n}_r${rep}.tar.gz" logs results 2>/dev/null); rm -rf "$RUN"
done; done; done
