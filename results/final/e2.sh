#!/bin/bash
# Final E2 (single gRPC server, tag final): sol-libcds, dili-so (B = 256), dili-v3; 50 % writes (the earlier E2 workload: 1M-key
# load, 2M-op run, bench/workloads); 8 and 32 v1 clients; 3 reps. Settle: after the clients' load, the run starts when the server
# prints a complete "BG-PASS ... splits 0 fills 0" line for a pass that started after the load (DILI_PASS_LOG), cap 30 s;
# sol-libcds has no background thread (0). Run-phase Splits = server Split lines that start after the run began; walks per pass =
# mean over the BG-PASS lines printed during the run. Release, unpinned, Merge off, one run at a time.
#   e2.sh <finalTree> [reps=3]   -> e2.csv in DILI_RESULTS_DIR or a fresh e2-rpc.* directory, archives/
FT=$1; REPS=${2:-3}
HERE="$(cd "$(dirname "$0")" && pwd)"; source "$HERE/../../sol-libcds/bench/lib.sh"
OUT=$(rpc_output_dir "$HERE" "e2") || exit 1
WORKLOADS="$BENCH/workloads"; CSV="$OUT/e2.csv"; mkdir -p "$OUT/archives"
export DILI_PASS_LOG=1
prepare_rpc_csv "$CSV" "system,writes,clients,rep,load_throughput,run_throughput,run_seconds,settle_s,settle_capped,run_splits,walks_per_pass,peak_rss_mb,server_alive,status,start_time,errors" || exit 1
pass_lines() { grep -ao "BG-PASS server 0 splits [0-9]* fills [0-9]* walks [0-9]*$" "$B/logs/server0.out" 2>/dev/null; }
for rep in $(seq 1 $REPS); do for c in 8 32; do for sys in sol-libcds dili-so dili-v3; do
  w=50
  grep -q "^$sys,$w,$c,$rep," "$CSV" && continue
  while [ "$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)" -lt 1536 ]; do echo "LOWMEM $(date +%T): available below 1.5 GB, paused"; sleep 60; done
  RUN=$(mktemp -d "$OUT/.run.XXXXXXXX") || exit 1; B="$RUN/cmake/build"; SYS=$sys
  rm -rf "$RUN"; mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
  echo 1 > "$RUN/server_config"; echo "0  localhost $PORT_BASE $((PORT_BASE + 1))" >> "$RUN/server_config"
  cp "$FT/$sys/parameters" "$RUN/parameters"; set_param 10 $c
  [[ $sys == dili-* ]] && { [ "$(sed -n 17p "$RUN/parameters")" == 0 ] || { echo "Merge not off"; exit 1; }; }
  cp "$FT/$sys/cmake/build-release/server" "$FT/$sys/cmake/build-release/client" "$B/"
  [ -f "$FT/$sys/constants.txt" ] && cp "$FT/$sys/constants.txt" "$B/"
  ln -s "$WORKLOADS/ycsb_load.txt" "$B/ycsb_load.txt"; ln -s "$WORKLOADS/ycsb_run_w$w.txt" "$B/ycsb_run.txt"
  st0=$(date +%T)
  start_servers 1; sleep 3
  run_clients $c 1
  settle=0; capped=0
  if [[ $sys == dili-* ]]; then
    n0=$(pass_lines | wc -l); t0=$(date +%s.%N); capped=1
    while (( $(echo "$(date +%s.%N) - $t0 < 30" | bc) )); do
      if pass_lines | awk -v n0=$n0 'NR > n0 + 1 && $5 == 0 && $7 == 0 {f = 1} END {exit !f}'; then capped=0; break; fi
      sleep 0.05
    done
    settle=$(echo "$(date +%s.%N) - $t0" | bc)
  fi
  n1=$(pass_lines | wc -l); runStartNs=$(date +%s%N)
  run_clients $c 2
  metrics=$(rpc_result "$B/results/load" "$B/results/experiment") || { stop_servers; exit 1; }
  read -r _ _ _ secs _ run _ errors _ load _ rpc_state <<< "$metrics"
  n2=$(pass_lines | wc -l)
  alive=1; servers_alive || alive=0
  stop_servers
  runSplits=$(cat "$B"/results/server/*.txt 2>/dev/null | awk -v t=$runStartNs '$1 == "Split" && $2 >= t {n++} END {print n + 0}')
  walks=$(pass_lines | awk -v a=$n1 -v b=$n2 'NR > a && NR <= b {s += $9; n++} END {if (n) printf "%.1f", s / n}')
  [[ $sys == sol-libcds ]] && { runSplits=""; walks=""; }
  st=$([ $alive -eq 1 ] && [ -n "$run" ] && echo ok || echo server_died)
  [ "$rpc_state" != INVALID ] || st=INVALID
  echo "$sys,$w,$c,$rep,$load,$run,$secs,$settle,$capped,$runSplits,$walks,$((PEAK_RSS_KB / 1024)),$alive,$st,$st0,$errors" | tee -a "$CSV"
  (cd "$B" && tar -zcf "$OUT/archives/e2_${sys}_c${c}_r${rep}.tar.gz" logs results 2>/dev/null); rm -rf "$RUN"
done; done; done
