#!/bin/bash
# Final E1 (library mode, tag final): sol-libcds, dili-so (B = 256), dili-v3, skiplist-v1; writes 0/10/90 %, threads 1/4/8/16; 3 reps.
# Method (final round, the same for every system): 1M-key load; settle (the DiLi drivers wait for one clean background pass,
# cap 30 s; sol-libcds and skiplist-v1 report 0); 10M-operation run (workloads/final10m). Release, unpinned, Merge off, no Moves,
# one run at a time, 10 min timeout per run, ulimit -v 6000000 (the 10M-op runs need more than the 3 GB used for stress tests).
#   e1.sh <finalTree> [reps=3] [systems="sol-libcds dili-so dili-v3 skiplist-v1"]   -> results/final/e1.csv, logs/e1_*
FT=$1; REPS=${2:-3}; SYSTEMS=${3:-"sol-libcds dili-so dili-v3 skiplist-v1"}
HERE="$(cd "$(dirname "$0")" && pwd)"; REPO="$(cd "$HERE/../.." && pwd)"; WL="$REPO/sol-libcds/bench/workloads/final10m"
CSV="$HERE/e1.csv"; mkdir -p "$HERE/logs"
export LD_LIBRARY_PATH="$HOME/.local/grpc/lib:$LD_LIBRARY_PATH"
declare -A ORACLE=([0]=1000000 [10]=1245919 [90]=3920239) # sequential set size of the load file + the 10M run file
[ -f "$CSV" ] || echo "system,writes,threads,rep,load_throughput,run_throughput,run_seconds,settle_s,settle_capped,run_splits,walks_per_pass,phase1_ms_per_pass,final_size,oracle_size,size_minus_oracle,peak_rss_mb,status,start_time" > "$CSV"
for rep in $(seq 1 $REPS); do for w in 0 10 90; do for t in 1 4 8 16; do for sys in $SYSTEMS; do
  grep -q "^$sys,$w,$t,$rep," "$CSV" && continue
  while [ "$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)" -lt 1536 ]; do echo "LOWMEM $(date +%T): available below 1.5 GB, paused"; sleep 60; done
  bin="$FT/$sys/cmake/build-release"
  RUN="$HOME/Projects/DiLi/final-run/e1"; B="$RUN/cmake/build"; rm -rf "$RUN"; mkdir -p "$B/results/load" "$B/results/experiment"
  echo 1 > "$RUN/server_config"; echo "0  localhost 5000 5001" >> "$RUN/server_config"
  [ -f "$FT/$sys/parameters" ] && cp "$FT/$sys/parameters" "$RUN/parameters"
  if [[ $sys == dili-* ]]; then
    [ "$(sed -n 17p "$RUN/parameters")" == 0 ] || { echo "Merge not off for $sys"; exit 1; }
    [ $sys == dili-so ] && { [ "$(sed -n 18p "$RUN/parameters")" == 8 ] && [ "$(sed -n 11p "$RUN/parameters")" == 768 ] || { echo "dili-so not at B = 256"; exit 1; }; }
  fi
  cp "$bin/libraryRun" "$B/"; [ -f "$FT/$sys/constants.txt" ] && cp "$FT/$sys/constants.txt" "$B/"
  ln -s "$WL/ycsb_load.txt" "$B/ycsb_load.txt"; ln -s "$WL/ycsb_run_w$w.txt" "$B/ycsb_run.txt"
  st0=$(date +%T)
  out=$(cd "$B" && ulimit -v 6000000 && /usr/bin/time -v -o "$RUN/time.txt" timeout 600 ./libraryRun $t 2>&1); rc=$?
  echo "$out" > "$HERE/logs/e1_${sys}_w${w}_t${t}_r${rep}.log"
  case $rc in 0) st=ok;; 3) st=background_hang;; 124) st=timeout;; 139) st=segfault;; 134) st=abort;; *) st=exit$rc;; esac
  load=$(echo "$out" | awk '$1=="LIBRARY" && $2=="load" {print $10}')
  run=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $10}')
  secs=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $8}')
  settle=$(echo "$out" | awk '$1=="LIBRARY" && $2=="settle" {print $4","$6}'); [ -z "$settle" ] && settle="0,0"
  d9=$(echo "$out" | awk '$1=="LIBRARY" && $2=="d9" {print $10","$6","$8}'); [ -z "$d9" ] && d9=",,"
  size=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
  rss=$(awk -F: '/Maximum resident set size/ {printf "%.1f", $2 / 1024}' "$RUN/time.txt")
  o=${ORACLE[$w]}
  echo "$sys,$w,$t,$rep,$load,$run,$secs,$settle,$d9,$size,$o,$(( ${size:-0} - o )),$rss,$st,$st0" | tee -a "$CSV"
  rm -rf "$RUN"
done; done; done; done
