#!/bin/bash
# V1-c measurement (deviations doc Section 9, test 3): dili-v3's E1 load-phase throughput with the
# binaries in dili-v3/cmake/build-fix, on the shared 50%-write workload. Not part of E1.
#   v1c_measure.sh <label> [threads="1 4 8 16"]       appends to out/v1c_load.csv
source "$(dirname "$0")/lib.sh"
LABEL=$1; THREADS=${2:-"1 4 8 16"}; VARIANT=fix
CSV="$BENCH/out/v1c_load.csv"; mkdir -p "$BENCH/out"
[ -f "$CSV" ] || echo "label,threads,load_throughput,run_throughput,final_size,splits" > "$CSV"
for t in $THREADS; do
  make_tree "$BENCH/out/run/v1c" dili-v3 2 1 ycsb_run_w50.txt
  out=$(cd "$B" && timeout 600 ./libraryRun $t 2>&1)
  load=$(echo "$out" | awk '$1=="LIBRARY" && $2=="load" {print $10}')
  run=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $10}')
  size=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
  splits=$(echo "$out" | awk '$1=="LIBRARY" && $2=="splits" {print $3}')
  echo "$LABEL,$t,$load,$run,$size,$splits" | tee -a "$CSV"
  rm -rf "$RUN"
done
