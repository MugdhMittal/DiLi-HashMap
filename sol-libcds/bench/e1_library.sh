#!/bin/bash
# E1, thread scaling in library mode (SOL baseline spec 2.4): sol-libcds, dili-so, dili-v3,
# 1-16 threads, YCSB-A at 10/50/90% writes, the same files for every system.
#   e1_library.sh [reps=1] [threads="1 2 4 8 16"] [writes="10 50 90"]
# Each run: libraryRun <threads> = 1M-key load, then the 2M-operation run. Output: out/e1.csv
# (status: ok, background_hang (exit 3), timeout (10 min), segfault, abort, exitN; each run's
# output is kept in out/logs/). Rows already in the CSV are skipped, so the script resumes.
source "$(dirname "$0")/lib.sh"
REPS=${1:-1}; THREADS=${2:-"1 2 4 8 16"}; WRITES=${3:-"10 50 90"}
SYSTEMS=${SYSTEMS:-$([ "$VARIANT" == fix ] && echo "dili-so dili-v3" || echo "sol-libcds dili-so dili-v3")}
mkdir -p "$BENCH/out/archives"; CSV="$BENCH/out/e1$SUFFIX.csv"
[ -f "$CSV" ] || echo "system,writes,threads,rep,load_throughput,run_throughput,run_seconds,final_size,status" > "$CSV"
mkdir -p "$BENCH/out/logs"
for rep in $(seq 1 $REPS); do for w in $WRITES; do for t in $THREADS; do for sys in $SYSTEMS; do
  grep -q "^$sys,$w,$t,$rep," "$CSV" && continue
  make_tree "$BENCH/out/run/e1" $sys $([ $sys == sol-libcds ] && echo 1 || echo 2) 1 ycsb_run_w$w.txt
  out=$(cd "$B" && timeout 600 ./libraryRun $t 2>&1); rc=$?
  echo "$out" > "$BENCH/out/logs/e1${SUFFIX}_${sys}_w${w}_t${t}_r${rep}.log"
  case $rc in 0) st=ok;; 3) st=background_hang;; 124) st=timeout;; 139) st=segfault;; 134) st=abort;; *) st=exit$rc;; esac
  load=$(echo "$out" | awk '$1=="LIBRARY" && $2=="load" {print $10}')
  run=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $10}')
  secs=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $8}')
  size=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
  echo "$sys,$w,$t,$rep,$load,$run,$secs,$size,$st" | tee -a "$CSV"
  [ $rep -eq 1 ] && archive "e1${SUFFIX}_${sys}_w${w}_t${t}" || rm -rf "$RUN"
done; done; done; done
