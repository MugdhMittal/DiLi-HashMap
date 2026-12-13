#!/bin/bash
# Shared YCSB workload files for comparisons E1-E3 (SOL baseline spec 2.4), generated with
# YCSB-cpp (github.com/ls4154/YCSB-cpp, its basic DB prints the trace like Java YCSB's BasicDB).
#   gen_workloads.sh [outDir=bench/workloads] [ycsbBinary=~/.local/src/YCSB-cpp/build/ycsb]
#   WRITES="10 50 90" (default) selects the run files; WRITES=0 makes the read-only run file
#   ycsb_run_w0.txt (diagnosis round, results/diagnosis/). SKIP_LOAD=1 keeps the existing load file.
#   RECORDS (default 1000000) and OPS (default 2000000) set the load size and run length; diagnosis 2 (callgrind):
#   RECORDS=100000 OPS=200000 WRITES=0 gen_workloads.sh workloads/small
# Workload A template, zipfian requests, hashed insert order (YCSB defaults), 1M-key load and
# 2M-operation runs at 10/50/90% writes; writes are split evenly between INSERT and UPDATE
# (v1's clients map UPDATE to remove), as in DiLi v3 VII. The README pipeline keeps INSERT /
# READ / UPDATE lines; awk keeps the op and the key, dropping 'usertable' and the field list.
set -e
OUT=${1:-$(cd "$(dirname "$0")" && pwd)/workloads}
YCSB=${2:-$HOME/.local/src/YCSB-cpp/build/ycsb}
WL=$HOME/.local/src/YCSB-cpp/workloads/workloada
mkdir -p "$OUT"
common="-db basic -P $WL -p recordcount=${RECORDS:-1000000} -p fieldcount=1 -p fieldlength=1 -threads 1"
filter() { grep -e ^INSERT -e ^READ -e ^UPDATE | awk '{print $1" "$3}'; }
[ "${SKIP_LOAD:-0}" == 1 ] || $YCSB -load $common | filter > "$OUT/ycsb_load.txt"
for w in ${WRITES:-10 50 90}; do
  half=$(python3 -c "print($w / 200)")
  read=$(python3 -c "print(1 - $w / 100)")
  $YCSB -run $common -p operationcount=${OPS:-2000000} -p readproportion=$read \
    -p updateproportion=$half -p insertproportion=$half -p scanproportion=0 | filter > "$OUT/ycsb_run_w$w.txt"
done
wc -l "$OUT"/*.txt
for f in "$OUT"/ycsb_run_w*.txt; do echo "$(basename $f): $(awk '{c[$1]++} END {for (k in c) printf "%s %d ", k, c[k]}' $f)"; done
