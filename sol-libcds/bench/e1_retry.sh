#!/bin/bash
# Reruns every E1 row whose status is not ok, up to 3 attempts each, stopping at the first ok.
# Every attempt is a row of out/e1_retries.csv (same columns plus attempt); logs in out/logs/.
source "$(dirname "$0")/lib.sh"
CSV="$BENCH/out/e1$SUFFIX.csv"; RCSV="$BENCH/out/e1${SUFFIX}_retries.csv"
[ -f "$RCSV" ] || echo "system,writes,threads,rep,attempt,load_throughput,run_throughput,run_seconds,final_size,status" > "$RCSV"
awk -F, 'NR > 1 && $9 != "ok" {print $1, $2, $3, $4}' "$CSV" | while read -r sys w t rep; do
  for attempt in 1 2 3; do
    make_tree "$BENCH/out/run/e1" $sys 2 1 ycsb_run_w$w.txt
    out=$(cd "$B" && timeout 600 ./libraryRun $t 2>&1); rc=$?
    echo "$out" > "$BENCH/out/logs/e1${SUFFIX}retry_${sys}_w${w}_t${t}_r${rep}_a${attempt}.log"
    case $rc in 0) st=ok;; 3) st=background_hang;; 124) st=timeout;; 139) st=segfault;; 134) st=abort;; *) st=exit$rc;; esac
    load=$(echo "$out" | awk '$1=="LIBRARY" && $2=="load" {print $10}')
    run=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $10}')
    secs=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $8}')
    size=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
    echo "$sys,$w,$t,$rep,$attempt,$load,$run,$secs,$size,$st" | tee -a "$RCSV"
    rm -rf "$RUN"
    [ $st == ok ] && break
  done
done
