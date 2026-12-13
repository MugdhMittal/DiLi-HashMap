#!/bin/bash
# DiLi-SO v2 pilot (library mode, E1 cells): sol-libcds, dili-v3 (so-v2 branch, with V1-d), dili-so v1 (final-candidate-2),
# dili-so v2 with bucket_bits 8, 10, 12 (B = 256, 1024, 4096; sublist_split_threshold = 3 * B).
#   pilot_v2.sh <v1BinDir> <v1ProjectDir> [writes="10 90"] [threads="1 16"] [systems="sol-libcds dili-v3 dili-so-v1 dili-so-v2-b8 dili-so-v2-b10 dili-so-v2-b12"]
# v1BinDir: Release build of final-candidate-2's dili-so (with the driver statistics patch); v1ProjectDir: its source tree
# (for its parameters file). One run at a time, 1 rep, 10 min timeout. Peak RSS from /usr/bin/time -v. Output: out/pilot_v2.csv
source "$(dirname "$0")/lib.sh"
V1BIN=$1; V1SRC=$2; WRITES=${3:-"10 90"}; THREADS=${4:-"1 16"}
SYSTEMS=${5:-"sol-libcds dili-v3 dili-so-v1 dili-so-v2-b8 dili-so-v2-b10 dili-so-v2-b12"}
V2BIN=${V2BIN:-$REPO/dili-so/cmake/build-fix}; V2SRC=${V2SRC:-$REPO/dili-so}
CSV="${PILOT_CSV:-$BENCH/out/pilot_v2.csv}"; mkdir -p "$BENCH/out"
[ -f "$CSV" ] || echo "system,B,writes,threads,load_throughput,run_throughput,run_seconds,final_size,oracle_size,d,entries,splits,split_ms_total,split_ms_mean,background_passes,phase1_ms_per_pass,peak_rss_mb,status" > "$CSV"
for w in $WRITES; do
  ORACLE=""
  for t in $THREADS; do for sys in $SYSTEMS; do
    grep -q "^$sys,.*,$w,$t," "$CSV" && continue
    RUN="$BENCH/out/run/pilot"; B="$RUN/cmake/build"; rm -rf "$RUN"; mkdir -p "$B/results/load" "$B/results/experiment"
    echo 1 > "$RUN/server_config"; echo "0  localhost 5000 5001" >> "$RUN/server_config"
    bits=""
    case $sys in
      sol-libcds)    bin="$BENCH/build/sol-libcds-exp1"; src="$REPO/sol-libcds";;
      dili-v3)       bin="$REPO/dili-v3/cmake/build-fix"; src="$REPO/dili-v3";;
      dili-so-v1)    bin="$V1BIN"; src="$V1SRC";;
      dili-so-v2-b*) bin="$V2BIN"; src="$V2SRC"; bits=${sys##*-b};;
    esac
    cp "$src/parameters" "$RUN/parameters"
    if [ -n "$bits" ]; then
      RUN=$RUN; set_param 11 $((3 * (1 << bits))); set_param 18 $bits; set_param 19 3
    fi
    cp "$bin/libraryRun" "$B/"; [ -f "$src/constants.txt" ] && cp "$src/constants.txt" "$B/"
    ln -s "$WORKLOADS/ycsb_load.txt" "$B/ycsb_load.txt"; ln -s "$WORKLOADS/ycsb_run_w$w.txt" "$B/ycsb_run.txt"
    out=$(cd "$B" && /usr/bin/time -v -o "$RUN/time.txt" timeout 600 ./libraryRun $t 2>&1); rc=$?
    echo "$out" > "$BENCH/out/logs/pilot_${sys}_w${w}_t${t}.log" 2>/dev/null || { mkdir -p "$BENCH/out/logs"; echo "$out" > "$BENCH/out/logs/pilot_${sys}_w${w}_t${t}.log"; }
    case $rc in 0) st=ok;; 3) st=background_hang;; 124) st=timeout;; 139) st=segfault;; 134) st=abort;; *) st=exit$rc;; esac
    load=$(echo "$out" | awk '$1=="LIBRARY" && $2=="load" {print $10}')
    run=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $10}')
    secs=$(echo "$out" | awk '$1=="LIBRARY" && $2=="run" {print $8}')
    size=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
    sp=$(echo "$out" | awk '$1=="LIBRARY" && $2=="splits" {print $3","$5","$7}')
    bg=$(echo "$out" | awk '$1=="LIBRARY" && $2=="background" && $3=="passes" {print $4","$6","$8","$10","$12}')
    rss=$(awk -F: '/Maximum resident set size/ {printf "%.1f", $2 / 1024}' "$RUN/time.txt")
    [ -z "$ORACLE" ] && [ "$t" == "1" ] && ORACLE=$size
    IFS=, read -r splits entries d <<< "${sp:-,,}"
    IFS=, read -r passes p1tot p1per splitTot splitMean <<< "${bg:-,,,,}"
    # columns: splits is field 1 (splits), entries (sublists), d (depth)
    echo "$sys,${bits:+$((1 << bits))},$w,$t,$load,$run,$secs,$size,$ORACLE,$d,$entries,$splits,$splitTot,$splitMean,$passes,$p1per,$rss,$st" | tee -a "$CSV"
    rm -rf "$RUN"
  done; done
done
