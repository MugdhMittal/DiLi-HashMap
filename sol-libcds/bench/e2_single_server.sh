#!/bin/bash
# E2, single server (SOL baseline spec 2.4): sol-libcds, dili-so, dili-v3 behind one gRPC server,
# v1 YCSB clients (mode 1 load, then mode 2 run), client count swept up to peak throughput.
#   e2_single_server.sh [clients="4 8 16 32 64 128"] [writes="10 50 90"] [reps=1]
# Throughput from the v1 client result files (first start to last finish). Output: out/e2.csv
source "$(dirname "$0")/lib.sh"
CLIENTS=${1:-"4 8 16 32 64 128"}; WRITES=${2:-"10 50 90"}; REPS=${3:-1}
SYSTEMS=${SYSTEMS:-$([ "$VARIANT" == fix ] && echo "dili-so dili-v3" || echo "sol-libcds dili-so dili-v3")}
mkdir -p "$BENCH/out" || exit 1
OUT=$(rpc_output_dir "$BENCH/out" "e2_single_server") || exit 1
mkdir -p "$OUT/archives"; CSV="$OUT/e2$SUFFIX.csv"
prepare_rpc_csv "$CSV" "system,writes,clients,rep,load_throughput,run_throughput,run_seconds,server_alive,status,errors" || exit 1
for rep in $(seq 1 $REPS); do for w in $WRITES; do for c in $CLIENTS; do for sys in $SYSTEMS; do
  grep -q "^$sys,$w,$c,$rep," "$CSV" && continue   # resume
  make_tree "$OUT/run/e2" $sys $([ $sys == sol-libcds ] && echo 1 || echo 2) 1 ycsb_run_w$w.txt
  set_param 10 $c
  start_servers 1; sleep 3
  run_clients $c 1
  run_clients $c 2
  metrics=$(rpc_result "$B/results/load" "$B/results/experiment") || { stop_servers; exit 1; }
  read -r _ _ _ secs _ run _ errors _ load _ status <<< "$metrics"
  alive=1; servers_alive || alive=0
  stop_servers
  [ "$alive" -eq 1 ] || [ "$status" = INVALID ] || status=server_died
  echo "$sys,$w,$c,$rep,$load,$run,$secs,$alive,$status,$errors" | tee -a "$CSV"
  [ $rep -eq 1 ] && archive "e2${SUFFIX}_${sys}_w${w}_c${c}" "$OUT" || rm -rf "$RUN"
done; done; done; done
