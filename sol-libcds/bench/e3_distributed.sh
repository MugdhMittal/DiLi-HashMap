#!/bin/bash
# E3, distributed (SOL baseline spec 2.4): dili-so and dili-v3 on 2, 4 and 8 servers on this
# machine, EXPERIMENT=2: every key starts on server 0 and server 0's balancer splits and moves
# sublists while the 1M-key load runs (DiLi v3 VII, background operations). After the load,
# wait until no Move happened for 5 s (at most 120 s), then the 2M-operation run.
#   e3_distributed.sh [servers="2 4 8"] [clients="32 64"] [writes=50]
# Client i talks to server i mod s (v1). Parameters as in each project's file, except
# wait_time_for_others = 5000 ms so the balancer acts during the load.
# Output: out/e3.csv (Split / Move latency from results/server, items per server from the logs)
source "$(dirname "$0")/lib.sh"
SERVERS=${1:-"2 4 8"}; CLIENTS=${2:-"32 64"}; W=${3:-50}
mkdir -p "$BENCH/out" || exit 1
OUT=$(rpc_output_dir "$BENCH/out" "e3_distributed") || exit 1
mkdir -p "$OUT/archives"; CSV="$OUT/e3$SUFFIX.csv"
prepare_rpc_csv "$CSV" "system,servers,clients,writes,load_throughput,run_throughput,moves,move_ms_avg,splits,split_ms_avg,items_per_server,balance_wait_s,servers_alive,status,errors" || exit 1
prepare_rpc_csv "$OUT/e3_peak_rss_kb$SUFFIX.csv" "system,servers,clients,peak_rss_kb,status,errors" || exit 1
for s in $SERVERS; do for c in $CLIENTS; do for sys in dili-so dili-v3; do
  grep -q "^$sys,$s,$c,$W," "$CSV" && continue   # resume
  make_tree "$OUT/run/e3" $sys 2 $s ycsb_run_w$W.txt
  set_param 10 $c
  set_param 16 5000
  start_servers $s; sleep 8
  run_clients $c 1
  # wait for the balancer to settle
  waited=0; last=-1; stable=0
  while [ $waited -lt 120 ] && [ $stable -lt 5 ]; do
    m=$(cat "$B"/results/server/*.txt 2>/dev/null | grep -c '^Move ')
    [ "$m" == "$last" ] && stable=$((stable + 1)) || stable=0
    last=$m; sleep 1; waited=$((waited + 1))
  done
  run_clients $c 2
  metrics=$(rpc_result "$B/results/load" "$B/results/experiment") || { stop_servers; exit 1; }
  read -r _ _ _ secs _ run _ errors _ load _ status <<< "$metrics"
  alive=1; servers_alive || alive=0
  stop_servers
  [ "$alive" -eq 1 ] || [ "$status" = INVALID ] || status=server_died
  echo "$sys,$s,$c,$PEAK_RSS_KB,$status,$errors" >> "$OUT/e3_peak_rss_kb$SUFFIX.csv" # pilot: peak VmHWM over the servers, kB
  stats=$(cat "$B"/results/server/*.txt | awk '$1=="Move" {m++; mt+=$4} $1=="Split" {s++; st+=$4} END {printf "%d,%.2f,%d,%.3f", m, (m ? mt/m : 0), s, (s ? st/s : 0)}')
  sizes=$(for ((i = 0; i < s; i++)); do grep -a "My size is" "$B/logs/server$i.out" | tail -1 | awk '{print $NF}'; done | tr '\n' '/' | sed 's/\/$//')
  echo "$sys,$s,$c,$W,$load,$run,$stats,$sizes,$waited,$alive,$status,$errors" | tee -a "$CSV"
  archive "e3${SUFFIX}_${sys}_s${s}_c${c}" "$OUT"
done; done; done
