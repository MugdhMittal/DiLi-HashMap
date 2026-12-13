#!/bin/bash
# Move breakdown (v2 follow-up): dili-so v2 at B = 256, 1024, 4096 (sublist_split_threshold = 3 * B) and dili-v3, 2 servers,
# EXPERIMENT=2, 10% writes, 1 rep, VARIANT=fix builds. Same procedure as e3_distributed.sh (balancer on, wait_time_for_others 5 s,
# load, wait until no Move for 5 s, then the run). Each Move writes a "MoveBreakdown" line (server 0's results file):
#   items dummies copy_ms quiesce_ms cas_attempts switch_ms total_ms     (timestamps on the background thread only)
#   e3_move_breakdown.sh [clients=32] [configs="dili-v3 dili-so-b8 dili-so-b10 dili-so-b12"]
# Output: out/move_breakdown.csv (mean and max per configuration), out/move_breakdown_raw.csv (every Move)
VARIANT=fix
source "$(dirname "$0")/lib.sh"
C=${1:-32}; CONFIGS=${2:-"dili-v3 dili-so-b8 dili-so-b10 dili-so-b12"}
mkdir -p "$BENCH/out" || exit 1
OUT=$(rpc_output_dir "$BENCH/out" "e3_move_breakdown") || exit 1
mkdir -p "$OUT/archives"; CSV="$OUT/move_breakdown.csv"; RAW="$OUT/move_breakdown_raw.csv"
prepare_rpc_csv "$CSV" "config,moves,balance_wait_s,load_throughput,run_throughput,servers_alive,stat,items,dummies,copy_ms,quiesce_ms,cas_attempts,switch_ms,total_ms,status,errors" || exit 1
[ -f "$RAW" ] || echo "config,items,dummies,copy_ms,quiesce_ms,cas_attempts,switch_ms,total_ms" > "$RAW"
for cfg in $CONFIGS; do
  grep -q "^$cfg," "$CSV" && continue
  sys=${cfg%%-b*}; bits=""; [ "$cfg" != "$sys" ] && bits=${cfg##*-b}
  make_tree "$OUT/run/mb" $sys 2 2 ycsb_run_w10.txt
  set_param 10 $C; set_param 16 5000
  if [ -n "$bits" ]; then set_param 11 $((3 * (1 << bits))); set_param 18 $bits; set_param 19 3; fi
  start_servers 2; sleep 8
  run_clients $C 1
  waited=0; last=-1; stable=0
  while [ $waited -lt 300 ] && [ $stable -lt 5 ]; do
    m=$(cat "$B"/results/server/*.txt 2>/dev/null | grep -c '^Move ')
    [ "$m" == "$last" ] && stable=$((stable + 1)) || stable=0
    last=$m; sleep 1; waited=$((waited + 1))
  done
  run_clients $C 2
  metrics=$(rpc_result "$B/results/load" "$B/results/experiment") || { stop_servers; exit 1; }
  read -r _ _ _ secs _ run _ errors _ load _ status <<< "$metrics"
  alive=1; servers_alive || alive=0
  stop_servers
  [ "$alive" -eq 1 ] || [ "$status" = INVALID ] || status=server_died
  cat "$B"/results/server/*.txt | grep '^MoveBreakdown ' | awk -v c="$cfg" '{print c","$2","$3","$4","$5","$6","$7","$8}' >> "$RAW"
  python3 -I - "$cfg" "$RAW" "$CSV" "$last" "$waited" "$load" "$run" "$alive" "$status" "$errors" <<'PY'
import sys,csv
cfg,raw,out,moves,waited,load,run,alive,status,errors=sys.argv[1:]
rows=[r for r in csv.DictReader(open(raw)) if r['config']==cfg]
cols=['items','dummies','copy_ms','quiesce_ms','cas_attempts','switch_ms','total_ms']
with open(out,'a') as f:
    for stat,fn in (('mean',lambda v:sum(v)/len(v) if v else 0),('max',lambda v:max(v) if v else 0)):
        vals=[fn([float(r[c]) for r in rows]) for c in cols]
        f.write(f"{cfg},{len(rows)},{waited},{load},{run},{alive},{stat},"+",".join(f"{v:.3f}" for v in vals)+f",{status},{errors}\n")
PY
  (cd "$RUN" && tar -zcf "$OUT/archives/results_move_breakdown_$cfg.tar.gz" cmake/build/results cmake/build/logs 2>/dev/null); rm -rf "$RUN"
done
