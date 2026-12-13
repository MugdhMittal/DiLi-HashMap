#!/bin/bash
# Single-cell runner for T17a campaign (e1, e2, e3, netem, elast).
# Writes <out_dir>/cell_summary.env with STATUS, MEASURED_RTT_MS, QDISC_DROPPED, NODES_COPIED, MOVES_COMPLETED, ELAPSED_S.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
H2="$(cd "$HERE/.." && pwd)"
REPO="$(cd "$H2/../.." && pwd)"
source "$HERE/t6_schema.conf"

CELL_ID="" EXP="" SYS="" PARAMS="" REP=1 CAP_S=0 OUT_DIR="" QUICK=0 DRY_RUN=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --cell-id)     CELL_ID="$2"; shift 2 ;;
    --experiment)  EXP="$2"; shift 2 ;;
    --system)      SYS="$2"; shift 2 ;;
    --parameters)  PARAMS="$2"; shift 2 ;;
    --rep)         REP="$2"; shift 2 ;;
    --cap-seconds) CAP_S="$2"; shift 2 ;;
    --out-dir)     OUT_DIR="$2"; shift 2 ;;
    --quick)       QUICK=1; shift ;;
    --dry-run)     DRY_RUN=1; shift ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

# Resume reruns an INVALID cell into its existing out dir: drop the old contents first so nothing collides or leaks.
if [ "$DRY_RUN" -eq 0 ] && [ -n "$OUT_DIR" ] && [ -d "$OUT_DIR" ]; then find "$OUT_DIR" -mindepth 1 -delete; fi
mkdir -p "$OUT_DIR"

# Parse semicolon-separated k=v parameters
writes=10; threads=16; clients=32; servers=2; theta=""; rtt_ms=0; loss_pct=0; counters=0; reshard_at_s=15
IFS=';' read -ra kv_list <<< "$PARAMS"
for kv in "${kv_list[@]}"; do
  [ -z "$kv" ] && continue
  k="${kv%%=*}"; v="${kv#*=}"
  case "$k" in
    writes)       writes="$v" ;;
    threads)      threads="$v" ;;
    clients)      clients="$v" ;;
    servers)      servers="$v" ;;
    theta)        theta="$v" ;;
    rtt_ms)       rtt_ms="$v" ;;
    loss_pct)     loss_pct="$v" ;;
    counters)     counters="$v" ;;
    reshard_at_s) reshard_at_s="$v" ;;
  esac
done

# Optional fake runner hook for unit testing run_campaign.sh without real benchmarks
if [ -n "${DILI_FAKE_RUNNER:-}" ]; then
  exec "$DILI_FAKE_RUNNER" --cell-id "$CELL_ID" --experiment "$EXP" --system "$SYS" \
    --parameters "$PARAMS" --rep "$REP" --cap-seconds "$CAP_S" --out-dir "$OUT_DIR" \
    $([ "$QUICK" -eq 1 ] && echo --quick) $([ "$DRY_RUN" -eq 1 ] && echo --dry-run)
fi

write_summary() {
  cat > "$OUT_DIR/cell_summary.env" <<EOF
STATUS=$1
MEASURED_RTT_MS=$2
QDISC_DROPPED=$3
NODES_COPIED=$4
MOVES_COMPLETED=$5
ELAPSED_S=$6
LOAD_OPS_DONE=${7:-0}
RUN_OPS_DONE=${8:-0}
RUN_TP=${9:-0}
SIZE_MINUS_ORACLE=${SIZE_MINUS_ORACLE:-}
EOF
}

if [ "$DRY_RUN" -eq 1 ]; then
  echo "[DRY-RUN] cell=$CELL_ID rep=$REP exp=$EXP sys=$SYS params=($PARAMS) cap=${CAP_S}s quick=$QUICK out=$OUT_DIR"
  case "$EXP" in
    e1)
      echo "[DRY-RUN]   ulimit -v 6000000 && timeout ${CAP_S:-600} $REPO/$SYS/cmake/build-release/libraryRun $threads"
      ;;
    e2|e3)
      n_srv=$([ "$EXP" = "e2" ] && echo 1 || echo "$servers")
      echo "[DRY-RUN]   start $n_srv localhost server(s) ($SYS); run $clients client(s) $CLIENT_RPC_TIMEOUT_FLAG; gzip client logs"
      ;;
    netem|elast)
      echo "[DRY-RUN]   NUM_SERVERS=$servers RTT_MS=$rtt_ms JITTER_MS=0 LOSS_PCT=$loss_pct $H2/netns.sh setup"
      echo "[DRY-RUN]   ip netns exec dili-s0 ping -c 10 -i 0.02 -q 10.10.0.11"
      echo "[DRY-RUN]   $H2/launcher.sh start cluster_${servers}.conf $OUT_DIR $REPO/$SYS/cmake/build-release --counters"
      echo "[DRY-RUN]   run $clients client(s) inside dili-s0 (cap=${CAP_S}s); qdisc-stats; stop; netns.sh teardown; gzip client logs"
      ;;
  esac
  write_summary "OK" "${rtt_ms:-0}" "0" "0" "0" "0"
  exit 0
fi

export LD_LIBRARY_PATH="${HOME}/.local/grpc/lib:${LD_LIBRARY_PATH:-}"
if [ "$SYS" = "sol-libcds-sharded" ]; then
  SYS_DIR="sol-libcds"
else
  SYS_DIR="$SYS"
fi
if [ "$EXP" != "e1" ] && [ "$SYS" = "skiplist-v1" ]; then
  BIN="$REPO/$SYS_DIR/cmake/build-release-exp1"
else
  BIN="$REPO/$SYS_DIR/cmake/build-release"
fi
WL_BASE="${DILI_WORKLOADS_DIR:-$REPO/sol-libcds/bench/workloads}"
if [ -z "${DILI_WORKLOADS_DIR:-}" ] && [ ! -f "$WL_BASE/ycsb_load.txt" ]; then
  MAIN_REPO="$(cd "$(git -C "$REPO" rev-parse --git-common-dir)/.." && pwd)"
  WL_BASE="$MAIN_REPO/sol-libcds/bench/workloads"
fi
WL="$WL_BASE"
WL10M="$WL_BASE/final10m"
[ -f "$WL/ycsb_load.txt" ] && [ -f "$WL10M/ycsb_run_w0.txt" ] || { echo "Missing workloads at $WL_BASE" >&2; exit 1; }
t_start=$SECONDS

RUN="$OUT_DIR/run"
B="$RUN/cmake/build"
rm -rf "$RUN"
mkdir -p "$B/results/server" "$B/results/experiment" "$B/results/load" "$B/logs"
[ -f "$REPO/$SYS_DIR/parameters" ] && cp "$REPO/$SYS_DIR/parameters" "$RUN/parameters"
[ -n "$theta" ] && [ -f "$RUN/parameters" ] && sed -i "11s/.*/$theta/" "$RUN/parameters"
[ -f "$REPO/$SYS_DIR/constants.txt" ] && cp "$REPO/$SYS_DIR/constants.txt" "$B/"

if [ "$EXP" = "e1" ]; then
  echo 1 > "$RUN/server_config"; echo "0  localhost 5000 5001" >> "$RUN/server_config"
  cp "$BIN/libraryRun" "$B/"
  if [ "$QUICK" -eq 1 ]; then
    python3 -I "$REPO/dili-so/tests/gen_ycsb.py" "$B" 2000 10000 "$writes" 7
  else
    ln -s "$WL10M/ycsb_load.txt" "$B/ycsb_load.txt"
    ln -s "$WL10M/ycsb_run_w${writes}.txt" "$B/ycsb_run.txt"
    [ -f "$B/ycsb_load.txt" ] && [ -f "$B/ycsb_run.txt" ] || { echo "Missing workload file for e1 writes=$writes" >&2; exit 1; }
  fi
  set +e
  out=$(cd "$B" && ulimit -v 6000000 && timeout "${CAP_S:-600}" ./libraryRun "$threads" 2>&1)
  rc=$?
  set -e
  echo "$out" > "$OUT_DIR/run.log"
  elapsed=$((SECONDS - t_start))
  st="OK"
  [ "$rc" -ne 0 ] && st="INVALID"
  load_ops_done=$(echo "$out" | awk '/^LIBRARY load / {print $6+0}')
  run_ops_done=$(echo "$out" | awk '/^LIBRARY run / {print $6+0}')
  run_tp=$(echo "$out" | awk '/^LIBRARY run / {print $NF+0}')
  load_ops_done=${load_ops_done:-0}
  run_ops_done=${run_ops_done:-0}
  run_tp=${run_tp:-0}
  if [ "$load_ops_done" -le 0 ] || [ "$run_ops_done" -le 0 ] || awk -v t="$run_tp" 'BEGIN {exit !(t <= 0)}'; then
    st="INVALID"
  fi
  if [ "$QUICK" -eq 0 ] && [ "$st" = "OK" ]; then
    declare -A ORACLE=([0]=1000000 [10]=1245919 [90]=3920239)
    sz=$(echo "$out" | awk '$1=="LIBRARY" && $2=="size" {print $3}')
    SIZE_MINUS_ORACLE=$(( ${sz:-0} - ORACLE[$writes] ))
    # Exact oracle only holds for 1 thread or 0% writes; concurrent writers legitimately differ.
    if [ -z "$sz" ] || { [ "$SIZE_MINUS_ORACLE" -ne 0 ] && { [ "$threads" -eq 1 ] || [ "$writes" -eq 0 ]; }; }; then st="INVALID"; fi
  fi
  gzip -f "$B"/results/load/* "$B"/results/experiment/* 2>/dev/null || true
  mv "$B/results" "$OUT_DIR/results"
  rm -rf "$RUN"
  write_summary "$st" "0" "0" "0" "0" "$elapsed" "$load_ops_done" "$run_ops_done" "$run_tp"
  exit 0
fi

# E2, E3, NETEM, ELAST
n_srv=$([ "$EXP" = "e2" ] && echo 1 || echo "$servers")
if [ "$QUICK" -eq 1 ]; then
  python3 -I "$REPO/dili-so/tests/gen_ycsb.py" "$B" 2000 5000 "$writes" 7
  c_use=$([ "$clients" -gt 8 ] && echo 8 || echo "$clients")
else
  ln -s "$WL/ycsb_load.txt" "$B/ycsb_load.txt"
  ln -s "$WL/ycsb_run_w${writes}.txt" "$B/ycsb_run.txt"
  [ -f "$B/ycsb_load.txt" ] && [ -f "$B/ycsb_run.txt" ] || { echo "Missing workload file for writes=$writes" >&2; exit 1; }
  c_use="$clients"
fi
[ -f "$RUN/parameters" ] && sed -i "10s/.*/$c_use/" "$RUN/parameters"
[ "$EXP" != "e2" ] && [ -f "$RUN/parameters" ] && sed -i "16s/.*/5000/" "$RUN/parameters"

is_netns=0
[ "$EXP" = "netem" ] || [ "$EXP" = "elast" ] && is_netns=1

measured_rtt="0"
qdisc_dropped="0"
nodes_copied="0"
moves_completed="0"
status="OK"
capped=0

cleanup_netns() {
  if [ "$is_netns" -eq 1 ]; then
    "$H2/launcher.sh" stop "$RUN" >/dev/null 2>&1 || true
    "$H2/netns.sh" teardown >/dev/null 2>&1 || true
  elif [ -d "$RUN/pids" ]; then
    for pf in "$RUN"/pids/server*.pid; do
      [ -e "$pf" ] || continue
      pid=$(cat "$pf")
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    done
  fi
}
trap cleanup_netns EXIT

if [ "$is_netns" -eq 1 ]; then
  NUM_SERVERS="$n_srv" RTT_MS="$rtt_ms" JITTER_MS=0 LOSS_PCT="$loss_pct" "$H2/netns.sh" setup
  ip netns exec dili-s0 ping -c 3 -i 0.01 -q 10.10.0.11 >/dev/null 2>&1 || true
  measured_rtt=$(ip netns exec dili-s0 ping -c 10 -i 0.02 -q 10.10.0.11 2>/dev/null | awk -F'/' '/rtt|round-trip/ {print $5}' || echo "0")
  c_flag=$([ "$counters" -eq 1 ] && echo "--counters" || echo "")
  sys_flag=$( ([ "$SYS" = "sol-libcds" ] || [ "$SYS" = "sol-libcds-sharded" ] || [ "$SYS" = "skiplist-v1" ]) && echo "--system sol" || echo "--system dili")
  "$H2/launcher.sh" start "$H2/cluster_${n_srv}.conf" "$RUN" "$BIN" $sys_flag $c_flag
  sleep 6
else
  echo "$n_srv" > "$RUN/server_config"
  for ((i = 0; i < n_srv; i++)); do
    echo "$i  localhost $((5000 + 1000 * i)) $((5001 + 1000 * i))" >> "$RUN/server_config"
  done
  cp "$BIN/server" "$BIN/client" "$B/"
  mkdir -p "$RUN/pids"
  for ((i = n_srv - 1; i >= 0; i--)); do
    if [ "$SYS" = "sol-libcds" ] || [ "$SYS" = "sol-libcds-sharded" ] || [ "$SYS" = "skiplist-v1" ]; then
      (cd "$B" && exec ./server "$i" 16 > "logs/server$i.out" 2>&1) &
    else
      (cd "$B" && exec ./server "$i" 8 8 > "logs/server$i.out" 2>&1) &
    fi
    echo "$!" > "$RUN/pids/server$i.pid"
  done
  sleep 6
fi

if [ "$is_netns" -eq 1 ]; then
  shards_all=$(awk '!/^#/ && NF>=3 {printf "%s%s:%s", (n++?",":""), $2, $3}' "$H2/cluster_${n_srv}.conf")
  shard0="${shards_all%%,*}"
else
  shards_all=""
  for ((i = 0; i < n_srv; i++)); do
    shards_all="${shards_all}${shards_all:+,}localhost:$((5000 + 1000 * i))"
  done
  shard0="localhost:5000"
fi

run_client_group() {
  local mode="$1"; shift
  local extra=("$@") cpids=() c
  for ((c = 0; c < c_use; c++)); do
    if [ "$is_netns" -eq 1 ]; then
      (cd "$B" && "$H2/launcher.sh" exec ./client "$c" "$mode" $CLIENT_RPC_TIMEOUT_FLAG "${extra[@]}" > "logs/client${c}_m$mode.out" 2>&1) &
    else
      (cd "$B" && ./client "$c" "$mode" $CLIENT_RPC_TIMEOUT_FLAG "${extra[@]}" > "logs/client${c}_m$mode.out" 2>&1) &
    fi
    cpids+=($!)
  done
  local fail=0 p
  for p in "${cpids[@]}"; do wait "$p" || fail=1; done
  return "$fail"
}

deadline=$((SECONDS + CAP_S))
if [ "$SYS" = "sol-libcds-sharded" ]; then
  if [ "$EXP" = "elast" ]; then
    run_client_group 1 --shards "$shard0" || status="INVALID"
    if [ "$status" = "OK" ]; then
      if [ "$CAP_S" -gt 0 ] && [ "$SECONDS" -ge "$deadline" ]; then
        capped=1
      else
        printf 'RUN\n%s\n' "$shard0" > "$RUN/reshard.ctl"
        cpids=()
        for ((c = 0; c < c_use; c++)); do
          (cd "$B" && "$H2/launcher.sh" exec ./client "$c" 2 $CLIENT_RPC_TIMEOUT_FLAG --shards "$shard0" --control-file "$RUN/reshard.ctl" > "logs/client${c}_m2.out" 2>&1) &
          cpids+=($!)
        done
        delay_s=$([ "$QUICK" -eq 1 ] && echo 1 || echo "$reshard_at_s")
        expect_c=$([ "$QUICK" -eq 1 ] && echo 0 || echo "$c_use")
        sleep "$delay_s"
        (cd "$B" && "$H2/launcher.sh" exec ./reshard --from "$shard0" --to "$shards_all" --control "$RUN/reshard.ctl" --expect-clients "$expect_c" > "logs/reshard.out" 2>&1) || status="INVALID"
        for p in "${cpids[@]}"; do wait "$p" || status="INVALID"; done
      fi
    fi
  else
    run_client_group 1 --shards "$shards_all" || status="INVALID"
    if [ "$status" = "OK" ]; then
      if [ "$CAP_S" -gt 0 ] && [ "$SECONDS" -ge "$deadline" ]; then
        capped=1
      else
        run_client_group 2 --shards "$shards_all" || status="INVALID"
      fi
    fi
  fi
else
  run_client_group 1 || status="INVALID"

  if [ "$EXP" != "e2" ] && [ "$status" = "OK" ]; then
    waited=0; last=-1; stable=0
    settle_cap=$([ "$QUICK" -eq 1 ] && echo 10 || echo 300)
    while [ "$waited" -lt "$settle_cap" ] && [ "$stable" -lt 5 ]; do
      if [ "$CAP_S" -gt 0 ] && [ "$SECONDS" -ge "$deadline" ]; then capped=1; break; fi
      m=$(cat "$B"/results/server/*.txt 2>/dev/null | grep -c '^Move ' || true)
      [ "$m" = "$last" ] && stable=$((stable + 1)) || stable=0
      last="$m"; sleep 1; waited=$((waited + 1))
    done
  fi

  if [ "$capped" -eq 0 ] && [ "$status" = "OK" ]; then
    if [ "$CAP_S" -gt 0 ] && [ "$SECONDS" -ge "$deadline" ]; then
      capped=1
    else
      run_client_group 2 || status="INVALID"
    fi
  fi
fi

if [ "$is_netns" -eq 1 ]; then
  "$H2/launcher.sh" qdisc-stats "$B/logs/qdisc_stats.txt"
  qdisc_dropped=$(awk '/dropped [0-9]+/ {for(i=1;i<=NF;i++) if($i=="dropped") {gsub(/[^0-9]/,"",$(i+1)); s+=$(i+1)}} END {print s+0}' "$B/logs/qdisc_stats.txt")
  "$H2/launcher.sh" stop "$RUN"
  "$H2/netns.sh" teardown
else
  for pf in "$RUN"/pids/server*.pid; do
    [ -e "$pf" ] || continue
    pid=$(cat "$pf"); kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true
  done
fi
trap - EXIT

moves_completed=$(cat "$B"/results/server/*.txt 2>/dev/null | grep -c '^Move ' || true)
nodes_copied=$({ cat "$B"/results/server/*.txt 2>/dev/null || true; } | awk '$1=="MoveBreakdown" {s += $2 + $3} END {print s+0}')

load_ops_done=0
run_ops_done=0
run_tp=0
for dir in load experiment; do
  if ls "$B/results/$dir"/*.txt >/dev/null 2>&1; then
    tp_out=$(python3 -I "$REPO/sol-libcds/bench/throughput.py" "$B/results/$dir" --errors 2>/dev/null || true)
    ops_tok=$(echo "$tp_out" | awk '{print $2+0}')
    tp_tok=$(echo "$tp_out" | awk '{print $6+0}')
    err_tok=$(echo "$tp_out" | awk -v idx="$THROUGHPUT_ERRORS_TOKEN" '{print $(idx)}')
    if [ "$dir" = "load" ]; then
      load_ops_done=${ops_tok:-0}
    else
      run_ops_done=${ops_tok:-0}
      run_tp=${tp_tok:-0}
    fi
    if [ "$capped" -eq 0 ] && [ "$status" = "OK" ] && [[ "$err_tok" =~ ^[0-9]+$ ]] && [ "$err_tok" -gt 0 ]; then
      status="INVALID"
    fi
  fi
done

if [ "$capped" -eq 1 ]; then
  status="CAPPED"
elif [ "$status" = "OK" ]; then
  if [ "$load_ops_done" -le 0 ] || [ "$run_ops_done" -le 0 ]; then
    status="INVALID"
  fi
  if [ "$is_netns" -eq 1 ] && awk -v l="$loss_pct" 'BEGIN {exit !(l == 0)}' && [ "$qdisc_dropped" -gt 0 ]; then
    status="INVALID"
  fi
fi

# Gzip client op logs after validation; keep counters CSVs uncompressed
gzip -f "$B"/results/load/* "$B"/results/experiment/* 2>/dev/null || true
mv "$B/results" "$OUT_DIR/results"
mv "$B/logs" "$OUT_DIR/logs"
rm -rf "$RUN"

elapsed=$((SECONDS - t_start))
write_summary "$status" "$measured_rtt" "$qdisc_dropped" "$nodes_copied" "$moves_completed" "$elapsed" "$load_ops_done" "$run_ops_done" "$run_tp"
