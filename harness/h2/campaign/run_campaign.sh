#!/bin/bash
# Unattended campaign driver for T17a.
# Runs Priority 1 cells round-by-round, then Priority 2 round-by-round.
# Usage:
#   run_campaign.sh [--cells cells.csv] [--out dir] [--resume dir] [--deadline unix_ts] [--dry-run] [--skip-wait-clear]
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
H2="$(cd "$HERE/.." && pwd)"
REPO="$(cd "$H2/../.." && pwd)"

CELLS="$HERE/cells.csv"
OUT_DIR="$HERE/runs/campaign_$(date +%Y%m%d_%H%M%S)"
RESUME_DIR=""
DEADLINE=0
DRY_RUN=0
SKIP_WAIT_CLEAR=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --cells)           CELLS="$2"; shift 2 ;;
    --out)             OUT_DIR="$2"; shift 2 ;;
    --resume)          RESUME_DIR="$2"; shift 2 ;;
    --deadline)        DEADLINE="$2"; shift 2 ;;
    --dry-run)         DRY_RUN=1; shift ;;
    --skip-wait-clear) SKIP_WAIT_CLEAR=1; shift ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

if [ -n "$RESUME_DIR" ]; then
  OUT_DIR="$RESUME_DIR"
fi

mkdir -p "$OUT_DIR/raw" "$OUT_DIR/logs"
CSV="$OUT_DIR/campaign_results.csv"
if [ ! -f "$CSV" ]; then
  echo "cell_id,rep,experiment,system,parameters,measured_rtt_ms,qdisc_dropped,nodes_copied,moves_completed,status,elapsed_s,raw_dir" > "$CSV"
fi

hard_blocker() {
  local msg="$1"
  {
    echo "# Campaign Blocker ($(date -Is))"
    echo ""
    echo "$msg"
  } > "$OUT_DIR/BLOCKERS.md"
  echo "HARD BLOCKER: $msg" >&2
  if [ "$DRY_RUN" -eq 0 ] && [ -x "$REPO/results/final/alert.sh" ]; then
    "$REPO/results/final/alert.sh" || true
  fi
  exit 2
}

check_disk_gb() {
  local avail_kb
  avail_kb=$(df -Pk "$OUT_DIR" | awk 'NR==2 {print $4}')
  if [ "$avail_kb" -lt 10485760 ]; then
    hard_blocker "Free disk below 10 GB (${avail_kb} KB available at $OUT_DIR)"
  fi
}

already_done() {
  local cid="$1" rep="$2"
  grep -qE "^${cid},${rep},.*,(OK|CAPPED)," "$CSV"
}

# Build schedule in Python:
#   Group A: all e1, e2, e3 cells (P1 then P2, all reps)
#   Group B: netem and elast P1 cells, round-by-round
#   Group C: netem P2 cells, round-by-round
SCHEDULE=$(python3 -c '
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
def emit_group(g_rows, round_interleaved=True):
    if not g_rows: return
    if not round_interleaved:
        for prio in ["1", "2"]:
            for r in [x for x in g_rows if x["priority"] == prio]:
                for rep in range(1, int(r["repetitions"]) + 1):
                    print("|".join([r["id"], str(rep), r["experiment"], r["system"], r["parameters"], r.get("max_cell_seconds") or "0", r.get("if_built") or "0"]))
    else:
        max_rep = max(int(r["repetitions"]) for r in g_rows)
        for rep in range(1, max_rep + 1):
            for r in g_rows:
                if rep <= int(r["repetitions"]):
                    print("|".join([r["id"], str(rep), r["experiment"], r["system"], r["parameters"], r.get("max_cell_seconds") or "0", r.get("if_built") or "0"]))

group_a = [r for r in rows if r["experiment"] in ("e1", "e2", "e3")]
group_b = [r for r in rows if r["experiment"] in ("netem", "elast") and r["priority"] == "1"]
group_c = [r for r in rows if r["experiment"] in ("netem", "elast") and r["priority"] == "2"]
emit_group(group_a, round_interleaved=False)
emit_group(group_b, round_interleaved=True)
emit_group(group_c, round_interleaved=True)
' "$CELLS")

run_one_cell() {
  local cid="$1" rep="$2" exp="$3" sys="$4" params="$5" cap="$6"
  local raw_dir="$OUT_DIR/raw/${cid}_r${rep}"
  local args=(--cell-id "$cid" --experiment "$exp" --system "$sys" --parameters "$params" --rep "$rep" --cap-seconds "$cap" --out-dir "$raw_dir")
  [ "$DRY_RUN" -eq 1 ] && args+=(--dry-run)
  "$HERE/run_cell.sh" "${args[@]}"
  source "$raw_dir/cell_summary.env"
}

while IFS='|' read -r cid rep exp sys params cap if_built; do
  [ -z "$cid" ] && continue

  if [ -f "$OUT_DIR/STOP" ]; then
    echo "STOP file detected at $OUT_DIR/STOP; stopping cleanly."
    exit 0
  fi
  if [ "$DEADLINE" -gt 0 ] && [ "$(date +%s)" -ge "$DEADLINE" ]; then
    echo "Deadline reached ($DEADLINE); stopping cleanly."
    exit 0
  fi
  if already_done "$cid" "$rep"; then
    continue
  fi

  # Binary existence check (unless fake runner or dry-run)
  if [ "$DRY_RUN" -eq 0 ] && [ -z "${DILI_FAKE_RUNNER:-}" ]; then
    if [ "$exp" = "e1" ]; then
      req_bin="$REPO/$sys/cmake/build-release/libraryRun"
    elif [ "$sys" = "skiplist-v1" ]; then
      req_bin="$REPO/$sys/cmake/build-release-exp1/server"
    elif [ "$sys" = "sol-libcds-sharded" ]; then
      req_bin="$REPO/sol-libcds/cmake/build-release/reshard"
      if [ ! -x "$REPO/sol-libcds/cmake/build-release/server" ] || [ ! -x "$REPO/sol-libcds/cmake/build-release/client" ]; then
        req_bin="$REPO/sol-libcds/cmake/build-release/server"
      fi
    else
      req_bin="$REPO/$sys/cmake/build-release/server"
    fi
    if [ ! -x "$req_bin" ]; then
      if [ "$if_built" = "1" ]; then
        continue
      fi
      hard_blocker "Missing required binary: $req_bin (cell $cid)"
    fi
  fi

  check_disk_gb

  if [ "$DRY_RUN" -eq 0 ] && [ "$SKIP_WAIT_CLEAR" -eq 0 ]; then
    "$REPO/results/final/wait_clear.sh"
  fi

  STATUS="INVALID"; MEASURED_RTT_MS="0"; QDISC_DROPPED="0"; NODES_COPIED="0"; MOVES_COMPLETED="0"; ELAPSED_S="0"
  run_one_cell "$cid" "$rep" "$exp" "$sys" "$params" "$cap"

  if [ "$STATUS" = "INVALID" ]; then
    echo "Cell $cid rep $rep INVALID; retrying once..."
    run_one_cell "$cid" "$rep" "$exp" "$sys" "$params" "$cap"
  fi

  raw_dir="$OUT_DIR/raw/${cid}_r${rep}"
  echo "$cid,$rep,$exp,$sys,\"$params\",$MEASURED_RTT_MS,$QDISC_DROPPED,$NODES_COPIED,$MOVES_COMPLETED,$STATUS,$ELAPSED_S,$raw_dir" | tee -a "$CSV"
done <<< "$SCHEDULE"

echo "Campaign finished. Results: $CSV"
