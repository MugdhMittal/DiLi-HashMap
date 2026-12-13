#!/usr/bin/env python3
"""Summary of a two-phase Move run: twophase_summary.py <s0BuildDir> <g1BuildDir> <timelineOut>
Prints a timeline (ops completed per second, both groups) to timelineOut and, as the last line,
"phase1,phase2_before,phase2_during,phase2_after,moves,move_ms_total,moved_items" where the
phase-2 windows are cut at the first Move start and the last Move end (server 0's Move lines).
Add --errors to append the number of failed RPCs across both run phases."""
import glob, os, sys

def epochs(dirs):
    out = []
    for d in dirs:
        for f in glob.glob(os.path.join(d, "*.txt")):
            with open(f) as fh:
                has_status = next(fh, "").split()[-1:] == ["status"]
                for line in fh:
                    p = line.split()
                    if len(p) >= 3:
                        ok = p[4] == "ok" if len(p) >= 5 else not has_status
                        out.append((int(p[2]) - int(float(p[1]) * 1e6), int(p[2]), ok))
    return out

s0, g1, tl = sys.argv[1], sys.argv[2], sys.argv[3]
p1 = epochs([os.path.join(s0, "results/phase1"), os.path.join(g1, "results/phase1")])
p2 = epochs([os.path.join(s0, "results/phase2"), os.path.join(g1, "results/phase2")])
moves = []
for f in glob.glob(os.path.join(s0, "results/server/*server_0.txt")):
    for line in open(f):
        p = line.split()
        if p and p[0] == "Move":
            moves.append((int(p[1]), int(p[2]), float(p[3]), int(p[5])))
def tput(ops, a, b):
    n = sum(1 for _, e, ok in ops if ok and a <= e < b)
    return n / ((b - a) / 1e9) if b > a else 0
p1t = tput(p1, min((s for s, _, _ in p1), default=0), max((e for _, e, _ in p1), default=0))
a2, b2 = min((s for s, _, _ in p2), default=0), max((e for _, e, _ in p2), default=0)
m0 = min(m[0] for m in moves) if moves else b2
m1 = max(m[1] for m in moves) if moves else b2
t0 = min((s for s, _, _ in p1), default=0)
with open(tl, "w") as f:
    f.write("# second_since_phase1_start ops_completed (phase 2 starts at %.1f s, Moves %.1f-%.1f s)\n"
            % ((a2 - t0) / 1e9, (m0 - t0) / 1e9, (m1 - t0) / 1e9))
    buckets = {}
    for _, e, ok in p1 + p2:
        if not ok:
            continue
        k = (e - t0) // 1_000_000_000
        buckets[k] = buckets.get(k, 0) + 1
    for k in range(0, max(buckets, default=-1) + 1):
        f.write(f"{k} {buckets.get(k, 0)}\n")
print(f"phase 1: {p1t:.0f} ops/s; phase 2: before Move {tput(p2, a2, m0):.0f}, during {tput(p2, m0, m1):.0f}, "
      f"after {tput(p2, m1, b2):.0f} ops/s; {len(moves)} Moves, {sum(m[2] for m in moves):.1f} ms total, "
      f"{sum(m[3] for m in moves)} items")
errors = sum(not ok for _, _, ok in p1 + p2)
suffix = f",{errors}" if "--errors" in sys.argv else ""
print(f"{p1t:.0f},{tput(p2, a2, m0):.0f},{tput(p2, m0, m1):.0f},{tput(p2, m1, b2):.0f},{len(moves)},"
      f"{sum(m[2] for m in moves):.1f},{sum(m[3] for m in moves)}{suffix}")
