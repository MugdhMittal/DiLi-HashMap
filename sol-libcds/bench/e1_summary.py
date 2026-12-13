#!/usr/bin/env python3
"""E1 table (e1_summary.py [_fix]): mean run-phase (and load-phase) throughput over the clean repetitions (status ok,
from out/e1.csv and out/e1_retries.csv), per system, write share and thread count."""
import csv, os, statistics, sys
here = os.path.dirname(os.path.abspath(__file__))
rows = []
suffix = sys.argv[1] if len(sys.argv) > 1 else ""   # "" or "_fix"
for name in [f"e1{suffix}.csv", f"e1{suffix}_retries.csv"]:
    p = os.path.join(here, "out", name)
    if os.path.exists(p):
        rows += list(csv.DictReader(open(p)))
ok, fail = {}, {}
for r in rows:
    k = (r["system"], int(r["writes"]), int(r["threads"]))
    if r["status"] == "ok":
        ok.setdefault(k, []).append((float(r["run_throughput"]), float(r["load_throughput"])))
    else:
        fail[k] = fail.get(k, 0) + 1
systems = [x for x in ["sol-libcds", "dili-so", "dili-v3"] if any(k[0] == x for k in list(ok) + list(fail))]
threads = sorted({k[2] for k in ok} | {k[2] for k in fail})
for phase, idx in [("run (2M ops)", 0), ("load (1M inserts)", 1)]:
    print(f"\nE1 {phase}: mean throughput, Mops/s, over clean repetitions [clean/failed runs]")
    for w in (10, 50, 90):
        print(f"\n  {w}% writes | " + " | ".join(f"{t:>2} thr" for t in threads))
        for s in systems:
            cells = []
            for t in threads:
                v = ok.get((s, w, t), [])
                m = statistics.mean(x[idx] for x in v) / 1e6 if v else float("nan")
                cells.append(f"{m:6.3f} [{len(v)}/{fail.get((s, w, t), 0)}]")
            print(f"  {s:<10} | " + " | ".join(cells))
