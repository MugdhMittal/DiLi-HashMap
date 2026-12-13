#!/usr/bin/env python3
"""Throughput over v1 client result files (`Op TimeTaken(ms) Epoch(ns) Retries [status]`).

  throughput.py <resultsDir>               -> "ops <n> seconds <s> throughput <ops/s>"
  throughput.py <resultsDir> --timeline    -> one line per second: "<t> <ops completed in that second>"
  throughput.py <resultsDir> --window a b  -> throughput between a and b seconds after the first start
Add --errors to append "errors <n>" to the summary or window.
Span includes all attempts. Only successful operations contribute to throughput.
Historical rows without status are treated as successful."""
import glob, os, sys

files = []
for d in sys.argv[1].split(","):
    files += glob.glob(os.path.join(d, "*.txt"))
first_start = last_finish = None
ends = []
errors = 0
for f in files:
    with open(f) as fh:
        has_status = next(fh, "").split()[-1:] == ["status"]
        for line in fh:
            p = line.split()
            if len(p) < 3:
                continue
            finish = int(p[2])
            start = finish - int(float(p[1]) * 1e6)
            first_start = start if first_start is None else min(first_start, start)
            last_finish = finish if last_finish is None else max(last_finish, finish)
            ok = p[4] == "ok" if len(p) >= 5 else not has_status
            if ok:
                ends.append(finish)
            else:
                errors += 1

def summary(ops, seconds, rate):
    suffix = f" errors {errors}" if "--errors" in sys.argv else ""
    print(f"ops {ops} seconds {seconds} throughput {rate}{suffix}")

if first_start is None:
    summary(0, "0", "0")
    sys.exit(0)
t0, t1 = first_start, last_finish
if "--timeline" in sys.argv:
    buckets = {}
    for e in ends:
        s = (e - t0) // 1_000_000_000
        buckets[s] = buckets.get(s, 0) + 1
    for s in range(0, (t1 - t0) // 1_000_000_000 + 1):
        print(s, buckets.get(s, 0))
elif "--window" in sys.argv:
    i = sys.argv.index("--window"); a, b = float(sys.argv[i + 1]), float(sys.argv[i + 2])
    n = sum(1 for e in ends if a <= (e - t0) / 1e9 < b)
    summary(n, f"{b - a:.3f}", f"{n / (b - a):.0f}")
else:
    span = (t1 - t0) / 1e9
    summary(len(ends), f"{span:.3f}", f"{(len(ends) / span if span else 0):.0f}")
