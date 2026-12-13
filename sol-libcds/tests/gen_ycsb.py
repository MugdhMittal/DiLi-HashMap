#!/usr/bin/env python3
"""Synthetic YCSB-style workload in the format the v1 client parses: `OP user<digits>`.

  gen_ycsb.py <outDir> <loadCount> <runCount> [writePercent=50] [seed=1] [insertShare=0.5]

ycsb_load.txt: loadCount INSERT lines.
ycsb_run.txt:  runCount lines; writePercent% writes (insertShare of them INSERT, the rest
UPDATE, which the v1 client maps to Remove), the rest READ. Keys are uniform in [0, 2^63) like YCSB's
hashed keys; READ/UPDATE mostly pick existing keys, INSERT is half new, half re-insert.
"""
import os, random, sys

out, nload, nrun = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
wpct = int(sys.argv[4]) if len(sys.argv) > 4 else 50
rng = random.Random(int(sys.argv[5]) if len(sys.argv) > 5 else 1)
ishare = float(sys.argv[6]) if len(sys.argv) > 6 else 0.5
newkey = lambda: rng.randrange(0, 1 << 63)
pool = [newkey() for _ in range(nload)]
with open(os.path.join(out, "ycsb_load.txt"), "w") as f:
    for k in pool:
        f.write(f"INSERT user{k}\n")
with open(os.path.join(out, "ycsb_run.txt"), "w") as f:
    for _ in range(nrun):
        r = rng.randrange(100)
        if r >= wpct:
            f.write(f"READ user{rng.choice(pool)}\n")
        elif r < wpct * ishare:
            k = newkey() if rng.random() < 0.5 else rng.choice(pool)
            pool.append(k)
            f.write(f"INSERT user{k}\n")
        else:
            f.write(f"UPDATE user{rng.choice(pool)}\n")
