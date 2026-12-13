#!/usr/bin/env python3
"""Phase files for the two-phase Move run (DiLi v3 VII Move experiment; comparison E3).

  gen_twophase.py <dili-v3|dili-so> <ycsb_load.txt> <outDir> <opsPhase1> <opsPhase2> [seed]

Two servers with EXPERIMENT=1 start-up: S0 and S1 each own half the keys.
  dili-v3: S0 owns converted keys <= INT64_MIN + 2^62 - 1 (u <= 2^62 - 1, u = the YCSB number);
           hot range = top quarter of S0's range, u in [3*2^60, 2^62 - 1].
  dili-so: S0 owns the even converted keys (so-key class [0, 2^63 - 1]);
           hot range = converted keys = 0 mod 4 (so-key class [0, 2^62 - 1]).
Group 0 (S0's clients) uses S0's keys outside the hot range in both phases; group 1 (S1's
clients) uses S1's keys in phase 1 and the hot range in phase 2. 90% READ, 5% INSERT (a new
key of the same set), 5% UPDATE (= remove in v1's client), uniform over the set.
Each operation is written twice in a row, so with an even client count the clients of group g
(ids = g mod 2, line split lineNo % clients) execute every operation of their file once.
Also writes move_request (internal keys "lo hi dst") for server 0's trigger."""
import os, random, sys

sysname, load, out, n1, n2 = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
rng = random.Random(int(sys.argv[6]) if len(sys.argv) > 6 else 17)
T62, T60 = 1 << 62, 1 << 60
conv = lambda u: u - (1 << 63)           # v1 client: u + INT64_MIN, as a signed value

if sysname == "dili-v3":
    s0 = lambda u: u <= T62 - 1
    hot = lambda u: 3 * T60 <= u <= T62 - 1
    trigger = f"{conv(3 * T60)} {conv(T62 - 1)} 1"
else:
    s0 = lambda u: conv(u) % 2 == 0
    hot = lambda u: conv(u) % 4 == 0
    trigger = f"0 {T62 - 1} 1"

sets = {"g0": [], "s1": [], "hot": []}
with open(load) as f:
    for line in f:
        u = int(line.split()[1][4:])
        if s0(u):
            sets["hot" if hot(u) else "g0"].append(u)
        else:
            sets["s1"].append(u)
member = {"g0": lambda u: s0(u) and not hot(u), "s1": lambda u: not s0(u), "hot": hot}

def phase(name, n, path):
    keys = sets[name]; live = set(keys)
    with open(path, "w") as f:
        for _ in range(n):
            r = rng.random()
            if r < 0.90:
                line = f"READ user{rng.choice(keys)}\n"
            elif r < 0.95:
                while True:
                    u = rng.getrandbits(64)
                    if member[name](u): break
                keys.append(u); live.add(u)
                line = f"INSERT user{u}\n"
            else:
                line = f"UPDATE user{rng.choice(keys)}\n"
            f.write(line + line)

os.makedirs(out, exist_ok=True)
phase("g0", n1, os.path.join(out, "g0_phase1.txt"))
phase("g0", n2, os.path.join(out, "g0_phase2.txt"))
phase("s1", n1, os.path.join(out, "g1_phase1.txt"))
phase("hot", n2, os.path.join(out, "g1_phase2.txt"))
with open(os.path.join(out, "move_request"), "w") as f:
    f.write(trigger + "\n")
print(f"{sysname}: S0 keys outside hot {len(sets['g0'])}, hot {len(sets['hot'])}, S1 {len(sets['s1'])}; trigger '{trigger}'")
