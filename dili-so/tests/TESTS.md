# Section 11 tests (DiLi-SO: companion tests 1-7 plus 8-12)

Build the project first (Debug, `EXPERIMENT=2`, in `cmake/build`), then from this directory:

```
./run_all.sh [<dir with a Debug EXPERIMENT=1 server and client>]
```

| Spec test | Program | Notes |
|---|---|---|
| 1 Set semantics, client mode 3 | `test1_set_semantics.sh <binDir> <label>` | 1 server, then 2 servers (client 1 is delegated) |
| 2 C1 regression | `unit_tests c1` | fault hook `failDelinks` |
| 3 C6 regression | `unit_tests c6` | fault hook `afterInsertSearch` |
| 4 Concurrent split | `unit_tests split` | 4 as specified (client keys through `so()`); 4b with fenced per-thread so-key ranges (no two inserts into one gap); `[lo, hi]` class checks |
| 5 Move under load | `test5_move_under_load.sh` + `oracle_client` | 2 servers, 50%-write workload, oracle replay of every result and final state |
| 6 Merge | `unit_tests merge` | 6a no load; 6b 4 inserters at SH_R; 6c 1 inserter at SH_R |
| 7 Benchmark pipeline | `run_pipeline_local.sh <binDir> <label>` | exp.sh's steps on localhost with the v1 client; checks results/ names, headers, columns |
| 8 `so()` | `unit_tests so` | round trip on edge and random keys; equal low l bits <=> equal top l so-key bits |
| 9 Directory model | `unit_tests directory` | 4000 random Split/Merge steps on the registry alone (depth <= 14); routing checked between the halves of each step |
| 10 D1 race | `unit_tests d1` | hook `afterFindCut` inserts x; negative variant with `disableD1` |
| 11 Class invariant after load | `unit_tests class` | fenced key ranges, background splits and buddy merges under load |
| 12 Merge and halve | `unit_tests halve` | d goes 2 -> 1 -> 0 |

`unit_tests` labels a failed check `KNOWN (TODO-Rn)` when it is the violation that open issue
predicts (recorded, not fixed), and `FAIL` otherwise. Each test runs in `run/<name>/`, a copy of
the project layout (`server_config`, `parameters`, `cmake/build/`), with its own parameters.
Workloads come from `gen_ycsb.py` (lines `INSERT|READ|UPDATE user<digits>`).
