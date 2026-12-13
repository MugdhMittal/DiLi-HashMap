# Section 11 tests

Build the project first (Debug, `EXPERIMENT=2`, in `cmake/build`), then from this directory:

```
./run_all.sh [<dir with a Debug EXPERIMENT=1 server and client>]
```

| Spec test | Program | Notes |
|---|---|---|
| 1 Set semantics, client mode 3 | `test1_set_semantics.sh <binDir> <label>` | 1 server, then 2 servers (client 1 is delegated) |
| 2 C1 regression | `unit_tests c1` | fault hook `failDelinks` |
| 3 C6 regression | `unit_tests c6` | fault hook `afterInsertSearch` |
| 4 Concurrent split | `unit_tests split` | 4 as specified; 4b with fenced per-thread key ranges (no two inserts into one gap) |
| 5 Move under load | `test5_move_under_load.sh` + `oracle_client` | 2 servers, 50%-write workload, oracle replay of every result and final state |
| 6 Merge | `unit_tests merge` | 6a no load; 6b 4 inserters at SH_R; 6c 1 inserter at SH_R |
| 7 Benchmark pipeline | `run_pipeline_local.sh <binDir> <label>` | exp.sh's steps on localhost with the v1 client; checks results/ names, headers, columns |

`unit_tests` labels a failed check `KNOWN (TODO-Rn)` when it is the violation that open issue
predicts (recorded, not fixed), and `FAIL` otherwise. Each test runs in `run/<name>/`, a copy of
the project layout (`server_config`, `parameters`, `cmake/build/`), with its own parameters.
Workloads come from `gen_ycsb.py` (lines `INSERT|READ|UPDATE user<digits>`).
