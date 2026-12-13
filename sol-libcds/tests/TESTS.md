# SOL baseline tests (spec 2.3)

Build the project (Debug, `-DEXPERIMENT=1`, in `cmake/build`), then `tests/run_all.sh`.

| Test | Program |
|---|---|
| 1 set semantics through the gRPC client | `test1_set_semantics.sh` (client mode 3) |
| 2 library mode, 8 threads over 1M keys, `Size()` vs sequential oracle | `library_test` (built from `tests/CMakeLists.txt`) |
| 3 thread attach under 32 clients | `test3_thread_attach.sh` |

## Sharded client tests (`test_sharded_sol.py`)

Build for this test (Release, with the test barrier):

```
cmake -S sol-libcds -B <dir> -DEXPERIMENT=1 -DCMAKE_BUILD_TYPE=Release -DDILI_TEST_BARRIER=ON -DCMAKE_PREFIX_PATH=$HOME/.local/grpc
cmake --build <dir> -j6
python3 sol-libcds/tests/test_sharded_sol.py --bin-dir <dir> --case all
```

The flag compiles `tests/rpc_test_barrier.hpp` into the server for `test_sharded_sol.py` `reshard-inflight` only; it defaults to OFF, and production and campaign builds must leave it OFF.
