# DiLi-HashMap

Setup guide for building and testing DiLi-SO (a distributed lock-free split-ordered hash set), DiLi v3, and the libcds baseline.

## Table of contents

- [Repository layout](#repository-layout)
- [Requirements](#requirements)
- [Installation](#installation)
  - [1. System packages](#1-system-packages)
  - [2. gRPC](#2-grpc)
  - [3. Clone](#3-clone)
  - [4. Build](#4-build)
- [Running the tests](#running-the-tests)
- [Manual runs](#manual-runs)
- [Troubleshooting](#troubleshooting)

## Repository layout

| Path | Contents |
|---|---|
| `dili-so/` | DiLi-SO, the split-ordered hash set (B = 256) |
| `dili-v3/` | DiLi v3 |
| `sol-libcds/` | Baseline: libcds SplitListSet |
| `skiplist-v1/` | Baseline: skip list |
| `harness/h2/`, `results/final/` | Benchmark drivers (E1, E2, E3) and the campaign runner |

## Requirements

| Requirement | Version |
|---|---|
| OS | Ubuntu 24.04 (tested under WSL) |
| Compiler | g++ 13.3 |
| CMake | 3.28 or newer |
| gRPC | 1.62.3, installed at `~/.local/grpc` |
| Protobuf | 25.1.0 (installed with gRPC) |
| libcds | `libcds-dev` |
| Python | 3 |

## Installation

### 1. System packages

```bash
sudo apt update && sudo apt install -y build-essential cmake git python3 libcds-dev
```

### 2. gRPC

The scripts expect gRPC at `~/.local/grpc`.

```bash
git clone -b v1.62.3 --depth 1 --recurse-submodules --shallow-submodules https://github.com/grpc/grpc ~/grpc-src
cmake -S ~/grpc-src -B ~/grpc-src/build -DgRPC_INSTALL=ON -DgRPC_BUILD_TESTS=OFF -DCMAKE_CXX_STANDARD=17 -DCMAKE_INSTALL_PREFIX=$HOME/.local/grpc
cmake --build ~/grpc-src/build -j$(nproc) && cmake --install ~/grpc-src/build
```

This takes 20 to 40 minutes. To check the install:

```bash
ls ~/.local/grpc/bin/protoc*
```

### 3. Clone

```bash
git clone https://github.com/MugdhMittal/DiLi-HashMap.git ~/DiLi-HashMap
cd ~/DiLi-HashMap
```

### 4. Build

> [!IMPORTANT]
> Build directories must be at `<system>/cmake/<name>`. The binaries read `../../server_config`, `../../parameters` and `constants.txt` relative to where they run.

```bash
for spec in dili-so:2:Debug:build dili-so:2:Release:build-release dili-v3:2:Debug:build dili-v3:2:Release:build-release sol-libcds:1:Debug:build sol-libcds:1:Release:build-release sol-libcds:1:Release:build-barrier:-DDILI_TEST_BARRIER=ON; do
  IFS=: read s e t d x <<< "$spec"
  cmake -S "$s" -B "$s/cmake/$d" -DEXPERIMENT=$e -DCMAKE_BUILD_TYPE=$t $x -DCMAKE_PREFIX_PATH=$HOME/.local/grpc && cmake --build "$s/cmake/$d" -j6 || break
done
```

Each entry is `system:EXPERIMENT:build type:directory[:extra flag]`.

| Build | Used for |
|---|---|
| `Debug`, directory `build` | The test suites |
| `Release`, directory `build-release` | The R9 tests and the benchmarks |
| `build-barrier` | The sharded sol-libcds test only |

`EXPERIMENT` is `2` for `dili-so` and `dili-v3`, and `1` for `sol-libcds`.

> [!WARNING]
> `build-barrier` (`-DDILI_TEST_BARRIER=ON`) must never be used for benchmarks.

Build the test programs (`unit_tests`, `oracle_client`):

```bash
for s in dili-so dili-v3; do
  cmake -S $s/tests -B $s/tests/build -DCMAKE_BUILD_TYPE=Debug -DCMAKE_PREFIX_PATH=$HOME/.local/grpc && cmake --build $s/tests/build -j6 || break
done
```

## Running the tests

Ports 5000 to 7001 must be free. Run one suite at a time, because they share these ports.

```bash
cd ~/DiLi-HashMap
(ulimit -v 3000000; bash dili-so/tests/run_all.sh) 2>&1 | tee /tmp/so.log | tail -25
(ulimit -v 3000000; bash dili-v3/tests/run_all.sh) 2>&1 | tee /tmp/v3.log | tail -25
(ulimit -v 3000000; python3 dili-so/tests/test_t7_r9.py --bin-dir $PWD/dili-so/cmake/build-release --system dili-so)
(ulimit -v 3000000; python3 dili-v3/tests/test_t7_r9.py --bin-dir $PWD/dili-v3/cmake/build-release --system dili-v3)
(ulimit -v 3000000; python3 sol-libcds/tests/test_sharded_sol.py --bin-dir $PWD/sol-libcds/cmake/build-barrier)
bash sol-libcds/tests/test1_set_semantics.sh
```

`ulimit -v 3000000` caps virtual memory at about 3 GB for that command only.

### Expected results

| Command | Passing output |
|---|---|
| `run_all.sh` (both systems) | PASS for test 1 (1 server, and 2 servers with clients 0 and 1), test 5 (merge=0 and merge=25) and test 7. The log ends with `run_all: exit 0`. |
| `test_t7_r9.py` | `PASS: move-start-abort` and `PASS: mid-copy-exit`, exit 0 |
| `test_sharded_sol.py` | PASS for `n1-equiv`, `sharded-oracle-2`, `sharded-oracle-4`, `shard-kill`, `reshard-inflight`, `reshard-120k`, exit 0 |
| `test1_set_semantics.sh` | `[test 1] PASS` |

The line `SUMMARY: 0 unexplained failure(s)` in the `run_all.sh` logs is normal.

> [!NOTE]
> The `dili-v3` suite takes several minutes in test 6c, with one process at about 100% CPU and no output. It is not hung. Do not interrupt it.

If a suite fails or stops early, send the last 30 lines of its log.

## Manual runs

> [!NOTE]
> Optional, and not part of the automated tests. These steps follow the repo's own test scripts. Servers and clients share one machine, so the numbers are demonstrations, not benchmarks.

Work in the DiLi-SO Release build folder:

```bash
cd ~/DiLi-HashMap/dili-so/cmake/build-release
mkdir -p results/server results/experiment results/load
export LD_LIBRARY_PATH=$HOME/.local/grpc/lib:$LD_LIBRARY_PATH
```

### Servers and ports

Edit `../../server_config`. The first line is the server count, then one line per server: `id host clientPort serverPort`.

```
2
0 localhost 5100 5101
1 localhost 5102 5103
```

### Parameters

Edit `../../parameters`. It has one value per line and no labels. The lines used here:

| Line | Meaning | Short-run value |
|---|---|---|
| 10 | `number_of_clients`; must equal the number of clients launched | your choice |
| 12 | `threshold_for_move` | 1000 |
| 14 | `load_balance_periodicity_ms` | 1000 |
| 16 | `wait_time_for_others` | 2000 |

### Workload

```bash
python3 -I ../../tests/gen_ycsb.py . 20000 40000 50 7
```

The arguments are `<dir> <loadOps> <runOps> <writePct> <seed>`. It writes `ycsb_load.txt` and `ycsb_run.txt` into the current folder.

### Start the servers

One terminal per server, in the same folder and with the same `export`. Start the highest id first, then wait about 7 seconds.

```bash
./server 1 8 8
./server 0 8 8
```

The arguments are `<id> <clientThreads> <serverThreads>`. The benchmark itself uses `8 8` for `dili-so` and `dili-v3`.

### Run the clients

In another terminal in the same folder. Load first and wait for it to finish, then run:

```bash
for c in 0 1 2 3 4 5 6 7; do ./client $c 1 & done; wait
time (for c in 0 1 2 3 4 5 6 7; do ./client $c 2 & done; wait)
```

Mode `1` loads and mode `2` runs. The list of client ids must match line 10 of `parameters`. Client `c` talks to server `c mod S`.

### Results

Stop the servers with Ctrl-C, then count splits and moves:

```bash
cat results/server/* | grep -c '^Split '
cat results/server/* | grep -c '^Move '
```

Load and run results are in `results/load` and `results/experiment`.

### Reset

Before trying another configuration:

```bash
rm -rf results/*; mkdir -p results/server results/experiment results/load
git -C ~/DiLi-HashMap checkout dili-so/parameters dili-so/server_config
```

Use a different base port for each configuration.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Tests fail at start or a server cannot bind | Another run still holds ports 5000 to 7001. Check with `ss -ltn`, and run one suite at a time. |
| A binary cannot find `server_config` or `parameters` | The build directory is not at `<system>/cmake/<name>`. Rebuild it there. |
| CMake cannot find gRPC | Check `~/.local/grpc`, and pass `-DCMAKE_PREFIX_PATH=$HOME/.local/grpc`. |
| A server or client cannot load shared libraries | Run `export LD_LIBRARY_PATH=$HOME/.local/grpc/lib:$LD_LIBRARY_PATH` in that terminal. |
| `dili-v3` test 6c shows no output for minutes | Expected. Let it finish. |
