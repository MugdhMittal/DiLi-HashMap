#!/usr/bin/env python3
"""Correctness and reshard tests for sharded sol-libcds (WP-T11)."""
import argparse
import ctypes
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
SOL_DIR = ROOT / "sol-libcds"


def shard_hash64(key: int) -> int:
    """SplitMix64 over (int64_t)(int32_t)key, matching ShardHash.hpp."""
    k32 = ctypes.c_int32(key).value
    x = ctypes.c_uint64(k32).value
    x = (x + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return x ^ (x >> 31)


def shard_for_key(key: int, n_shards: int) -> int:
    return shard_hash64(key) % n_shards


def ycsb_key_to_int(ycsb_key: str) -> int:
    val = int(ycsb_key[4:])
    converted = ctypes.c_int64(val + (-1 << 63)).value
    if converted in (-1, -2, -3, -4, -5):
        converted = 0
    return converted


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for port {port}")


def make_work_dir(base: Path, name: str, n_servers: int, ports: list[int], num_clients: int = 1) -> Path:
    work = base / name
    build = work / "cmake" / "build"
    (build / "results" / "load").mkdir(parents=True)
    (build / "results" / "experiment").mkdir(parents=True)
    (build / "results" / "server").mkdir(parents=True)
    shutil.copy(SOL_DIR / "parameters", work / "parameters")
    params = (work / "parameters").read_text().splitlines()
    params[9] = str(num_clients)
    (work / "parameters").write_text("\n".join(params) + "\n")
    lines = [str(n_servers)]
    for i, p in enumerate(ports):
        lines.append(f"{i} 127.0.0.1 {p} {p + 1}")
    (work / "server_config").write_text("\n".join(lines) + "\n")
    return work


def start_servers(bin_dir: Path, work: Path, ports: list[int], extra_env: dict | None = None) -> list[subprocess.Popen]:
    build = work / "cmake" / "build"
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"
    if extra_env:
        env.update(extra_env)
    procs = []
    for i, p in enumerate(ports):
        log = (work / f"server_{i}.log").open("w")
        proc = subprocess.Popen(
            [str(bin_dir / "server"), str(i), "4"],
            cwd=build,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        procs.append(proc)
        wait_port(p)
    return procs


def stop_procs(procs: list[subprocess.Popen]) -> None:
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def dump_shard(bin_dir: Path, addr: str) -> set[int]:
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"
    res = subprocess.run(
        [str(bin_dir / "reshard"), "--dump", addr],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    keys = set()
    for line in res.stdout.splitlines():
        line = line.strip()
        if line:
            keys.add(int(line))
    return keys


def gen_workload(path: Path, n_ops: int, key_space: int, seed: int = 42) -> list[tuple[str, int]]:
    import random
    rng = random.Random(seed)
    lines = []
    ops = []
    for _ in range(n_ops):
        r = rng.random()
        op = "INSERT" if r < 0.5 else ("UPDATE" if r < 0.7 else "READ")
        k = rng.randint(1, key_space)
        lines.append(f"{op} user{k}")
        ops.append((op, ycsb_key_to_int(f"user{k}")))
    path.write_text("\n".join(lines) + "\n")
    return ops


def oracle_eval(ops: list[tuple[str, int]]) -> set[int]:
    state: set[int] = set()
    for op, k in ops:
        k32 = ctypes.c_int32(k).value
        if op == "INSERT":
            state.add(k32)
        elif op == "UPDATE":
            state.discard(k32)
    return state


def run_client(bin_dir: Path, work: Path, cid: int, mode: int, extra_args: list[str], check: bool = True) -> subprocess.CompletedProcess:
    build = work / "cmake" / "build"
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"
    return subprocess.run(
        [str(bin_dir / "client"), str(cid), str(mode), *extra_args],
        cwd=build,
        env=env,
        capture_output=True,
        text=True,
        check=check,
    )


def test_n1_equiv(bin_dir: Path, tmp: Path) -> None:
    p1 = free_port()
    w1 = make_work_dir(tmp, "n1_unsharded", 1, [p1])
    w2 = make_work_dir(tmp, "n1_sharded", 1, [p1])
    ops = gen_workload(w1 / "cmake/build/ycsb_run.txt", 200, 80, seed=11)
    shutil.copy(w1 / "cmake/build/ycsb_run.txt", w2 / "cmake/build/ycsb_run.txt")
    expected = oracle_eval(ops)

    procs = start_servers(bin_dir, w1, [p1])
    try:
        run_client(bin_dir, w1, 0, 2, [])
        got_unsharded = dump_shard(bin_dir, f"127.0.0.1:{p1}")
    finally:
        stop_procs(procs)

    p2 = free_port()
    w2 = make_work_dir(tmp, "n1_sharded_2", 1, [p2])
    shutil.copy(w1 / "cmake/build/ycsb_run.txt", w2 / "cmake/build/ycsb_run.txt")
    procs = start_servers(bin_dir, w2, [p2])
    try:
        run_client(bin_dir, w2, 0, 2, ["--shards", f"127.0.0.1:{p2}"])
        got_sharded = dump_shard(bin_dir, f"127.0.0.1:{p2}")
    finally:
        stop_procs(procs)

    assert got_unsharded == expected, f"unsharded mismatch: {len(got_unsharded)} vs {len(expected)}"
    assert got_sharded == got_unsharded, f"N=1 sharded mismatch vs unsharded"
    print("PASS: n1-equiv")


def test_sharded_oracle(bin_dir: Path, tmp: Path, n_shards: int) -> None:
    ports = [free_port() for _ in range(n_shards)]
    work = make_work_dir(tmp, f"oracle_{n_shards}", n_shards, ports)
    ops = gen_workload(work / "cmake/build/ycsb_run.txt", 1000, 300, seed=100 + n_shards)
    expected = oracle_eval(ops)
    shards_arg = ",".join(f"127.0.0.1:{p}" for p in ports)

    procs = start_servers(bin_dir, work, ports)
    try:
        run_client(bin_dir, work, 0, 2, ["--shards", shards_arg])
        shard_sets = [dump_shard(bin_dir, f"127.0.0.1:{p}") for p in ports]
    finally:
        stop_procs(procs)

    union_keys: set[int] = set()
    for sid, sset in enumerate(shard_sets):
        for k in sset:
            assert shard_for_key(k, n_shards) == sid, f"key {k} on shard {sid}, expected {shard_for_key(k, n_shards)}"
            assert k not in union_keys, f"duplicate key {k} across shards"
            union_keys.add(k)
    assert union_keys == expected, f"N={n_shards} union ({len(union_keys)}) != oracle ({len(expected)})"
    print(f"PASS: sharded-oracle-{n_shards}")


def test_shard_kill(bin_dir: Path, tmp: Path) -> None:
    ports = [free_port(), free_port()]
    work = make_work_dir(tmp, "shard_kill", 2, ports)
    ops = gen_workload(work / "cmake/build/ycsb_run.txt", 200, 100, seed=77)
    shards_arg = f"127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}"

    procs = start_servers(bin_dir, work, ports)
    try:
        procs[1].kill()
        procs[1].wait()
        run_client(bin_dir, work, 0, 2, ["--shards", shards_arg, "--rpc-timeout-ms", "300"])
    finally:
        stop_procs(procs)

    res_files = list((work / "cmake/build/results/experiment").glob("results_*"))
    assert len(res_files) == 1, f"expected 1 result file, got {len(res_files)}"
    rows = res_files[0].read_text().splitlines()[1:]
    assert len(rows) == len(ops)
    ok_s0, fail_s1 = 0, 0
    for (_, k), row in zip(ops, rows):
        status = row.split()[-1]
        sid = shard_for_key(k, 2)
        if sid == 0:
            assert status == "ok", f"shard 0 op failed: {row}"
            ok_s0 += 1
        else:
            assert status != "ok", f"dead shard 1 op succeeded: {row}"
            fail_s1 += 1
    assert ok_s0 > 0 and fail_s1 > 0

    tp = subprocess.run(
        [sys.executable, "-I", str(SOL_DIR / "bench/throughput.py"),
         str(work / "cmake/build/results/experiment"), "--errors"],
        capture_output=True, text=True, check=True,
    )
    assert "errors 0" not in tp.stdout, f"expected errors > 0, got: {tp.stdout}"
    print(f"PASS: shard-kill (ok_s0={ok_s0}, fail_s1={fail_s1})")


def test_reshard_inflight(bin_dir: Path, tmp: Path) -> None:
    ports = [free_port(), free_port()]
    work = make_work_dir(tmp, "reshard_inflight", 2, ports)
    build = work / "cmake/build"
    ctrl = work / "control"

    lines = [f"INSERT user{i}" for i in range(1, 21)]
    (build / "ycsb_run.txt").write_text("\n".join(lines) + "\n")
    gate = work / "barrier"
    gate.touch()

    env_s0 = {"DILI_RPC_TEST_BARRIER": str(gate), "DILI_RPC_TEST_SKIP": "0"}
    p0 = start_servers(bin_dir, work, [ports[0]], extra_env=env_s0)[0]
    p1_log = (work / "server_1.log").open("w")
    env_p1 = dict(os.environ)
    env_p1["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env_p1.get('LD_LIBRARY_PATH', '')}"
    p1 = subprocess.Popen([str(bin_dir / "server"), "1", "4"], cwd=build, env=env_p1, stdout=p1_log, stderr=subprocess.STDOUT)
    wait_port(ports[1])

    try:
        c_env = dict(env_p1)
        c_proc = subprocess.Popen(
            [str(bin_dir / "client"), "0", "2", "--shards", f"127.0.0.1:{ports[0]}", "--control-file", str(ctrl)],
            cwd=build, env=c_env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        time.sleep(0.3)

        r_fail = subprocess.run(
            [str(bin_dir / "reshard"), "--from", f"127.0.0.1:{ports[0]}",
             "--to", f"127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}",
             "--control", str(ctrl), "--expect-clients", "1", "--ack-timeout-ms", "400"],
            env=c_env, capture_output=True, text=True,
        )
        assert r_fail.returncode != 0, "reshard should fail when in-flight op prevents client ack!"

        r_proc = subprocess.Popen(
            [str(bin_dir / "reshard"), "--from", f"127.0.0.1:{ports[0]}",
             "--to", f"127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}",
             "--control", str(ctrl), "--expect-clients", "1", "--ack-timeout-ms", "5000"],
            env=c_env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        time.sleep(0.2)
        assert r_proc.poll() is None, "reshard exited before barrier was released!"
        gate.unlink()

        r_out, _ = r_proc.communicate(timeout=15)
        assert r_proc.returncode == 0, f"reshard failed: {r_out}"
        c_out, _ = c_proc.communicate(timeout=15)
        assert c_proc.returncode == 0, f"client failed: {c_out}"

        s0 = dump_shard(bin_dir, f"127.0.0.1:{ports[0]}")
        s1 = dump_shard(bin_dir, f"127.0.0.1:{ports[1]}")
        expected = {ycsb_key_to_int(f"user{i}") for i in range(1, 21)}
        expected = {ctypes.c_int32(k).value for k in expected}
        assert s0.isdisjoint(s1), "duplicate keys across shards!"
        assert (s0 | s1) == expected, f"lost/extra keys: got {len(s0 | s1)}, expected {len(expected)}"
        for k in s0:
            assert shard_for_key(k, 2) == 0
        for k in s1:
            assert shard_for_key(k, 2) == 1
    finally:
        stop_procs([p0, p1])
    print("PASS: reshard-inflight")


def test_reshard_120k(bin_dir: Path, tmp: Path) -> None:
    ports = [free_port(), free_port()]
    work = make_work_dir(tmp, "reshard_120k", 2, ports)
    build = work / "cmake/build"
    ctrl = work / "control"
    n_keys = 120_000

    (build / "ycsb_load.txt").write_text("\n".join(f"INSERT user{i}" for i in range(1, n_keys + 1)) + "\n")
    procs = start_servers(bin_dir, work, ports)
    try:
        run_client(bin_dir, work, 0, 1, ["--shards", f"127.0.0.1:{ports[0]}"])

        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"
        res = subprocess.run(
            [str(bin_dir / "reshard"), "--from", f"127.0.0.1:{ports[0]}",
             "--to", f"127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}",
             "--control", str(ctrl), "--expect-clients", "0"],
            env=env, capture_output=True, text=True, check=True,
        )
        print("reshard 120k output:", res.stdout.strip())

        s0 = dump_shard(bin_dir, f"127.0.0.1:{ports[0]}")
        s1 = dump_shard(bin_dir, f"127.0.0.1:{ports[1]}")
        assert s0.isdisjoint(s1), "duplicate keys across shards!"
        assert len(s0) + len(s1) == n_keys, f"expected {n_keys} keys, got {len(s0) + len(s1)}"
        for k in s0:
            assert shard_for_key(k, 2) == 0
        for k in s1:
            assert shard_for_key(k, 2) == 1

        (build / "ycsb_run.txt").write_text("\n".join(f"READ user{i}" for i in range(1, 201)) + "\n")
        run_client(bin_dir, work, 0, 2, ["--shards", f"127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}"])
    finally:
        stop_procs(procs)
    print(f"PASS: reshard-120k (s0={len(s0)}, s1={len(s1)})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True, type=Path)
    ap.add_argument("--case", default="all", choices=["all", "n1-equiv", "sharded-oracle", "shard-kill", "reshard-inflight", "reshard-120k"])
    args = ap.parse_args()

    with tempfile.TemporaryDirectory(prefix="t11_test_") as td:
        tmp = Path(td)
        if args.case in ("all", "n1-equiv"):
            test_n1_equiv(args.bin_dir, tmp)
        if args.case in ("all", "sharded-oracle"):
            test_sharded_oracle(args.bin_dir, tmp, 2)
            test_sharded_oracle(args.bin_dir, tmp, 4)
        if args.case in ("all", "shard-kill"):
            test_shard_kill(args.bin_dir, tmp)
        if args.case in ("all", "reshard-inflight"):
            test_reshard_inflight(args.bin_dir, tmp)
        if args.case in ("all", "reshard-120k"):
            test_reshard_120k(args.bin_dir, tmp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
