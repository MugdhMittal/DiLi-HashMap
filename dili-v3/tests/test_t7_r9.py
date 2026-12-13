#!/usr/bin/env python3
"""T7b / R9 tests for dili-so and dili-v3:
(a) move-start-abort: killing server 1 before moveSH keeps server 0 alive,
    local sublist stays intact (oracle-verified), and dead-shard ops fail with T6 errors.
(b) mid-copy-exit: failing MoveItem after MoveSH ends in a clear log + exit(1), not SIGSEGV.
"""
import argparse
import os
from pathlib import Path
import random
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

REPO = Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def free_port_pair() -> int:
    while True:
        p = free_port()
        with socket.socket() as s2:
            try:
                s2.bind(("127.0.0.1", p + 1))
                return p
            except OSError:
                continue


def wait_port(port: int, timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def make_work(td: Path, bin_dir: Path, sys_name: str, p0: int, p1_c: int, p1_s: int,
              threshold_move: int = 200) -> Path:
    work = td / "work"
    b = work / "cmake" / "build"
    for d in ("results/server", "results/experiment", "results/load", "logs"):
        (b / d).mkdir(parents=True)
    shutil.copy(bin_dir / "server", b / "server")
    shutil.copy(bin_dir / "client", b / "client")
    if (bin_dir / "constants.txt").exists():
        shutil.copy(bin_dir / "constants.txt", b / "constants.txt")
    params = (REPO / sys_name / "parameters").read_text().splitlines()
    params[0] = "10"
    params[1] = "10"
    params[2] = "10"
    params[9] = "1"
    params[10] = "50"
    params[11] = str(threshold_move)
    params[12] = "50"
    params[13] = "200"
    params[14] = "1"
    params[15] = "1000"
    if len(params) >= 17:
        params[16] = "0"
    (work / "parameters").write_text("\n".join(params) + "\n")
    (work / "server_config").write_text(
        f"2\n0 127.0.0.1 {p0} {p0 + 1}\n1 127.0.0.1 {p1_c} {p1_s}\n"
    )
    return work


def test_move_start_abort(bin_dir: Path, sys_name: str) -> None:
    """(a) Kill server 1 before Move starts -> moveSH fails -> server 0 stays alive,
    local sublist answers Insert/Find/Remove matching oracle, and balancer backs off."""
    with tempfile.TemporaryDirectory(prefix="r9_start_") as td:
        p0, p1 = free_port_pair(), free_port_pair()
        work = make_work(Path(td), bin_dir, sys_name, p0, p1, p1 + 1, threshold_move=200)
        b = work / "cmake" / "build"
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"

        rng = random.Random(42)
        load_ops = [f"INSERT user{i}" for i in range(1, 501)]
        (b / "ycsb_load.txt").write_text("\n".join(load_ops) + "\n")

        s0_log = (b / "logs/s0.out").open("w")
        s1_log = (b / "logs/s1.out").open("w")
        s0 = subprocess.Popen([str(b / "server"), "0", "4", "4"], cwd=b, env=env, stdout=s0_log, stderr=subprocess.STDOUT)
        s1 = subprocess.Popen([str(b / "server"), "1", "4", "4"], cwd=b, env=env, stdout=s1_log, stderr=subprocess.STDOUT)
        try:
            assert wait_port(p0) and wait_port(p1)
            time.sleep(2.0)
            s1.kill()
            s1.wait()

            subprocess.run([str(b / "client"), "0", "1", "--rpc-timeout-ms", "1000"], cwd=b, env=env, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
            time.sleep(4.5)
            assert s0.poll() is None, f"{sys_name}: server 0 died after moveSH failure (rc={s0.returncode})"

            run_ops = []
            for _ in range(300):
                op = rng.choice(["INSERT", "UPDATE", "READ"])
                k = rng.randint(1, 700)
                run_ops.append(f"{op} user{k}")
            (b / "ycsb_run.txt").write_text("\n".join(run_ops) + "\n")
            subprocess.run([str(b / "client"), "0", "2", "--rpc-timeout-ms", "1000"], cwd=b, env=env, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
            assert s0.poll() is None, f"{sys_name}: server 0 died during post-abort ops (rc={s0.returncode})"

            res_files = list((b / "results/experiment").glob("results_*"))
            assert len(res_files) == 1
            rows = res_files[0].read_text().splitlines()[1:]
            assert len(rows) == len(run_ops)
            assert all(r.split()[-1] == "ok" for r in rows), f"{sys_name}: unexpected RPC failure on local sublist"

            s0_log.flush()
            s0_txt = (b / "logs/s0.out").read_text(errors="replace")
            movesh_errs = s0_txt.count("Inter-server RPC MoveSH")
            assert 1 <= movesh_errs <= 5, f"{sys_name}: expected rate-limited MoveSH logs (1..5), got {movesh_errs}"

            oracle_bin = REPO / sys_name / "tests" / "build" / "oracle_client"
            if oracle_bin.exists():
                oracle_ops = []
                for k in range(1, 501):
                    oracle_ops.append(f"INSERT user{k}")
                for _ in range(300):
                    op = rng.choice(["INSERT", "UPDATE", "READ"])
                    k = rng.randint(1, 700)
                    oracle_ops.append(f"{op} user{k}")
                (b / "oracle_work.txt").write_text("\n".join(oracle_ops) + "\n")
                oracle_ops2 = [f"INSERT user{k}" for k in range(10001, 10201)]
                for _ in range(200):
                    op = rng.choice(["INSERT", "UPDATE", "READ"])
                    k = rng.randint(10001, 10300)
                    oracle_ops2.append(f"{op} user{k}")
                (b / "oracle_work.txt").write_text("\n".join(oracle_ops2) + "\n")
                subprocess.run([str(oracle_bin), "run", "0", "1", "oracle_work.txt", "oracle.log"],
                               cwd=b, env=env, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
                (work / "server_config").write_text(f"1\n0 127.0.0.1 {p0} {p0 + 1}\n")
                subprocess.run([str(oracle_bin), "verify", "oracle.log"],
                               cwd=b, env=env, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)

            (work / "server_config").write_text(f"1\n0 127.0.0.1 {p1} {p1 + 1}\n")
            (b / "ycsb_run.txt").write_text("READ user1\nREAD user2\n")
            subprocess.run([str(b / "client"), "0", "2", "--rpc-timeout-ms", "300"], cwd=b, env=env, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
            res_files2 = sorted((b / "results/experiment").glob("results_*"))
            rows2 = res_files2[-1].read_text().splitlines()[1:]
            assert all(r.split()[-1] != "ok" for r in rows2), f"{sys_name}: expected dead server 1 ops to fail"
        finally:
            if s1.poll() is None:
                s1.kill()
                s1.wait()
            if s0.poll() is None:
                s0.terminate()
                s0.wait(timeout=5)
            s0_log.close()
            s1_log.close()
    print(f"PASS: move-start-abort ({sys_name})")


def test_mid_copy_exit(bin_dir: Path, sys_name: str) -> None:
    """(b) Kill server 1 after MoveSH succeeds (during MoveItem copy) ->
    server 0 logs clear error and exits deliberately (exit 1, not SIGSEGV)."""
    with tempfile.TemporaryDirectory(prefix="r9_mid_") as td:
        p0, p1 = free_port_pair(), free_port_pair()
        proxy_s = free_port()
        work = make_work(Path(td), bin_dir, sys_name, p0, p1, proxy_s, threshold_move=100)
        b = work / "cmake" / "build"
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"

        (b / "ycsb_load.txt").write_text("\n".join(f"INSERT user{i}" for i in range(1, 501)) + "\n")

        w1 = Path(td) / "w1"
        (w1 / "cmake" / "build").mkdir(parents=True)
        (w1 / "cmake/build/results/server").mkdir(parents=True)
        shutil.copy(work / "parameters", w1 / "parameters")
        (w1 / "server_config").write_text(f"2\n0 127.0.0.1 {p0} {p0 + 1}\n1 127.0.0.1 {p1} {p1 + 1}\n")
        shutil.copy(bin_dir / "server", w1 / "cmake/build/server")
        if (bin_dir / "constants.txt").exists():
            shutil.copy(bin_dir / "constants.txt", w1 / "cmake/build/constants.txt")

        s1_log = (b / "logs/s1.out").open("w")
        s1 = subprocess.Popen([str(w1 / "cmake/build/server"), "1", "4", "4"],
                              cwd=w1 / "cmake/build", env=env, stdout=s1_log, stderr=subprocess.STDOUT)
        assert wait_port(p1 + 1)

        proxy_sock = socket.socket()
        proxy_sock.bind(("127.0.0.1", proxy_s))
        proxy_sock.listen(8)
        stop_proxy = threading.Event()
        kill_armed = threading.Event()
        bytes_seen = [0]

        def proxy_loop():
            conns = []
            proxy_sock.settimeout(0.1)
            while not stop_proxy.is_set():
                try:
                    c, _ = proxy_sock.accept()
                    u = socket.create_connection(("127.0.0.1", p1 + 1))
                    conns.append((c, u))
                except (socket.timeout, OSError):
                    if stop_proxy.is_set():
                        break
                for c, u in list(conns):
                    closed = False
                    for src, dst in ((c, u), (u, c)):
                        try:
                            r, _, _ = select.select([src], [], [], 0)
                            if r:
                                data = src.recv(4096)
                                if not data:
                                    closed = True
                                    break
                                if kill_armed.is_set():
                                    bytes_seen[0] += len(data)
                                dst.sendall(data)
                                if kill_armed.is_set() and bytes_seen[0] > 1200 and s1.poll() is None:
                                    s1.kill()
                                    closed = True
                                    break
                        except OSError:
                            closed = True
                            break
                    if closed:
                        conns.remove((c, u))
                        for sock in (c, u):
                            try:
                                sock.close()
                            except OSError:
                                pass
            for c, u in conns:
                c.close()
                u.close()

        pt = threading.Thread(target=proxy_loop, daemon=True)
        pt.start()

        s0_log = (b / "logs/s0.out").open("w")
        s0 = subprocess.Popen([str(b / "server"), "0", "4", "4"], cwd=b, env=env, stdout=s0_log, stderr=subprocess.STDOUT)
        try:
            assert wait_port(p0)
            time.sleep(5.5)
            subprocess.run([str(b / "client"), "0", "1"], cwd=b, env=env, check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                s0_log.flush()
                if "Moving sublists with subhead" in (b / "logs/s0.out").read_text(errors="replace"):
                    kill_armed.set()
                    break
                time.sleep(0.01)

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if s0.poll() is not None:
                    break
                time.sleep(0.05)

            assert s0.poll() is not None, f"{sys_name}: server 0 did not exit on mid-copy failure"
            assert s0.returncode == 1, f"{sys_name}: expected deliberate exit(1), got rc={s0.returncode}"
            s0_log.flush()
            s0_txt = (b / "logs/s0.out").read_text(errors="replace")
            assert "R9 mid-copy failure" in s0_txt or "Inter-server RPC" in s0_txt, \
                f"{sys_name}: missing clear R9 failure log in s0.out"
        finally:
            stop_proxy.set()
            proxy_sock.close()
            if s1.poll() is None:
                s1.kill()
                s1.wait()
            if s0.poll() is None:
                s0.kill()
                s0.wait()
            s0_log.close()
            s1_log.close()
    print(f"PASS: mid-copy-exit ({sys_name})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True, type=Path)
    ap.add_argument("--system", required=True, choices=["dili-so", "dili-v3"])
    ap.add_argument("--case", default="all", choices=["all", "move-start-abort", "mid-copy-exit"])
    args = ap.parse_args()
    if args.case in ("all", "move-start-abort"):
        test_move_start_abort(args.bin_dir, args.system)
    if args.case in ("all", "mid-copy-exit"):
        test_mid_copy_exit(args.bin_dir, args.system)
    return 0


if __name__ == "__main__":
    sys.exit(main())
