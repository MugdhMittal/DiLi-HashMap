#!/usr/bin/env python3
"""Minimal reproducer for T7 (R9): server 0 SIGSEGVs after peer dies during Move.

Invariant violated: RegistryValues::subhead (and leftEntry->subtail->next) must
never be overwritten with nullptr when Move/moveSH fails on an unreachable peer.
"""
import argparse
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

REPO = Path(__file__).resolve().parents[2]


def free_port_pair() -> int:
    while True:
        with socket.socket() as s1:
            s1.bind(("127.0.0.1", 0))
            p = s1.getsockname()[1]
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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True, type=Path)
    args = ap.parse_args()

    with tempfile.TemporaryDirectory(prefix="t7_min_") as td:
        work = Path(td)
        b = work / "cmake" / "build"
        for d in ("results/server", "results/experiment", "results/load", "logs"):
            (b / d).mkdir(parents=True)
        shutil.copy(args.bin_dir / "server", b / "server")
        shutil.copy(args.bin_dir / "client", b / "client")
        if (args.bin_dir / "constants.txt").exists():
            shutil.copy(args.bin_dir / "constants.txt", b / "constants.txt")

        params = (REPO / "dili-so/parameters").read_text().splitlines()
        params[0] = "10"
        params[1] = "10"
        params[2] = "10"
        params[9] = "4"
        params[10] = "50"
        params[11] = "200"
        params[12] = "50"
        params[13] = "200"
        params[14] = "1"
        params[15] = "1000"
        if len(params) >= 17:
            params[16] = "0"
        (work / "parameters").write_text("\n".join(params) + "\n")

        p0, p1 = free_port_pair(), free_port_pair()
        (work / "server_config").write_text(f"2\n0 127.0.0.1 {p0} {p0+1}\n1 127.0.0.1 {p1} {p1+1}\n")
        subprocess.run(
            [sys.executable, "-I", str(REPO / "dili-so/tests/gen_ycsb.py"), str(b), "4000", "20000", "50", "7"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = f"{Path.home() / '.local/grpc/lib'}:{env.get('LD_LIBRARY_PATH', '')}"
        s0_log = (b / "logs/s0.out").open("w")
        s1_log = (b / "logs/s1.out").open("w")
        s0 = subprocess.Popen([str(b / "server"), "0", "8", "8"], cwd=b, env=env, stdout=s0_log, stderr=subprocess.STDOUT)
        s1 = subprocess.Popen([str(b / "server"), "1", "8", "8"], cwd=b, env=env, stdout=s1_log, stderr=subprocess.STDOUT)
        clients = []
        try:
            assert wait_port(p0) and wait_port(p1)
            time.sleep(5.5)
            for cid in range(4):
                clients.append(subprocess.Popen([str(b / "client"), str(cid), "1"], cwd=b, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT))

            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                if "Moving sublists with subhead" in (b / "logs/s0.out").read_text(errors="replace"):
                    break
                time.sleep(0.01)

            s1.kill()
            s1.wait()
            for cid in range(4):
                clients.append(subprocess.Popen([str(b / "client"), str(cid), "2"], cwd=b, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT))

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if s0.poll() is not None:
                    print(f"FAIL: server 0 died with returncode={s0.returncode}")
                    return 1
                time.sleep(0.05)

            print("PASS: server 0 survived peer death during Move")
            return 0
        finally:
            for c in clients:
                if c.poll() is None:
                    c.kill()
                c.wait()
            for p in (s1, s0):
                if p.poll() is None:
                    p.kill()
                p.wait()
            s0_log.close()
            s1_log.close()


if __name__ == "__main__":
    sys.exit(main())
