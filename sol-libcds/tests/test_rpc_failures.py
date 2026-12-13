#!/usr/bin/env python3
"""Run one failure case against a server built with DILI_TEST_BARRIER."""
import argparse
import os
from pathlib import Path
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[2]


def wait_for(condition, description):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError(f"Timed out waiting for {description}")


def listener():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    return sock


def port():
    with listener() as sock:
        return sock.getsockname()[1]


def connectable(target_port):
    try:
        with socket.create_connection(("127.0.0.1", target_port), timeout=0.1):
            return True
    except OSError:
        return False


def relay(sock, target_port, drop, dropped):
    try:
        sock.settimeout(10)
        downstream, _ = sock.accept()
        with downstream, socket.create_connection(("127.0.0.1", target_port)) as upstream:
            while not drop.is_set():
                for source in select.select((downstream, upstream), [], [], 0.01)[0]:
                    data = source.recv(65536)
                    if not data:
                        return
                    destination = upstream if source is downstream else downstream
                    destination.sendall(data)
    finally:
        dropped.set()


def exercise(system, binaries, case, work):
    build = work / "cmake" / "build"
    results = build / "results" / "experiment"
    results.mkdir(parents=True)
    (build / "results" / "server").mkdir()
    project = ROOT / system
    shutil.copy(project / "parameters", work / "parameters")
    params = (work / "parameters").read_text().splitlines()
    params[9] = "1"
    (work / "parameters").write_text("\n".join(params) + "\n")
    if (project / "constants.txt").exists():
        shutil.copy(project / "constants.txt", build)
    server_port, peer_port = port(), port()

    def configure(client_port):
        (work / "server_config").write_text(f"1\n0 127.0.0.1 {client_port} {peer_port}\n")

    configure(server_port)
    (build / "ycsb_run.txt").write_text("READ user123\nREAD user124\nREAD user125")
    gate = work / "barrier"
    gate.touch()
    env = dict(os.environ, DILI_RPC_TEST_BARRIER=str(gate),
               DILI_RPC_TEST_SKIP="1" if case == "server-kill" else "0")
    processes = []

    def launch(binary, name, *args, env=None):
        with (work / f"{name}.log").open("w") as log:
            child = subprocess.Popen([str(binaries / binary), *args], cwd=build,
                                     env=env, stdout=log, stderr=subprocess.STDOUT)
        processes.append(child)
        return child

    try:
        server_args = ("0", "1", "1") if system.startswith("dili-") else ("0", "1")
        server = launch("server", "server", *server_args, env=env)
        wait_for(lambda: connectable(server_port), "server startup")
        with listener() as proxy:
            drop, dropped = threading.Event(), threading.Event()
            if case == "connection-drop":
                configure(proxy.getsockname()[1])
                threading.Thread(target=relay, args=(proxy, server_port, drop, dropped),
                                 daemon=True).start()
            flags = ("--rpc-timeout-ms", "200") if case == "deadline" else ()
            client = launch("client", "client", "0", "2", *flags)
            wait_for(lambda: Path(str(gate) + ".entered").exists(), "in-flight RPC")
            if case == "server-kill":
                server.kill()
                server.wait(timeout=5)
            elif case == "client-kill":
                client.kill()
                client.wait(timeout=5)
                time.sleep(0.3)
            elif case == "connection-drop":
                drop.set()
                wait_for(dropped.is_set, "proxy disconnect")
                time.sleep(0.3)
            else:
                time.sleep(0.4)
            gate.unlink()
            client.wait(timeout=10)

        if case != "server-kill":
            configure(server_port)
            assert server.poll() is None, f"original server exited with {server.returncode}"
            second = launch("client", "second", "0", "3")
            assert second.wait(timeout=10) == 0, "second client failed"
            assert server.poll() is None, f"original server exited with {server.returncode}"
            assert "returned: [" in (work / "second.log").read_text(), "no second-client reply"

        rows = [line.split() for path in results.glob("*.txt")
                for line in path.read_text().splitlines()[1:]]
        if case in ("server-kill", "connection-drop", "deadline"):
            expected = "timeout" if case == "deadline" else "failed"
            assert any(len(row) == 5 and row[4] == expected for row in rows), (
                f"no {expected} operation in {rows}")
        if case == "server-kill":
            summary = subprocess.check_output(
                ["bash", "-c", 'source "$1"; rpc_result "$2" "$3"',
                 "rpc-result", str(ROOT / "sol-libcds/bench/lib.sh"),
                 str(build / "results/load"), str(results)], text=True).split()
            assert int(summary[1]) == sum(row[4] == "ok" for row in rows), summary
            assert int(summary[7]) == sum(row[4] != "ok" for row in rows), summary
            assert summary[-1] == "INVALID", summary
    except BaseException:
        for log in sorted(work.glob("*.log")):
            print(log.name, log.read_text()[-2000:], file=sys.stderr)
        raise
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("system", choices=("dili-so", "dili-v3", "sol-libcds", "skiplist-v1"))
    parser.add_argument("binaries", type=Path)
    parser.add_argument("case", choices=("client-kill", "connection-drop", "server-kill", "deadline"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="dili-rpc-") as work:
        exercise(args.system, args.binaries.resolve(), args.case, Path(work))
    print(f"PASS {args.system} {args.case}")


if __name__ == "__main__":
    main()
