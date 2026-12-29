#!/usr/bin/env python3
"""Measure a two-connection worker and core against the loopback RTSP samples."""

import argparse
import csv
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def process(pid):
    # proc_pid_stat(5), fields 14, 15, 22 and 24 after the parenthesized comm.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (pid, int(fields[19])), int(fields[11]) + int(fields[12]), int(fields[21])


def memory(pid, pages):
    # Non-dumpable children can deny smaps_rollup. Never infer PSS from RSS.
    try:
        lines = Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines()
    except (PermissionError, FileNotFoundError):
        return pages * os.sysconf("SC_PAGE_SIZE"), "", "stat"
    sizes = {
        row[0]: int(row[1]) * 1024
        for row in map(str.split, lines)
        if row[0] in ("Rss:", "Pss:")
    }
    return sizes["Rss:"], sizes["Pss:"], "smaps_rollup"


def run(binary, socket, main, window, duration, interval, output):
    def ctl(*args):
        reply = subprocess.run(
            [binary, "ctl", "--socket", socket, "--compact", *args],
            check=True,
            stdout=subprocess.PIPE,
            timeout=10,
        )
        return json.loads(reply.stdout)

    deadline = time.monotonic() + 30
    while not socket.exists():
        if main.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError("daemon failed to start")
        time.sleep(0.1)

    streams = [("main", "aac", window), ("sub", "pcmu", 0)]
    for name, path, ms in streams:
        command = {
            "type": "stream/put",
            "stream_id": name,
            "camera_id": "front",
            "preload": True,
            "prerecord_ms": ms,
            "sources": [{"protocol": "rtsp", "url": f"rtsp://127.0.0.1:8554/{path}"}],
        }
        if not ctl("raw", json.dumps(command))["success"]:
            raise RuntimeError(f"could not create {name}")

    def snapshot():
        return [ctl("stream", "get", name) for name, _, _ in streams]

    while True:
        state = snapshot()
        if all(s["state"] == "live" and s["tracks"] for s in state):
            break
        if time.monotonic() > deadline:
            raise RuntimeError("both sample streams must be live")
        time.sleep(1)

    supervisor = ctl("metrics")["supervisor"]["pid"]
    children = Path(f"/proc/{main.pid}/task/{main.pid}/children")
    (core,) = set(map(int, children.read_text().split())) - {supervisor}
    worker = state[0]["sources"][0]["connection"]["worker"]["pid"]
    roles = {"worker": worker, "core": core}
    previous = {role: process(pid) for role, pid in roles.items()}
    start = last = time.monotonic()
    for offset in range(interval, duration + 1, interval):
        time.sleep(max(0, start + offset - time.monotonic()))
        current = snapshot()
        ring = 0
        for before, stream, (name, _, ms) in zip(state, current, streams):
            source = stream["sources"][0]
            if (
                stream["state"] != "live"
                or stream["since"] != before["since"]
                or source["connection"]["worker"]["pid"] != worker
                or stream["prerecord_ms"] != ms
            ):
                raise RuntimeError(f"{name} changed state, worker or pre-roll")
            video = next(t for t in stream["tracks"] if t["kind"] == "video")
            old = next(t for t in before["tracks"] if t["kind"] == "video")
            if video["frames"] <= old["frames"]:
                raise RuntimeError(f"{name} video stalled")
            held = sum((t["prerecord"] or {}).get("bytes", 0) for t in stream["tracks"])
            if bool(held) != bool(ms):
                raise RuntimeError(f"unexpected pre-roll on {name}")
            ring += held
        state = current
        now = time.monotonic()
        for role, pid in roles.items():
            identity, ticks, pages = process(pid)
            old_id, old_ticks, _ = previous[role]
            if identity != old_id:
                raise RuntimeError(f"{role} restarted")
            cpu = 100 * (ticks - old_ticks) / os.sysconf("SC_CLK_TCK") / (now - last)
            output.writerow(
                [
                    window,
                    round(now - start, 3),
                    role,
                    pid,
                    round(cpu, 3),
                    *memory(pid, pages),
                    ring if role == "worker" else "",
                ]
            )
            previous[role] = identity, ticks, pages
        sys.stdout.flush()
        last = now


def terminate(_signal, _frame):
    raise SystemExit("measurement interrupted")


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    # Keep ./ intact. Only a bare executable name should trigger a PATH search.
    parser.add_argument("binary")
    parser.add_argument("--seconds", type=int, default=10800, help="duration per case")
    parser.add_argument("--interval", type=int, default=60)
    args = parser.parse_args(argv)
    if (
        args.interval < 5
        or args.seconds < args.interval
        or args.seconds % args.interval
    ):
        parser.error("use whole intervals of at least five seconds")
    return args


def main():
    signal.signal(signal.SIGTERM, terminate)
    args = parse_args(sys.argv[1:])
    output = csv.writer(sys.stdout, lineterminator="\n")
    output.writerow(
        [
            "prerecord_ms",
            "elapsed_s",
            "role",
            "pid",
            "cpu_pct",
            "rss_bytes",
            "pss_bytes",
            "memory_source",
            "ring_bytes",
        ]
    )
    for window in (0, 10_000):
        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            socket = Path(directory) / "control.sock"
            daemon = subprocess.Popen(
                [
                    args.binary,
                    "serve",
                    "--socket",
                    socket,
                    "--log-level",
                    "warn",
                    "--webrtc-udp-listen",
                    "127.0.0.1:0",
                    "--webrtc-tcp-listen",
                    "off",
                ],
                stdout=sys.stderr,
            )
            try:
                run(
                    args.binary,
                    socket,
                    daemon,
                    window,
                    args.seconds,
                    args.interval,
                    output,
                )
            finally:
                daemon.terminate()
                try:
                    status = daemon.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait()
                    raise
                if status:
                    raise RuntimeError("daemon did not shut down cleanly")


if __name__ == "__main__":
    main()
