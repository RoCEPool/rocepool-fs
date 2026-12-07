#!/usr/bin/env python3
"""Trend samples during the soak (T05), one JSON line every --every seconds, until --hours.

Both ends: the RDMA resources (`rdma -j resource show`), and the process of a systemd unit (the
fixture server, or the soak client): PID, open file descriptors, threads, resident memory.
Client end (--probe): the server's status RPC (instance ID, leases, cache) and the latency of a
few 1 MiB READs of a probe file this sampler writes once (its own QP, next to the soak's).

Run from the package's extensions/exiom_usb4 directory (imports native_endpoint).
"""
import argparse
import json
import os
import random
import subprocess
import sys
import time
import uuid


def unit_pid(unit):
    r = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", unit], capture_output=True, text=True)
    pid = int(r.stdout.strip() or 0)
    return pid or None


def process(pid):
    """FDs, threads and RSS of a process and of its children (the soak client runs under a shell)."""
    if not pid:
        return None
    pids = [pid]
    try:
        out = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout.split()
        for child in out:
            pids.append(int(child))
            pids += [int(x) for x in subprocess.run(["pgrep", "-P", child], capture_output=True,
                                                     text=True).stdout.split()]
    except Exception:
        pass
    total = dict(pid=pid, pids=len(pids), fds=0, threads=0, rss_kib=0)
    for p in pids:
        try:
            total["fds"] += len(os.listdir(f"/proc/{p}/fd"))
            for line in open(f"/proc/{p}/status"):
                if line.startswith("Threads:"):
                    total["threads"] += int(line.split()[1])
                elif line.startswith("VmRSS:"):
                    total["rss_kib"] += int(line.split()[1])
        except OSError:
            pass
    return total


def rdma_resources():
    r = subprocess.run(["rdma", "-j", "resource", "show"], capture_output=True, text=True)
    try:
        return json.loads(r.stdout)
    except ValueError:
        return r.stdout.strip()[:500] or r.stderr.strip()[:200]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--unit", required=True, help="the systemd unit whose process is sampled")
    p.add_argument("--every", type=float, default=300)
    p.add_argument("--hours", type=float, default=25)
    p.add_argument("--output", required=True)
    p.add_argument("--probe", action="store_true")
    for flag in ("local", "peer", "net", "dev"):
        p.add_argument("--" + flag)
    p.add_argument("--port", type=int, default=19980)
    a = p.parse_args(argv)
    client = native = None
    probe_file = data = None
    end = time.time() + a.hours * 3600
    with open(a.output, "a", buffering=1) as out:
        while time.time() < end:
            row = dict(unix_time=time.time(), unit=a.unit, process=process(unit_pid(a.unit)),
                       rdma=rdma_resources())
            if a.probe:
                try:
                    from native_endpoint import Client, Native
                    if native is None:
                        native = Native(a.local, a.peer, a.dev)
                    if client is None:
                        client = Client(native, f"{a.peer}:{a.port}")
                    if probe_file is None:
                        probe_file = f"probe-{uuid.uuid4().hex}"
                        data = bytearray(random.Random(1).randbytes(1 << 20))
                        client.write(probe_file, data)
                    status = client.rpc(op="status")
                    lat = []
                    for _ in range(5):
                        t = time.monotonic()
                        if client.read(probe_file, 0, len(data)) != bytes(data):
                            raise IOError("probe READ mismatch")
                        lat.append((time.monotonic() - t) * 1000)
                    row.update(status=status, probe_ms=sorted(lat))
                except Exception as error:
                    row["probe_error"] = str(error)[:300]
                    if client is not None:
                        try:
                            client.close()
                        except Exception:
                            pass
                    client = None
            out.write(json.dumps(row, sort_keys=True, default=str) + "\n")
            if subprocess.run(["systemctl", "is-active", "--quiet", a.unit]).returncode != 0 and row["process"] is None:
                out.write(json.dumps(dict(unix_time=time.time(), note=f"{a.unit} is not active: sampler stops")) + "\n")
                break
            time.sleep(a.every)
    if client is not None:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
