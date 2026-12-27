"""CPU accounting of this project's processes on one host, for bottleneck
analysis (tools/io500_run.py). Prints JSON with one record per process:

    {"pid", "role": mdt|ost|fuse|io500, "addr", "mntns",
     "cpu": {"<thread group>": {"user": s, "sys": s}}}

Thread groups come from the thread names set in the C code: "emulator"
(softverbs sv-*, the RDMA emulator -- absent on real NICs), "server"
(rt-* connection threads: transport + request handling), "fuse_worker",
"fuse_io", and "other". `mntns` (the mount-namespace inode) tells the
nodes of a simulated cluster apart; on real hosts each host reports itself.

    python3 tools/procstat.py
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")


def _group(comm: str) -> str:
    if comm.startswith("sv-"):
        return "emulator"
    if comm.startswith("rt-"):
        return "server"
    if comm.startswith("fuse-worker"):
        return "fuse_worker"
    if comm.startswith("fuse-io"):
        return "fuse_io"
    return "other"


def _times(path: str) -> tuple[str, float, float]:
    raw = open(path).read()
    comm = raw[raw.index("(") + 1:raw.rindex(")")]
    f = raw[raw.rindex(")") + 2:].split()
    return comm, int(f[11]) / TICK, int(f[12]) / TICK  # utime, stime


def _role(argv: list[str]) -> tuple[str | None, str]:
    joined = " ".join(argv)
    if "crossover_node.py" in joined:
        for a, r in (("mdt-native", "mdt"), ("ost-native", "ost")):
            if a in argv:
                return r, argv[argv.index(a) + 1]
    if argv and os.path.basename(argv[0]) == "rocepool-fuse":
        return "fuse", ""
    if argv and os.path.basename(argv[0]) == "io500":
        return "io500", ""
    return None, ""


def host_cpu() -> dict:
    """Host-wide CPU seconds by state (/proc/stat), incl. idle and softirq
    (kernel networking is often charged there, not to a process)."""
    f = open("/proc/stat").readline().split()[1:]
    names = ["user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"]
    return {**{n: int(v) / TICK for n, v in zip(names, f)}, "cores": os.cpu_count(),  # (no dict | : peers may run python < 3.9)
            "disks": disk_stats()}


def disk_stats() -> dict:
    """each NVMe drive / md array since boot: bytes, calls, seconds busy, seconds in calls (/proc/diskstats)"""
    out = {}
    try:
        for line in open("/proc/diskstats"):
            f = line.split()
            if len(f) > 13 and (f[2].startswith("md") or (f[2].startswith("nvme") and "p" not in f[2][4:])):
                out[f[2]] = {"reads": int(f[3]), "read_bytes": int(f[5]) * 512, "read_s": int(f[6]) / 1e3,
                             "writes": int(f[7]), "write_bytes": int(f[9]) * 512, "write_s": int(f[10]) / 1e3,
                             "busy_s": int(f[12]) / 1e3}
    except (OSError, ValueError):
        pass
    return out


def snapshot() -> list[dict]:
    out = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            argv = open(f"/proc/{pid}/cmdline", "rb").read().split(b"\0")
            role, addr = _role([a.decode(errors="replace") for a in argv if a])
            if not role:
                continue
            mntns = os.readlink(f"/proc/{pid}/ns/mnt")
            cpu: dict[str, dict[str, float]] = {}
            for tid in os.listdir(f"/proc/{pid}/task"):
                try:
                    comm, u, s = _times(f"/proc/{pid}/task/{tid}/stat")
                except OSError:
                    continue
                g = cpu.setdefault(_group(comm), {"user": 0.0, "sys": 0.0})
                g["user"] += u
                g["sys"] += s
            # threads that already exited are only in the process totals
            _, pu, ps = _times(f"/proc/{pid}/stat")
            tu = sum(g["user"] for g in cpu.values())
            ts = sum(g["sys"] for g in cpu.values())
            if pu + ps > tu + ts:
                g = cpu.setdefault("exited", {"user": 0.0, "sys": 0.0})
                g["user"] += max(0.0, pu - tu)
                g["sys"] += max(0.0, ps - ts)
            rss_kb = 0
            try:
                with open(f"/proc/{pid}/statm") as f:
                    rss_kb = int(f.read().split()[1]) * (os.sysconf("SC_PAGE_SIZE") // 1024)
            except (OSError, ValueError, IndexError):
                pass
            rec = {"pid": int(pid), "role": role, "addr": addr, "mntns": mntns, "cpu": cpu, "rss_kb": rss_kb}
            cs = client_stats(int(pid)) if role == "io500" else None
            if cs:
                rec["client"] = cs
            out.append(rec)
        except (OSError, ValueError):
            continue
    _fuse_stats([r for r in out if r["role"] == "fuse"])
    return out


CLIENT_STATS_FIELDS = ("small_reqs", "small_prep_ns", "small_wait_ns", "bulk_reqs", "bulk_prep_ns", "bulk_wait_ns",
                       "wait_loops", "sleeps", "sleep_ns", "spin_ns")
CLIENT_STATS_MAGIC = 0x726f6365636c7331


def client_stats(pid: int, base: str = "/dev/shm") -> dict | None:
    """a client process's wait counters (ROCEPOOL_CLIENT_STATS=1,
    ofi_transport.c): requests, the time from entry to the request posted
    and from there to the reply, the wait loop's turns and sleeps"""
    import struct
    try:
        raw = open(os.path.join(base, f"rocepool-client-{pid}.stats"), "rb").read()
    except OSError:
        return None
    n = 1 + len(CLIENT_STATS_FIELDS)
    if len(raw) < 8 * n:
        return None
    v = struct.unpack(f"<{n}Q", raw[:8 * n])
    return dict(zip(CLIENT_STATS_FIELDS, v[1:])) if v[0] == CLIENT_STATS_MAGIC else None


def _read_stats(path: str) -> dict | None:
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _fuse_stats(recs: list[dict], timeout: float = 3.0) -> None:
    """rocepool-fuse dumps its per-opcode counters on SIGUSR1 (to
    /tmp/rocepool-fuse-<pid>.stats.json); wait for each fresh dump."""
    before = {}
    for r in recs:
        path = f"/tmp/rocepool-fuse-{r['pid']}.stats.json"
        before[r["pid"]] = (_read_stats(path) or {}).get("seq", 0)
        try:
            os.kill(r["pid"], signal.SIGUSR1)
        except OSError:
            pass
    deadline = time.monotonic() + timeout
    for r in recs:
        path = f"/tmp/rocepool-fuse-{r['pid']}.stats.json"
        while True:
            st = _read_stats(path)
            if st and st.get("seq", 0) > before[r["pid"]]:
                r["fuse_stats"] = st
                break
            if time.monotonic() > deadline:
                break
            time.sleep(0.01)


def efa_devices() -> list[str]:
    """the host's EFA devices (/sys/class/infiniband, driver efa): one per
    network card with an EFA interface -- a transport rail each"""
    base = "/sys/class/infiniband"
    try:
        return sorted(d for d in os.listdir(base)
                      if os.path.basename(os.path.realpath(os.path.join(base, d, "device", "driver"))) == "efa")
    except OSError:
        return []


def efa_generation(base: str = "/sys/class/infiniband") -> str | None:
    """Which EFA the host has, from its PCI device id (vendor 1d0f: efa0,
    efa1, efa2, ...): the generations differ in what the NIC does itself
    (reading remote memory in hardware, message sizes), which is what a
    measured transport setting is good for -- tools/efa_profiles.json keeps
    them by this name. The lowest when a host has several; None without EFA."""
    gens = []
    try:
        devs = sorted(d for d in os.listdir(base)
                      if os.path.basename(os.path.realpath(os.path.join(base, d, "device", "driver"))) == "efa")
    except OSError:
        return None
    for d in devs:
        try:
            with open(os.path.join(base, d, "device", "device")) as f:
                gens.append(f.read().strip().lower().removeprefix("0x"))
        except OSError:
            continue
    return min(gens) if gens else None


def huge_pages(path: str = "/proc/meminfo") -> dict:
    """HugePages_{Total,Free,Rsvd,Surp} and their size (KiB): libfabric's EFA
    buffers come from them, and a process faulting one in with none left
    dies with SIGBUS (gh-47729897524)"""
    out = {}
    try:
        for line in open(path):
            k, _, v = line.partition(":")
            if k in ("HugePages_Total", "HugePages_Free", "HugePages_Rsvd", "HugePages_Surp"):
                out[k[len("HugePages_"):].lower()] = int(v.split()[0])
            elif k == "Hugepagesize":
                out["size_kib"] = int(v.split()[0])
    except (OSError, ValueError):
        pass
    return out


LEFTOVER = ("ior", "mdtest", "io500", "rocepool-servers", "rocepool_servers", "rocepool-agent", "rocepool-fuse", "sync")


def leftover_procs(proc: str = "/proc") -> dict:
    """processes of a run still alive (by command name): at the start of a
    run, what an earlier one left behind"""
    out: dict = {}
    try:
        for pid in os.listdir(proc):
            if not pid.isdigit() or int(pid) == os.getpid():
                continue
            try:
                with open(os.path.join(proc, pid, "comm")) as f:
                    comm = f.read().strip()
            except OSError:
                continue
            if comm in LEFTOVER or comm.startswith("rocepool"):
                out[comm] = out.get(comm, 0) + 1
    except OSError:
        pass
    return out


def efa_max_qp() -> int | None:
    """Queue pairs an EFA device has (ibv_devinfo -v: max_qp), the smallest
    of the host's EFA devices -- shared by every process on the host: each
    OFI endpoint (servers', ranks', MPI's) takes one. None without EFA."""
    import subprocess
    base = "/sys/class/infiniband"
    try:
        devs = [d for d in os.listdir(base)
                if os.path.basename(os.path.realpath(os.path.join(base, d, "device", "driver"))) == "efa"]
    except OSError:
        return None
    qps = []
    for d in devs:
        try:
            r = subprocess.run(["ibv_devinfo", "-v", "-d", d], capture_output=True, text=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired):
            continue
        q = max_qp_of(r.stdout)
        if q:
            qps.append(q)
    return min(qps) if qps else None


def efa_qp_by_device() -> dict:
    """max_qp of each EFA device of this host (ibv_devinfo -v), by name"""
    import subprocess
    out = {}
    for d in efa_devices():
        try:
            r = subprocess.run(["ibv_devinfo", "-v", "-d", d], capture_output=True, text=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired):
            continue
        q = max_qp_of(r.stdout)
        if q:
            out[d] = q
    return out


def default_server_eps(cores: int) -> int:
    """endpoints of one OFI server on `cores` (ofi_transport.c: one per 4 cores, 2..16)"""
    return 2 if cores < 8 else (16 if cores > 64 else cores // 4)


QP_SPARE = 16        # the tools' own endpoints on a host (sync, checks, a calibration)
SERVER_EPS_FLOOR = 4


def qp_plan(max_qp: int | None, servers_per_rail: int, server_eps: int, ranks: int, client_eps: int) -> dict:
    """What fits in one EFA device's queue pairs on a host. Every OFI
    endpoint takes one, for all the host's processes together: each server on
    that rail has server_eps, each rank client_eps on every rail. A server
    that finds fewer left serves with those, and the next process gets none
    at all -- on 2 x hpc6id.32xlarge (gh-50476519402) the transport checks'
    servers, 16 endpoints each on 64 vCPU, took every queue pair of the first
    device and the next one failed with "fi_enable: Cannot allocate memory".
    So the counts are settled before anything starts: the servers' endpoints
    come down first (to SERVER_EPS_FLOOR, 2 on hosts that had fewer), then the
    ranks' (to 1). Returns server_eps, client_eps, need, fits (None: max_qp
    unknown, nothing changed) and what was changed."""
    need = lambda se, ce: servers_per_rail * se + ranks * ce + QP_SPARE  # noqa: E731
    plan = {"max_qp": max_qp, "servers_per_rail": servers_per_rail, "ranks": ranks, "server_eps": server_eps,
            "client_eps": client_eps, "need": need(server_eps, client_eps), "fits": None, "changed": []}
    if not max_qp:
        return plan
    se, ce = server_eps, client_eps
    floor = min(SERVER_EPS_FLOOR, server_eps)
    if need(se, ce) > max_qp and servers_per_rail:
        se = max(floor, min(se, (max_qp - QP_SPARE - ranks * ce) // servers_per_rail))
    while need(se, ce) > max_qp and ce > 1:
        ce -= 1
        if servers_per_rail:
            se = max(floor, min(server_eps, (max_qp - QP_SPARE - ranks * ce) // servers_per_rail))
    if se != server_eps:
        plan["changed"].append(f"server endpoints {server_eps} -> {se}")
    if ce != client_eps:
        plan["changed"].append(f"endpoints per rank {client_eps} -> {ce}")
    plan.update(server_eps=se, client_eps=ce, need=need(se, ce), fits=need(se, ce) <= max_qp)
    return plan


def efa_mr_limits() -> dict:
    """What an EFA device lets a host register (ibv_devinfo -v: max_mr,
    max_mr_size), the smallest of the host's devices. 2+4 on i3en.12xlarge
    (gh-46337858054) ran out of registrations mid-run (REG_MR -ENOMEM) with
    6 servers a host; these sizes are what to budget against. {} without EFA."""
    import subprocess
    base = "/sys/class/infiniband"
    try:
        devs = [d for d in os.listdir(base)
                if os.path.basename(os.path.realpath(os.path.join(base, d, "device", "driver"))) == "efa"]
    except OSError:
        return {}
    out: dict = {}
    for d in devs:
        try:
            r = subprocess.run(["ibv_devinfo", "-v", "-d", d], capture_output=True, text=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired):
            continue
        for k, v in devinfo_fields(r.stdout, ("max_mr", "max_mr_size")).items():
            out[k] = min(out.get(k, v), v)
    return out


def devinfo_fields(devinfo: str, names: tuple) -> dict:
    """integer fields (decimal or 0x hex) of `ibv_devinfo -v` output"""
    out = {}
    for line in devinfo.splitlines():
        k, _, v = line.strip().partition(":")
        if k.strip() in names:
            try:
                out[k.strip()] = int(v.strip().split()[0], 0)
            except (ValueError, IndexError):
                pass
    return out


def max_qp_of(devinfo: str) -> int | None:
    """max_qp from `ibv_devinfo -v` output"""
    for line in devinfo.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] == "max_qp:" and parts[1].isdigit():
            return int(parts[1])
    return None


def facts(ip: str | None) -> dict:
    """Hardware facts for the projection profile: cores, RAM, and the speed of
    the NIC that holds `ip`."""
    import fcntl
    import socket
    import struct
    mem = avail = 0.0
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal:"):
            mem = int(line.split()[1]) / 2**20
        elif line.startswith("MemAvailable:"):
            avail = int(line.split()[1]) / 2**20
    out = {"cores": os.cpu_count(), "mem_gib": round(mem, 1), "mem_avail_gib": round(avail or mem, 1),
           "nic_gbps": None, "netdev": None,
           "nvme_count": 0, "nvme_gib": 0.0,
           "numa_nodes": len([d for d in os.listdir("/sys/devices/system/node") if d.startswith("node")])
           if os.path.isdir("/sys/devices/system/node") else 1}
    try:  # the NVMe namespaces (the OST tier's capacity, tools/nvme_preflight.py has the rest)
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from tools.nvme_preflight import nvme_controllers
        ns = [n for c in nvme_controllers("/") for n in c["namespaces"]]
        out["nvme_count"] = len(ns)
        out["nvme_gib"] = round(sum(n["size_bytes"] for n in ns) / 2**30, 1)
    except Exception:  # noqa: BLE001
        pass
    out["huge_pages"] = huge_pages()
    out["leftover_procs"] = leftover_procs()
    out["efa_max_qp"] = efa_max_qp()
    out["efa_qp_by_device"] = efa_qp_by_device()
    out["efa_generation"] = efa_generation()
    mr = efa_mr_limits()
    out["efa_max_mr"], out["efa_max_mr_size"] = mr.get("max_mr"), mr.get("max_mr_size")
    out["efa_devices"] = len(efa_devices())
    if ip:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        for _, name in socket.if_nameindex():
            try:
                a = fcntl.ioctl(s.fileno(), 0x8915, struct.pack("256s", name.encode()[:15]))  # SIOCGIFADDR
            except OSError:
                continue
            if socket.inet_ntoa(a[20:24]) == ip:
                out["netdev"] = name
                try:
                    mbps = int(open(f"/sys/class/net/{name}/speed").read())
                    if mbps > 0:  # -1 = unknown (veth, some virtual NICs)
                        out["nic_gbps"] = mbps / 1000
                except (OSError, ValueError):
                    pass
    return out


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--facts":
        json.dump(facts(sys.argv[2] if len(sys.argv) > 2 else None), sys.stdout)
        print()
        sys.exit(0)
    json.dump({"host": host_cpu(), "procs": snapshot()}, sys.stdout)
    print()
