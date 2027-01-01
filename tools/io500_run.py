"""The official IO500 benchmark (github.com/IO500/io500, unmodified) on an
N-node rocepool cluster, fully automated: deploy servers on every node,
mount the native C client on every node, run all IO500 phases with MPI
ranks on every node, snapshot every server's and process's counters
between phases, and write a report with a bottleneck analysis and a
projection onto real hardware (tools/io500_model.py).

    python3 tools/io500_run.py --nodes 10                    # simulated cluster (root)
    ROCEPOOL_CLUSTER=cluster.json python3 tools/io500_run.py # real hosts (tools/roce_onsite.py --peers)

Per-phase counters use IO500's own "pause-dir" hook (rank 0 waits before
each phase while a file named after it exists), so phase boundaries are
exact. IO500 marks such runs (and any shortened stonewall) as not valid
for submission; --valid runs the untouched official procedure instead
(stonewall 300 s, no pauses), with totals only.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import os
import re
import select
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools.bench_ior import CACHE, ensure_mpi  # noqa: E402
from tools.cluster import Cluster  # noqa: E402

# The IO500 version of the list being submitted to (its call for submissions
# names the tag); built unmodified with its own prepare.sh (rule 1)
IO500_TAG = "io500-sc26"
IO500_SRC = os.path.join(CACHE, "io500_src")
MNT = "/mnt/rocepool_io500"
PHASES = ["ior-easy-write", "mdtest-easy-write", "ior-hard-write", "mdtest-hard-write", "find",
          "ior-easy-read", "mdtest-easy-stat", "ior-hard-read", "mdtest-hard-stat", "mdtest-easy-delete",
          "mdtest-hard-read", "mdtest-hard-delete", "ior-rnd4K-easy-read", "find-easy", "find-hard",
          "mdworkbench-create", "mdworkbench-bench", "mdworkbench-delete", "ior-easy", "ior-hard",
          "mdtest-easy", "mdtest-hard", "mdworkbench", "timestamp", "opt", "debug"]
# WEKA reference (IO500 10-node production list): UVA "Afton", WekaIO
WEKA_AFTON = {"score": 105.94, "bw_gib_s": 33.28, "md_kiops": 337.29}


def io500_build_info(src: str = IO500_SRC) -> dict:
    """What the IO500 app here was built from, for the report and the
    submission (rules 1 and 2: the list's version, unmodified): the tag's
    commit, the version string the Makefile compiles in (git describe; it
    appends "-<n>" for changed lines under src/), and the IOR and pfind
    commits prepare.sh pins. pristine = all of that holds."""
    def git(*a, cwd=src):
        r = subprocess.run(["git", *a], cwd=cwd, capture_output=True, text=True)
        return r.stdout.strip() if r.returncode == 0 else ""
    info = {"tag": IO500_TAG, "pristine": False}
    if not os.path.isdir(os.path.join(src, ".git")):
        info["why"] = "not a git checkout of github.com/IO500/io500: its version cannot be checked"
        return info
    info["commit"] = git("rev-parse", "HEAD")
    info["version"] = git("describe", "--always", "--abbrev=12", "--match", "io500-*_v[0-9]*")
    tag_commit = git("rev-parse", IO500_TAG + "^{commit}")
    why = []
    if not tag_commit or info["commit"] != tag_commit:
        why.append(f"HEAD {info['commit'][:12]} is not tag {IO500_TAG} ({tag_commit[:12] or 'tag missing'})")
    if git("status", "--porcelain", "--untracked-files=no"):
        why.append("IO500's own files are modified")
    try:
        prep = open(os.path.join(src, "prepare.sh")).read()
    except OSError:
        prep = ""
    for name, var in (("ior", "IOR_HASH"), ("pfind", "PFIND_HASH")):
        m = re.search(rf"^{var}=(\w+)", prep, re.M)
        d = os.path.join(src, "build", name)
        head = git("rev-parse", "HEAD", cwd=d) if os.path.isdir(d) else ""
        info[name] = head
        if not m or not head.startswith(m.group(1)):
            why.append(f"{name} {head[:12] or 'missing'} is not prepare.sh's {var} {m.group(1) if m else '?'}")
        elif git("status", "--porcelain", "--untracked-files=no", cwd=d):
            why.append(f"{name}'s files are modified")
    info["pristine"] = not why
    if why:
        info["why"] = "; ".join(why)
    return info


def ensure_io500(mpi_bin: str) -> str:
    """The official IO500 app, tag IO500_TAG, with the IOR/mdtest/pfind its
    prepare.sh pins -- unmodified, built by that prepare.sh, once. Source:
    deps/io500-<tag>.tar.xz (the tag's git checkouts; works without a
    network), else a clone of the tag. A build that is not that (an older
    tag, a patched tree) is rebuilt."""
    from tools.bench_ior import built_before_mpi
    exe = os.path.join(IO500_SRC, "io500")
    stale_mpi = built_before_mpi(exe, mpi_bin)
    if os.path.exists(exe) and io500_build_info()["pristine"] and not stale_mpi:
        return exe
    if os.path.exists(IO500_SRC):
        why = "linked against an older MPI build" if stale_mpi else io500_build_info().get("why", "stale build")
        print(f"[io500] rebuilding: {why}", flush=True)
        shutil.rmtree(IO500_SRC)
    from tools import deps
    if not deps.extract("io500", IO500_SRC):
        deps.check_download("IO500")
        subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", IO500_TAG,
                        "https://github.com/IO500/io500.git", IO500_SRC], check=True)
    env = dict(os.environ, PATH=f"{mpi_bin}:{os.environ['PATH']}")
    subprocess.run(["./prepare.sh"], cwd=IO500_SRC, env=env, check=True, stdout=subprocess.DEVNULL)
    info = io500_build_info()
    if not info["pristine"]:
        raise RuntimeError(f"the IO500 build is not {IO500_TAG} as released: {info['why']}")
    print(f"[io500] built {info['version']} (IOR {info['ior'][:12]}, pfind {info['pfind'][:12]})", flush=True)
    return exe


def _mem_limit_gib() -> float:
    """what this host may use: the cgroup's memory limit when there is one
    (a container), else MemTotal"""
    limits = []
    try:
        with open("/proc/self/cgroup") as f:
            for line in f:
                parts = line.strip().split(":")
                if len(parts) < 3:
                    continue
                if parts[1] == "":  # cgroup v2
                    limits.append(f"/sys/fs/cgroup{parts[2]}/memory.max")
                elif parts[1] == "memory":  # v1
                    limits.append(f"/sys/fs/cgroup/memory{parts[2]}/memory.limit_in_bytes")
        for path in limits:
            try:
                with open(path) as f:
                    v = f.read().strip()
            except OSError:
                continue
            if v != "max" and v.isdigit() and int(v) < (1 << 60):
                return min(int(v) / 2**30, _mem_total_gib())
    except OSError:
        pass
    return _mem_total_gib()


def _mem_total_gib() -> float:
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) / 1024 / 1024
    return 4.0


EASY_TRANSFER_MIB = 2  # ior-easy's transferSize


# IO500's phase sections, in run order; each takes "run = FALSE"
IO500_PHASES = ("ior-easy-write", "mdtest-easy-write", "ior-hard-write", "mdtest-hard-write", "find", "ior-easy-read",
                "mdtest-easy-stat", "ior-hard-read", "mdtest-hard-stat", "mdtest-easy-delete", "mdtest-hard-read",
                "mdtest-hard-delete", "ior-rnd4K-easy-read")


def parse_nodes(spec: str | None, n: int) -> list[int]:
    """a node set: "all" (or empty), "2-5", "0,1", "0-1,4" -> sorted indexes
    below n; anything outside the cluster is an error, not ignored"""
    if not spec or spec.strip() == "all":
        return list(range(n))
    out = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        a, _, b = part.partition("-")
        lo, hi = int(a), int(b) if b else int(a)
        if lo > hi or lo < 0 or hi >= n:
            raise ValueError(f"node set {spec!r}: {part!r} is outside nodes 0..{n - 1}")
        out.update(range(lo, hi + 1))
    if not out:
        raise ValueError(f"node set {spec!r} is empty")
    return sorted(out)


def dedicated_server_count(sfacts: list[dict], numa_nodes: int) -> int:
    """MDTs (and as many OSTs) per storage-only host. A host that runs no
    ranks has its cores for the servers alone: one MDT + one OST per NUMA
    node left most of them idle (4+2 on i3en.12xlarge, gh-46272593993: two
    MDTs at 269 kIOPS each, 48 vCPU per host, the MDT count the bound). One
    of each per 16 cores, at most 4, a multiple of the NUMA nodes (each
    pinned to one) -- 3 + 3 on 48 vCPU, 4 + 4 on 64 (2 NUMA nodes)."""
    if not sfacts:
        return max(1, numa_nodes)
    cores = min(int(f.get("cores") or 0) for f in sfacts)
    k = min(4, cores // 16)
    return max(numa_nodes, k // max(1, numa_nodes) * max(1, numa_nodes))


def endpoint_mismatches(servers: list[dict], snaps: list[dict]) -> list[dict]:
    """servers given ROCE_OFI_SERVER_EPS whose own stats (a snapshot's
    transport.endpoints, libfabric transports) say another count"""
    out = []
    for s in servers:
        want = (s.get("env") or {}).get("ROCE_OFI_SERVER_EPS")
        if not want:
            continue
        got = None
        for sn in snaps:
            v = (sn.get("servers") or {}).get(s["addr"])
            if isinstance(v, dict) and isinstance(v.get("transport"), dict) and "endpoints" in v["transport"]:
                got = v["transport"]["endpoints"]
        if got is not None and got != int(want):
            out.append({"addr": s["addr"], "set": int(want), "running": got})
    return out


def layout_name(storage: list[int], clients: list[int], n: int) -> str:
    """"6c" (every node both), "4c" (4 nodes both, the rest idle), "4+2"
    (4 client-only + 2 storage-only), or "3+2/1" when they partly overlap"""
    if storage == clients:
        return f"{len(clients)}c"
    both = set(storage) & set(clients)
    if not both:
        return f"{len(clients)}+{len(storage)}"
    return f"{len(clients)}+{len(storage)}/{len(both)}"


def shlex_quote(p: str) -> str:
    """a path for sh -c, its * left to the shell (a tier spec's {n})"""
    import shlex
    return "*".join(shlex.quote(x) for x in p.split("*"))


def tier_files(spec: str | None) -> str | None:
    """the shell glob of a file tier spec's files: every OST on the node
    expands its "{n}" (rocepool_servers.c wal_path) -- None for a device"""
    if not spec or not spec.startswith("file:"):
        return None
    path = spec[5:].rsplit(":", 1)[0] if re.search(r":\d+$", spec[5:]) else spec[5:]
    if path.startswith("/dev/") and not path.startswith("/dev/shm/"):
        return None
    return shlex_quote(path.replace("{n}", "*"))


def remove_tier_files(cluster, node: int, spec: str | None, env: dict) -> None:
    """The tier files hold one run's data only: removed at the end of a run
    -- and before one starts, in case an earlier run on these hosts ended
    without its cleanup: an existing file is not known to read zeros, so
    every gap a write leaves would be written (ost_tier.c zero_tail)."""
    g = tier_files(spec)
    if g:
        try:
            cluster.run(node, ["sh", "-c", f"rm -f {g}"], env, net=False, capture_output=True, timeout=120)
        except (subprocess.SubprocessError, OSError):
            pass


def tier_dir(spec: str | None) -> str | None:
    """the directory of a file tier spec (file:PATH[:GIB]); None otherwise"""
    if not spec or not spec.startswith("file:"):
        return None
    path = spec[5:]
    head, sep, tail = path.rpartition(":")
    if sep and tail.isdigit():
        path = head
    if path.startswith("/dev/") and not path.startswith("/dev/shm/"):   # a raw device: no directory of its own
        return None
    return os.path.dirname(path) or None


# file systems that keep their data in RAM (stat -f %T names)
VOLATILE_FS = {"tmpfs", "ramfs", "devtmpfs", "rootfs", "proc", "sysfs"}


def durable_logs(servers: list[dict], tier_env: dict, cluster, env: dict) -> dict:
    """IO500 rule 6: every change a server acknowledges must be on persistent
    storage. Each MDT and OST gets a log (roce/native/wal.c) next to its
    node's file tier, emptied first (a run starts on an empty file system);
    a node with no file tier cannot keep its servers' state durable.
    ROCEPOOL_DURABLE=0 turns it off (the RAM-only behaviour of earlier runs)."""
    if os.environ.get("ROCEPOOL_DURABLE", "1") == "0":
        print("== durability OFF (ROCEPOOL_DURABLE=0): acknowledged data lives in RAM -- not valid under IO500 rule 6",
              flush=True)
        return {"on": False, "reason": "ROCEPOOL_DURABLE=0"}
    dirs = {node: e.get("ROCEPOOL_LOG_DIR") or tier_dir(e.get("ROCEPOOL_OST_TIER"))
            or ("/dev" if (e.get("ROCEPOOL_OST_TIER") or "").startswith("file:/dev/") else None)
            for node, e in tier_env.items()}
    # the log must be on a file system that survives a power cut: a raw
    # namespace's "directory" is /dev (devtmpfs, RAM). Such a node's logs go
    # to /var/lib/rocepool on its root file system instead, if that one is.
    moved, fs_of = {}, {}
    for node, d in list(dirs.items()):
        if not d:
            continue
        for cand in (d, "/var/lib/rocepool"):
            cluster.run(node, ["mkdir", "-p", cand], env, net=False, capture_output=True, timeout=60)
            r = cluster.run(node, ["stat", "-f", "-c", "%T", cand], env, net=False, capture_output=True, text=True,
                            timeout=60)
            fs = (r.stdout or "").strip()
            if r.returncode == 0 and fs and fs not in VOLATILE_FS:
                if cand != d:
                    moved[node] = f"{d} is {fs_of.get(node, '?')}: logs in {cand} ({fs})"
                dirs[node] = cand
                break
            fs_of[node] = fs or "unknown"
        else:
            dirs[node] = None
    missing = sorted({s["node"] for s in servers if not dirs.get(s["node"])})
    logs = []
    for kind in ("mdt", "ost"):
        for k, s in enumerate(x for x in servers if x["kind"] == kind):
            d = dirs.get(s["node"])
            if not d:
                continue
            path = os.path.join(d, f"rocepool_{kind}_{k}.log")
            cluster.run(s["node"], ["rm", "-f", path], env, net=False, timeout=60)
            s.setdefault("env", {})["ROCEPOOL_MDT_LOG" if kind == "mdt" else "ROCEPOOL_OST_LOG"] = path
            logs.append(path)
    on = not missing
    for why in moved.values():
        print(f"== durability: {why}", flush=True)
    print(f"== durability {'ON' if on else 'PARTIAL'}: {len(logs)} server logs next to the file tiers"
          + ("" if on else f"; nodes {missing} have no file tier: their servers keep acknowledged state in RAM "
                           "(not valid under IO500 rule 6)"), flush=True)
    return {"on": on, "logs": len(logs), "nodes_without_tier": missing, "log_dirs": {str(k): v for k, v in dirs.items()},
            **({"moved": moved} if moved else {})}


def write_ini(path: str, *, datadir: str, resdir: str, pause_dir: str | None, stonewall: int, ior_easy_block_mib: int,
              ior_hard_segments: int, md_easy_n: int, md_hard_n: int, phases: list | None = None) -> None:
    lines = ["[global]", f"datadir = {datadir}", "timestamp-datadir = FALSE", f"resultdir = {resdir}",
             "timestamp-resultdir = FALSE", "api = POSIX", "drop-caches = FALSE", "verbosity = 1", "",
             "[debug]", f"stonewall-time = {stonewall}"]
    if pause_dir:
        lines.append(f"pause-dir = {pause_dir}")
    # IOR aborts at once unless blockSize is a multiple of transferSize: a
    # probe's block (the run's / 8) of 1545 MiB made every client-mode probe
    # on site exit 255 -- the faster interception client was never measured
    easy_block = max(EASY_TRANSFER_MIB, ior_easy_block_mib // EASY_TRANSFER_MIB * EASY_TRANSFER_MIB)
    lines += ["", "[ior-easy]", f"transferSize = {EASY_TRANSFER_MIB}m", f"blockSize = {easy_block}m", "filePerProc = TRUE", "",
              "[mdtest-easy]", f"n = {md_easy_n}", "", "[ior-hard]", f"segmentCount = {ior_hard_segments}", "",
              "[mdtest-hard]", f"n = {md_hard_n}", ""]
    skip = [ph for ph in IO500_PHASES if phases and ph not in phases]  # only these (a targeted, not a valid run)
    if "find" not in skip and os.environ.get("ROCEPOOL_FIND_SPLIT", "1") != "0":
        # pfind -H 1: idle ranks take halves of a directory being read (by
        # telldir/seekdir position, which the intercept library spreads
        # evenly). Without it one rank read mdtest-hard's whole directory and
        # find stayed at ~1 M entries/s from 2 nodes to 4 (i3en, 2026-10-27).
        lines += ["[find]", "pfind-parallelize-single-dir-access-using-hashing = TRUE", ""]
    for ph in skip:
        lines += [f"[{ph}]", "run = FALSE", ""]
    with open(path, "w") as f:
        f.write("\n".join(lines))


class Snapshotter:
    """Counters of every server (STATS op) and every process (procstat) on
    every node, at one moment."""

    def __init__(self, cluster: Cluster, servers: list[dict]):
        self.cluster, self.servers = cluster, servers
        from roce.roce_transport import RoCETransport
        self.transport = RoCETransport()
        self.mnt_of = {}
        if not cluster.real:
            from tools.netns_cluster import MNTNS_DIR, node_name
            for n in cluster.nodes:
                self.mnt_of[f"mnt:[{os.stat(os.path.join(MNTNS_DIR, node_name(n.index))).st_ino}]"] = n.index

    def _server(self, s: dict) -> dict:
        from roce.protocol import Frame, Op
        try:
            r = self.transport.send_request(s["addr"], Frame(op=Op.STATS, request_id=1, key="", value=b""))
            return json.loads(r.value)
        except Exception as exc:  # noqa: BLE001
            return {"error": str(exc)}

    def _procs(self, n) -> tuple[dict, list[dict]]:
        """(host CPU, process records) of node n; on failure ({"error"}, []):
        the node's data is then missing from this snapshot (reported, and
        the analysis says which phases lack it) instead of silently zero or
        aborting the benchmark."""
        try:
            if n.local:
                from tools.procstat import host_cpu, snapshot
                host, recs = host_cpu(), snapshot()
            else:
                r = self.cluster.run(n.index, ["python3", os.path.join(ROOT, "tools", "procstat.py")],
                                     capture_output=True, text=True, timeout=60)
                d = json.loads(r.stdout.strip().splitlines()[-1])
                host, recs = d["host"], d["procs"]
        except Exception as exc:  # noqa: BLE001 -- timeout, ssh failure, bad JSON
            return {"error": f"{type(exc).__name__}: {str(exc)[:200]}"}, []
        for rec in recs:
            rec["node"] = n.index
        return host, recs

    def take(self) -> dict:
        t = time.monotonic()
        with cf.ThreadPoolExecutor(16) as ex:
            srv = list(ex.map(self._server, self.servers))
            if self.cluster.real:
                got = list(ex.map(self._procs, self.cluster.nodes))
                hosts = {n.index: h for n, (h, _) in zip(self.cluster.nodes, got)}
                procs = [r for _, rs in got for r in rs]
            else:  # one kernel for all simulated nodes
                from tools.procstat import host_cpu, snapshot
                hosts = {"shared": host_cpu()}
                procs = [dict(r, node=self.mnt_of[r["mntns"]]) for r in snapshot() if r["mntns"] in self.mnt_of]
        return {"t": t, "servers": {s["addr"]: v for s, v in zip(self.servers, srv)}, "procs": procs,
                "hosts": hosts}


class Timeline:
    """Every OST's bytes, queue and drive time each few seconds: a phase's
    ramp, its tail and a server that falls behind, which totals per phase
    hide."""
    KEYS = ("bytes_in", "bytes_out", "reqs", "ram_cache_bytes", "evictions", "writebacks")

    def __init__(self, snap: Snapshotter, every_s: float):
        self.snap, self.every, self.phase, self.points = snap, every_s, None, []
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        if every_s > 0:
            self.thread.start()

    def _loop(self) -> None:
        osts = [s for s in self.snap.servers if s["kind"] == "ost"]
        with cf.ThreadPoolExecutor(8) as ex:
            while not self.stop.wait(self.every):
                ph = self.phase
                if not ph or not ph.startswith("ior"):
                    continue
                t = time.monotonic()
                got = {}
                for s, v in zip(osts, ex.map(self.snap._server, osts)):
                    if v.get("kind"):
                        tr = v.get("transport") or {}
                        got[s["addr"]] = {**{k: v.get(k, 0) for k in self.KEYS},
                                          "queue_ns": tr.get("queue_ns", 0), "busy_ns": tr.get("busy_ns", 0),
                                          "tier_read_busy_ns": (v.get("tier_io") or {}).get("read_busy_ns", 0),
                                          "tier_write_busy_ns": (v.get("tier_io") or {}).get("write_busy_ns", 0),
                                          "lock_wait_ns": (v.get("ost_lock") or {}).get("wait_ns", 0)}
                if got and self.phase == ph:
                    self.points.append({"t": t, "phase": ph, "osts": got})

    def finish(self) -> list:
        self.phase = None
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout=30)
        return self.points


def assign_rails(servers: list[dict], facts: list[dict], numa_nodes: int, forced: str | None = None) -> int:
    """Hosts with several EFA devices (hpc6id.32xlarge: one per network
    card): each server serves on one rail (ROCE_OFI_RAIL) -- the device on
    its own NUMA node when servers are pinned to NUMA nodes ("numa", the
    transport finds it from the device's PCI address), else the next rail
    in turn among the host's servers of its kind. Clients spread their
    connections over every rail on their own. Returns the rails per host
    (the fewest any host has, or ROCE_OFI_RAILS when set -- also how the
    multi-rail path is rehearsed on one device; 1 = nothing to do)."""
    rails = min([int(f.get("efa_devices") or 1) for f in facts] or [1])  # EFA devices: EFA hosts (OFI) only
    if forced and forced.isdigit() and int(forced) > 0:
        rails = int(forced)
    if rails <= 1:
        return 1
    for kind in ("mdt", "ost"):
        for node in sorted({s["node"] for s in servers}):
            mine = [s for s in servers if s["kind"] == kind and s["node"] == node]
            for j, s in enumerate(mine):
                s.setdefault("env", {})["ROCE_OFI_RAIL"] = "numa" if numa_nodes > 1 else str(j % rails)
    return rails


CLIENT_EPS_DEFAULT = 2   # ofi_transport.c: ROCE_OFI_CLIENT_EPS


def fit_queue_pairs(servers: list[dict], facts: list[dict], client_nodes: list[int], ranks_per_node: int,
                    client_eps: int, rails: int) -> dict | None:
    """Fits every host's endpoints into its EFA devices' queue pairs
    (tools/procstat.py qp_plan; facts: efa_max_qp, the smallest device's):
    sets ROCE_OFI_SERVER_EPS on the servers of a host that would not fit
    and returns the endpoints per rank all hosts can have, what each host
    needs and whether it fits. None where no host reports queue pairs (not
    EFA)."""
    from tools.procstat import default_server_eps, qp_plan
    if not facts or not any(f.get("efa_max_qp") for f in facts):
        return None
    ce = client_eps or CLIENT_EPS_DEFAULT
    out = {"hosts": {}, "lines": [], "fits": True, "client_eps": ce}
    plans = {}
    for attempt in (0, 1):  # the second pass: every host with the endpoints per rank the tightest one got
        for node in sorted({s["node"] for s in servers} | set(client_nodes)):
            f = facts[node] if node < len(facts) else facts[0]
            mine = [s for s in servers if s["node"] == node]
            # servers on the busiest rail: counted where each is told its rail;
            # "numa" (the device on the server's own NUMA node, rail 0 when
            # none is) can put every one on the same device
            by_rail = [(s.get("env") or {}).get("ROCE_OFI_RAIL") for s in mine]
            if rails <= 1 or "numa" in by_rail or None in by_rail:
                per_rail = len(mine)
            else:
                per_rail = max([by_rail.count(r) for r in set(by_rail)] or [0])
            set_eps = [int(s["env"]["ROCE_OFI_SERVER_EPS"]) for s in mine if "ROCE_OFI_SERVER_EPS" in s.get("env", {})]
            se = max(set_eps) if set_eps else default_server_eps(int(f.get("cores") or 1))
            # per rank: itself and one short-lived tool beside it (the phases'
            # `sync` and `find` start one process per rank while the ranks
            # still hold their endpoints)
            plans[node] = (qp_plan(f.get("efa_max_qp"), per_rail, se,
                                   2 * ranks_per_node if node in client_nodes else 0, out["client_eps"]), se, mine)
        low = min(p["client_eps"] for p, _, _ in plans.values())
        if low == out["client_eps"]:
            break
        out["client_eps"] = low
    for node, (p, se, mine) in sorted(plans.items()):
        out["hosts"][str(node)] = p
        if p["fits"] is False:
            out["fits"] = False
        if p["server_eps"] != se:
            for s in mine:
                s.setdefault("env", {})["ROCE_OFI_SERVER_EPS"] = str(p["server_eps"])
        if p["changed"] or p["fits"] is False:
            out["lines"].append(f"node {node}: {p['max_qp']} per device, {p['servers_per_rail']} servers x "
                                f"{p['server_eps']} + {p['ranks']} processes (ranks and their tools) x {p['client_eps']} + 16 spare = "
                                f"{p['need']}" + (f" ({', '.join(p['changed'])})" if p["changed"] else "")
                                + ("" if p["fits"] else " -- does NOT fit"))
    if out["client_eps"] != ce:
        out["lines"].append(f"endpoints per rank {ce} -> {out['client_eps']} on every host")
    if not out["lines"]:
        p = max((p for p, _, _ in plans.values() if p["max_qp"]), key=lambda p: p["need"] / p["max_qp"])
        out["lines"].append(f"fits on every host (the tightest: {p['need']} of {p['max_qp']} per device)")
    return out


def node_facts(cluster: Cluster) -> list[dict]:
    """cores / RAM / NIC speed of every real host (tools/procstat.py --facts)."""
    out = []
    for node in cluster.nodes:
        r = cluster.run(node.index, ["python3", os.path.join(ROOT, "tools", "procstat.py"), "--facts", node.ip],
                        capture_output=True, text=True, timeout=60)
        try:
            out.append(json.loads(r.stdout))
        except ValueError:
            out.append({"cores": os.cpu_count(), "mem_gib": _mem_total_gib(), "nic_gbps": None})
    return out


def auto_profile(facts: list[dict], n: int, args) -> dict:
    """The model's profile for THESE hosts (smallest node wins), so its
    projection can be checked against what the run measured."""
    from tools.io500_model import PROFILES
    p = dict(PROFILES["10x32c-100g"], name="these hosts")
    p.update(nodes=n, cores=min(f["cores"] for f in facts), ram_gib=min(f["mem_gib"] for f in facts),
             ranks_per_node=args.ranks_per_node, client_threads=args.client_threads)
    speeds = [f["nic_gbps"] for f in facts if f.get("nic_gbps")]
    if speeds:
        p["nic_gbps"] = min(speeds)
    # the NVMe tier these hosts have (tools/nvme_preflight.py): the smallest
    # node's namespaces; write bandwidth stays the profile's estimate per drive
    nv = [f.get("nvme_gib", 0.0) for f in facts]
    if nv and min(nv) > 0:
        p["nvme_gib"] = min(nv)
        p["nvme_gib_s"] = 2.5 * min(f.get("nvme_count", 1) for f in facts)
    return p


def _parse_unscored(text: str) -> dict:
    """phases IO500 runs but leaves out of the score, printed "[      ]"
    (ior-rnd4K-easy-read): still required to be valid -- a phase that is
    not optional makes the whole run invalid when it is"""
    out = {}
    for m in re.finditer(r"^\[\s+\]\s+(\S+)\s+([\d.]+)\s+(\S+)\s*:\s*time\s+([\d.]+)\s+seconds(.*)$", text, re.M):
        if m.group(1) != "timestamp":
            out[m.group(1)] = {"value": float(m.group(2)), "unit": m.group(3), "time_s": float(m.group(4)),
                               "invalid": "[INVALID]" in m.group(5)}
    return out


def _parse_results(text: str) -> tuple[dict, dict]:
    phases, score = {}, {}
    for line in text.splitlines():
        m = re.match(r"\[RESULT(?:-invalid)?\]\s+(\S+)\s+([\d.]+)\s+(\S+)\s*:\s*time\s+([\d.]+)\s+seconds(.*)", line)
        if m:
            phases[m.group(1)] = {"value": float(m.group(2)), "unit": m.group(3), "time_s": float(m.group(4)),
                                  "invalid": "invalid" in line or "[INVALID]" in m.group(5)}
        m = re.match(r"\[SCORE(?:-invalid)?\s*\]\s+Bandwidth\s+([\d.]+)\s+GiB/s\s*:\s*IOPS\s+([\d.]+)\s+kiops\s*:\s*TOTAL\s+([\d.]+)",
                     line)
        if m:
            score = {"bw_gib_s": float(m.group(1)), "md_kiops": float(m.group(2)), "score": float(m.group(3))}
    return phases, score


_MD_ROW = {"write": "File creation", "stat": "File stat", "read": "File read", "delete": "File removal"}


def phase_ops(resdir: str, phase: str) -> float | None:
    """The work a phase actually did, from its own output in the IO500
    result directory: files for mdtest, bytes for ior, entries for find.
    (IO500's phase *time* includes setup, barriers and syncs, so rate x
    time overstates the work -- 4x for a short mdtest phase.)"""
    try:
        if phase == "find":
            m = re.search(r"runtime:\s*([\d.]+)\s+rate:\s*([\d.]+)", open(os.path.join(resdir, "find.csv")).read())
            return float(m.group(1)) * float(m.group(2)) if m else None
        text = open(os.path.join(resdir, phase + ".txt")).read()
    except OSError:
        return None
    if phase.startswith("mdtest"):
        row = _MD_ROW[phase.rsplit("-", 1)[1]]
        vals = re.findall(rf"^\s*{row}\s+([\d.]+)\s+[\d.]+\s+([\d.]+)", text, re.M)
        if len(vals) >= 2:  # SUMMARY rate (ops/s), then SUMMARY time (s): mean columns
            return float(vals[0][1]) * float(vals[1][1])
        return None
    kind = "write" if phase.endswith("write") else "read"
    m = re.search(rf"^{kind}\s+([\d.]+)\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+[\d.]+\s+([\d.]+)\s+[\d.]+\s+([\d.]+)",
                  text, re.M)
    return float(m.group(1)) * 2**20 * float(m.group(3)) if m else None  # bw(MiB/s) x total(s)


def _rocepool_commit() -> str:
    r = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode == 0:
        return r.stdout.strip()
    for name in ("COMMIT", "VERSION"):  # a shipped tree without .git: what tools/aws_cluster.pack wrote / the release
        try:
            return open(os.path.join(ROOT, name)).read().strip()
        except OSError:
            pass
    return ""


# Runs on every host for the submission's hardware record (job/hardware/):
# what IO500's form asks (CPU, sockets, cores, memory, drives, data file
# system, network) as the host itself reports it. No serial numbers, no
# account or instance IDs: the instance TYPE only.
INVENTORY_SH = r"""
sec() { echo; echo "## $1"; }
sec hostname; hostname
sec instance-type
t=$(curl -sf --noproxy '*' -m 2 -X PUT http://169.254.169.254/latest/api/token \
      -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)
curl -sf --noproxy '*' -m 2 -H "X-aws-ec2-metadata-token: $t" \
  http://169.254.169.254/latest/meta-data/instance-type 2>/dev/null || echo "${ROCEPOOL_INSTANCE_TYPE:-unknown}"; echo
sec uname; uname -srvmo
sec os-release; cat /etc/os-release 2>/dev/null
sec lscpu; LC_ALL=C lscpu 2>/dev/null
sec memory; free -b 2>/dev/null
sec block-devices; lsblk -b -d -o NAME,MODEL,SIZE,ROTA,TYPE,TRAN 2>/dev/null
sec nvme
for d in /sys/class/nvme/nvme*; do [ -e "$d" ] || continue
  echo "$(basename "$d") model=$(cat "$d/model" 2>/dev/null | xargs) firmware=$(cat "$d/firmware_rev" 2>/dev/null | xargs)"
done
sec raid; cat /proc/mdstat 2>/dev/null
sec data-filesystems; df -B1 -T "$@" 2>/dev/null
sec network
for n in /sys/class/net/*; do b=$(basename "$n"); [ "$b" = lo ] && continue
  echo "$b driver=$(basename "$(readlink -f "$n/device/driver" 2>/dev/null)" 2>/dev/null) speed_mbps=$(cat "$n/speed" 2>/dev/null) mtu=$(cat "$n/mtu" 2>/dev/null)"
done
sec rdma-devices; ls /sys/class/infiniband 2>/dev/null
sec libfabric; fi_info --version 2>/dev/null; fi_info -p efa -t FI_EP_RDM 2>/dev/null | head -n 12
sec efa-installer; cat /opt/amazon/efa_installed_packages 2>/dev/null
"""

SECRETISH = re.compile(r"KEY|SECRET|TOKEN|PASS|CRED|SESSION|COOKIE|^AWS_|^GITHUB_|^GH_|^ACTIONS_")
# what the job script records of the launching environment: the names that
# change what the run does (the rest -- HOME, TERM, ... -- is not recorded)
JOB_ENV = re.compile(r"^(ROCE|ROCEPOOL|FI_|MPIR_|MPICH_|HYDRA_|IOR_|LD_|OMP_)")


def job_env(env: dict) -> dict:
    """env -> the variables a job script records: run-relevant, not secret"""
    return {k: v for k, v in sorted(env.items()) if JOB_ENV.match(k) and not SECRETISH.search(k)}


def _q(argv: list[str]) -> str:
    return " ".join(shlex.quote(a) for a in argv)


def parse_inventory(text: str) -> dict:
    """job/hardware/node<i>.txt -> the form's fields (missing = None)"""
    secs, cur = {}, None
    for line in text.splitlines():
        if line.startswith("## "):
            cur = line[3:].strip()
            secs[cur] = []
        elif cur:
            secs[cur].append(line)
    lscpu = {}
    for line in secs.get("lscpu", []):
        k, _, v = line.partition(":")
        lscpu[k.strip()] = v.strip()
    num = lambda v: int(v) if v and v.isdigit() else None  # noqa: E731
    mem = next((int(l.split()[1]) for l in secs.get("memory", []) if l.startswith("Mem:")), None)
    os_name = next((l.split("=", 1)[1].strip('"') for l in secs.get("os-release", []) if l.startswith("PRETTY_NAME=")),
                   None)
    nvme = [m.groupdict() for m in (re.match(r"(?P<name>\S+) model=(?P<model>.*?) firmware=(?P<firmware>.*)$", l)
                                    for l in secs.get("nvme", [])) if m]
    models = {}
    for d in nvme:
        models[d.get("model", "?")] = models.get(d.get("model", "?"), 0) + 1
    fs = []
    for l in secs.get("data-filesystems", [])[1:]:
        f = l.split()
        if len(f) >= 7 and f[2].isdigit():
            fs.append({"device": f[0], "type": f[1], "size_bytes": int(f[2]), "used_bytes": int(f[3]),
                       "avail_bytes": int(f[4]), "mount": f[6]})
    nics = []
    for l in secs.get("network", []):
        f = l.split()
        if f:
            d = dict(kv.split("=", 1) for kv in f[1:] if "=" in kv)
            sp = d.get("speed_mbps", "")
            nics.append({"name": f[0], "driver": d.get("driver") or None,
                         "speed_gbps": int(sp) / 1000 if sp.isdigit() and int(sp) > 0 else None})
    itype = next((l.strip() for l in secs.get("instance-type", []) if l.strip()), None)
    if itype and not re.fullmatch(r"[a-z0-9-]+\.[a-z0-9-]+", itype):  # not an answer (a proxy's error page, ...)
        itype = None
    return {"hostname": next((l.strip() for l in secs.get("hostname", []) if l.strip()), None),
            "instance_type": None if itype == "unknown" else itype,
            "os": os_name, "kernel": " ".join((secs.get("uname") or [""])[0].split()[:2]) or None,
            "cpu_model": lscpu.get("Model name"), "sockets": num(lscpu.get("Socket(s)")),
            "cores_per_socket": num(lscpu.get("Core(s) per socket")),
            "threads_per_core": num(lscpu.get("Thread(s) per core")), "cpus": num(lscpu.get("CPU(s)")),
            "cpu_max_mhz": lscpu.get("CPU max MHz") or None, "numa_nodes": num(lscpu.get("NUMA node(s)")),
            "mem_bytes": mem, "nvme_drives": len(nvme), "nvme_models": models, "data_filesystems": fs,
            "rdma_devices": [l.strip() for l in secs.get("rdma-devices", []) if l.strip()],
            "nics": nics, "libfabric": next((l.split(":", 1)[1].strip() for l in secs.get("libfabric", [])
                                             if l.startswith("fi_info:")), None)}


def archive_job(work: str, cluster, servers: list, cmd: list[str], env: dict, mpi_bin: str, ini: str,
                data_dirs: list[str]) -> dict:
    """At launch, <work>/job/: what produced this run, for the submission's
    JOB SCRIPT and hardware fields (earlier runs had to reconstruct them).
      io500.sh             the commands, as run: every server's start
                           command (node, argv, environment), the wait for
                           their READY lines, the mpiexec command line and
                           the variables it was given
      hosts, launch.sh     the MPI hostfile and hydra launcher it used
      config.ini           the IO500 configuration
      roce_env.node<i>.sh  each host's own RoCE/EFA settings (sourced by
                           every command that host runs)
      mpi.txt              mpichversion
      hardware/node<i>.txt the host's own inventory (INVENTORY_SH)
      hardware.json        the same, parsed; NIC speed from the host, else
                           as declared (ROCEPOOL_NIC_GBPS, e.g. AWS's
                           "50 Gigabit")
    Secret-looking variables (SECRETISH) are never written."""
    job = os.path.join(work, "job")
    os.makedirs(os.path.join(job, "hardware"), exist_ok=True)
    for f in ("hosts", "launch.sh"):
        if os.path.exists(os.path.join(work, f)):
            shutil.copy(os.path.join(work, f), os.path.join(job, f))
    shutil.copy(ini, os.path.join(job, "config.ini"))
    try:
        r = subprocess.run([os.path.join(mpi_bin, "mpichversion")], capture_output=True, text=True, timeout=30)
        mpi_txt = r.stdout or r.stderr
    except (OSError, subprocess.TimeoutExpired) as exc:
        mpi_txt = f"mpichversion: {exc}\n"
    with open(os.path.join(job, "mpi.txt"), "w") as f:
        f.write(mpi_txt)

    def one(node):
        i = node.index
        rc = cluster.run(i, ["sh", "-c", f"cd {shlex.quote(ROOT)} && cat roce_env.sh 2>/dev/null"], env, net=False,
                         capture_output=True, text=True, timeout=60)
        # df of the servers' data directories (none given: the tree's own
        # file system -- never every mount of the host)
        inv = cluster.run(i, ["sh", "-c", INVENTORY_SH, "inventory", *(data_dirs or [ROOT])], env, net=False,
                          capture_output=True, text=True, timeout=120)
        return i, rc.stdout, inv.stdout
    with cf.ThreadPoolExecutor(max(1, len(cluster.nodes))) as ex:
        got = sorted(ex.map(one, cluster.nodes))
    hw = []
    declared = env.get("ROCEPOOL_NIC_GBPS")
    for i, roce_env, inv in got:
        with open(os.path.join(job, f"roce_env.node{i}.sh"), "w") as f:
            f.write(roce_env or "# (no roce_env.sh on this host)\n")
        with open(os.path.join(job, "hardware", f"node{i}.txt"), "w") as f:
            f.write(inv)
        h = dict(parse_inventory(inv), node=i)
        ip = cluster.nodes[i].ip
        nic = next((n for n in h["nics"] if n["speed_gbps"]), None)
        h["nic_gbps"], h["nic_gbps_source"] = (nic["speed_gbps"], f"/sys/class/net/{nic['name']}/speed") if nic else \
            ((float(declared), env.get("ROCEPOOL_NIC_GBPS_SOURCE", "declared (ROCEPOOL_NIC_GBPS)"))
             if declared else (None, None))
        h["cluster_ip"] = ip
        hw.append(h)
    with open(os.path.join(job, "hardware.json"), "w") as f:
        json.dump(hw, f, indent=1)

    lines = ["#!/bin/bash",
             f"# RoCEPool IO500 job script -- written by tools/io500_run.py at launch, "
             f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')}, RoCEPool commit {_rocepool_commit() or 'unknown'}.",
             "# The commands this run executed, with their arguments and environment as given.",
             "# Every command on a host first sources that host's roce_env.sh (job/roce_env.node<i>.sh).",
             "# Not recorded: the rest of the inherited shell environment (PATH, HOME, ...).",
             "set -e", f"cd {shlex.quote(ROOT)}", "", "# 1. storage servers (node: kind address), output to their logs"]
    logs = []
    for s in servers:
        argv = s.get("cmd") or []
        node = cluster.nodes[s["node"]]
        local = argv[:1] != ["ssh"] and not node.sim
        pre = f"env {_q([f'{k}={v}' for k, v in job_env(s.get('cmd_env') or {}).items()])} " if local else ""
        lines.append(f"# node {s['node']}: {s['kind']} {s['addr']}")
        # an ssh'd command carries its variables inline: blank any secret-looking one
        line = re.sub(r"\b(\w*(?:KEY|SECRET|TOKEN|PASS|CRED)\w*)=('[^']*'|\S+)", r"\1=<not recorded>", _q(argv))
        lines.append(f"{pre}{line} > {shlex.quote(s.get('log', '/dev/null'))} 2>&1 < /dev/null &")
        logs.append(s.get("log", "/dev/null"))
    lines += ["", "# ... each prints READY when it serves",
              f"for log in {_q(logs)}; do until grep -q '^READY' \"$log\"; do sleep 1; done; done", "",
              "# 2. IO500: the unmodified app, every rank through the hostfile + launcher above",
              f"cd {shlex.quote(work)}"]
    lines += [f"export {k}={shlex.quote(v)}" for k, v in job_env(env).items()]
    lines += [f"{_q(cmd)} > io500.out 2>&1", ""]
    with open(os.path.join(job, "io500.sh"), "w") as f:
        f.write("\n".join(lines))
    os.chmod(os.path.join(job, "io500.sh"), 0o755)
    return {"dir": job, "hardware": hw}


def submission_bundle(work: str, ini: str, report: dict, servers: list, env: dict) -> dict:
    """What an IO500 submission uploads (io500.org/submission), in
    <work>/submission/ and <work>/submission.tgz:
      results/                 IO500's result directory as the run left it
                               (result.txt, result_summary.txt, every phase's
                               output and CSV)
      config.ini               the configuration the run used
      io500.out                the app's console output
      io500-verify.txt         io500-verify config.ini results/result.txt
                               (the app's own check of the result's hashes)
      io500_build.json         the app's tag, compiled-in version, IOR and
                               pfind commits, whether all are as released
      system-information.json  the CDCL system description from IO500's
                               schema tools (OS, CPU, memory of the head
                               node + the results), where they can run
      rocepool-system.json     the storage system: nodes, servers, client,
                               durability, software commit, settings, the
                               hardware record and MPI's node grouping
      job/                     the JOB SCRIPT as run and each host's hardware
                               inventory (archive_job), the MPI hostfile and
                               launcher, and job/rank_hosts.txt: which host
                               every rank ran on
      SHA256SUMS
    Nothing secret is in it: no keys, no cluster file, no host addresses
    beyond the private ones the servers bound."""
    import hashlib
    import tarfile
    sub = os.path.join(work, "submission")
    shutil.rmtree(sub, ignore_errors=True)
    os.makedirs(sub)
    shutil.copytree(os.path.join(work, "results"), os.path.join(sub, "results"))
    shutil.copy(ini, os.path.join(sub, "config.ini"))
    if os.path.exists(os.path.join(work, "io500.out")):
        shutil.copy(os.path.join(work, "io500.out"), os.path.join(sub, "io500.out"))
    if os.path.isdir(os.path.join(work, "job")):
        shutil.copytree(os.path.join(work, "job"), os.path.join(sub, "job"))
    build = report.get("io500_build") or io500_build_info()
    with open(os.path.join(sub, "io500_build.json"), "w") as f:
        json.dump(build, f, indent=1)
    # the app's own verification, on the copy that is submitted
    verifier = os.path.join(IO500_SRC, "io500-verify")
    vr = subprocess.run([verifier, "config.ini", "results/result.txt"], cwd=sub, capture_output=True, text=True,
                        timeout=300) if os.path.exists(verifier) else None
    vtext = (vr.stdout + vr.stderr) if vr else f"{verifier} not found"
    with open(os.path.join(sub, "io500-verify.txt"), "w") as f:
        f.write(vtext + (f"\nexit code {vr.returncode}\n" if vr else ""))
    # "[OK]" = the result file matches its config and hashes; exit 0 = and
    # the run is valid (a debug run says "[OK] But this is an invalid run!")
    verify_hashes_ok = bool(vr) and "[OK]" in vtext
    verify_ok = bool(vr) and vr.returncode == 0 and verify_hashes_ok
    # IO500's schema tools (prepare.sh puts them in schema-tools/): the CDCL
    # description of this system; they download the schema from vi4io.org,
    # so this is best effort. An empty ip.html stops cdcl_add_osinfo from
    # asking a web service where this machine's public address is.
    schema_ok = False
    tools_dir = os.path.join(IO500_SRC, "schema-tools")
    if os.path.isdir(tools_dir):
        open(os.path.join(sub, "ip.html"), "w").close()
        steps = [[sys.executable, os.path.join(tools_dir, "cdcl_add_osinfo.py"), "system-information.json"],
                 [sys.executable, os.path.join(tools_dir, "cdcl_add_io500_results.py"), "system-information.json",
                  "results"]]
        try:
            schema_ok = all(subprocess.run(c, cwd=sub, capture_output=True, text=True, timeout=180,
                                           env=dict(os.environ, PYTHONPATH=tools_dir)).returncode == 0 for c in steps)
        except (subprocess.SubprocessError, OSError):
            schema_ok = False
        for junk in ("ip.html", "schema-io500.json", "site-io500.json"):
            try:
                os.remove(os.path.join(sub, junk))
            except OSError:
                pass
        if not schema_ok and os.path.exists(os.path.join(sub, "system-information.json")):
            os.remove(os.path.join(sub, "system-information.json"))
    keep_env = ("ROCEPOOL_MDT_LOG", "ROCEPOOL_OST_LOG", "ROCEPOOL_OST_TIER", "ROCEPOOL_OST_RAM_CACHE_MIB",
                "ROCEPOOL_MDT_SLOTS", "ROCE_OFI_SERVER_EPS")
    system = {
        "file_system": "RoCEPool", "software": "https://github.com/RoCEPool/rocepool-fs",
        "license": "Apache-2.0", "commit": _rocepool_commit(),
        "cluster": report.get("cluster"), "client_nodes": report.get("nodes"),
        "storage_nodes": report.get("nodes"), "servers_on_client_nodes": True,
        "ranks": report.get("ranks"), "ranks_per_node": report.get("ranks_per_node"),
        "mdts": report.get("mdts"), "osts": report.get("osts"),
        "client_nodes": report.get("client_nodes"), "storage_nodes": report.get("storage_nodes"),
        "client": {"kind": report.get("client"),
                   "how": "LD_PRELOAD interception library (POSIX calls of the unmodified IO500 app)"
                   if report.get("client") == "intercept" else "FUSE mount",
                   "one_sided_reads": report.get("direct_read")},
        "durability": report.get("durable"),
        "consistency": "close-to-open: a close returns after the file's data and size are on the servers; "
                       "an open revalidates against the MDT",
        "settings": report.get("config"), "node_facts": report.get("node_facts"),
        "servers": [{"kind": s.get("kind"), "node": s.get("node"),
                     "env": {k: v for k, v in (s.get("env") or {}).items() if k in keep_env}} for s in servers],
        "io500_build": build,
        "hardware": report.get("hardware"), "mpi_node_check": report.get("mpi_node_check"),
        "rails_per_host": report.get("rails_per_host", 1),
    }
    with open(os.path.join(sub, "rocepool-system.json"), "w") as f:
        json.dump(system, f, indent=1)
    sums = []
    for top, _, files in os.walk(sub):
        for name in sorted(files):
            p = os.path.join(top, name)
            sums.append(f"{hashlib.sha256(open(p, 'rb').read()).hexdigest()}  {os.path.relpath(p, sub)}")
    with open(os.path.join(sub, "SHA256SUMS"), "w") as f:
        f.write("\n".join(sorted(sums, key=lambda l: l.split("  ", 1)[1])) + "\n")
    tarball = os.path.join(work, "submission.tgz")
    with tarfile.open(tarball, "w:gz") as t:
        t.add(sub, arcname="io500-submission")
    return {"dir": sub, "tarball": tarball, "verify_ok": verify_ok, "verify_hashes_ok": verify_hashes_ok,
            "verify_tail": vtext.strip()[-600:],
            "system_information": schema_ok, "io500_version": build.get("version"),
            "io500_pristine": build.get("pristine")}


def find_rank_stats(rows: list[list[str]]) -> dict | None:
    """How pfind's ranks shared find, from find.csv's per-rank rows (rank,
    errors, unknown, found, total, checked, steal msgs received, work items
    sent, steal msgs sent, work items stolen, time in job stealing, tokens):
    entries each checked and the time each waited for work. One rank reading
    a whole directory while the others wait is what kept find at ~0.85 M
    entries/s on 2 x hpc6id.32xlarge (gh-50481251970: 67% of the ranks' time
    waiting); kept per run so that never needs a second paid run to see."""
    rows = [r for r in rows if len(r) > 10]
    if not rows:
        return None
    checked = sorted(int(r[5]) for r in rows)
    waits = [float(r[10].strip().rstrip("s")) for r in rows]
    return {"ranks": len(rows), "checked_total": sum(checked), "checked_min": checked[0],
            "checked_median": checked[len(checked) // 2], "checked_max": checked[-1],
            "unknown_type": sum(int(r[2]) for r in rows), "errors": sum(int(r[1]) for r in rows),
            "steal_msgs_sent": sum(int(r[8]) for r in rows), "work_items_stolen": sum(int(r[9]) for r in rows),
            "wait_s_total": round(sum(waits), 3), "wait_s_max": round(max(waits), 3)}


def io500_validity(text: str, resdir: str, stonewall: int, capacity: dict | None) -> dict:
    """Whether IO500 called its result valid, why not, and what that means
    here. A short (quick) run is invalid by design -- stonewall under 300 s,
    phases shorter than the minimum: those reasons are 'expected'; anything
    else is 'unexpected' and explained where the cause is known."""
    reasons = [m.group(2).strip() for m in re.finditer(r"ERROR INVALID \(([^)]*)\) (.*)", text)]
    short = stonewall < 300
    expected_pat = r"stonewall-time|PAUSING BETWEEN RUNS|Runtime is smaller than expected minimum runtime"
    unexpected = [r for r in reasons if not (short and re.search(expected_pat, r))]
    found = None
    try:
        with open(os.path.join(resdir, "find.csv")) as f:
            rows = [l.split(",") for l in f.read().splitlines()[2:] if l.strip()]
        found = sum(int(r[3]) for r in rows if len(r) > 3)
        find_ranks = find_rank_stats(rows)
    except (OSError, ValueError):
        find_ranks = None
    diagnosis = []
    if any("Write phase needed" in r or "below stonewall" in r for r in unexpected):
        # which write phase ran out: IO500 marks its [RESULT] line [INVALID]
        short_ph = [m.group(1) for m in re.finditer(r"^\[RESULT\]\s+(\S+)\s+[\d.]+ \S+ : time ([\d.]+) seconds",
                                                    text, re.M) if m.group(1).endswith("write")
                    and float(m.group(2)) < stonewall]
        for ph in short_ph or ["ior-easy-write"]:
            if ph.startswith("mdtest"):
                diagnosis.append(f"{ph} ran out of files before the stonewall: mdtest's n (files per rank) was "
                                 f"created in under {stonewall} s -- io500_run.py sizes n from the quick run's rate "
                                 "(--rates-from); --md-easy-n / --md-hard-n set it")
                continue
            b = (capacity or {}).get("bounded_by") or {}
            diagnosis.append(f"{ph} ran out of data before the stonewall: the IOR data budget "
                             f"({(capacity or {}).get('budget_gib', '?')} GiB) holds less than {stonewall} s at this "
                             "write speed" + (f"; it is bounded by OST {b.get('ost')} ({b.get('kind')}) -- more or "
                                              "faster storage on that host lifts it" if b else ""))
    if found == 0 or any("Find didn't find anything" in r for r in unexpected):
        diagnosis.append("find matched no file: it did not see mdtest-hard's files (a directory listing "
                         "that failed?) or their size/ctime did not match")
    score_line = next((l for l in text.splitlines() if l.startswith("[SCORE ]")), "")
    return {"valid": bool(score_line) and "INVALID" not in score_line, "reasons": reasons,
            "unexpected": unexpected, "find_found": found, "find_ranks": find_ranks, "diagnosis": diagnosis}


def load_rates(path: str | None) -> dict:
    """ior-easy-write / ior-hard-write GiB/s from an earlier run's report"""
    if not path:
        return {}
    try:
        with open(path) as f:
            ph = json.load(f).get("phases", {})
        return {k: ph[k]["value"] for k in ("ior-easy-write", "ior-hard-write", "mdtest-easy-write", "mdtest-hard-write")
                if ph.get(k, {}).get("value")}
    except (OSError, ValueError, KeyError, TypeError):
        return {}


# creates per second one rank can reach, above every rate measured so far
# (2+4 on i3en.12xlarge, gh-46344752303: about 9.9 k/s a rank): mdtest's n
# when no rate was measured. 1 M files a rank ran out at 263 s on 6 x
# i3en.12xlarge (gh-46646451390: 192 ranks at 732 k/s), the run INVALID.
MD_RANK_CEILING = 12000


def md_files_floor(stonewall: int, margin: float = 1.5) -> int:
    """files per rank that outlast the stonewall at MD_RANK_CEILING"""
    return int(MD_RANK_CEILING * stonewall * margin)


def md_n_from_probes(results: list, stonewall: int, ranks: int, easy_n: int, hard_n: int) -> tuple[int, int, dict]:
    """mdtest's n raised to what the client probes' own short runs measured
    (the fastest successful one), with the same margin: (easy n, hard n, why)"""
    best = {}
    for r in results:
        if r.get("returncode") == 0:
            for ph in ("mdtest-easy-write", "mdtest-hard-write"):
                v = (r.get("phases") or {}).get(ph, {}).get("value")
                if v:
                    best[ph] = max(best.get(ph, 0.0), v)
    e = md_files_per_rank(best.get("mdtest-easy-write"), stonewall, ranks, easy_n)
    h = md_files_per_rank(best.get("mdtest-hard-write"), stonewall, ranks, hard_n)
    return e, h, best


def mdt_inline_gib(mem_gib: float, ost_cache_gib: float, rank_gib: float) -> float:
    """what one storage host's MDTs may hold of inline file bytes (mdtest-
    hard's 3901-byte files): the host's memory less its OSTs' RAM cache, the
    ranks it also runs (converged) and 15% for everything else, between 15%
    and 30% of the host (the budget counts file bytes, not each entry's own
    overhead: a 92 GiB host once failed with its MDTs past 50 GiB). A fixed 15% let 6 x i3en.12xlarge (gh-46646451390)
    spill the last 8% of 100.6 M hard files to the OSTs, and each of their
    deletes waited for an OST log flush: mdtest-hard-delete ran at 0.61 x."""
    room = mem_gib * 0.85 - ost_cache_gib - rank_gib
    return max(0.15 * mem_gib, min(0.30 * mem_gib, room))


def hw_rdma_read(instance_type: str | None) -> bool | None:
    """does this instance type's EFA do RDMA read in hardware (True), is it
    known not to (False), or unknown (None, no instance type)"""
    if not instance_type:
        return None
    from tools.roce_preflight import EFA_RDMA_READ_FAMILIES
    return instance_type.split(".")[0] in EFA_RDMA_READ_FAMILIES


CRASH_RE = re.compile(r"Bus error|Segmentation fault|core dumped|Killed|rocepool: crash|signal \d+|BAD TERMINATION")
HOST_STATE = ("dmesg -T 2>/dev/null | tail -n 40; echo '--- df'; df -h /dev/shm /tmp /run 2>&1; "
              "echo '--- /dev/shm'; ls /dev/shm 2>/dev/null | wc -l; du -sh /dev/shm 2>/dev/null; "
              "ls -S /dev/shm 2>/dev/null | head -5; echo '--- meminfo'; "
              "grep -E '^(MemTotal|MemAvailable|Shmem|HugePages_Total|HugePages_Free|HugePages_Rsvd|Committed_AS|CommitLimit):' "
              "/proc/meminfo; echo '--- limits'; ulimit -l")


def crash_lines(text: str, limit: int = 12) -> list:
    """the lines of a run's output that say a process died, and how
    (the interception library's 'rocepool: crash' report among them)"""
    return [x for x in text.splitlines() if CRASH_RE.search(x)][:limit]


def host_state(cluster, env) -> dict:
    """every host's kernel log tail, /dev/shm and /tmp use, memory and huge
    pages: what a SIGBUS or a kill came from. A record, never a failure."""
    out = {}
    for node in cluster.nodes:
        try:
            r = cluster.run(node.index, ["sh", "-c", HOST_STATE], env, capture_output=True, text=True, timeout=60)
            out[str(node.index)] = (r.stdout + r.stderr)[-6000:]
        except Exception as exc:  # noqa: BLE001
            out[str(node.index)] = f"(not collected: {exc})"
    return out


def md_files_per_rank(kiops: float | None, stonewall: int, ranks: int, floor: int, margin: float = 1.5) -> int:
    """mdtest's n (files per rank) for a write phase measured at `kiops`
    over all ranks: enough to still be creating files at the stonewall,
    with `margin` for a faster real run than the measuring one; never below
    `floor`."""
    if not kiops or ranks <= 0:
        return floor
    return max(floor, int(kiops * 1000 * stonewall * margin / ranks) + 1)


def split_budget(budget: float, stonewall: int, rates: dict, margin: float = 1.15) -> tuple[float, float, str]:
    """(GiB for ior-easy, GiB for ior-hard, why). Each write phase must still
    be writing when the stonewall hits, or IO500 calls the run INVALID (on
    site: ior-easy-write had 772 GiB, wrote 2.66 GiB/s, ran out at 290 s,
    while ior-hard kept 206 GiB it could never fill). With measured speeds:
    ior-hard gets what it writes in the stonewall (+15%), ior-easy the rest;
    without: 75% / 20%."""
    e, h = rates.get("ior-easy-write"), rates.get("ior-hard-write")
    if not e or not h:
        return 0.75 * budget, 0.2 * budget, "no measured speeds: 75% ior-easy, 20% ior-hard"
    need_e, need_h = e * stonewall * margin, h * stonewall * margin
    hard = min(need_h, 0.5 * budget)
    # ior-easy: what it needs, not all the rest -- the rest is the room the
    # later phases' data takes (mdtest-hard's files beyond the MDTs' inline budget)
    easy = min(0.95 * budget - hard, max(need_e, 0.5 * budget))
    why = (f"measured ior-easy-write {e:.2f} GiB/s, ior-hard-write {h:.3f} GiB/s: ior-hard {hard:.0f} GiB, "
           f"ior-easy {easy:.0f} GiB (needs {need_e:.0f} GiB for {stonewall} s)")
    if easy < e * stonewall * 1.02:  # the margin is a wish; this is the limit
        why += (f" -- NOT enough: ior-easy-write will run out after about {easy / e:.0f} s and IO500 will call "
                f"the run INVALID; the OSTs' capacity ({budget:.0f} GiB) is the limit")
    return easy, hard, why


def capacity_budget(servers: list[dict], facts: list[dict], ram_mib: float, osts_per_node: int):
    """(GiB IOR may write in total, the OST that bounds it as (GiB, addr,
    kind)): striping spreads data evenly, so the smallest OST times their
    number, with 10% headroom. An OST with a tier holds the tier's size (its
    RAM cache holds copies, not more data: the EFA run's tiers filled at
    94 of 94 GiB with 18.5 GiB cached); one without, its share of 40% of its
    host's RAM."""
    caps = []
    for s in (x for x in servers if x["kind"] == "ost"):
        m = re.search(r":(\d+)$", s.get("tier") or "")
        if m:
            caps.append((float(int(m.group(1))), s["addr"], "tier"))
        else:
            caps.append((0.4 * facts[s["node"]]["mem_gib"] / osts_per_node, s["addr"], "RAM only"))
    low = min(caps)
    return 0.9 * low[0] * len(caps), low


def slow_tier_nodes(speed: dict) -> list:
    """nodes whose tier writes at under 1/8 of the fastest node's speed
    (MiB/s by node); never all of them"""
    if len(speed) < 2:
        return []
    fast = max(speed.values())
    slow = sorted(i for i, v in speed.items() if v < fast / 8)
    return slow if len(slow) < len(speed) else []


# the kernel's word on a server that died: OOM-killer lines (dmesg, else the journal)
KERNEL_LOG_CMD = ("{ dmesg -T 2>/dev/null || journalctl -k --no-pager -n 3000 2>/dev/null; } | "
                  "grep -iE 'out of memory|oom|killed process|segfault|general protection|rocepool|python3' | tail -30")


def mpi_node_check(mpi_bin: str, launch: list[str], ranks: int, ranks_per_node: int, nodes: int, env: dict,
                   cwd: str) -> dict:
    """Runs tools.bench_ior's MPI_COMM_TYPE_SHARED probe with the run's own
    mpiexec arguments (`launch`: everything before the program). IOR and
    mdtest shift their read-back by the ranks MPI says share node 0; if
    that is not ranks_per_node the shift reads the writer's own host (IO500
    rule 2). Returns {"ok", "nodes", "min", "max", "ranks": [[rank, host,
    local], ...], "why"}."""
    from tools.bench_ior import ensure_shared_check
    exe = ensure_shared_check(mpi_bin)
    cmd = [os.path.join(mpi_bin, "mpiexec"), *launch, "-n", str(ranks), exe]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300, env=env, cwd=cwd)
        out = r.stdout + r.stderr
    except subprocess.TimeoutExpired as exc:
        out = f"timed out: {exc}"
    res = {"ok": False, "ranks": []}
    for line in out.splitlines():
        m = re.match(r"RP_RANK (\d+) (\S+) (\d+)$", line.strip())
        if m:
            res["ranks"].append([int(m.group(1)), m.group(2), int(m.group(3))])
        m = re.match(r"RP_SHARED world=(\d+) nodes=(\d+) min=(\d+) max=(\d+)", line.strip())
        if m:
            res.update(world=int(m.group(1)), nodes=int(m.group(2)), min=int(m.group(3)), max=int(m.group(4)))
    res["ranks"].sort()
    if "nodes" not in res:
        res["why"] = f"the probe did not report: {out[-800:]}"
    elif (res["world"], res["nodes"], res["min"], res["max"]) != (ranks, nodes, ranks_per_node, ranks_per_node):
        res["why"] = (f"MPI groups the {res['world']} ranks into {res['nodes']} nodes of {res['min']}..{res['max']} "
                      f"ranks; the run places {nodes} x {ranks_per_node}. IOR/mdtest would shift the read-back "
                      f"by {res['min']} rank(s), not one node")
    else:
        res["ok"] = True
    return res


def mpi_steal_probe(mpi_bin: str, launch: list[str], ranks: int, env: dict, cwd: str, secs: float = 2.0) -> dict:
    """tools.bench_ior STEAL_PROBE_SRC under the run's own mpiexec arguments:
    what one request for work between two idle ranks costs (pfind's message
    pattern), on first contact and after. Milliseconds: first_avg / first_max
    over every pair, steady_avg / steady_max over `secs` of random pairs,
    and how many exchanges a rank did per second."""
    from tools.bench_ior import ensure_steal_probe
    try:
        exe = ensure_steal_probe(mpi_bin)
        r = subprocess.run([os.path.join(mpi_bin, "mpiexec"), *launch, "-n", str(ranks), exe, str(secs)],
                           capture_output=True, text=True, timeout=120 + 6 * secs, env=env, cwd=cwd)
        out = r.stdout + r.stderr
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError, OSError) as exc:
        return {"why": f"the probe did not run: {exc}"[:600]}
    rows = [m.groups() for m in re.finditer(r"RP_STEAL (\d+) ([\d.]+) ([\d.]+) (\d+) ([\d.]+) ([\d.]+)", out)]
    if len(rows) != ranks:
        return {"why": f"{len(rows)} of {ranks} ranks reported: {out[-600:]}"}
    tries = sum(int(x[3]) for x in rows)
    return {"ranks": ranks, "seconds": secs,
            "first_avg_ms": round(1e3 * sum(float(x[1]) for x in rows) / ranks, 4),
            "first_max_ms": round(1e3 * max(float(x[2]) for x in rows), 3),
            "steady_avg_ms": round(1e3 * sum(float(x[4]) * int(x[3]) for x in rows) / max(1, tries), 4),
            "steady_max_ms": round(1e3 * max(float(x[5]) for x in rows), 3),
            "exchanges_per_rank_s": round(tries / ranks / secs, 1)}


AGENT_DIR = "/run/rocepool-agent"  # --agent on: the node agent's socket and counters


def _file_line_until(path: str, p: subprocess.Popen, prefix: str, timeout: float) -> str:
    """the first line starting with `prefix` in the file p writes to (from
    `prefix` on: the server's stdout READY and the C library's stderr share
    the file, and a message written in two pieces once had the READY line in
    its middle -- "...them uREADY 10.99.1.3:19902ntil it" -- a start-up then
    misjudged as a 120 s hang), or what is there when the deadline passes or
    p exits first"""
    deadline = time.monotonic() + timeout
    pat = re.compile(re.escape(prefix) + r"(?=\s|$)")
    while True:
        try:
            with open(path, errors="replace") as f:
                text = f.read()
        except OSError:
            text = ""
        for line in text.splitlines():
            m = pat.search(line)
            if m:
                return line[m.start():]
        if p.poll() is not None:
            return text + f"[exited {p.returncode}]"
        if time.monotonic() > deadline:
            return text
        time.sleep(0.05)


def _readline_until(p: subprocess.Popen, prefix: str, timeout: float) -> str:
    """The first line starting with `prefix` from p's stdout (lines before it
    -- warnings, banners -- are skipped), or everything read if the deadline
    passes or the process exits first."""
    deadline = time.monotonic() + timeout
    seen = []
    while time.monotonic() < deadline:
        r, _, _ = select.select([p.stdout], [], [], max(0.0, deadline - time.monotonic()))
        if not r:
            break
        line = p.stdout.readline()
        if not line:
            break
        if line.startswith(prefix):
            return line
        seen.append(line)
    return "".join(seen) + ("" if p.poll() is None else f"[exited {p.returncode}]")


# ---------------------------------------------------------------- phase profiles
# Where a phase's CPU goes on real hosts (EFA's provider, the wait loop, the
# client, the servers), which no local emulator reproduces: perf, system-wide
# on node 0, for a window inside the phase. On by default for mdtest-hard-write
# on real hosts outside --valid runs -- roce_onsite's short run, before the
# scored one, which perf would disturb.
PERF_INSTALL = ("command -v perf >/dev/null 2>&1 || (apt-get install -y -q linux-tools-$(uname -r) linux-tools-common "
                "|| dnf -y -q install perf || yum -y -q install perf) >/dev/null 2>&1; command -v perf >/dev/null 2>&1 "
                "&& echo PERF_OK || echo PERF_MISSING")


def profile_phases(arg: str, real: bool, valid: bool) -> list[str]:
    if arg == "auto":
        return ["mdtest-hard-write"] if real and not valid else []
    return [p for p in (x.strip() for x in arg.split(",")) if p and p != "none"]


def parse_perf_report(text: str) -> dict:
    """`perf report --sort comm,dso,sym -g none --stdio` -> the top symbols,
    and the shares by process and by library"""
    rows = []
    for line in text.splitlines():
        m = re.match(r"\s*([0-9.]+)%\s+(\S+)\s+(\S+)\s+\[[^\]]*\]\s+(.+?)\s*$", line)
        if m:
            rows.append({"pct": float(m.group(1)), "comm": m.group(2), "dso": m.group(3), "sym": m.group(4)})
    by = lambda k: dict(sorted(((v, round(sum(r["pct"] for r in rows if r[k] == v), 2))
                                for v in {r[k] for r in rows}), key=lambda kv: -kv[1])[:20])
    return {"top": rows[:60], "by_comm": by("comm"), "by_dso": by("dso")}


class PhaseProfiler:
    def __init__(self, cluster, phases: list[str], work: str, stonewall: int):
        self.cluster, self.phases, self.work = cluster, phases, work
        self.delay = max(3, min(30, stonewall // 5))
        self.dur = max(5, min(20, stonewall // 2))
        self.threads, self.results = [], {}
        self.ok = False
        if phases:
            r = cluster.run(0, ["bash", "-c", PERF_INSTALL], capture_output=True, text=True, timeout=600)
            self.ok = "PERF_OK" in (r.stdout or "")
            if not self.ok:
                self.results = {p: {"error": "perf not available on node 0"} for p in phases}

    def phase_started(self, ph: str) -> None:
        if self.ok and ph in self.phases and ph not in self.results:
            self.results[ph] = {"pending": True}
            t = threading.Thread(target=self._record, args=(ph,), daemon=True)
            t.start()
            self.threads.append(t)

    def _record(self, ph: str) -> None:
        time.sleep(self.delay)
        data = f"/tmp/rocepool_profile_{ph}.data"
        script = (f"perf record -a -F 199 -o {data} -- sleep {self.dur} >/dev/null 2>&1; "
                  f"perf report -i {data} --stdio --no-children -g none --sort comm,dso,sym --percent-limit 0.2 "
                  f"2>/dev/null | grep -v '^#' | head -300; rm -f {data}")
        try:
            r = self.cluster.run(0, ["bash", "-c", script], capture_output=True, text=True, timeout=self.dur + 600)
            with open(os.path.join(self.work, f"profile_{ph}.txt"), "w") as f:
                f.write(r.stdout or "")
            self.results[ph] = dict(parse_perf_report(r.stdout or ""), node=0, window_s=self.dur,
                                    starts_s_into_phase=self.delay)
        except Exception as exc:  # noqa: BLE001 -- a profile never fails the run
            self.results[ph] = {"error": repr(exc)}

    def finish(self) -> dict:
        for t in self.threads:
            t.join(timeout=self.dur + 660)
        return self.results


def main() -> int:
    # SIGTERM (e.g. roce_onsite.py's timeout) -> SystemExit, so the finally
    # below still unmounts and stops everything on every host
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nodes", type=int, default=10, help="simulated cluster size (ignored with ROCEPOOL_CLUSTER)")
    ap.add_argument("--ranks-per-node", type=int, default=None,
                    help="MPI ranks per node (default: simulated 2; real min(cores, 32))")
    ap.add_argument("--mdts-per-node", type=int, default=None,
                    help="MDT servers per node (default: simulated 1; real: one per NUMA node, each pinned to it)")
    ap.add_argument("--osts-per-node", type=int, default=None, help="OST servers per node (default as above)")
    ap.add_argument("--direct-read", choices=["auto", "on", "off"], default="auto",
                    help="one-sided reads and lookups (client RDMA READs stripes and MDT entries, the server's "
                         "CPU idle): auto = the client probe tries the interception client both ways")
    ap.add_argument("--bind-ranks", choices=["auto", "numa", "core", "none"], default="auto",
                    help="MPI rank placement (hydra -bind-to): auto = numa on real hosts, none simulated")
    ap.add_argument("--client-threads", type=int, default=16, help="native client FUSE threads per node")
    ap.add_argument("--intercept-io-threads", type=int, default=16,
                    help="interception client: I/O threads per rank (stripe fan-out)")
    ap.add_argument("--client-eps", type=int, default=0,
                    help="interception client on OFI (EFA): endpoints per rank (ROCE_OFI_CLIENT_EPS) -- a request "
                         "holds one until its reply, so this is a rank's requests in flight; 0 = the transport's "
                         "default (2). tools/roce_onsite.py measures it against the EFA queue pairs")
    ap.add_argument("--attr-ttl", type=float, default=3.0)
    ap.add_argument("--stonewall", type=int, default=None, help="seconds per write phase (IO500 official: 300)")
    ap.add_argument("--rates-from", default=None,
                    help="a previous run's report (the on-site quick run): its ior-easy / ior-hard write speeds "
                         "size this run's data so each write phase lasts the stonewall")
    ap.add_argument("--mem-budget-gib", type=float, default=None,
                    help="bytes IOR may write in total (the store is in memory); default: 40%% of the "
                         "cluster's RAM")
    ap.add_argument("--md-easy-n", type=int, default=None, help="mdtest-easy files per rank (cap)")
    ap.add_argument("--md-hard-n", type=int, default=None, help="mdtest-hard files per rank (cap)")
    ap.add_argument("--agent", choices=["on", "off"], default="off",
                    help="interception client: a per-node agent sends the node's small-file writes to the MDTs "
                         "in batches (roce/native/rocepool_agent.c, MDT op 16)")
    ap.add_argument("--valid", action="store_true", help="official procedure: 300 s stonewall, no pauses")
    ap.add_argument("--profile", default="auto",
                    help="phases to profile with perf on node 0 (comma list, or none). auto: mdtest-hard-write on "
                         "real hosts, not in --valid runs")
    ap.add_argument("--phases", default=None,
                    help="comma-separated IO500 phases to run, the others skipped (run = FALSE): a targeted "
                         "measurement, e.g. ior-easy-write,ior-hard-write; never a valid score")
    ap.add_argument("--no-pause", action="store_true",
                    help="no pause-dir (as --valid) with any stonewall: counters are taken at the phase headers")
    ap.add_argument("--project", default="10x32c-100g",
                    help="hardware to project onto: a tools/io500_model.py profile, a JSON file, or 'auto' "
                         "(real clusters: the hosts' own cores / RAM / NIC speed)")
    ap.add_argument("--fuse-uring", choices=["auto", "on", "off"], default="auto",
                    help="the client's FUSE channel: classic /dev/fuse, FUSE over io_uring (Linux 6.14+, "
                         "fuse.enable_uring), or auto: a short probe run each way on these hosts, the faster "
                         "one is used for the real run (both results go in the report)")
    ap.add_argument("--client", choices=["auto", "fuse", "intercept"], default="auto",
                    help="how the ranks reach the pool: the native FUSE client mounted on every node, the "
                         "LD_PRELOAD interception library inside every rank (no mount, no kernel on the I/O "
                         "path: roce/native/rocepool_intercept.c), or auto: a short probe run of each (and of "
                         "both FUSE channels), the fastest is used for the real run")
    ap.add_argument("--ost-tier", default="auto",
                    help="the OSTs' capacity tier (roce/native/ost_tier.c): 'none' (objects in RAM only), a spec "
                         "for every OST ('file:PATH[:GIB]' with {n} = OST number, 'spdk:TRADDR'), or 'auto': real "
                         "hosts run tools/nvme_preflight.py and use the NVMe-backed file system it recommends "
                         "(and the drive's P2P memory when NIC, drive and kernel allow it); simulated: none")
    ap.add_argument("--slow-tier", choices=["drop", "keep"], default="drop",
                    help="real hosts: a host whose tier writes at < 1/8 of the fastest host's speed gets no OSTs "
                         "(drop, default) or keeps them (keep)")
    ap.add_argument("--ost-ram-cache-mib", type=int, default=None,
                    help="RAM cache per OST in front of the tier (default: real 20%% of the host's RAM per OST, "
                         "simulated 64 MiB)")
    ap.add_argument("--storage-nodes", default="all",
                    help="nodes that run the MDTs and OSTs, e.g. 4-5 (default all); with --client-nodes, a "
                         "disaggregated layout: storage-only nodes run no ranks, client-only nodes no servers")
    ap.add_argument("--client-nodes", default="all",
                    help="nodes that run the MPI ranks (and the client), e.g. 0-3 (default all). IO500's node "
                         "count (the 10-node list) is these")
    ap.add_argument("--report", default=os.path.join(ROOT, "io500_report.json"))
    args = ap.parse_args()
    # the servers, clients and test scenarios hold a socket per connection
    # and libfabric/verbs descriptors: a 1024-file soft limit (ssh's
    # default) ran out on site; raise it to the hard limit for us and our
    # children
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and (hard == resource.RLIM_INFINITY or soft < hard):
            resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 1 << 20) if hard != resource.RLIM_INFINITY else 1 << 20, hard))
    except (ValueError, OSError):
        pass
    if os.geteuid() != 0:
        print("needs root (FUSE mounts, namespaces)", file=sys.stderr)
        return 2

    cluster = Cluster.current(args.nodes)
    n = len(cluster.nodes)
    try:
        storage_nodes = parse_nodes(args.storage_nodes, n)
        client_nodes = parse_nodes(args.client_nodes, n)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    n_clients, n_storage = len(client_nodes), len(storage_nodes)
    layout = layout_name(storage_nodes, client_nodes, n)
    facts = node_facts(cluster) if cluster.real else []
    sfacts = [facts[i] for i in storage_nodes] if facts else []   # the storage nodes' (servers' sizing)
    cfacts = [facts[i] for i in client_nodes] if facts else []    # the client nodes' (ranks)
    if args.ranks_per_node is None:
        args.ranks_per_node = min([f["cores"] for f in cfacts] + [32]) if facts else 2
    # thread-per-core / NUMA: on real hosts one MDT and one OST per NUMA
    # node, each pinned to its node (cores + memory), ranks bound to NUMA
    numa_nodes = min([f.get("numa_nodes") or 1 for f in facts]) if facts else 1
    # storage-only hosts (no rank on any of them): their cores are the
    # servers' alone -- more MDTs and OSTs, the cores split between them
    dedicated = cluster.real and not set(storage_nodes) & set(client_nodes)
    per_storage = dedicated_server_count(sfacts, numa_nodes) if dedicated else (numa_nodes if cluster.real else 1)
    if args.mdts_per_node is None:
        args.mdts_per_node = per_storage
    if args.osts_per_node is None:
        args.osts_per_node = per_storage
    bind = args.bind_ranks if args.bind_ranks != "auto" else ("numa" if cluster.real else "none")
    ranks = n_clients * args.ranks_per_node
    stonewall = 300 if args.valid else (args.stonewall or (20 if not cluster.real else 60))
    # the store is in memory: IOR may write this much in total. Real hosts:
    # 40% of the cluster's RAM; the simulated cluster shares one host with 2N
    # clients' write buffers and the ranks, so 25% of it, and small write caps
    budget = args.mem_budget_gib or (0.4 if facts else 0.2) * (sum(f["mem_gib"] for f in facts) if facts
                                                                else _mem_limit_gib())
    easy_block = max(16, int(budget * 0.75 * 1024 / ranks) // 2 * 2)  # MiB per rank, a multiple of the 2m transfer
    only = [p.strip() for p in args.phases.split(",")] if args.phases else []
    # a run of ior-hard alone (--phases): ior-easy's share of the data is its own, so the phase lasts
    hard_share = 0.9 if only and not any(p.startswith("ior-easy") or p.startswith("ior-rnd") for p in only) else 0.2
    hard_segs = max(100, int(budget * hard_share * 2**30 / (ranks * 47008)))
    # simulated: every rank's files live in this one host's RAM too (mdtest-hard
    # keeps 3901 bytes per file inline on the MDTs)
    md_easy_n = args.md_easy_n or (1000000 if cluster.real else 8000)
    md_hard_n = args.md_hard_n or (1000000 if cluster.real else 8000)
    # mdtest stops at n files per rank: a write phase that creates them all
    # before the stonewall makes the run INVALID. The 6-node valid run
    # (40999521729) did: mdtest-easy-write created its 1 M files per rank at
    # 933 k/s over 192 ranks in 207 s. With the quick run's measured rates, n
    # covers the stonewall with a margin.
    md_rates = load_rates(args.rates_from)
    if cluster.real:   # no rate measured: what outlasts the stonewall at a rank's ceiling rate
        md_easy_n = max(md_easy_n, md_files_floor(stonewall)) if not md_rates.get("mdtest-easy-write") else md_easy_n
        md_hard_n = max(md_hard_n, md_files_floor(stonewall)) if not md_rates.get("mdtest-hard-write") else md_hard_n
    md_easy_n = args.md_easy_n or md_files_per_rank(md_rates.get("mdtest-easy-write"), stonewall, ranks, md_easy_n)
    md_hard_n = args.md_hard_n or md_files_per_rank(md_rates.get("mdtest-hard-write"), stonewall, ranks, md_hard_n)

    print(f"== {cluster.describe}", flush=True)
    if layout != f"{n}c":
        print(f"== layout {layout}: clients (MPI ranks) on nodes {client_nodes}, MDTs/OSTs on nodes {storage_nodes}"
              + (f", idle: {sorted(set(range(n)) - set(client_nodes) - set(storage_nodes))}"
                 if set(range(n)) - set(client_nodes) - set(storage_nodes) else ""), flush=True)
    print(f"== {ranks} MPI ranks, stonewall {stonewall}s, IOR data budget {budget:.1f} GiB "
          f"(ior-easy {easy_block} MiB/rank, ior-hard {hard_segs} segments/rank)", flush=True)
    mpi_bin = ensure_mpi()
    io500 = ensure_io500(mpi_bin)
    work = os.path.join(CACHE, "io500_run")
    # the previous run's outputs (the onsite quick run's, when this is the
    # official one) are kept next to it, one generation, for the results bundle
    subprocess.run(["rm", "-rf", work + "_prev"])
    if os.path.isdir(work):
        os.rename(work, work + "_prev")
    os.makedirs(os.path.join(work, "results"))
    report = {"benchmark": "IO500 (official app, github.com/IO500/io500)", "cluster": cluster.describe,
              "nodes": n, "ranks": ranks, "ranks_per_node": args.ranks_per_node,
              # IO500's node count is the client nodes'; the servers may be elsewhere
              "layout": layout, "client_nodes": client_nodes, "storage_nodes": storage_nodes,
              "dedicated_storage": dedicated, "mdts_per_node": args.mdts_per_node, "osts_per_node": args.osts_per_node,
              "mdts": n_storage * args.mdts_per_node, "osts": n_storage * args.osts_per_node, "stonewall_s": stonewall,
              "valid_procedure": args.valid, "cpu_cores_here": os.cpu_count(),
              "reference": {"WEKA_Afton_10node": WEKA_AFTON}, "io500_build": io500_build_info()}
    servers, fuse = [], []
    try:
        cluster.up()
        # simulated: every node's servers, clients and ranks share this host's
        # few cores -- small write caps, and an RPC timeout that outlasts a
        # scheduling stall of a thousand threads on two cores
        env = cluster.env() if cluster.real else cluster.env({"ROCEPOOL_DIRTY_CAP_MIB": os.environ.get("ROCEPOOL_DIRTY_CAP_MIB", "4"), "ROCE_BUFPOOL_MAX": os.environ.get("ROCE_BUFPOOL_MAX", "48"),
                                                              "ROCEPOOL_RPC_TIMEOUT_MS": "60000",
                                                              "ROCEPOOL_SCACHE_SLOTS": os.environ.get("ROCEPOOL_SCACHE_SLOTS", "8")})
        # MPI treats two hosts with the same name as one machine, and finds
        # ranks by host name; a one-host run has neither problem (and a host
        # whose own name resolves to 127.0.1.1 -- Ubuntu's default -- is fine)
        if cluster.real and n > 1:
            names = []
            for i in range(n):
                r = cluster.run(i, ["hostname"], env, capture_output=True, text=True, timeout=60)
                name = r.stdout.strip().splitlines()[-1].strip() if r.stdout.strip() else ""
                if r.returncode or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", name):
                    raise RuntimeError(f"could not get the hostname of node {i} ({cluster.nodes[i].ip}): "
                                       f"exit {r.returncode}, output {r.stdout[-300:]!r} {r.stderr[-300:]!r}")
                names.append(name)
            dup = sorted({h for h in names if names.count(h) > 1})
            if dup:
                raise RuntimeError(f"hosts share a hostname {dup} (cloned machines?): MPI would treat them as one "
                                   f"machine and fail to connect. Give every host its own hostname. All: {names}")
            report["name_resolution"] = cluster.ensure_names(names, env)
            fixed = {i: r["fixed"] for i, r in report["name_resolution"].items() if r.get("fixed")}
            if fixed:
                print(f"== fixed hostname resolution for MPI (/etc/hosts block) on nodes {fixed}", flush=True)
        # IO500's find compares file ctimes -- set by each MDT's host clock --
        # with a timestamp file on node 0: hosts whose clocks disagree by
        # more than a phase's length make it miss files. Measured, reported.
        if cluster.real and n > 1:
            offsets = {}
            for i in range(1, n):
                try:
                    t0 = time.time()
                    r = cluster.run(i, ["date", "+%s.%N"], env, capture_output=True, text=True, timeout=30)
                    t1 = time.time()
                    offsets[i] = round(float(r.stdout.strip().splitlines()[-1]) - (t0 + t1) / 2, 3)
                except (ValueError, IndexError, subprocess.SubprocessError, OSError):
                    pass
            report["clock_offsets_s"] = offsets
            off = {i: o for i, o in offsets.items() if abs(o) > 2}
            if off:
                print("== WARNING: host clocks differ from node 0's by " +
                      ", ".join(f"node {i}: {o:+.1f} s" for i, o in off.items()) +
                      " -- IO500's find compares times set on different hosts; enable NTP/chrony", flush=True)
        os.environ.update(ROCE_TRANSPORT_LIB=cluster.lib)
        py = sys.executable if not cluster.real else "python3"
        helper = os.path.join(ROOT, "tools", "crossover_node.py")
        snodes = [cluster.nodes[i] for i in storage_nodes]
        cnodes = [cluster.nodes[i] for i in client_nodes]
        for k in range(args.mdts_per_node):
            for node in snodes:
                servers.append({"kind": "mdt", "node": node.index, "addr": f"{node.ip}:{19901 + k}"})
        for k in range(args.osts_per_node):
            for node in snodes:
                servers.append({"kind": "ost", "node": node.index, "addr": f"{node.ip}:{19951 + k}"})
        # the capacity tier: what each node offers (tools/nvme_preflight.py)
        tier_env = {}  # node -> env for its OSTs
        report["ost_tier"] = {"mode": args.ost_tier, "nodes": {}}
        if args.ost_tier == "auto" and cluster.real:
            def _pf(node):
                return cluster.run(node.index, ["python3", os.path.join(ROOT, "tools", "nvme_preflight.py"), "--json",
                                                "--measure", "--osts-per-node", str(args.osts_per_node)], env,
                                   capture_output=True, text=True, timeout=400)
            with cf.ThreadPoolExecutor(min(32, n_storage)) as ex:
                pfs = list(ex.map(_pf, snodes))
            for node, r in zip(snodes, pfs):
                try:
                    pf = json.loads(r.stdout.strip().splitlines()[-1])
                except (ValueError, IndexError):
                    pf = {"error": (r.stdout + r.stderr)[-500:], "recommendation": {"tier": None, "p2pmem": None, "notes": []}}
                rec = pf["recommendation"]
                report["ost_tier"]["nodes"][node.index] = {"recommendation": rec, "kernel": pf.get("kernel"),
                                                           "nvme": [v["name"] for v in pf.get("nvme", [])],
                                                           "error": pf.get("error")}
                if rec.get("tier"):
                    if rec.get("tier_dir"):
                        cluster.run(node.index, ["mkdir", "-p", rec["tier_dir"]], env, net=False, timeout=60)
                    tier_env[node.index] = {"ROCEPOOL_OST_TIER": rec["tier"]}
                    if rec.get("log_dir"):   # raw tiers: the logs on the NVMe file system beside them
                        tier_env[node.index]["ROCEPOOL_LOG_DIR"] = rec["log_dir"]
                    if rec.get("p2pmem"):
                        tier_env[node.index]["ROCEPOOL_P2PMEM"] = rec["p2pmem"]
            # data is striped evenly over every OST: a host whose storage is
            # much slower than the others' holds every write back (on site: 33
            # MiB/s next to 1968, the cluster wrote at 0.5 GiB/s and read at
            # 0.17). Such hosts keep their MDTs and clients but no OSTs.
            speed = {i: (report["ost_tier"]["nodes"][i]["recommendation"].get("tier_write") or {}).get("mib_s")
                     for i in tier_env}
            known = {i: v for i, v in speed.items() if v}
            if args.slow_tier == "drop":
                slow = slow_tier_nodes(known)
                fast = max(known.values(), default=0)
                if slow:
                    servers[:] = [x for x in servers if not (x["kind"] == "ost" and x["node"] in slow)]
                    for i in slow:
                        del tier_env[i]
                    report["ost_tier"]["dropped_slow_nodes"] = {i: known[i] for i in slow}
                    report["osts"] = sum(1 for x in servers if x["kind"] == "ost")
                    print(f"== OSTs left out on node(s) {slow}: their storage writes at "
                          + ", ".join(f"{known[i]:.0f}" for i in slow) + f" MiB/s vs {fast:.0f} MiB/s on the fastest "
                          "(striped data would wait for them); their MDTs and clients stay", flush=True)
            with_tier = sorted(tier_env)
            print(f"== OST tier: NVMe-backed on nodes {with_tier or 'none'}"
                  + (f", P2P memory on {[i for i in with_tier if 'ROCEPOOL_P2PMEM' in tier_env[i]]}" if with_tier else ""),
                  flush=True)
        elif args.ost_tier not in ("auto", "none"):
            for node in snodes:
                tier_env[node.index] = {"ROCEPOOL_OST_TIER": args.ost_tier,
                                        # a tier on tmpfs (virtual drives) keeps its logs on a real drive
                                        **({"ROCEPOOL_LOG_DIR": os.environ["ROCEPOOL_LOG_DIR"]}
                                           if os.environ.get("ROCEPOOL_LOG_DIR") else {})}
        ram_mib = args.ost_ram_cache_mib
        if ram_mib is None:
            # 20% of the smallest host's RAM per OST, but never more than a
            # quarter of what that host has available now (other jobs, the
            # MDTs' pinned lookup tables, page cache in use) split over its OSTs
            ram_mib = 64 if not cluster.real else int(min(min(f["mem_gib"] * 0.2, f.get("mem_avail_gib", f["mem_gib"]) * 0.25)
                                                          for f in sfacts) * 1024 / args.osts_per_node)
        # the MDTs' inline budget per storage host: what it can spare after
        # its OSTs' RAM cache and, converged, its ranks (about 1 GiB each)
        host_inline_gib = (mdt_inline_gib(min(f["mem_gib"] for f in sfacts), ram_mib * args.osts_per_node / 1024,
                                          args.ranks_per_node * (0 if dedicated else 1.0))
                           if cluster.real and sfacts else 0.0)
        local_k: dict = {}
        for k, s in enumerate(x for x in servers if x["kind"] == "ost"):
            # {n}: every OST its own file, numbered across the cluster (the
            # simulated nodes share one file system); {l}: numbered on its
            # node (a node's raw tiers, /dev/rocepool-tier-<l>)
            lk = local_k[s["node"]] = local_k.get(s["node"], -1) + 1
            if s["node"] in tier_env:
                s["env"] = {k2: v.replace("{n}", str(k)).replace("{l}", str(lk))
                            for k2, v in tier_env[s["node"]].items() if k2 != "ROCEPOOL_LOG_DIR"}
                s["env"]["ROCEPOOL_OST_RAM_CACHE_MIB"] = str(ram_mib)
                s["tier"] = s["env"]["ROCEPOOL_OST_TIER"]
                if cluster.real:
                    remove_tier_files(cluster, s["node"], s["tier"], env)
            if int(os.environ.get("ROCEPOOL_EC_K") or 0) > 0:
                # this run creates the cluster: its OSTs start as whole members. An OST that
                # starts empty without this takes itself for a replacement (rocepool_servers.c)
                s.setdefault("env", {})["ROCEPOOL_OST_EC_FRESH"] = "1"
        # the data budget from what the OSTs can hold: striping spreads the
        # data evenly, so the smallest OST bounds it (tier: its size + RAM
        # cache; RAM only: its share of 40% of its host's RAM). A budget
        # that a 300 s write phase outruns makes the run INVALID -- said here,
        # with the OST that bounds it, rather than discovered at the end.
        if cluster.real and facts and args.mem_budget_gib is None:
            budget, low = capacity_budget(servers, facts, ram_mib, args.osts_per_node)
            # mdtest-hard's 3901-byte files beyond the MDTs' inline budget go
            # to the OSTs (a 4 KiB block each): room for them comes off the
            # IOR budget -- the first EFA run filled every tier with IOR data
            # and mdtest-hard's spilled files then failed ("close failed",
            # tiers at 93.8 of 94 GiB)
            rates = load_rates(args.rates_from)
            hard_kiops = rates.get("mdtest-hard-write") or 150.0
            files = min(hard_kiops * 1000 * stonewall * 1.3, md_hard_n * ranks)
            inline_gib = host_inline_gib * n_storage  # the MDTs' inline budgets, all storage hosts
            reserve = max(0.0, files * 4096 / 2**30 - inline_gib) * 1.25
            reserve = min(reserve, 0.5 * budget)
            budget -= reserve
            report["mdtest_hard_reserve_gib"] = round(reserve, 1)
            print(f"== OST room kept for mdtest-hard's files beyond the MDTs' inline budget: {reserve:.0f} GiB "
                  f"(~{files / 1e6:.1f} M files at {hard_kiops:.0f} kIOPS)", flush=True)
            easy_gib, hard_gib, why = split_budget(budget, stonewall, rates)
            easy_block = max(16, int(easy_gib * 1024 / ranks) // 2 * 2)
            hard_segs = max(100, int(hard_gib * 2**30 / (ranks * 47008)))
            report["capacity"] = {"budget_gib": round(budget, 1), "bounded_by": {"ost": low[1], "kind": low[2],
                                                                                   "gib": round(low[0], 1)},
                                  "ior_easy_gib": round(easy_block * ranks / 1024, 1),
                                  "ior_hard_gib": round(hard_gib, 1), "split": why}
            print(f"== IOR data split: {why}", flush=True)
            print(f"== IOR data budget {budget:.1f} GiB from the OSTs' capacity (smallest: {low[1]}, {low[2]}, "
                  f"{low[0]:.0f} GiB): ior-easy {easy_block} MiB/rank, ior-hard {hard_segs} segments/rank; a "
                  f"{stonewall} s ior-easy-write stays valid below {easy_block * ranks / 1024 / stonewall:.2f} GiB/s",
                  flush=True)
        # the MDTs' one-sided lookup table: room for every file of the run at
        # load <= 0.5 (256 B per slot; the simulation's RAM is this host's)
        n_mdt = n_storage * args.mdts_per_node
        want = 2 * (md_easy_n + md_hard_n) * ranks // max(1, n_mdt) + 65536
        slots = 1 << (want - 1).bit_length()
        slots = min(slots, 1 << 26) if cluster.real else min(slots, 1 << 16)
        for s in servers:
            if s["kind"] == "mdt":
                s.setdefault("env", {})["ROCEPOOL_MDT_SLOTS"] = str(slots)
        report["mdt_slots"] = slots
        report["durable"] = durable_logs(servers, tier_env, cluster, env)
        # Lustre-style commit: a file's create/unlink replied to before its
        # record is durable, the client keeping it until committed and
        # replaying it after an MDT restart; data (and so a written file's
        # close) still synced first. ROCEPOOL_MDT_ASYNC=0: every change synced.
        if report["durable"]["on"] and os.environ.get("ROCEPOOL_MDT_ASYNC", "1") != "0":
            env["ROCEPOOL_MDT_ASYNC"] = "1"
            report["durable"]["mdt_async"] = True
            # ... and a small file created with its bytes (mdtest-hard's
            # 3901) the same way: the client keeps the request, bytes
            # included. Such a file is durable at fsync / sync / exit and
            # within the client's half-second barrier, not at its close --
            # the regime the creates have had since the SC26 run, and the
            # one a file system with an asynchronous journal and client
            # replay gives small files. ROCEPOOL_MDT_ASYNC_DATA=0: a file's
            # bytes synced before the reply (the SC26 run's).
            data_too = os.environ.get("ROCEPOOL_MDT_ASYNC_DATA", "1") != "0"
            env["ROCEPOOL_MDT_ASYNC_DATA"] = "1" if data_too else "0"
            report["durable"]["mdt_async_data"] = data_too
            report["durable"]["mdt_commit"] = (
                "creates and unlinks" + (", and small files created with their bytes," if data_too else "")
                + " are acknowledged before their log record is durable; the client keeps each until the MDT reports it "
                "committed (a barrier twice a second, at fsync / sync and at exit) and replays it after an MDT restart"
                + ("" if data_too else "; a file's bytes are synced before their reply"))
            print("== MDT commit: Lustre-style (creates/unlinks"
                  + (" and small files with their bytes" if data_too else "")
                  + " replied first, kept by the clients until committed, replayed after a restart"
                  + ("" if data_too else "; data synced before its reply") + ")", flush=True)
        # stripe writes durable at fsync / close, not one by one: an OST
        # replies once the bytes are on its tier and the log record appended;
        # fsync, close and exit wait for a commit barrier on every OST written
        # (an OST restart in between fails them with EIO). IO500's rule asks
        # for exactly that point -- data persistent before the close is
        # acknowledged, inside the phase's time (the barrier is IOR's fsync /
        # close) -- and it is how the file systems on the list write (client
        # or server write-back, flushed at close). 2 x hpc6id.32xlarge
        # (gh-51437116082): ior-hard-write 4.70 / 5.13 -> 6.79 / 6.74 GiB/s.
        # ROCEPOOL_OST_ASYNC=0: every write synced before its reply, as the
        # accepted SC26 run did (configuration "untyped").
        # a large write's handler on a thread of its own, not on the endpoint's
        # (8 per OST: all of them standing at the drives was the ceiling of
        # ior-easy-write with more drives than 4); =0 is SC26's
        env.setdefault("ROCE_OFI_HANDLER_THREADS", os.environ.get("ROCE_OFI_HANDLER_THREADS") or "32")
        report["ofi_handler_threads"] = env["ROCE_OFI_HANDLER_THREADS"]
        if report["durable"]["on"] and os.environ.get("ROCEPOOL_OST_ASYNC", "1") != "0":
            env["ROCEPOOL_OST_ASYNC"] = "1"
            report["durable"]["ost_async"] = True
            report["durable"]["ost_commit"] = ("stripe writes are acknowledged once on the OST's tier and in its log, and "
                                               "made durable at fsync / close (a commit barrier on every OST written), "
                                               "inside the phase's measured time")
            print("== OST commit: stripe writes durable at fsync/close (a commit barrier per OST written)", flush=True)
        elif report["durable"]["on"]:
            env["ROCEPOOL_OST_ASYNC"] = "0"
            report["durable"]["ost_commit"] = "every stripe write synced before its reply (the SC26 run's)"
        # the MDTs' inline file bytes (mdtest-hard's 3901-byte files live in
        # the MDT): bounded, or millions of them outgrow the host -- 15% of
        # the smallest host's RAM over its MDTs; beyond it files go striped
        if cluster.real and facts:
            inl_mib = int(host_inline_gib * 1024 / max(1, args.mdts_per_node))
            for s in servers:
                if s["kind"] == "mdt":
                    s["env"]["ROCEPOOL_MDT_INLINE_BUDGET_MIB"] = str(inl_mib)
            report["mdt_inline_budget_mib"] = inl_mib
        if cluster.real and numa_nodes > 1:
            for kind in ("mdt", "ost"):
                for node in cluster.nodes:
                    mine = [x for x in servers if x["kind"] == kind and x["node"] == node.index]
                    for j, s in enumerate(mine):
                        s.setdefault("env", {})["ROCEPOOL_NUMA_NODE"] = str(j % numa_nodes)
                        s["numa_node"] = j % numa_nodes
            print(f"== NUMA: {numa_nodes} nodes per host; each MDT/OST pinned to one, ranks bound to NUMA", flush=True)
        report["numa_nodes_per_host"] = numa_nodes
        rails = assign_rails(servers, facts, numa_nodes, env.get("ROCE_OFI_RAILS"))
        report["rails_per_host"] = rails
        if rails > 1:
            print(f"== rails: {rails} EFA devices per host; clients spread their connections over them, each "
                  f"server serves on one ({'its NUMA node' + chr(39) + 's' if numa_nodes > 1 else 'in turn'})",
                  flush=True)
        # each server on a host pins its worker threads from its own core on
        # (every one counted from core 0: an MDT's and an OST's threads shared
        # the same cores) -- within its NUMA node's cores when it has one
        if cluster.real and facts and numa_nodes <= 1:
            for node in cluster.nodes:
                mine = [x for x in servers if x["node"] == node.index]
                cores = int((facts[node.index] if node.index < len(facts) else facts[0]).get("cores") or 0)
                for j, s in enumerate(mine):
                    if cores and len(mine) > 1:
                        s.setdefault("env", {})["ROCEPOOL_PIN_OFFSET"] = str(j * cores // len(mine))
        # dedicated storage hosts: each server's endpoints (one thread each;
        # the transport's default is one per 4 cores of the host, per
        # process) are its share of the host's cores, not a whole host's --
        # 6 servers x 12 threads on 48 vCPU would be 72 threads
        if dedicated and facts:
            for node in cluster.nodes:
                mine = [x for x in servers if x["node"] == node.index]
                cores = int(facts[node.index].get("cores") or 0)
                if cores and len(mine) > 2:
                    eps = max(2, cores // len(mine))
                    for s in mine:
                        s.setdefault("env", {}).setdefault("ROCE_OFI_SERVER_EPS", str(eps))
            report["server_endpoints"] = {s["addr"]: int(s["env"]["ROCE_OFI_SERVER_EPS"]) for s in servers
                                          if "ROCE_OFI_SERVER_EPS" in s.get("env", {})}
        # EFA queue pairs: every endpoint of every process on a host takes
        # one of its device's -- settled here, before a server starts
        qp = fit_queue_pairs(servers, facts, client_nodes, args.ranks_per_node, args.client_eps, rails)
        if qp:
            report["queue_pairs"] = qp
            for line in qp["lines"]:
                print(f"== queue pairs: {line}", flush=True)
            if not qp["fits"]:
                raise RuntimeError("EFA queue pairs: " + "; ".join(qp["lines"]) + " -- fewer ranks per node "
                                   "(--ranks-per-node) or fewer servers per host")
            if qp["client_eps"] != (args.client_eps or CLIENT_EPS_DEFAULT):
                args.client_eps = qp["client_eps"]
        # millions of files: the MDT's allocations (and EFA's registrations)
        # take more memory mappings than the default vm.max_map_count
        # (65530) allows -- malloc then fails with RAM free
        if cluster.real:
            for node in cluster.nodes:
                cluster.run(node.index, ["sh", "-c", "[ $(cat /proc/sys/vm/max_map_count) -ge 1048576 ] || "
                                                     "sysctl -qw vm.max_map_count=1048576 || true"], env, net=False,
                            capture_output=True, timeout=60)
        # every server's output goes to its own file (a pipe nobody drains
        # would block a chatty server, and the file is what a crash leaves)
        # ROCEPOOL_PAIRS=1: every server one of a pair (docs/CHECKPOINT_AND_REPLICATION.md).
        # Its standby runs on the next storage host (the same host when there is one),
        # with a log and a tier of its own; the clients know both. What it costs is in
        # the phases' rates and in repl_drain_s: how long after the last phase until
        # every standby has all its primary has (the copy is made behind the replies).
        standbys, sb_procs = [], []
        if os.environ.get("ROCEPOOL_PAIRS", "0") not in ("", "0"):
            order = [nd.index for nd in snodes]
            for s in servers:
                ip, port = s["addr"].rsplit(":", 1)
                node = order[(order.index(s["node"]) + 1) % len(order)]
                b = {"kind": s["kind"], "node": node, "addr": f"{cluster.nodes[node].ip}:{int(port) + 1000}", "of": s["addr"]}
                var, logvar = ("ROCEPOOL_MDT_REPLICAS", "ROCEPOOL_MDT_LOG") if s["kind"] == "mdt" else \
                              ("ROCEPOOL_OST_REPLICAS", "ROCEPOOL_OST_LOG")
                be = dict(s.get("env", {}))
                if logvar not in be:
                    raise RuntimeError(f"ROCEPOOL_PAIRS: {s['kind']} {s['addr']} has no log (a pair needs the servers' logs)")
                be[logvar] += ".standby"
                cluster.run(node, ["rm", "-f", be[logvar], be[logvar] + ".repl"], env, net=False, timeout=60)
                if "ROCEPOOL_OST_TIER" in be:
                    m = re.match(r"file:(.*):(\d+)$", be["ROCEPOOL_OST_TIER"])
                    if not m:
                        raise RuntimeError(f"ROCEPOOL_PAIRS: a standby for the tier {be['ROCEPOOL_OST_TIER']} is not set up here")
                    be["ROCEPOOL_OST_TIER"] = f"file:{m.group(1)}.standby:{m.group(2)}"
                    if cluster.real:
                        remove_tier_files(cluster, node, be["ROCEPOOL_OST_TIER"], env)
                be.update({var: s["addr"], "ROCEPOOL_REPL_ROLE": "standby"})
                s.setdefault("env", {}).update({var: b["addr"], "ROCEPOOL_REPL_ROLE": "primary"})
                b["env"] = be
                standbys.append(b)
            report["pairs"] = {"standbys": len(standbys)}
            print(f"== pairs: {len(standbys)} standbys, each on the storage host after its primary's", flush=True)
        for b in standbys:   # before the primaries: a primary finds its standby there
            b["log"] = os.path.join(work, f"{b['kind']}{b['node']}_{b['addr'].rsplit(':', 1)[1]}_standby.log")
            benv = dict(env, **b["env"])
            own = [k for k in b["env"] if not k.startswith("ROCEPOOL")]
            if own:
                force = [x for x in benv.get("ROCEPOOL_FORCE_ENV", "").split(",") if x]
                benv["ROCEPOOL_FORCE_ENV"] = ",".join(dict.fromkeys(force + own))
            sb_procs.append(cluster.popen(b["node"], [py, "-u", helper, f"{b['kind']}-native", b["addr"]], benv,
                                          stdin=subprocess.PIPE, stdout=open(b["log"], "w"), stderr=subprocess.STDOUT))
        for b, pr in zip(standbys, sb_procs):
            line = _file_line_until(b["log"], pr, "READY", 120)
            if not line.startswith("READY"):
                raise RuntimeError(f"standby {b['kind']} ({b['addr']}) did not start within 120 s: {line[-2000:]}")
        procs = []
        for s in servers:
            # one file per server: two servers sharing one (several per node)
            # overwrote each other's output -- READY lines lost, start-up
            # misjudged as a hang
            s["log"] = os.path.join(work, f"{s['kind']}{s['node']}_{s['addr'].rsplit(':', 1)[1]}.log")
            senv = dict(env, **s.get("env", {}))
            # what is set for this server goes to its host whatever its name:
            # the ssh launch forwards only ROCEPOOL_* and a few ROCE_*, and
            # dropped ROCE_OFI_SERVER_EPS (2+4, gh-46337858054: 12 endpoint
            # threads per server, 72 on 48 vCPU, where 8 were set)
            own = [k for k in s.get("env", {}) if not k.startswith("ROCEPOOL")]
            if own:
                force = [x for x in senv.get("ROCEPOOL_FORCE_ENV", "").split(",") if x]
                senv["ROCEPOOL_FORCE_ENV"] = ",".join(dict.fromkeys(force + own))
            sargv = [py, "-u", helper, f"{s['kind']}-native", s["addr"]]
            s["cmd"], s["cmd_env"] = cluster.nodes[s["node"]].wrap(sargv, env=senv), senv  # job/io500.sh
            procs.append(cluster.popen(s["node"], sargv, senv,
                                       stdin=subprocess.PIPE, stdout=open(s["log"], "w"), stderr=subprocess.STDOUT))
        for s, p in zip(servers, procs):
            line = _file_line_until(s["log"], p, "READY", 120)
            if not line.startswith("READY"):
                raise RuntimeError(f"{s['kind']} on node {s['node']} ({s['addr']}) did not start within 120 s: {line[-2000:]}")
        sb_of = {b["of"]: b["addr"] for b in standbys}
        both = lambda s: s["addr"] + ("|" + sb_of[s["addr"]] if s["addr"] in sb_of else "")  # noqa: E731
        mdts = ",".join(both(s) for s in servers if s["kind"] == "mdt")
        osts = ",".join(both(s) for s in servers if s["kind"] == "ost")
        print(f"== servers up: {len(servers)} ({mdts.count(',') + 1} MDT, {osts.count(',') + 1} OST)", flush=True)
        def mount_all(uring: bool, tag: str, direct: bool = True) -> None:
            for node in cnodes:
                cluster.run(node.index, ["mkdir", "-p", MNT], env, check=True)
                log = open(os.path.join(work, f"client{node.index}{tag}.log"), "w")
                fuse.append(cluster.popen(node.index, [cluster.fuse_client, "--mount", MNT, "--mdts", mdts,
                                                       "--osts", osts, "--attr-ttl", str(args.attr_ttl),
                                                       "--threads", str(args.client_threads),
                                                       "--uring", "1" if uring else "0"],
                                          dict(env, ROCEPOOL_DIRECT_READ="1" if direct else "0"),
                                          stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT))
            deadline = time.monotonic() + 60
            pending = set(client_nodes)
            while pending and time.monotonic() < deadline:
                for i in list(pending):
                    if cluster.run(i, ["mountpoint", "-q", MNT], env, net=False).returncode == 0:
                        pending.discard(i)
                time.sleep(0.3)
            if pending:
                raise RuntimeError(f"client did not mount on nodes {sorted(pending)}")
            print(f"== native client mounted on all {n_clients} client nodes at {MNT} (FUSE over io_uring {'on' if uring else 'off'})",
                  flush=True)

        def unmount_all() -> None:
            for i in range(n):
                try:
                    cluster.run(i, ["umount", "-l", MNT], net=False, capture_output=True, timeout=30)
                except Exception:  # noqa: BLE001
                    pass
            while fuse:
                p = fuse.pop()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()

        # The interception client: nothing to mount. Every MPI rank gets the
        # library through mpiexec -genv (hydra sets it in the ranks, not in
        # mpiexec itself) and serves paths under MNT itself. Shell commands
        # on the data (mkdir, rm -rf) must run under the library too.
        # mdtest's open(O_CREAT) + write + close as ONE MDT request
        # (create_write, ROCEPOOL_DEFER_CREATE): a file is seen by other
        # processes from its first write, at the latest its close -- which
        # is persisted before it returns (rules 2 and 6). Never O_EXCL,
        # O_TRUNC or O_APPEND opens (IOR's shared file). On by default
        # (ROCEPOOL_DEFER_CREATE=0 keeps the accepted SC26 run's
        # create-then-write). Alone (OST async off), 5 alternating local runs
        # each: mdtest-hard-write 1.88x (5 of 5 pairs higher), the other
        # phases within noise (find 0.94); the stat/read/delete drops seen
        # with OST async also on came from OST async.
        defer_create = os.environ.get("ROCEPOOL_DEFER_CREATE", "1")
        report["defer_create"] = defer_create == "1"
        # the node agent (--agent on): the ranks' create_writes go to it over
        # a UNIX socket at AGENT_DIR (a directory of each host's own; on a
        # simulated cluster a tmpfs in each node's mount namespace -- the
        # ranks share the host's network namespace there, so the abstract
        # namespace would be one for all nodes), and it sends what waits for
        # an MDT as one batch. A rank whose agent cannot answer sends its
        # request itself.
        agent_env = {}
        report["agent"] = args.agent == "on"
        if args.agent == "on":
            if cluster.real:
                agent_bin = os.path.join(os.path.dirname(cluster.intercept_lib), "rocepool-agent")
            else:
                from roce.native.build_lib import ensure_agent
                agent_bin = ensure_agent()
            agent_env = {"ROCEPOOL_AGENT": AGENT_DIR + "/agent.sock"}
            for node in cnodes:
                prep = f"mkdir -p {AGENT_DIR}" + ("" if cluster.real else
                                                  f" && {{ mountpoint -q {AGENT_DIR} || mount -t tmpfs -o size=1m "
                                                  f"rocepool-agent {AGENT_DIR}; }}")
                cluster.run(node.index, ["sh", "-c", prep], env, net=False, check=True, timeout=60)
                alog = os.path.join(work, f"agent{node.index}.log")
                p = cluster.popen(node.index, [agent_bin], dict(env, **agent_env,
                                                                ROCEPOOL_AGENT_STATS=AGENT_DIR + "/stats.json"),
                                  stdin=subprocess.DEVNULL, stdout=open(alog, "w"), stderr=subprocess.STDOUT)
                if _file_line_until(alog, p, "listening", 30).find("listening") < 0:
                    raise RuntimeError(f"agent on node {node.index} did not start: see {alog}")
            print(f"== node agents up on all {n_clients} client nodes ({agent_env['ROCEPOOL_AGENT']}): "
                  f"small-file writes to the MDTs in batches", flush=True)
        # find: entries listed without a type (ROCEPOOL_READDIR_DTYPE=unknown,
        # rocepool_intercept.c) make pfind check each as it reads it, from the
        # attributes the listing carried, instead of queueing a stat -- its
        # queue stays empty, so a rank asking for work gets half a directory
        # rather than a handful of stats. 2 x hpc6id.32xlarge, 64 ranks
        # (gh-50481251970): the ranks waited for work 67% of find's time.
        # ROCEPOOL_READDIR_DTYPE=real is the SC26 run's behaviour.
        dtype = os.environ.get("ROCEPOOL_READDIR_DTYPE", "unknown")
        report["readdir_dtype"] = dtype
        icp_env = {"LD_PRELOAD": cluster.intercept_lib, "ROCEPOOL_PREFIX": MNT, "ROCEPOOL_MDTS": mdts,
                   "ROCEPOOL_OSTS": osts, "ROCEPOOL_ATTR_TTL": str(args.attr_ttl),
                   "ROCEPOOL_DEFER_CREATE": defer_create, "ROCEPOOL_READDIR_DTYPE": dtype, **agent_env,
                   "ROCEPOOL_IO_THREADS": str(args.intercept_io_threads),
                   "ROCEPOOL_CLIENT_STATS": "1",   # each rank's wait counters (procstat reads them per phase)
                   **({"ROCE_OFI_CLIENT_EPS": str(args.client_eps)} if args.client_eps > 0 else {}),
                   **{k: env[k] for k in ("ROCEPOOL_DIRTY_CAP_MIB", "ROCEPOOL_RPC_TIMEOUT_MS", "ROCEPOOL_SCACHE_SLOTS",
                                           "ROCE_BUFPOOL_MAX", "ROCE_TRANSPORT_LIB", "ROCEPOOL_MDT_ASYNC",
                                           "ROCEPOOL_MDT_ASYNC_DATA",
                                           "ROCEPOOL_OST_ASYNC", "ROCEPOOL_WRITE_BATCH_KIB", "ROCEPOOL_WRITE_BATCH_LANES",
                                           "ROCEPOOL_STRIDE_RA_BATCH", "ROCE_OFI_CLIENT_LANES") if k in env}}
        icp_genv = [a for k, v in icp_env.items() for a in ("-genv", k, v)]

        bind_args = []
        if bind != "none":
            # hydra needs hwloc for -bind-to; use it only when this build has it
            if subprocess.run([os.path.join(mpi_bin, "mpiexec"), "-bind-to", bind, "-n", "1", "true"],
                              capture_output=True).returncode == 0:
                bind_args = ["-bind-to", bind]
            else:
                print(f"== mpiexec cannot -bind-to {bind} (no hwloc?): ranks unbound", flush=True)
        report["rank_binding"] = bind_args[1] if bind_args else "none"
        # waiting ranks yield their core every 10 polls (tools/bench_ior
        # MPICH_CONFIGURE): the servers on the same hosts need it
        report["mpi_polls_before_yield"] = env.get("MPIR_CVAR_POLLS_BEFORE_YIELD", "10")
        bind_args += ["-genv", "MPIR_CVAR_POLLS_BEFORE_YIELD", report["mpi_polls_before_yield"]]

        def client_up(mode: str, uring: bool, direct: bool, tag: str) -> list[str]:
            """brings the client up on every node; returns the extra mpiexec args"""
            if mode == "fuse":
                mount_all(uring, tag, direct)
                return []
            print(f"== interception client: ranks preload {os.path.basename(cluster.intercept_lib)}, "
                  f"paths under {MNT}, no mount, one-sided reads {'on' if direct else 'off'}", flush=True)
            return icp_genv + ["-genv", "ROCEPOOL_DIRECT_READ", "1" if direct else "0"]

        def client_down(mode: str) -> None:
            if mode == "fuse":
                unmount_all()

        def remove_tree(mode: str, path: str) -> None:
            if mode == "fuse":
                subprocess.run(["rm", "-rf", path], capture_output=True)
            else:
                cluster.run(0, ["python3", "-c", "import shutil, sys; shutil.rmtree(sys.argv[1], ignore_errors=True)",
                                path], dict(env, **icp_env), capture_output=True, timeout=600)

        def probe(mode: str, uring: bool, direct: bool) -> dict:
            """a short official run (no pauses, tiny stonewall): its score is
            the comparison; the data is removed afterwards"""
            tag = ("intercept" if mode == "intercept" else ("uring" if uring else "classic")) + ("" if direct else "_rpc")
            extra_mpi = client_up(mode, uring, direct, f"_probe_{tag}")
            pdir = os.path.join(work, f"probe_{tag}")
            os.makedirs(os.path.join(pdir, "results"))
            ini = os.path.join(pdir, "config.ini")
            write_ini(ini, datadir=os.path.join(MNT, "io500probe"), resdir=os.path.join(pdir, "results"),
                      pause_dir=None, stonewall=10, ior_easy_block_mib=max(16, easy_block // 8),
                      ior_hard_segments=max(50, hard_segs // 8), md_easy_n=max(200, md_easy_n // 20),
                      md_hard_n=max(200, md_hard_n // 20))
            hostfile, _, extra = cluster.mpi_files(pdir, args.ranks_per_node, client_nodes)
            cmd = [os.path.join(mpi_bin, "mpiexec"), *extra, *bind_args, *extra_mpi, "-f", hostfile, "-n", str(ranks), io500, ini]
            with open(os.path.join(pdir, "io500.out"), "w") as out:
                if os.environ.get("ROCEPOOL_TEST_PROBE_FAIL"):   # tests: every probe dies as on AWS (gh-46646451390)
                    out.write("[RESULT]       ior-easy-write       1.0 GiB/s : time 10.0 seconds [INVALID]\n"
                              "Bus error (core dumped)\nERROR probe killed for the test\n")
                    rc = 135
                else:
                    rc = subprocess.run(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=pdir, env=env,
                                        timeout=1800).returncode
            text = open(os.path.join(pdir, "io500.out")).read()
            phases, score = _parse_results(text)
            died = crash_lines(text) if rc else []
            crash = {"lines": died, "hosts": host_state(cluster, env)} if died and cluster.real else None  # before the cleanup
            remove_tree(mode, os.path.join(MNT, "io500probe"))
            client_down(mode)
            res = {"client": mode, "uring": uring if mode == "fuse" else None, "direct_read": direct,
                   "returncode": rc, "score": score, "phases": phases}
            if crash:
                res["crash"] = crash
            if rc:  # why: the run's own error lines, and the clients' (a failed probe must say so)
                bad = [x for x in text.splitlines() if re.search(r"ERROR|error|fail|Abort|chdir|No such", x)]
                errs = bad[:3] + bad[3:][-2:]  # the first (the cause, usually) and the last
                errs += died[:6]   # a process died: how (the hosts' state is in res["crash"])
                for node in cluster.nodes:
                    try:
                        with open(os.path.join(work, f"client{node.index}_probe_{tag}.log"), errors="replace") as f:
                            errs += [f"node {node.index}: {x}" for x in f.read().splitlines()
                                     if x.startswith("rocepool:")][-2:]
                    except OSError:
                        pass
                res["errors"] = errs
            return res

        uring = args.fuse_uring == "on"
        mode = "intercept" if args.client == "intercept" else "fuse"
        kernel_offers = False
        if args.fuse_uring == "auto" and args.client != "intercept":
            # the kernel offers FUSE over io_uring only with fuse.enable_uring=Y
            # (a module parameter, N by default): turn it on on every node
            # when it exists -- we are root -- then check it took
            offers = []
            for node in cluster.nodes:
                r = cluster.run(node.index, ["sh", "-c", "p=/sys/module/fuse/parameters/enable_uring; "
                                                           "[ -f $p ] && { echo Y > $p 2>/dev/null; cat $p; }"],
                                env, capture_output=True, text=True)
                offers.append(r.stdout.strip() == "Y")
            kernel_offers = all(offers)
        direct = args.direct_read != "off"
        candidates = []
        if args.client != "intercept":
            if args.fuse_uring == "auto":
                candidates += [("fuse", False, direct)] + ([("fuse", True, direct)] if kernel_offers else [])
            else:
                candidates.append(("fuse", uring, direct))
        if args.client != "fuse":
            # the one-sided path is probed on the interception client: on and off
            candidates += [("intercept", False, direct)] + ([("intercept", False, False)] if args.direct_read == "auto" else [])
        if len(candidates) > 1:
            def name_of(c):
                base = {"fuse": "FUSE over io_uring" if c[1] else "FUSE, classic /dev/fuse",
                        "intercept": "interception library"}[c[0]]
                return base + (", one-sided reads" if c[2] else ", RPC reads")
            names = {c: name_of(c) for c in candidates}
            print("== client probe: " + " vs ".join(names[c] for c in candidates), flush=True)
            results = [probe(*c) for c in candidates]
            for c, r in zip(candidates, results):
                print(f"   {names[c]:<42}: score {r['score'].get('score', 0):.3f} "
                      f"(bw {r['score'].get('bw_gib_s', 0):.3f} GiB/s, md {r['score'].get('md_kiops', 0):.2f} kIOPS)"
                      + ("" if r["returncode"] == 0 else f"  [exit {r['returncode']}]"), flush=True)
                for e in r.get("errors", [])[-3:]:
                    print(f"      {e[:240]}", flush=True)
            ok = [(c, r) for c, r in zip(candidates, results) if r["returncode"] == 0 and r["score"]]
            best = max(ok, key=lambda cr: cr[1]["score"]["score"])[0] if ok else candidates[0]
            fallback = None
            if not ok:
                # nothing measured: one-sided reads only where the NIC does RDMA
                # read in hardware. Elsewhere (i3en: libfabric emulates them with
                # the target's CPU) RPC reads -- 6 x i3en.12xlarge converged
                # (gh-46646451390) fell back to one-sided and lost 8-14% on every
                # read phase against SC26's RPC reads
                hw = hw_rdma_read(os.environ.get("ROCEPOOL_INSTANCE_TYPE")
                                  or next((f.get("instance_type") for f in facts if f.get("instance_type")), None))
                if args.direct_read == "auto" and not hw:
                    best = next((c for c in candidates if not c[2]), (best[0], best[1], False))
                fallback = {"hw_rdma_read": hw, "chosen_direct_read": best[2]}
                print("   WARNING: every probe run failed (errors above): the real run uses "
                      f"{'one-sided' if best[2] else 'RPC'} reads (hardware RDMA read: "
                      f"{'yes' if hw else 'unknown' if hw is None else 'no'}), and may fail the same way", flush=True)
            else:
                e_n, h_n, seen = md_n_from_probes([r for _, r in ok], stonewall, ranks, md_easy_n, md_hard_n)
                if (e_n, h_n) != (md_easy_n, md_hard_n) and not (args.md_easy_n or args.md_hard_n):
                    print(f"   mdtest n raised from the probes' rates ({', '.join(f'{k} {v:.0f} k/s' for k, v in seen.items())}): "
                          f"easy {md_easy_n} -> {e_n}, hard {md_hard_n} -> {h_n} files a rank", flush=True)
                    report["mdtest_n_from_probes"] = {"rates": seen, "easy": [md_easy_n, e_n], "hard": [md_hard_n, h_n]}
                    md_easy_n, md_hard_n = e_n, h_n
            mode, uring, direct = best
            fuse_results = [r for r in results if r["client"] == "fuse"]
            fuse_best = max((r for r in fuse_results if r["returncode"] == 0 and r["score"]),
                            key=lambda r: r["score"]["score"], default=None)
            report["fuse_channel_probe"] = {"results": fuse_results,
                                            "chosen": "io_uring" if (fuse_best and fuse_best["uring"]) else "classic"}
            if not kernel_offers and args.fuse_uring == "auto" and args.client != "intercept":
                report["fuse_channel_probe"]["reason"] = "kernel does not offer FUSE over io_uring"
            report["client_probe"] = {"results": results, "chosen": mode, "all_failed": not ok}
            if fallback:
                report["client_probe"]["fallback"] = fallback
            print(f"== chosen: {names[best]}", flush=True)
        elif args.client != "intercept" and args.fuse_uring == "auto":
            report["fuse_channel_probe"] = {"results": [], "chosen": "classic",
                                            "reason": "kernel does not offer FUSE over io_uring"}
        report["client"] = mode
        report["direct_read"] = direct
        report["fuse_channel"] = ("io_uring" if uring else "classic") if mode == "fuse" else "none"
        mpi_extra = client_up(mode, uring, direct, "")

        pause = None if args.valid or args.no_pause else os.path.join(work, "pause")
        if pause:
            os.makedirs(pause)
            for ph in PHASES:
                open(os.path.join(pause, ph), "w").close()
        ini = os.path.join(work, "config.ini")
        write_ini(ini, datadir=os.path.join(MNT, "io500data"), resdir=os.path.join(work, "results"),
                  pause_dir=pause, stonewall=stonewall, ior_easy_block_mib=easy_block,
                  ior_hard_segments=hard_segs, md_easy_n=md_easy_n, md_hard_n=md_hard_n,
                  phases=[p.strip() for p in args.phases.split(",")] if args.phases else None)
        hostfile, _, extra = cluster.mpi_files(work, args.ranks_per_node, client_nodes)
        cmd = [os.path.join(mpi_bin, "mpiexec"), *extra, *bind_args, *mpi_extra, "-f", hostfile, "-n", str(ranks), io500, ini]
        data_dirs = sorted({d for sv in servers for k in ("ROCEPOOL_OST_TIER", "ROCEPOOL_MDT_LOG", "ROCEPOOL_OST_LOG")
                            for d in [tier_dir((sv.get("env") or {}).get(k)) if k == "ROCEPOOL_OST_TIER"
                                      else os.path.dirname((sv.get("env") or {}).get(k) or "") or None] if d})
        try:
            job = archive_job(work, cluster, servers, cmd, env, mpi_bin, ini, data_dirs)
            report["hardware"] = job["hardware"]
            print(f"== job script + hardware record: {job['dir']}", flush=True)
        except Exception as exc:  # noqa: BLE001 -- a record, never the reason a run does not happen
            print(f"== WARNING job archive incomplete: {exc}", flush=True)
        nc = mpi_node_check(mpi_bin, [*extra, *bind_args, "-f", hostfile], ranks, args.ranks_per_node, n_clients,
                            env, work)
        report["mpi_node_check"] = {k: v for k, v in nc.items() if k != "ranks"}
        if "find" in (args.phases or "find") or not args.phases:
            # what a request for work costs between idle ranks with this MPI
            # and launch -- find's ranks ask each other all through the phase
            sp = mpi_steal_probe(mpi_bin, [*extra, *bind_args, "-f", hostfile], ranks, env, work)
            report["mpi_steal_probe"] = sp
            print("== MPI, one request for work between idle ranks: "
                  + (sp["why"] if "why" in sp else
                     f"first contact {sp['first_avg_ms']} ms (max {sp['first_max_ms']}), after that "
                     f"{sp['steady_avg_ms']} ms (max {sp['steady_max_ms']}), {sp['exchanges_per_rank_s']:.0f} "
                     f"exchanges per rank a second"), flush=True)
        if nc["ranks"]:
            os.makedirs(os.path.join(work, "job"), exist_ok=True)
            with open(os.path.join(work, "job", "rank_hosts.txt"), "w") as f:
                f.write("# rank host ranks-sharing-its-node (MPI_COMM_TYPE_SHARED), from the run's mpiexec\n")
                f.writelines(f"{r} {h} {loc}\n" for r, h, loc in nc["ranks"])
        if nc["ok"]:
            print(f"== MPI node grouping: {nc['nodes']} nodes x {nc['min']} ranks (IOR/mdtest read-back shift "
                  f"= one node)", flush=True)
        else:
            # a record, not a gate: ch3:sock (as in the accepted SC26 run)
            # groups one rank per node
            print(f"== MPI node grouping: {nc['why']}", flush=True)
        snap = Snapshotter(cluster, servers)
        if standbys:
            # no phase before every primary has its standby: a run without the copies being
            # made measures nothing about them (and waited 15 minutes for them at its end)
            t0, bad = time.monotonic(), {}
            while time.monotonic() - t0 < float(os.environ.get("ROCEPOOL_PAIRS_START_S", "120")):
                st = snap.take()["servers"]
                bad = {a: (v or {}).get("repl") or {"error": (v or {}).get("error", "no repl section")} for a, v in st.items()
                       if not ((v or {}).get("repl") or {}).get("in_sync")}
                if not bad:
                    break
                time.sleep(1)
            if bad:
                def _tail(path):
                    try:
                        return open(path, errors="replace").read()[-1500:]
                    except OSError as exc:
                        return str(exc)
                a0 = next(iter(bad))
                s0 = next(x for x in servers if x["addr"] == a0)
                b0 = next(b for b in standbys if b["of"] == a0)
                raise RuntimeError(f"pairs: {len(bad)} of {len(servers)} servers have no standby in sync "
                                   f"{time.monotonic() - t0:.0f} s after the start, e.g. {a0}: {json.dumps(bad[a0])}\n"
                                   f"-- its log ({s0.get('log')}):\n{_tail(s0.get('log', ''))}\n"
                                   f"-- its standby {b0['addr']} ({b0['log']}):\n{_tail(b0['log'])}")
            print(f"== pairs: every server had its standby in sync {time.monotonic() - t0:.1f} s after the start", flush=True)
        profiler = PhaseProfiler(cluster, profile_phases(args.profile, cluster.real, args.valid), work, stonewall)
        snaps = [("start", snap.take())]
        timeline = Timeline(snap, float(os.environ.get("ROCEPOOL_TIMELINE_S", "3") or 0))
        out_path = os.path.join(work, "io500.out")
        t0 = time.monotonic()
        with open(out_path, "w") as out:
            mpi = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=work, env=env)
        result_txt = os.path.join(work, "results", "result.txt")
        pos = 0
        started = False
        last_progress = time.monotonic()
        # a phase that shows no progress for this long is stuck (a dead
        # client leaves ranks in uninterruptible I/O): stop instead of
        # waiting forever. Valid write phases run 300 s by themselves.
        stall_s = max(1800, 6 * stonewall)
        while True:
            done = mpi.poll() is not None
            now = time.monotonic()
            if not started and not done and now - t0 > 300:
                mpi.kill()
                mpi.wait()
                raise RuntimeError("IO500 did not start in 300 s: MPI ranks could not start or reach each other "
                                   "(ssh between hosts, host name resolution, firewall on the MPI ports?). "
                                   f"Output: {open(out_path).read()[-1500:]}")
            if started and not done and now - last_progress > stall_s:
                mpi.terminate()
                try:
                    mpi.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    mpi.kill()
                    mpi.wait()
                raise RuntimeError(f"IO500 made no progress for {stall_s} s (last phase: {snaps[-1][0]}): stopped. "
                                   f"Client logs: {os.path.join(work, 'client*.log')}")
            # a server that died takes its data with it: every later phase
            # fails or hangs on it (on site: 20 more minutes of timeouts and
            # an empty find). Stop the run now; the report says which and why.
            lost = [s for s, p in zip(servers, procs) if p.poll() is not None]
            if lost and not done:
                print("== server died during the run: " + ", ".join(f"{s['kind']}@{s['addr']}" for s in lost)
                      + " -- stopping IO500", flush=True)
                mpi.terminate()
                try:
                    mpi.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    mpi.kill()
                    mpi.wait()
                break
            if os.path.exists(result_txt):
                with open(result_txt, "rb") as f:
                    f.seek(pos)
                    raw = f.read()
                # only whole lines: a line still being written is read next time
                if b"\n" in raw:
                    raw = raw[:raw.rindex(b"\n") + 1]
                    pos += len(raw)
                    last_progress = now
                else:
                    raw = b""
                chunk = raw.decode(errors="replace")
                for line in chunk.splitlines():
                    if line.startswith("; START"):
                        started = True
                    m = re.match(r"; Checking for pause file (.*)", line)
                    h = re.match(r"^\[([a-z0-9-]+)\]$", line.strip())
                    if m or (h and pause is None and h.group(1) in PHASES):
                        # pause mode: exact (rank 0 waits for us); valid mode: at
                        # the phase header, as close as an untouched run allows
                        ph = os.path.basename(m.group(1).strip()) if m else h.group(1)
                        started = True
                        timeline.phase = None
                        snaps.append((ph, snap.take()))
                        timeline.phase = ph
                        profiler.phase_started(ph)
                        print(f"   [{time.monotonic() - t0:7.1f}s] phase {ph}", flush=True)
                        if m:
                            try:
                                os.unlink(m.group(1).strip())
                            except OSError:
                                pass
            if done:
                break
            time.sleep(0.2)
        points = timeline.finish()
        snaps.append(("end", snap.take()))
        if standbys:
            # the copies are made behind the replies: until when is everything on both?
            t0, left, last = time.monotonic(), None, {}
            drain_s = float(os.environ.get("ROCEPOOL_PAIRS_DRAIN_S", "300"))
            while time.monotonic() - t0 < drain_s:
                last = snap.take().get("servers", {})
                rs = [(v or {}).get("repl") or {} for v in last.values()]
                left = sum(1 for r in rs if not (r.get("in_sync") and not r.get("queued") and not r.get("resyncing")
                                                 and not r.get("inflight")))
                if not left:
                    break
                time.sleep(0.5)
            rs = [(v or {}).get("repl") or {} for v in last.values()]
            report["pairs"].update(repl_drain_s=round(time.monotonic() - t0, 1), not_in_sync_at_end=left,
                                   overflows=sum(int(r.get("overflows") or 0) for r in rs),
                                   resyncs=sum(int(r.get("resyncs") or 0) for r in rs),
                                   shipped_gib=round(sum(int(r.get("bytes") or 0) for r in rs) / 2**30, 2))
            print(f"== pairs: every standby had everything {report['pairs']['repl_drain_s']} s after the last phase "
                  f"({report['pairs']['shipped_gib']} GiB shipped, {report['pairs']['overflows']} queue overflows, "
                  f"{report['pairs']['resyncs']} resyncs)" if not left else
                  f"== pairs: {left} servers still not in sync with their standby after {drain_s:.0f} s", flush=True)
        # a server still running but no longer answering (the first EFA run:
        # an MDT missing from the final snapshot, its clients told "EOF")
        try:
            answered = {a for a, v in snaps[-1][1].get("servers", {}).items() if isinstance(v, dict) and v.get("kind")}
        except Exception:  # noqa: BLE001
            answered = None
        if answered is not None:
            mute = [s["addr"] for s, p in zip(servers, procs) if p.poll() is None and s["addr"] not in answered]
            if mute:
                report["unresponsive_servers"] = mute
                print("== server(s) running but not answering at the end: " + ", ".join(mute), flush=True)
        text = open(out_path).read()
        phases, score = _parse_results(text)
        for ph, r in phases.items():
            ops = phase_ops(os.path.join(work, "results"), ph)
            if ops:
                r["ops"] = ops
        dead = [dict(s, exit=p.poll(), log_tail=open(s["log"], errors="replace").read()[-1500:])
                for s, p in zip(servers, procs) if p.poll() is not None]
        if dead:
            # why: a SIGKILL nobody sent is the kernel's OOM killer (with
            # a NUMA-bound process, one node running out can be enough) -- its lines
            # from that host's kernel log go into the report
            klog = {}
            for node in sorted({d["node"] for d in dead}):
                try:
                    r = cluster.run(node, ["sh", "-c", KERNEL_LOG_CMD], env, net=False, capture_output=True,
                                    text=True, timeout=60)
                    klog[node] = r.stdout.strip().splitlines()[-30:]
                except (subprocess.SubprocessError, OSError) as exc:
                    klog[node] = [f"could not read the kernel log: {exc}"]
            for d in dead:
                d["kernel_log"] = klog.get(d["node"], [])
            report["dead_servers"] = dead
            print(f"== {len(dead)} server(s) died during the run: " +
                  ", ".join(f"{d['kind']}@{d['addr']} exit {d['exit']}" for d in dead), flush=True)
            for node, lines in klog.items():
                oom = [x for x in lines if re.search(r"out of memory|oom-kill|killed process", x, re.I)]
                if oom:
                    print(f"   node {node} kernel log: {oom[-1][-300:]}", flush=True)
        # an OST far slower than the others (its drive, its host) holds every
        # striped write back and, queued long enough, times requests out
        lat = {}
        first, last = snaps[0][1]["servers"], snaps[-1][1]["servers"]
        for a, b in last.items():
            if b.get("kind") == "ost" and "error" not in b and "error" not in first.get(a, {"error": 1}):
                n_req = b["reqs"] - first[a]["reqs"]
                if n_req > 100:
                    lat[a] = (b["handler_wall_ns"] - first[a]["handler_wall_ns"]) / n_req / 1e6
        if len(lat) > 1:
            med = sorted(lat.values())[len(lat) // 2]
            slow = {a: v for a, v in lat.items() if v > 10 * max(med, 0.5)}
            report["ost_latency_ms"] = {a: round(v, 2) for a, v in lat.items()}
            if slow:
                print("== slow OST(s): " + ", ".join(f"{a} {v:.1f} ms/request" for a, v in slow.items())
                      + f" (median {med:.1f} ms): their storage bounds the run", flush=True)
        died = crash_lines(text)
        if died and cluster.real:
            report["crash"] = {"lines": died, "hosts": host_state(cluster, env)}
            print("== a process died: " + " | ".join(died[:4]), flush=True)
        report["validity"] = io500_validity(text, os.path.join(work, "results"), stonewall, report.get("capacity"))
        v = report["validity"]
        print(f"== IO500 says the result is {'VALID' if v['valid'] else 'INVALID'}"
              + (f"; find matched {v['find_found']} files" if v["find_found"] is not None else ""), flush=True)
        fr, ft = v.get("find_ranks"), (phases.get("find") or {}).get("time_s")
        if fr and ft:
            print(f"== find: {fr['ranks']} ranks checked {fr['checked_min']}..{fr['checked_max']} entries each "
                  f"(median {fr['checked_median']}), waited for work {fr['wait_s_total']:.1f} of "
                  f"{fr['ranks'] * ft:.1f} rank-seconds ({100 * fr['wait_s_total'] / (fr['ranks'] * ft):.0f}%), "
                  f"{fr['unknown_type']} entries listed without a type", flush=True)
        for r in v["unexpected"]:
            print(f"   invalid: {r}", flush=True)
        for d in v["diagnosis"]:
            print(f"   why: {d}", flush=True)
        report.update(returncode=mpi.returncode, phases=phases, unscored_phases=_parse_unscored(text), score=score,
                      wall_s=round(time.monotonic() - t0, 1),
                      io500_output_tail=text.splitlines()[-60:],
                      config={"paused_between_phases": pause is not None,
                              "ior_easy_block_mib_per_rank": easy_block, "ior_hard_segments_per_rank": hard_segs,
                              "mdtest_easy_n": md_easy_n, "mdtest_hard_n": md_hard_n,
                              "client_threads": args.client_threads, "attr_ttl_s": args.attr_ttl,
                              "client": mode, "intercept_io_threads": args.intercept_io_threads,
                              "client_eps": args.client_eps or None,
                              "ost_tier": args.ost_tier, "ost_ram_cache_mib": ram_mib},
                      servers=servers, snapshots=[{"phase": p, **s} for p, s in snaps],
                      timeline=points,
                      profiles=profiler.finish())
        # what the servers say they run with, against what they were given:
        # a setting dropped on its way to a host is a finding, not a silence
        mism = endpoint_mismatches(servers, [s for _, s in snaps])
        report["server_endpoints_check"] = {"ok": not mism, "mismatches": mism}
        if mism:
            print(f"== WARNING: {len(mism)} servers run with other endpoint counts than set: "
                  + ", ".join(f"{m['addr']} {m['running']} (set {m['set']})" for m in mism[:6]), flush=True)
        if args.agent == "on":
            ags = []
            for node in cnodes:
                r = cluster.run(node.index, ["cat", AGENT_DIR + "/stats.json"], env, net=False,
                                capture_output=True, text=True)
                try:
                    ags.append(json.loads(r.stdout))
                except ValueError:
                    ags.append(None)
            report["agent_stats"] = ags
            print("== agents: " + ", ".join(f"node {i}: {a['requests']} requests in {a['batches']} batches "
                                            f"(avg {a['avg_batch']}, max {a['max_batch']}, failed {a['failed']})"
                                            for i, a in zip(client_nodes, ags) if a), flush=True)
        from tools import io500_model
        if args.project == "auto":
            prof = auto_profile(facts, n, args) if facts else io500_model.load_profile("10x32c-100g")
        else:
            prof = io500_model.load_profile(args.project)
        report["node_facts"] = facts
        if cluster.real:   # huge pages and leftover processes after the run, beside those before it
            report["node_facts_end"] = [{k: f.get(k) for k in ("huge_pages", "leftover_procs")}
                                        for f in node_facts(cluster)]
        report["analysis"] = io500_model.analyze(report, prof)
        cw = report["client_wait"] = io500_model.client_waits(report)
        try:
            from tools.phase_breakdown import breakdown, lines
            report["phase_breakdown"] = breakdown(report)
            print("\n".join(["== where each IOR phase's time went"] + ["   " + x for x in lines(report["phase_breakdown"])]), flush=True)
        except Exception as exc:  # noqa: BLE001 -- the numbers it reads stay in the report
            report["phase_breakdown"] = {"error": repr(exc)}
        for ph, c in cw.items():
            k = c["small"] if c["small"]["requests"] >= c["bulk"]["requests"] else c["bulk"]
            print(f"== client wait, {ph}: {c['requests']} requests of {c['ranks']} ranks, {k['post_us']} us to post + "
                  f"{k['reply_us']} us to the reply ({c['server_us_per_request']} us of it inside the servers, "
                  f"{c['outside_servers_us_per_request']} us outside them); {c['wait_loops_per_request']} wait turns, "
                  f"{c['sleeps_per_request']} sleeps ({c['sleep_us_per_request']} us) a request; "
                  f"{round(100 * (c['share_of_rank_time_in_requests'] or 0))}% of the ranks' time in requests",
                  flush=True)
        try:
            sb = report["submission"] = submission_bundle(work, ini, report, servers, env)
            print(f"== submission bundle: {sb['tarball']} -- IO500 {sb['io500_version']}"
                  f"{'' if sb['io500_pristine'] else ' (NOT as released)'}, io500-verify "
                  f"{'OK (valid)' if sb['verify_ok'] else 'hashes OK, run invalid' if sb['verify_hashes_ok'] else 'FAILED: ' + sb['verify_tail'][-200:]}"
                  f", system-information.json {'made' if sb['system_information'] else 'not made (schema tools)'}",
                  flush=True)
        except Exception as exc:  # noqa: BLE001 -- the run's report matters more
            report["submission"] = {"error": f"{type(exc).__name__}: {exc}"}
            print(f"== submission bundle failed: {exc}", flush=True)
    finally:
        for i in range(n):
            try:
                cluster.run(i, ["umount", "-l", MNT], net=False, capture_output=True, timeout=30)
            except Exception:  # noqa: BLE001
                pass
        for p in fuse:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        cluster.down()
        # the OSTs' tier files hold this run's data only: removed with it (a
        # raw namespace -- file:/dev/... -- is left as it is). First how
        # fragmented the file system left them: durable OSTs write each
        # piece through, and ior-hard-read ran 27% slower than RAM-only
        # with each tier read ~1.8x as long -- the extent count says whether
        # the layout is why (filefrag, FIEMAP)
        frag = {}
        for s in servers:
            g = tier_files(s.get("tier"))
            if g and cluster.real and f"node{s['node']}" not in frag:
                try:
                    r = cluster.run(s["node"], ["sh", "-c", f"filefrag {g} 2>&1 | tail -4"], env, net=False,
                                    capture_output=True, text=True, timeout=180)
                    frag[f"node{s['node']}"] = (r.stdout or "").strip()[-600:]
                except (subprocess.SubprocessError, OSError) as exc:
                    frag[f"node{s['node']}"] = f"filefrag: {exc}"
        if frag:
            report["tier_fragmentation"] = frag
        for s in servers:
            if cluster.real:
                remove_tier_files(cluster, s["node"], s.get("tier"), env)
        with open(args.report, "w") as f:
            json.dump(report, f, indent=1)
    from tools import io500_model
    print(io500_model.render_text(report))
    print(f"report: {args.report}")
    return 0 if report.get("returncode") == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
