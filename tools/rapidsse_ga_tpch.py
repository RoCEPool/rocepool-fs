"""RapidsSE with its buffer pool in RoCEPool's global memory: TPC-H, all 22
queries, RapidsSE-RoCE's correctness harness, once with the region in this
host's shared memory (the baseline) and once per local cache size with the
region a mapped region of RoCEPool's global address library (rpga_map;
RapidsSE-RoCE branch ga-region, ROCEPOOL_GA_MAP_OSTS).

    sudo python3 tools/rapidsse_ga_tpch.py --rapidsse /path/to/RapidsSE-RoCE --sf 0.1   # simulated cluster
    python3 tools/aws_cluster.py run ... --command "python3 -u tools/rapidsse_ga_tpch.py --sf 100"   # real hosts

Node 0 runs RapidsSE (the data is generated on its local disk); the OSTs of
the other nodes (all nodes on a one-node cluster) hold the region's pages,
ROCEPOOL_OST_GA_MIB each. Per run: the harness's per-query times and
results, load time, the mapped region's counters (its last stats line in
RapidsSE's node.log), and whether every result file is byte-identical to
the baseline's. Writes rapidsse_ga_tpch.json and rapidsse_ga_tpch.md, and
rapidsse_ga_tpch_progress.json after every step (aws_cluster brings it back
every 150 s).
"""
from __future__ import annotations

import argparse
import filecmp
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools.cluster import Cluster  # noqa: E402
from tools.rocepool_mount import RocepoolMount  # noqa: E402

RAPIDSSE_ROCE_GIT = "https://github.com/RoCEPool/RapidsSE-RoCE.git"
MNT = "/mnt/rocepool_ga_tpch"
HARNESS = os.path.join("tests", "tpch_sf1_correctness", "scripts")


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def sh(argv, **kw):
    return subprocess.run(argv, check=True, **kw)


def mem_gib() -> int:
    with open("/proc/meminfo") as f:
        return int(next(l for l in f if l.startswith("MemTotal")).split()[1]) // (1 << 20)


# what RapidsSE-RoCE's aws/run_scale.sh installs on a fresh Ubuntu 24.04 host (its build:
# bison, flex, cpio for ANTLR's headers, uuid/ssl/zlib, Java for the JDBC shell; DuckDB for
# the reference answers) -- the list that passed its clean-container dry run
APT_PACKAGES = ("build-essential cmake git git-lfs pkg-config autoconf automake libtool bison flex libssl-dev "
                "zlib1g-dev uuid-dev openjdk-17-jre-headless python3 python3-pip curl util-linux bc unzip tar gzip "
                "xz-utils clang cpio file wget patch rsync perl m4 gawk procps python3-dev binutils").split()


def install_deps() -> None:
    """A real host (aws_cluster --command): the packages RapidsSE's build and the harness need."""
    if not shutil.which("apt-get"):
        return
    env = dict(os.environ, DEBIAN_FRONTEND="noninteractive")
    log("== installing RapidsSE's build and harness packages (apt)")
    subprocess.run(["apt-get", "update", "-qq"], env=env, stdout=subprocess.DEVNULL)
    r = subprocess.run(["apt-get", "install", "-y", "-qq", *APT_PACKAGES], env=env, capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError("apt-get install failed: " + (r.stdout + r.stderr)[-1500:])
    r = subprocess.run([sys.executable, "-m", "pip", "install", "--break-system-packages", "-q", "duckdb"],
                       capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError("pip install duckdb failed: " + (r.stdout + r.stderr)[-1500:])


def prepare_rapidsse(dest: str, ref: str, jobs: int) -> str:
    """RapidsSE-RoCE at `ref`, built the way its aws/run_scale.sh builds it."""
    if not os.path.isdir(os.path.join(dest, ".git")):
        log(f"== RapidsSE-RoCE: cloning {ref}")
        sh(["git", "clone", "-q", "--branch", ref, RAPIDSSE_ROCE_GIT, dest], env=dict(os.environ, GIT_LFS_SKIP_SMUDGE="1"))
    sh(["git", "-C", dest, "lfs", "install", "--local"], stdout=subprocess.DEVNULL)
    sh(["git", "-C", dest, "lfs", "pull", "--include=shell/**,thirdparty/**"])
    exe = os.path.join(dest, "bin", "rapidsse")
    if not os.access(exe, os.X_OK):
        log(f"== RapidsSE: building ({jobs} jobs)")
        with open(os.path.join(dest, "build.log"), "w") as out:
            r = subprocess.run(["make", "-j", str(jobs),
                                "CMAKE_ARGS=-DCMAKE_C_COMPILER=gcc -DCMAKE_CXX_COMPILER=g++ -DANTLR_BUILD_CPP_TESTS=OFF",
                                "CPPFLAGS=-std=c++17 -w -O2 -D__LINUX__", "CFLAGS=-w -O2"],
                               cwd=os.path.join(dest, "src"), stdout=out, stderr=subprocess.STDOUT)
        if r.returncode or not os.access(exe, os.X_OK):
            # the reason here, in this output (the build log stays on the host)
            text = open(os.path.join(dest, "build.log"), errors="replace").read()
            hits = [l for l in text.splitlines() if re.search(r"error:|\*\*\*|not found|No such file|CMake Error", l)]
            raise RuntimeError("RapidsSE build failed:\n" + "\n".join(hits[:25]) + "\n--- tail ---\n" + text[-2000:])
    if "ROCEPOOL_GA_MAP_OSTS" not in open(exe, "rb").read().decode("latin-1"):
        raise RuntimeError(f"{exe} has no ROCEPOOL_GA_MAP_OSTS switch: build RapidsSE-RoCE branch ga-region")
    sh(["make", "-s", "-C", os.path.join(dest, "dbgen"), "dbgen"], stdout=subprocess.DEVNULL)
    return dest


def generate(rse: str, sf: str, data: str, jobs: int) -> float:
    if os.path.exists(os.path.join(data, "lineitem.tbl")):
        return 0.0
    t0 = time.monotonic()
    chunks = os.path.join(data, "chunks")
    os.makedirs(chunks, exist_ok=True)
    n = max(1, min(jobs, int(float(sf) * 2) or 1))
    procs = [subprocess.Popen(["./dbgen", "-s", sf, "-f", "-q"] + (["-C", str(n), "-S", str(i)] if n > 1 else []),
                              cwd=os.path.join(rse, "dbgen"),
                              env=dict(os.environ, DSS_PATH=chunks, DSS_CONFIG=os.path.join(rse, "dbgen")))
             for i in range(1, n + 1)]
    for p in procs:
        if p.wait():
            raise RuntimeError("dbgen failed")
    for t in ("customer", "lineitem", "orders", "part", "partsupp", "supplier", "nation", "region"):
        parts = sorted(glob.glob(os.path.join(chunks, f"{t}.tbl*")), key=lambda f: int(f.rsplit(".", 1)[-1])
                       if f.rsplit(".", 1)[-1].isdigit() else 0)
        with open(os.path.join(data, f"{t}.tbl"), "wb") as out:
            for f in parts:
                with open(f, "rb") as src:
                    shutil.copyfileobj(src, out, 1 << 24)
                os.remove(f)
    return round(time.monotonic() - t0, 1)


def harness_run(cluster, base_env: dict, rse: str, data: str, sf: str, se_size_gib: int, parts: int, threads: int,
                reference: str, timeout: int, extra_env: dict, out_log: str) -> dict:
    """the harness on node 0 (on a simulated cluster: inside node 0's namespaces, where the OSTs' addresses are)"""
    env = dict(base_env, TPCH_SCALE=sf, TPCH_SE_SIZE=f"{se_size_gib}GB", TPCH_SE_PARTITIONS=str(parts),
               TPCH_SE_THREADS=str(threads), ROCEPOOL_GA_MAP_STATS_SEC="30", **extra_env)
    t0 = time.monotonic()
    cmd = (f"cd {os.path.join(rse, HARNESS)} && exec {sys.executable} -u run_all.py --data-dir {data} "
           f"--reference {reference} --timeout {timeout}")
    with open(out_log, "w") as out:
        r = cluster.run(0, ["bash", "-c", cmd], env, stdout=out, stderr=subprocess.STDOUT)
    text = open(out_log).read()
    m = re.search(r"^report: (\S+)", text, re.M)
    rep = os.path.join(rse, m.group(1)) if m else None
    res = {"rc": r.returncode, "wall_s": round(time.monotonic() - t0, 1), "report": rep, "queries": {}}
    # RapidsSE's load line (the "DuckDB load:" line above it is DuckDB's -- gh-46900772815 took that one)
    lm = re.search(r"^  load: ([\d.]+) s", text, re.M)
    res["load_s"] = float(lm.group(1)) if lm else None
    dm = re.search(r"DuckDB load: ([\d.]+) s", text)
    if dm:
        res["duckdb_load_s"] = float(dm.group(1))
    # DuckDB's own query times (the reference run records them in source.json) and RapidsSE's ratio to them
    try:
        src = json.load(open(os.path.join(rse, "tests", "tpch_sf1_correctness", "reference", "expected_results",
                                          "source.json")))
        dt = {k.lstrip("Qq").zfill(2): v for k, v in (src.get("times_ms") or {}).items()}
        if dt:
            res["duckdb_query_ms"] = dt
            res["duckdb_total_query_ms"] = round(sum(dt.values()))
    except (OSError, ValueError):
        pass
    if rep and os.path.exists(os.path.join(rep, "matrix.md")):
        res["matrix_md"] = open(os.path.join(rep, "matrix.md"), errors="replace").read()[-9000:]
    # the load by table and step, and every query's engine time and phases (run_rapidsse.py's run.json),
    # DuckDB's load by table (summary.json): every run brings them back, not only the totals
    try:
        rj = json.load(open(os.path.join(rep, "round1", "run.json")))
        res["load"] = rj.get("load")
        res["reloads"] = len(rj.get("reloads") or [])
        res["engine_ms"] = {q: d.get("engine_ms") for q, d in rj.get("queries", {}).items()}
        res["phases_ms"] = {q: d.get("phases_ms") for q, d in rj.get("queries", {}).items()}
        res["total_engine_ms"] = sum(v or 0 for v in res["engine_ms"].values())
        sj = json.load(open(os.path.join(rep, "summary.json")))
        res["duckdb_load_by_table_s"] = sj.get("duckdb_load_by_table_s") or {}
    except (OSError, ValueError, TypeError):
        pass
    pm = re.search(r"round 1: (\d+)/(\d+) PASS", text)
    res["pass"] = f"{pm.group(1)}/{pm.group(2)}" if pm else None
    for q, cls, ms in re.findall(r"^\s+Q(\d+) (\w+)\s+(\d+|-) ms", text, re.M):
        res["queries"][q] = {"class": cls, "ms": int(ms) if ms.isdigit() else None}
    res["total_query_ms"] = sum(v["ms"] or 0 for v in res["queries"].values())
    res["log_tail"] = text[-2500:]
    if rep:
        stats = []
        for nl in glob.glob(os.path.join(rep, "**", "node.log"), recursive=True):
            stats += [l for l in open(nl, errors="replace") if " stats {" in l and l.startswith("rpga_map")]
        if stats:
            res["ga_map"] = json.loads(stats[-1].split(" stats ", 1)[1])
        notes = []
        for nl in glob.glob(os.path.join(rep, "**", "node.log"), recursive=True):
            notes += [l.rstrip() for l in open(nl, errors="replace")
                      if re.search(r"rpga_|Region[: ]|FATAL|Segmentation|Abort|core dumped", l)]
        res["node_log_notes"] = notes[-30:]
        res["results_dir"] = os.path.join(rep, "round1", "results")
    return res


def identical(a: str | None, b: str | None) -> dict:
    if not a or not b or not os.path.isdir(a) or not os.path.isdir(b):
        return {"compared": 0}
    names = sorted(os.listdir(a))
    diff = [n for n in names if not os.path.exists(os.path.join(b, n)) or not filecmp.cmp(os.path.join(a, n),
                                                                                             os.path.join(b, n), False)]
    return {"compared": len(names), "differ": diff}


def write_report(rep: dict, path: str) -> None:
    with open(path + ".json", "w") as f:
        json.dump(rep, f, indent=2)
    lines = [f"# RapidsSE TPC-H SF{rep['sf']}: buffer pool in RoCEPool global memory", "",
             f"Region {rep['se_size_gib']} GiB; {rep['partitions']} partitions, {rep['threads']} threads; "
             f"{len(rep['ga_osts'].split(','))} OSTs hold the pages ({rep.get('ost_ga_mib')} MiB each); "
             f"reference {rep['reference']}.", "",
             "| Run | Local cache | Load s | 22 queries ms | Engine ms | vs baseline | vs DuckDB | Pass | Results vs baseline | "
             "Faults | Read MiB | Written MiB | Fault us avg |", "|---|---|---:|---:|---:|---:|---:|---|---|---:|---:|---:|---:|"]
    duck = next((r.get("duckdb_total_query_ms") for r in rep["runs"].values() if r.get("duckdb_total_query_ms")), None)
    dload = next((r.get("duckdb_load_s") for r in rep["runs"].values() if r.get("duckdb_load_s")), None)
    if duck or dload:
        lines.insert(4, f"DuckDB on node 0: load {dload} s, 22 queries {duck} ms.")
        lines.insert(5, "")
    base = rep["runs"].get("shm", {}).get("total_query_ms") or 0
    for name, r in rep["runs"].items():
        g = r.get("ga_map") or {}
        same = r.get("same_as_baseline") or {}
        sa = "-" if name == "shm" else (f"identical ({same.get('compared')})" if same.get("compared") and not
                                        same.get("differ") else f"differ: {', '.join(same.get('differ') or []) or '?'}")
        ratio = f"{r.get('total_query_ms', 0) / base:.2f}" if base and name != "shm" else "-"
        vd = f"{r.get('total_query_ms', 0) / duck:.2f}" if duck else "-"
        lines.append(f"| {name} | {r.get('cache', '-')} | {r.get('load_s')} | {r.get('total_query_ms')} | "
                     f"{r.get('total_engine_ms', '-')} | {ratio} | {vd} | "
                     f"{r.get('pass')} | {sa} | {g.get('faults', '-')} | {g.get('read_mib', '-')} | "
                     f"{g.get('written_mib', '-')} | {g.get('fault_us_avg', '-')} |")
    for name, r in rep["runs"].items():
        ld = r.get("load") or {}
        by = ld.get("by_table")
        if not by:
            continue
        duck = r.get("duckdb_load_by_table_s") or {}
        lines += ["", f"## Load of {name}, by table and step (seconds; indexes: {ld.get('indexes')})", "",
                  "| Table | Create table | Create index | Load | compactidx | Total | DuckDB | vs DuckDB |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for t, d in list(by.items()) + [("All", ld.get("by_kind") or {})]:
            dk = sum(duck.values()) if t == "All" else duck.get(t)
            vs = f"{d.get('total', 0) / dk:.1f}" if dk else "-"
            lines.append(f"| {t} | {d.get('create table', 0):.2f} | {d.get('create index', 0):.2f} | "
                         f"{d.get('load', 0):.2f} | {d.get('compactidx', 0):.2f} | {d.get('total', 0):.2f} | "
                         f"{dk if dk is not None else '-'} | {vs} |")
    with open(path + ".md", "w") as f:
        f.write("\n".join(lines) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rapidsse", default="auto", help="RapidsSE-RoCE tree with branch ga-region built "
                                                         "(auto: clone and build it under .bench_cache)")
    ap.add_argument("--ref", default="ga-region", help="RapidsSE-RoCE branch for --rapidsse auto")
    ap.add_argument("--sf", default="0.1")
    ap.add_argument("--nodes", type=int, default=3, help="simulated cluster size (ignored on real hosts)")
    ap.add_argument("--caches", default="100,50,25", help="local cache sizes, %% of the region")
    ap.add_argument("--se-size-gib", type=int, default=0, help="RapidsSE region (0: 75%% of node 0's RAM, "
                                                                 "at most 2 GiB on a simulated cluster)")
    ap.add_argument("--ost-ga-mib", type=int, default=0, help="global memory per OST (0: enough for the region)")
    ap.add_argument("--partitions", type=int, default=0)
    ap.add_argument("--threads", type=int, default=0)
    ap.add_argument("--reference", default="auto", help="duckdb, official, or auto (duckdb if installed)")
    ap.add_argument("--timeout", type=int, default=3600, help="per query, seconds")
    ap.add_argument("--skip-baseline", action="store_true")
    ap.add_argument("--load-indexes", default="before", choices=["before", "after", "none"],
                    help="where RapidsSE's indexes are made (the harness's TPCH_SE_LOAD_INDEXES)")
    ap.add_argument("--out", default=os.path.join(ROOT, "rapidsse_ga_tpch"))
    a = ap.parse_args()

    from tools.rapidsse_tpch import real_hosts_bootstrap
    peers = real_hosts_bootstrap()           # on aws_cluster --command hosts: the rocepool cluster file
    if peers or os.environ.get("ROCEPOOL_CLUSTER"):
        install_deps()
    cluster = Cluster.current(a.nodes)
    ncpu = os.cpu_count() or 2
    sim = not cluster.real
    se = a.se_size_gib or (2 if sim else max(1, mem_gib() * 3 // 4))
    parts = a.partitions or (2 if sim else max(1, ncpu // 2))
    threads = a.threads or (2 if sim else ncpu)
    reference = a.reference
    if reference == "auto":
        try:
            import duckdb  # noqa: F401
            reference = "duckdb"
        except ImportError:
            reference = "official"
    if reference == "official" and float(a.sf) != 1 and cluster.real:
        raise RuntimeError(f"no DuckDB here, and the official answers are SF1's: SF{a.sf} could not be checked")
    holders = list(range(1, len(cluster.nodes))) or [0]
    ga_mib = a.ost_ga_mib or (se * 1024 // len(holders) + 1024)
    rep = {"sf": a.sf, "load_indexes": a.load_indexes, "se_size_gib": se, "partitions": parts, "threads": threads, "reference": reference,
           "nodes": len(cluster.nodes), "real": cluster.real, "ost_ga_mib": ga_mib, "runs": {}}
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    progress = a.out + "_progress.json"

    def step(name, **kw):
        rep.setdefault("steps", []).append({"step": name, "at": time.strftime("%H:%M:%S"), **kw})
        with open(progress, "w") as f:
            json.dump(rep, f, indent=2)
        log(f"[step] {name} {json.dumps(kw)[:300]}")

    rse = a.rapidsse if a.rapidsse != "auto" else os.path.join(ROOT, ".bench_cache", "rapidsse-roce")
    rse = prepare_rapidsse(os.path.abspath(rse), a.ref, ncpu)
    step("rapidsse", tree=rse, commit=subprocess.run(["git", "-C", rse, "rev-parse", "--short=10", "HEAD"],
                                                     capture_output=True, text=True).stdout.strip())
    data = os.path.join("/nvmedata" if os.path.isdir("/nvmedata") else "/var/tmp", "rse_ga_tpch", f"sf{a.sf}")
    os.makedirs(data, exist_ok=True)
    step("dbgen", data=data, seconds=generate(rse, a.sf, data, ncpu))

    cluster.up()
    env = cluster.env()
    if sim:
        env["ROCEPOOL_RPC_TIMEOUT_MS"] = "60000"
    # the global address library RapidsSE loads, built for the cluster's transport (on real
    # hosts ROCEPOOL_BACKEND=ofi comes with the cluster's environment, not with this process's:
    # built without it, it was the in-process emulator and reached no OST -- gh-46876858671)
    os.environ.update({k: v for k, v in env.items() if k.startswith(("ROCEPOOL_BACKEND", "ROCE_", "FI_"))})
    if cluster.real and "ROCEPOOL_BACKEND" not in env:
        # the transport the servers run on (build.sh's choice, libroce_transport.so): an EFA
        # device means libfabric, anything else rdma-core verbs (Soft-RoCE included)
        efa = any(os.path.basename(os.path.realpath(os.path.join(d, "device", "driver"))) == "efa"
                  or os.path.basename(d).startswith("efa") for d in glob.glob("/sys/class/infiniband/*"))
        os.environ["ROCEPOOL_BACKEND"] = "ofi" if efa else "verbs"
    from roce.native.build_lib import ensure_kv_lib
    kv = ensure_kv_lib()[0]
    rp = RocepoolMount(cluster, env, a.out + "_work", MNT, "ram", ost_env={"ROCEPOOL_OST_GA_MIB": str(ga_mib)})
    try:
        rp.start()
        osts = rp.osts.split(",")
        ga_osts = ",".join(osts[i] for i in holders)
        rep["ga_osts"] = ga_osts
        step("rocepool", osts=rp.osts, ga_osts=ga_osts, ost_ga_mib=ga_mib, ga_lib=kv,
             backend=os.environ.get("ROCEPOOL_BACKEND", "softverbs"))
        # node 0 runs RapidsSE (this process is node 0 on real hosts; on a simulated
        # cluster the region's OSTs are reached over the simulated network all the same)
        ga_env = {k: env[k] for k in ("ROCE_TRANSPORT_LIB", "ROCEPOOL_BACKEND", "ROCE_PROVIDER", "FI_PROVIDER")
                  if k in env}
        ga_env["ROCEPOOL_KV_LIB"] = kv
        probe = ("import sys, ctypes; sys.path.insert(0, %r); from roce.ga import GlobalMemory\n"
                 "ga = GlobalMemory(%r.split(','))\n"
                 "addr = ga.alloc(1 << 30, name='rapidsse-ga-probe') + (1 << 30) - (1 << 20)\n"   # a whole chunk, as rpga_map allocates them
                 "buf = ctypes.create_string_buffer(b'x' * (1 << 20)); b = ga.register_host(ctypes.addressof(buf), 1 << 20)\n"
                 "b.write(addr, offset=0, length=1 << 20); ctypes.memset(buf, 0, 1 << 20); b.read(addr, offset=0, length=1 << 20)\n"
                 "assert buf.raw[:1 << 20] == b'x' * (1 << 20); ga.free(addr); print('GA PROBE OK', ga.stats())\n") % (ROOT, ga_osts)
        pr = cluster.run(0, [sys.executable, "-c", probe], dict(env, **ga_env), capture_output=True, text=True,
                         timeout=300)
        step("ga probe", rc=pr.returncode, out=(pr.stdout + pr.stderr)[-1500:])
        if pr.returncode or "GA PROBE OK" not in pr.stdout:
            raise RuntimeError("node 0 cannot use the OSTs' global memory: " + (pr.stdout + pr.stderr)[-1500:])
        runs = ([] if a.skip_baseline else [("shm", None)]) + [(f"ga{c}", int(c)) for c in a.caches.split(",") if c]
        for name, pct in runs:
            extra = dict(ga_env, TPCH_SE_LOAD_INDEXES=a.load_indexes)
            if pct is not None:
                extra.update(ROCEPOOL_GA_MAP_OSTS=ga_osts, ROCEPOOL_GA_MAP_CACHE_MIB=str(se * 1024 * pct // 100))
            step(f"run {name}", cache=f"{pct}%" if pct is not None else "all (shm)")
            # DuckDB's answers once: later runs over the same data set reuse them
            ref = "reuse" if reference == "duckdb" and rep["runs"] else reference
            r = harness_run(cluster, env, rse, data, a.sf, se, parts, threads, ref, a.timeout, extra,
                            f"{a.out}_{name}.log")
            r["cache"] = f"{pct}% ({se * 1024 * pct // 100} MiB)" if pct is not None else "shm"
            if name != "shm" and "shm" in rep["runs"]:
                r["same_as_baseline"] = identical(rep["runs"]["shm"].get("results_dir"), r.get("results_dir"))
            rep["runs"][name] = r
            step(f"done {name}", load_s=r.get("load_s"), total_query_ms=r.get("total_query_ms"), passed=r.get("pass"),
                 same=r.get("same_as_baseline"), ga_map=r.get("ga_map"))
    finally:
        # the harness writes its reference answers and a report index into the tree: put them back
        subprocess.run(["git", "-C", rse, "checkout", "--", os.path.join("tests", "tpch_sf1_correctness", "reference"),
                        os.path.join("tests", "tpch_sf1_correctness", "reports", "LATEST.json"),
                        os.path.join("tests", "tpch_sf1_correctness", "reports", "LATEST.md"), "dbgen/dbgen"],
                       capture_output=True)
        write_report(rep, a.out)
        rp.stop()
        cluster.down()
    log(open(a.out + ".md").read())
    ok = all(r.get("rc") is not None and r.get("pass") for r in rep["runs"].values())
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
