"""The DuckDB Scales / Athena test's shape on rocepond: one wide fact table
(TPC-DS catalog_sales' 34 columns, synthetic rows) as Parquet files on
rocepool, and one aggregation over it --

    SELECT cs_warehouse_sk, count(*), sum(cs_quantity), sum(cs_net_profit)
    FROM catalog_sales GROUP BY 1 ORDER BY 4

distributed (a DuckDB task per file on the nodes, then a merge), against one
DuckDB over the same files on rocepool, and one DuckDB with every core over
the same rows on the local disk.

    sudo python3 tools/rocepond_scan_agg.py --nodes 2 --files 16 --rows-per-file 900000
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import rocepond  # noqa: E402
from tools.cluster import Cluster  # noqa: E402
from tools.rapidsse_tpch import ensure_duckdb  # noqa: E402
from tools.rocepond_cluster import process_executor  # noqa: E402
from tools.rocepool_mount import RocepoolMount  # noqa: E402

MNT = "/mnt/rocepool_rocepond"
INT_COLS = [("cs_sold_date_sk", 1823, 2450815), ("cs_sold_time_sk", 86400, 0), ("cs_ship_date_sk", 1913, 2450817),
            ("cs_bill_customer_sk", 30000000, 1), ("cs_bill_cdemo_sk", 1920800, 1), ("cs_bill_hdemo_sk", 7200, 1),
            ("cs_bill_addr_sk", 15000000, 1), ("cs_ship_customer_sk", 30000000, 1), ("cs_ship_cdemo_sk", 1920800, 1),
            ("cs_ship_hdemo_sk", 7200, 1), ("cs_ship_addr_sk", 15000000, 1), ("cs_call_center_sk", 48, 1),
            ("cs_catalog_page_sk", 36000, 1), ("cs_ship_mode_sk", 20, 1), ("cs_warehouse_sk", 22, 1),
            ("cs_item_sk", 360000, 1), ("cs_promo_sk", 1800, 1)]
DEC_COLS = ["cs_wholesale_cost", "cs_list_price", "cs_sales_price", "cs_ext_discount_amt", "cs_ext_sales_price",
            "cs_ext_wholesale_cost", "cs_ext_list_price", "cs_ext_tax", "cs_coupon_amt", "cs_ext_ship_cost",
            "cs_net_paid", "cs_net_paid_inc_tax", "cs_net_paid_inc_ship", "cs_net_paid_inc_ship_tax"]
QUERY_PART = ("SELECT cs_warehouse_sk, count(*) AS n, sum(cs_quantity) AS q, sum(cs_net_profit) AS p "
              "FROM {0} GROUP BY cs_warehouse_sk")
QUERY_MERGE = ("SELECT cs_warehouse_sk, sum(n)::BIGINT, sum(q)::BIGINT, sum(p) FROM {0} "
               "GROUP BY cs_warehouse_sk ORDER BY 4, 1")
QUERY_WHOLE = ("SELECT cs_warehouse_sk, count(*), sum(cs_quantity)::BIGINT, sum(cs_net_profit) FROM {0} "
               "GROUP BY cs_warehouse_sk ORDER BY 4, 1")


def gen_sql(rows: int) -> str:
    """rows i of split k: every column a hash of (i, column), so any engine
    generating the same range has the same rows"""
    cols = [f"CASE WHEN hash(i, {c}) % 200 = 0 THEN NULL ELSE ({base} + hash(i, {c + 100}) % {mod})::INTEGER END AS {name}"
            for c, (name, mod, base) in enumerate(INT_COLS)]
    cols.append("(i / 10)::BIGINT AS cs_order_number")
    cols.append("(1 + hash(i, 300) % 100)::INTEGER AS cs_quantity")
    cols += [f"((hash(i, {400 + c}) % 2000000) / 100.0)::DECIMAL(7,2) AS {name}" for c, name in enumerate(DEC_COLS)]
    cols.append("(((hash(i, 500) % 2000000)::BIGINT - 1000000) / 100.0)::DECIMAL(7,2) AS cs_net_profit")
    return "SELECT " + ", ".join(cols) + f" FROM range({{split}} * {rows}, ({{split}} + 1) * {rows}) t(i)"


def cpu_by_process() -> dict:
    """CPU seconds so far (user + system) of every process on this host, by
    name: which layer a query's CPU went to (DuckDB, the FUSE client, the
    servers, the scheduler)"""
    out: dict = {}
    for p in glob.glob("/proc/[0-9]*/stat"):
        try:
            with open(p) as f:
                t = f.read()
            comm, rest = t[t.index("(") + 1:t.rindex(")")], t[t.rindex(")") + 2:].split()
            comm = "kworker" if comm.startswith("kworker") else comm
            out[comm] = out.get(comm, 0.0) + (int(rest[11]) + int(rest[12])) / os.sysconf("SC_CLK_TCK")
        except (OSError, ValueError):
            pass
    return out


def log(msg: str) -> None:
    print(msg, flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duckdb", default="auto")
    ap.add_argument("--nodes", type=int, default=2)
    ap.add_argument("--files", type=int, default=16)
    ap.add_argument("--rows-per-file", type=int, default=900000)
    ap.add_argument("--loops", type=int, default=5)
    ap.add_argument("--slots", type=int, default=0)
    ap.add_argument("--tasks", default="file", choices=("file", "worker"),
                    help="the scan's tasks: one per file, or one per worker (the files coalesced)")
    ap.add_argument("--slots-sweep", default="", help="worker processes per node, several: 1,2,4 (one result each)")
    ap.add_argument("--setting", action="append", default=[], help="a DuckDB SET statement for every worker")
    ap.add_argument("--local-dir", default="/home/claude/work/pond/local")
    ap.add_argument("--workdir", default=os.path.join(ROOT, "rocepond_scan_work"))
    ap.add_argument("--report", default=os.path.join(ROOT, "rocepond_scan_report.json"))
    args = ap.parse_args()
    duck = ensure_duckdb(args.duckdb)
    cluster = Cluster.current(args.nodes)
    n, cores = len(cluster.nodes), os.cpu_count() or 2
    threads = max(1, cores // (1 if cluster.real else n))
    slots = args.slots or threads
    rep = {"tasks": args.tasks, "settings": args.setting, "nodes": n, "files": args.files, "rows": args.files * args.rows_per_file, "slots_per_node": slots, "cores": cores}
    os.makedirs(args.workdir, exist_ok=True)
    cluster.up()
    env = cluster.env()
    if not cluster.real:
        env.update({"ROCEPOOL_RPC_TIMEOUT_MS": "60000"})
    env["PYTHONPATH"] = ROOT
    rp, ex = RocepoolMount(cluster, env, args.workdir, MNT, "ram"), None
    try:
        rp.start()
        sweep = [int(x) for x in args.slots_sweep.split(",") if x.strip()] or [slots]
        ex = process_executor(cluster, env, sweep[0], 1, duck, settings=args.setting)
        sp = rocepond.Session(ex, f"{MNT}/rocepond")
        t0 = time.monotonic()
        cs = sp.generate("catalog_sales", gen_sql(args.rows_per_file), args.files)
        gen_s = time.monotonic() - t0
        r = cluster.run(0, ["sh", "-c", f"du -sb {MNT}/rocepond/data | cut -f1"], env, net=False, capture_output=True, text=True)
        rep["parquet_bytes"] = int((r.stdout or "0").strip() or 0)
        rep["generate_s"] = round(gen_s, 1)
        log(f"== {rep['rows']:,} rows, {args.files} Parquet files, {rep['parquet_bytes'] / 2**30:.2f} GiB on rocepool ({gen_s:.1f} s)")

        rows = ref = None
        rep["sweep"] = []
        for k, sl in enumerate(sweep):
            if k:  # the same data and mount, another number of workers
                ex.close()
                ex = process_executor(cluster, env, sl, 1, duck, settings=args.setting)
                sp.ex = ex
            src = cs.coalesce(sl * n) if args.tasks == "worker" else cs
            keep, orig = [], sp._run

            def run(stage, tasks, orig=orig, keep=keep):
                res = orig(stage, tasks)
                keep.append((stage, res))
                return res
            sp._run = run
            sp.sql(QUERY_MERGE, sp.partition_sql(QUERY_PART, src))  # warm: the first run of a worker set is not timed
            sp.drop_tmp()
            dist, single, scan_s, tasks = [], [], [], []
            c0 = cpu_by_process()
            for _ in range(args.loops):
                keep.clear()
                t0 = time.monotonic()
                part = sp.partition_sql(QUERY_PART, src)
                t1 = time.monotonic()
                rows = sp.sql(QUERY_MERGE, part)
                dist.append(time.monotonic() - t0)
                scan_s.append(t1 - t0)
                tasks = keep[0][1]
                sp.drop_tmp()
            c1 = cpu_by_process()
            for _ in range(args.loops):
                t0 = time.monotonic()
                ref = sp.sql(QUERY_WHOLE, cs)
                single.append(time.monotonic() - t0)
            c2 = cpu_by_process()
            sp._run = orig
            diff = lambda a, b: {k: round((b[k] - a.get(k, 0)) / args.loops, 3) for k in b
                                 if b[k] - a.get(k, 0) >= 0.02 * args.loops}
            tw, td = [t["wall_s"] for t in tasks], [t["duck_s"] for t in tasks]
            entry = {"workers": sl * n, "slots_per_node": sl, "distributed_s": dist, "scan_stage_s": scan_s,
                     "single_on_rocepool_s": single, "answers_match": rows == ref,
                     # of the last distributed run's scan stage: what each task took on its worker
                     "task_wall_s": {"median": statistics.median(tw), "max": max(tw), "sum": round(sum(tw), 3)},
                     "task_duckdb_s": {"median": statistics.median(td), "sum": round(sum(td), 3)},
                     # worker-seconds busy over worker-seconds available in the scan stage
                     "worker_busy_share": round(sum(tw) / (sl * n * scan_s[-1]), 3),
                     "cpu_s_per_query_distributed": diff(c0, c1), "cpu_s_per_query_single": diff(c1, c2)}
            rep["sweep"].append(entry)
            log(f"== {sl * n:3d} workers ({n} nodes x {sl}): distributed {statistics.median(dist):.2f} s "
                f"(scan stage {statistics.median(scan_s):.2f}; a task {entry['task_wall_s']['median'] * 1000:.0f} ms, "
                f"DuckDB {entry['task_duckdb_s']['median'] * 1000:.0f} ms; workers busy {entry['worker_busy_share']:.0%}) | "
                f"one DuckDB on rocepool {statistics.median(single):.2f} s | answers match {rows == ref}")
        rep["distributed_s"], rep["single_on_rocepool_s"] = rep["sweep"][-1]["distributed_s"], rep["sweep"][-1]["single_on_rocepool_s"]
        rep["answers_match"] = all(e["answers_match"] for e in rep["sweep"])
        rep["answer"] = rows

        # the same rows on the local disk, one DuckDB with every core
        os.makedirs(args.local_dir, exist_ok=True)
        gsql = gen_sql(args.rows_per_file)
        t0 = time.monotonic()
        for k in range(args.files):
            f = f"{args.local_dir}/part-{k:05d}.parquet"
            if not os.path.exists(f):
                subprocess.run([duck, "-c", f"SET threads={cores}; COPY ({gsql.format(split=k, nsplits=args.files)}) TO '{f}' (FORMAT PARQUET, COMPRESSION zstd)"], check=True)
        rep["local_generate_s"] = round(time.monotonic() - t0, 1)
        from rocepond.duck import Duck
        eng = Duck(duck, cores)
        local, lrows = [], None
        q = QUERY_WHOLE.format(f"read_parquet('{args.local_dir}/part-*.parquet')")
        for _ in range(args.loops):
            t0 = time.monotonic()
            lrows = eng.run(q)[1]
            local.append(time.monotonic() - t0)
        rep["local_all_cores_s"] = local
        eng1, one = Duck(duck, 1), []
        for _ in range(args.loops):
            t0 = time.monotonic()
            eng1.run(q)
            one.append(time.monotonic() - t0)
        rep["local_one_thread_s"] = one
        rep["local_matches"] = lrows == rows
    finally:
        if ex:
            ex.close()
        rp.stop()
        cluster.down()
    log(f"== one DuckDB ({cores} threads) on local disk: {statistics.median(rep['local_all_cores_s']):.2f} s; "
        f"1 thread: {statistics.median(rep['local_one_thread_s']):.2f} s; answers == local {rep['local_matches']}")
    with open(args.report, "w") as f:
        json.dump(rep, f, indent=1)
    return 0 if rep["answers_match"] and rep["local_matches"] else 1


if __name__ == "__main__":
    sys.exit(main())
