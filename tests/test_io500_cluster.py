"""N-node IO500 automation (tools/io500_run.py, tools/cluster.py,
tools/io500_model.py): the official IO500 app across a simulated cluster,
and the REAL multi-host path (cluster file, ssh, MPI by IP, name
resolution) rehearsed with fake sshds (tests/fakes/cluster_rehearsal.py).
Needs root, /dev/fuse, gcc and the network for the first build of MPICH /
IO500 (cached in .bench_cache)."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools import io500_model  # noqa: E402
from tools.io500_run import io500_validity, load_rates, phase_ops, split_budget, write_ini  # noqa: E402

SMALL = ["--stonewall", "3", "--md-easy-n", "300", "--md-hard-n", "300", "--mem-budget-gib", "0.4"]
SCORED = io500_model.BW_PHASES + io500_model.MD_PHASES

MDTEST_TXT = """6 tasks, 3000 files
SUMMARY rate (in ops/sec): (of 1 iterations)
   Operation                     Max            Min           Mean        Std Dev
   File creation                8715.153       8715.153       8715.153          0.000
   File stat                       0.000          0.000          0.000          0.000
SUMMARY time (in ms/op): (of 1 iterations)
   Operation                     Max            Min           Mean        Std Dev
   File creation                   0.344          0.344          0.344          0.000
   File stat                       0.000          0.000          0.000          0.000
"""
IOR_TXT = """access    bw(MiB/s)  IOPS       Latency(s)  block(KiB) xfer(KiB)  open(s)    wr/rd(s)   close(s)   total(s)   iter
------    ---------  ----       ----------  ---------- ---------  --------   --------   --------   --------   ----
write     356.04     178.30     0.033298    51200      2048.00    0.000905   0.841259   0.000274   0.842605   0
"""


class PhaseOpsTests(unittest.TestCase):
    """The work a phase did comes from its own output, not rate x IO500's
    phase time (which includes setup and overstated a short mdtest phase's
    work 4x, making every per-op cost 4x too cheap)."""

    def test_counts(self):
        d = tempfile.mkdtemp()
        try:
            for name, text in (("mdtest-easy-write.txt", MDTEST_TXT), ("ior-easy-write.txt", IOR_TXT),
                               ("find.csv", "runtime: 0.264163 rate: 22739.708554\n")):
                with open(os.path.join(d, name), "w") as f:
                    f.write(text)
            self.assertAlmostEqual(phase_ops(d, "mdtest-easy-write"), 3000, delta=5)
            self.assertAlmostEqual(phase_ops(d, "ior-easy-write") / 2**20, 300, delta=1)
            self.assertAlmostEqual(phase_ops(d, "find"), 6007, delta=2)
            self.assertIsNone(phase_ops(d, "mdtest-hard-write"))
        finally:
            shutil.rmtree(d)


# the site's official run, 2026-10-16 (2 hosts, 64 ranks)
SITE_VALID_OUT = """IO500 version io500-sc26_v1 (standard)
ERROR INVALID (src/phase_ior.c:24) Write phase needed 290.505858s instead of stonewall 300s. Stonewall was hit at 290.2s
ERROR INVALID (src/main.c:484) Runtime of phase (290.545656) is below stonewall time. This shouldn't happen!
ERROR INVALID (src/main.c:490) Runtime is smaller than expected minimum runtime
[RESULT]       ior-easy-write        2.659155 GiB/s : time 290.546 seconds [INVALID]
ERROR INVALID (src/phase_find.c:80) Find didn't find anything, this is likely invalid.
[RESULT]                 find      126.687602 kIOPS : time 236.825 seconds [INVALID]
[SCORE ] Bandwidth 0.697562 GiB/s : IOPS 60.847758 kiops : TOTAL 6.514989 [INVALID]
"""
FIND_CSV = """runtime: 236.779737 rate: 126687.601502
rank, errors, unknown, found, total, checked, job steal msgs received, work items send, job steal msgs send, work items stolen, time spend in job stealing in s, number of completion tokens send
0, 0, 0, {f0}, 27250, 6, 11601, 13144, 11356, 40391, 62.760s, 6
1, 0, 0, {f1}, 25024, 0, 10749, 13082, 11124, 38106, 71.291s, 6
"""


class ValidityTests(unittest.TestCase):
    """io500_run's verdict on IO500's own INVALID lines (the site's run)"""

    def res(self, f0, f1):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        with open(os.path.join(d, "find.csv"), "w") as f:
            f.write(FIND_CSV.format(f0=f0, f1=f1))
        return d

    def test_site_valid_run(self):
        cap = {"budget_gib": 1030.0, "bounded_by": {"ost": "192.168.10.150:19951", "kind": "tier"}}
        v = io500_validity(SITE_VALID_OUT, self.res(0, 0), 300, cap)
        self.assertFalse(v["valid"])
        self.assertEqual(v["find_found"], 0)
        self.assertEqual(len(v["unexpected"]), 4)  # a 300 s run: every reason counts
        self.assertTrue(any("ran out of data" in d and "192.168.10.150:19951" in d for d in v["diagnosis"]), v)
        self.assertTrue(any("find matched no file" in d for d in v["diagnosis"]), v)

    def test_find_ranks_share_is_kept(self):
        """who read how much and who waited: what showed find's one-rank
        directories on site, kept with every run"""
        from tools.io500_run import find_rank_stats
        rows = [["0", "0", "0", "5", "3646889", "3646889", "10", "20", "30", "40", " 0.470s", "1"],
                ["1", "0", "0", "7", "836045", "836045", "1", "2", "3", "400", " 11.591s", "1"],
                ["2", "0", "0", "0", "49750", "49750", "1", "2", "3", "60", " 10.000s", "0"]]
        st = find_rank_stats(rows)
        self.assertEqual((st["ranks"], st["checked_min"], st["checked_median"], st["checked_max"]),
                         (3, 49750, 836045, 3646889))
        self.assertEqual((st["wait_s_total"], st["wait_s_max"], st["work_items_stolen"], st["steal_msgs_sent"]),
                         (22.061, 11.591, 500, 36))
        self.assertIsNone(find_rank_stats([]))
        v = io500_validity("", self.res(7, 5), 60, None)
        self.assertIn("find_ranks", v)

    def test_mpi_steal_probe_reports_what_a_request_for_work_costs(self):
        """pfind's message pattern between idle ranks, under the run's own
        mpiexec: gh-50615975314's 64 ranks spent ~13 ms per request"""
        from tools.bench_ior import MPICH_PREFIX
        from tools.io500_run import mpi_steal_probe
        mpi_bin = os.path.join(MPICH_PREFIX, "bin")
        if not os.path.exists(os.path.join(mpi_bin, "mpicc")):
            self.skipTest("no MPICH built here")
        sp = mpi_steal_probe(mpi_bin, [], 2, dict(os.environ), tempfile.gettempdir(), secs=0.5)
        self.assertNotIn("why", sp, sp)
        self.assertEqual(sp["ranks"], 2)
        self.assertGreater(sp["exchanges_per_rank_s"], 100)
        self.assertGreater(sp["steady_max_ms"], 0)
        bad = mpi_steal_probe("/nonexistent/bin", [], 2, dict(os.environ), tempfile.gettempdir())
        self.assertIn("did not run", bad["why"])

    def test_quick_run_reasons_are_expected(self):
        out = ("ERROR INVALID (src/main.c:394) PAUSING BETWEEN RUNS ACTIVATED\n"
               "ERROR INVALID (src/phase_dbg.c:15) stonewall-time 60s != 300s\n"
               "ERROR INVALID (src/main.c:490) Runtime is smaller than expected minimum runtime\n"
               "[SCORE ] Bandwidth 0.9 GiB/s : IOPS 107 kiops : TOTAL 9.9 [INVALID]\n")
        v = io500_validity(out, self.res(7, 5), 60, None)
        self.assertEqual((v["unexpected"], v["diagnosis"], v["find_found"]), ([], [], 12))

    def test_mdtest_files_per_rank_cover_the_stonewall(self):
        """The 6-node valid run (40999521729): mdtest-easy-write created its
        1 M files per rank at 933 k/s over 192 ranks in 207 s -- below the
        300 s stonewall, so IO500 called the run INVALID. n now comes from
        the quick run's rate (942 k/s there)."""
        from tools.io500_run import md_files_per_rank
        n = md_files_per_rank(942.32, 300, 192, 1000000)
        self.assertGreater(n * 192 / (933.35 * 1000), 300 * 1.4)   # the valid run's own speed: well past 300 s
        self.assertEqual(md_files_per_rank(419.77, 300, 192, 1000000), 1000000)  # mdtest-hard: 1 M already lasts
        self.assertEqual(md_files_per_rank(None, 300, 192, 1000000), 1000000)   # no quick run: the default
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        q = os.path.join(d, "quick.json")
        with open(q, "w") as f:
            json.dump({"phases": {"mdtest-easy-write": {"value": 942.32}, "ior-easy-write": {"value": 16.33}}}, f)
        self.assertEqual(load_rates(q), {"mdtest-easy-write": 942.32, "ior-easy-write": 16.33})

    def test_short_mdtest_write_is_named_not_ior(self):
        """That run's report blamed ior-easy-write's data budget; the phase
        that ran out was mdtest-easy-write."""
        out = ("[RESULT]       ior-easy-write       16.355855 GiB/s : time 367.232 seconds\n"
               "ERROR INVALID (src/main.c:484) Runtime of phase (206.770802) is below stonewall time. "
               "This shouldn't happen!\n"
               "ERROR INVALID (src/main.c:490) Runtime is smaller than expected minimum runtime\n"
               "[RESULT]    mdtest-easy-write      933.351590 kIOPS : time 206.771 seconds [INVALID]\n"
               "[RESULT]       ior-hard-write        9.363740 GiB/s : time 306.384 seconds\n"
               "[SCORE ] Bandwidth 14.807859 GiB/s : IOPS 835.898942 kiops : TOTAL 111.255892 [INVALID]\n")
        v = io500_validity(out, "/nonexistent", 300, {"budget_gib": 118013.2,
                                                      "bounded_by": {"ost": "a:19951", "kind": "tier"}})
        self.assertFalse(v["valid"])
        self.assertEqual(len(v["diagnosis"]), 1, v["diagnosis"])
        self.assertTrue(v["diagnosis"][0].startswith("mdtest-easy-write ran out of files"), v["diagnosis"])

    def test_data_split_by_measured_speeds(self):
        """the site: 1030 GiB budget; 75/20 gave ior-easy 772 GiB, which a
        2.66 GiB/s write exhausts at 290 s. Sized by the quick run's speeds,
        ior-easy gets 906 GiB (344 s) and ior-hard what it can write."""
        easy, hard, why = split_budget(1030.2, 300, {"ior-easy-write": 2.632, "ior-hard-write": 0.2109})
        self.assertGreater(easy / 2.659, 300)       # the valid run's speed: lasts past the stonewall
        self.assertGreater(hard / 0.2109, 300)
        self.assertNotIn("NOT enough", why)
        easy, hard, why = split_budget(500, 300, {"ior-easy-write": 2.632, "ior-hard-write": 0.2109})
        self.assertIn("NOT enough", why)
        self.assertEqual(split_budget(1000, 300, {})[:2], (750, 200))
        # plenty of room: ior-easy gets what it needs (or half), the rest stays free
        easy, hard, _ = split_budget(1000, 300, {"ior-easy-write": 0.25, "ior-hard-write": 0.27})
        self.assertAlmostEqual(hard, 0.27 * 300 * 1.15)
        self.assertAlmostEqual(easy, 500)

    def test_probe_block_is_a_multiple_of_the_transfer(self):
        """the site's probes: the run's 12360 MiB / 8 = 1545 MiB, not a
        multiple of the 2 MiB transfer -- IOR exited at once, every probe"""
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        ini = os.path.join(d, "c.ini")
        write_ini(ini, datadir="/x", resdir="/y", pause_dir=None, stonewall=10, ior_easy_block_mib=12360 // 8,
                  ior_hard_segments=50, md_easy_n=200, md_hard_n=200)
        text = open(ini).read()
        self.assertIn("blockSize = 1544m", text)
        self.assertIn("transferSize = 2m", text)

    def test_only_the_given_phases_run(self):
        """--phases (roce_onsite.py --bench writes): every other IO500 phase
        gets run = FALSE, so a targeted measurement costs minutes"""
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        ini = os.path.join(d, "c.ini")
        write_ini(ini, datadir="/x", resdir="/y", pause_dir=None, stonewall=30, ior_easy_block_mib=64,
                  ior_hard_segments=50, md_easy_n=200, md_hard_n=200, phases=["ior-easy-write", "ior-hard-write"])
        text = open(ini).read()
        self.assertNotIn("[ior-easy-write]", text)
        self.assertNotIn("[ior-hard-write]", text)
        for ph in ("mdtest-easy-write", "find", "ior-easy-read", "mdtest-hard-delete", "ior-rnd4K-easy-read"):
            self.assertIn(f"[{ph}]\nrun = FALSE", text)
        self.assertEqual(text.count("[find]"), 1)

    def test_durable_logs_next_to_each_nodes_tier(self):
        """IO500 rule 6: every MDT and OST gets a log beside its node's file
        tier, emptied first; a node without one is reported, not hidden."""
        from tools.io500_run import durable_logs, tier_dir
        self.assertEqual(tier_dir("file:/nvmedata/rocepool_ost_{n}.tier:21921"), "/nvmedata")
        self.assertEqual(tier_dir("file:/x/t.tier"), "/x")
        self.assertIsNone(tier_dir("spdk:0000:00:1f.0"))
        self.assertIsNone(tier_dir(None))
        ran = []
        fs = {"/a": "xfs", "/b": "xfs", "/dev": "devtmpfs", "/var/lib/rocepool": "ext2/ext3"}

        class C:
            def run(self, i, argv, env=None, **kw):
                ran.append((i, argv))
                out = fs.get(argv[-1], "") + "\n" if argv[:2] == ["stat", "-f"] else ""
                return subprocess.CompletedProcess(argv, 0, out, "")
        servers = [{"kind": "mdt", "node": 0}, {"kind": "mdt", "node": 1}, {"kind": "ost", "node": 0},
                   {"kind": "ost", "node": 1, "env": {"ROCEPOOL_OST_TIER": "file:/b/o.tier:9"}}]
        tiers = {0: {"ROCEPOOL_OST_TIER": "file:/a/rocepool_ost_{n}.tier:9"}, 1: {"ROCEPOOL_OST_TIER": "file:/b/o.tier:9"}}
        os.environ.pop("ROCEPOOL_DURABLE", None)
        rep = durable_logs(servers, tiers, C(), {})
        self.assertEqual({k: rep[k] for k in ("on", "logs", "nodes_without_tier")},
                         {"on": True, "logs": 4, "nodes_without_tier": []})
        self.assertNotIn("moved", rep)
        self.assertEqual([s["env"].get("ROCEPOOL_MDT_LOG") or s["env"].get("ROCEPOOL_OST_LOG") for s in servers],
                         ["/a/rocepool_mdt_0.log", "/b/rocepool_mdt_1.log", "/a/rocepool_ost_0.log", "/b/rocepool_ost_1.log"])
        self.assertIn((0, ["rm", "-f", "/a/rocepool_mdt_0.log"]), ran)
        rep = durable_logs([{"kind": "mdt", "node": 2}], tiers, C(), {})
        self.assertEqual((rep["on"], rep["nodes_without_tier"]), (False, [2]))
        # a raw namespace: its "directory" is /dev, in RAM -- the logs go to
        # the root file system; with that volatile too, the node is not durable
        raw = {0: {"ROCEPOOL_OST_TIER": "file:/dev/nvme1n1"}}
        srv = [{"kind": "mdt", "node": 0}]
        rep = durable_logs(srv, raw, C(), {})
        self.assertTrue(rep["on"])
        self.assertEqual(srv[0]["env"]["ROCEPOOL_MDT_LOG"], "/var/lib/rocepool/rocepool_mdt_0.log")
        self.assertIn("devtmpfs", rep["moved"][0])
        # raw tiers from the host's setup: the logs where preflight says (/nvmedata)
        fs["/nvmedata"] = "xfs"
        srv = [{"kind": "mdt", "node": 0}, {"kind": "ost", "node": 0}]
        rep = durable_logs(srv, {0: {"ROCEPOOL_OST_TIER": "file:/dev/rocepool-tier-{l}", "ROCEPOOL_LOG_DIR": "/nvmedata"}},
                           C(), {})
        self.assertTrue(rep["on"])
        self.assertNotIn("moved", rep)
        self.assertEqual(srv[1]["env"]["ROCEPOOL_OST_LOG"], "/nvmedata/rocepool_ost_0.log")
        self.assertIsNone(tier_dir("file:/dev/rocepool-tier-{l}"))
        fs["/var/lib/rocepool"] = "tmpfs"
        rep = durable_logs([{"kind": "mdt", "node": 0}], raw, C(), {})
        self.assertEqual((rep["on"], rep["nodes_without_tier"]), (False, [0]))
        os.environ["ROCEPOOL_DURABLE"] = "0"
        self.addCleanup(os.environ.pop, "ROCEPOOL_DURABLE", None)
        self.assertFalse(durable_logs(servers, tiers, C(), {})["on"])

    def test_find_splits_a_directory_among_ranks(self):
        """pfind -H 1: one rank reading mdtest-hard's whole directory kept
        find at ~1 M entries/s from 2 nodes to 4"""
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        ini = os.path.join(d, "c.ini")
        kw = dict(datadir="/x", resdir="/y", pause_dir=None, stonewall=30, ior_easy_block_mib=64,
                  ior_hard_segments=50, md_easy_n=200, md_hard_n=200)
        write_ini(ini, **kw)
        self.assertIn("[find]\npfind-parallelize-single-dir-access-using-hashing = TRUE", open(ini).read())
        os.environ["ROCEPOOL_FIND_SPLIT"] = "0"
        self.addCleanup(os.environ.pop, "ROCEPOOL_FIND_SPLIT", None)
        write_ini(ini, **kw)
        self.assertNotIn("[find]", open(ini).read())


class ClientWaitTests(unittest.TestCase):
    """The ranks' own counters per phase (io500_model.client_waits): what a
    request cost the client, and how much of it no server saw."""

    def snap(self, phase, t, reqs, wait_ns, srv_reqs, srv_ns, first=False):
        c = {"small_reqs": reqs, "small_prep_ns": reqs * 5_000, "small_wait_ns": wait_ns, "bulk_reqs": 0,
             "bulk_prep_ns": 0, "bulk_wait_ns": 0, "wait_loops": reqs * 3, "sleeps": reqs // 2, "sleep_ns": reqs * 10_000,
             "spin_ns": reqs * 1_000}
        procs = [{"node": 0, "pid": 7, "role": "io500", **({"client": c} if not first else {})},
                 {"node": 1, "pid": 7, "role": "io500", "client": c}, {"node": 0, "pid": 9, "role": "mdt"}]
        srv = {"a:1": {"kind": "mdt", "transport": {"reqs": srv_reqs, "queue_ns": srv_ns // 2, "handler_ns": srv_ns // 4,
                                                    "send_ns": srv_ns // 4}}}
        return {"phase": phase, "t": t, "procs": procs, "servers": srv}

    def test_per_request_times_and_what_the_servers_did_not_see(self):
        rep = {"snapshots": [self.snap("mdtest-easy-stat", 10.0, 0, 0, 0, 0, first=True),
                             self.snap("find", 20.0, 1000, 80_000_000, 2000, 50_000_000)]}
        c = io500_model.client_waits(rep)["mdtest-easy-stat"]
        self.assertEqual((c["ranks"], c["requests"]), (2, 2000))      # a rank with no counters yet at the start: zero
        self.assertEqual(c["small"], {"requests": 2000, "post_us": 5.0, "reply_us": 80.0})
        self.assertEqual(c["server_us_per_request"], 25.0)
        self.assertEqual(c["outside_servers_us_per_request"], 55.0)
        self.assertEqual((c["wait_loops_per_request"], c["sleeps_per_request"]), (3.0, 0.5))
        self.assertEqual(c["share_of_rank_time_in_requests"], 0.01)   # 0.17 s of 20 rank-seconds

    def test_without_counters_nothing(self):
        a, b = self.snap("mdtest-easy-stat", 1.0, 0, 0, 0, 0), self.snap("find", 2.0, 0, 0, 5, 5)
        for s in (a, b):
            for p in s["procs"]:
                p.pop("client", None)
        self.assertEqual(io500_model.client_waits({"snapshots": [a, b]}), {})
        self.assertEqual(io500_model.client_waits({}), {})


class CapacityBudgetTests(unittest.TestCase):
    """The site's two hosts: one with an NVMe tier per OST, one RAM only --
    the RAM-only OSTs bound the data every OST gets (even striping)."""

    def test_site_layout(self):
        from tools.io500_run import capacity_budget
        facts = [{"mem_gib": 293.1}, {"mem_gib": 503.7}]
        servers = [{"kind": "mdt", "node": 0, "addr": "a:19901"},
                   {"kind": "ost", "node": 0, "addr": "a:19951", "tier": "file:/nvmedata/rocepool_ost_0.tier:406"},
                   {"kind": "ost", "node": 1, "addr": "b:19951"},
                   {"kind": "ost", "node": 0, "addr": "a:19952", "tier": "file:/nvmedata/rocepool_ost_2.tier:406"},
                   {"kind": "ost", "node": 1, "addr": "b:19952"}]
        budget, low = capacity_budget(servers, facts, 30013, 2)
        self.assertEqual(low[2], "RAM only")
        self.assertAlmostEqual(low[0], 0.4 * 503.7 / 2)
        self.assertAlmostEqual(budget, 0.9 * 4 * 0.4 * 503.7 / 2)
        # both hosts with a tier: the tiers bound it, far above 40% of RAM
        servers[2]["tier"] = servers[4]["tier"] = "file:/rocepool_tier/rocepool_ost_{n}.tier:500"
        budget, low = capacity_budget(servers, facts, 30013, 2)
        self.assertEqual((low[1], low[2]), ("a:19951", "tier"))
        # the tier's size alone: the RAM cache holds copies, not more data
        self.assertAlmostEqual(budget, 0.9 * 4 * 406)


class ClusterDownTests(unittest.TestCase):
    """Cluster.down returns only when this run's processes are gone, and a
    server of this tree still exiting is reaped: the next run's servers
    otherwise found their RDMA ports still bound ("Address already in use")."""

    def test_down_waits(self):
        from tools.cluster import Cluster, Node
        c = Cluster([Node(0, "127.0.0.1")], real=True)
        p = c.popen(0, [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                                              "time.sleep(60)"], dict(os.environ))
        # a leftover "server" of this tree from an earlier run, slow to go
        script = os.path.join(ROOT, "tools", "crossover_node.py")
        old = subprocess.Popen(["sh", "-c", "trap '' TERM; sleep 5; : " + script + " mdt-native x"])
        time.sleep(0.3)
        t0 = time.monotonic()
        c.down()
        self.assertIsNotNone(p.poll())
        self.assertIsNotNone(old.poll() if old.wait(timeout=5) is not None else None)
        self.assertLess(time.monotonic() - t0, 150)


class MpiWorkdirTests(unittest.TestCase):
    def test_workdir_made_on_every_peer(self):
        # hydra runs each rank in mpiexec's cwd on every host
        from tools.cluster import Cluster, Node
        c = Cluster([Node(0, "10.0.0.1"), Node(1, "10.0.0.2", peer="root@10.0.0.2"),
                     Node(2, "10.0.0.3", peer="root@10.0.0.3")], real=True)
        calls = []
        c.run = lambda i, argv, env=None, **kw: calls.append((i, argv))
        d = tempfile.mkdtemp()
        try:
            c.mpi_files(os.path.join(d, "probe_x"), 4)
        finally:
            shutil.rmtree(d)
        self.assertEqual(sorted(calls), [(1, ["mkdir", "-p", os.path.join(d, "probe_x")]),
                                         (2, ["mkdir", "-p", os.path.join(d, "probe_x")])])


class SlowTierTests(unittest.TestCase):
    def test_site_speeds(self):
        from tools.io500_run import slow_tier_nodes
        self.assertEqual(slow_tier_nodes({0: 1968.0, 1: 33.0}), [1])     # the site: .150 gets no OSTs
        self.assertEqual(slow_tier_nodes({0: 1968.0, 1: 900.0}), [])     # 2x slower: kept
        self.assertEqual(slow_tier_nodes({0: 50.0}), [])                 # one host: nothing to compare
        self.assertEqual(slow_tier_nodes({0: 2000.0, 1: 20.0, 2: 1900.0}), [1])


def _can_run() -> str | None:
    if os.geteuid() != 0:
        return "needs root"
    if not os.path.exists("/dev/fuse"):
        return "needs /dev/fuse"
    if not shutil.which("gcc"):
        return "needs gcc"
    return None


@unittest.skipIf(_can_run(), _can_run() or "")
class IO500ClusterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def check(self, report: dict, out: str):
        self.assertEqual(report.get("returncode"), 0, out[-3000:])
        for ph in SCORED:
            self.assertIn(ph, report["phases"], ph)
            self.assertGreater(report["phases"][ph].get("ops", 0), 0, ph)
        a = report["analysis"]
        for ph, p in a["projection"]["phases"].items():
            self.assertIn(p["bottleneck"], io500_model.LIMIT_TEXT, ph)
        self.assertGreater(a["projection"]["score"], 0)
        # find saw mdtest-hard's files (on site it saw none: their directory's
        # listing did not fit one reply)
        self.assertGreater(report["validity"]["find_found"], 0, report["validity"])
        # counters cover every server and every node's processes
        s = report["snapshots"][-1]
        self.assertEqual(len(s["servers"]), report["mdts"] + report["osts"])
        self.assertFalse([k for k, v in s["servers"].items() if "error" in v])
        if report["client"] == "fuse":
            self.assertEqual({p["node"] for p in s["procs"] if p["role"] == "fuse"}, set(range(report["nodes"])))
        else:  # the ranks are the client: seen on every node while a phase runs
            mid = report["snapshots"][1]
            self.assertEqual({p["node"] for p in mid["procs"] if p["role"] == "io500"}, set(range(report["nodes"])))

    def test_simulated_cluster(self):
        rep = os.path.join(self.tmp, "sim.json")
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "io500_run.py"), "--nodes", "3",
                            "--report", rep, *SMALL], capture_output=True, text=True, timeout=1200)
        with open(rep) as f:
            report = json.load(f)
        self.check(report, r.stdout + r.stderr)
        # the per-op costs must account for the run's work (CPU-bound on this host)
        cal = report["analysis"]["calibration"]
        for ph, c in cal.items():
            # a phase of ~1 s (one-sided stats) carries the snapshot window's
            # fixed overhead in its CPU: ratios down to ~0.4 are that (seen
            # 0.42-0.51 for mdtest-easy-stat at 3 nodes; 0.96 at 10 nodes,
            # where the phase is long), not an unaccounted cost
            # (wider than the 2-core reference rig shows, 0.42-1.0: a 32-core
            # site host measured ior-easy-write slower than predicted, 2.9x --
            # its disk and page cache are not in the model; this is a sanity
            # bound, the calibration itself is reported, not asserted)
            # (site hosts: 2.9x ior-easy-write, 5.0x mdtest-easy-write on 32
            # cores -- the per-op costs of a simulation on a big host are not
            # what the model is for; only an absurd ratio is a bug)
            self.assertTrue(0.05 < c["ratio"] < 20.0, f"{ph}: {c}")
        # the client probe ran all three ways -- FUSE over /dev/fuse, FUSE over
        # io_uring (this kernel offers it), the interception library -- and
        # the run used whichever scored higher
        probe = report["client_probe"]
        # FUSE over io_uring is a candidate only where the kernel has it
        # (Linux 6.14+: fuse.enable_uring exists; a 6.8 site host has not)
        uring = os.path.exists("/sys/module/fuse/parameters/enable_uring")
        self.assertEqual(sorted(((r["client"], r["uring"], r["direct_read"]) for r in probe["results"]), key=str),
                         sorted([("fuse", False, True), ("intercept", None, True), ("intercept", None, False)]
                                + ([("fuse", True, True)] if uring else []), key=str), probe)
        self.assertTrue(all(r["returncode"] == 0 and r["score"] for r in probe["results"]), probe)
        best = max(probe["results"], key=lambda r: r["score"]["score"])
        self.assertEqual(report["client"], best["client"])
        self.assertEqual(report["direct_read"], best["direct_read"])
        if best["client"] == "fuse":
            self.assertEqual(report["fuse_channel"], "io_uring" if best["uring"] else "classic")
        else:
            self.assertEqual(report["fuse_channel"], "none")
        fprobe = report["fuse_channel_probe"]
        self.assertEqual(sorted(r["uring"] for r in fprobe["results"]), [False, True] if uring else [False], fprobe)
        mdt = report["analysis"]["measured_per_op"]["mdtest-hard-write"]["kinds"]["mdt"]
        # striped directories (fs/namespace_shard.py): mdtest-hard's one
        # directory is spread over the 3 MDTs, no MDT gets more than ~half
        # (the by-parent rule put > 99% of it on one), and the MDT's lock is
        # striped so the model scales its ceiling
        self.assertLess(mdt["hot_share"], 0.5, mdt)
        self.assertGreaterEqual(mdt["lock_stripes"], 64)

    def test_disaggregated_layout_rehearsed(self):
        """client-only nodes 0-1, a storage-only node 2, through the real
        multi-host path: no server on a client node, no rank on the storage
        node, MPI groups 2 nodes, IO500's node count is the clients'"""
        rep = os.path.join(self.tmp, "split.json")
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "fakes", "cluster_rehearsal.py"), "3", rep,
                            *SMALL, "--client", "intercept", "--direct-read", "on", "--no-pause",
                            "--client-nodes", "0-1", "--storage-nodes", "2",
                            "--mdts-per-node", "2", "--osts-per-node", "2",   # several servers on the storage host
                            "--ost-tier", "file:" + os.path.join(self.tmp, "rp_split_{n}.tier") + ":1"],
                           capture_output=True, text=True, timeout=1200)
        with open(rep) as f:
            report = json.load(f)
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-3000:])
        self.check(report, r.stdout + r.stderr)
        self.assertEqual((report["layout"], report["client_nodes"], report["storage_nodes"]), ("2+1", [0, 1], [2]))
        self.assertEqual({s["node"] for s in report["servers"]}, {2})
        self.assertEqual((report["mdts"], report["osts"]), (2, 2))
        self.assertTrue(report["dedicated_storage"])
        # the storage host's cores split between its 4 servers' endpoints
        cores = os.cpu_count()
        self.assertEqual(sorted(report["server_endpoints"].values()), [max(2, cores // 4)] * 4)
        # and it reaches the storage host: the launch over ssh (the rehearsal's
        # sshd starts each command in a clean environment, as sshd does)
        # carries it -- it did not on AWS (gh-46337858054)
        for srv in report["servers"]:
            self.assertIn(f"ROCE_OFI_SERVER_EPS={max(2, cores // 4)}", srv["cmd"][-1], srv["cmd"])
        self.assertTrue(report["server_endpoints_check"]["ok"], report["server_endpoints_check"])
        self.assertEqual(sorted(int(s["env"]["ROCEPOOL_PIN_OFFSET"]) for s in report["servers"]),
                         [j * cores // 4 for j in range(4)])   # each its own start in the host's cores
        # the rehearsed hosts share one kernel: each host's procstat sees every
        # process, so placement shows in the mount namespaces (one per host)
        mid = report["snapshots"][1]
        ranks_ns = {p["mntns"] for p in mid["procs"] if p["role"] == "io500"}
        srv_ns = {p["mntns"] for s in report["snapshots"] for p in s["procs"] if p["role"] in ("mdt", "ost")}
        self.assertEqual(len(ranks_ns), 2, ranks_ns)    # ranks on two hosts
        self.assertEqual(len(srv_ns), 1, srv_ns)        # servers on one
        self.assertFalse(ranks_ns & srv_ns, (ranks_ns, srv_ns))
        nc = report["mpi_node_check"]
        self.assertEqual(nc["world"], report["ranks"], nc)   # recorded

    def test_probes_all_failing_rehearsed(self):
        """every client probe dies of a Bus error (ROCEPOOL_TEST_PROBE_FAIL),
        on an instance type without hardware RDMA read: the run uses RPC
        reads, says why, and records each host's state from the moment the
        probe died (6 x i3en.12xlarge, gh-46646451390, fell back to one-sided)"""
        rep = os.path.join(self.tmp, "probefail.json")
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "fakes", "cluster_rehearsal.py"), "3", rep,
                            *SMALL, "--client", "intercept", "--direct-read", "auto", "--no-pause",
                            "--ost-tier", "file:" + os.path.join(self.tmp, "rp_pf_{n}.tier") + ":1"],
                           capture_output=True, text=True, timeout=1200,
                           env=dict(os.environ, ROCEPOOL_TEST_PROBE_FAIL="1", ROCEPOOL_INSTANCE_TYPE="i3en.12xlarge"))
        with open(rep) as f:
            report = json.load(f)
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-3000:])
        cp = report["client_probe"]
        self.assertTrue(cp["all_failed"])
        self.assertEqual(cp["fallback"], {"hw_rdma_read": False, "chosen_direct_read": False})
        self.assertFalse(report["direct_read"])
        self.assertIn("RPC reads (hardware RDMA read: no)", r.stdout)
        for res in cp["results"]:
            self.assertIn("Bus error (core dumped)", res["crash"]["lines"])
            self.assertEqual(sorted(res["crash"]["hosts"]), ["0", "1", "2"])
            for st in res["crash"]["hosts"].values():
                self.assertIn("--- meminfo", st)
                self.assertIn("--- /dev/shm", st)
        self.assertGreater(report["score"]["score"], 0)   # the real run still ran

    def test_layouts_in_one_session_rehearsed(self):
        """roce_onsite --bench layouts on the real multi-host path: 3c then
        2+1 on the same 3 hosts, each a full IO500 that leaves nothing
        running for the next, compared at the end"""
        d = os.path.join(self.tmp, "layouts")
        os.makedirs(d)
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "fakes", "cluster_rehearsal.py"), "3",
                            os.path.join(d, "x"), *SMALL, "--no-pause",
                            "--ost-tier", "file:" + os.path.join(self.tmp, "rp_lay_{n}.tier") + ":1"],
                           capture_output=True, text=True, timeout=2400,
                           env=dict(os.environ, REHEARSE_LAYOUTS="1", ROCEPOOL_LAYOUTS="3c,2+1",
                                    ROCEPOOL_LAYOUT_STONEWALL="3"))
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-3000:])
        with open(os.path.join(d, "onsite_layouts.json")) as f:
            rows = {x["layout"]: x for x in json.load(f)["layouts"]}
        self.assertEqual(sorted(rows), ["2+1", "3c"], r.stdout[-3000:])
        for tag, (clients, storage) in {"3c": (3, 3), "2+1": (2, 1)}.items():
            x = rows[tag]
            self.assertEqual(x["returncode"], 0, x)
            self.assertGreater(x["score"], 0, x)
            self.assertEqual((x["clients"], x["storage"]), (clients, storage))
            with open(os.path.join(d, x["report"])) as f:
                rep = json.load(f)
            self.assertEqual({s["node"] for s in rep["servers"]}, set(range(3 - storage, 3)) if tag != "3c" else {0, 1, 2})
        self.assertNotIn("vs_converged", rows["2+1"])   # no 2c in this session
        self.assertIn("[PASS] layouts", r.stdout)

    def test_real_multi_host_path_rehearsed(self):
        rep = os.path.join(self.tmp, "real.json")
        # --no-pause: the code path of the official (--valid) run -- start and
        # phase boundaries detected from IO500's own output, no pause files
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "fakes", "cluster_rehearsal.py"), "3", rep,
                            *SMALL, "--project", "auto", "--no-pause", "--mdts-per-node", "2", "--osts-per-node", "2",
                            # a small explicit tier: auto would preallocate most of this host's free disk
                            "--ost-tier", "file:" + os.path.join(self.tmp, "rp_ost_{n}.tier") + ":1"],
                           capture_output=True, text=True, timeout=1200)
        with open(rep) as f:
            report = json.load(f)
        self.check(report, r.stdout + r.stderr)
        # 3 = processes left behind on some node (Cluster.down's cleanup missed them)
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-3000:])
        self.assertTrue(report["cluster"].startswith("real"), report["cluster"])
        # fresh nodes' hostnames do not resolve: the run must fix that (else MPI hangs)
        nr = report["name_resolution"]
        self.assertEqual(sorted(nr["broken"]), ["rpn0", "rpn1", "rpn2"])
        for res in nr["fix"].values():
            self.assertEqual(res.get("fixed"), ["rpn0", "rpn1", "rpn2"], res)
        for i, res in nr["after"].items():
            self.assertEqual(res, {"rpn0": "10.99.1.1", "rpn1": "10.99.1.2", "rpn2": "10.99.1.3"}, i)
        self.assertFalse(report["config"]["paused_between_phases"])
        self.assertEqual(report["snapshots"][1]["phase"], "ior-easy-write")
        self.assertEqual(len(report["node_facts"]), 3)
        self.assertEqual(report["analysis"]["profile"]["name"], "these hosts")
        # two MDTs and two OSTs per host, each with its own log holding its
        # own READY (one shared file lost READY lines on site: a start-up
        # "hang" that was not one)
        logs = [s["log"] for s in report["servers"]]
        self.assertEqual(len(report["servers"]), 12)
        self.assertEqual(len(set(logs)), len(logs), logs)
        for s in report["servers"]:
            with open(s["log"]) as f:
                self.assertIn(f"READY {s['addr']}", f.read(), s)
        # MPI's node grouping is recorded, and the job script / hardware
        # record was archived at launch
        self.assertIn("world", report["mpi_node_check"])
        job = os.path.join(ROOT, ".bench_cache", "io500_run", "job")
        for f in ("io500.sh", "hosts", "launch.sh", "rank_hosts.txt", "hardware.json"):
            self.assertTrue(os.path.exists(os.path.join(job, f)), f)
        self.assertEqual(len(report["hardware"]), 3)


if __name__ == "__main__":
    unittest.main()


class SizingTests(unittest.TestCase):
    """mdtest's n and the read mode when the probes tell nothing (6 x
    i3en.12xlarge converged, gh-46646451390: 1 M files a rank ran out at 263 s,
    INVALID; both probes crashed and the run fell back to one-sided reads)"""

    def test_mdtest_n_outlasts_the_stonewall(self):
        from tools.io500_run import md_files_floor, md_n_from_probes, MD_RANK_CEILING
        n = md_files_floor(300)
        self.assertEqual(n, int(MD_RANK_CEILING * 300 * 1.5))
        # the failed run's rate, 732 k/s over 192 ranks: n lasts far past 300 s
        self.assertGreater(n * 192 / 732e3, 2 * 300)
        # the probes measured faster than the floor covers: n follows them
        probes = [{"returncode": 0, "phases": {"mdtest-easy-write": {"value": 4000.0},
                                               "mdtest-hard-write": {"value": 300.0}}},
                  {"returncode": 1, "phases": {"mdtest-easy-write": {"value": 9000.0}}}]   # a failed one: ignored
        e, h, seen = md_n_from_probes(probes, 300, 192, n, n)
        self.assertEqual(e, int(4000e3 * 300 * 1.5 / 192) + 1)
        self.assertEqual(h, n)                        # the floor already covers 300 k/s
        self.assertEqual(seen, {"mdtest-easy-write": 4000.0, "mdtest-hard-write": 300.0})
        self.assertEqual(md_n_from_probes([], 300, 192, 7, 8)[:2], (7, 8))

    def test_crash_lines_and_host_state(self):
        from tools.io500_run import crash_lines, host_state
        out = ("[RESULT] ior-easy-write 16.3 GiB/s : time 13.6 seconds\n"
               "rocepool: crash pid 77 SIGBUS code 0x2 addr 0x7f00 mapping: 7f00-7f10 rw-s 0 0:5 9 /dev/shm/fi_shm_ep_3\n"
               "Bus error (core dumped)\nall fine\n")
        died = crash_lines(out)
        self.assertEqual(len(died), 2)
        self.assertIn("/dev/shm/fi_shm_ep_3", died[0])

        class C:   # two hosts, one whose shell fails: still a record for both
            nodes = [type("N", (), {"index": 0}), type("N", (), {"index": 1})]

            def run(self, i, argv, env, **kw):
                if i == 1:
                    raise OSError("ssh: no route")
                return subprocess.run(argv, capture_output=True, text=True, timeout=60)
        st = host_state(C(), {})
        self.assertIn("--- meminfo", st["0"])
        self.assertIn("MemAvailable", st["0"])
        self.assertIn("not collected", st["1"])

    def test_mdt_inline_budget_fits_mdtest_hard(self):
        from tools.io500_run import mdt_inline_gib
        # 6 x i3en.12xlarge converged: 373 GiB, a 74.7 GiB OST RAM cache, 32 ranks a host
        per = mdt_inline_gib(373, 76533 / 1024, 32)
        self.assertAlmostEqual(per, 0.30 * 373)
        self.assertGreater(6 * per * 2**30, 100.6e6 * 4096 * 1.5)   # the 100.6 M hard files that spilled, with room
        self.assertEqual(mdt_inline_gib(92, 18, 16), 0.30 * 92)    # small hosts: the cap
        self.assertEqual(mdt_inline_gib(64, 40, 32), 0.15 * 64)    # nothing to spare: the old 15% floor

    def test_hardware_rdma_read(self):
        from tools.io500_run import hw_rdma_read
        self.assertFalse(hw_rdma_read("i3en.12xlarge"))     # libfabric emulates it with the target's CPU
        self.assertTrue(hw_rdma_read("m6idn.32xlarge"))
        self.assertTrue(hw_rdma_read("hpc6id.32xlarge"))
        self.assertIsNone(hw_rdma_read(None))


class NodeSetTests(unittest.TestCase):
    """--storage-nodes / --client-nodes: which nodes run the servers and
    which the ranks (tools/io500_run.parse_nodes, Cluster.mpi_files)"""

    def test_parse(self):
        from tools.io500_run import layout_name, parse_nodes
        self.assertEqual(parse_nodes("all", 6), [0, 1, 2, 3, 4, 5])
        self.assertEqual(parse_nodes(None, 3), [0, 1, 2])
        self.assertEqual(parse_nodes("4-5", 6), [4, 5])
        self.assertEqual(parse_nodes("0-1, 3,1", 6), [0, 1, 3])
        for bad in ("6", "3-2", "-1", "0-6", ","):
            with self.assertRaises(ValueError, msg=bad):
                parse_nodes(bad, 6)
        self.assertEqual(layout_name([0, 1, 2, 3, 4, 5], [0, 1, 2, 3, 4, 5], 6), "6c")
        self.assertEqual(layout_name([0, 1, 2, 3], [0, 1, 2, 3], 6), "4c")
        self.assertEqual(layout_name([4, 5], [0, 1, 2, 3], 6), "4+2")
        self.assertEqual(layout_name([2, 3], [0, 1, 2], 4), "3+2/1")

    def test_servers_per_dedicated_storage_host(self):
        from tools.io500_run import dedicated_server_count as k
        self.assertEqual(k([{"cores": 48}, {"cores": 48}], 1), 3)    # i3en.12xlarge: 3 MDTs + 3 OSTs
        self.assertEqual(k([{"cores": 64}], 2), 4)                   # hpc6id.32xlarge: 2 per NUMA node
        self.assertEqual(k([{"cores": 96}], 2), 4)                   # at most 4
        self.assertEqual(k([{"cores": 48}], 2), 2)                   # a multiple of the NUMA nodes
        self.assertEqual(k([{"cores": 8}], 1), 1)                    # small hosts: as before
        self.assertEqual(k([{"cores": 96}, {"cores": 32}], 1), 2)    # the smallest storage host decides
        self.assertEqual(k([], 1), 1)

    def test_endpoint_mismatches(self):
        from tools.io500_run import endpoint_mismatches
        servers = [{"addr": "a:1", "env": {"ROCE_OFI_SERVER_EPS": "8"}}, {"addr": "b:1", "env": {"ROCE_OFI_SERVER_EPS": "8"}},
                   {"addr": "c:1", "env": {}}]
        snaps = [{"servers": {"a:1": {"transport": {"endpoints": 12}}, "b:1": {"transport": {"endpoints": 8}},
                              "c:1": {"transport": {"endpoints": 12}}}},
                 {"servers": {"a:1": {"error": "peer unreachable"}}}]
        self.assertEqual(endpoint_mismatches(servers, snaps), [{"addr": "a:1", "set": 8, "running": 12}])
        self.assertEqual(endpoint_mismatches(servers, [{"servers": {"a:1": {"kind": "ost"}}}]), [])  # softverbs: no count

    def test_hostfile_holds_the_client_nodes_only(self):
        import tempfile
        from tools.cluster import Cluster, Node
        c = Cluster([Node(i, f"10.0.0.{i + 1}", peer=None if i == 0 else f"root@10.0.0.{i + 1}") for i in range(4)],
                    real=True)
        d = tempfile.mkdtemp()
        try:
            c.run = lambda *a, **k: subprocess.CompletedProcess(a, 0, "", "")   # mkdir on the peers
            hostfile, _, extra = c.mpi_files(d, 8, [1, 2])
            with open(hostfile) as f:
                self.assertEqual(f.read(), "10.0.0.2:8\n10.0.0.3:8\n")
            self.assertEqual(extra[-2:], ["-localhost", "10.0.0.1"])   # mpiexec stays on node 0
            hostfile, _, _ = c.mpi_files(d, 8)
            with open(hostfile) as f:
                self.assertEqual(len(f.read().splitlines()), 4)
        finally:
            shutil.rmtree(d, ignore_errors=True)


class ForceEnvTests(unittest.TestCase):
    """ROCEPOOL_FORCE_ENV: named variables reach every host's processes, not
    only node 0's (a targeted measurement once set ROCE_POLL_BULK_SPIN_US on
    the head alone); anything else non-ROCEPOOL stays each host's own"""

    def test_forced_names_pass_to_peers(self):
        from tools.cluster import Node
        cmd = Node(1, "10.0.0.2", peer="root@10.0.0.2").wrap(
            ["python3", "x.py"], env={"ROCEPOOL_FORCE_ENV": "ROCE_POLL_SPIN_US", "ROCE_POLL_SPIN_US": "20",
                                      "ROCE_TOS": "106"})[-1]
        self.assertIn("ROCE_POLL_SPIN_US=20", cmd)
        self.assertNotIn("ROCE_TOS", cmd)


class HeadViaSshTests(unittest.TestCase):
    """ROCEPOOL_HEAD_VIA_SSH=1: node 0's processes start through ssh to its
    own address, exactly like a peer's (a diagnosis of node 0's OST pulling
    payloads 2x slower); without it node 0 runs them directly"""

    def test_wrap(self):
        from tools.cluster import Node
        n = Node(0, "10.0.0.1")
        self.assertEqual(n.wrap(["python3", "x.py"], env={}), ["python3", "x.py"])
        cmd = n.wrap(["python3", "x.py"], env={"ROCEPOOL_HEAD_VIA_SSH": "1"})
        self.assertEqual(cmd[0], "ssh")
        self.assertIn("root@10.0.0.1", cmd)
        self.assertIn("roce_env.sh", cmd[-1])


def _git(*a, cwd):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=cwd, check=True,
                   capture_output=True)


class Io500BuildCheckTests(unittest.TestCase):
    """rules 1 and 2: the IO500 app must be the list's release, unmodified,
    with the IOR / pfind its prepare.sh pins (io500_build_info); a stand-in
    repository tagged like the release"""

    def setUp(self):
        from tools.io500_run import IO500_TAG
        self.tag = IO500_TAG
        self.d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)
        sub = {}
        for name in ("ior", "pfind"):
            r = os.path.join(self.d, "build", name)
            os.makedirs(r)
            _git("init", "-q", cwd=r)
            open(os.path.join(r, "f.c"), "w").write(name)
            _git("add", ".", cwd=r)
            _git("commit", "-qm", name, cwd=r)
            sub[name] = subprocess.run(["git", "rev-parse", "HEAD"], cwd=r, capture_output=True, text=True).stdout.strip()
        open(os.path.join(self.d, ".gitignore"), "w").write("build/\n")
        os.makedirs(os.path.join(self.d, "src"))
        open(os.path.join(self.d, "src", "main.c"), "w").write("int main(){}\n")
        open(os.path.join(self.d, "prepare.sh"), "w").write(
            f"IOR_HASH={sub['ior'][:23]}\nPFIND_HASH={sub['pfind'][:7]}\n")
        _git("init", "-q", cwd=self.d)
        _git("add", ".", cwd=self.d)
        _git("commit", "-qm", "release", cwd=self.d)
        _git("tag", "-a", "-m", "release", self.tag, cwd=self.d)  # annotated, as IO500's are
        _git("tag", "-a", "-m", "release", self.tag + "_v4", cwd=self.d)

    def info(self):
        from tools.io500_run import io500_build_info
        return io500_build_info(self.d)

    def test_the_release_as_is(self):
        i = self.info()
        self.assertTrue(i["pristine"], i)
        self.assertEqual(i["version"], self.tag + "_v4")

    def test_a_changed_source_file(self):
        open(os.path.join(self.d, "src", "main.c"), "a").write("// tuned\n")
        i = self.info()
        self.assertFalse(i["pristine"])
        self.assertIn("modified", i["why"])

    def test_a_changed_prepare_script_or_ior(self):
        open(os.path.join(self.d, "prepare.sh"), "a").write("# patched\n")
        self.assertFalse(self.info()["pristine"])
        _git("checkout", "-q", "prepare.sh", cwd=self.d)
        r = os.path.join(self.d, "build", "ior")
        open(os.path.join(r, "f.c"), "w").write("other")
        _git("commit", "-qam", "other", cwd=r)
        i = self.info()
        self.assertFalse(i["pristine"])
        self.assertIn("ior", i["why"])

    def test_another_commit_or_no_git(self):
        open(os.path.join(self.d, "README"), "w").write("x")
        _git("add", ".", cwd=self.d)
        _git("commit", "-qm", "later", cwd=self.d)
        self.assertIn("is not tag", self.info()["why"])
        shutil.rmtree(os.path.join(self.d, ".git"))
        self.assertIn("not a git checkout", self.info()["why"])


class SubmissionBundleTests(unittest.TestCase):
    """io500_run.submission_bundle: what an IO500 submission uploads, from a
    run's work directory, verified by the app's own io500-verify"""

    def test_bundle(self):
        import tarfile
        from unittest import mock
        from tools import io500_run
        w = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, w, ignore_errors=True)
        os.makedirs(os.path.join(w, "results"))
        for n, t in (("result.txt", "[run]\nscore-hash = 1\n"), ("result_summary.txt", "[SCORE ] x\n"),
                     ("ior-easy-write.txt", IOR_TXT)):
            open(os.path.join(w, "results", n), "w").write(t)
        open(os.path.join(w, "config.ini"), "w").write("[global]\ndatadir = /mnt/x\n")
        open(os.path.join(w, "io500.out"), "w").write("[SCORE ] ...\n")
        src = os.path.join(w, "io500src")
        os.makedirs(src)
        ver = os.path.join(src, "io500-verify")
        open(ver, "w").write("#!/bin/sh\necho \"checking $1 $2\"; test -f \"$1\" && test -f \"$2\" && echo '[OK]'\n")
        os.chmod(ver, 0o755)
        build = {"tag": "io500-sc26", "version": "io500-sc26_v4", "pristine": True}
        report = {"nodes": 6, "ranks": 192, "client": "intercept", "durable": {"on": True, "logs": 12},
                  "io500_build": build, "config": {"attr_ttl_s": 3.0}}
        servers = [{"kind": "mdt", "node": 0, "env": {"ROCEPOOL_MDT_LOG": "/x/mdt.log", "AWS_SECRET_ACCESS_KEY": "s"}}]
        with mock.patch.object(io500_run, "IO500_SRC", src):
            sb = io500_run.submission_bundle(w, os.path.join(w, "config.ini"), report, servers, {})
        self.assertTrue(sb["verify_ok"], sb)
        self.assertTrue(sb["io500_pristine"])
        self.assertFalse(sb["system_information"])  # no schema tools here
        with tarfile.open(sb["tarball"]) as t:
            names = set(t.getnames())
        for n in ("results/result.txt", "results/result_summary.txt", "config.ini", "io500.out", "io500-verify.txt",
                  "io500_build.json", "rocepool-system.json", "SHA256SUMS"):
            self.assertIn("io500-submission/" + n, names)
        system = json.load(open(os.path.join(sb["dir"], "rocepool-system.json")))
        self.assertEqual(system["durability"]["on"], True)
        self.assertEqual(system["servers"][0]["env"], {"ROCEPOOL_MDT_LOG": "/x/mdt.log"})  # only known settings
        self.assertNotIn("AWS_SECRET", open(os.path.join(sb["dir"], "rocepool-system.json")).read())
        sums = open(os.path.join(sb["dir"], "SHA256SUMS")).read()
        self.assertIn("results/result.txt", sums)
        # a run IO500 calls invalid: hashes fine, exit 1 -> not verify_ok
        open(ver, "w").write("#!/bin/sh\necho '[OK] But this is an invalid run!'; exit 1\n")
        with mock.patch.object(io500_run, "IO500_SRC", src):
            sb = io500_run.submission_bundle(w, os.path.join(w, "config.ini"), report, servers, {})
        self.assertFalse(sb["verify_ok"])
        self.assertTrue(sb["verify_hashes_ok"])


class UnscoredPhaseTests(unittest.TestCase):
    """ior-rnd4K-easy-read is printed "[      ]" (not in the score) but must
    be valid too: the report keeps it (it used to drop it)"""

    def test_parse(self):
        from tools.io500_run import _parse_unscored
        text = ("[RESULT]       ior-easy-write       16.355855 GiB/s : time 367.232 seconds\n"
                "[      ]            timestamp        0.000000 kIOPS : time 0.000 seconds\n"
                "[      ]  ior-rnd4K-easy-read        1.343610 GiB/s : time 328.546 seconds\n"
                "[      ]  ior-rnd4K-easy-read2       1.0 GiB/s : time 3.0 seconds [INVALID]\n")
        got = _parse_unscored(text)
        self.assertEqual(set(got), {"ior-rnd4K-easy-read", "ior-rnd4K-easy-read2"})
        self.assertEqual(got["ior-rnd4K-easy-read"], {"value": 1.34361, "unit": "GiB/s", "time_s": 328.546,
                                                      "invalid": False})
        self.assertTrue(got["ior-rnd4K-easy-read2"]["invalid"])


class TierFilesTests(unittest.TestCase):
    def test_globs(self):
        from tools.io500_run import tier_files
        self.assertEqual(tier_files("file:/nvmedata/rocepool_ost_3.tier:21921"), "/nvmedata/rocepool_ost_3.tier")
        self.assertEqual(tier_files("file:/nvmedata/rocepool_ost_{n}.tier:9"), "/nvmedata/rocepool_ost_*.tier")
        self.assertEqual(tier_files("file:/a b/t.tier"), "'/a b/t.tier'")
        self.assertIsNone(tier_files("file:/dev/nvme1n1"))
        self.assertIsNone(tier_files("spdk:0000:00:1f.0"))
        self.assertIsNone(tier_files(None))


class ServerReadyLineTests(unittest.TestCase):
    """a server's READY written into the middle of the C library's message
    in the same log is still its start-up (it was taken for a 120 s hang)"""

    def test_ready_in_the_middle_of_a_line(self):
        sys.path.insert(0, ROOT)
        from tools.io500_run import _file_line_until
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        log = os.path.join(d, "mdt.log")
        with open(log, "w") as f:
            f.write("rocepool: log x: commits/s measured here\n"
                    "rocepool MDT: durable: creates/unlinks replied before their commit (clients keep them "
                    "uREADY 10.99.1.3:19902ntil it), the rest synced first\n")
        p = subprocess.Popen(["sleep", "5"])
        self.addCleanup(p.kill)
        self.assertTrue(_file_line_until(log, p, "READY", 2).startswith("READY 10.99.1.3:19902"))
        with open(log, "w") as f:
            f.write("rocepool OST: NOT READYING anything\n")
        self.assertFalse(_file_line_until(log, p, "READY", 0.2).startswith("READY"))


class JobArchiveTests(unittest.TestCase):
    """io500_run.archive_job: the JOB SCRIPT and hardware record a
    submission needs, written at launch (gh-41438027754 had to reconstruct
    them afterwards)"""

    def test_inventory_of_this_host(self):
        from tools.io500_run import INVENTORY_SH, parse_inventory
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        out = subprocess.run(["sh", "-c", INVENTORY_SH, "inventory", d], capture_output=True, text=True,
                             timeout=120, env=dict(os.environ, ROCEPOOL_INSTANCE_TYPE="x9.test")).stdout
        h = parse_inventory(out)
        self.assertEqual(h["cpus"], os.cpu_count())
        self.assertGreater(h["mem_bytes"], 2**28)
        self.assertTrue(h["kernel"].startswith("Linux "), h)
        self.assertTrue(h["data_filesystems"] and h["data_filesystems"][0]["size_bytes"] > 0, h)
        # EC2 answers from its metadata service; elsewhere the declared type
        # (here: a proxy's error page must not be taken for one)
        self.assertRegex(h["instance_type"], r"^[a-z0-9-]+\.[a-z0-9-]+$")
        self.assertNotRegex(out, r"(?i)\bserial\b")  # no drive serial numbers

    def test_parse_site_like_inventory(self):
        from tools.io500_run import parse_inventory
        inv = ("## hostname\nip-10-0-0-1\n## instance-type\ni3en.12xlarge\n## uname\nLinux 6.8.0-1015-aws #16 x86_64\n"
               "## lscpu\nCPU(s):  48\nModel name:  Intel(R) Xeon(R) Platinum 8259CL CPU @ 2.50GHz\n"
               "Thread(s) per core:  2\nCore(s) per socket:  24\nSocket(s):  1\nNUMA node(s):  1\n"
               "## memory\n              total        used\nMem:    405000000000  1000\n"
               "## nvme\nnvme0 model=Amazon Elastic Block Store firmware=1.0\n"
               "nvme1 model=Amazon EC2 NVMe Instance Storage firmware=0\n"
               "nvme2 model=Amazon EC2 NVMe Instance Storage firmware=0\n"
               "## data-filesystems\nFilesystem Type 1B-blocks Used Available Use% Mounted on\n"
               "/dev/md0 xfs 30000000000000 600000000000 29400000000000 2% /nvmedata\n"
               "## network\nens5 driver=ena speed_mbps= mtu=9001\n## rdma-devices\nrdmap0s6\n"
               "## libfabric\nfi_info: 1.22.0amzn4.0\n")
        h = parse_inventory(inv)
        self.assertEqual((h["sockets"], h["cores_per_socket"], h["threads_per_core"], h["cpus"]), (1, 24, 2, 48))
        self.assertEqual(h["instance_type"], "i3en.12xlarge")
        self.assertEqual(h["nvme_models"], {"Amazon Elastic Block Store": 1, "Amazon EC2 NVMe Instance Storage": 2})
        self.assertEqual(h["data_filesystems"][0]["mount"], "/nvmedata")
        self.assertEqual(h["nics"], [{"name": "ens5", "driver": "ena", "speed_gbps": None}])
        self.assertEqual(h["libfabric"], "1.22.0amzn4.0")

    def test_archive(self):
        from tools import io500_run
        from tools.cluster import Cluster, Node
        w = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, w, ignore_errors=True)
        c = Cluster([Node(0, "10.0.0.1"), Node(1, "10.0.0.2", peer="root@10.0.0.2")], real=True)

        def run(i, argv, env=None, **kw):  # every node answers as this host
            return subprocess.run(argv, capture_output=True, text=True, timeout=120)
        c.run = run
        open(os.path.join(w, "hosts"), "w").write("10.0.0.1:2\n10.0.0.2:2\n")
        open(os.path.join(w, "config.ini"), "w").write("[global]\n")
        env = {"ROCEPOOL_PREFIX": "/mnt/x", "ROCEPOOL_AWS_SECRET_KEY": "nope", "AWS_ACCESS_KEY_ID": "nope",
               "GITHUB_TOKEN": "nope", "FI_PROVIDER": "efa", "HOME": "/root", "ROCEPOOL_NIC_GBPS": "50",
               "ROCEPOOL_NIC_GBPS_SOURCE": "AWS: 50 Gigabit"}
        servers = [{"kind": "mdt", "node": 0, "addr": "10.0.0.1:7000", "log": os.path.join(w, "mdt0.log"),
                    "cmd": ["python3", "-u", "h.py", "mdt-native", "10.0.0.1:7000"],
                    "cmd_env": dict(env, ROCEPOOL_MDT_LOG="/nvmedata/mdt.log")},
                   {"kind": "ost", "node": 1, "addr": "10.0.0.2:7100", "log": os.path.join(w, "ost1.log"),
                    "cmd": ["ssh", "-o", "BatchMode=yes", "root@10.0.0.2", "cd /r && exec env ROCEPOOL_X=1 ROCEPOOL_API_TOKEN=nope python3 h.py"],
                    "cmd_env": env}]
        cmd = ["/m/bin/mpiexec", "-f", os.path.join(w, "hosts"), "-n", "4", "/io500", "config.ini"]
        job = io500_run.archive_job(w, c, servers, cmd, env, "/nonexistent/bin", os.path.join(w, "config.ini"), [w])
        jd = os.path.join(w, "job")
        for f in ("io500.sh", "hosts", "config.ini", "mpi.txt", "hardware.json", "hardware/node0.txt",
                  "hardware/node1.txt", "roce_env.node0.sh", "roce_env.node1.sh"):
            self.assertTrue(os.path.exists(os.path.join(jd, f)), f)
        sh = open(os.path.join(jd, "io500.sh")).read()
        for secret in ("nope", "AWS_ACCESS", "GITHUB_TOKEN", "SECRET"):
            self.assertNotIn(secret, sh)
        self.assertNotIn("HOME=", sh)
        self.assertIn("export FI_PROVIDER=efa", sh)
        self.assertIn("ROCEPOOL_MDT_LOG=/nvmedata/mdt.log", sh)       # the local server's own settings
        self.assertIn("root@10.0.0.2", sh)                             # the remote one, as ssh'd
        self.assertIn("/m/bin/mpiexec -f", sh)
        self.assertIn("grep -q '^READY'", sh)
        r = subprocess.run(["bash", "-n", os.path.join(jd, "io500.sh")], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        hw = json.load(open(os.path.join(jd, "hardware.json")))
        self.assertEqual([h["node"] for h in hw], [0, 1])
        self.assertEqual(hw[1]["cluster_ip"], "10.0.0.2")
        if not any(n["speed_gbps"] for n in hw[0]["nics"]):  # no link speed here: the declared one
            self.assertEqual((hw[0]["nic_gbps"], hw[0]["nic_gbps_source"]), (50.0, "AWS: 50 Gigabit"))
        self.assertEqual(job["hardware"], hw)
        # the bundle carries it
        os.makedirs(os.path.join(w, "results"))
        open(os.path.join(w, "results", "result.txt"), "w").write("x\n")
        from unittest import mock
        with mock.patch.object(io500_run, "IO500_SRC", w):
            sb = io500_run.submission_bundle(w, os.path.join(w, "config.ini"), {"hardware": hw}, [], {})
        self.assertTrue(os.path.exists(os.path.join(sb["dir"], "job", "io500.sh")))
        self.assertIn("job/hardware/node1.txt", open(os.path.join(sb["dir"], "SHA256SUMS")).read())
        self.assertEqual(json.load(open(os.path.join(sb["dir"], "rocepool-system.json")))["hardware"], hw)


class MpiNodeCheckTests(unittest.TestCase):
    """io500_run.mpi_node_check: IOR/mdtest shift their read-back by the
    ranks MPI says share node 0 -- with ch3:sock that was 1 rank, not one
    node (gh-41438027754: 31 of 32 ranks read their own host's data)"""

    def fake_mpi(self, report: str) -> str:
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        b = os.path.join(d, "bin")
        os.makedirs(b)
        open(os.path.join(b, "mpiexec"), "w").write(f"#!/bin/sh\nprintf '{report}'\n")
        os.chmod(os.path.join(b, "mpiexec"), 0o755)
        return b

    def check(self, report, **kw):
        from unittest import mock
        from tools import io500_run
        b = self.fake_mpi(report)
        with mock.patch("tools.bench_ior.ensure_shared_check", return_value="/probe"):
            return io500_run.mpi_node_check(b, ["-f", "hosts"], kw.get("ranks", 4), 2, 2, {}, b)

    def test_grouping(self):
        ok = self.check("RP_RANK 1 h0 2\\nRP_RANK 0 h0 2\\nRP_RANK 2 h1 2\\nRP_RANK 3 h1 2\\n"
                        "RP_SHARED world=4 nodes=2 min=2 max=2\\n")
        self.assertTrue(ok["ok"], ok)
        self.assertEqual(ok["ranks"][0], [0, "h0", 2])
        # what ch3:sock gave: every rank its own node
        bad = self.check("RP_SHARED world=4 nodes=4 min=1 max=1\\n")
        self.assertFalse(bad["ok"])
        self.assertIn("shift the read-back by 1 rank", bad["why"])
        self.assertFalse(self.check("mpiexec: cannot connect\\n")["ok"])


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class SharedProbeTests(unittest.TestCase):
    """the bundled MPICH (tools/bench_ior.ensure_mpi) reports its grouping:
    ch3:sock, as in the accepted SC26 run, puts each rank in a node of its own"""

    def test_bundled_mpich_groups_one_host(self):
        from tools import bench_ior
        b = os.path.join(bench_ior.MPICH_PREFIX, "bin")
        if bench_ior.mpich_device(b) != bench_ior.MPICH_DEVICE:
            self.skipTest(f"bundled MPICH not built as {bench_ior.MPICH_DEVICE} here")
        exe = bench_ior.ensure_shared_check(b)
        r = subprocess.run([os.path.join(b, "mpiexec"), "-n", "4", exe], capture_output=True, text=True, timeout=120)
        self.assertIn("RP_SHARED world=4 nodes=4 min=1 max=1", r.stdout, r.stdout + r.stderr)


class MpichVersionEnvTests(unittest.TestCase):
    """ensure_mpi asks mpichversion about THIS install: with LD_LIBRARY_PATH
    naming another MPI's lib/ it reported that one, and every run rebuilt
    MPICH and IO500 (seen in a local A/B that swapped libmpi)"""

    def test_ignores_ld_library_path(self):
        from unittest import mock
        from tools import bench_ior
        b = os.path.join(bench_ior.MPICH_PREFIX, "bin")
        if not os.path.exists(os.path.join(b, "mpichversion")):
            self.skipTest("bundled MPICH not built here")
        own = bench_ior.mpich_configure(b)
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        # a stand-in "other MPI": a libmpi.so.12 that is not loadable fails
        # mpichversion outright if it is picked up
        open(os.path.join(d, "libmpi.so.12"), "w").write("not a library")
        with mock.patch.dict(os.environ, {"LD_LIBRARY_PATH": d}):
            self.assertEqual(bench_ior.mpich_configure(b), own)
            self.assertEqual(bench_ior.mpich_device(b), bench_ior.MPICH_DEVICE)


class AssignRailsTests(unittest.TestCase):
    """io500_run.assign_rails: one rail per EFA device (hpc6id.32xlarge: 2)"""

    def servers(self, nodes=2, per=2):
        return [{"kind": k, "node": n} for k in ("mdt", "ost") for _ in range(per) for n in range(nodes)]

    def test_one_device_changes_nothing(self):
        from tools.io500_run import assign_rails
        sv = self.servers()
        self.assertEqual(assign_rails(sv, [{"efa_devices": 1}, {"efa_devices": 1}], 2), 1)
        self.assertFalse(any("env" in s for s in sv))
        self.assertEqual(assign_rails(sv, [], 1), 1)

    def test_numa_hosts_serve_on_the_local_device(self):
        from tools.io500_run import assign_rails
        sv = self.servers()
        self.assertEqual(assign_rails(sv, [{"efa_devices": 2}, {"efa_devices": 2}], 2), 2)
        self.assertEqual({s["env"]["ROCE_OFI_RAIL"] for s in sv}, {"numa"})

    def test_without_numa_the_servers_take_turns(self):
        from tools.io500_run import assign_rails
        sv = self.servers(nodes=1, per=2)
        self.assertEqual(assign_rails(sv, [{"efa_devices": 2}], 1), 2)
        self.assertEqual([(s["kind"], s["env"]["ROCE_OFI_RAIL"]) for s in sv],
                         [("mdt", "0"), ("mdt", "1"), ("ost", "0"), ("ost", "1")])

    def test_the_fewest_devices_win(self):
        from tools.io500_run import assign_rails
        self.assertEqual(assign_rails(self.servers(), [{"efa_devices": 2}, {"efa_devices": 1}], 2), 1)

    def test_remote_servers_get_their_rail(self):
        from tools.cluster import Node
        cmd = Node(1, "10.0.0.2", peer="root@10.0.0.2").wrap(["true"], env={"ROCE_OFI_RAIL": "numa", "OTHER": "x"})
        self.assertIn("ROCE_OFI_RAIL=numa", cmd[-1])
        self.assertNotIn("OTHER=x", cmd[-1])
