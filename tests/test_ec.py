"""Erasure-coded files (ROCEPOOL_EC_K, roce/native/rocepool_fs.c): every k
stripes of a file under a matching path have a parity stripe, the k+1 of them
on different servers. What must hold: the bytes read back the same with every
server up; with one OST process killed every byte still comes back, rebuilt
from the rest of its group -- after sequential writes (parity folded as the
bytes go by), and after the cases that make a group's parity from its stripes
again (a write into the middle, an append that does not end on a stripe, a
truncate); files outside the path are not coded.

With every OST one of a pair (primary and standby, tests/test_replication.py)
the pair carries the two-copy files and not the coded stripes: when a standby
takes over, the coded stripes that were on its primary come from their
groups, the other files from the standby itself. Bytes changed in place in a
group with such a missing member put the member back first; a server that
was the primary before and takes over again does not serve the coded stripes
it still had from then."""
import os
import shutil
import subprocess
import sys
import json
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import test_durability as td  # noqa: E402

WRITE = r"""
import os, sys, hashlib
root, seed = sys.argv[1], int(sys.argv[2])
def blob(n, s):
    out = bytearray()
    i = 0
    while len(out) < n:
        out += hashlib.sha256(b"%d:%d" % (s, i)).digest() * 4096
        i += 1
    return bytes(out[:n])
os.makedirs(root + "/ec", exist_ok=True)
os.makedirs(root + "/plain", exist_ok=True)
MB = 1 << 20
a = blob(10 * MB + 123457, seed)
with open(root + "/ec/a", "wb") as f:              # sequential, 2 MiB at a time: parity folded
    for o in range(0, len(a), 2 * MB):
        f.write(a[o:o + 2 * MB])
b = bytearray(blob(7 * MB, seed + 1))
with open(root + "/ec/b", "wb") as f:
    f.write(bytes(b))
with open(root + "/ec/b", "r+b") as f:             # into the middle, across a stripe boundary
    patch = blob(300000, seed + 2)
    f.seek(3 * MB - 1000); f.write(patch)
    b[3 * MB - 1000:3 * MB - 1000 + len(patch)] = patch
with open(root + "/ec/b", "ab") as f:              # an append that ends inside a stripe
    tail = blob(1234567, seed + 3)
    f.write(tail); b += tail
c = blob(9 * MB, seed + 4)
with open(root + "/ec/c", "wb") as f:
    f.write(c)
os.truncate(root + "/ec/c", 5 * MB + 4321)         # the end moves into the middle of a group
with open(root + "/plain/p", "wb") as f:
    f.write(blob(3 * MB, seed + 5))
for name, want in (("a", a), ("b", bytes(b)), ("c", c[:5 * MB + 4321])):
    got = open(root + "/ec/" + name, "rb").read()
    assert got == want, (name, len(got), len(want))
    print("SUM", name, hashlib.sha256(want).hexdigest())
"""

READ = r"""
import sys, hashlib
root = sys.argv[1]
for name in sys.argv[2:]:
    print("SUM", name, hashlib.sha256(open(root + "/ec/" + name, "rb").read()).hexdigest())
"""


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class ErasureCodingTests(unittest.TestCase):
    port = 26100

    @classmethod
    def setUpClass(cls):
        from roce.native.build_lib import ensure_intercept_lib, ensure_softverbs_lib
        cls.lib = ensure_softverbs_lib()
        cls.icp = ensure_intercept_lib()
        cls.tmp = tempfile.mkdtemp()
        # five OSTs, each a process of its own (so that one can be killed); the first side has the MDTs
        cls.sides = []
        for i in range(5):
            d = os.path.join(cls.tmp, f"s{i}")
            os.makedirs(d)
            s = td._Servers(cls.lib, d, cls.port + 40 * i, nm=2 if i == 0 else 1, no=1,
                            env={"ROCEPOOL_EC_K": "3", "ROCEPOOL_EC_MATCH": "ec/", "ROCEPOOL_OST_EC_FRESH": "1"})
            s.start()
            del s.env["ROCEPOOL_OST_EC_FRESH"]  # what a launcher says once, when it creates the cluster
            cls.sides.append(s)
        cls.penv = dict(os.environ, ROCE_TRANSPORT_LIB=cls.lib, PYTHONPATH=ROOT, LD_PRELOAD=cls.icp,
                        ROCEPOOL_PREFIX=os.path.join(cls.tmp, "rp"), ROCEPOOL_MDTS=cls.sides[0].mdts,
                        ROCEPOOL_OSTS=",".join(s.osts for s in cls.sides), ROCEPOOL_ATTR_TTL="3",
                        ROCEPOOL_EC_K="3", ROCEPOOL_EC_MATCH="ec/", ROCEPOOL_EC_STATS="1")

    @classmethod
    def tearDownClass(cls):
        for s in cls.sides:
            s.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_py(self, code, *args, timeout=300):
        r = subprocess.run([sys.executable, "-c", code, self.penv["ROCEPOOL_PREFIX"], *args], capture_output=True,
                           text=True, env=self.penv, timeout=timeout, cwd=self.tmp)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-3000:])
        return {l.split()[1]: l.split()[2] for l in r.stdout.splitlines() if l.startswith("SUM ")}, r.stderr

    @staticmethod
    def stats(err):
        line = [l for l in err.splitlines() if "rocepool: ec parity_writes=" in l][-1]
        return {k: int(v) for k, v in (x.split("=") for x in line.split()[2:])}

    def test_z_a_replaced_server_is_rebuilt(self):
        want, _ = self.run_py(WRITE, "23")
        lost = self.sides[2]
        lost.kill()
        for n in os.listdir(lost.d):  # a new, empty server in its place
            os.remove(os.path.join(lost.d, n))
        lost.start()                  # nothing said to it: empty, and not a new cluster
        got, err = self.run_py(READ, "a", "b", "c")  # it says what it does not have: read through the groups
        self.assertEqual(got, want)
        self.assertGreater(self.stats(err)["rebuilt_reads"], 0)
        # written to and restarted before it is rebuilt: still not taken for whole
        self.run_py(WRITE.replace('"/ec/a"', '"/ec/later"').split('b = bytearray')[0], "31")
        lost.kill()
        lost.start()
        got, err = self.run_py(READ, "a", "b", "c")
        self.assertEqual(got, want)
        self.assertGreater(self.stats(err)["rebuilt_reads"], 0)
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "ec_repair.py"), "--prefix",
                            self.penv["ROCEPOOL_PREFIX"], "--lib", self.icp, self.penv["ROCEPOOL_PREFIX"] + "/ec"],
                           capture_output=True, text=True, env={k: v for k, v in self.penv.items() if k != "LD_PRELOAD"},
                           timeout=300)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("errors=0", r.stdout)
        repaired = int(r.stdout.split("repaired=")[1].split()[0])
        self.assertGreater(repaired, 0)
        self.assertIn("told to 5 of 5 servers", r.stdout)
        self.assertTrue(any(n.endswith(".ec_member") for n in os.listdir(lost.d)), os.listdir(lost.d))
        lost.kill()                       # a member now, and after a restart too
        lost.start()
        for victim in (0, 4):             # now another one may go: the rebuilt stripes carry their groups
            if victim == 0:
                continue                  # side 0 has the MDTs
            self.sides[victim].kill()
            try:
                got, _ = self.run_py(READ, "a", "b", "c")
                self.assertEqual(got, want, f"after the rebuild, OST {victim} away")
            finally:
                self.sides[victim].start()

    def test_sequential_writes_fold_the_parity(self):
        code = WRITE.split('b = bytearray')[0] + 'print("SUM a", hashlib.sha256(a).hexdigest())\n'
        code = code.replace('"/ec/a"', '"/ec/seq"')
        _, err = self.run_py(code, "11")
        st = self.stats(err)
        self.assertEqual(st["parity_writes"], 4)   # 11 stripes, k = 3: three whole groups and the last
        self.assertEqual(st["recomputed"], 1)      # only the last: it ends inside a stripe

    def test_every_byte_survives_any_one_server(self):
        want, err = self.run_py(WRITE, "7")
        self.assertIn("erasure coding 3+1 over 5 OSTs", err)
        self.assertEqual(sorted(want), ["a", "b", "c"])
        st = self.stats(err)
        # a: 3 whole groups folded as written, its last (a part of a stripe) made from the stripes; b and c: a few more
        self.assertGreaterEqual(st["parity_writes"], 3 + 1)
        self.assertLessEqual(st["recomputed"], 8)
        self.assertEqual(st["rebuilt_reads"], 0)
        for victim in (1, 3, 4):  # one OST away at a time: every file read through its groups
            self.sides[victim].kill()
            try:
                got, err = self.run_py(READ, "a", "b", "c")
                self.assertEqual(got, want, f"OST {victim} away")
                self.assertGreater(self.stats(err)["rebuilt_reads"], 0)
            finally:
                self.sides[victim].start()
        got, _ = self.run_py(READ, "a", "b", "c")
        self.assertEqual(got, want)


PLAIN = r"""
import sys, hashlib
print("SUM p", hashlib.sha256(open(sys.argv[1] + "/plain/p", "rb").read()).hexdigest())
"""

CHANGE = r"""
import os, sys, hashlib
root = sys.argv[1]
MB = 1 << 20
for name in ("a", "b"):
    cur = bytearray(open(root + "/ec/" + name, "rb").read())
    for at in range(MB // 2, len(cur) - 70000, 2 * MB + 4099):   # into every group, across the servers
        patch = hashlib.sha256(b"%s:%d" % (name.encode(), at)).digest() * 2000
        with open(root + "/ec/" + name, "r+b") as f:
            f.seek(at); f.write(patch)
        cur[at:at + len(patch)] = patch
    assert open(root + "/ec/" + name, "rb").read() == bytes(cur), name
    print("SUM", name, hashlib.sha256(bytes(cur)).hexdigest())
os.truncate(root + "/ec/c", 4 * MB + 999)
print("SUM c", hashlib.sha256(open(root + "/ec/c", "rb").read()).hexdigest())
"""


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class ErasureCodingPairTests(unittest.TestCase):
    """five OSTs, each a pair of processes (primary | standby); the first pair has the MDTs"""
    port = 27300
    N = 5

    @classmethod
    def setUpClass(cls):
        from roce.native.build_lib import ensure_intercept_lib, ensure_softverbs_lib
        cls.lib = ensure_softverbs_lib()
        cls.icp = ensure_intercept_lib()

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.a, self.b = [], []
        ec = {"ROCEPOOL_EC_K": "3", "ROCEPOOL_EC_MATCH": "ec/"}
        for i in range(self.N):
            pa, pb, nm = self.port + 200 * i, self.port + 200 * i + 100, 2 if i == 0 else 1
            for side, port, peer, role in ((self.b, pb, pa, "standby"), (self.a, pa, pb, "primary")):
                d = os.path.join(self.tmp, f"{role[0]}{i}")
                os.makedirs(d)
                env = {"ROCEPOOL_MDT_REPLICAS": ",".join(f"127.0.0.1:{peer + j}" for j in range(nm)),
                       "ROCEPOOL_OST_REPLICAS": f"127.0.0.1:{peer + 50}", "ROCEPOOL_REPL_ROLE": role,
                       "ROCEPOOL_OST_EC_FRESH": "1", **ec}
                s = td._Servers(self.lib, d, port, nm=nm, no=1, env=env)
                s.start()
                del s.env["ROCEPOOL_OST_EC_FRESH"]
                self.addCleanup(s.stop)
                side.append(s)
        p = self.port
        self.penv = dict(os.environ, ROCE_TRANSPORT_LIB=self.lib, PYTHONPATH=ROOT, LD_PRELOAD=self.icp,
                         ROCEPOOL_PREFIX=os.path.join(self.tmp, "rp"),
                         ROCEPOOL_MDTS=",".join(f"127.0.0.1:{p + j}|127.0.0.1:{p + 100 + j}" for j in range(2)),
                         ROCEPOOL_OSTS=",".join(f"127.0.0.1:{p + 200 * i + 50}|127.0.0.1:{p + 200 * i + 150}"
                                                for i in range(self.N)),
                         ROCEPOOL_ATTR_TTL="0", ROCEPOOL_FAILOVER_S="30", ROCEPOOL_EC_STATS="1", **ec)

    run_py = ErasureCodingTests.run_py
    stats = staticmethod(ErasureCodingTests.stats)

    def ost(self, side, i):
        return td._stats(self.lib, side[i].osts)

    def wait(self, what, ok, timeout=60):
        t0 = time.monotonic()
        last = None
        while time.monotonic() - t0 < timeout:
            try:
                last = ok()
                if last is True:
                    return
            except Exception as e:  # a server on its way up or down
                last = repr(e)
            time.sleep(0.1)
        self.fail(f"{what}: {last}")

    def synced(self, i):
        r = self.ost(self.a, i)["repl"]
        return (r["role"] == "primary" and r["in_sync"] and r["queued"] == 0 and not r["resyncing"]
                and r["inflight"] == 0) or json.dumps(r)

    def repair(self):
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "ec_repair.py"), "--prefix",
                            self.penv["ROCEPOOL_PREFIX"], "--lib", self.icp, self.penv["ROCEPOOL_PREFIX"] + "/ec"],
                           capture_output=True, text=True, env={k: v for k, v in self.penv.items() if k != "LD_PRELOAD"},
                           timeout=300)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("errors=0", r.stdout)
        return int(r.stdout.split("repaired=")[1].split()[0])

    def test_a_standby_that_takes_over_has_the_coded_stripes_rebuilt(self):
        want, _ = self.run_py(WRITE, "41")
        plain, _ = self.run_py(PLAIN)
        for i in range(self.N):
            self.wait(f"pair {i} in sync", lambda i=i: self.synced(i))
        # the pair carried the two-copy file and nothing of the coded ones
        prim = sum(self.ost(self.a, i)["objects"] for i in range(self.N))
        stby = sum(self.ost(self.b, i)["objects"] for i in range(self.N))
        self.assertEqual(stby, 3, "the standbys hold the 3 stripes of plain/p")
        self.assertGreater(prim, 20)
        v = 2
        self.a[v].kill()
        self.wait("the standby took over", lambda: self.ost(self.b, v)["repl"]["role"] == "primary")
        got, err = self.run_py(READ, "a", "b", "c")      # its coded stripes: from their groups
        self.assertEqual(got, want)
        self.assertGreater(self.stats(err)["rebuilt_reads"], 0)
        self.assertEqual(self.run_py(PLAIN)[0], plain)   # the two-copy file: from the standby itself
        # bytes changed in place while the member is missing: put back first, so nothing is lost with it
        want2, err = self.run_py(CHANGE)
        self.assertGreater(self.stats(err)["repaired"], 0)
        got, _ = self.run_py(READ, "a", "b", "c")
        self.assertEqual(got, want2)
        # the old primary back (a standby now, with the coded stripes it had: old ones), the new one gone
        self.a[v].start()
        self.wait("the old primary is the standby", lambda: self.ost(self.a, v)["repl"]["role"] == "standby")
        self.wait("in sync again", lambda: (lambda r: r["role"] == "primary" and bool(r["in_sync"]) and r["queued"] == 0
                                            and not r["resyncing"])(self.ost(self.b, v)["repl"]))
        self.b[v].kill()
        self.wait("the old primary took over again", lambda: self.ost(self.a, v)["repl"]["role"] == "primary")
        got, _ = self.run_py(READ, "a", "b", "c")        # not the bytes it had from before
        self.assertEqual(got, want2)
        self.assertEqual(self.run_py(PLAIN)[0], plain)
        self.assertGreater(self.repair(), 0)
        other = 4                                        # rebuilt: now another pair's primary may go
        self.a[other].kill()
        self.wait("the other standby took over", lambda: self.ost(self.b, other)["repl"]["role"] == "primary")
        got, _ = self.run_py(READ, "a", "b", "c")
        self.assertEqual(got, want2)


if __name__ == "__main__":
    unittest.main()
