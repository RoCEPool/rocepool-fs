"""The global address client library (roce/native/rocepool_ga.h, Python
roce/ga.py) over the OSTs' global address regions (OP_GA in
rocepool_servers.c): the memory of all the OSTs as one address space,
read into and written from GPU memory by address.

No GPU here: ROCEPOOL_DEV_EMU=1, the emulated device whose memory faults on
any CPU access (a byte the CPU copied would crash the test) and which the
RDMA emulator reaches through its dma-buf registration. Native OSTs; every
scenario in a fresh process.

Checked:
- alloc / lookup by name from another process / free; addresses encode
  OST, region and offset; names land on the OST they hash to;
- a read is one-sided (bytes counted as read_direct, no RPC) into device
  memory; a write is pulled by the OST out of device memory;
- reads and writes at any offset, across many regions on all OSTs in
  parallel (mread / mwrite), every byte right;
- bounds: past a region's end is -ERANGE, nothing written;
- a freed region: a cached address reads an error, never other bytes, even
  after its memory is handed out again;
- the OST's limit (ROCEPOOL_OST_GA_MIB) is -ENOSPC; exclusive alloc of an
  existing name is -EEXIST;
- without a one-sided path for the buffer (ROCEPOOL_GDS_BOUNCE=1) the same
  calls work through host memory and RPCs.
Signalling (SignalTests): a writer's write_notify and a reader's wait in two
live processes, every round's bytes whole when the count says so, waits
one-sided (no RPC); adds atomic under four processes at once; errors.
Asynchronous transfers (AsyncTests, an OST whose writes take 50 ms):
requests run in parallel and overlap the caller's work, done() before
wait(), per-transfer status, one notification per batch and none when a
transfer failed.
"""
import json
import os
import shutil
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PRELUDE = r"""
import errno, json, os, random, sys
sys.path.insert(0, {root!r})
from roce.ga import GlobalMemory, split_address, make_address
from roce.kv import EmulatedDevice
ga = GlobalMemory({osts!r}.split(","))
dev = EmulatedDevice()
R = {{}}
def pattern(seed, n):
    return random.Random(seed).randbytes(n)
"""


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class GlobalAddressTests(unittest.TestCase):
    port = 23720
    direct = os.environ.get("ROCEPOOL_BACKEND", "softverbs") == "softverbs"  # libfabric tcp: no FI_HMEM

    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_kv_lib, ensure_softverbs_lib
        cls.env = dict(os.environ, ROCE_TRANSPORT_LIB=ensure_softverbs_lib(), ROCEPOOL_KV_LIB=ensure_kv_lib()[0],
                       PYTHONPATH=ROOT, ROCEPOOL_DEV_EMU="1", ROCEPOOL_OST_GA_MIB="64")
        cls.srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"),
                                    ROOT, str(cls.port), "0", "4"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   text=True, env=cls.env)
        cls.osts = cls.srv.stdout.readline().split()[-1]

    @classmethod
    def tearDownClass(cls):
        cls.srv.stdin.close()
        cls.srv.wait(timeout=20)

    def run_py(self, body: str, **env) -> dict:
        code = PRELUDE.format(root=ROOT, osts=self.osts) + body + "\nprint('RESULT ' + json.dumps(R))\n"
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=300,
                             env=dict(self.env, **env))
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        line = next(l for l in out.stdout.splitlines() if l.startswith("RESULT "))
        return json.loads(line[7:])

    def test_write_read_by_address_one_sided(self):
        r = self.run_py("""
base = ga.alloc(4 << 20, name="t-basic")
R["parts"] = list(split_address(base))
p = dev.alloc(4 << 20)
buf = ga.register_device(p, 4 << 20)
R["direct"] = buf.direct
data = pattern(1, 1 << 20)
dev.write(p, data)
buf.write(base + 12345, offset=0, length=len(data))        # GPU -> region (the OST pulls)
s0 = ga.stats()
buf.read(base + 12345, offset=2 << 20, length=len(data))   # region -> GPU, one RDMA READ
s1 = ga.stats()
R["same"] = dev.read(p + (2 << 20), len(data)) == data
R["rpcs_for_read"] = s1["rpcs"] - s0["rpcs"]
R["read_direct"] = s1["read_direct"] - s0["read_direct"]
R["write_direct"] = s1["write_direct"]
# a second process finds it by name and reads the same bytes
R["size"] = ga.size(base)
""")
        self.assertEqual(r["direct"], self.direct)
        self.assertEqual(r["parts"][2], 0)
        self.assertTrue(r["same"])
        if self.direct:
            self.assertEqual(r["rpcs_for_read"], 0)       # the descriptor was cached at alloc
            self.assertEqual(r["read_direct"], 1 << 20)
            self.assertEqual(r["write_direct"], 1 << 20)
        self.assertEqual(r["size"], 4 << 20)
        r = self.run_py("""
addr, size = ga.lookup("t-basic")
p = dev.alloc(1 << 20)
buf = ga.register_device(p, 1 << 20)
buf.read(addr + 12345, offset=0, length=1 << 20)
R["same"] = dev.read(p, 1 << 20) == pattern(1, 1 << 20)
R["size"] = size
R["direct"] = ga.stats()["read_direct"]
ga.free(addr)
try:
    ga.lookup("t-basic"); R["gone"] = False
except FileNotFoundError:
    R["gone"] = True
""")
        self.assertEqual((r["same"], r["size"], r["gone"]), (True, 4 << 20, True))
        self.assertEqual(r["direct"], (1 << 20) if self.direct else 0)

    def test_many_regions_on_all_osts_in_parallel(self):
        r = self.run_py("""
regions = [ga.alloc(1 << 20, name=f"t-many-{i}") for i in range(16)]
R["osts"] = sorted({split_address(a)[0] for a in regions})
n = 64
p = dev.alloc(n * 65536)
buf = ga.register_device(p, n * 65536)
rnd = random.Random(7)
addrs = [regions[i % 16] + rnd.randrange(0, (1 << 20) - 65536) for i in range(n)]
lens = [rnd.randrange(1, 65536) for _ in range(n)]
blob = b"".join(pattern(i, 65536) for i in range(n))
dev.write(p, blob)
R["w"] = buf.mwrite(addrs, offsets=[i * 65536 for i in range(n)], lengths=lens)
# overlapping writes between transfers would make the expected bytes ambiguous: check them one by one
p2 = dev.alloc(n * 65536)
buf2 = ga.register_device(p2, n * 65536)
ok = 0
for i in range(n):
    buf.write(addrs[i], offset=i * 65536, length=lens[i])
    buf2.read(addrs[i], offset=0, length=lens[i])
    ok += dev.read(p2, lens[i]) == blob[i * 65536:i * 65536 + lens[i]]
R["ok"] = ok
R["r"] = buf2.mread(addrs[:8], offsets=[i * 65536 for i in range(8)], lengths=[4096] * 8)
for a in regions:
    ga.free(a)
""")
        self.assertEqual(r["osts"], [0, 1, 2, 3])
        self.assertEqual(r["w"], [0] * 64)
        self.assertEqual(r["ok"], 64)
        self.assertEqual(r["r"], [0] * 8)

    def test_bounds_and_errors(self):
        r = self.run_py("""
a = ga.alloc(8192, name="t-bounds")
p = dev.alloc(65536)
buf = ga.register_device(p, 65536)
dev.write(p, b"\\x55" * 65536)
def code(f):
    try:
        f(); return 0
    except OSError as e:
        return -e.errno
R["past_end_w"] = code(lambda: buf.write(a + 8000, offset=0, length=200))
R["past_end_r"] = code(lambda: buf.read(a + 8192, offset=0, length=1))
R["last_byte"] = code(lambda: buf.read(a + 8191, offset=0, length=1))
R["exists"] = code(lambda: ga.alloc(8192, name="t-bounds", exclusive=True))
R["reopen"] = ga.alloc(4096, name="t-bounds") == a          # existing and big enough: the same region
R["smaller"] = code(lambda: ga.alloc(1 << 20, name="t-bounds"))
R["too_big"] = code(lambda: ga.alloc(1 << 41))
R["nospace"] = code(lambda: ga.alloc(80 << 20, ost=0))      # ROCEPOOL_OST_GA_MIB=64
R["no_region"] = code(lambda: buf.read(make_address(0, 999, 0), offset=0, length=8))
R["bad_ost"] = code(lambda: buf.read(make_address(9, 1, 0), offset=0, length=8))
ga.free(a)
""")
        import errno
        self.assertEqual(r["past_end_w"], -errno.ERANGE)
        self.assertEqual(r["past_end_r"], -errno.ERANGE)
        self.assertEqual(r["last_byte"], 0)
        self.assertEqual(r["exists"], -errno.EEXIST)
        self.assertTrue(r["reopen"])
        self.assertEqual(r["smaller"], -errno.ERANGE)
        self.assertEqual(r["too_big"], -errno.ERANGE)
        self.assertEqual(r["nospace"], -errno.ENOSPC)
        self.assertEqual(r["no_region"], -errno.ENOENT)
        self.assertEqual(r["bad_ost"], -errno.EINVAL)

    def test_a_freed_region_never_returns_other_bytes(self):
        r = self.run_py("""
a = ga.alloc(1 << 20, name="t-freed", ost=1)
p = dev.alloc(1 << 20)
buf = ga.register_device(p, 1 << 20)
dev.write(p, b"\\xaa" * (1 << 20))
buf.write(a, offset=0, length=1 << 20)
buf.read(a, offset=0, length=4096)             # cached descriptor
# another client frees it and allocates others on the same OST, written with other bytes
other = GlobalMemory({osts!r}.split(","))
ob = other.register_device(p, 1 << 20)
other.free(a)
dev.write(p, b"\\x11" * (1 << 20))
news = [other.alloc(1 << 20, ost=1) for _ in range(4)]
for n in news:
    ob.write(n, offset=0, length=1 << 20)
dev.write(p, b"\\x00" * (1 << 20))
try:
    buf.read(a, offset=0, length=4096)
    R["read"] = dev.read(p, 4096).hex()[:8]
except OSError as e:
    R["read"] = -e.errno
for n in news:
    other.free(n)
""".replace("{osts!r}", repr(self.osts)))
        import errno
        self.assertIn(r["read"], (-errno.ENOENT, -errno.EIO))

    def test_through_host_memory_when_not_direct(self):
        r = self.run_py("""
a = ga.alloc(1 << 20, name="t-bounce")
p = dev.alloc(1 << 20)
buf = ga.register_device(p, 1 << 20)
R["direct"] = buf.direct
data = pattern(3, 300000)
dev.write(p, data)
buf.write(a + 100, offset=0, length=len(data))
buf.read(a + 100, offset=500000, length=len(data))
R["same"] = dev.read(p + 500000, len(data)) == data
R["stats"] = ga.stats()
ga.free(a)
""", ROCEPOOL_GDS_BOUNCE="1")
        self.assertFalse(r["direct"])
        self.assertTrue(r["same"])
        self.assertEqual(r["stats"]["read_direct"], 0)
        self.assertEqual(r["stats"]["read_rpc"], 300000)
        self.assertEqual(r["stats"]["write_bounced"], 300000)

    def test_host_buffers(self):
        r = self.run_py("""
import ctypes
a = ga.alloc(1 << 16, name="t-host")
hb = ctypes.create_string_buffer(1 << 16)
buf = ga.register_host(ctypes.addressof(hb), 1 << 16)
hb.raw = pattern(9, 1 << 16)
buf.write(a, offset=0, length=1 << 16)
ctypes.memset(hb, 0, 1 << 16)
buf.read(a, offset=0, length=1 << 16)
R["same"] = hb.raw == pattern(9, 1 << 16)
R["direct"] = buf.direct
ga.free(a)
""")
        self.assertEqual((r["same"], r["direct"]), (True, True))



class SignalTests(GlobalAddressTests):
    port = 23760

    # the base class's scenarios run once, there
    test_write_read_by_address_one_sided = test_many_regions_on_all_osts_in_parallel = None
    test_bounds_and_errors = test_a_freed_region_never_returns_other_bytes = None
    test_through_host_memory_when_not_direct = test_host_buffers = None

    def popen_py(self, body: str, **env) -> subprocess.Popen:
        code = PRELUDE.format(root=ROOT, osts=self.osts) + body + "\nprint('RESULT ' + json.dumps(R), flush=True)\n"
        return subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, env=dict(self.env, **env))

    def result(self, p: subprocess.Popen) -> dict:
        out, err = p.communicate(timeout=300)
        self.assertEqual(p.returncode, 0, out + err)
        return json.loads(next(l for l in out.splitlines() if l.startswith("RESULT "))[7:])

    def test_write_notify_then_wait_between_processes(self):
        # Two live processes. The writer fills a 256 KiB slot (two slots,
        # alternating) with round k's bytes, then bumps the count at flag+8
        # (write_notify). The reader waits for count k, reads the slot,
        # checks it is round k's bytes whole -- never a mix -- and
        # acknowledges at flag+16, so the writer reuses a slot only once it
        # was read.
        self.run_py("""
ga.alloc(1 << 20, name="sig-data")
ga.alloc(4096, name="sig-flag")
""")
        reader = self.popen_py("""
data, _ = ga.lookup("sig-data"); flag, _ = ga.lookup("sig-flag")
p = dev.alloc(1 << 18)
buf = ga.register_device(p, 1 << 18)
s0 = ga.stats()
ok = 0
for k in range(1, 41):
    ga.wait(flag + 8, k, timeout=60)
    buf.read(data + (k % 2) * (1 << 18), offset=0, length=1 << 18)
    ok += dev.read(p, 1 << 18) == pattern(k, 1 << 18)
    ga.add(flag + 16, 1)
s1 = ga.stats()
R["ok"] = ok
R["rpcs"] = s1["rpcs"] - s0["rpcs"]
""")
        writer = self.popen_py("""
data, _ = ga.lookup("sig-data"); flag, _ = ga.lookup("sig-flag")
p = dev.alloc(1 << 18)
buf = ga.register_device(p, 1 << 18)
for k in range(1, 41):
    if k > 2:   # the slot was last written in round k-2: read by now?
        ga.wait(flag + 16, k - 2, timeout=60)
    dev.write(p, pattern(k, 1 << 18))
    buf.write_notify(data + (k % 2) * (1 << 18), offset=0, length=1 << 18, counter=flag + 8)
R["final"] = ga.load(flag + 8)
""")
        r, w = self.result(reader), self.result(writer)
        self.assertEqual(w["final"], 40)
        self.assertEqual(r["ok"], 40)
        if self.direct:
            self.assertEqual(r["rpcs"], 40)   # the 40 acknowledgements; waits and reads are one-sided

    def test_adds_are_atomic(self):
        self.run_py('ga.alloc(4096, name="sig-ctr")')
        ps = [self.popen_py("""
c, _ = ga.lookup("sig-ctr")
R["seen"] = [ga.add(c, 1) for _ in range(300)]
""") for _ in range(4)]
        seen = [v for p in ps for v in self.result(p)["seen"]]
        self.assertEqual(sorted(seen), list(range(1, 1201)))   # every value once: no add lost or doubled
        r = self.run_py("""
c, _ = ga.lookup("sig-ctr")
R["load"] = ga.load(c)
R["big"] = ga.add(c, 1 << 40)
ga.free(c)
""")
        self.assertEqual((r["load"], r["big"]), (1200, 1200 + (1 << 40)))

    def test_counter_errors(self):
        r = self.run_py("""
import time
a = ga.alloc(64, name="sig-err")
def code(f):
    try:
        f(); return 0
    except TimeoutError:
        return "timeout"
    except OSError as e:
        return -e.errno
R["misaligned"] = code(lambda: ga.add(a + 4, 1))
R["misaligned_load"] = code(lambda: ga.load(a + 12))
R["last_word"] = code(lambda: ga.add(a + 56, 1))
R["past_end"] = code(lambda: ga.add(a + 64, 1))
t0 = time.monotonic()
R["timeout"] = code(lambda: ga.wait(a, 5, timeout=0.2))
R["waited"] = round(time.monotonic() - t0, 2)
p = dev.alloc(4096)
buf = ga.register_device(p, 4096)
R["notify_bad_write"] = code(lambda: buf.write_notify(a + 60, offset=0, length=8, counter=a))
R["count_after"] = ga.load(a)        # the failed write added nothing
ga.free(a)
R["freed"] = code(lambda: ga.add(a, 1))
R["freed_load"] = code(lambda: ga.load(a))
""")
        import errno
        self.assertEqual((r["misaligned"], r["misaligned_load"]), (-errno.EINVAL, -errno.EINVAL))
        self.assertEqual(r["last_word"], 0)
        self.assertEqual(r["past_end"], -errno.ERANGE)
        self.assertEqual(r["timeout"], "timeout")
        self.assertGreaterEqual(r["waited"], 0.2)
        self.assertLess(r["waited"], 2.0)
        self.assertEqual(r["notify_bad_write"], -errno.ERANGE)
        self.assertEqual(r["count_after"], 0)
        self.assertEqual(r["freed"], -errno.ENOENT)
        self.assertIn(r["freed_load"], (-errno.ENOENT, -errno.EIO))

    def test_counters_through_host_memory(self):
        r = self.run_py("""
a = ga.alloc(4096, name="sig-bounce")
p = dev.alloc(4096)
buf = ga.register_device(p, 4096)
dev.write(p, b"\\x42" * 4096)
buf.write_notify(a + 512, offset=0, length=1024, counter=a)
R["count"] = ga.wait(a, 1, timeout=10)
R["stats"] = ga.stats()
ga.free(a)
""", ROCEPOOL_GDS_BOUNCE="1")
        self.assertEqual(r["count"], 1)
        self.assertEqual(r["stats"]["read_direct"], 0)       # the counter read through an RPC
        self.assertGreaterEqual(r["stats"]["read_rpc"], 8)


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class AsyncTests(GlobalAddressTests):
    """an OST whose region writes each take 50 ms
    (ROCEPOOL_TEST_OST_GA_WRITE_DELAY_US): what overlaps shows in time"""
    port = 23800

    test_write_read_by_address_one_sided = test_many_regions_on_all_osts_in_parallel = None
    test_bounds_and_errors = test_a_freed_region_never_returns_other_bytes = None
    test_through_host_memory_when_not_direct = test_host_buffers = None

    @classmethod
    def setUpClass(cls):
        os.environ["ROCEPOOL_TEST_OST_GA_WRITE_DELAY_US"] = "50000"
        try:
            super().setUpClass()
        finally:
            del os.environ["ROCEPOOL_TEST_OST_GA_WRITE_DELAY_US"]

    def test_requests_overlap_and_run_in_parallel(self):
        r = self.run_py("""
import time
regions = [ga.alloc(1 << 20, name=f"as-{i}", ost=i % 4) for i in range(8)]
p = dev.alloc(8 << 20)
buf = ga.register_device(p, 8 << 20)
dev.write(p, b"".join(pattern(i, 1 << 20) for i in range(8)))
t0 = time.monotonic()
for i in range(8):
    buf.write(regions[i], offset=i << 20, length=1 << 20)
R["sync_s"] = time.monotonic() - t0
# the same 8 writes issued at once, while this process "computes" for 0.2 s
t0 = time.monotonic()
reqs = [buf.write_async(regions[i], offset=i << 20, length=1 << 20) for i in range(8)]
R["issue_s"] = time.monotonic() - t0
R["done_early"] = any(q.done() for q in reqs)
time.sleep(0.2)
for q in reqs:
    q.wait()
R["async_s"] = time.monotonic() - t0
# read back asynchronously into another buffer: every byte right
p2 = dev.alloc(8 << 20)
b2 = ga.register_device(p2, 8 << 20)
q = b2.mread_async(regions, offsets=[i << 20 for i in range(8)], lengths=[1 << 20] * 8)
R["read_st"] = q.wait()
R["read_ok"] = all(dev.read(p2 + (i << 20), 1 << 20) == pattern(i, 1 << 20) for i in range(8))
q = b2.read_async(regions[3] + 100, offset=0, length=1000)
R["done_after_wait"] = (q.wait(), q.done())
for a in regions:
    ga.free(a)
""")
        # sync: 8 x 50 ms one after another; async: in parallel, under the 0.2 s of "compute"
        self.assertGreater(r["sync_s"], 0.38, r)
        self.assertLess(r["issue_s"], 0.05, r)
        self.assertFalse(r["done_early"], r)
        self.assertLess(r["async_s"], 0.2 + 0.15, r)
        self.assertEqual(r["read_st"], [0] * 8)
        self.assertTrue(r["read_ok"])
        self.assertEqual(r["done_after_wait"], [[0], True])

    def test_batch_notification_and_failures(self):
        r = self.run_py("""
regions = [ga.alloc(1 << 16, name=f"asn-{i}", ost=i % 4) for i in range(4)]
flag = ga.alloc(4096, name="asn-flag")
p = dev.alloc(1 << 18)
buf = ga.register_device(p, 1 << 18)
dev.write(p, pattern(5, 1 << 18))
q = buf.mwrite_async(regions, offsets=[i << 16 for i in range(4)], lengths=[1 << 16] * 4, notify=flag)
R["before"] = ga.load(flag)          # the writes take 50 ms: not counted yet
R["st"] = q.wait()
R["after"] = ga.load(flag)           # one +1 for the whole batch
# a batch with one bad transfer: per-transfer status, no notification
q = buf.mwrite_async([regions[0], regions[1] + (1 << 16)], offsets=[0, 0], lengths=[100, 100], notify=flag)
R["bad_st"] = q.wait(raise_on_error=False)
try:
    buf.mwrite_async([regions[0], make_address(0, 999, 0)], offsets=[0, 0], lengths=[8, 8], notify=flag).wait()
    R["raised"] = None
except OSError as e:
    R["raised"] = -e.errno
R["after_bad"] = ga.load(flag)
q = buf.write_async(regions[2], offset=0, length=64, notify=flag, add=5)
q.wait()
R["single"] = ga.load(flag)
R["bad_addr"] = buf.mread_async([make_address(9, 1, 0)], offsets=[0], lengths=[8]).wait(raise_on_error=False)
R["empty"] = buf.mread_async([], offsets=[], lengths=[]).wait()
for a in regions + [flag]:
    ga.free(a)
""")
        import errno
        self.assertEqual((r["before"], r["st"], r["after"]), (0, [0] * 4, 1))
        self.assertEqual(r["bad_st"], [0, -errno.ERANGE])
        self.assertEqual(r["raised"], -errno.ENOENT)
        self.assertEqual(r["after_bad"], 1)
        self.assertEqual(r["single"], 6)
        self.assertEqual(r["bad_addr"], [-errno.EINVAL])
        self.assertEqual(r["empty"], [])

    def test_close_waits_for_transfers_in_flight(self):
        r = self.run_py("""
a = ga.alloc(1 << 16, name="as-close")
p = dev.alloc(1 << 16)
buf = ga.register_device(p, 1 << 16)
dev.write(p, pattern(8, 1 << 16))
reqs = [buf.write_async(a, offset=0, length=1 << 16) for _ in range(4)]
ga.close()                       # the transfer threads finish the queue first
other = GlobalMemory({osts!r}.split(","))
b2 = other.register_device(p, 1 << 16)
dev.write(p, b"\\0" * (1 << 16))
b2.read(a, offset=0, length=1 << 16)
R["landed"] = dev.read(p, 1 << 16) == pattern(8, 1 << 16)
R["st"] = [q.wait() for q in reqs]
other.free(a)
""".replace("{osts!r}", repr(self.osts)))
        self.assertTrue(r["landed"])
        self.assertEqual(r["st"], [[0]] * 4)


if __name__ == "__main__":
    unittest.main()
