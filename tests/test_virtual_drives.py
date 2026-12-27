"""ROCEPOOL_TEST_TIER_DISKS (ost_tier.c): a file tier as slow as N drives of a
given speed in a RAID 0 -- measured on the tier itself, no servers."""
import ctypes
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Ext(ctypes.Structure):
    _fields_ = [("off", ctypes.c_uint64), ("cls", ctypes.c_uint32), ("zero_tail", ctypes.c_uint32), ("pad", ctypes.c_uint64 * 4)]


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class VirtualDrivesTests(unittest.TestCase):
    """8 threads writing 1 MiB objects: the rate is the drives' together,
    twice the drives twice the rate; buffered writes wait at the sync"""

    def rate(self, disks, sync=False):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        so = os.path.join(d, "t.so")
        subprocess.run(["gcc", "-O2", "-shared", "-fPIC", "-pthread", os.path.join(ROOT, "roce/native/ost_tier.c"), "-o", so],
                       check=True)
        os.environ["ROCEPOOL_TEST_TIER_DISKS"] = f"{disks}:40:80"
        self.addCleanup(os.environ.pop, "ROCEPOOL_TEST_TIER_DISKS", None)
        lib = ctypes.CDLL(so)
        lib.ost_tier_open.restype = ctypes.c_void_p
        err = ctypes.create_string_buffer(256)
        t = ctypes.c_void_p(lib.ost_tier_open(f"file:{d}/t:1".encode(), err, 256))
        self.assertTrue(t.value, err.value)
        fd = lib.ost_tier_sync_fd(t)
        raw = ctypes.create_string_buffer((1 << 20) + 4096)
        buf = ctypes.c_void_p((ctypes.addressof(raw) + 4095) & ~4095)
        n, exts = 48, []
        for _ in range(n):
            e = Ext()
            self.assertEqual(lib.ost_tier_alloc(t, ctypes.c_size_t(1 << 20), ctypes.byref(e)), 0)
            exts.append(e)
        write = lib.ost_tier_write if sync else lib.ost_tier_write_direct

        def work(k):
            for e in exts[k::8]:
                write(t, ctypes.byref(e), ctypes.c_uint64(0), buf, ctypes.c_size_t(1 << 20))
        t0 = time.monotonic()
        ts = [threading.Thread(target=work, args=(k,)) for k in range(8)]
        [x.start() for x in ts]
        [x.join() for x in ts]
        wrote = time.monotonic() - t0
        if sync:
            lib.ost_tier_test_synced(fd)
        return n / (time.monotonic() - t0), wrote

    def test_more_drives_more_bandwidth(self):
        two, four = self.rate(2)[0], self.rate(4)[0]
        self.assertAlmostEqual(two, 80, delta=12)
        self.assertAlmostEqual(four, 160, delta=30)

    def test_buffered_writes_wait_at_the_sync(self):
        r, wrote = self.rate(4, sync=True)
        self.assertLess(wrote, 0.15)
        self.assertAlmostEqual(r, 160, delta=30)


if __name__ == "__main__":
    unittest.main()
