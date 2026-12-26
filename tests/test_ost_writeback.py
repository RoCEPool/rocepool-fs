"""Write-back on a durable OST (wb_* in rocepool_servers.c): with
ROCEPOOL_OST_ASYNC a stripe's pieces wait in the OST's RAM and go to its
tier in one write -- so nothing may be reported durable (fsync, close,
truncate, a write that is not async) before those bytes and their log
records are. Everything here ends in SIGKILL of the servers right after the
client was told so, a restart, and a comparison of every byte.
(tests/test_ost_async.py runs with a 16 MiB cache, where this is off.)"""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tests.test_durability import _Servers, _stats  # noqa: E402
from tests.test_ost_async import OstAsyncTests as _Base  # noqa: E402

# Random writes, truncates, unlinks and re-creations; each round ends in an
# fsync or a close. Leaves the expected contents in P.expect/.
CHURN = """
import os, random, sys
P, out, seed = sys.argv[1], sys.argv[2], int(sys.argv[3])
R = random.Random(seed)
want, D = {}, P + "/d/"
os.makedirs(out, exist_ok=True)
for rnd in range(40):
    name = "s%d_%d" % (seed, R.randrange(5))
    cur = want.get(name)
    if cur is not None and R.random() < .2:
        os.unlink(D + name); del want[name]
        continue
    fd = os.open(D + name, os.O_CREAT | os.O_RDWR, 0o644)
    b = cur if cur is not None else bytearray()
    for _ in range(R.randrange(1, 40)):
        if R.random() < .06:
            n = R.randrange(0, len(b) + 1)
            os.ftruncate(fd, n); del b[n:]
            continue
        off, n = R.randrange(0, 3 << 20), R.choice((1, 511, 4096, 47008, 47008, 200000, 1 << 20))
        d = R.randbytes(n)
        if len(b) < off: b.extend(bytes(off - len(b)))
        b[off:off + n] = d
        os.pwrite(fd, d, off)
        if R.random() < .1:
            got = os.pread(fd, n + 5000, max(0, off - 2500))
            assert got == bytes(b[max(0, off - 2500):max(0, off - 2500) + n + 5000]), "read back"
    if R.random() < .5: os.fsync(fd)
    os.close(fd)
    want[name] = b
for k, b in want.items():
    open(out + "/" + k, "wb").write(b)
"""

COMPARE = """
import os, sys
P, out = sys.argv[1], sys.argv[2]
want = sorted(os.listdir(out))
assert sorted(os.listdir(P + "/d")) == want, (os.listdir(P + "/d"), want)
bad = [k for k in want if open(P + "/d/" + k, "rb").read() != open(out + "/" + k, "rb").read()]
print("bad", bad)
"""


class WriteBackTests(_Base):
    port = 27400
    SERVER_ENV = {"ROCEPOOL_OST_RAM_CACHE_MIB": "128"}

    def setUp(self):
        real = _Servers.__init__
        extra = self.SERVER_ENV

        def init(srv, *a, **k):
            real(srv, *a, **dict(k, env=extra))
        _Servers.__init__ = init
        try:
            super().setUp()
        finally:
            _Servers.__init__ = real

    def written_back(self):
        return sum(_stats(self.lib, a).get("writebacks", 0) for a in self.srv.osts.split(","))

    def test_a_stripe_goes_to_the_tier_about_once(self):
        self.py('import os, sys; os.makedirs(sys.argv[1] + "/d")')
        self.ranks(4, 240)
        wrote = sum(_stats(self.lib, a)["tier_bytes_written"] for a in self.srv.osts.split(","))
        self.assertGreater(self.written_back(), 0)
        # through to the tier: ~1.85; not 1, as every rank's close writes what the others have not filled yet
        self.assertLess(wrote, 1.6 * 4 * 240 * 47008)
        self.srv.kill()
        self.srv.start()
        self.check(4, 240)

    def churn(self, seeds):
        import subprocess
        self.py('import os, sys; os.makedirs(sys.argv[1] + "/d")')
        out = os.path.join(self.tmp, "expect")
        ps = [subprocess.Popen([sys.executable, "-c", CHURN, self.prefix, out, str(s)], env=self.env(), cwd=self.tmp,
                               stderr=subprocess.PIPE, text=True) for s in seeds]
        errs = [p.communicate(timeout=300)[1] for p in ps]
        self.assertEqual([p.returncode for p in ps], [0] * len(ps), "\n".join(e[-1500:] for e in errs))
        self.assertGreater(self.written_back(), 0)
        self.srv.kill()
        self.srv.start()
        r = self.py(COMPARE, out, on=False)
        self.assertEqual(r.stdout.strip(), "bad []", r.stderr[-2000:])

    def test_churn_survives_a_kill(self):
        self.churn(range(3))

    def test_churn_again(self):
        self.churn(range(10, 13))


    def test_a_full_tier_is_reported_and_recovered_from(self):
        """3 tiers of 1 GiB: more slabs than they have. The error reaches the
        writer at a write, the fsync or the close; with room again, writes
        are durable again."""
        self.py('import os, sys; os.makedirs(sys.argv[1] + "/d")')
        r = self.py("""
import os, sys
fd = os.open(sys.argv[1] + "/d/big", os.O_CREAT | os.O_WRONLY)
err = 0
for f in [lambda i=i: os.pwrite(fd, b"y" * 5000, (i << 20) + 1000) for i in range(3400)] + [lambda: os.fsync(fd), lambda: os.close(fd)]:
    try: f()
    except OSError as e: err = e.errno; break
for f in (os.fsync, os.close):   # the MDT learns the size: the unlink then finds the stripes
    try: f(fd)
    except OSError: pass
print("err", err)
""")
        self.assertIn(r.stdout.strip(), ("err 28", "err 5"), r.stderr[-2000:])
        # (pieces that need the same size of slab: a zone stays its class's; so no small first piece)
        self.py('import os, sys; os.unlink(sys.argv[1] + "/d/big")')   # its stripes are gone by this exit
        self.py("""
import os, sys
fd = os.open(sys.argv[1] + "/d/again", os.O_CREAT | os.O_WRONLY)
for i in range(1, 200): os.pwrite(fd, bytes([i]) * 5000, (i << 20) + 1000)
os.fsync(fd)
os.close(fd)
""")
        self.srv.kill()
        self.srv.start()
        r = self.py("""
import os, sys
fd = os.open(sys.argv[1] + "/d/again", os.O_RDONLY)
print([i for i in range(1, 200) if os.pread(fd, 7000, i << 20)[:6000] != bytes(1000) + bytes([i]) * 5000])
""", on=False)
        self.assertEqual(r.stdout.strip(), "[]")


class SmallCacheTests(WriteBackTests):
    """a cache the pieces do not fit in: written back to make room"""
    port = 30400
    SERVER_ENV = {"ROCEPOOL_OST_RAM_CACHE_MIB": "64", "ROCEPOOL_OST_WB_THREADS": "1"}


del _Base

if __name__ == "__main__":
    unittest.main()
