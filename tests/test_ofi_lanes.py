"""ROCE_OFI_CLIENT_LANES: a client endpoint carries several requests at a
time. Whose reply lands in which posted receive is settled by its tag, one
waiting thread reads the queue for all, and a request that fails takes its
endpoint out of use without the others on it noticing. On libfabric's tcp
provider, with and without a completion queue that can be waited on."""
import json
import os
import shutil
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

MIXED = r'''
import hashlib, json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
osts, secs = sys.argv[2].split(","), float(sys.argv[3])
SIZES = (100, 5000, 70_000, 300_000, 1 << 20)
def value(k, size):
    return (hashlib.sha256(k.encode()).digest() * (size // 32 + 1))[:size]
bad, n, end = [], [0], time.time() + secs
def work(t):
    es = [RemoteEngine(o, RoCETransport()) for o in osts]
    i = 0
    while time.time() < end:
        size = SIZES[(i * 7 + t) % 5]
        k = f"t{t}.{i % 6}.{size}"
        e = es[(i + t) % len(es)]
        try:
            e.put(k, value(k, size))
            if bytes(e.get(k)) != value(k, size):
                bad.append(k)
        except Exception as x:
            bad.append(f"{k}: {x!r}"[:200])
        i += 1
        n[0] += 1
ts = [threading.Thread(target=work, args=(t,)) for t in range(16)]
[x.start() for x in ts]; [x.join() for x in ts]
print("RESULT " + json.dumps({"bad": bad[:5], "nbad": len(bad), "n": n[0]}))
'''

# ost 0 dies while 16 threads talk to both: every request to it fails, all
# those to ost 1 -- on the same endpoints -- come back right
KILL = r'''
import hashlib, json, os, signal, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
osts, pid = sys.argv[2].split(","), int(sys.argv[3])
def value(k): return (hashlib.sha256(k.encode()).digest() * 9400)[:300_000]
res = {"ok1": 0, "bad1": [], "after": 0, "err0": 0}
dead = [False]
end = time.time() + 6
def work(t):
    es = [RemoteEngine(o, RoCETransport()) for o in osts]
    i = 0
    while time.time() < end:
        i += 1
        k = f"t{t}.{i % 4}"
        if t % 2:
            try:
                es[1].put(k, value(k))
                ok = bytes(es[1].get(k)) == value(k)
                res["ok1"] += ok
                res["after"] += ok and dead[0]
                if not ok: res["bad1"].append(k)
            except Exception as x: res["bad1"].append(repr(x)[:200])
        else:
            try: es[0].put(k, value(k))
            except Exception: res["err0"] += 1; time.sleep(.05)
ts = [threading.Thread(target=work, args=(t,)) for t in range(16)]
[x.start() for x in ts]
time.sleep(2)
os.kill(pid, signal.SIGKILL)
dead[0] = True
[x.join() for x in ts]
res["bad1"] = res["bad1"][:4]
print("RESULT " + json.dumps(res))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiLanesTests(unittest.TestCase):
    def setUp(self):
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_softverbs_lib
        was = os.environ.get("ROCEPOOL_BACKEND")
        os.environ["ROCEPOOL_BACKEND"] = "ofi"
        try:
            lib = ensure_softverbs_lib()
        finally:
            if was is None:
                os.environ.pop("ROCEPOOL_BACKEND")
            else:
                os.environ["ROCEPOOL_BACKEND"] = was
        self.env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                        ROCE_OFI_CLIENT_LANES="8", ROCE_OFI_CLIENT_EPS="2", ROCE_OFI_HANDLER_THREADS="4")

    def servers(self, port, **extra):
        p = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT, str(port),
                              "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=dict(self.env, **extra))
        self.addCleanup(lambda: (p.kill(), p.wait(), p.stdin.close(), p.stdout.close()))
        return p, p.stdout.readline().split()[2]

    def client(self, code, *argv, **extra):
        r = subprocess.run([sys.executable, "-c", code, ROOT, *map(str, argv)], env=dict(self.env, **extra), capture_output=True,
                           text=True, timeout=120)
        line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout[-2000:] + r.stderr[-2000:])
        return json.loads(line[7:])

    def test_every_reply_reaches_its_request(self):
        for i, wait in enumerate(("", "none", "hot", "sread")):
            with self.subTest(cq_wait=wait):
                e = {"ROCE_OFI_CQ_WAIT": wait} if wait else {}
                _, a = self.servers(24100 + 2 * i, **e)
                _, b = self.servers(24110 + 2 * i, **e)
                r = self.client(MIXED, f"{a},{b}", 4, **e)
                self.assertEqual(r["nbad"], 0, r)
                self.assertGreater(r["n"], 200)

    def test_two_endpoints_hold_sixteen_requests(self):
        """each write takes the server 100 ms: 16 threads x 3 writes on two
        endpoints are 2.4 s one request at a time, 0.3 s on lanes"""
        code = ("import sys,threading,time,json\nsys.path.insert(0,sys.argv[1])\nfrom roce.roce_transport import RoCETransport\n"
                "from roce.remote_engine import RemoteEngine\n"
                "es=[RemoteEngine(sys.argv[2],RoCETransport()) for _ in range(16)]\n"
                "def w(t):\n for i in range(3): es[t].put(f'k{t}.{i}',b'x'*1000)\n"
                "w(0); t0=time.time(); ts=[threading.Thread(target=w,args=(t,)) for t in range(16)]\n"
                "[x.start() for x in ts]; [x.join() for x in ts]\nprint('RESULT '+json.dumps(time.time()-t0))\n")
        d = {"ROCEPOOL_TEST_OST_WRITE_DELAY_MS": "100", "ROCE_OFI_SERVER_EPS": "4", "ROCE_OFI_SERVER_THREADS": "4"}
        _, a = self.servers(24170, **d)
        one = self.client(code, a, ROCE_OFI_CLIENT_LANES="1")
        many = self.client(code, a)
        self.assertGreater(one, 2.0)
        self.assertLess(many, one / 2)

    def test_a_dead_server_does_not_take_the_others_requests_along(self):
        p, a = self.servers(24180)
        _, b = self.servers(24190)
        r = self.client(KILL, f"{a},{b}", p.pid)
        self.assertEqual(r["bad1"], [], r)
        self.assertGreater(r["err0"], 0, r)
        self.assertGreater(r["after"], 50, r)


if __name__ == "__main__":
    unittest.main()
