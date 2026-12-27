"""The libfabric (EFA) server serves each endpoint with several threads:
an endpoint is a queue pair, which EFA has few of per host, so the first
EFA IO500 -- one thread per endpoint, one endpoint per 4 cores -- ran at
most 9 requests at a time per server on 36 cores, the hosts half idle.
Here 2 endpoints x 4 threads against slow writes must run 8 at once."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CLIENT = r'''
import json, sys, threading
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost = sys.argv[2]
def work(t):
    e = RemoteEngine(ost, RoCETransport())
    for i in range(6):
        e.put(f"k{t}.{i}", b"x" * 1000)
ts = [threading.Thread(target=work, args=(t,)) for t in range(16)]
[x.start() for x in ts]; [x.join() for x in ts]
st = json.loads(RoCETransport().send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
print("RESULT " + json.dumps({"inflight_max": st["inflight_max"], "reqs": st["reqs"]}))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiServerThreadsTests(unittest.TestCase):
    def test_threads_share_an_endpoint(self):
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_softverbs_lib
        was = os.environ.get("ROCEPOOL_BACKEND")
        os.environ["ROCEPOOL_BACKEND"] = "ofi"  # the libfabric transport (its tcp provider here)
        try:
            lib = ensure_softverbs_lib()
        finally:
            if was is None:
                os.environ.pop("ROCEPOOL_BACKEND")
            else:
                os.environ["ROCEPOOL_BACKEND"] = was
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                   ROCE_OFI_SERVER_EPS="2", ROCE_OFI_SERVER_THREADS="4", ROCEPOOL_TEST_OST_WRITE_DELAY_MS="150")
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                "23520", "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            # the client side: one process with 16 threads, enough endpoints of its own
            r = subprocess.run([sys.executable, "-c", CLIENT, ROOT, ost], env=dict(env, ROCE_OFI_CLIENT_EPS="16"), capture_output=True, text=True,
                               timeout=300)
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        d = json.loads(line[7:])
        self.assertGreaterEqual(d["reqs"], 96)
        self.assertGreater(d["inflight_max"], 2)   # more than one per endpoint
        self.assertLessEqual(d["inflight_max"], 8)



@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiNoWaitObjectTests(unittest.TestCase):
    """EFA has no CQ wait objects (fi_efa(7)): a thread with nothing to do
    polls. It used to sleep 50 us between polls (~100 us with the default
    timer slack) after a 100 us spin, so a request reaching an idle server
    thread, or a reply a client waited for, paid ~90 us (i3en calibration:
    p50 127 us without the spin, 35 us with). Here the tcp provider with no
    wait object, as on EFA; the waits now yield the core for a while
    instead (server threads only, and only while their waits are short),
and requests and async replies must stay correct."""

    def test_correct_and_no_sleep_in_the_latency(self):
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
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp", ROCE_OFI_CQ_WAIT="none",
                   ROCE_OFI_SERVER_EPS="2", ROCE_POLL_SPIN_US="0")
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                "23540", "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            code = r'''
import json, sys, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
e = RemoteEngine(sys.argv[2], RoCETransport())
for i in range(50):
    e.put("w%d" % i, bytes([i]) * (100 + 300 * i))
ok = all(e.get("w%d" % i) == bytes([i]) * (100 + 300 * i) for i in range(50))
lat = []
for i in range(400):  # one at a time: every request finds the server idle
    t = time.perf_counter(); e.get("w1"); lat.append(time.perf_counter() - t); time.sleep(0.0003)
lat.sort()
st = json.loads(RoCETransport().send_request(sys.argv[2], Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
print("RESULT " + json.dumps({"ok": ok, "p50_us": lat[200] * 1e6, "async": st["transport"]["async_replies"]}))
'''
            runs = {}
            for y in ("0", "2000"):  # 0: sleep at once (the old wait, minus the spin)
                r = subprocess.run([sys.executable, "-c", code, ROOT, ost], env=dict(env, ROCE_POLL_YIELD_US=y),
                                   capture_output=True, text=True, timeout=300)
                line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
                self.assertIsNotNone(line, r.stdout + r.stderr)
                runs[y] = json.loads(line[7:])
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        for d in runs.values():
            self.assertTrue(d["ok"])
        self.assertGreater(runs["2000"]["async"], 0)  # small replies went async
        # the server's threads (spawned with the yield default) answer an idle
        # request without a sleep; the client side differs only in its own wait
        # only the server's threads yield (clients spin, then sleep: their
        # program needs the cores), so the client setting changes nothing
        # measurable here; the bound catches a millisecond sleep
        self.assertLess(runs["2000"]["p50_us"], 2000, runs)



@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiInlinePayloadTests(unittest.TestCase):
    """Writes up to 64 KiB go inside the request (the server does not pull
    them: on EFA without RDMA read in hardware a pull progresses only while
    the client polls). Payloads around the limit, both ways, byte-exact."""

    def test_payloads_around_the_inline_limit(self):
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
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp", ROCE_OFI_CQ_WAIT="none")
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                "23580", "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            code = r'''
import random, sys
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
e = RemoteEngine(sys.argv[2], RoCETransport())
ok = True
for n in (16000, 16384, 47008, 60000, 65400, 65536, 65600, 70000, 1 << 20):
    data = random.Random(n).randbytes(n)
    e.put("p%d" % n, data)
    ok = ok and e.get("p%d" % n) == data
    e.write_at("w%d" % n, 1000, data)            # a WRITE_AT carrying it
    ok = ok and e.get("w%d" % n) == bytes(1000) + data
import json
from roce.protocol import Frame, Op
t = json.loads(RoCETransport().send_request(sys.argv[2], Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)["transport"]
# payloads over 64 KiB were pulled by the server, from a client on its host
print("PULLS", t["pull_local_n"], t["pull_remote_n"], t["pull_local_bytes"])
print("RESULT", ok)
'''
            r = subprocess.run([sys.executable, "-c", code, ROOT, ost], env=env, capture_output=True, text=True, timeout=300)
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        self.assertIn("RESULT True", r.stdout, r.stdout + r.stderr)
        pulls = next(l for l in r.stdout.splitlines() if l.startswith("PULLS")).split()
        self.assertGreaterEqual(int(pulls[1]), 6, r.stdout)  # 65600, 70000, 1 MiB: put + write_at each
        self.assertEqual(int(pulls[2]), 0, r.stdout)
        self.assertGreater(int(pulls[3]), 1 << 20, r.stdout)


if __name__ == "__main__":
    unittest.main()


PIPE_CLIENT = r'''
import hashlib, json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost, nthreads, per = sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
bad = []
def data(t, i):
    seed = hashlib.sha256(f"{t}.{i}".encode()).digest()
    return (seed * ((1 << 20) // 32 + 1))[:(1 << 20) - 7 * i]
def work(t):
    e = RemoteEngine(ost, RoCETransport())
    for i in range(per):
        e.put(f"big{t}.{i}", data(t, i))
    for i in range(per):
        if e.get(f"big{t}.{i}") != data(t, i):
            bad.append((t, i))
t0 = time.time()
ts = [threading.Thread(target=work, args=(t,)) for t in range(nthreads)]
[x.start() for x in ts]; [x.join() for x in ts]
st = json.loads(RoCETransport().send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
tr = st["transport"]
print("RESULT " + json.dumps({"bad": bad, "seconds": round(time.time() - t0, 2), "reqs": st["reqs"],
                              "pulls": tr["pull_local_n"] + tr["pull_remote_n"],
                              "queue_us": round(tr["queue_ns"] / max(1, tr["reqs"]) / 1e3),
                              **{k: tr[k] for k in ("pull_pipeline", "pull_pipeline_max", "big_replies", "big_replies_async")}}))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiPipelineTests(unittest.TestCase):
    """An endpoint's thread no longer waits for a request's payload pull or
    for a large reply's send: it posts them and takes the next request
    (6 x i3en: 1 MiB writes queued 15 ms behind other requests' 2 ms pulls,
    1 MiB reads behind 1.25 ms sends). One endpoint, one thread, 12 clients
    writing and reading megabytes: several pulls and several large replies
    in flight at once, every byte right -- and with both turned off
    (ROCE_OFI_PULL_PIPELINE=1, ROCE_OFI_BIG_REPLIES=0) the old path still
    works."""

    def run_once(self, port, extra):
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
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                   ROCE_OFI_SERVER_EPS="1", **extra)
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                str(port), "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            r = subprocess.run([sys.executable, "-c", PIPE_CLIENT, ROOT, ost, "12", "6"],
                               env=dict(env, ROCE_OFI_CLIENT_EPS="12"), capture_output=True, text=True, timeout=600)
        finally:
            srv.stdin.close()
            srv.wait(timeout=30)
        line = next((ln for ln in r.stdout.splitlines() if ln.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        return json.loads(line[7:])

    def test_pulls_and_large_replies_in_flight(self):
        d = self.run_once(23560, {})
        print(f"\n    pipelined: {d}", file=sys.stderr)
        self.assertEqual(d["bad"], [])
        self.assertGreaterEqual(d["pulls"], 72)             # every PUT's megabyte was pulled
        self.assertEqual((d["pull_pipeline"], d["big_replies"]), (4, 4))
        self.assertGreater(d["pull_pipeline_max"], 1)       # more than one pull in flight on the one thread
        self.assertLessEqual(d["pull_pipeline_max"], 4)
        self.assertGreater(d["big_replies_async"], 0)       # GET replies sent without waiting

    def test_turned_off_is_the_waiting_path(self):
        d = self.run_once(23570, {"ROCE_OFI_PULL_PIPELINE": "1", "ROCE_OFI_BIG_REPLIES": "0"})
        print(f"\n    waiting:   {d}", file=sys.stderr)
        self.assertEqual(d["bad"], [])
        self.assertGreaterEqual(d["pulls"], 72)
        self.assertEqual((d["pull_pipeline"], d["pull_pipeline_max"], d["big_replies_async"]), (1, 0, 0))

    def test_a_small_pool_gets_fewer_in_flight(self):
        d = self.run_once(23580, {"ROCE_BUFPOOL_MAX": "12"})  # (2 + pipe + big) * 1 + 8 <= 12
        self.assertEqual(d["bad"], [])
        self.assertEqual((d["pull_pipeline"], d["big_replies"]), (2, 0))


BIGREAD_CLIENT = r'''
import hashlib, json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost, nobj, nthreads = sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
def data(i):
    return (hashlib.sha256(b"%d" % i).digest() * ((1 << 20) // 32))[:(1 << 20) - 3 * i]
e = RemoteEngine(ost, RoCETransport())
for i in range(nobj):
    e.put(f"o{i}", data(i))
bad = []
def work(t):
    ee = RemoteEngine(ost, RoCETransport())
    for i in range(t, nobj, nthreads):
        _, b = ee.read_at(f"o{i}", 0, 1 << 20)          # a whole stripe: a large reply
        if b != data(i):
            bad.append(i)
        _, b = ee.read_at(f"o{i}", 1000, 47008)          # a piece
        if b != data(i)[1000:1000 + 47008]:
            bad.append(-i - 1)
t0 = time.time()
ts = [threading.Thread(target=work, args=(t,)) for t in range(nthreads)]
[x.start() for x in ts]; [x.join() for x in ts]
dt = time.time() - t0
st = json.loads(RoCETransport().send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
print("RESULT " + json.dumps({"bad": bad, "seconds": round(dt, 2), "async_tier_reads": st.get("async_tier_reads"),
                              "tier_reads": st.get("tier_reads"), "deferred": st["transport"].get("deferred"),
                              "refused": st["transport"].get("pool_registrations_refused")}))
'''


BEHIND_CLIENT = r'''
import json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
ost = sys.argv[2]
e = RemoteEngine(ost, RoCETransport())
for i in range(16):
    e.put(f"o{i}", b"x" * (1 << 20))
stop = False
def slow():
    ee, i = RemoteEngine(ost, RoCETransport()), 0
    while not stop:
        ee.read_at(f"o{i % 8}", 0, 1 << 20); i += 1     # 40 ms at the tier
t = threading.Thread(target=slow); t.start()
time.sleep(0.2)
ms = []
for i in range(40):
    t0 = time.time(); e.stat("o3"); ms.append((time.time() - t0) * 1e3); time.sleep(0.003)
stop = True; t.join()
print("RESULT " + json.dumps({"median_ms": sorted(ms)[20]}))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiLargeTierReadTests(unittest.TestCase):
    """A READ_AT of a megabyte only on the tier is read by the OST's tier
    readers while the endpoint's thread goes on; its large reply is held in
    its own buffer (ROCE_OFI_DEFER_BIG per thread) until the read is in.
    6 x i3en, ior-easy-read: 1.2 ms per request reading the tier in the
    endpoint's thread, threads 92% busy. Here every tier read waits 40 ms
    (ROCEPOOL_TEST_OST_TIER_READ_DELAY_US: a device's latency without its CPU),
    one endpoint thread, 12 clients: held, the reads overlap; with
    ROCE_OFI_DEFER_BIG=0 the megabytes are read one after another."""

    def run_once(self, port, extra, client=None):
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
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                   ROCE_OFI_SERVER_EPS="1", ROCEPOOL_OST_TIER=f"file:{d}/t{{n}}:1", ROCEPOOL_OST_RAM_CACHE_MIB="1",
                   ROCEPOOL_TEST_OST_TIER_READ_DELAY_US="40000", **extra)
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                str(port), "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            r = subprocess.run([sys.executable, "-c", client or BIGREAD_CLIENT, ROOT, ost, "36", "12"],
                               env=dict(env, ROCE_OFI_CLIENT_EPS="12"), capture_output=True, text=True, timeout=600)
        finally:
            srv.stdin.close()
            srv.wait(timeout=30)
        line = next((ln for ln in r.stdout.splitlines() if ln.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        return json.loads(line[7:])

    def test_a_pool_the_nic_will_not_grow_does_not_stall(self):
        # 2+4 on i3en.12xlarge (gh-46337858054): 6 servers a host, EFA
        # refused registrations (REG_MR -ENOMEM) mid-run; an endpoint thread
        # then waited 30 s on the pool for buffers only it could free (its
        # own large replies in flight and held ones), every request, and the
        # clients timed out. Here the pool may not grow past 4 frames
        # (ROCE_TEST_POOL_REG_LIMIT): the same 36 x 1 MiB + pieces, 12
        # clients, every byte right and no wait of seconds.
        for lim in ("8", "4"):
            r = self.run_once(23620 + int(lim), {"ROCE_TEST_POOL_REG_LIMIT": lim})
            print(f"\n    pool capped at {lim} frames: {r}", file=sys.stderr)
            self.assertEqual(r["bad"], [])
            self.assertGreater(r["refused"], 0)
            self.assertLess(r["seconds"], 5.0)

    def test_a_held_read_keeps_nobody_waiting(self):
        """with nothing else to do the endpoint's thread slept until the
        oldest held read was in, and what arrived meanwhile waited behind it
        (2 x hpc6id, ior-hard-read: 1.45 ms queued per request, the threads
        16% busy)"""
        r = self.run_once(23655, {}, BEHIND_CLIENT)
        print(f"\n    a stat while a 40 ms read is held: {r}", file=sys.stderr)
        self.assertLess(r["median_ms"], 10)

    def test_a_batch_of_reads_from_the_tier(self):
        """a BATCH of READ_ATs (stride readahead, the KV cache's batched
        reads) of objects only on the tier: every byte right -- the reply used
        to leave before the tier reads were done -- and the reads together"""
        for port, extra in ((23660, {}), (23670, {"ROCE_OFI_DEFER_BIG": "0"}), (23680, {"ROCEPOOL_OST_READ_THREADS": "0"})):
            r = self.run_once(port, extra, BATCHREAD_CLIENT)
            print(f"\n    batched reads {extra or 'as on EFA'}: {r}", file=sys.stderr)
            self.assertEqual(r["bad"], [])
            if not extra:
                self.assertGreaterEqual(r["async"], 16)
                self.assertLess(r["seconds"], 0.4)   # 17 reads of 40 ms, one after another: 0.7 s

    def test_whole_stripes_overlap_too(self):
        """a GET of a stripe (ior-easy-read) only on the tier is held like a
        READ_AT -- it stood at the drive in the endpoint's thread, none of
        230000 on 2 x hpc6id async -- and read straight into its reply"""
        r = self.run_once(23690, {}, GETREAD_CLIENT)
        self.assertEqual((r["bad"], r["kv"]), ([], 0))
        self.assertGreaterEqual(r["async"], 16)  # up to ROCE_OFI_DEFER_BIG (8) held at once, past it read as before
        self.assertLess(r["seconds"], 0.7)      # 24 reads of 40 ms, one after another: 0.96 s and more
        r = self.run_once(23700, {"ROCEPOOL_OST_READ_THREADS": "0"}, GETREAD_CLIENT)
        self.assertEqual((r["bad"], r["async"]), ([], 0))
        self.assertGreater(r["seconds"], 0.9)

    def test_large_tier_reads_overlap(self):
        held = self.run_once(23600, {})
        waited = self.run_once(23610, {"ROCE_OFI_DEFER_BIG": "0"})
        print(f"\n    held: {held}\n    waited: {waited}", file=sys.stderr)
        self.assertEqual(held["bad"], [])
        self.assertEqual(waited["bad"], [])
        self.assertGreaterEqual(held["async_tier_reads"], 60)       # the megabytes too, not only the pieces
        self.assertLessEqual(waited["async_tier_reads"], 40)        # the pieces alone
        # 36 megabytes read 40 ms each: one after another >= 1.4 s on the one thread
        self.assertGreater(waited["seconds"], 1.4)
        self.assertLess(held["seconds"], waited["seconds"] / 2)


GETREAD_CLIENT = r'''
import json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost, tr = sys.argv[2], RoCETransport()
e = RemoteEngine(ost, tr)
def body(k): return bytes((k * 7 + i // 97) & 255 for i in range(1 << 20))
N = 24
key = lambda k: f"d/f.{k:08d}.stripe.{0:08d}"
for k in range(N): e.put(key(k), body(k))
e.put("kv", b"v" * 400000)                    # not a stripe: read by the handler, whole or NOT_FOUND
for k in range(4): e.put(f"fill{k}", b"f" * 1048576)
def stats(): return json.loads(tr.send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
a0, bad = stats()["async_tier_reads"], []
def rd(t):
    x = RemoteEngine(ost, RoCETransport())
    for k in range(t, N, 12):
        seen[k] = x.get(key(k))
seen = {}
t0 = time.time()
ts = [threading.Thread(target=rd, args=(t,)) for t in range(12)]
[t.start() for t in ts]; [t.join() for t in ts]
secs, asyncs = time.time() - t0, stats()["async_tier_reads"] - a0
bad += [k for k in range(N) if seen.get(k) != body(k)]
if e.get("kv") != b"v" * 400000: bad.append("kv")
kv = stats()["async_tier_reads"] - a0 - asyncs
# deleted while its bytes are on their way: the old bytes or a hole, never another file's
def gone():
    try: v = RemoteEngine(ost, RoCETransport()).get(key(0))
    except Exception: return
    if v != body(0) and v.strip(b"\0"): bad.append("mixed")
t = threading.Thread(target=gone); t.start(); time.sleep(0.02)
e.delete(key(0)); e.put(key(99), b"n" * (1 << 20)); t.join()
print("RESULT " + json.dumps({"bad": bad, "seconds": round(secs, 3), "async": asyncs, "kv": kv}))
'''


BATCHREAD_CLIENT = r'''
import json, struct, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost, tr = sys.argv[2], RoCETransport()
e = RemoteEngine(ost, tr)
def body(k, v, n): return bytes((k * 7 + v * 31 + i // 97) & 255 for i in range(n))
N, SIZE = 24, 200000
want = {k: body(k, 0, SIZE) for k in range(N)}
for k in range(N): e.put(f"b{k}", want[k])
for k in range(4): e.put(f"fill{k}", b"f" * 1048576)   # out of the 1 MiB RAM cache: only on the tier
def stats(): return json.loads(tr.send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
def batch(subs, op=Op.READ_AT):
    v = struct.pack("<I", len(subs))
    for key, off, n in subs:
        a = struct.pack("<QI", off, n) if op == Op.READ_AT else b""
        v += struct.pack("<BII", int(op), len(key), len(a)) + key.encode() + a
    r = tr.send_request(ost, Frame(op=40, request_id=2, key="", value=v))
    assert int(r.op) == 41, r
    out, p = [], 4
    assert struct.unpack("<I", r.value[:4])[0] == len(subs)
    for _ in subs:
        o, n = struct.unpack("<BI", r.value[p:p + 5])
        out.append((o, bytes(r.value[p + 5:p + 5 + n])))
        p += 5 + n
    assert p == len(r.value), (p, len(r.value))
    return out
bad = []
a0 = stats()["async_tier_reads"]
t0 = time.time()
subs = [(f"b{k}", 1000 * k, 47008) for k in range(16)] + [("absent", 0, 100), ("b20", SIZE - 10, 500), ("b21", SIZE + 5, 9)]
got = batch(subs)
secs = time.time() - t0
for k in range(16):
    if got[k][0] != 16 or got[k][1][8:] != want[k][1000 * k:1000 * k + 47008]: bad.append(("piece", k, got[k][0], len(got[k][1])))
if got[16][0] != 255 and not got[16][1].startswith(b"NOT_FOUND"): bad.append(("absent", got[16]))
if got[17][1][8:] != want[20][-10:]: bad.append(("tail", len(got[17][1])))
if got[18][1][8:] != b"": bad.append(("past", len(got[18][1])))
asyncs = stats()["async_tier_reads"] - a0
for k, g in enumerate(batch([(f"b{k}", 500, 900) for k in range(6)])):       # a reply that fits one message
    if g[1][8:] != want[k][500:1400]: bad.append(("small", k))
for k, g in enumerate(batch([(f"b{k}", 0, 0) for k in range(3)], Op.GET_V)):  # the general path
    if g[1][8:] != want[k]: bad.append(("get_v", k, len(g[1])))
stop = []
def writer():
    w, v = RemoteEngine(ost, RoCETransport()), 0
    while not stop:
        v += 1
        for k in (2, 5): w.put(f"b{k}", body(k, v % 3, SIZE))
t = threading.Thread(target=writer); t.start()
vers = {k: [body(k, v, SIZE)[:47008] for v in range(3)] for k in range(8)}
for _ in range(20):   # written meanwhile: each piece is one version's bytes
    for k, g in enumerate(batch([(f"b{k}", 0, 47008) for k in range(8)])):
        if g[1][8:] not in (vers[k] if k in (2, 5) else vers[k][:1]): bad.append(("torn", k, len(g[1])))
stop.append(1); t.join()
print("RESULT " + json.dumps({"bad": bad[:10], "seconds": round(secs, 3), "async": asyncs}))
'''


HANDLER_CLIENT = r'''
import json, sys, threading, time
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
ost, size, N = sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
bad = []
def work(t):
    e = RemoteEngine(ost, RoCETransport())
    for i in range(3):
        v = bytes([(t * 7 + i) & 255]) * size
        e.put(f"h{t}.{i}", v)
        if e.get(f"h{t}.{i}") != v:
            bad.append((t, i))
t0 = time.time()
ts = [threading.Thread(target=work, args=(t,)) for t in range(N)]
[x.start() for x in ts]; [x.join() for x in ts]
st = json.loads(RoCETransport().send_request(ost, Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)
print("RESULT " + json.dumps({"bad": bad, "seconds": round(time.time() - t0, 2), "inflight_max": st["inflight_max"],
                              "offloaded": st["transport"]["offloaded"], "handler_threads": st["transport"]["handler_threads"]}))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiHandlerThreadsTests(unittest.TestCase):
    """A server handled as many requests at once as it has endpoints (queue
    pairs: few on EFA, one thread each). With ROCE_OFI_HANDLER_THREADS the
    handlers of requests whose payload was pulled run on the server's own
    threads: one endpoint, 8 clients, writes that take 100 ms each."""

    def run_puts(self, port, size, clients=8, **extra):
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
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp", ROCE_OFI_SERVER_EPS="1",
                   ROCE_OFI_PULL_PIPELINE="12", **{"ROCEPOOL_TEST_OST_WRITE_DELAY_MS": "100", **extra})
        env.pop("ROCE_OFI_SERVER_THREADS", None)
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                str(port), "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            r = subprocess.run([sys.executable, "-c", HANDLER_CLIENT, ROOT, ost, str(size), str(clients)],
                               env=dict({k: v for k, v in env.items() if k != "ROCE_BUFPOOL_MAX"},
                                        ROCE_OFI_CLIENT_EPS=str(clients)), capture_output=True, text=True, timeout=300)
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        d = json.loads(line[7:])
        self.assertEqual(d["bad"], [], d)
        return d

    def test_without_them_one_at_a_time(self):
        d = self.run_puts(23800, 300_000, ROCE_OFI_HANDLER_THREADS="0")
        self.assertEqual((d["inflight_max"], d["offloaded"]), (1, 0))
        self.assertGreater(d["seconds"], 2.2)          # 24 writes x 100 ms, one after the other

    def test_pulled_requests_are_handled_side_by_side(self):
        d = self.run_puts(23810, 300_000, ROCE_OFI_HANDLER_THREADS="8")
        self.assertEqual(d["handler_threads"], 8)
        self.assertGreaterEqual(d["offloaded"], 24)    # every PUT (its payload is pulled)
        self.assertGreaterEqual(d["inflight_max"], 6)
        self.assertLess(d["seconds"], 1.2)             # 3 rounds of 100 ms, not 24

    def test_more_requests_than_frames(self):
        """every frame with the handler threads and more requests waiting:
        the endpoint takes finished ones back while it waits for a frame (it
        did not: 30 s, then the request was refused)"""
        d = self.run_puts(23840, 300_000, clients=32, ROCE_OFI_HANDLER_THREADS="2", ROCE_BUFPOOL_MAX="12",
                          ROCEPOOL_TEST_OST_WRITE_DELAY_MS="20")
        self.assertGreaterEqual(d["offloaded"], 60)
        self.assertLess(d["seconds"], 15)

    def test_small_requests_stay_with_the_endpoint_thread(self):
        d = self.run_puts(23820, 1000, ROCE_OFI_HANDLER_THREADS="8")
        self.assertEqual((d["offloaded"], d["inflight_max"]), (0, 1))

    def test_with_the_progress_thread(self):
        d = self.run_puts(23830, 300_000, ROCE_OFI_HANDLER_THREADS="8", ROCE_OFI_PROGRESS_THREAD="1")
        self.assertGreaterEqual(d["inflight_max"], 6)


STATS_CLIENT = r'''
import json, os, sys
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from tools.procstat import client_stats
e = RemoteEngine(sys.argv[2], RoCETransport())
for i in range(50):
    e.put("s%d" % i, b"x" * 100)
for i in range(5):
    e.put("b%d" % i, b"y" * 300000)
print("RESULT " + json.dumps(client_stats(os.getpid())))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiClientStatsTests(unittest.TestCase):
    """ROCEPOOL_CLIENT_STATS=1: a client's own account of its requests --
    how long until the request was posted, how long until the reply, how
    the wait was spent -- for tools/procstat.py (IO500 phase snapshots)."""

    def run_client(self, port, **extra):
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
        env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp", **extra)
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                str(port), "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        try:
            _, _, ost = srv.stdout.readline().split()
            r = subprocess.run([sys.executable, "-c", STATS_CLIENT, ROOT, ost], env=env, capture_output=True, text=True,
                               timeout=120)
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        return json.loads(line[7:])

    def test_off_there_is_no_file(self):
        self.assertIsNone(self.run_client(23850))
        self.assertEqual([f for f in os.listdir("/dev/shm") if f.startswith("rocepool-client-")], [])

    def test_a_wait_object_that_does_not_wait(self):
        """hpc6id: every wait on the completion queue returned at once, and a
        client waiting for a bulk transfer went round 8000-9600 times per
        request, a core each; now it sleeps between looks"""
        d = self.run_client(23870, ROCEPOOL_CLIENT_STATS="1", ROCE_OFI_CQ_WAIT="hot", ROCEPOOL_TEST_OST_WRITE_DELAY_MS="20")
        self.assertGreaterEqual(d["bulk_reqs"], 5)
        self.assertGreater(d["sleeps"], 100)                 # 5 x 20 ms in steps of 50 us
        self.assertLess(d["wait_loops"], 80 * d["sleeps"])   # the sleeps grow with the wait: fewer of them

    def test_requests_and_waits_are_counted(self):
        d = self.run_client(23860, ROCEPOOL_CLIENT_STATS="1")
        self.assertGreaterEqual(d["small_reqs"], 50)
        self.assertGreaterEqual(d["bulk_reqs"], 5)
        self.assertGreater(d["small_wait_ns"], 0)
        self.assertGreater(d["bulk_wait_ns"], 0)
        self.assertGreater(d["small_prep_ns"], 0)
        self.assertGreater(d["wait_loops"], 0)
        self.assertLessEqual(d["sleeps"], d["wait_loops"])
        self.assertEqual([f for f in os.listdir("/dev/shm") if f.startswith("rocepool-client-")], [])  # gone at exit

    def test_without_a_wait_object_the_sleeps_show(self):
        """EFA-like waiting (no wait object), no busy polling: every reply
        is found after a 50 us sleep -- the counters say so"""
        d = self.run_client(23870, ROCEPOOL_CLIENT_STATS="1", ROCE_OFI_CQ_WAIT="none", ROCE_POLL_SPIN_US="0")
        self.assertGreaterEqual(d["sleeps"], 40)
        self.assertGreater(d["sleep_ns"] / d["sleeps"], 50_000)
        s = self.run_client(23880, ROCEPOOL_CLIENT_STATS="1", ROCE_OFI_CQ_WAIT="none", ROCE_POLL_SPIN_US="2000")
        self.assertGreater(s["spin_ns"], 0)
        self.assertLess(s["sleeps"], d["sleeps"] / 2)
