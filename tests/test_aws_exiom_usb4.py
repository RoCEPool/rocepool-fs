"""tools/aws_exiom_usb4.py and its host harnesses (tools/exiom_usb4): everything that runs without
the hosts: the judgement of T01..T05 from evidence, the phases of hot_repeat, the link driver of
burst_dual, the spec of a job, and the sealed hand-overs through a git remote."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "tools" / "exiom_usb4"))

import aws_exiom_usb4 as x  # noqa: E402
import burst_dual  # noqa: E402
import hot_repeat  # noqa: E402

SIZES = [4096, 256 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20, 16 << 20]


def write_jsonl(path, rows, extra_lines=()):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for line in extra_lines:
            f.write(line + "\n")
        for r in rows:
            f.write(json.dumps(r) + "\n")


def run(path, status="PASS", rows=(), extra=()):
    path.mkdir(parents=True, exist_ok=True)
    (path / "diagnostics.json").write_text(json.dumps({"mode": "dual", "results": [
        ["versions", "PASS", 1, "exit 0", "versions.log"], ["hardware", status, 9, "exit 0", "hardware.log"]]}))
    write_jsonl(path / "hardware.log", rows, extra)


def acceptance(qps, fail_at=None):
    rows = [dict(test="write_readback", status="PASS", size=z) for z in SIZES]
    rows += [dict(test="foreign_qp_rejected", status="PASS"), dict(test="abrupt_client_disconnect", status="PASS")]
    for z in SIZES:
        for q in qps:
            if fail_at == (q, z):
                return rows
            rows.append(dict(test="read", status="PASS", qps=q, size=z, operations=4, mib_s=100.0,
                             p50_ms=1, p95_ms=2, p99_ms=3))
    rows.append(dict(test="cache", status="PASS", before={"leases": 0}, after={"leases": 0}))
    return rows


class Judge(unittest.TestCase):
    def setUp(self):
        self.d = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.d)

    def evidence(self, hot_fail=False, t02_fail=None, rdma_leak=False, t04_pass=True, soak=True):
        snaps = []
        for c, s in x.DIRS:
            lab = x.label(c, s)
            run(self.d / c / "reports" / f"T01-{lab}", rows=acceptance([1]))
            run(self.d / c / "reports" / f"T02-{lab}", status="FAIL" if t02_fail else "PASS",
                rows=acceptance([1, 2, 4, 8, 16], fail_at=t02_fail),
                extra=["Traceback (most recent call last):"] if t02_fail else ())
            hot = [dict(test="hot_attempt", attempt=i, status="PASS", sustain_seconds=0) for i in range(1, 6)]
            if hot_fail and lab == "AtoB":
                hot[1] = dict(test="hot_attempt", attempt=2, status="FAIL", phase="transfer", error="timeout",
                              sustain_seconds=0)
            write_jsonl(self.d / c / "reports" / f"T02-{lab}" / "hot_short.jsonl", hot)
            write_jsonl(self.d / c / "reports" / f"T02-{lab}" / "hot_sustain.jsonl",
                        [dict(test="hot_attempt", attempt=i, status="PASS", sustain_seconds=60) for i in range(1, 4)])
            for phase in ("before", "after"):
                for host in (c, s):
                    qp = 3 if (rdma_leak and phase == "after" and host == s) else 2
                    row = dict(label=f"T01-{lab}-{phase}", host=host,
                               rdma=[dict(ifname="rxet0", pd=1, cq=2, qp=qp, mr=1, cm_id=1)])
                    if host == s:
                        row["server"] = dict(pid=10, fds=20)
                    snaps.append(row)
            write_jsonl(self.d / c / "reports" / f"T04-{lab}.jsonl",
                        [dict(event="baseline", instance_id="abc"), dict(event="LINK_DOWN", cycle=1, elapsed=2),
                         dict(event="CYCLE_READ_OK", cycle=1, elapsed=9),
                         dict(event="PASS" if t04_pass else "FAIL", elapsed=40)])
        write_jsonl(self.d / "snapshots.jsonl", snaps)
        steps = [dict(step=f"T04-{x.label(c, s)}", phase="end", server_pid_before=10, server_pid_after=10)
                 for c, s in x.DIRS]
        if soak:
            steps.append(dict(step="T05", phase="start", direction="AtoB", qps=16, hours=24, unix_time=1000.0))
            steps.append(dict(step="T05", phase="end", exit=0, unix_time=1000.0 + 24 * 3600))
            run(self.d / "A" / "reports" / "T05-AtoB",
                rows=acceptance([16]) + [dict(test="soak", status="PASS", operations=99),
                                         dict(test="soak_writes", status="PASS", operations=96)])
            write_jsonl(self.d / "A" / "xusb4logs" / "sampler-client.jsonl",
                        [dict(process=dict(fds=30), probe_ms=[1, 2, 3]), dict(process=dict(fds=30), probe_ms=[1, 2, 4])])
        write_jsonl(self.d / "steps.jsonl", steps)

    def test_all_pass(self):
        self.evidence()
        v = x.judge(self.d)
        self.assertEqual(v["T01"]["result"], {"AtoB": "PASS", "BtoA": "PASS"})
        self.assertEqual(v["T02"]["highest_stable_qps"], 16)
        self.assertEqual(v["T02"]["qp16_16mib"]["AtoB"]["result"], "PASS")
        self.assertEqual(v["T03"]["AtoB"]["result"], "PASS")
        self.assertEqual(v["T04"]["BtoA"]["result"], "PASS")
        self.assertEqual(v["T05"]["result"], "PASS")
        self.assertEqual(v["T05"]["actual_hours"], 24.0)
        self.assertEqual(v["T05"]["probe_max_ms"], {"first": 3, "last": 4, "worst": 4})

    def test_hot_timeout_is_ran_not_stable(self):
        self.evidence(hot_fail=True)
        v = x.judge(self.d)
        self.assertEqual(v["T02"]["qp16_16mib"]["AtoB"]["result"], "RAN, STABILITY NOT PASSED")
        self.assertEqual(v["T02"]["qp16_16mib"]["AtoB"]["failures"][0]["phase"], "transfer")
        self.assertEqual(v["T02"]["highest_stable_qps"], 8)   # 16 not stable: the next level

    def test_matrix_stops_at_a_failure(self):
        self.evidence(t02_fail=(4, 16 << 20))
        v = x.judge(self.d)
        self.assertEqual(v["T02"]["highest_stable_qps"], 2)

    def test_resources_not_back(self):
        self.evidence(rdma_leak=True)
        v = x.judge(self.d)
        self.assertEqual(v["T03"]["AtoB"]["result"], "FAIL")
        self.assertFalse(v["T03"]["AtoB"]["resources"]["B"]["back_to_baseline"])

    def test_t04_fail_and_soak_running(self):
        self.evidence(t04_pass=False, soak=False)
        steps = x.jsonl(self.d / "steps.jsonl") + [dict(step="T05", phase="start", direction="AtoB", qps=8,
                                                           hours=24, unix_time=time.time() - 3600)]
        write_jsonl(self.d / "steps.jsonl", steps)
        v = x.judge(self.d)
        self.assertEqual(v["T04"]["AtoB"]["result"], "FAIL")
        self.assertEqual(v["T05"]["result"], "RUNNING")
        self.assertAlmostEqual(v["T05"]["actual_hours"], 1.0, places=1)

    def test_nothing_yet(self):
        v = x.judge(self.d)
        self.assertEqual(v["T01"]["result"], {"AtoB": "NOT RUN", "BtoA": "NOT RUN"})
        self.assertIsNone(v["T02"]["highest_stable_qps"])
        self.assertEqual(v["T05"]["result"], "NOT RUN")


class Spec(unittest.TestCase):
    def test_spec(self):
        self.assertEqual(x.parse_spec("start"), dict(kind="start", soak=24.0))
        self.assertEqual(x.parse_spec("start:soak=0.25"), dict(kind="start", soak=0.25))
        self.assertEqual(x.parse_spec("watch:gh-123"), dict(kind="watch", chain="gh-123"))
        for bad in ("watch:../x", "start:soak=30", "start:x=1", "go"):
            with self.assertRaises(ValueError):
                x.parse_spec(bad)


class HotRepeat(unittest.TestCase):
    def test_phases(self):
        class Client:
            def __init__(self, fail=False):
                if fail:
                    raise OSError("connect refused")

            def rpc(self, **r):
                if r["op"] == "release":
                    raise OSError("release timed out")
                if r["op"] == "prefetch":
                    raise OSError("cache busy")
                return {}

            def move(self, *a):
                raise OSError("completion wait timed out")

        ph = hot_repeat.Phases()
        hot_repeat.instrument(Client, ph)
        c = Client()
        with self.assertRaises(OSError):
            c.rpc(op="prefetch")
        self.assertIsNone(ph.first)        # A busy cache is retried by the package: not a failure.
        with self.assertRaises(OSError):
            c.move()
        self.assertEqual(ph.first["phase"], "transfer")
        ph.reset()
        with self.assertRaises(OSError):
            c.rpc(op="release")
        self.assertEqual(ph.first["phase"], "release")
        ph.reset()
        with self.assertRaises(OSError):
            Client(fail=True)
        self.assertEqual(ph.first["phase"], "connect")
        self.assertEqual(hot_repeat.classify(IOError("fixture mismatch"), ph.first), "checksum")
        self.assertEqual(hot_repeat.classify(RuntimeError("leases did not return to 0"), None), "release")


class BurstDriver(unittest.TestCase):
    """The driver against a stand-in of the package: carrier follows the link, an I/O error some
    time after each down, CYCLE_READ_OK some time after each up."""

    def run_driver(self, error_after=0.2, read_after=0.2, hold_max=2.0):
        events = []
        d = None

        def record(event, **f):
            events.append((event, f, time.monotonic()))
            d.seen(event, **f)

        cycle = [0]

        def link(state):
            events.append(("set-" + state, {}, time.monotonic()))
            if state == "down":
                cycle[0] += 1
                record("LINK_DOWN", cycle=cycle[0])
                if error_after is not None:
                    threading.Timer(error_after, lambda: record("IO_RETRY", error="timeout")).start()
            elif cycle[0] and not any(e == "LINK_UP" and f.get("cycle") == cycle[0] for e, f, _ in events):
                record("LINK_UP", cycle=cycle[0])
                c = cycle[0]
                threading.Timer(read_after, lambda: record("CYCLE_READ_OK", cycle=c)).start()

        d = burst_dual.Driver("t0", hold_max=hold_max, settle=0.01, link=link)
        t = threading.Thread(target=d.cycles, args=(record,))
        t.start()
        d.answer_prompt()
        t.join(20)
        return events

    def test_three_cycles(self):
        ev = self.run_driver()
        names = [e for e, _, _ in ev]
        self.assertEqual(names.count("set-down"), 3)
        self.assertEqual([f["cycle"] for e, f, _ in ev if e == "CYCLE_READ_OK"], [1, 2, 3])
        # Up only after the I/O error of that cycle.
        downs = [i for i, n in enumerate(names) if n == "set-down"]
        for i in downs:
            nxt = names.index("set-up", i)
            self.assertIn("IO_RETRY", names[i:nxt])

    def test_no_io_error_held_hold_max(self):
        t0 = time.monotonic()
        ev = self.run_driver(error_after=None, hold_max=0.3)
        self.assertIn("DRIVER_NOTE", [e for e, _, _ in ev])
        self.assertLess(time.monotonic() - t0, 10)

    def test_stopped_does_not_cycle(self):
        calls = []
        d = burst_dual.Driver("t0", 1, 0, link=lambda s: calls.append(s))
        d.stopped.set()
        d.go.set()
        d.cycles(lambda *a, **k: None)
        self.assertEqual(calls, [])


class Handover(unittest.TestCase):
    """receive() (a job) against owner_seal() (the owner), through a bare repository."""

    def test_start_bundle(self):
        td = Path(tempfile.mkdtemp())
        try:
            bare = td / "remote.git"
            subprocess.run(["git", "init", "-q", "--bare", str(bare)], check=True)
            os.environ["REMOTE_URL"] = str(bare)
            pkg = td / "eXiom_USB4_Linux_Test_RC4.zip"
            pkg.write_bytes(os.urandom(4096))
            owner = td / "owner"
            import aws_private_bundle as apb
            pub = apb.keygen(owner)
            args = x.main.__defaults__  # noqa: F841
            a = type("A", (), dict(remote=str(bare), run_id="gh-1", wait_minutes=1, package=str(pkg),
                                    reply_pub=str(pub)))()
            t = threading.Thread(target=x.owner_seal, args=(a,))
            t.start()
            inbox = x.receive("gh-1", td / "job" / "inbox", wait_minutes=1)
            t.join(60)
            self.assertEqual(inbox.name, "start")
            self.assertEqual((inbox / pkg.name).read_bytes(), pkg.read_bytes())
            self.assertEqual((inbox / "reply.pub.pem").read_bytes(), pub.read_bytes())
            # Both branches are gone once the bundle is in.
            out = subprocess.run(["git", "ls-remote", str(bare)], capture_output=True, text=True).stdout
            self.assertNotIn("aws-private", out)
        finally:
            os.environ.pop("REMOTE_URL", None)
            shutil.rmtree(td)

    def test_evidence_sealed_for_owner(self):
        td = Path(tempfile.mkdtemp())
        try:
            import aws_private_bundle as apb
            owner = td / "owner"
            pub = apb.keygen(owner)
            box = td / "evidence"
            (box / "plain").mkdir(parents=True)
            (box / "plain" / "steps.jsonl").write_text("{}\n")
            (box / "ssh_key").write_text("KEY")
            apb.seal_as(box, "evidence", pub, td / "out" / "evidence")
            blob = (td / "out" / "evidence.tar.enc").read_bytes()
            self.assertNotIn(b"KEY", blob)
            apb.unseal(td / "out" / "evidence", owner / "key.pem", td / "open")
            self.assertEqual((td / "open" / "evidence" / "ssh_key").read_text(), "KEY")
        finally:
            shutil.rmtree(td)


if __name__ == "__main__":
    unittest.main()
