"""Up to which size a request or a reply goes as one copied message is a
setting (ROCE_OFI_SMALL_KIB / ROCE_OFI_SMALL_REPLY_KIB: 16, 32 or 64 KiB)
measured on site and kept per EFA generation: where a copied message and a
pulled payload / pool-sent reply cross over is the NIC's and the provider's
doing, not the storage's."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

CLIENT = r'''
import json, random, sys
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
from roce.remote_engine import RemoteEngine
from roce.protocol import Frame, Op
e = RemoteEngine(sys.argv[2], RoCETransport())
ok = True
for n in (12000, 16000, 16384, 24576, 32000, 32768, 47008, 65400, 65600, 1 << 20):
    data = random.Random(n).randbytes(n)
    e.put("p%d" % n, data)
    ok = ok and e.get("p%d" % n) == data
t = json.loads(RoCETransport().send_request(sys.argv[2], Frame(op=Op.STATS, request_id=1, key="", value=b"")).value)["transport"]
print("RESULT " + json.dumps({"ok": ok, "pulls": t["pull_local_n"] + t["pull_remote_n"], "big_replies": t["big_replies_async"]}))
'''


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class SmallFrameLimitTests(unittest.TestCase):
    """10 sizes, a put and a get each, byte-exact with every setting; the
    server's counters say which way each went"""

    @classmethod
    def setUpClass(cls):
        from roce.native.build_lib import ensure_softverbs_lib
        was = os.environ.get("ROCEPOOL_BACKEND")
        os.environ["ROCEPOOL_BACKEND"] = "ofi"
        try:
            cls.lib = ensure_softverbs_lib()
        finally:
            if was is None:
                os.environ.pop("ROCEPOOL_BACKEND")
            else:
                os.environ["ROCEPOOL_BACKEND"] = was

    def run_sizes(self, port, server_env=None, client_env=None):
        env = dict(os.environ, ROCE_TRANSPORT_LIB=self.lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp")
        for k in ("ROCE_OFI_SMALL_KIB", "ROCE_OFI_SMALL_REPLY_KIB"):
            env.pop(k, None)
        srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                                str(port), "1", "1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                               env=dict(env, **(server_env or {})))
        try:
            _, _, ost = srv.stdout.readline().split()
            r = subprocess.run([sys.executable, "-c", CLIENT, ROOT, ost], env=dict(env, **(client_env or {})),
                               capture_output=True, text=True, timeout=300)
        finally:
            srv.stdin.close()
            srv.wait(timeout=20)
        line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
        self.assertIsNotNone(line, r.stdout + r.stderr)
        res = json.loads(line[7:])
        self.assertTrue(res["ok"], res)
        return res

    def test_default_is_64_kib_both_ways(self):
        res = self.run_sizes(23700)
        self.assertEqual((res["pulls"], res["big_replies"]), (2, 2))     # 65600 and 1 MiB

    def test_16_kib_pulls_and_pool_sends_everything_above_it(self):
        both = {"ROCE_OFI_SMALL_KIB": "16"}
        res = self.run_sizes(23710, both, both)
        self.assertEqual((res["pulls"], res["big_replies"]), (8, 8))     # all but 12000 and 16000

    def test_32_kib(self):
        both = {"ROCE_OFI_SMALL_KIB": "32"}
        res = self.run_sizes(23720, both, both)
        self.assertEqual((res["pulls"], res["big_replies"]), (5, 5))     # 32768, 47008, 65400, 65600, 1 MiB

    def test_replies_alone(self):
        both = {"ROCE_OFI_SMALL_REPLY_KIB": "16"}
        res = self.run_sizes(23730, both, both)
        self.assertEqual((res["pulls"], res["big_replies"]), (2, 8))

    def test_sides_with_different_settings_work_together(self):
        res = self.run_sizes(23740, {"ROCE_OFI_SMALL_KIB": "16"}, {"ROCE_OFI_SMALL_KIB": "64"})
        self.assertEqual((res["pulls"], res["big_replies"]), (2, 8))     # requests: the client's; replies: the server's
        res = self.run_sizes(23750, {}, {"ROCE_OFI_SMALL_KIB": "16"})
        self.assertEqual((res["pulls"], res["big_replies"]), (8, 2))

    def test_anything_else_is_the_default(self):
        both = {"ROCE_OFI_SMALL_KIB": "48", "ROCE_OFI_SMALL_REPLY_KIB": "7"}
        res = self.run_sizes(23760, both, both)
        self.assertEqual((res["pulls"], res["big_replies"]), (2, 2))


def rows(put, get):
    return {"put_24576": {"ops_per_s": put}, "put_47008": {"ops_per_s": put}, "get_24576": {"ops_per_s": get},
            "get_47008": {"ops_per_s": get}}


class CalibrationTests(unittest.TestCase):
    def cal(self, rounds):
        from tools.roce_onsite import calibrate_small_frame
        it = iter(rounds)
        table = {}

        def runner(k):
            nonlocal table
            if k == 16:
                table = next(it)
            return table[k]
        return calibrate_small_frame("x", {}, "x", runner=runner, rounds=len(rounds))

    def test_requests_and_replies_are_chosen_apart(self):
        r = {16: rows(100, 300), 32: rows(200, 250), 64: rows(300, 200)}
        c = self.cal([r, r])
        self.assertEqual(c["chosen"], {"request": 64, "reply": 16})
        self.assertEqual(c["gain_over_default"], {"request": 1.0, "reply": 1.5})

    def test_a_gain_in_one_round_only_keeps_the_default(self):
        a = {16: rows(100, 230), 32: rows(100, 200), 64: rows(300, 200)}
        b = {16: rows(100, 201), 32: rows(100, 200), 64: rows(300, 200)}
        self.assertEqual(self.cal([a, b])["chosen"], {"request": 64, "reply": 64})

    def test_under_3_percent_keeps_the_default(self):
        r = {16: rows(304, 204), 32: rows(100, 100), 64: rows(300, 200)}
        self.assertEqual(self.cal([r, r])["chosen"], {"request": 64, "reply": 64})

    def test_the_fastest_of_several_better_ones(self):
        r = {16: rows(400, 100), 32: rows(500, 100), 64: rows(300, 200)}
        self.assertEqual(self.cal([r, r])["chosen"], {"request": 32, "reply": 64})

    def test_a_failed_candidate_chooses_nothing(self):
        r = {16: {"error": "no READY"}, 32: rows(1, 1), 64: rows(1, 1)}
        c = self.cal([r, r])
        self.assertIsNone(c["chosen"])
        self.assertEqual(c["error"], "no READY")


class ProfileTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.steps = []
        self.step = lambda name, status, detail, **data: self.steps.append((name, status, detail, data)) or True

    def test_generation_from_the_pci_device_id(self):
        from tools.procstat import efa_generation
        base = os.path.join(self.dir, "infiniband")
        drv = os.path.join(self.dir, "drivers", "efa")
        os.makedirs(drv)
        for name, dev in (("rdmap0s26", "0xefa2"), ("rdmap0s27", "0xefa1")):
            d = os.path.join(base, name, "device")
            os.makedirs(d)
            os.symlink(drv, os.path.join(d, "driver"))
            with open(os.path.join(d, "device"), "w") as f:
                f.write(dev + "\n")
        self.assertEqual(efa_generation(base), "efa1")
        self.assertIsNone(efa_generation(os.path.join(self.dir, "nothing")))

    def step_run(self, env, generation, profile, calibrate=None):
        from tools.roce_onsite import small_frame_step
        pf = {"env": {}}
        small_frame_step("10.0.0.1", env, pf, "kv", os.path.join(self.dir, "roce_env.sh"), self.step, generation,
                         profile=profile, calibrate=calibrate or (lambda *a: self.fail("measured though a value is kept")))
        return pf["env"]

    def test_measured_once_then_kept_for_the_generation(self):
        from tools.roce_onsite import efa_profile, fix_efa_profile
        r = {16: rows(100, 300), 32: rows(200, 250), 64: rows(300, 200)}
        cal = {"table": r, "rounds": [r, r], "chosen": {"request": 64, "reply": 16},
               "score": {"request": {16: 100.0, 32: 200.0, 64: 300.0}, "reply": {16: 300.0, 32: 250.0, 64: 200.0}},
               "gain_over_default": {"request": 1.0, "reply": 1.5}, "sizes": [24576, 47008], "threads": 4}
        env = {}
        pfenv = self.step_run(env, "efa2", {}, calibrate=lambda *a: cal)
        self.assertEqual((env["ROCE_OFI_SMALL_KIB"], env["ROCE_OFI_SMALL_REPLY_KIB"]), ("64", "16"))
        self.assertEqual(pfenv["ROCE_OFI_SMALL_REPLY_KIB"], "16")
        with open(os.path.join(self.dir, "roce_env.sh")) as f:
            self.assertIn("ROCE_OFI_SMALL_REPLY_KIB", f.read())
        name, status, detail, data = self.steps[-1]
        self.assertEqual((name, status, data["efa_generation"]), ("small-frame", "PASS", "efa2"))
        self.assertIn("16 KiB (replies, x1.5)", detail)
        # --fix-profile: the report's measurement, kept by generation
        rep, prof = os.path.join(self.dir, "onsite_report.json"), os.path.join(self.dir, "efa_profiles.json")
        with open(rep, "w") as f:
            json.dump({"steps": {"small-frame": {"status": status, "detail": detail, **data}}}, f)
        self.assertIn("efa2: ROCE_OFI_SMALL_KIB=64 ROCE_OFI_SMALL_REPLY_KIB=16", fix_efa_profile(rep, prof))
        kept = efa_profile("efa2", prof)
        self.assertEqual((kept["ROCE_OFI_SMALL_KIB"], kept["ROCE_OFI_SMALL_REPLY_KIB"]), (64, 16))
        self.assertEqual(efa_profile("efa0", prof), {})
        # the next run on that generation does not measure
        env2 = {}
        self.step_run(env2, "efa2", kept)
        self.assertEqual((env2["ROCE_OFI_SMALL_KIB"], env2["ROCE_OFI_SMALL_REPLY_KIB"]), ("64", "16"))
        self.assertIn("kept for EFA generation efa2", self.steps[-1][2])

    def test_a_value_from_the_caller_is_left_alone(self):
        env = {"ROCE_OFI_SMALL_KIB": "32"}
        self.step_run(env, "efa2", {"ROCE_OFI_SMALL_KIB": 16})
        self.assertEqual(env, {"ROCE_OFI_SMALL_KIB": "32"})

    def test_a_failed_measurement_warns_and_changes_nothing(self):
        env = {}
        self.step_run(env, "efa1", {}, calibrate=lambda *a: {"table": {16: {"error": "x"}}, "chosen": None, "error": "x"})
        self.assertEqual(env, {})
        self.assertEqual(self.steps[-1][1], "WARN")

    def test_nothing_to_keep(self):
        from tools.roce_onsite import fix_efa_profile
        rep = os.path.join(self.dir, "r.json")
        with open(rep, "w") as f:
            json.dump({"steps": {}}, f)
        self.assertIn("nothing to keep", fix_efa_profile(rep, os.path.join(self.dir, "p.json")))

    def test_shipped_profile_file_is_valid_and_configs_pin_the_limit(self):
        from tools.roce_onsite import CONFIGS, EFA_PROFILES
        with open(EFA_PROFILES) as f:
            self.assertIn("generations", json.load(f))
        self.assertEqual(CONFIGS["sf16"][1]["ROCE_OFI_SMALL_KIB"], "16")
        self.assertEqual(CONFIGS["sf32"][1]["ROCE_OFI_SMALL_REPLY_KIB"], "32")
        self.assertTrue(all(c[1]["ROCE_OFI_SMALL_KIB"] == "64" for n, c in CONFIGS.items() if not n.startswith("sf")))


if __name__ == "__main__":
    unittest.main()
