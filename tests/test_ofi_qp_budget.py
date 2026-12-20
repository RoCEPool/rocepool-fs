"""EFA queue pairs are a per-device budget shared by every process on a
host: each libfabric endpoint takes one. On 2 x hpc6id.32xlarge
(gh-50476519402, 64 vCPU) the transport checks' servers -- 16 endpoints
each -- took every queue pair of the first device and the next server
failed with "fi_enable: Cannot allocate memory": the paid run stopped at
its third step. The counts are now settled before anything starts
(tools/procstat.py qp_plan), and ROCE_OFI_TEST_EP_LIMIT rehearses a
device running out on libfabric's tcp provider."""
import json
import os
import shutil
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from tools.procstat import default_server_eps, qp_plan  # noqa: E402


class QpPlanTests(unittest.TestCase):
    def test_unknown_count_changes_nothing(self):
        p = qp_plan(None, 2, 16, 32, 2)
        self.assertIsNone(p["fits"])
        self.assertEqual((p["server_eps"], p["client_eps"], p["changed"]), (16, 2, []))

    def test_what_fits_is_left_alone(self):
        p = qp_plan(256, 2, 16, 32, 2)  # 32 + 64 + 16 = 112
        self.assertTrue(p["fits"])
        self.assertEqual((p["server_eps"], p["client_eps"], p["need"], p["changed"]), (16, 2, 112, []))

    def test_servers_come_down_first(self):
        p = qp_plan(100, 2, 16, 32, 2)  # 64 for ranks, 16 spare: 20 left for 2 servers
        self.assertTrue(p["fits"])
        self.assertEqual((p["server_eps"], p["client_eps"]), (10, 2))
        self.assertLessEqual(p["need"], 100)
        self.assertEqual(p["changed"], ["server endpoints 16 -> 10"])

    def test_then_the_ranks(self):
        p = qp_plan(64, 1, 16, 32, 2)  # ranks at 2 alone need 64
        self.assertTrue(p["fits"])
        self.assertEqual(p["client_eps"], 1)
        self.assertGreaterEqual(p["server_eps"], 4)
        self.assertLessEqual(p["need"], 64)

    def test_says_so_when_nothing_fits(self):
        p = qp_plan(48, 2, 16, 64, 2)
        self.assertFalse(p["fits"])
        self.assertEqual((p["server_eps"], p["client_eps"]), (4, 1))

    def test_default_server_endpoints_follow_the_transport(self):
        self.assertEqual([default_server_eps(c) for c in (2, 8, 48, 64, 96)], [2, 2, 12, 16, 16])


class FitQueuePairsTests(unittest.TestCase):
    def servers(self, nodes, per_node):
        return [{"kind": k, "node": n, "addr": f"10.0.0.{n}:{7000 + i}", "env": {}}
                for n in range(nodes) for i, k in enumerate(per_node)]

    def test_no_efa_no_plan(self):
        from tools.io500_run import fit_queue_pairs
        self.assertIsNone(fit_queue_pairs(self.servers(2, ["mdt", "ost"]), [{"cores": 64}] * 2, [0, 1], 32, 0, 1))

    def test_hpc6id_numa_rails_worst_case_every_server_on_one_device(self):
        from tools.io500_run import fit_queue_pairs
        sv = self.servers(2, ["mdt"] * 4 + ["ost"] * 4)
        for s in sv:
            s["env"]["ROCE_OFI_RAIL"] = "numa"
        qp = fit_queue_pairs(sv, [{"cores": 64, "efa_max_qp": 256}] * 2, [0, 1], 32, 0, 2)
        self.assertTrue(qp["fits"])
        self.assertEqual(qp["client_eps"], 2)
        # 8 servers + 32 ranks and 32 tools at 2 each + 16 spare within 256: 14 endpoints per server, not 16
        self.assertEqual({s["env"]["ROCE_OFI_SERVER_EPS"] for s in sv}, {"14"})
        self.assertLessEqual(qp["hosts"]["0"]["need"], 256)

    def test_rails_in_turn_count_the_busiest(self):
        from tools.io500_run import fit_queue_pairs
        sv = self.servers(1, ["mdt"] * 4 + ["ost"] * 4)
        for i, s in enumerate(sv):
            s["env"]["ROCE_OFI_RAIL"] = str(i % 2)
        qp = fit_queue_pairs(sv, [{"cores": 64, "efa_max_qp": 256}], [0], 32, 0, 2)
        self.assertTrue(qp["fits"])  # 4 x 16 + 64 x 2 + 16 = 208
        self.assertEqual(qp["hosts"]["0"]["need"], 208)
        self.assertFalse(any("ROCE_OFI_SERVER_EPS" in s["env"] for s in sv))
        self.assertIn("fits on every host", qp["lines"][0])

    def test_i3en_as_it_ran_is_left_alone(self):
        from tools.io500_run import fit_queue_pairs
        sv = self.servers(3, ["mdt"] * 3 + ["ost"] * 3)
        qp = fit_queue_pairs(sv, [{"cores": 48, "efa_max_qp": 256}] * 3, [0, 1, 2], 32, 0, 1)
        self.assertTrue(qp["fits"])  # 6 x 12 + 64 x 2 + 16 = 216
        self.assertEqual(qp["client_eps"], 2)
        self.assertFalse(any("ROCE_OFI_SERVER_EPS" in s["env"] for s in sv))

    def test_a_small_device_sizes_servers_and_ranks_on_every_host(self):
        from tools.io500_run import fit_queue_pairs
        sv = self.servers(2, ["mdt", "mdt", "ost", "ost"])
        facts = [{"cores": 64, "efa_max_qp": 256}, {"cores": 64, "efa_max_qp": 100}]
        qp = fit_queue_pairs(sv, facts, [0, 1], 32, 0, 1)
        self.assertTrue(qp["fits"])
        self.assertEqual(qp["client_eps"], 1)  # node 1 has room for one per process: every host runs with one
        self.assertEqual(qp["hosts"]["0"]["client_eps"], 1)
        self.assertLessEqual(qp["hosts"]["1"]["need"], 100)
        small = [s for s in sv if s["node"] == 1]
        self.assertTrue(all(int(s["env"]["ROCE_OFI_SERVER_EPS"]) == qp["hosts"]["1"]["server_eps"] for s in small))

    def test_does_not_fit(self):
        from tools.io500_run import fit_queue_pairs
        qp = fit_queue_pairs(self.servers(1, ["mdt", "ost"]), [{"cores": 64, "efa_max_qp": 40}], [0], 64, 0, 1)
        self.assertFalse(qp["fits"])
        self.assertIn("does NOT fit", " ".join(qp["lines"]))


class ScenarioEnvTests(unittest.TestCase):
    def pf(self, qps):
        return {"backend": "ofi", "checks": [{"check": "device", "efa_qp_by_device": qps}]}

    def test_verbs_untouched(self):
        from tools.roce_onsite import scenario_env
        env = {"A": "1"}
        self.assertEqual(scenario_env(env, {"backend": "verbs", "checks": []}), (env, ""))

    def test_sized_to_the_smallest_device(self):
        from tools.roce_onsite import SCENARIO_SERVERS, scenario_env
        env, why = scenario_env({}, self.pf({"rdmap0s26": 96, "rdmap0s27": 128}), cores=64)
        eps = int(env["ROCE_OFI_SERVER_EPS"])
        self.assertEqual(eps, 3)
        self.assertLessEqual(SCENARIO_SERVERS * eps + 24, 96)
        self.assertIn("96 queue pairs", why)

    def test_plenty_keeps_the_default(self):
        from tools.roce_onsite import scenario_env
        env, _ = scenario_env({}, self.pf({"rdmap0s27": 1024}), cores=64)
        self.assertEqual(env["ROCE_OFI_SERVER_EPS"], "16")
        env, _ = scenario_env({}, self.pf({"rdmap0s27": 256}), cores=48)  # i3en.12xlarge: (256 - 24) // 20 = 11
        self.assertEqual(env["ROCE_OFI_SERVER_EPS"], "11")

    def test_unknown_count_is_careful_and_a_set_value_is_kept(self):
        from tools.roce_onsite import scenario_env
        env, why = scenario_env({}, self.pf({}), cores=64)
        self.assertEqual(env["ROCE_OFI_SERVER_EPS"], "8")
        self.assertIn("unknown", why)
        env, why = scenario_env({"ROCE_OFI_SERVER_EPS": "3"}, self.pf({"d": 96}), cores=64)
        self.assertEqual((env["ROCE_OFI_SERVER_EPS"], why), ("3", ""))

    def test_error_names_the_scenario_line(self):
        from tools.roce_onsite import error_gist
        err = ('Traceback (most recent call last):\n  File "/r/tests/fakes/pool_scenario.py", line 155, in <module>\n'
               '    srv_t.serve(f_addr, slowish)\n  File "/r/roce/roce_transport.py", line 90, in serve\n'
               'roce.roce_transport.RoCENotAvailable: fi_enable: Cannot allocate memory (-12)\n')
        g = error_gist(err)
        self.assertIn("Cannot allocate memory", g)
        self.assertIn("pool_scenario.py\", line 155", g)


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class DeviceOutOfQueuePairsTests(unittest.TestCase):
    """both transport scenarios as the on-site run starts them, on a device
    with the 256 queue pairs hpc6id.32xlarge's have: what happened there
    with the 16 endpoints per server of 64 cores, then the same with the
    sizing the run now applies"""
    PF = {"backend": "ofi", "checks": [{"check": "device", "efa_qp_by_device": {"rdmap0s26": 256, "rdmap0s27": 256}}]}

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

    def run_both(self, port, eps):
        from tools.roce_onsite import eval_native, eval_pool, run_scenario
        env = dict(os.environ, PYTHONPATH=ROOT, ROCE_TRANSPORT_LIB=self.lib, ROCE_OFI_PROVIDER="tcp",
                   ROCE_OFI_TEST_EP_LIMIT="256", ROCE_OFI_SERVER_EPS=str(eps))
        return (eval_pool(run_scenario("pool_scenario.py", port, "127.0.0.1", env)),
                eval_native(run_scenario("native_scenario.py", port + 200, "127.0.0.1", env)))

    def test_default_endpoints_of_64_cores_run_out_where_they_did_on_site(self):
        pool, native = self.run_both(23400, default_server_eps(64))
        self.assertEqual(pool, [])
        self.assertIn("Cannot allocate memory", json.dumps(native))
        self.assertIn("in py_ost", json.dumps(native))

    def test_default_endpoints_of_48_cores_fit(self):
        self.assertEqual(self.run_both(24400, default_server_eps(48)), ([], []))  # i3en.12xlarge: why it never showed

    def test_sized_endpoints_pass(self):
        from tools.roce_onsite import scenario_env
        env, why = scenario_env({}, self.PF, cores=64)
        self.assertEqual(env["ROCE_OFI_SERVER_EPS"], "11")
        self.assertIn("256 queue pairs", why)
        self.assertEqual(self.run_both(25400, env["ROCE_OFI_SERVER_EPS"]), ([], []))


if __name__ == "__main__":
    unittest.main()
