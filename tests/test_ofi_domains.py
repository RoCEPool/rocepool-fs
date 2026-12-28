"""A server's endpoints over several fabric domains of one device
(ROCE_OFI_SERVER_DOMAINS): a provider that takes one lock per domain for
everything its endpoints send and receive (EFA) otherwise moves a server's
bytes on one core, whatever its endpoints and threads. Every client is in
every domain's address vector at the same index, each endpoint has its own
domain's buffers and keys; small requests, requests the server pulls from the
client's memory and large replies must come back right through any of them,
from many threads at once, with one rail and with two."""
import os
import shutil
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
from test_ofi_rails import CLIENT  # noqa: E402


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class OfiServerDomainsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, ROOT)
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

    def run_with(self, port, domains, eps, rails):
        env = dict(os.environ, ROCE_TRANSPORT_LIB=self.lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                   ROCE_OFI_RAILS=str(rails), ROCE_OFI_SERVER_EPS=str(eps), ROCE_OFI_SERVER_DOMAINS=str(domains))
        p = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"), ROOT,
                              str(port), "0", "2"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True, env=env)
        try:
            line = p.stdout.readline().split()
            self.assertEqual(line[:1], ["READY"], p.stderr.read() if p.poll() is not None else line)
            cenv = dict(os.environ, ROCE_TRANSPORT_LIB=self.lib, PYTHONPATH=ROOT, ROCE_OFI_PROVIDER="tcp",
                        ROCE_OFI_RAILS=str(rails), ROCE_OFI_CLIENT_EPS="4")
            r = subprocess.run([sys.executable, "-c", CLIENT, ROOT, line[-1]], env=cenv, capture_output=True,
                               text=True, timeout=300)
            out = {l.split(" ", 1)[0]: l.split(" ", 1)[1] for l in r.stdout.splitlines() if " " in l}
            self.assertIn("BAD", out, r.stdout + r.stderr)
        finally:
            if p.poll() is None:
                p.stdin.close()
                p.wait(timeout=20)
        return out, p.stderr.read()

    def test_four_endpoints_over_four_domains(self):
        out, err = self.run_with(25100, 4, 4, 1)
        self.assertEqual(out["BAD"], "[]")
        self.assertIn("4 endpoints over 4 domains", err)

    def test_more_domains_than_endpoints_is_one_each(self):
        out, err = self.run_with(25140, 8, 2, 1)
        self.assertEqual(out["BAD"], "[]")
        self.assertIn("2 endpoints over 2 domains", err)

    def test_with_two_client_rails(self):
        out, err = self.run_with(25180, 3, 6, 2)
        self.assertEqual(out["BAD"], "[]")
        self.assertIn("6 endpoints over 3 domains", err)

    def test_one_domain_says_nothing(self):
        out, err = self.run_with(25220, 1, 4, 1)
        self.assertEqual(out["BAD"], "[]")
        self.assertNotIn("domains", err)


if __name__ == "__main__":
    unittest.main()
