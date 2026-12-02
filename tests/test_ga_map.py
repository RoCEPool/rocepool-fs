"""Mapped regions of global memory (rpga_map, roce/native/rocepool_ga_map.c):
ordinary addresses whose pages live in the OSTs' global address regions,
this host's memory a bounded cache (userfaultfd). Driven by
tests/ga_map_check.c against 4 native OSTs.

Checked, with 1 and with 8 fault threads:
- sparse writes: untouched pages read zero and need no read from an OST;
- read-only passes over a mapping 8x the cache: pages are dropped, none is
  written back (clean pages are not);
- 256 MiB written by 4 threads through a 32 MiB cache, then checked byte by
  byte: every page written back once and read back once;
- random updates by 8 threads of words that share every page (word w is
  thread w % 8's), each update depending on the word's last value, through
  a cache an eighth of the mapping: pages are written back and read again
  hundreds of thousands of times while other threads write to them, and
  every word ends right;
- the periodic stats line (ROCEPOOL_GA_MAP_STATS_SEC) on stderr;
- regions come in chunks with their first write-back: a sparse mapping far
  larger than all the OSTs' global memory works (one region per OST at once
  had the OST populate and register 371 GiB inside one request, and the
  client timed out -- gh-46887865773).
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@unittest.skipUnless(shutil.which("gcc") and os.path.exists("/proc/sys/vm"), "needs gcc and Linux")
class MappedRegionTests(unittest.TestCase):
    port = 24900

    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_kv_lib, ensure_softverbs_lib
        lib = ensure_kv_lib()[0]
        cls.tmp = tempfile.mkdtemp()
        cls.check = os.path.join(cls.tmp, "ga_map_check")
        libdir = os.path.dirname(lib)
        subprocess.run(["gcc", "-O2", "-g", "-Wall", "-Wextra", "-Werror", "-pthread", "-I",
                        os.path.join(ROOT, "roce", "native"), os.path.join(ROOT, "tests", "ga_map_check.c"),
                        "-o", cls.check, lib, f"-Wl,-rpath,{libdir}"], check=True)
        cls.env = dict(os.environ, ROCE_TRANSPORT_LIB=ensure_softverbs_lib(), ROCEPOOL_KV_LIB=lib,
                       PYTHONPATH=ROOT, ROCEPOOL_OST_GA_MIB="512")
        cls.srv = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, "tests", "fakes", "native_cluster.py"),
                                    ROOT, str(cls.port), "0", "4"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   text=True, env=cls.env)
        cls.osts = cls.srv.stdout.readline().split()[-1]

    @classmethod
    def tearDownClass(cls):
        cls.srv.stdin.close()
        cls.srv.wait(timeout=30)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def check_run(self, *args, threads=8, **env) -> tuple[dict, str]:
        out = subprocess.run([self.check, self.osts, *map(str, args)], capture_output=True, text=True, timeout=600,
                             env=dict(self.env, ROCEPOOL_GA_MAP_THREADS=str(threads), **env))
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr[-2000:])
        r = json.loads(out.stdout.strip().splitlines()[-1])
        self.assertTrue(r["ok"], r)
        self.assertEqual(r["error"], 0, r)
        self.assertEqual(r["threads"], threads)
        return r, out.stderr

    def test_sparse_pages_are_zero_without_reads(self):
        for th in (1, 8):
            r, _ = self.check_run("sparse", 64, 8, 4, threads=th)
            self.assertEqual((r["reads"], r["writebacks"]), (0, 0), r)

    def test_clean_pages_are_dropped_not_written_back(self):
        for th in (1, 8):
            r, _ = self.check_run("reread", 64, 8, 4, threads=th)
            self.assertEqual(r["write_protect"], 1, "the kernel write-protects (userfaultfd WP)")
            self.assertEqual(r["writebacks"], 0, r)
            self.assertGreaterEqual(r["evictions"], 1024 - 128, r)

    def test_fill_through_a_small_cache(self):
        for th in (1, 8):
            r, _ = self.check_run("fill", 256, 32, 4, threads=th)
            self.assertEqual(r["writebacks"], 4096, r)   # 256 MiB of 64 KiB pages, each once
            self.assertEqual(r["reads"], 4096, r)        # and each read back once by the check

    def test_sparse_mapping_larger_than_the_osts_memory(self):
        # 8 GiB mapped over 4 OSTs of 512 MiB global memory each; sparse writes touch
        # 8 pages (their chunks only), 1 MiB chunks
        r, _ = self.check_run("sparse", 8192, 64, 4, threads=8, ROCEPOOL_GA_MAP_CHUNK_MIB="1")
        self.assertEqual(r["reads"], 0, r)

    def test_threads_updating_shared_pages_through_a_small_cache(self):
        r, err = self.check_run("random", 128, 16, 8, threads=8, ROCEPOOL_GA_MAP_STATS_SEC="1")
        self.assertGreater(r["writebacks"], 10000, r)  # thrashing: written back and read again, under writes
        self.assertGreater(r["reads"], 10000, r)
        stats = [l for l in err.splitlines() if " stats {" in l]
        self.assertTrue(stats, err[-1000:])
        last = json.loads(stats[-1].split(" stats ", 1)[1])
        self.assertEqual(last["when"], "unmap")
        self.assertEqual(last["threads"], 8)


if __name__ == "__main__":
    unittest.main()
