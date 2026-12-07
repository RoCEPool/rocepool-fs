"""libfabric's EFA buffers on huge pages, or ordinary memory when too few
are free (roce/native/ofi_transport.c efa_huge_page_guard): a process that
faults a huge page in with none left gets SIGBUS (3 x i3en.12xlarge,
gh-47729897524). The decision, from a meminfo file."""
import ctypes
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class HugePageDecisionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, ROOT)
        os.environ["ROCEPOOL_BACKEND"] = "ofi"
        try:
            from roce.native.build_lib import ensure_softverbs_lib
            cls.lib = ctypes.CDLL(ensure_softverbs_lib())
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"no OFI transport here: {exc}")
        finally:
            os.environ.pop("ROCEPOOL_BACKEND", None)
        cls.lib.roce_ofi_huge_decide.argtypes = [ctypes.c_char_p, ctypes.c_longlong, ctypes.POINTER(ctypes.c_longlong)]

    def decide(self, text, need):
        with tempfile.NamedTemporaryFile("w", suffix=".meminfo", delete=False) as f:
            f.write(text)
        try:
            free = ctypes.c_longlong(-7)
            return self.lib.roce_ofi_huge_decide(f.name.encode(), need, ctypes.byref(free)), free.value
        finally:
            os.unlink(f.name)

    def test_enough_free_keeps_huge_pages(self):
        self.assertEqual(self.decide("HugePages_Total:    4096\nHugePages_Free:     2048\nHugepagesize:       2048 kB\n",
                                     1024), (1, 4096))

    def test_too_few_free_turns_them_off(self):
        self.assertEqual(self.decide("HugePages_Total:    4096\nHugePages_Free:      100\nHugepagesize:       2048 kB\n",
                                     1024), (0, 200))
        self.assertEqual(self.decide("HugePages_Total:    4096\nHugePages_Free:        0\nHugepagesize:       2048 kB\n",
                                     1), (0, 0))

    def test_none_configured_and_unknown(self):
        self.assertEqual(self.decide("HugePages_Total:       0\nHugePages_Free:        0\nHugepagesize:       2048 kB\n",
                                     1024)[0], -2)
        self.assertEqual(self.decide("MemTotal: 1 kB\n", 1024)[0], -1)
        self.assertEqual(self.lib.roce_ofi_huge_decide(b"/nonexistent/meminfo", 1024, None), -1)


if __name__ == "__main__":
    unittest.main()
