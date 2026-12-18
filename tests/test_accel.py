"""roce/native/accel (the asynchronous I/O acceleration subsystem): its own
`make check` -- the engine, the cuFile round trip under emulation, the
parameter scan's gates and two OST processes -- run with the repository's
tests, so a change to the interfaces it sits on (cuFile, devmem, GA) that
breaks it is seen."""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ACCEL = os.path.join(ROOT, "roce", "native", "accel")


@unittest.skipUnless(shutil.which("g++") and shutil.which("make"), "needs g++ and make")
class AccelTests(unittest.TestCase):
    def test_make_check(self):
        # in a copy of roce/native: nothing is built inside the checkout
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        native = os.path.join(tmp, "native")
        shutil.copytree(os.path.join(ROOT, "roce", "native"), native,
                        ignore=shutil.ignore_patterns("*.so", "*.o", "__pycache__", "results", "demo"))
        env = {k: v for k, v in os.environ.items() if not k.startswith("ROCEPOOL_") and k != "LD_PRELOAD"}
        r = subprocess.run(["make", "-C", os.path.join(native, "accel"), "check"], env=env,
                           capture_output=True, text=True, timeout=900)
        out = r.stdout + r.stderr
        self.assertEqual(r.returncode, 0, out[-4000:])
        for line in ("PASS async write, offset read, byte comparison, EOF",
                     "PASS blocked submit, bounds, atomic batch, backpressure",
                     "PASS two OSTs, mixed batch, offset isolation"):
            self.assertIn(line, out)
        self.assertRegex(out, r"Ran \d+ tests in [\d.]+s\s+OK")

        # --cold (RPACC_COLD=1): the file's pages are dropped before every
        # timed pass, so the pass reads the storage device; disk_bytes says
        # how much of it did. Hot, nothing comes from the device.
        import json
        accel = os.path.join(native, "accel")
        data = os.path.join(tmp, "data.bin")
        with open(data, "wb") as f:
            f.write(os.urandom(32 << 20))
            f.flush()
            os.fsync(f.fileno())
        fstype = subprocess.run(["stat", "-f", "-c", "%T", tmp], capture_output=True, text=True).stdout.strip()
        rows = {}
        for cold in ("0", "1"):
            r = subprocess.run(["./bench", "./emu.so", data, "3", "32", "4", "64", "8", "262144", "4", "4", "8", "0", "1", "2"],
                               cwd=accel, env=dict(env, RPACC_SOURCE="file", RPACC_COLD=cold, ROCEPOOL_DEV_EMU="1"),
                               capture_output=True, text=True, timeout=300)
            self.assertEqual(r.returncode, 0, r.stderr[-2000:])
            rows[cold] = json.loads(r.stdout)
            self.assertTrue(rows[cold]["verified"])
            self.assertEqual(rows[cold]["cold"], int(cold))
        self.assertEqual(rows["0"]["disk_bytes"], 0, rows["0"])  # just written and read: all of it cached
        if fstype in ("ext2/ext3", "xfs", "btrfs"):  # a file system on a block device (not tmpfs, overlay, ...)
            self.assertGreaterEqual(rows["1"]["disk_bytes"], 0.9 * rows["1"]["bytes"], rows["1"])

    def test_emulation_build_stops_when_the_vendor_load_line_moves(self):
        """emu.so removes rocepool_cufile.c's load of the vendor libraries
        from the text; if that line changes, the build must fail, not
        quietly build an 'emulation' that loads the real libraries"""
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        native = os.path.join(tmp, "native")
        shutil.copytree(os.path.join(ROOT, "roce", "native"), native,
                        ignore=shutil.ignore_patterns("*.so", "*.o", "__pycache__", "results", "demo"))
        src = os.path.join(native, "rocepool_cufile.c")
        with open(src) as f:
            text = f.read()
        self.assertEqual(len(re.findall(r"^        load_real\(\);$", text, re.M)), 1)
        with open(src, "w") as f:
            f.write(re.sub(r"^        load_real\(\);$", "        load_real( );", text, flags=re.M))
        r = subprocess.run(["make", "-C", os.path.join(native, "accel"), "emu.so"], capture_output=True, text=True, timeout=300)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("expected exactly one 'load_real();' line", r.stderr)
        self.assertFalse(os.path.exists(os.path.join(native, "accel", "emu.so")))

    def test_a_profile_is_keyed_by_the_checked_out_commit(self):
        sys.path.insert(0, ACCEL)
        try:
            import scan
        finally:
            sys.path.remove(ACCEL)
        rev = scan.source_revision()
        head = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True)
        if head.returncode:
            self.assertEqual(rev, "unknown")  # not a git checkout
        else:
            self.assertIn(rev, (head.stdout.strip(), head.stdout.strip() + "-dirty"))


if __name__ == "__main__":
    unittest.main()
