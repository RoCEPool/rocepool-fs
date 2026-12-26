"""ROCEPOOL_CRASH_REPORT (roce/native/rocepool_intercept.c): a process under
the interception library that dies of SIGBUS or SIGSEGV says where -- the
faulting address, the mapping it falls in, a backtrace -- and still dies of
the same signal. 6 x i3en.12xlarge converged (gh-46646451390): both IO500
client probes died of "Bus error" and nothing said where.

The SIGBUS here is the textbook one: a shared mapping of a file, the file
truncated, the page past its new end touched (what a full /dev/shm does to
a shared-memory segment's pages)."""
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PROG = r"""
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
int main(int argc, char **argv) {
    if (argv[1][0] == 's') { volatile int *p = (int *)16; return *p; }     /* SIGSEGV, unmapped */
    int fd = open(argv[2], O_RDWR | O_CREAT | O_TRUNC, 0600);
    ftruncate(fd, 8192);
    char *m = mmap(NULL, 8192, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    m[0] = 1;
    ftruncate(fd, 0);                       /* the segment's pages are gone */
    if (argv[1][0] == 'h') signal(SIGBUS, SIG_IGN), signal(SIGBUS, SIG_DFL);
    m[4096] = 2;                            /* SIGBUS */
    return 0;
}
"""


@unittest.skipUnless(shutil.which("gcc"), "needs gcc")
class CrashReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_intercept_lib
        cls.lib = ensure_intercept_lib()
        cls.tmp = tempfile.mkdtemp()
        src = os.path.join(cls.tmp, "crash.c")
        with open(src, "w") as f:
            f.write(PROG)
        cls.prog = os.path.join(cls.tmp, "crash")
        subprocess.run(["gcc", "-O0", "-g", src, "-o", cls.prog], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def run_prog(self, mode, **env):
        seg = os.path.join(self.tmp, f"shm-segment-{mode}")
        r = subprocess.run([self.prog, mode, seg], capture_output=True, text=True, timeout=60,
                           env=dict(os.environ, LD_PRELOAD=self.lib, **env))
        return r, seg

    def test_sigbus_names_the_mapping(self):
        r, seg = self.run_prog("b")
        self.assertEqual(r.returncode, -signal.SIGBUS, r.stderr)      # still dies of it
        line = next(l for l in r.stderr.splitlines() if l.startswith("rocepool: crash"))
        self.assertIn(" SIGBUS ", line)
        self.assertIn(f"mapping: ", line)
        self.assertIn(seg, line)                                       # the file whose page faulted
        self.assertIn("crash", r.stderr.split(line, 1)[1])             # a backtrace (the program's frames)

    def test_sigsegv_unmapped(self):
        r, _ = self.run_prog("s")
        self.assertEqual(r.returncode, -signal.SIGSEGV, r.stderr)
        line = next(l for l in r.stderr.splitlines() if l.startswith("rocepool: crash"))
        self.assertIn(" SIGSEGV ", line)
        self.assertIn("addr 0x10", line)
        self.assertIn("mapping: none (unmapped)", line)

    def test_off(self):
        r, _ = self.run_prog("b", ROCEPOOL_CRASH_REPORT="0")
        self.assertEqual(r.returncode, -signal.SIGBUS)
        self.assertNotIn("rocepool: crash", r.stderr)


if __name__ == "__main__":
    unittest.main()
