#!/usr/bin/env python3
"""Rebuilds what a replaced RoCEPool server held of erasure-coded files.

A replacement OST needs nothing said to it: started empty (with the cluster's
ROCEPOOL_EC_K / ROCEPOOL_EC_MATCH) and not as part of a new cluster, it takes
itself for one, answers UNAVAILABLE for a coded stripe it does not have, and
readers take that from its group. This tool reads every file under the given
directories once through the interception library with ROCEPOOL_EC_REPAIR=1:
each stripe a read had to rebuild is written back to its server, each
group's missing parity is made again. After a pass without an error it tells
the servers, and the replacement is an ordinary member from then on (it
keeps that beside its log); after one with errors it does not, and readers
go on rebuilding.

    ROCEPOOL_MDTS=... ROCEPOOL_OSTS=... ROCEPOOL_EC_K=8 \\
        python3 tools/ec_repair.py --prefix /mnt/rocepool /mnt/rocepool/datafiles/ior-easy
"""
import argparse
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

WALK = r"""
import os, sys
files = errors = nbytes = 0
for top in sys.argv[1:]:
    for d, _, names in os.walk(top):
        for n in names:
            p = os.path.join(d, n)
            try:
                with open(p, "rb") as f:
                    while True:
                        b = f.read(8 << 20)
                        if not b:
                            break
                        nbytes += len(b)
                files += 1
            except OSError as e:
                errors += 1
                print("ERROR", p, e, file=sys.stderr)
print("REPAIR files=%d bytes=%d errors=%d" % (files, nbytes, errors))
sys.exit(1 if errors else 0)
"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--prefix", required=True, help="the path prefix the interception library serves (ROCEPOOL_PREFIX)")
    ap.add_argument("--lib", help="librocepool_intercept.so (default: built from this tree)")
    ap.add_argument("dirs", nargs="+", help="directories under the prefix to read through")
    a = ap.parse_args()
    lib = a.lib
    if not lib:
        sys.path.insert(0, ROOT)
        from roce.native.build_lib import ensure_intercept_lib
        lib = ensure_intercept_lib()
    env = dict(os.environ, LD_PRELOAD=lib, ROCEPOOL_PREFIX=a.prefix, ROCEPOOL_EC_REPAIR="1", ROCEPOOL_EC_STATS="1")
    r = subprocess.run([sys.executable, "-c", WALK, *a.dirs], env=env, capture_output=True, text=True)
    sys.stdout.write(r.stdout)
    for line in r.stderr.splitlines():
        if line.startswith("ERROR") or "rocepool: ec " in line:
            print(line)
    if r.returncode:
        print("ec_repair: errors: the servers were NOT told they are whole again", file=sys.stderr)
        return r.returncode
    probe = os.path.join(a.dirs[0], ".ec-rebuilt.%d" % os.getpid())
    done = subprocess.run([sys.executable, "-c", "import os,sys; open(sys.argv[1],'w').close(); os.remove(sys.argv[1])", probe],
                          env=dict(env, ROCEPOOL_EC_REBUILT="1", ROCEPOOL_EC_REPAIR="0"), capture_output=True, text=True)
    told = [l for l in done.stderr.splitlines() if "rocepool: ec rebuilt told to" in l]
    print(told[-1] if told else "ec_repair: could not tell the servers: " + done.stderr[-300:])
    if not told or done.returncode:
        return 1
    n, m = told[-1].split("told to ")[1].split(" servers")[0].split(" of ")
    return 0 if n == m else 1


if __name__ == "__main__":
    sys.exit(main())
