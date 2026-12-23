"""The one-message size limit (ROCE_OFI_SMALL_KIB / ROCE_OFI_SMALL_REPLY_KIB)
measured across the two-node link of this host -- two network namespaces,
libfabric's tcp provider -- instead of on loopback: a native OST on node A,
rocepool-kv-bench on node B. A first judgment where there is no EFA; what
an EFA host measures itself is tools/roce_onsite.py's small-frame step.

    sudo python3 tools/small_frame_scan.py [--rounds 3] [--secs 2] [--threads 4] [--sizes 24576,47008] [--out FILE]

Per candidate (16, 32, 64 KiB), every round: puts and gets per second at
each size. Requests are judged by the puts, replies by the gets, as on
site (calibrate_small_frame)."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--secs", type=float, default=2.0)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--sizes", default="24576,47008")
    ap.add_argument("--out", default="small_frame_scan.json")
    a = ap.parse_args()
    os.environ["ROCEPOOL_BACKEND"] = "ofi"
    from roce.native.build_lib import ensure_kv_lib, ensure_softverbs_lib
    from tools.roce_onsite import SMALL_FRAME_CANDIDATES, SPIN_SERVER, calibrate_small_frame
    from tools.topology import Topology
    lib = ensure_softverbs_lib()
    _, kv_bench = ensure_kv_lib()
    topo = Topology.current()
    topo.up()
    sizes = [int(x) for x in a.sizes.split(",")]
    env = dict(os.environ, ROCE_TRANSPORT_LIB=lib, ROCE_BACKEND="ofi", ROCE_OFI_PROVIDER="tcp", PYTHONPATH=ROOT)
    ip, port = topo.ip["A"], [21480]

    def run_one(kib):
        e = dict(env, ROCE_OFI_SMALL_KIB=str(kib), ROCE_OFI_SMALL_REPLY_KIB=str(kib))
        port[0] += 1
        srv = subprocess.Popen(topo.launch["A"].cmd([sys.executable, "-c", SPIN_SERVER, ROOT, f"{ip}:{port[0]}"]),
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=e)
        try:
            line = srv.stdout.readline()
            if not line.startswith("READY"):
                return {"error": (line + srv.stderr.read())[-300:]}
            addr, res = line.split()[1], {}
            for size in sizes:
                for mode in ("put", "get"):
                    r = subprocess.run(topo.launch["B"].cmd([kv_bench, addr, str(a.threads), str(a.secs), str(size), mode]),
                                       capture_output=True, text=True, env=e, timeout=180)
                    m = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
                    if not m:
                        return {"error": (r.stdout + r.stderr)[-300:]}
                    res[f"{mode}_{size}"] = json.loads(m[len("RESULT "):])
            return res
        finally:
            srv.stdin.close()
            try:
                srv.wait(timeout=10)
            except subprocess.TimeoutExpired:
                srv.kill()
    try:
        cal = calibrate_small_frame(ip, env, kv_bench, sizes=sizes, threads=a.threads, rounds=a.rounds, runner=run_one)
    finally:
        topo.down()
    cal["cores"], cal["link"] = os.cpu_count(), "two namespaces, libfabric tcp"
    with open(a.out, "w") as f:
        json.dump(cal, f, indent=1)
    if cal["chosen"] is None:
        print("FAILED:", cal.get("error"))
        return 1
    names = [f"{m}_{s}" for s in sizes for m in ("put", "get")]
    print(f"{'KiB':>4} {'round':>5} " + " ".join(f"{n:>12}" for n in names))
    for i, t in enumerate(cal["rounds"]):
        for k in SMALL_FRAME_CANDIDATES:
            print(f"{k:>4} {i + 1:>5} " + " ".join(f"{t[k][n]['ops_per_s']:>12.0f}" for n in names))
    for what in ("request", "reply"):
        sc = cal["score"][what]
        print(f"{what:8s} mean ops/s: " + ", ".join(f"{k} KiB {v:.0f} (x{v / sc[64]:.2f})" for k, v in sc.items())
              + f" -> {cal['chosen'][what]} KiB")
    print("report:", a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
