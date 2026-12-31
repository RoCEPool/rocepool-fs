"""One command for bringing rocepool up on real RoCE servers -- every step
automated, every result a PASS / WARN / FAIL decision:

    sudo python3 tools/roce_onsite.py --ip 192.168.50.1                    # one server
    sudo python3 tools/roce_onsite.py --ip 192.168.50.1 \\
         --peer root@nodeb --peer-ip 192.168.50.2                          # two servers
    ... --bench quick | full | none                                        # default quick

Steps (stops at the first FAIL unless --force):
  1. preflight   tools/roce_preflight.py on this host, --fix when root
                 (RoCE v2 mode, memlock); writes roce_env.sh (ROCE_TOS from
                 the PFC/DSCP setup, busy-poll, ACK timeout, ...)
  2. build       roce/native/build.sh -> the real libroce_transport.so
                 (installs rdma-core dev packages or builds rdma-core itself)
  3. transport   the connection-pool / SRQ / buffer-pool scenario and the
                 native-server parity scenario, on the real library, over
                 the RoCE IP (NIC loopback)
  4. peer        (--peer) ship this tree over ssh, run the preflight there
                 (--fix), build there
  5. functional  tools/run_crossover_rdma.py --real: smoke, pool, MPI, HPC
                 (striping + MPI-IO), stream -- across the two servers, or
                 through the NIC loopback on one
  6. bench       tools/stress_concurrency.py (ladder quick 1..100 / full
                 1..500, md + md_shared + data), native C servers, pooled
                 connections, both servers
  7. cluster     (--peers, N hosts) ship the tree to the SAME path on every
                 peer, preflight + build on each, then the official IO500
                 (easy + hard + find, tools/io500_run.py) with servers, a
                 client mount and MPI ranks on every host; the report names
                 each phase's bottleneck from measured per-op costs
                 (quick: 30 s stonewall; full: the untouched 300 s procedure)

    sudo python3 tools/roce_onsite.py --ip 192.168.50.1 \\
         --peers root@n2=192.168.50.2,root@n3=192.168.50.3,...            # N servers
Writes onsite_report.json (everything) and onsite_topology.json (so any
later benchmark can run on the same hosts: ROCEPOOL_TOPOLOGY=onsite_topology.json).
Needs on the peer only: sshd with key auth for --peer, python3, gcc.
"""
from __future__ import annotations

import argparse
import json
import re
import os
import shlex
import socket
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from tools.roce_preflight import FAIL, PASS, WARN, Preflight, write_env  # noqa: E402

REAL_LIB = os.path.join(ROOT, "roce", "native", "libroce_transport.so")


def say(status: str, step: str, detail: str) -> None:
    print(f"[{status}] {step:10s} {detail}", flush=True)


def error_gist(err: str) -> str:
    """a scenario's failure: the exception and the scenario's own line that
    raised it (the last line alone -- "fi_enable: Cannot allocate memory" --
    did not say which server or step)"""
    lines = err.strip().splitlines()
    where = [l.strip() for l in lines if l.strip().startswith('File "') and "scenario.py" in l]
    return lines[-1] + (f" [{where[-1]}]" if where else "") if lines else "no output"


def eval_pool(res: dict) -> list[str]:
    """Same criteria as tests/test_conn_pool.py."""
    bad = []
    if "error" in res:
        return [error_gist(res["error"])]
    if res["pooled"] != {"ok": True, "connects": 1}:
        bad.append(f"sequential requests did not reuse one connection: {res['pooled']}")
    if res["unpooled_connects"] != 50:
        bad.append("pool opt-out did not connect per request")
    if res["concurrent"]["bad"]:
        bad.append(f"concurrent callers got foreign replies: {res['concurrent']['bad'][:5]}")
    if not res["restart"]["ok"]:
        bad.append(f"stale pooled connection after server restart not recovered: {res['restart']}")
    if not res["mismatch"]["raised"]:
        bad.append("a mismatched reply was accepted")
    if res["drain"]["reply"] != "drained":
        bad.append(f"server stop lost an in-flight reply: {res['drain']}")
    if res["idle_expiry_connects"] != 2:
        bad.append("idle connections did not expire")
    if res["bounded"]["buffers_after"] - res["bounded"]["buffers_before"] > 40:
        bad.append(f"receive memory grew with connections: {res['bounded']}")
    if res["srq_backpressure"]["errors"] or res["srq_backpressure"]["ok"] != 120:
        bad.append(f"SRQ exhaustion caused failures: {res['srq_backpressure']}")
    return bad


def eval_native(res: dict) -> list[str]:
    """Same criteria as tests/test_native_servers.py."""
    if "error" in res:
        return [error_gist(res["error"])]
    bad = []
    if res["ost_native"] != res["ost_python"]:
        bad.append("native OST differs from the Python reference")
    if res["mdt_native"] != res["mdt_python"]:
        bad.append("native MDT differs from the Python reference")
    if not all(res["dfs_native"]) or res["dfs_python"] != res["dfs_native"]:
        bad.append(f"distributed FS end-to-end checks failed: {res['dfs_native']}")
    if res["cas_native"] != 320:
        bad.append(f"CAS lost updates: {res['cas_native']}/320")
    return bad


# servers one scenario process has up at once, the most of the two:
# tests/fakes/native_scenario.py starts 20 and stops none (pool_scenario.py: 8)
SCENARIO_SERVERS = 20


def scenario_env(env: dict, pf: dict, cores: int | None = None) -> tuple[dict, str]:
    """The environment of the transport scenarios, and what was sized (""
    when nothing). Their one process starts up to SCENARIO_SERVERS servers
    on the first EFA device, each with the transport's default endpoints
    (one per 4 cores, at most 16): on 64 vCPU that is 320 queue pairs where
    48 vCPU took 240, of the 256 an EFA device has -- on 2 x hpc6id.32xlarge
    (gh-50476519402, gh-50478980574) the native scenario's 17th server found
    none left: "fi_enable: Cannot allocate memory", the whole paid run
    stopped at its third step. The servers get what the device's queue pairs
    (ibv_devinfo max_qp) leave room for, 8 when that count is unknown; a value
    already set is kept."""
    if pf.get("backend") != "ofi" and (pf.get("env") or {}).get("ROCE_BACKEND") != "ofi":
        return env, ""
    if env.get("ROCE_OFI_SERVER_EPS"):
        return env, ""
    from tools.procstat import qp_plan
    dev = next((c for c in pf.get("checks", []) if c.get("check") == "device"), {})
    qps = dev.get("efa_qp_by_device") or {}
    cores = cores or os.cpu_count() or 1
    want = server_eps(cores)
    if not qps:
        eps = min(want, 8)
        return dict(env, ROCE_OFI_SERVER_EPS=str(eps)), f"server endpoints {eps} (queue pairs per device unknown)"
    # the pool's own clients: 2 endpoints per rail, a few processes' worth
    plan = qp_plan(min(qps.values()), SCENARIO_SERVERS, want, 4, OFI_CLIENT_EPS_DEFAULT)
    eps = max(2, min(want, (plan["max_qp"] - 24) // SCENARIO_SERVERS))
    return dict(env, ROCE_OFI_SERVER_EPS=str(eps)), (f"server endpoints {eps} of {want} wanted: {SCENARIO_SERVERS} "
                                                     f"servers share {plan['max_qp']} queue pairs")


def run_scenario(script: str, port: int, ip: str, env: dict, timeout: int = 600) -> dict:
    out = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "fakes", script), ROOT, str(port), ip],
                         env=env, capture_output=True, text=True, timeout=timeout, cwd=ROOT)
    line = next((l for l in out.stdout.splitlines() if l.startswith("RESULT ")), None)
    if not line:
        return {"error": f"no result (exit {out.returncode}): {out.stdout[-800:]}{out.stderr[-1500:]}"}
    return json.loads(line[len("RESULT "):])


SPIN_CANDIDATES = (0, 20, 50, 100, 200, 400)
BULK_SPIN_CANDIDATES = (100, 500, 2000)
SPIN_SERVER = r"""
import sys
sys.path.insert(0, sys.argv[1])
from roce.roce_transport import RoCETransport
h = RoCETransport().serve_native("ost", sys.argv[2])
print("READY", h.local_address(), flush=True)
sys.stdin.read()
import os; os._exit(0)
"""


def calibrate_bulk_spin(ip: str, env: dict, kv_bench: str, port: int = 21450, secs: float = 2.0,
                        candidates=BULK_SPIN_CANDIDATES, runner=None) -> dict:
    """How long a wait on a bulk transfer busy-polls (ROCE_POLL_BULK_SPIN_US):
    1 MiB puts and gets, 4 threads, per candidate. Without RDMA read in
    hardware the data moves only while the waiting side polls, so the small
    spin (measured on 64-byte gets) is the wrong one for it: between two AWS
    runs it went 100 -> 50 us and ior-easy-write 5.63 -> 4.86 GiB/s. Best
    geometric mean of put and get MB/s; within 3% of it the shortest wins."""
    def run_one(bs):
        e = dict(env, ROCE_POLL_BULK_SPIN_US=str(bs))
        srv = subprocess.Popen([sys.executable, "-c", SPIN_SERVER, ROOT, f"{ip}:{port}"], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=e)
        try:
            line = srv.stdout.readline()
            if not line.startswith("READY"):
                return {"error": (line + srv.stderr.read())[-300:]}
            addr = line.split()[1]
            res = {}
            for mode in ("put", "get"):
                r = subprocess.run([kv_bench, addr, "4", str(secs), str(1 << 20), mode], capture_output=True, text=True,
                                   env=e, timeout=120)
                m = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
                if not m:
                    return {"error": (r.stdout + r.stderr)[-300:]}
                res[mode] = json.loads(m[len("RESULT "):])
            return res
        finally:
            srv.stdin.close()
            try:
                srv.wait(timeout=10)
            except subprocess.TimeoutExpired:
                srv.kill()
    runner = runner or run_one
    table = {bs: runner(bs) for bs in candidates}
    ok = {s: r for s, r in table.items() if "error" not in r}
    if not ok:
        return {"table": table, "chosen": None}
    score = {s: (r["put"]["ops_per_s"] * r["get"]["ops_per_s"]) ** 0.5 for s, r in ok.items()}
    best = max(score.values())
    chosen = min(s for s, v in score.items() if v >= 0.97 * best)
    return {"table": table, "score": score, "chosen": chosen}


SMALL_FRAME_CANDIDATES = (16, 32, 64)      # ROCE_OFI_SMALL_KIB
SMALL_FRAME_DEFAULT = 64
# value sizes between the candidates, where they differ: 24 KiB (one message
# at 32 and 64, a pulled payload at 16) and IOR-hard's 47008-byte piece (one
# message at 64 only). Sizes under 16 KiB and over 64 KiB go the same way
# with every candidate.
SMALL_FRAME_SIZES = (24 * 1024, 47008)
EFA_PROFILES = os.path.join(ROOT, "tools", "efa_profiles.json")


def calibrate_small_frame(ip: str, env: dict, kv_bench: str, port: int = 21480, secs: float = 2.0,
                          candidates=SMALL_FRAME_CANDIDATES, sizes=SMALL_FRAME_SIZES, threads: int = 4,
                          rounds: int = 2, runner=None) -> dict:
    """Up to which size a request (ROCE_OFI_SMALL_KIB) and a reply
    (ROCE_OFI_SMALL_REPLY_KIB) go as one copied message (ofi_transport.c
    small_req / small_rep): above it a put's payload is pulled from the
    client's registered buffer, a get's reply is sent from the server's
    pool buffer. Which is faster for the sizes in between is the NIC's and
    the provider's doing -- the message protocol and the way the data moves,
    not the storage -- so it is measured: a native OST and
    rocepool-kv-bench, `threads` threads of puts and of gets at each of
    `sizes`, per candidate (server and client both run with it).

    The two are different mechanisms and are chosen apart: requests by the
    puts' geometric mean, replies by the gets'. Every candidate is measured
    `rounds` times in turn, and one replaces the default (64, what every run
    so far used) only if it was at least 3% faster in every round; of several
    such, the fastest on average."""
    def run_one(kib):
        e = dict(env, ROCE_OFI_SMALL_KIB=str(kib), ROCE_OFI_SMALL_REPLY_KIB=str(kib))
        srv = subprocess.Popen([sys.executable, "-c", SPIN_SERVER, ROOT, f"{ip}:{port}"], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=e)
        try:
            line = srv.stdout.readline()
            if not line.startswith("READY"):
                return {"error": (line + srv.stderr.read())[-300:]}
            addr = line.split()[1]
            res = {}
            for size in sizes:
                for mode in ("put", "get"):
                    r = subprocess.run([kv_bench, addr, str(threads), str(secs), str(size), mode], capture_output=True,
                                       text=True, env=e, timeout=120)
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
    runner = runner or run_one
    # every candidate `rounds` times, in turn: one 2 s sample each flipped
    # the replies' choice between runs of the same build on the same host
    tables = [{k: runner(k) for k in candidates} for _ in range(rounds)]
    table = tables[0]
    if any("error" in r for t in tables for r in t.values()) or SMALL_FRAME_DEFAULT not in table:
        bad = next((r for t in tables for r in t.values() if "error" in r), {"error": "no default candidate"})
        return {"table": table, "rounds": tables, "chosen": None, "error": bad["error"]}

    def gmean(r, mode):
        vals = [v["ops_per_s"] for n, v in r.items() if n.startswith(mode + "_")]
        prod = 1.0
        for v in vals:
            prod *= max(v, 1e-9)
        return prod ** (1.0 / max(1, len(vals)))

    def pick(mode):
        per_round = [{k: gmean(r, mode) for k, r in t.items()} for t in tables]
        score = {k: sum(pr[k] for pr in per_round) / len(per_round) for k in candidates}
        # a candidate replaces the default only if it beat it by 3% in every round
        better = [k for k in candidates if k != SMALL_FRAME_DEFAULT
                  and all(pr[k] >= 1.03 * pr[SMALL_FRAME_DEFAULT] for pr in per_round)]
        chosen = max(better, key=lambda k: (score[k], k)) if better else SMALL_FRAME_DEFAULT
        return chosen, score, round(score[chosen] / score[SMALL_FRAME_DEFAULT], 4)
    req, req_score, req_gain = pick("put")
    rep, rep_score, rep_gain = pick("get")
    return {"table": table, "rounds": tables, "chosen": {"request": req, "reply": rep},
            "score": {"request": req_score, "reply": rep_score},
            "gain_over_default": {"request": req_gain, "reply": rep_gain}, "sizes": list(sizes), "threads": threads}


def efa_profile(generation: str | None, path: str = EFA_PROFILES) -> dict:
    """the settings kept for this EFA generation (tools/efa_profiles.json:
    measured once on that hardware, then used without measuring again)"""
    if not generation:
        return {}
    try:
        with open(path) as f:
            return dict(json.load(f).get("generations", {}).get(generation, {}))
    except (OSError, ValueError):
        return {}


def fix_efa_profile(report_path: str, path: str = EFA_PROFILES) -> str:
    """Keeps what an on-site run measured for its EFA generation in
    tools/efa_profiles.json (--fix-profile REPORT): the next run on that
    generation uses it without measuring. Returns what was done."""
    with open(report_path) as f:
        st = json.load(f)["steps"].get("small-frame", {})
    gen, cal = st.get("efa_generation"), st.get("calibration") or {}
    if not gen or cal.get("chosen") is None:
        return "nothing to keep: the report has no measured small-frame size for an EFA generation"
    try:
        with open(path) as f:
            prof = json.load(f)
    except (OSError, ValueError):
        prof = {}
    prof.setdefault("generations", {})[gen] = {
        "ROCE_OFI_SMALL_KIB": cal["chosen"]["request"], "ROCE_OFI_SMALL_REPLY_KIB": cal["chosen"]["reply"],
        "score": {w: {str(k): round(v, 1) for k, v in sc.items()} for w, sc in cal["score"].items()},
        "sizes": cal.get("sizes"), "threads": cal.get("threads"), "instance_type": st.get("instance_type"),
        "measured": st.get("when"), "run": os.environ.get("GITHUB_RUN_ID") or st.get("run")}
    with open(path, "w") as f:
        json.dump(prof, f, indent=2, sort_keys=True)
        f.write("\n")
    return (f"{gen}: ROCE_OFI_SMALL_KIB={cal['chosen']['request']} ROCE_OFI_SMALL_REPLY_KIB={cal['chosen']['reply']} "
            f"kept in {os.path.relpath(path, ROOT)}")


def small_frame_step(ip: str, env: dict, pf: dict, kv_bench: str, env_file: str, step, generation: str | None,
                     profile: dict | None = None, calibrate=calibrate_small_frame) -> None:
    """3c: ROCE_OFI_SMALL_KIB / ROCE_OFI_SMALL_REPLY_KIB for this host's EFA
    -- the kept values for its generation, else (or with
    ROCEPOOL_SMALL_FRAME_SCAN=1) measured here -- written to roce_env.sh and
    passed to every host of the run."""
    profile = efa_profile(generation) if profile is None else profile
    facts = {"efa_generation": generation, "when": time.strftime("%Y-%m-%d %H:%M:%S"),
             "instance_type": os.environ.get("ROCEPOOL_INSTANCE_TYPE"), "run": os.environ.get("GITHUB_RUN_ID")}

    def use(req, rep):
        for k, v in (("ROCE_OFI_SMALL_KIB", req), ("ROCE_OFI_SMALL_REPLY_KIB", rep)):
            pf["env"][k] = env[k] = str(v)
        write_env(env_file, pf["env"])
    if env.get("ROCE_OFI_SMALL_KIB"):
        step("small-frame", PASS, f"ROCE_OFI_SMALL_KIB={env['ROCE_OFI_SMALL_KIB']} (set by the caller)", **facts)
        return
    if profile.get("ROCE_OFI_SMALL_KIB") and os.environ.get("ROCEPOOL_SMALL_FRAME_SCAN") != "1":
        req = profile["ROCE_OFI_SMALL_KIB"]
        rep = profile.get("ROCE_OFI_SMALL_REPLY_KIB", req)
        use(req, rep)
        step("small-frame", PASS, f"one message up to {req} KiB (requests) / {rep} KiB (replies): kept for EFA "
             f"generation {generation} (measured {profile.get('measured')} on {profile.get('instance_type')})",
             profile=profile, **facts)
        return
    begin("small-frame", "measuring the one-message size limit on this NIC: "
          f"{', '.join(map(str, SMALL_FRAME_CANDIDATES))} KiB (about a minute)")
    cal = calibrate(ip, env, kv_bench)
    if cal["chosen"] is None:
        step("small-frame", WARN, f"measurement failed, keeping {SMALL_FRAME_DEFAULT} KiB: "
             f"{cal.get('error') or list(cal['table'].values())[0]}", calibration=cal, **facts)
        return
    req, rep = cal["chosen"]["request"], cal["chosen"]["reply"]
    use(req, rep)
    rows = "; ".join(f"{k} KiB: " + ", ".join(f"{n.replace('_', ' ')} B {v['ops_per_s']:.0f}/s" for n, v in r.items())
                     for k, r in cal["table"].items() if "error" not in r)
    g = cal["gain_over_default"]
    step("small-frame", PASS, f"one message up to {req} KiB (requests, x{g['request']} over {SMALL_FRAME_DEFAULT}) / "
         f"{rep} KiB (replies, x{g['reply']}) for EFA generation {generation or 'unknown'}; measured: {rows}; "
         f"--fix-profile keeps it", calibration=cal, **facts)


def calibrate_spin(ip: str, env: dict, kv_bench: str, port: int = 21400, secs: float = 2.0,
                   candidates=SPIN_CANDIDATES, runner=None) -> dict:
    """How long a thread should busy-poll its completion queue before
    sleeping (ROCE_POLL_SPIN_US), measured instead of guessed: a native OST
    and rocepool-kv-bench (1 and 8 threads, 64 B gets) per candidate. Too
    short and every request pays the sleep/wake-up (and a request gap longer
    than the spin keeps it that way); too long burns cores. Picks the best
    geometric mean of 1-thread and 8-thread ops/s; within 3% of it the
    shortest spin wins."""
    def run_one(spin):
        e = dict(env, ROCE_POLL_SPIN_US=str(spin))
        srv = subprocess.Popen([sys.executable, "-c", SPIN_SERVER, ROOT, f"{ip}:{port}"], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=e)
        try:
            line = srv.stdout.readline()
            if not line.startswith("READY"):
                return {"error": (line + srv.stderr.read())[-300:]}
            addr = line.split()[1]
            res = {}
            for th in (1, 8):
                r = subprocess.run([kv_bench, addr, str(th), str(secs), "64", "get"], capture_output=True, text=True,
                                   env=e, timeout=120)
                m = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
                if not m:
                    return {"error": (r.stdout + r.stderr)[-300:]}
                res[th] = json.loads(m[len("RESULT "):])
            return res
        finally:
            srv.stdin.close()
            try:
                srv.wait(timeout=10)
            except subprocess.TimeoutExpired:
                srv.kill()
    runner = runner or run_one
    table = {}
    for spin in candidates:
        table[spin] = runner(spin)
    ok = {s: r for s, r in table.items() if "error" not in r}
    if not ok:
        return {"table": table, "chosen": None}
    score = {s: (r[1]["ops_per_s"] * r[8]["ops_per_s"]) ** 0.5 for s, r in ok.items()}
    best = max(score.values())
    chosen = min(s for s, v in score.items() if v >= 0.97 * best)
    return {"table": table, "score": score, "chosen": chosen}


def ssh(peer: str, cmd: str, timeout: int = 1800) -> subprocess.CompletedProcess:
    from tools.topology import SSH_OPTS
    return subprocess.run(["ssh", *SSH_OPTS, peer, cmd], capture_output=True, text=True, timeout=timeout)


def begin(step_name: str, what: str) -> None:
    """a line before a long step, so a run that takes minutes never looks stuck"""
    print(f"[ ... ] {step_name:10s} {what}", flush=True)


PEER_PROBE = ("echo ROCEPOOL_PROBE; id -u; hostname; "
              "(ip -4 -o addr show 2>/dev/null || hostname -I) | tr ' ' '\\n' | grep -E '^[0-9]+\\.' | cut -d/ -f1 | tr '\\n' ' '")


def peer_precheck(peers: list[tuple[str, str]], local_ip: str, runner=None, pinger=None) -> tuple[str, str, dict]:
    """Every peer, before anything is built or shipped, in seconds:
    passwordless SSH as this user (BatchMode), root there (servers, FUSE
    mounts, the preflight fixes all need it), the given RoCE IP really is
    one of the peer's addresses and answers from here, and hostnames that
    differ from each other and from this host's (MPI). -> (status, detail, data)"""
    runner = runner or (lambda peer: ssh(peer, PEER_PROBE, timeout=40))
    pinger = pinger or (lambda ip: subprocess.run(["ping", "-c", "1", "-W", "2", ip], capture_output=True).returncode == 0)
    problems, info = [], {"local": {"hostname": socket.gethostname(), "ip": local_ip}}
    import concurrent.futures as cf

    def probe(peer):
        try:
            return runner(peer)
        except subprocess.TimeoutExpired:
            return None
    with cf.ThreadPoolExecutor(min(32, max(1, len(peers)))) as ex:  # 100 hosts: seconds, not minutes
        answers = list(ex.map(probe, [p for p, _ in peers]))
    for (peer, pip), r in zip(peers, answers):
        if r is None:
            problems.append(f"{peer}: SSH did not answer within 40 s")
            continue
        out = r.stdout.split("ROCEPOOL_PROBE", 1)[-1].split("\n") if "ROCEPOOL_PROBE" in r.stdout else None
        if r.returncode or not out:
            err = (r.stderr or r.stdout).strip()[-300:]
            hint = ""
            if "Permission denied" in err or "publickey" in err:
                hint = (" -- this host's root has no key on the peer: run.sh sets it up when started from a terminal "
                        f"(or: sudo ssh-copy-id {peer})")
            elif "resolve" in err.lower():
                hint = " -- the peer's host name does not resolve here: use its IP (root@<ip>=<RoCE ip>)"
            problems.append(f"{peer}: SSH failed: {err}{hint}")
            continue
        uid, host, addrs = (out[1].strip() if len(out) > 1 else "?"), (out[2].strip() if len(out) > 2 else "?"), \
            (out[3].split() if len(out) > 3 else [])
        info[peer] = {"uid": uid, "hostname": host, "addresses": addrs, "roce_ip": pip}
        if uid != "0":
            user = peer.split("@")[0] if "@" in peer else "?"
            problems.append(f"{peer}: logged in as {user} (uid {uid}), not root -- the servers, FUSE mounts and "
                            f"host fixes need root there: use root@{peer.split('@')[-1]}")
        if addrs and pip not in addrs:
            # a typo'd RoCE IP: when exactly one of the peer's addresses is on
            # this host's RoCE subnet (/24), that is the one -- use it, say so
            same = [a for a in addrs if a.rsplit(".", 1)[0] == local_ip.rsplit(".", 1)[0] and a != local_ip]
            if len(same) == 1 and pinger(same[0]):
                info[peer]["roce_ip"] = same[0]
                info[peer]["roce_ip_given"] = pip
                pip = same[0]
            else:
                problems.append(f"{peer}: {pip} is not one of its addresses {addrs} -- wrong RoCE IP in --peers?")
                continue
        if not pinger(pip):
            problems.append(f"{peer}: {pip} does not answer ping from this host")
    names = {k: v["hostname"] for k, v in info.items() if v.get("hostname")}
    dup = sorted({h for h in names.values() if list(names.values()).count(h) > 1})
    if dup:
        problems.append(f"hosts share a hostname {dup}: {names} -- MPI would take them for one machine; give each its "
                        f"own (sudo hostnamectl set-hostname <new name>)")
    if problems:
        return FAIL, "\n".join(problems), info
    fixed = [f"{k}: --peers said {v['roce_ip_given']}, which is not its address; using {v['roce_ip']} "
             f"(its address on this host's RoCE subnet)" for k, v in info.items() if v.get("roce_ip_given")]
    detail = "; ".join(f"{k}: {v.get('hostname')} {v.get('roce_ip', v.get('ip'))}" for k, v in info.items())
    return (WARN, "\n".join(fixed) + "\n" + detail, info) if fixed else (PASS, detail, info)


def same_machine(peer: str) -> bool:
    """Is `peer` really this machine (or one sharing this tree's
    filesystem)? A fresh random token written here is read back there.
    (Not /etc/machine-id: cloned VMs share it, and their tree would then
    never be shipped.)"""
    import uuid
    token = uuid.uuid4().hex
    # one file per call, under .bench_cache (which the tree's archive
    # leaves out): the peers are prepared in parallel, and a token created
    # and removed in the tree's top directory while another peer's tar read
    # it made tar exit 1 ("file changed as we read it") -- the 6-node run
    # 40984482522 lost one peer's copy that way, and with it the IO500
    cache = os.path.join(ROOT, ".bench_cache")
    os.makedirs(cache, exist_ok=True)
    path = os.path.join(cache, f".host_token_{token}")
    with open(path, "w") as f:
        f.write(token)
    try:
        return ssh(peer, f"cat {shlex.quote(path)} 2>/dev/null", timeout=60).stdout.strip() == token
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def _tar_once(peer: str, tar_args: list[str], timeout: int) -> tuple[int, int, str, str]:
    from tools.topology import SSH_OPTS
    # GNU tar exits 1 when a file changed while it was read (the archive is
    # still complete); 2 is a real failure
    import tempfile
    with tempfile.TemporaryFile() as errf:  # a file, not a pipe: tar never blocks on its own messages
        tar = subprocess.Popen(["tar", "czf", "-", "--warning=no-file-changed", "-C", ROOT, *tar_args],
                               stdout=subprocess.PIPE, stderr=errf)
        try:
            r = subprocess.run(["ssh", *SSH_OPTS, peer,
                                f"mkdir -p {shlex.quote(ROOT)} && tar xzf - -C {shlex.quote(ROOT)}"],
                               stdin=tar.stdout, capture_output=True, text=True, timeout=timeout)
        finally:
            tar.stdout.close()  # ssh gone -> tar gets EPIPE instead of blocking on a full pipe
            try:
                tar.wait(timeout=60)
            except subprocess.TimeoutExpired:
                tar.kill()
                tar.wait()
        errf.seek(0)
        terr = errf.read().decode(errors="replace")
    return r.returncode, tar.returncode, r.stderr.strip(), terr.strip()


def _tar_to_peer(peer: str, tar_args: list[str], timeout: int, attempts: int = 2) -> None:
    """The tree (tar_args) to the same path on peer; a failed copy is tried
    once more before the peer -- and the IO500 with it -- is given up."""
    for attempt in range(attempts):
        ssh_rc, tar_rc, serr, terr = _tar_once(peer, tar_args, timeout)
        if ssh_rc == 0 and tar_rc in (0, 1):
            return
    raise RuntimeError(f"copying to {peer}:{ROOT} failed {attempts}x (ssh {ssh_rc}, tar {tar_rc}): "
                       f"{(serr + ' ' + terr).strip()[-500:]}")


def ship_same_path(peer: str, extra: list[str] | None = None, timeout: int = 1800) -> str:
    """Put this tree at the same absolute path on `peer` (MPI starts the same
    binary path on every host), plus the `extra` paths (relative to the
    tree, e.g. the MPI / IO500 builds under .bench_cache). Never deletes
    anything there, and skips a "peer" that is really this machine."""
    if same_machine(peer):
        return "same machine (or shared filesystem) as this one: nothing to copy"
    _tar_to_peer(peer, ["--exclude=.git", "--exclude=__pycache__", "--exclude=.bench_cache",
                        "--exclude=stress_reports", "--exclude=.rocepool_host_token", "--exclude=*.o",
                        "--exclude=*.buildinfo", "--exclude=aws_runs", "--exclude=rocepool-results-*", "."], timeout)
    if extra:
        # a separate archive: in the first one, --exclude=.bench_cache would
        # also drop these explicitly named members (GNU tar applies excludes
        # to named members too) -- the peers then had no MPI / IO500 at all
        _tar_to_peer(peer, list(extra), timeout)
    return f"copied to {ROOT}" + (f" (+ {', '.join(extra)})" if extra else "")


def parse_peers(spec: str) -> list[tuple[str, str]]:
    out = []
    for item in spec.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"--peers entries are user@host=roce_ip, got {item!r}")
        who, ip = item.split("=", 1)
        out.append((who, ip))
    return out


def write_sets(environ: dict) -> list[tuple[str, dict, list]]:
    """The settings write_probe compares: (tag, env forced on every host,
    io500_run options). ROCEPOOL_WRITE_PROBE_SETS="name:VAR=v,VAR=v;name:..."
    -- IO_THREADS and CLIENT_EPS set the interception client's threads and
    OFI endpoints per rank (io500_run options), anything else is set on
    every host's servers and clients. Else, as before, one variable
    (ROCEPOOL_WRITE_PROBE_VAR, default the bulk spin) over
    ROCEPOOL_WRITE_PROBE_SPINS."""
    sets = environ.get("ROCEPOOL_WRITE_PROBE_SETS", "").strip()
    out = []
    if sets:
        for part in [p.strip() for p in sets.split(";") if p.strip()]:
            name, _, body = part.partition(":")
            fenv, opts = {}, []
            for kv in [x.strip() for x in body.split(",") if x.strip()]:
                k, _, v = kv.partition("=")
                if k == "IO_THREADS":
                    opts += ["--intercept-io-threads", v]
                elif k == "CLIENT_EPS":
                    opts += ["--client-eps", v]
                else:
                    fenv[k] = v
            out.append((name.strip(), fenv, opts))
        return out
    var = environ.get("ROCEPOOL_WRITE_PROBE_VAR", "ROCE_POLL_BULK_SPIN_US")
    tag = "spin" if var == "ROCE_POLL_BULK_SPIN_US" else var.lower().replace("roce_", "").replace("_us", "")
    for sp in [x.strip() for x in environ.get("ROCEPOOL_WRITE_PROBE_SPINS", "0,200,1000").split(",") if x.strip()]:
        out.append((f"{tag}{sp}", {var: sp}, []))
    return out


def write_probe(cfile: str, env: dict, cluster: dict, step) -> None:
    """IOR's two write phases (ior-easy-write, ior-hard-write) across every
    host, 30 s each, through the interception client, once per setting
    (write_sets): judged under the real load (a calibration on one host
    chose a bulk spin of 2 ms, which made IOR's writes slower), and the
    OSTs' transport counters say where each request's time went. A forced
    variable is set on every host (ROCEPOOL_FORCE_ENV): a value only node 0
    got made an earlier comparison one-sided."""
    rows = []
    for tag, fenv, opts in write_sets(os.environ):
        name, fname = f"writes-{tag}", f"onsite_writes_{tag}.json"
        out = os.path.join(ROOT, fname)
        what = ", ".join([f"{k}={v}" for k, v in fenv.items()] + ([" ".join(opts)] if opts else []))
        begin(name, f"ior-easy-write + ior-hard-write on {len(cluster['nodes'])} hosts, {what}")
        cmd = [sys.executable, os.path.join(ROOT, "tools", "io500_run.py"), "--report", out, "--project", "auto",
               "--client", "intercept", "--direct-read", "off", "--stonewall", "30",
               "--phases", "ior-easy-write,ior-hard-write", *opts]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=3600,
                           env=dict(env, ROCEPOOL_CLUSTER=cfile, ROCEPOOL_FORCE_ENV=",".join(fenv), **fenv))
        try:
            with open(out) as f:
                rep = json.load(f)
            ph = {k: round(v["value"], 3) for k, v in (rep.get("phases") or {}).items()}
        except (OSError, ValueError):
            ph = {}
        ok = r.returncode == 0 and "ior-easy-write" in ph and "ior-hard-write" in ph
        rows.append(f"{tag} ({what}): ior-easy-write {ph.get('ior-easy-write')} GiB/s, "
                    f"ior-hard-write {ph.get('ior-hard-write')} GiB/s")
        step(name, PASS if ok else FAIL, rows[-1] if ok else (r.stdout + r.stderr)[-1500:], report_file=fname)
    step("writes", PASS, "\n".join(rows))


def parse_layouts(spec: str, hosts: int) -> list[tuple[str, str, str]]:
    """ROCEPOOL_LAYOUTS ("6c,4c,4+2,2+2") -> [(tag, storage nodes, client
    nodes)] as io500_run node sets. "Nc": nodes 0..N-1 both clients and
    storage (the rest idle); "C+S": nodes 0..C-1 clients only, the next S
    storage only. A layout needing more hosts than there are is an error."""
    out = []
    for item in [x.strip() for x in spec.split(",") if x.strip()]:
        m = re.fullmatch(r"(\d+)c", item)
        if m:
            c = int(m.group(1))
            need, cl, st = c, f"0-{c - 1}", f"0-{c - 1}"
        else:
            m = re.fullmatch(r"(\d+)\+(\d+)", item)
            if not m:
                raise ValueError(f"layout {item!r}: write Nc (N nodes, each client and storage) or C+S "
                                 f"(C client-only + S storage-only nodes)")
            c, sn = int(m.group(1)), int(m.group(2))
            need, cl, st = c + sn, f"0-{c - 1}", f"{c}-{c + sn - 1}"
        if c < 1 or need < 1:
            raise ValueError(f"layout {item!r}: needs at least one client and one storage node")
        if need > hosts:
            raise ValueError(f"layout {item!r} needs {need} hosts, the cluster has {hosts}")
        out.append((item, st, cl))
    if not out:
        raise ValueError("no layouts given (ROCEPOOL_LAYOUTS, e.g. 6c,4c,4+2)")
    return out


def layout_summary(rows: list[dict]) -> list[dict]:
    """per layout: score, BW, MD, per client node; and against the converged
    layout with the same client count (what moving the servers off the
    client nodes changed)"""
    by_tag = {r["layout"]: r for r in rows}
    out = []
    for r in rows:
        x = dict(r)
        if r.get("score") and r.get("clients"):
            x["bw_per_client_gib_s"] = round(r["bw_gib_s"] / r["clients"], 3)
            x["md_per_client_kiops"] = round(r["md_kiops"] / r["clients"], 2)
            conv = by_tag.get(f"{r['clients']}c")
            if conv and conv is not r and conv.get("score"):
                x["vs_converged"] = {"layout": conv["layout"],
                                     "score_x": round(r["score"] / conv["score"], 3),
                                     "bw_x": round(r["bw_gib_s"] / conv["bw_gib_s"], 3),
                                     "md_x": round(r["md_kiops"] / conv["md_kiops"], 3)}
        out.append(x)
    return out


LAYOUT_QUICK_SW = "60"   # the quick run before each valid layout (as the standard procedure's quick run)


def layouts_step(cfile: str, env: dict, cluster: dict, step, environ=os.environ, out_dir: str | None = None) -> None:
    """Several layouts of the same hosts, one after another in one session
    (ROCEPOOL_LAYOUTS, e.g. 6c,4c,4+2,2+2): converged (every node client and
    storage) against disaggregated (client-only + storage-only nodes), on the
    same machines, so the difference is the layout alone. Each layout is a
    full IO500 (fresh servers, fresh data): ROCEPOOL_LAYOUT_STONEWALL seconds
    per write phase (default 60), or "valid" for the official procedure. The
    first layout probes the client (as the quick run does); the rest reuse
    its choice. ROCEPOOL_LAYOUT_EXTRA: more io500_run options for every
    layout (space separated). After each layout onsite_layouts_progress.json is rewritten
    (the AWS runner writes it back mid-run); at the end onsite_layouts.json."""
    hosts = len(cluster["nodes"])
    try:
        layouts = parse_layouts(environ.get("ROCEPOOL_LAYOUTS", ""), hosts)
    except ValueError as exc:
        step("layouts", FAIL, str(exc))
        return
    sw = environ.get("ROCEPOOL_LAYOUT_STONEWALL", "60").strip()
    timing = ["--valid"] if sw == "valid" else ["--stonewall", str(int(sw))]
    client, direct = "intercept", "auto"
    more = shlex.split(environ.get("ROCEPOOL_LAYOUT_EXTRA", ""))
    out_dir = out_dir or ROOT   # the reports (the tree's root on site: the AWS runner fetches them there)
    rows = []
    prog = os.path.join(out_dir, "onsite_layouts_progress.json")
    for k, (tag, st, cl) in enumerate(layouts):
        name, fname = f"layout-{tag}", f"onsite_layout_{tag.replace('+', 'p')}.json"
        out = os.path.join(out_dir, fname)
        begin(name, f"IO500 layout {tag} ({k + 1}/{len(layouts)}): clients on nodes {cl}, servers on nodes {st}"
                    f" ({'300 s per phase: about an hour' if sw == 'valid' else sw + ' s per write phase'})")
        base = [sys.executable, os.path.join(ROOT, "tools", "io500_run.py"), "--project", "auto",
                "--storage-nodes", st, "--client-nodes", cl]
        t0 = time.monotonic()
        rates = []
        if sw == "valid":
            # as the accepted SC26 run was sized: a quick run of this layout
            # first, whose write speeds size the valid run's data (mdtest
            # file counts, the OST room for mdtest-hard's spilled files, the
            # ior-easy / ior-hard split). Without them the valid run guessed
            # (150 kIOPS, 75/20): mdtest-easy-write ran out at 263 s and
            # mdtest-hard's files spilled to the OSTs (6c, gh-46646451390).
            qout = os.path.join(out_dir, fname.replace(".json", "_quick.json"))
            begin(name + "-quick", f"IO500 layout {tag}: quick run ({LAYOUT_QUICK_SW} s per write phase) "
                                   f"whose write speeds size the valid run")
            q = subprocess.run([*base, "--report", qout, "--client", client, "--direct-read", direct,
                                "--stonewall", LAYOUT_QUICK_SW, *more],
                               capture_output=True, text=True, timeout=3 * 3600, env=dict(env, ROCEPOOL_CLUSTER=cfile))
            try:
                with open(qout) as f:
                    qrep = json.load(f)
                if k == 0 and "direct_read" in qrep:   # the quick run probed the client: the valid run reuses it
                    direct = "on" if qrep["direct_read"] else "off"
                rates = ["--rates-from", qout]
                step(name + "-quick", PASS, f"write speeds for sizing: " + ", ".join(
                    f"{ph} {(qrep.get('phases') or {}).get(ph, {}).get('value', 0):.2f}"
                    for ph in ("ior-easy-write", "ior-hard-write", "mdtest-easy-write", "mdtest-hard-write")),
                     report_file=os.path.basename(qout))
            except (OSError, ValueError):
                step(name + "-quick", WARN, "no quick report: the valid run sizes its data without measured speeds "
                                            + (q.stdout + q.stderr)[-800:])
        cmd = [*base, "--report", out, "--client", client, "--direct-read", direct, *timing, *rates, *more]
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=6 * 3600, env=dict(env, ROCEPOOL_CLUSTER=cfile))
        row = {"layout": tag, "storage_nodes": st, "client_nodes": cl, "returncode": p.returncode,
               "wall_s": round(time.monotonic() - t0), "report": fname}
        try:
            with open(out) as f:
                rep = json.load(f)
            sc = rep.get("score") or {}
            row.update(clients=len(rep.get("client_nodes") or []), storage=len(rep.get("storage_nodes") or []),
                       ranks=rep.get("ranks"), score=sc.get("score"), bw_gib_s=sc.get("bw_gib_s"),
                       md_kiops=sc.get("md_kiops"),
                       phases={ph: round(v["value"], 3) for ph, v in (rep.get("phases") or {}).items()},
                       valid=(rep.get("validity") or {}).get("valid"), client=rep.get("client"),
                       direct_read=rep.get("direct_read"))
            if k == 0 and "direct_read" in rep:   # the first layout's probe chose: the rest reuse it
                direct = "on" if rep["direct_read"] else "off"
        except (OSError, ValueError):
            row["error"] = (p.stdout + p.stderr)[-1500:]
        rows.append(row)
        with open(prog, "w") as f:
            json.dump({"layouts": layout_summary(rows), "planned": [t for t, _, _ in layouts],
                       "stonewall": sw}, f, indent=1)
        ok = p.returncode == 0 and row.get("score")
        detail = (f"score {row['score']:.2f}, bw {row['bw_gib_s']:.2f} GiB/s, md {row['md_kiops']:.1f} kIOPS "
                  f"({row['clients']} client nodes, {row['storage']} storage nodes, {row['ranks']} ranks)"
                  if ok else (row.get("error") or (p.stdout + p.stderr)[-1500:]))
        step(name, PASS if ok else FAIL, detail, report_file=fname)
    summary = layout_summary(rows)
    with open(os.path.join(out_dir, "onsite_layouts.json"), "w") as f:
        json.dump({"layouts": summary, "stonewall": sw}, f, indent=1)
    lines = []
    for r in summary:
        if not r.get("score"):
            lines.append(f"{r['layout']:>6}: failed")
            continue
        vs = r.get("vs_converged")
        lines.append(f"{r['layout']:>6}: score {r['score']:7.2f}  bw {r['bw_gib_s']:6.2f} GiB/s  md {r['md_kiops']:8.1f} "
                     f"kIOPS  per client node: bw {r['bw_per_client_gib_s']:.2f}, md {r['md_per_client_kiops']:.1f}"
                     + (f"  vs {vs['layout']}: score x{vs['score_x']}, bw x{vs['bw_x']}, md x{vs['md_x']}" if vs else ""))
    failed = [r["layout"] for r in summary if not r.get("score")]
    step("layouts", WARN if failed else PASS, "\n".join(lines), report_file="onsite_layouts.json")


# Named configurations of the same code on the same hosts (--bench configs,
# ROCEPOOL_CONFIGS): (what it is, environment, more io500_run options).
# "base" is the accepted SC26 run's configuration; every other one changes
# one thing (or two, said so). Variables not named ROCEPOOL_* are added to
# ROCEPOOL_FORCE_ENV so the ssh launch takes them to every host.
CONFIGS = {
    "base": ("the SC26 configuration: create then write, OST commits one by one",
             {"ROCEPOOL_DEFER_CREATE": "0", "ROCEPOOL_OST_ASYNC": "0", "ROCEPOOL_WRITE_BATCH_KIB": "0"}, []),
    "batch": ("a flush's small strided pieces as one BATCH frame per OST (#133; ior-hard-write)",
              {"ROCEPOOL_DEFER_CREATE": "0", "ROCEPOOL_OST_ASYNC": "0", "ROCEPOOL_WRITE_BATCH_KIB": "1024"}, []),
    "now": ("main before stripe writes were durable at fsync/close by default: deferred create (#129) and batched "
            "strided pieces (#133), every write synced",
            {"ROCEPOOL_DEFER_CREATE": "1", "ROCEPOOL_OST_ASYNC": "0", "ROCEPOOL_WRITE_BATCH_KIB": "1024"}, []),
    "dc": ("deferred create (create_write, #104)",
           {"ROCEPOOL_DEFER_CREATE": "1", "ROCEPOOL_OST_ASYNC": "0"}, []),
    "async": ("OST stripe writes durable at fsync/close (#107)",
              {"ROCEPOOL_DEFER_CREATE": "0", "ROCEPOOL_OST_ASYNC": "1"}, []),
    "dcasync": ("deferred create and OST async together (#104 + #107)",
                {"ROCEPOOL_DEFER_CREATE": "1", "ROCEPOOL_OST_ASYNC": "1"}, []),
    "log4": ("the OST log as before #53: calibrated (direct, several commits in flight)",
             {"ROCEPOOL_DEFER_CREATE": "0", "ROCEPOOL_OST_ASYNC": "0", "ROCEPOOL_OST_LOG_CALIBRATE": "1"}, []),
    "nopipe": ("OFI server waits as before #81/#109: one pull at a time, large replies and tier reads in the "
               "endpoint's thread",
               {"ROCEPOOL_DEFER_CREATE": "0", "ROCEPOOL_OST_ASYNC": "0", "ROCE_OFI_PULL_PIPELINE": "1",
                "ROCE_OFI_BIG_REPLIES": "0", "ROCE_OFI_DEFER_BIG": "0"}, []),
    "agent": ("node agent batching small-file writes (#106; implies deferred create)",
              {"ROCEPOOL_DEFER_CREATE": "1", "ROCEPOOL_OST_ASYNC": "0"}, ["--agent", "on"]),
}
# every configuration above lists entries with their types, as the SC26 run
# did; "untyped" is "now" with find's change alone
for _cfg in CONFIGS.values():
    _cfg[1].setdefault("ROCEPOOL_READDIR_DTYPE", "real")
    _cfg[1].setdefault("ROCE_OFI_SMALL_KIB", "64")   # as every run so far; sf16/sf32 below change only these
    _cfg[1].setdefault("ROCE_OFI_SMALL_REPLY_KIB", "64")
    _cfg[1].setdefault("ROCE_OFI_HANDLER_THREADS", "0")
    _cfg[1].setdefault("ROCEPOOL_MDT_ASYNC_DATA", "0")   # as every run before 'mdad'
    _cfg[1].setdefault("ROCEPOOL_STRIDE_RA_BATCH", "0")
CONFIGS["untyped"] = ("now + entries listed without a type: pfind checks each as it reads it and splits "
                      "directories among its ranks (find)",
                      {"ROCEPOOL_DEFER_CREATE": "1", "ROCEPOOL_OST_ASYNC": "0", "ROCEPOOL_WRITE_BATCH_KIB": "1024",
                       "ROCEPOOL_READDIR_DTYPE": "unknown", "ROCE_OFI_SMALL_KIB": "64", "ROCE_OFI_SMALL_REPLY_KIB": "64",
                       "ROCEPOOL_MDT_ASYNC_DATA": "0", "ROCEPOOL_STRIDE_RA_BATCH": "0"}, [])
# ior-hard-write: the frames of small pieces replied to before their commit
# (durable at the rank's fsync / close: IOR runs ior-hard with -e), and
# several of a flush's frames in flight per OST
CONFIGS["asyncb"] = ("untyped + ior-hard's batched pieces durable at fsync / close, not frame by frame "
                     "(ROCEPOOL_OST_ASYNC=1 with ROCEPOOL_WRITE_BATCH_KIB)",
                     dict(CONFIGS["untyped"][1], ROCEPOOL_OST_ASYNC="1"), [])
# mdtest-hard-write: a small file created with its bytes acknowledged before
# its commit, the client keeping the request for a replay (durable at fsync /
# sync / exit and within the client's half-second barrier) -- IO500's
# defaults today
CONFIGS["mdad"] = ("asyncb + small files with their bytes replied to before their commit, kept by the clients for a "
                   "replay (ROCEPOOL_MDT_ASYNC_DATA=1): today's IO500 defaults",
                   dict(CONFIGS["asyncb"][1], ROCEPOOL_MDT_ASYNC_DATA="1", ROCEPOOL_STRIDE_RA_BATCH="1",
                        ROCE_OFI_HANDLER_THREADS="32", ROCE_OFI_CLIENT_LANES="4"), [])
# one request at a time on each client endpoint, as before the lanes
CONFIGS["lane1"] = ("mdad with one request at a time per client endpoint (ROCE_OFI_CLIENT_LANES=1)",
                    dict(CONFIGS["mdad"][1], ROCE_OFI_CLIENT_LANES="1"), [])
# ior-hard-read: the pieces read ahead one request each, as before the batches
CONFIGS["rapiece"] = ("mdad with ior-hard-read's readahead one request per piece (ROCEPOOL_STRIDE_RA_BATCH=0)",
                      dict(CONFIGS["mdad"][1], ROCEPOOL_STRIDE_RA_BATCH="0"), [])
CONFIGS["asyncl"] = ("asyncb + 4 frames in flight per OST (ROCEPOOL_WRITE_BATCH_LANES=4)",
                     dict(CONFIGS["asyncb"][1], ROCEPOOL_WRITE_BATCH_LANES="4"), [])
# the servers' handler threads: requests whose payload was pulled (stripe
# writes, frames of ior-hard's pieces) are handled beside the endpoints'
# threads -- 12 endpoints on i3en.12xlarge were 12 requests at a time
CONFIGS["hpool"] = ("untyped + 16 handler threads per server (ROCE_OFI_HANDLER_THREADS=16)",
                    dict(CONFIGS["untyped"][1], ROCE_OFI_HANDLER_THREADS="16"), [])
CONFIGS["hpoola"] = ("hpool + asyncb (pieces durable at fsync / close)",
                     dict(CONFIGS["hpool"][1], ROCEPOOL_OST_ASYNC="1"), [])
# How long every thread busy-polls before it sleeps, on IO500 itself: the
# calibration (64-byte gets of one process against one OST) read the same
# rate at 0 and at 400 us on hpc6id and so chose 0, while the six metadata
# phases all stand at 730-800 kIOPS there -- ~85 us a request of which the
# MDTs account for ~25. The ranks' own counters (client_wait in the report)
# say where the rest is; these say what the spin is worth.
for _us in (50, 200):
    CONFIGS[f"spin{_us}"] = (f"mdad + every thread busy-polls {_us} us before sleeping (ROCE_POLL_SPIN_US={_us} "
                             f"on every host)",
                             dict(CONFIGS["mdad"][1], ROCE_POLL_SPIN_US=str(_us), ROCEPOOL_FORCE_ENV="ROCE_POLL_SPIN_US"),
                             [])
# stat-ahead off: every lookup its own request, as before it (rocepool_fs.c sa_miss)
CONFIGS["nosa"] = ("mdad without stat-ahead (ROCEPOOL_STATAHEAD_MAX=0): one request per lookup",
                   dict(CONFIGS["mdad"][1], ROCEPOOL_STATAHEAD_MAX="0"), [])
# Measurement only, never a score: the OSTs keep their objects in RAM (no
# tier, no logs), so the four IOR phases run at what clients, network and
# servers carry with no drive in the path -- the software's own ceiling per
# node, which says whether more or faster drives per host would be used.
# Not valid under IO500's persistence rule; its runs take only CONFIG_ONLY's
# phases and are reported apart (CONFIG_MEASURE_ONLY).
CONFIGS["nodisk"] = ("MEASUREMENT ONLY, not a valid result: mdad with the OSTs' objects in RAM and no logs "
                     "(--ost-tier none, ROCEPOOL_DURABLE=0): the IOR phases without any drive",
                     dict(CONFIGS["mdad"][1], ROCEPOOL_DURABLE="0"), ["--ost-tier", "none"])
# Measurement only: the OSTs' tiers on tmpfs, answering as slowly as N drives
# of hpc6id's speed would (ost_tier.c ROCEPOOL_TEST_TIER_DISKS). Per drive
# what the host's 4 gave IO500 (gh-50615975314, per host: ior-easy-write 4.55,
# ior-easy-read 8.9 GiB/s), each OST (2 per host) half of it. vdisk4 is the
# check of the model: it must read like mdad, whose drives are real; 12 and 24
# say whether servers, network and clients keep up with more of them. A
# server has 8 threads for its endpoints: with 24 drives those may be what
# waits (locally, 32 slow drives: 8 at a time wrote 0.22 GiB/s, unbounded
# 0.41), hence mdad's handler threads. Logs stay on the real drives.
VDISK = "582:1150:null"
_VDISK_ARGS = ["--ost-tier", "file:/dev/shm/rocepool_vd_{n}.tier:400", "--ost-ram-cache-mib", "4096"]
# hosts without local NVMe (c5n): the logs in RAM too
_VDISK_LOGS = "/nvmedata" if os.path.ismount("/nvmedata") else "/dev/shm"
for _n in (4, 12, 24):
    CONFIGS[f"vdisk{_n}"] = (
        f"MEASUREMENT ONLY, not a valid result: mdad on {_n} virtual drives per host (RAM, held to the speed of hpc6id's "
        f"NVMe): the IOR phases",
        dict(CONFIGS["mdad"][1], ROCEPOOL_TEST_TIER_DISKS=f"{_n}:{VDISK}", ROCEPOOL_LOG_DIR=_VDISK_LOGS), _VDISK_ARGS)
# vdisk12 with one thing as it was before, or more ranks: what each change is
# worth on real hosts (the IOR phases only, measurement only)
CONFIGS["vdisk12l1"] = ("vdisk12 with one request at a time per client endpoint (ROCE_OFI_CLIENT_LANES=1)",
                        dict(CONFIGS["vdisk12"][1], ROCE_OFI_CLIENT_LANES="1"), CONFIGS["vdisk12"][2])
CONFIGS["vdisk12r64"] = ("vdisk12 with 64 ranks per node", CONFIGS["vdisk12"][1],
                         CONFIGS["vdisk12"][2] + ["--ranks-per-node", "64"])
for _d in (4, 16):
    CONFIGS[f"vdisk12dom{_d}"] = (f"vdisk12 with each server's endpoints over {_d} fabric domains (ROCE_OFI_SERVER_DOMAINS)",
                                  dict(CONFIGS["vdisk12"][1], ROCE_OFI_SERVER_DOMAINS=str(_d)), CONFIGS["vdisk12"][2])
# The other way to put idle cores on the bytes a server moves: more OSTs per
# host (the same 12 drives a host: fewer per OST). On 2 x c5n.18xlarge
# (gh-52432811385) the four IOR phases per host, GiB/s: vdisk12 5.97 / 4.99 /
# 8.89 / 5.89, vdisk12dom4 10.18 / 7.05 / 8.76 / 5.24, vdisk12ost4 9.60 / 6.80 /
# 9.62 / 8.63, vdisk12max 10.44 / 8.51 / 9.78 / 8.33. A client's connections
# over two domains (ROCE_OFI_RAILS=2) lost 2-9% and has no configuration.
for _o in (4, 8):
    CONFIGS[f"vdisk12ost{_o}"] = (f"vdisk12 with {_o} OSTs per host (the same 12 drives a host)",
                                  dict(CONFIGS["vdisk12"][1], ROCEPOOL_TEST_TIER_DISKS=f"{24 // _o}:{VDISK}"),
                                  CONFIGS["vdisk12"][2] + ["--osts-per-node", str(_o)])
CONFIGS["vdisk12max"] = ("vdisk12 with all of it: 4 OSTs per host, each over 4 domains, 64 ranks per node",
                         dict(CONFIGS["vdisk12ost4"][1], ROCE_OFI_SERVER_DOMAINS="4"),
                         CONFIGS["vdisk12ost4"][2] + ["--ranks-per-node", "64"])
# ior-easy's files erasure-coded over the hosts (ROCEPOOL_EC_K, at most hosts - 1):
# what one parity stripe per group costs the bandwidth, next to vdisk12max
CONFIGS["vdisk12ec"] = ("vdisk12max with ior-easy's files erasure-coded, k+1 stripes on different hosts (ROCEPOOL_EC_K=8)",
                        dict(CONFIGS["vdisk12max"][1], ROCEPOOL_EC_K="8", ROCEPOOL_EC_STATS="1"), CONFIGS["vdisk12max"][2])
# On the hosts' real drives: what each change waiting for real hardware is worth,
# one at a time and together. "rd0" is main as it stands; every other name adds
# to it. The first group runs the IOR phases only (CONFIG_ONLY below).
def _rd(**kv):
    """mdad with these; what is not named ROCEPOOL_* goes to every host and rank"""
    e = {**CONFIGS["mdad"][1], "ROCEPOOL_STRIDE_RA_FILL": "0", **kv}
    own = [k for k in e if not k.startswith("ROCEPOOL") and CONFIGS["mdad"][1].get(k) != e[k]]
    if own:
        e["ROCEPOOL_FORCE_ENV"] = ",".join(dict.fromkeys([x for x in e.get("ROCEPOOL_FORCE_ENV", "").split(",") if x] + own))
    return e


CONFIGS["rd0"] = ("the hosts' real drives, main as it stands: waits on the CQ's descriptor, replies not page-aligned, "
                  "the read-ahead window not grown with the OSTs", _rd(ROCE_OFI_CQ_WAIT="fd", ROCE_REPLY_ALIGN="0"), [])
CONFIGS["rdwait"] = ("rd0 + waiting in fi_cq_sread on EFA (#142)", _rd(ROCE_REPLY_ALIGN="0"), [])
CONFIGS["rdalign"] = ("rd0 + a large reply's value on a page boundary (#144)", _rd(ROCE_OFI_CQ_WAIT="fd"), [])
CONFIGS["rdfill"] = ("rd0 + the stride read-ahead asking each OST for a megabyte at a time (#146)",
                     _rd(ROCE_OFI_CQ_WAIT="fd", ROCE_REPLY_ALIGN="0", ROCEPOOL_STRIDE_RA_FILL="1"), [])
CONFIGS["rdall"] = ("the three together (#142, #144, #146)", _rd(ROCEPOOL_STRIDE_RA_FILL="1"), [])
CONFIGS["rddom4"] = ("rdall + each server's endpoints over 4 fabric domains",
                     _rd(ROCEPOOL_STRIDE_RA_FILL="1", ROCE_OFI_SERVER_DOMAINS="4"), [])
CONFIGS["rdost4"] = ("rdall + 4 OSTs per host (the drives shared between them)", _rd(ROCEPOOL_STRIDE_RA_FILL="1"),
                     ["--osts-per-node", "4"])
CONFIGS["rdmax"] = ("rdall + 4 OSTs per host, each over 4 domains",
                    _rd(ROCEPOOL_STRIDE_RA_FILL="1", ROCE_OFI_SERVER_DOMAINS="4"), ["--osts-per-node", "4"])
# with redundancy, all twelve phases: ior-easy's files erasure-coded over the hosts (k as wide as
# the hosts allow: ROCEPOOL_EC_K is brought down to hosts - 1), then every server one of a pair too
CONFIGS["rdfull"] = ("rdmax, all twelve phases (what rdec and rdprod are compared with)", CONFIGS["rdmax"][1], CONFIGS["rdmax"][2])
CONFIGS["rdec"] = ("rdfull + ior-easy's files erasure-coded, k+1 stripes on different hosts",
                   dict(CONFIGS["rdmax"][1], ROCEPOOL_EC_K="9", ROCEPOOL_EC_STATS="1"), CONFIGS["rdmax"][2])
CONFIGS["rdprod"] = ("rdec + every MDT and OST one of a pair, its standby on the next host (ROCEPOOL_PAIRS=1): "
                     "no single point of failure", dict(CONFIGS["rdec"][1], ROCEPOOL_PAIRS="1"), CONFIGS["rdmax"][2])
_RD_IOR_ONLY = ("rd0", "rdwait", "rdalign", "rdfill", "rdall", "rddom4", "rdost4", "rdmax")
CONFIG_MEASURE_ONLY = {"nodisk": "nothing is persistent (objects in RAM, no logs): not valid under IO500's rules",
                       **{n: "data on virtual drives in RAM: not valid under IO500's rules"
                          for n in CONFIGS if n.startswith("vdisk")}}
# the one-message size limit, on IO500 itself: what the small-frame step
# measured with puts and gets, checked against whole phases
for _kib in (16, 32):
    CONFIGS[f"sf{_kib}"] = (f"untyped + requests and replies up to {_kib} KiB as one message (ROCE_OFI_SMALL_KIB; 64 "
                            f"otherwise)", dict(CONFIGS["untyped"][1], ROCE_OFI_SMALL_KIB=str(_kib), ROCE_OFI_SMALL_REPLY_KIB=str(_kib)), [])


# IO500 phases a targeted configs run may be limited to ("NAMES@md"): the
# metadata ones -- what deferred create (#104) and the agent (#106) change --
# without the IOR phases, which take most of a run's time and data
CONFIG_PHASE_SETS = {
    "md": ("mdtest-easy-write", "mdtest-hard-write", "find", "mdtest-easy-stat", "mdtest-hard-stat",
           "mdtest-easy-delete", "mdtest-hard-read", "mdtest-hard-delete"),
    "mdwrite": ("mdtest-easy-write", "mdtest-hard-write"),
    "ior": ("ior-easy-write", "ior-hard-write", "ior-easy-read", "ior-hard-read"),
}
# configurations that always run only these phases, whatever the run's "@"
CONFIG_ONLY = {n: CONFIG_PHASE_SETS["ior"] for n in CONFIG_MEASURE_ONLY}
CONFIG_ONLY.update({n: CONFIG_PHASE_SETS["ior"] for n in _RD_IOR_ONLY})


def config_phases(name: str, only: list[str] | None) -> list[str] | None:
    """the phases configuration `name` runs: the run's own ("@...", None =
    all) within the configuration's (CONFIG_ONLY); its own when the two
    share none"""
    mine = CONFIG_ONLY.get(name)
    if not mine:
        return only
    return [p for p in mine if p in only] or list(mine) if only else list(mine)


def parse_config_phases(spec: str) -> list[str] | None:
    """the phases after "@" in ROCEPOOL_CONFIGS ("base,dc,base,dc@md"): a
    set from CONFIG_PHASE_SETS or IO500 phase names joined by "+"
    ("mdtest-hard-write+find"); None (every phase, a score) without "@".
    Every configuration then runs only these: a smaller, quicker A/B of the
    phases a change touches, never a score"""
    _, at, ph = spec.partition("@")
    if not at:
        return None
    ph = ph.strip()
    if ph in CONFIG_PHASE_SETS:
        return list(CONFIG_PHASE_SETS[ph])
    from tools.io500_run import IO500_PHASES
    names = [x.strip() for x in ph.split("+") if x.strip()]
    bad = [n for n in names if n not in IO500_PHASES]
    if not names or bad:
        raise ValueError(f"unknown phase(s) after @: {ph!r}; sets: {', '.join(CONFIG_PHASE_SETS)}; "
                         f"or phases joined by +: {', '.join(IO500_PHASES)}")
    return names


def parse_configs(spec: str) -> list[str]:
    """ROCEPOOL_CONFIGS ("base,dc,async,base", optionally "@PHASES", see
    parse_config_phases) -> the names, in order; an unknown name is an
    error. A name may repeat (a second base run)."""
    parse_config_phases(spec)
    names = [x.strip() for x in spec.partition("@")[0].split(",") if x.strip()]
    if not names:
        raise ValueError("no configurations given (ROCEPOOL_CONFIGS, e.g. base,dc,async,base)")
    bad = [n for n in names if n not in CONFIGS]
    if bad:
        raise ValueError(f"unknown configuration(s) {', '.join(bad)}; known: {', '.join(CONFIGS)}")
    return names


def config_env(env: dict, name: str) -> dict:
    e = dict(env, **CONFIGS[name][1])
    own = [k for k in CONFIGS[name][1] if not k.startswith("ROCEPOOL")]
    if own:
        force = [x for x in e.get("ROCEPOOL_FORCE_ENV", "").split(",") if x]
        e["ROCEPOOL_FORCE_ENV"] = ",".join(dict.fromkeys(force + own))
    return e


def config_summary(rows: list[dict]) -> dict:
    """per configuration (runs of the same name together): every phase's
    median and its ratio to base's median; base's own spread"""
    import statistics
    by: dict = {}
    for r in rows:
        if r.get("phases"):
            by.setdefault(r["config"], []).append(r)
    base = by.get("base") or []
    keys = list(dict.fromkeys(k for r in [*base, *rows] for k in (r.get("phases") or {}))) + ["bw_gib_s", "md_kiops",
                                                                                               "score"]
    # a measurement-only configuration stands against the run's first valid one
    ref_name = next((r["config"] for r in rows if r.get("phases") and r["config"] not in CONFIG_MEASURE_ONLY), None)
    ref = by.get(ref_name) or []

    def val(r, k):
        return r.get(k) if k in ("bw_gib_s", "md_kiops", "score") else r["phases"].get(k)

    out = {}
    for name, rs in by.items():
        d = {"runs": len(rs), "what": CONFIGS[name][0], "phases": {}}
        if name in CONFIG_MEASURE_ONLY:
            d["measurement_only"] = CONFIG_MEASURE_ONLY[name]
        for k in keys:
            if name in CONFIG_ONLY and k not in CONFIG_ONLY[name]:   # phases it did not run (0 in its report)
                continue
            xs = [v for v in (val(r, k) for r in rs) if v is not None]
            bs = [v for v in (val(r, k) for r in base) if v is not None]
            if not xs:
                continue
            m = statistics.median(xs)
            e = {"median": round(m, 3), "range": [round(min(xs), 3), round(max(xs), 3)]}
            if bs and name != "base":
                bm = statistics.median(bs)
                e["vs_base"] = round(m / bm, 3) if bm else None
                if len(xs) > 1 and len(bs) > 1:   # repeated runs: does every run beat (or trail) every base run?
                    e["vs_base_runs"] = ("higher" if min(xs) > max(bs) else "lower" if max(xs) < min(bs)
                                         else "overlap")
            if name in CONFIG_MEASURE_ONLY:
                e.pop("vs_base", None), e.pop("vs_base_runs", None)
                rv = [v for v in (val(r, k) for r in ref) if v is not None]
                if rv and statistics.median(rv):
                    e["vs"] = [ref_name, round(m / statistics.median(rv), 3)]
                nodes = [r["nodes"] for r in rs if r.get("nodes")]
                if nodes and k.startswith("ior-"):
                    e["per_node"] = round(m / nodes[0], 3)
            d["phases"][k] = e
        out[name] = d
    return out


def configs_step(cfile: str, env: dict, cluster: dict, step, environ=os.environ, out_dir: str | None = None) -> None:
    """Several configurations of the same code on the same hosts, one after
    another in one session (ROCEPOOL_CONFIGS, names from CONFIGS, e.g.
    base,dc,async,dcasync,log4,nopipe,agent,base): each a full IO500 with
    fresh servers and data, ROCEPOOL_CONFIG_STONEWALL seconds per write phase
    (default 60), every node client and storage. The first run probes the
    client; the rest reuse its choice. Each report records the variables it
    ran with and the evidence that they took effect (create_write requests,
    OST async barriers, the OST log mode, the OFI pipeline counters, the
    agent's batches). After each run onsite_configs_progress.json is
    rewritten (the AWS runner writes it back mid-run); at the end
    onsite_configs.json, with every phase against base."""
    try:
        names = parse_configs(environ.get("ROCEPOOL_CONFIGS", ""))
        only = parse_config_phases(environ.get("ROCEPOOL_CONFIGS", ""))
    except ValueError as exc:
        step("configs", FAIL, str(exc))
        return
    sw = str(int(environ.get("ROCEPOOL_CONFIG_STONEWALL", "60").strip()))
    client, direct = "intercept", "auto"
    more = shlex.split(environ.get("ROCEPOOL_CONFIG_EXTRA", ""))
    out_dir = out_dir or ROOT
    prog = os.path.join(out_dir, "onsite_configs_progress.json")
    rows = []
    for k, name in enumerate(names):
        tag, fname = f"config-{k + 1}-{name}", f"onsite_config_{k + 1}_{name}.json"
        out = os.path.join(out_dir, fname)
        what, cenv, args = CONFIGS[name]
        konly = config_phases(name, only)   # this configuration's phases within the run's
        if konly:
            args = [*args, "--phases", ",".join(konly)]
        begin(tag, f"IO500 configuration {name} ({k + 1}/{len(names)}): {what}; {sw} s per write phase"
                   + (f"; only {', '.join(konly)}" if konly else ""))
        cmd = [sys.executable, os.path.join(ROOT, "tools", "io500_run.py"), "--project", "auto", "--report", out,
               "--client", client, "--direct-read", direct, "--stonewall", sw, *args, *more]
        t0 = time.monotonic()
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=3 * 3600,
                           env=dict(config_env(env, name), ROCEPOOL_CLUSTER=cfile))
        row = {"config": name, "run": k + 1, "env": cenv, "args": args, "returncode": p.returncode,
               "wall_s": round(time.monotonic() - t0), "report": fname, "nodes": len(cluster.get("nodes") or []),
               "phases_only": konly}
        if name in CONFIG_MEASURE_ONLY:
            row["measurement_only"] = CONFIG_MEASURE_ONLY[name]
        try:
            with open(out) as f:
                rep = json.load(f)
            sc = rep.get("score") or {}
            row.update(score=sc.get("score"), bw_gib_s=sc.get("bw_gib_s"), md_kiops=sc.get("md_kiops"),
                       phases={ph: round(v["value"], 3) for ph, v in (rep.get("phases") or {}).items()},
                       defer_create=rep.get("defer_create"), agent=rep.get("agent"),
                       evidence=config_evidence(rep), hosts=config_hosts(rep))
            if k == 0 and "direct_read" in rep:
                direct = "on" if rep["direct_read"] else "off"
        except (OSError, ValueError):
            row["error"] = (p.stdout + p.stderr)[-1500:]
        rows.append(row)
        with open(prog, "w") as f:
            json.dump({"runs": rows, "planned": names, "phases_only": only, "stonewall": sw,
                       "summary": config_summary(rows)}, f, indent=1)
        if konly:   # no score from a part of IO500: the phases it ran
            ok = p.returncode == 0 and all(ph in (row.get("phases") or {}) for ph in konly)
            done = ", ".join(f"{ph} {v}" for ph, v in (row.get("phases") or {}).items())
            if ok and name in CONFIG_MEASURE_ONLY:
                done = f"MEASUREMENT ONLY ({CONFIG_MEASURE_ONLY[name]}): " + done
        else:
            ok = p.returncode == 0 and row.get("score")
            done = (f"score {row['score']:.2f}, bw {row['bw_gib_s']:.2f} GiB/s, md {row['md_kiops']:.1f} kIOPS"
                    if ok else "")
        hp = row.get("hosts") or {}
        step(tag, PASS if ok else FAIL,
             (done
              if ok else (row.get("error") or (p.stdout + p.stderr)[-1500:]))
             + (f"\nhuge pages free per host, before -> after: {hp['huge_free_before']} -> {hp['huge_free_after']}"
                + (" (EXHAUSTED on a host)" if hp.get("exhausted") else "") if hp.get("huge_free_after") else "")
             + (f"\nleft over after the run: {hp['leftover_after']}" if any(hp.get("leftover_after") or []) else ""),
             report_file=fname)
    summary = config_summary(rows)
    with open(os.path.join(out_dir, "onsite_configs.json"), "w") as f:
        json.dump({"runs": rows, "phases_only": only, "stonewall": sw, "summary": summary}, f, indent=1)
    lines = []
    for name, d in summary.items():
        ph = d["phases"]
        if d.get("measurement_only"):   # apart from the results: what it measured, per node, against the valid run
            lines.append(f"{name:>8} ({d['runs']} run(s)) MEASUREMENT ONLY, {d['measurement_only']}: " + ", ".join(
                f"{k} {v['median']}" + (f" ({v['per_node']} per node)" if v.get("per_node") is not None else "")
                + (f" x{v['vs'][1]} vs {v['vs'][0]}" if v.get("vs") else "") for k, v in ph.items()
                if k in CONFIG_ONLY.get(name, ph)))
            continue
        head = (f"score {ph.get('score', {}).get('median')}" if not only else
                ", ".join(f"{k} {v['median']}" for k, v in ph.items() if k in only))
        lines.append(f"{name:>8} ({d['runs']} run(s)): {head}"
                     + ("" if name == "base" else " | vs base: " + ", ".join(
                         f"{k} x{v['vs_base']}" + (f" ({v['vs_base_runs']})" if v.get("vs_base_runs") else "")
                         for k, v in ph.items() if v.get("vs_base") is not None and (not only or k in only))))

    def row_ok(r):
        ko = r.get("phases_only")
        return all(ph in (r.get("phases") or {}) for ph in ko) if ko else r.get("score")
    failed = [r["config"] for r in rows if not row_ok(r)]
    step("configs", WARN if failed else PASS, "\n".join(lines), report_file="onsite_configs.json")


def config_hosts(rep: dict) -> dict:
    """per host, huge pages free (in pages) at the start and at the end of a
    configuration's run and the processes of a run still alive at the end
    (io500_run's node_facts / node_facts_end): whether huge pages ran out
    (the SIGBUS of gh-47729897524) and whether a run left anything behind
    for the next one"""
    def free(fs):
        return [((f or {}).get("huge_pages") or {}).get("free") for f in fs or []]
    before, after = free(rep.get("node_facts")), free(rep.get("node_facts_end"))
    total = [((f or {}).get("huge_pages") or {}).get("total") for f in rep.get("node_facts") or []]
    return {"huge_total": total, "huge_free_before": before, "huge_free_after": after,
            "exhausted": any(t and a == 0 for t, a in zip(total, after)),
            "leftover_after": [(f or {}).get("leftover_procs") or {} for f in rep.get("node_facts_end") or []]}


def config_evidence(rep: dict) -> dict:
    """what shows that a configuration's switches took effect, from the
    servers' own counters at the end of the run: requests by op over every
    MDT and OST (MDT op 15 create_write, 16 agent batch; OST 46/47 commit
    barriers of OST async), and every counter of the log, OST async and
    the OFI transport's pulls / large replies / held replies they report"""
    ends = [x for x in rep.get("snapshots") or [] if x.get("phase") == "end"]
    servers = (ends[-1] if ends else {}).get("servers") or {}
    by_op: dict = {}
    seen: dict = {}
    words = ("wal", "log", "async", "pull", "big", "defer", "held", "pipeline", "commit", "transport", "ofi")

    def collect(prefix, d):
        for k, v in d.items():
            if isinstance(v, dict):
                if any(w in k.lower() for w in words) or prefix:
                    collect(f"{prefix}{k}.", v)
            elif isinstance(v, (int, float)) and not k.startswith("handler_") and (prefix or any(w in k.lower() for w in words)):
                key = f"{prefix}{k}"
                seen[key] = seen.get(key, 0) + v
    for st in servers.values():
        kind = st.get("kind", "?")
        for op, n in (st.get("by_op") or {}).items():
            by_op[f"{kind}:{op}"] = by_op.get(f"{kind}:{op}", 0) + n
        collect("", {k: v for k, v in st.items() if k != "by_op"})
    return {"defer_create": rep.get("defer_create"), "agent": rep.get("agent"),
            "durable": (rep.get("durable") or {}).get("on"), "requests_by_op": by_op, "counters": seen}


def cluster_step(args, ip: str, lib: str, fuse_client: str, intercept_lib: str, env: dict, pf_env: dict,
                 step) -> None:
    """7. N-host IO500. Every peer gets the tree (same path), its own
    preflight and build, then io500_run.py runs across all of them."""
    import concurrent.futures as cf
    peers = parse_peers(args.peers or "")  # none: a one-host IO500 on this machine
    from tools.bench_ior import ensure_mpi
    from tools.io500_run import IO500_SRC, ensure_io500
    begin("cluster-prep", "MPI + IO500 (built from deps/ the first time: ~10 min), then this tree and those "
          "builds to every peer, their preflight and build")
    try:
        mpi_bin = ensure_mpi()
        ensure_io500(mpi_bin)
    except Exception as exc:  # noqa: BLE001
        step("cluster", FAIL, f"building MPI / IO500 on this host failed: {exc}")
        return
    rel = lambda p: os.path.relpath(p, ROOT)  # noqa: E731
    built = [rel(os.path.join(ROOT, ".bench_cache", "mpich")), rel(os.path.join(IO500_SRC, "io500")),
             rel(os.path.join(IO500_SRC, "bin"))]

    abi_probe = "python3 -c 'import platform; print(platform.machine(), *platform.libc_ver())'"
    import platform
    local_abi = " ".join([platform.machine(), *platform.libc_ver()])

    def prepare(peer_ip):
        peer, pip = peer_ip
        # MPI / IO500 binaries built here run there only on the same C library
        # (one host Ubuntu 24.04, the other 22.04: glibc 2.39 vs 2.35); else
        # the peer builds its own from deps/, at the same path
        r = ssh(peer, abi_probe, timeout=60)
        same_abi = r.returncode == 0 and r.stdout.strip() == local_abi
        try:
            shipped = ship_same_path(peer, built if same_abi else None)
        except RuntimeError as exc:
            return peer, FAIL, str(exc), None
        d = shlex.quote(ROOT)
        if not same_abi:
            bld = ssh(peer, f"cd {d} && python3 -c \"import sys; sys.path.insert(0, '.'); "
                            f"from tools.bench_ior import ensure_mpi; from tools.io500_run import ensure_io500; "
                            f"ensure_io500(ensure_mpi())\" > .bench_cache_build.log 2>&1; echo rc=$?", timeout=5400)
            if "rc=0" not in bld.stdout:
                tail = ssh(peer, f"tail -n 30 {d}/.bench_cache_build.log", timeout=60).stdout
                return peer, FAIL, f"building MPI / IO500 there ({r.stdout.strip()} vs here {local_abi}) failed: " \
                                   f"{tail[-800:]}", None
            shipped += f"; MPI + IO500 built there ({r.stdout.strip()}; here {local_abi})"
        fix = "--fix" if peer.startswith("root@") or "@" not in peer else ""
        fix += " --soft-roce" if args.soft_roce and fix else ""
        r = ssh(peer, f"cd {d} && python3 tools/roce_preflight.py --ip {shlex.quote(pip)} {fix} "
                      f"--env-out roce_env.sh --json -")
        try:
            ppf = json.loads(r.stdout[r.stdout.index("{"):])
        except ValueError:
            return peer, FAIL, f"preflight produced no report: {(r.stdout + r.stderr)[-600:]}", None
        if ppf["verdict"] == FAIL and not args.force:
            return peer, FAIL, f"preflight failing: {[c['check'] for c in ppf['checks'] if c['status'] == FAIL]}", ppf
        if "softverbs" not in os.path.basename(lib):
            b = ssh(peer, f"cd {d} && {args.peer_build}")
            if b.returncode:
                return peer, FAIL, f"build failed: {(b.stdout + b.stderr)[-600:]}", ppf
        chk = ssh(peer, f"cd {d} && .bench_cache/io500_src/io500 --help >/dev/null 2>&1; echo rc=$?", timeout=60)
        if "rc=0" not in chk.stdout and "rc=1" not in chk.stdout:  # io500 --help exits 0 or 1
            return peer, FAIL, f"the IO500 binary does not run there (different OS/libs?): {chk.stdout[-300:]}", ppf
        return peer, ppf["verdict"], f"{shipped}; preflight {ppf['verdict']} ({ppf['device']} {ppf['ip']})", ppf

    with cf.ThreadPoolExecutor(min(32, len(peers) or 1)) as ex:
        res = list(ex.map(prepare, peers))
    bad = [r for r in res if r[1] == FAIL]
    ok = step("cluster-prep", FAIL if bad else (WARN if any(r[1] == WARN for r in res) else PASS),
              "\n".join(f"{p}: {d}" for p, _, d, _ in res), peers={p: {"status": st, "detail": d} for p, st, d, _ in res})
    if not ok:
        return
    # what every host offers the OST's NVMe tier and the P2P path
    # (tools/nvme_preflight.py); io500_run.py --ost-tier auto applies it
    nv = {}
    def nvme_pf(peer):
        d = shlex.quote(ROOT)
        r = ssh(peer, f"cd {d} && python3 tools/nvme_preflight.py --json --measure", timeout=400) if peer != "local" else \
            subprocess.run([sys.executable, os.path.join(ROOT, "tools", "nvme_preflight.py"), "--json", "--measure"],
                           capture_output=True, text=True, timeout=400)
        try:
            return peer, json.loads(r.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            return peer, {"error": (r.stdout + r.stderr)[-300:]}
    with cf.ThreadPoolExecutor(min(32, len(peers) + 1)) as ex:
        nv = dict(ex.map(nvme_pf, ["local"] + [p for p, _ in peers]))
    tiers = {h: v.get("recommendation", {}).get("tier") for h, v in nv.items()}
    p2ps = {h: v.get("recommendation", {}).get("p2pmem") for h, v in nv.items()}
    speed = {h: (v.get("recommendation", {}).get("tier_write") or {}).get("mib_s") for h, v in nv.items()}
    detail = "\n".join(f"{h}: tier {tiers[h] or 'none (RAM only)'}"
                       + (f" (O_DIRECT write {speed[h]:.0f} MiB/s)" if speed[h] else "")
                       + f"; P2P memory {p2ps[h] or 'none'}"
                       + ("; " + "; ".join(v["recommendation"]["notes"]) if v.get("recommendation", {}).get("notes") else "")
                       + (f"; error {v['error']}" if v.get("error") else "") for h, v in nv.items())
    known = [x for x in speed.values() if x]
    slow = [h for h, x in speed.items() if x and len(known) > 1 and x < max(known) / 3]
    if slow:
        detail += (f"\nslow tier on {', '.join(slow)}: data is striped evenly over every OST, so the cluster writes "
                   f"at about {len(known)} x the slowest host's speed; its OSTs queue up")
    step("nvme-preflight", PASS if all(tiers.values()) and not slow else WARN,
         detail + ("" if all(tiers.values()) else "\nhosts without an NVMe-backed file system keep the pool in RAM: "
                                                 "a valid 300 s write phase must then fit in RAM"),
         hosts={h: v.get("recommendation") for h, v in nv.items()})
    cluster = {"nodes": [{"ip": ip}] + [{"ip": pip, "peer": p} for p, pip in peers], "dir": ROOT,
               "lib": os.path.abspath(lib), "fuse_client": fuse_client, "intercept_lib": intercept_lib, "env": pf_env}
    cfile = os.path.join(ROOT, "onsite_cluster.json")
    with open(cfile, "w") as f:
        json.dump(cluster, f, indent=2)
    if args.bench == "none":
        step("io500", WARN, f"not run (--bench none); cluster ready: ROCEPOOL_CLUSTER={cfile} tools/io500_run.py")
        return
    if args.bench == "writes":
        write_probe(cfile, env, cluster, step)
        return
    if args.bench == "layouts":
        layouts_step(cfile, env, cluster, step)
        return
    if args.bench == "configs":
        configs_step(cfile, env, cluster, step)
        return
    quick_sw = "30" if args.bench == "quick" else "60"
    runs = [("io500", "onsite_io500.json", ["--stonewall", quick_sw])]
    if args.bench == "full":  # + the untouched official procedure, for the score itself
        runs.append(("io500-valid", "onsite_io500_valid.json", ["--valid"]))
    # the first run probes the clients (FUSE over /dev/fuse, FUSE over
    # io_uring, the interception library); the valid run reuses its choice
    channel, client, direct = "auto", "auto", "auto"
    ranks_choice = None  # (ranks per node, the quick report it was measured in)
    eps_choice = None    # (endpoints per rank, the IOR probe report it was measured in)
    eps_probed = False
    ofi = transport_is_ofi(cluster, env)
    i = 0
    while i < len(runs):
        name, fname, extra = runs[i]
        if name == "io500-valid" and ofi and not eps_probed:
            # endpoints per rank, measured: 2 (the transport's default)
            # against the most the EFA queue pairs allow, IOR phases only
            eps_probed = True
            quick = ranks_choice[1] if ranks_choice else os.path.join(ROOT, "onsite_io500.json")
            probes = eps_probes(quick, ranks_choice[0] if ranks_choice else None, quick_sw)
            if probes:
                runs[i:i] = probes
                continue
            step("eps-choice", PASS, f"the EFA queue pairs (ibv_devinfo max_qp) leave no room for more than "
                                     f"{OFI_CLIENT_EPS_DEFAULT} endpoints per rank, or their count is unknown: "
                                     f"the valid run keeps {OFI_CLIENT_EPS_DEFAULT}")
        i += 1
        out = os.path.join(ROOT, fname)
        cmd = [sys.executable, os.path.join(ROOT, "tools", "io500_run.py"), "--report", out, "--project", "auto",
               "--fuse-uring", channel, "--client", client, "--direct-read", direct, *extra]
        if name == "io500-valid":
            rates = ranks_choice[1] if ranks_choice else os.path.join(ROOT, "onsite_io500.json")
            if eps_choice:
                rates = merged_rates(rates, eps_choice[1], os.path.join(ROOT, "onsite_rates.json"))
                cmd += ["--client-eps", str(eps_choice[0])]
            if os.path.exists(rates):
                # the quick run's write speeds size the data: each write phase lasts 300 s
                cmd += ["--rates-from", rates]
            if ranks_choice:
                cmd += ["--ranks-per-node", str(ranks_choice[0])]
        begin(name, "official IO500 on " + ", ".join(n["ip"] for n in cluster["nodes"])
              + (" (300 s per phase: about an hour)" if "--valid" in extra else " (about 15-30 min)"))
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                             env=dict(env, ROCEPOOL_CLUSTER=cfile))
        try:
            text, timed_out = p.communicate(timeout=6 * 3600)[0], False
        except subprocess.TimeoutExpired:
            # SIGTERM, not SIGKILL: io500_run then unmounts and stops servers,
            # ranks and clients on every host before it exits
            p.terminate()
            try:
                text = p.communicate(timeout=600)[0]
            except subprocess.TimeoutExpired:
                p.kill()
                text = p.communicate()[0]
            timed_out = True
        lines = [l for l in text.splitlines() if l.startswith("  ") or l.startswith("IO500") or l.startswith("==")]
        detail = "\n".join(lines[-40:]) if lines else text[-2000:]
        if p.returncode:  # the error itself (a traceback's last line is not indented)
            err = [l for l in text.splitlines() if re.match(r"^[A-Za-z_.]*(Error|Exception)\b", l)]
            if err:
                detail += "\n" + err[-1][:2000]
        # the run worked, but is the result usable? IO500's own INVALID
        # reasons beyond those a short run has by design, and client probes
        # that all failed (the faster client then goes unmeasured), are WARN
        problems = []
        try:
            with open(out) as f:
                rep = json.load(f)
            v = rep.get("validity") or {}
            problems += [f"IO500 invalid: {r}" for r in v.get("unexpected", [])]
            problems += [f"why: {d}" for d in v.get("diagnosis", [])]
            if (rep.get("client_probe") or {}).get("all_failed"):
                problems.append("every client probe failed: the client was not chosen by measurement")
            if name == "io500-valid":  # what an IO500 submission of this run would lack
                sb = rep.get("submission") or {}
                if sb.get("error"):
                    problems.append(f"submission bundle: {sb['error']}")
                elif not sb.get("io500_pristine"):
                    problems.append("submission: the IO500 app is not the list's release, unmodified (rule 1): "
                                    f"{(rep.get('io500_build') or {}).get('why', '?')}")
                elif not sb.get("verify_ok"):
                    problems.append(f"submission: io500-verify did not pass: {sb.get('verify_tail', '')[-300:]}")
                if not (rep.get("durable") or {}).get("on"):
                    problems.append("submission: durability was off -- not valid under IO500 rule 6")
                if sb and not sb.get("error") and not sb.get("system_information"):
                    problems.append("submission: system-information.json not made (IO500's schema tools need "
                                    "vi4io.org); the form takes the same facts from rocepool-system.json")
        except (OSError, ValueError):
            pass
        if problems:
            detail = "\n".join(problems) + "\n" + detail
        step(name, FAIL if timed_out or p.returncode else (WARN if problems else PASS),
             ("timed out after 6 h; stopped and cleaned up\n" if timed_out else "") + detail, report_file=fname)
        if name == "io500" and args.bench == "full":
            # more ranks per node, measured: with durable logs the metadata
            # phases wait on commits, the CPUs idle -- more requests in
            # flight raise them (IO500 lets the submitter pick the count)
            more = more_ranks(out)
            if more:
                runs.insert(i, ("io500-ranks", "onsite_io500_ranks.json",
                                ["--stonewall", quick_sw, "--ranks-per-node", str(more)]))
        if name.startswith("io500-eps") and (i >= len(runs) or not runs[i][0].startswith("io500-eps")):
            # the last probe: choose
            try:
                eps_choice = pick_eps([os.path.join(ROOT, f) for n, f, _ in runs[:i] if n.startswith("io500-eps")])
                step("eps-choice", PASS, eps_choice[2])
            except ValueError as exc:
                step("eps-choice", WARN, f"{exc}: the valid run keeps {OFI_CLIENT_EPS_DEFAULT} endpoints per rank")
        if name == "io500-ranks":
            try:
                ranks_choice = pick_ranks([os.path.join(ROOT, "onsite_io500.json"), out])
                step("ranks-choice", PASS, ranks_choice[2])
            except ValueError as exc:  # the probe failed: the valid run keeps the default
                step("ranks-choice", WARN, f"{exc}: the valid run keeps the first quick run's ranks per node")
        try:  # the client (and FUSE channel) the probe chose, for the runs that follow
            with open(out) as f:
                rep = json.load(f)
            chosen = rep.get("fuse_channel")
            if "direct_read" in rep:
                direct = "on" if rep["direct_read"] else "off"
            if rep.get("client") == "intercept":
                client = "intercept"
            elif chosen in ("classic", "io_uring"):
                client, channel = "fuse", "on" if chosen == "io_uring" else "off"
        except (OSError, ValueError):
            pass


MAX_RANKS_PER_NODE = 48


def more_ranks(report_path: str) -> int | None:
    """The rank count per node to try next to a quick run's: the hosts'
    cores (the smallest host), at most MAX_RANKS_PER_NODE -- None when the
    run already used that many, or it did not finish."""
    try:
        with open(report_path) as f:
            rep = json.load(f)
    except (OSError, ValueError):
        return None
    cores = [f.get("cores") for f in rep.get("node_facts") or [] if f.get("cores")]
    used = rep.get("ranks_per_node")
    if not cores or not used or not (rep.get("score") or {}).get("score"):
        return None
    want = min(min(cores), MAX_RANKS_PER_NODE)
    return want if want > used else None


def pick_ranks(report_paths: list[str]) -> tuple[int, str, str]:
    """Of quick runs that differ in ranks per node, the count with the
    higher IO500 score (a tie -- within 2% -- keeps the fewer ranks), the
    report measured with it (the valid run's --rates-from), and why."""
    seen = []
    for p in report_paths:
        try:
            with open(p) as f:
                rep = json.load(f)
        except (OSError, ValueError):
            continue
        score = (rep.get("score") or {}).get("score")
        if score and rep.get("ranks_per_node"):
            seen.append((rep["ranks_per_node"], score, p))
    if not seen:
        raise ValueError("no quick run with a score")
    seen.sort()
    best = seen[0]
    for r in seen[1:]:
        if r[1] > best[1] * 1.02:
            best = r
    why = "; ".join(f"{r} ranks/node: score {s:.2f}" for r, s, _ in seen) + f" -> the valid run uses {best[0]}"
    return best[0], best[2], why


# OFI (EFA) client endpoints per rank: a request holds one until its reply,
# so they are a rank's requests in flight -- the transport's default 2 held
# a 6-node valid run at ~1.2 per rank, its servers half idle
OFI_CLIENT_EPS_DEFAULT = 2
OFI_CLIENT_EPS_MAX = 16
IOR_PHASES = "ior-easy-write,ior-hard-write,ior-easy-read,ior-hard-read"


def server_eps(cores: int) -> int:
    """endpoints of one OFI server on `cores` (ofi_transport.c: one per 4 cores, 2..16)"""
    return 2 if cores < 8 else (16 if cores > 64 else cores // 4)


def client_eps_max(report_path: str, ranks_per_node: int | None = None) -> int:
    """The most endpoints per rank the hosts' EFA queue pairs allow: each
    endpoint takes one, shared by every process on a host -- its MDT's and
    OST's, MPI's (2 per rank, at most), the tools' -- and a rank that gets
    none cannot do I/O at all. The transport's default when unknown."""
    try:
        with open(report_path) as f:
            rep = json.load(f)
    except (OSError, ValueError):
        return OFI_CLIENT_EPS_DEFAULT
    facts = rep.get("node_facts") or []
    qps = [f.get("efa_max_qp") for f in facts]
    ranks = ranks_per_node or rep.get("ranks_per_node")
    if not facts or not all(qps) or not ranks:
        return OFI_CLIENT_EPS_DEFAULT
    cores = min(f.get("cores") or 1 for f in facts)
    reserve = 2 * server_eps(cores) + 2 * ranks + 16
    n = (min(qps) - reserve) // ranks
    return max(OFI_CLIENT_EPS_DEFAULT, min(OFI_CLIENT_EPS_MAX, n))


def transport_is_ofi(cluster: dict, env: dict) -> bool:
    """the cluster runs the OFI (libfabric: EFA) transport. Not from the
    library's file name -- built on site it is libroce_transport.so, and the
    first valid run with endpoint probes skipped them for that -- but from
    the backend the preflight chose (ROCE_BACKEND)"""
    backend = (cluster.get("env") or {}).get("ROCE_BACKEND") or env.get("ROCE_BACKEND") or ""
    return backend == "ofi" or "/ofi/" in (cluster.get("lib") or "") or "_ofi" in os.path.basename(cluster.get("lib") or "")


def eps_probes(quick_report: str, ranks_per_node: int | None, stonewall: str) -> list[tuple]:
    """The IOR-only quick runs that measure endpoints per rank before the
    valid run: the default, and the most the queue pairs allow (none when
    that is the default) -- with the ranks per node the valid run uses"""
    top = client_eps_max(quick_report, ranks_per_node)
    if top <= OFI_CLIENT_EPS_DEFAULT:
        return []
    rk = ["--ranks-per-node", str(ranks_per_node)] if ranks_per_node else []
    return [(f"io500-eps{e}", f"onsite_io500_eps{e}.json",
             ["--stonewall", stonewall, "--phases", IOR_PHASES, "--client-eps", str(e), *rk])
            for e in (OFI_CLIENT_EPS_DEFAULT, top)]


def ior_bw(rep: dict) -> float | None:
    """the geometric mean of the four IOR phases (IO500's bandwidth score)"""
    v = [((rep.get("phases") or {}).get(p) or {}).get("value") for p in IOR_PHASES.split(",")]
    if not all(v):
        return None
    out = 1.0
    for x in v:
        out *= x
    return out ** (1 / len(v))


def pick_eps(report_paths: list[str]) -> tuple[int, str, str]:
    """Of IOR probes that differ in endpoints per rank, the count with the
    higher bandwidth score (a tie -- within 2% -- keeps the fewer), the
    report measured with it (its write speeds size the valid run), and why."""
    seen = []
    for p in report_paths:
        try:
            with open(p) as f:
                rep = json.load(f)
        except (OSError, ValueError):
            continue
        bw = ior_bw(rep)
        eps = (rep.get("config") or {}).get("client_eps") or OFI_CLIENT_EPS_DEFAULT
        if bw:
            seen.append((eps, bw, p))
    if not seen:
        raise ValueError("no IOR probe finished")
    seen.sort()
    best = seen[0]
    for r in seen[1:]:
        if r[1] > best[1] * 1.02:
            best = r
    why = "; ".join(f"{e} endpoints/rank: IOR bandwidth {b:.2f} GiB/s" for e, b, _ in seen) + \
          f" -> the valid run uses {best[0]}"
    return best[0], best[2], why


def merged_rates(md_report: str, ior_report: str, out_path: str) -> str:
    """--rates-from for the valid run: the mdtest write rates of the quick
    run, the IOR write rates of the probe with the chosen endpoints (a
    faster write phase needs more data to last its 300 s)"""
    phases = {}
    for path, keys in ((md_report, ("mdtest-easy-write", "mdtest-hard-write")),
                       (ior_report, ("ior-easy-write", "ior-hard-write"))):
        try:
            with open(path) as f:
                ph = json.load(f).get("phases") or {}
        except (OSError, ValueError):
            continue
        phases.update({k: ph[k] for k in keys if (ph.get(k) or {}).get("value")})
    with open(out_path, "w") as f:
        json.dump({"phases": phases}, f, indent=1)
    return out_path


def gds_step(args, env: dict, topo_file: str, step) -> None:
    """GPUDirect Storage: the GPUs of every host (driver, dma-buf / peermem,
    PCIe path to the NIC), and on a host with GPUs the streaming benchmark
    into GPU memory (tools/bench_gds.py, rocepool's libcufile.so.0)."""
    begin("gds", "GPUs and GPUDirect Storage streaming into GPU memory")
    out = os.path.join(ROOT, "onsite_gds.json")
    r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "bench_gds.py"), "--report", out,
                        "--size-mib", "1024" if args.bench == "quick" else "4096"],
                       capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file), timeout=7200)
    try:
        with open(out) as f:
            rep = json.load(f)
    except (OSError, ValueError):
        step("gds", WARN, f"GPU check produced no report: {(r.stdout + r.stderr)[-1200:]}")
        return
    peers_gpus = {}
    for peer, _ in (parse_peers(args.peers) if args.peers else ([(args.peer, "")] if args.peer else [])):
        try:  # the tree is at this path on cluster hosts, at --remote-dir on a two-host peer
            p = ssh(peer, f"cd {shlex.quote(ROOT)} 2>/dev/null || cd {shlex.quote(args.remote_dir)}; "
                          "python3 tools/bench_gds.py --inventory", timeout=300)
            inv = json.loads(p.stdout)
            peers_gpus[peer] = {"gpus": len(inv["gpus"]), "dmabuf": inv["dmabuf"], "peermem": inv["peermem"],
                                "notes": inv["notes"]}
        except (ValueError, KeyError, OSError, subprocess.TimeoutExpired) as exc:
            peers_gpus[peer] = {"error": str(exc)[-300:]}
    detail = rep["summary"]
    with_gpus = [f"{h}: {v['gpus']} GPU(s)" for h, v in peers_gpus.items() if v.get("gpus")]
    if with_gpus:
        detail += "; peers with GPUs: " + ", ".join(with_gpus)
    step("gds", rep["status"], detail, report_file="onsite_gds.json", peers=peers_gpus)


def kvcache_step(args, env: dict, topo_file: str, step) -> None:
    """KV-cache reuse (prefix caching, prefill/decode disaggregation): store a
    model's KV blocks, look up a prompt's cached prefix, load it -- straight
    into GPU memory on a GPU host, into host memory otherwise -- and the TTFT
    it gives against recomputing the prefix (tools/bench_kvcache.py)."""
    begin("kvcache", "KV-cache reuse: prefix lookup + load into GPU memory, TTFT")
    out = os.path.join(ROOT, "onsite_kvcache.json")
    cmd = [sys.executable, os.path.join(ROOT, "tools", "bench_kvcache.py"), "--report", out]
    if args.bench != "quick":
        cmd += ["--model", "llama3-70b", "--prompt", "8192", "--prefix", "6144", "--requests", "64", "--prefixes", "2"]
    r = subprocess.run(cmd, capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file), timeout=7200)
    try:
        with open(out) as f:
            rep = json.load(f)
    except (OSError, ValueError):
        step("kvcache", WARN, f"KV-cache benchmark produced no report: {(r.stdout + r.stderr)[-1200:]}")
        return
    step("kvcache", rep["status"], rep["summary"], report_file="onsite_kvcache.json")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ip", help="this host's RoCE IP (default: auto-detected RoCE v2 GID)")
    ap.add_argument("--peer", help="user@host of the second server")
    ap.add_argument("--peer-ip", help="the peer's RoCE IP")
    ap.add_argument("--peers", help="N-host run: user@host=roce_ip,user@host=roce_ip,... (every server but this "
                                    "one); the two-host steps use the first of them")
    ap.add_argument("--remote-dir", default="/tmp/rocepool_onsite")
    ap.add_argument("--bench", choices=("quick", "full", "none", "writes", "layouts", "configs"), default="quick",
                    help="writes: only IOR's two write phases across the hosts (30 s each), once per bulk-transfer "
                         "spin in ROCEPOOL_WRITE_PROBE_SPINS (default 0,200,1000) -- a targeted measurement; "
                         "layouts: one IO500 per layout in ROCEPOOL_LAYOUTS (e.g. 6c,4c,4+2,2+2: converged vs "
                         "client-only + storage-only nodes on the same hosts); "
                         "configs: one IO500 per named configuration in ROCEPOOL_CONFIGS (CONFIGS: base, dc, async, "
                         "dcasync, log4, nopipe, agent), every phase against base")
    ap.add_argument("--fix-profile", metavar="REPORT", help="keep what that on-site report measured for its EFA "
                    "generation in tools/efa_profiles.json, and exit")
    ap.add_argument("--lib", help="use this already-built library instead of building (skips step 2)")
    ap.add_argument("--force", action="store_true", help="continue past FAIL results")
    ap.add_argument("--soft-roce", action="store_true",
                    help="hosts without an RDMA device get Soft-RoCE (rxe0) created on them (AWS without EFA)")
    ap.add_argument("--report", default=os.path.join(ROOT, "onsite_report.json"))
    ap.add_argument("--sysfs-root", default="/", help=argparse.SUPPRESS)  # tests
    ap.add_argument("--configfs-root", default="/sys/kernel/config", help=argparse.SUPPRESS)
    ap.add_argument("--peer-build", default="bash roce/native/build.sh", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.fix_profile:
        print(fix_efa_profile(args.fix_profile))
        return 0
    # the servers, clients and test scenarios hold a socket per connection
    # and libfabric/verbs descriptors: a 1024-file soft limit (ssh's
    # default) ran out on site; raise it to the hard limit for us and our
    # children
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and (hard == resource.RLIM_INFINITY or soft < hard):
            resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 1 << 20) if hard != resource.RLIM_INFINITY else 1 << 20, hard))
    except (ValueError, OSError):
        pass
    if args.peers and not args.peer:
        try:
            args.peer, args.peer_ip = parse_peers(args.peers)[0]
        except (ValueError, IndexError) as exc:
            ap.error(str(exc))
    if args.peer and not args.peer_ip:
        ap.error("--peer needs --peer-ip")
    report: dict = {"started": time.strftime("%Y-%m-%d %H:%M:%S"), "steps": {}}
    root = os.geteuid() == 0

    def finish(code: int) -> int:
        st = [s.get("status") for s in report["steps"].values()]
        report["verdict"] = FAIL if code or FAIL in st else (WARN if WARN in st else PASS)
        code = 1 if report["verdict"] == FAIL else 0
        with open(args.report, "w") as f:
            json.dump(report, f, indent=2)
        print(f"\nverdict: {report['verdict']}   report: {args.report}")
        return code

    def step(name: str, status: str, detail: str, **data) -> bool:
        report["steps"][name] = {"status": status, "detail": detail, **data}
        say(status, name, detail)
        return status != FAIL or args.force

    # 1. preflight -----------------------------------------------------
    pf = Preflight(ip=args.ip, sysfs_root=args.sysfs_root, configfs_root=args.configfs_root, fix=root,
                   soft_roce=args.soft_roce).run_all()
    for c in pf["checks"]:
        say(c["status"], "  " + c["check"], c["detail"])
    env_file = os.path.join(ROOT, "roce_env.sh")
    write_env(env_file, pf["env"])
    if not step("preflight", pf["verdict"], f"{pf['device']} port {pf['port']} ({pf['netdev']}) ip {pf['ip']}; "
                f"env: {pf['env'] or '{}'}; fixes: {pf['fixes_applied'] or 'none'}", preflight=pf):
        return finish(1)
    ip = pf["ip"] or args.ip or "127.0.0.1"
    env = dict(os.environ, PYTHONPATH=ROOT, **pf["env"])

    # 1b. the peers: reachable, root, the right RoCE IPs, distinct names --
    # checked before anything is built or shipped
    all_peers = parse_peers(args.peers) if args.peers else ([(args.peer, args.peer_ip)] if args.peer else [])
    if all_peers:
        begin("peers", f"checking {', '.join(p for p, _ in all_peers)} (SSH, root, RoCE IP, hostname)")
        st, detail, info = peer_precheck(all_peers, ip)
        if not step("peers", st, detail, peers=info):
            return finish(1)
        all_peers = [(p, info.get(p, {}).get("roce_ip", pip)) for p, pip in all_peers]
        if args.peers:
            args.peers = ",".join(f"{p}={pip}" for p, pip in all_peers)
        args.peer, args.peer_ip = all_peers[0]

    # 2. build ------------------------------------------------------------
    lib = args.lib
    if not lib:
        # the backend follows the device: verbs (RoCE, Soft-RoCE) or ofi (EFA)
        b = subprocess.run(["bash", os.path.join(ROOT, "roce", "native", "build.sh")], capture_output=True, text=True,
                           env=dict(os.environ, ROCE_BACKEND=pf.get("backend", "auto")))
        lib = REAL_LIB
        if b.returncode or not os.path.exists(lib):
            step("build", FAIL, (b.stdout + b.stderr)[-1500:])
            return finish(1)
        step("build", PASS, " / ".join(l for l in b.stdout.splitlines() if l.startswith("[build]")))
    env["ROCE_TRANSPORT_LIB"] = os.path.abspath(lib)

    # 3. transport scenarios on the real library ----------------------------
    t0 = time.monotonic()
    # the scenarios keep several servers up in one process: on EFA their
    # endpoints are sized to the device's queue pairs (see scenario_env)
    senv, sizing = scenario_env(env, pf)
    bad = eval_pool(run_scenario("pool_scenario.py", 21000, ip, senv)) + \
        eval_native(run_scenario("native_scenario.py", 21100, ip, senv))
    if bad and sizing:
        bad.append(sizing)
    if not step("transport", FAIL if bad else PASS,
                "; ".join(bad) if bad else f"pooling, stale-connection recovery, drain, SRQ back-pressure, bounded "
                f"registration, native OST/MDT parity + CAS atomicity over {ip} ({time.monotonic() - t0:.1f}s)"):
        return finish(1)

    # 3b. completion busy-poll, measured on this NIC and these CPUs --------
    kv_bench = os.path.join(os.path.dirname(os.path.abspath(lib)), "rocepool-kv-bench")
    if "softverbs" not in os.path.basename(lib) and os.path.exists(kv_bench):
        begin("spin", "measuring the completion busy-poll on this NIC (about 30 s)")
        cal = calibrate_spin(ip, env, kv_bench)
        if cal["chosen"] is None:
            step("spin", WARN, f"calibration failed, keeping ROCE_POLL_SPIN_US={pf['env'].get('ROCE_POLL_SPIN_US', 0)}: "
                 f"{list(cal['table'].values())[0]}", calibration=cal)
        else:
            spin = str(cal["chosen"])
            pf["env"]["ROCE_POLL_SPIN_US"] = env["ROCE_POLL_SPIN_US"] = spin
            write_env(env_file, pf["env"])
            rows = "; ".join(f"{s} us: 1 thr {r[1]['ops_per_s']:.0f}/s p50 {r[1]['p50_us']:.0f} us, "
                             f"8 thr {r[8]['ops_per_s']:.0f}/s" for s, r in cal["table"].items() if "error" not in r)
            step("spin", PASS, f"ROCE_POLL_SPIN_US={spin} (measured: {rows})", calibration=cal)
        if os.environ.get("ROCE_BACKEND", "") == "ofi" or "ofi" in pf["env"].get("ROCE_BACKEND", ""):
            # 3c. up to which size a request or reply is one copied message
            from tools.procstat import efa_generation
            small_frame_step(ip, env, pf, kv_bench, env_file, step, efa_generation())
        # ROCEPOOL_BULK_SPIN_CALIBRATE=1 only: a few threads of 1 MiB puts on
        # one host chose 2 ms, which under IOR's 32 ranks a host made writes
        # slower (CPU 80% busy, run 40309495341)
        if os.environ.get("ROCEPOOL_BULK_SPIN_CALIBRATE") == "1" and \
                (os.environ.get("ROCE_BACKEND", "") == "ofi" or "ofi" in pf["env"].get("ROCE_BACKEND", "")):
            begin("bulk-spin", "measuring the busy-poll for bulk transfers (1 MiB puts/gets, about 30 s)")
            bcal = calibrate_bulk_spin(ip, env, kv_bench)
            if bcal["chosen"] is None:
                step("bulk-spin", WARN, f"calibration failed, keeping the default: {list(bcal['table'].values())[0]}",
                     calibration=bcal)
            else:
                pf["env"]["ROCE_POLL_BULK_SPIN_US"] = env["ROCE_POLL_BULK_SPIN_US"] = str(bcal["chosen"])
                write_env(env_file, pf["env"])
                rows = "; ".join(f"{s} us: put {r['put']['ops_per_s']:.0f}/s get {r['get']['ops_per_s']:.0f}/s"
                                 for s, r in bcal["table"].items() if "error" not in r)
                step("bulk-spin", PASS, f"ROCE_POLL_BULK_SPIN_US={bcal['chosen']} (1 MiB, 4 threads: {rows})",
                     calibration=bcal)

    # 4. peer -------------------------------------------------------------
    if args.peer:
        from tools.run_crossover_rdma import ship_tree
        begin("peer", f"copying this tree to {args.peer}:{args.remote_dir}, then its preflight and build")
        try:
            ship_tree(args.peer, args.remote_dir)
        except RuntimeError as exc:
            step("peer", FAIL, str(exc))
            return finish(1)
        d = shlex.quote(args.remote_dir)
        fix = "--fix" if args.peer.startswith("root@") or "@" not in args.peer else ""
        soft = "--soft-roce" if args.soft_roce and fix else ""
        r = ssh(args.peer, f"cd {d} && python3 tools/roce_preflight.py --ip {shlex.quote(args.peer_ip)} {fix} {soft} "
                           f"--env-out roce_env.sh --json -")
        try:
            ppf = json.loads(r.stdout[r.stdout.index("{"):])
        except ValueError:
            step("peer", FAIL, f"peer preflight produced no report: {(r.stdout + r.stderr)[-1200:]}")
            return finish(1)
        if not step("peer", ppf["verdict"], f"{args.peer}: {ppf['device']} {ppf['ip']}; env {ppf['env'] or '{}'}; "
                    f"failing: {[c['check'] for c in ppf['checks'] if c['status'] == FAIL] or 'none'}",
                    preflight=ppf):
            return finish(1)
        b = ssh(args.peer, f"cd {d} && {args.peer_build}")
        if not step("peer-build", FAIL if b.returncode else PASS, (b.stdout + b.stderr)[-600:].strip()):
            return finish(1)

    # the native C FUSE client: built next to the real library by build.sh (or,
    # with --lib pointing at the emulator build, the emulator-linked client)
    if "softverbs" in os.path.basename(lib):
        from roce.native.build_lib import ensure_fuse_client, ensure_intercept_lib
        fuse_client, intercept_lib = ensure_fuse_client(), ensure_intercept_lib()
    else:
        fuse_client = os.path.join(os.path.dirname(os.path.abspath(lib)), "rocepool-fuse")
        intercept_lib = os.path.join(os.path.dirname(os.path.abspath(lib)), "librocepool_intercept.so")

    # 5. functional phases -----------------------------------------------------
    topo = {"A": {"ip": ip},
            "B": ({"ip": args.peer_ip, "peer": args.peer, "dir": args.remote_dir,
                   "lib": "roce/native/libroce_transport.so"} if args.peer else {"ip": ip}),
            "lib": os.path.abspath(lib), "env": pf["env"], "fuse_client": fuse_client}
    topo_file = os.path.join(ROOT, "onsite_topology.json")
    with open(topo_file, "w") as f:
        json.dump(topo, f, indent=2)
    cmd = [sys.executable, os.path.join(ROOT, "tools", "run_crossover_rdma.py"), "--real", "--local-ip", ip,
           "--lib", os.path.abspath(lib), "--report", os.path.join(ROOT, "onsite_crossover.json")]
    if args.peer:
        cmd += ["--peer", args.peer, "--peer-ip", args.peer_ip, "--remote-dir", args.remote_dir, "--no-ship"]
    begin("functional", "smoke / pool / mpi / hpc / stream phases over RoCE (a few minutes)")
    r = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=1800)
    phases = [l for l in r.stdout.splitlines() if l.startswith("[")]
    if not step("functional", PASS if r.returncode == 0 else FAIL, " ".join(p.split("(")[0].strip() for p in phases)
                or (r.stdout + r.stderr)[-1200:], report_file="onsite_crossover.json"):
        return finish(1)

    # 6. bench -----------------------------------------------------------------
    if args.bench not in ("none", "writes", "layouts", "configs"):  # configs: only its IO500 runs (37 of a run's 50 minutes went here)
        ladder = "1,10,50,100" if args.bench == "quick" else "1,10,50,100,200,500"
        out = os.path.join(ROOT, "onsite_stress.json")
        begin("bench", f"concurrency ladder {ladder} clients (md, md_shared, data)")
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "stress_concurrency.py"),
                            "--workload", "md,md_shared,data", "--ladder", ladder,
                            "--duration", "10" if args.bench == "quick" else "20", "--report", out],
                           capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file), timeout=7200)
        rows = [l.strip() for l in r.stdout.splitlines() if l.strip().startswith("N=")]
        errs = [l for l in rows if " err=  0.0%" not in l or "dead=[]" not in l]
        step("bench", FAIL if r.returncode or not rows else (WARN if errs else PASS),
             "\n".join(rows) if rows else (r.stdout + r.stderr)[-1500:], report_file="onsite_stress.json")
        # IOR + mdtest (real upstream binaries, provisioned by bench_ior.py)
        # through the native C FUSE client, servers on both hosts
        if os.path.exists("/dev/fuse") and root:
            out = os.path.join(ROOT, "onsite_ior.json")
            begin("ior", "IOR + mdtest through the native FUSE client (builds MPI/IOR from deps/ the first time)")
            cmd = [sys.executable, os.path.join(ROOT, "tools", "bench_ior.py"), "--backend", "dist",
                   "--client", "native", "--report", out] + (["--quick"] if args.bench == "quick" else [])
            r = subprocess.run(cmd, capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file),
                               timeout=14400)
            lines = [l for l in r.stdout.splitlines() if l.startswith("[")]
            bad = [l for l in lines if l.startswith("[FAIL")]
            step("ior", FAIL if r.returncode or bad or not lines else PASS,
                 "\n".join(lines) if lines else (r.stdout + r.stderr)[-1500:], report_file="onsite_ior.json")
            # IO500's "hard" pair: ior-hard (47008-byte strided shared file)
            # + mdtest-hard (3901-byte files, one directory) -- the
            # workloads the thick-KV ops target (docs/THICK_KV.md)
            out = os.path.join(ROOT, "onsite_ior_hard.json")
            begin("ior_hard", "IO500's hard pair: ior-hard + mdtest-hard")
            cmd = [sys.executable, os.path.join(ROOT, "tools", "bench_ior.py"), "--backend", "dist",
                   "--client", "native", "--hard", "--report", out] + \
                (["--hard-segments", "50", "--mdtest-n", "100"] if args.bench == "quick" else [])
            r = subprocess.run(cmd, capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file),
                               timeout=14400)
            lines = [l for l in r.stdout.splitlines() if l.startswith("[")]
            bad = [l for l in lines if l.startswith("[FAIL")]
            step("ior_hard", FAIL if r.returncode or bad or not lines else PASS,
                 "\n".join(lines) if lines else (r.stdout + r.stderr)[-1500:], report_file="onsite_ior_hard.json")
        else:
            step("ior", WARN, "skipped: needs root and /dev/fuse for the native FUSE client mount")
        # native KV API vs the Python client, same OSTs
        out = os.path.join(ROOT, "onsite_kv.json")
        begin("kv", "native KV API vs the Python client")
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "bench_kv.py"), "--report", out,
                            "--seconds", "3" if args.bench == "quick" else "10"],
                           capture_output=True, text=True, env=dict(env, ROCEPOOL_TOPOLOGY=topo_file), timeout=3600)
        rows = [l for l in r.stdout.splitlines() if l.startswith("{")]
        bad = [l for l in rows if '"error"' in l]
        step("kv", FAIL if r.returncode or bad or not rows else PASS,
             "\n".join(rows) if rows else (r.stdout + r.stderr)[-1500:], report_file="onsite_kv.json")
        gds_step(args, env, topo_file, step)
        kvcache_step(args, env, topo_file, step)
    # 7. N-host IO500 ---------------------------------------------------------
    # IO500 on every host given -- this one alone when there are no --peers
    # (a one-node score; it still shows the per-phase limits)
    if args.peers or args.bench != "none":
        if not (os.path.exists("/dev/fuse") and root):
            step("io500", WARN, "skipped: needs root and /dev/fuse for the client mounts")
        else:
            cluster_step(args, ip, lib, fuse_client, intercept_lib, env, pf["env"], step)
    return finish(0)


if __name__ == "__main__":
    sys.exit(main())
