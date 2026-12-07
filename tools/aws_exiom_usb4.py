#!/usr/bin/env python3
"""The eXiom USB4 Linux test package (RC4) on two AWS Linux hosts: Ethernet/RXE, both directions,
T01 to T05 of its dual-host test plan, the 24 h soak included.

    aws_exiom_usb4.py probe --region R --type T --max-hours H --budget-usd B   # no cost
    aws_exiom_usb4.py job --run-id ID --region R ...                           # one GitHub job
    aws_exiom_usb4.py owner-seal --run-id ID --package ZIP --reply-pub PEM     # the owner's hand-over
    aws_exiom_usb4.py owner-open --chain ID --key PEM --into DIR               # the owner reads
    aws_exiom_usb4.py down --chain ID --region R                               # by tags

The package is private and this repository is public: it reaches the run sealed for a key the run
makes (tools/aws_private_bundle.py), and everything the run brings back leaves sealed for its
owner's key. The console and the public branches carry steps, exit codes and the hosts' state only.

A GitHub job lasts at most 6 h and the soak 24 h, so one chain of jobs runs the test: the first
creates the hosts, runs T01 to T04 and starts T05; near its end it starts the next job and hands it
the hosts (the SSH key and the evidence so far, sealed for that job's own key); the last one
collects the soak's evidence, judges T01 to T05 and deletes everything. Every --progress-every
seconds the evidence goes out sealed to branch aws-results/<chain> (a chain cut short keeps it).
The hosts terminate themselves after --max-hours whatever happens.

Hosts A and B (Ubuntu 24.04): the management interface (SSH) and a test interface t0 (a second
ENI) in a subnet of its own, RXE device rxet0 on t0. "A->B": A runs the client, B the server.

    prep     package SHA256 on both, install.sh --deps (software check), RXE, preflight, survey
    T01      --qps 1, A->B then B->A, MTU 1500; resources of both ends before and after (T03)
    T02      MTU 9001: the default matrix (4 KiB..16 MiB x QP 1..16) each way; then 16 QP x 16 MiB
             5 times as the package does it and 3 times for 60 s (hot_repeat.py: the phase of any
             failure)
    T03      from the T01 runs: foreign QP rejected, abrupt client exit, leases, QP/CQ/MR/PD and
             the server's FDs back to their baseline, a new client reads (the matrix after it)
    T04      each way: burst_dual.py, three link cycles in 60 s (ip link on the client's t0)
    T05      A->B, the highest QP level T02 found stable, --soak-hours; trend samples both ends
"""

import argparse
import ast
import datetime
import glob
import ipaddress
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aws_private_bundle as apb  # noqa: E402

UBUNTU_SSM = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
PRICE = {"c7i.xlarge": 0.1785, "c7i.2xlarge": 0.357, "m7i.xlarge": 0.2016, "m7i.large": 0.1008, "c7i.large": 0.0892}
DISK_GIB = 30
HOSTS = ("A", "B")
NET, DEV, PORT = "t0", "rxet0", 19980
CACHE_MIB, PREFETCH, BUFFERS = 256, 8, 2
HARNESS = Path(__file__).resolve().parent / "exiom_usb4"
APT = ("APT='-o Acquire::Retries=5 -o Acquire::http::Timeout=30'; "
       "apt_install() { sudo DEBIAN_FRONTEND=noninteractive apt-get $APT update -q >/dev/null; "
       "sudo DEBIAN_FRONTEND=noninteractive apt-get $APT install -y -q \"$@\" >/dev/null && return 0; "
       "for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.sources; do [ -f \"$f\" ] && "
       "sudo sed -i -E 's#https?://[a-z0-9.-]*\\.ec2\\.archive\\.ubuntu\\.com#http://archive.ubuntu.com#g' \"$f\"; done; "
       "sleep 10; sudo DEBIAN_FRONTEND=noninteractive apt-get $APT update -q >/dev/null; "
       "sudo DEBIAN_FRONTEND=noninteractive apt-get $APT install -y -q \"$@\" >/dev/null; }; ")


def aws(region, *args, check=True, parse=True):
    r = subprocess.run(["aws", "--region", region, "--output", "json", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"aws {' '.join(args[:2])}: {r.stderr.strip()[:600]}")
    if not parse:
        return r
    return json.loads(r.stdout) if r.stdout.strip() else {}


def log(msg):
    print(f"[aws {time.strftime('%H:%M:%S', time.gmtime())}] {msg}", flush=True)


def price(region, t):
    if t in PRICE:
        return PRICE[t]
    out = subprocess.run(["aws", "pricing", "get-products", "--region", "us-east-1", "--service-code", "AmazonEC2",
                          "--filters", f"Type=TERM_MATCH,Field=instanceType,Value={t}",
                          "Type=TERM_MATCH,Field=location,Value=US East (Ohio)",
                          "Type=TERM_MATCH,Field=operatingSystem,Value=Linux",
                          "Type=TERM_MATCH,Field=tenancy,Value=Shared", "Type=TERM_MATCH,Field=preInstalledSw,Value=NA",
                          "Type=TERM_MATCH,Field=capacitystatus,Value=Used"], capture_output=True, text=True, timeout=60).stdout
    p = json.loads(json.loads(out)["PriceList"][0])
    return float(next(iter(next(iter(p["terms"]["OnDemand"].values()))["priceDimensions"].values()))["pricePerUnit"]["USD"])


def ceiling(region, t, hours):
    per_hour = 2 * price(region, t)
    disk = 2 * DISK_GIB * 0.08 / 730
    return (per_hour + disk) * hours, per_hour


def free_cidr(region, vpc):
    used = [ipaddress.ip_network(s["CidrBlock"]) for s in
            aws(region, "ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc['VpcId']}")["Subnets"]]
    for net in ipaddress.ip_network(vpc["CidrBlock"]).subnets(new_prefix=24):
        if not any(net.overlaps(u) for u in used):
            return str(net)
    return None


def zones_offering(region, t):
    offers = aws(region, "ec2", "describe-instance-type-offerings", "--location-type", "availability-zone",
                 "--filters", f"Name=instance-type,Values={t}")["InstanceTypeOfferings"]
    return sorted(o["Location"] for o in offers)


# Survey (no cost) ---------------------------------------------------------------------------------

def probe(a):
    ok = True
    ami = aws(a.region, "ssm", "get-parameters", "--names", UBUNTU_SSM)["Parameters"][0]["Value"]
    log(f"Ubuntu 24.04 AMI {ami}")
    info = aws(a.region, "ec2", "describe-instance-types", "--instance-types", a.type)["InstanceTypes"][0]
    mem = info["MemoryInfo"]["SizeInMiB"] // 1024
    enis = info["NetworkInfo"]["MaximumNetworkInterfaces"]
    log(f"{a.type}: {info['VCpuInfo']['DefaultVCpus']} vCPU, {mem} GiB (4 needed), {enis} ENIs (2 needed), "
        f"network {info['NetworkInfo']['NetworkPerformance']}")
    ok &= mem >= 4 and enis >= 2
    r = aws(a.region, "ec2", "run-instances", "--dry-run", "--image-id", ami, "--instance-type", a.type, "--count", "2",
            check=False, parse=False)
    would = "DryRunOperation" in r.stderr
    log(f"run-instances 2 x {a.type} (dry run): {'would succeed' if would else r.stderr.strip()[:300]}")
    ok &= would
    zones = zones_offering(a.region, a.type)
    log(f"zones offering {a.type}: {zones}")
    ok &= bool(zones)
    q = aws(a.region, "service-quotas", "get-service-quota", "--service-code", "ec2", "--quota-code", "L-1216C47A",
            check=False).get("Quota", {}).get("Value")
    running = aws(a.region, "ec2", "describe-instances", "--filters", "Name=instance-state-name,Values=pending,running",
                  "--query", "Reservations[].Instances[].InstanceType") or []
    used = sum(aws(a.region, "ec2", "describe-instance-types", "--instance-types", t)["InstanceTypes"][0]["VCpuInfo"]["DefaultVCpus"]
               for t in running)
    need = 2 * info["VCpuInfo"]["DefaultVCpus"]
    log(f"on-demand standard vCPU quota {q}, in use {used}, this run needs {need}")
    ok &= q is None or q - used >= need
    vpc = aws(a.region, "ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"]
    log(f"default VPC: {vpc[0]['VpcId'] + ' ' + vpc[0]['CidrBlock'] if vpc else 'none'}")
    ok &= bool(vpc)
    if vpc:
        cidr = free_cidr(a.region, vpc[0])
        log(f"free /24 for the test link: {cidr}")
        ok &= bool(cidr)
    for name, args in (("create-key-pair", ["ec2", "create-key-pair", "--key-name", "rp-probe", "--dry-run"]),
                       ("create-security-group", ["ec2", "create-security-group", "--group-name", "rp-probe",
                                                  "--description", "probe", "--dry-run"]),
                       ("create-network-interface", ["ec2", "create-network-interface", "--subnet-id",
                                                     aws(a.region, "ec2", "describe-subnets", "--filters",
                                                         "Name=default-for-az,Values=true")["Subnets"][0]["SubnetId"],
                                                     "--dry-run"])):
        r = aws(a.region, *args, check=False, parse=False)
        allowed = "DryRunOperation" in r.stderr
        log(f"{name} (dry run): {'allowed' if allowed else r.stderr.strip()[:200]}")
        ok &= allowed
    worst, per_hour = ceiling(a.region, a.type, a.max_hours)
    log(f"cost: ${per_hour:.4f}/h for the two, at most ${worst:.2f} in {a.max_hours} h (budget ${a.budget_usd})")
    ok &= worst <= a.budget_usd
    log("probe: " + ("everything this run needs is there" if ok else "something is missing (above)"))
    return 0 if ok else 1


# Evidence and judgement ---------------------------------------------------------------------------

def jsonl(path):
    rows = []
    try:
        for line in Path(path).read_text(errors="replace").splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    pass
    except OSError:
        pass
    return rows


def run_dir(plain, host, name):
    return Path(plain) / host / "reports" / name


def diagnostics(d):
    try:
        return json.loads((Path(d) / "diagnostics.json").read_text())
    except (OSError, ValueError):
        return None


def hardware_status(d):
    diag = diagnostics(d)
    if not diag:
        return "NOT RUN"
    for name, status, *_ in diag["results"]:
        if name == "hardware":
            return status
    for name, status, *_ in diag["results"]:
        if name == "physical RDMA":
            return status
    return "NOT RUN"


def counts(rdma):
    """QP/CQ/MR/PD/CM-ID counts of the RXE device in `rdma -j resource show` output."""
    out = {}
    if isinstance(rdma, list):
        for row in rdma:
            if row.get("ifname") == DEV:
                for k in ("pd", "cq", "qp", "cm_id", "mr", "ctx"):
                    if k in row:
                        out[k] = row[k]
    return out


DIRS = (("A", "B"), ("B", "A"))


def label(c, s):
    return f"{c}to{s}"


def judge(plain):
    """T01..T05 from the evidence in `plain` (partial evidence gives NOT RUN where it lacks)."""
    plain = Path(plain)
    snaps = jsonl(plain / "snapshots.jsonl")
    steps = jsonl(plain / "steps.jsonl")
    res = {}

    # T01
    t01 = {}
    for c, s in DIRS:
        d = run_dir(plain, c, f"T01-{label(c, s)}")
        hw = jsonl(d / "hardware.log")
        st = hardware_status(d)
        wr = [r for r in hw if r.get("test") == "write_readback" and r.get("status") == "PASS"]
        if st == "PASS" and len(wr) == 7:
            t01[label(c, s)] = "PASS"
        else:
            t01[label(c, s)] = st if st != "PASS" else "FAIL"
    res["T01"] = dict(result=t01, evidence="write_readback 4 KiB..16 MiB, READ verify, cache leases zero")

    # T02
    matrix, hot = {}, {}
    for c, s in DIRS:
        lab = label(c, s)
        d = run_dir(plain, c, f"T02-{lab}")
        rows = [r for r in jsonl(d / "hardware.log") if r.get("test") == "read"]
        matrix[lab] = dict(status=hardware_status(d),
                           cells=[{k: r.get(k) for k in ("qps", "size", "operations", "mib_s", "p50_ms", "p95_ms",
                                                         "p99_ms", "status")} for r in rows])
        hot[lab] = [r for f in ("hot_short.jsonl", "hot_sustain.jsonl") for r in jsonl(d / f)
                    if r.get("test") == "hot_attempt"]
    sizes = [4096, 256 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20, 16 << 20]
    stable = None
    for q in (16, 8, 4, 2, 1):
        ok = all(any(x["qps"] == q and x["size"] == z and x["status"] == "PASS" for x in matrix[lab]["cells"])
                 for lab in matrix for z in sizes)
        if q == 16:
            ok &= all(hot[lab] and all(r["status"] == "PASS" for r in hot[lab]) for lab in hot)
        if ok:
            stable = q
            break
    hot16 = {}
    for lab in hot:
        attempts = hot[lab]
        cell = any(x["qps"] == 16 and x["size"] == 16 << 20 and x["status"] == "PASS" for x in matrix[lab]["cells"])
        fails = [dict(attempt=r.get("attempt"), sustain=r.get("sustain_seconds"), phase=r.get("phase"),
                      error=(r.get("error") or "")[:200]) for r in attempts if r["status"] != "PASS"]
        passes = sum(r["status"] == "PASS" for r in attempts)
        if not attempts and not cell:
            hot16[lab] = dict(result="NOT RUN")
        elif fails or not cell:
            hot16[lab] = dict(result="RAN, STABILITY NOT PASSED" if (passes or cell) else "FAIL",
                              matrix_cell="PASS" if cell else "FAIL or not reached", attempts=len(attempts),
                              passes=passes, failures=fails)
        else:
            hot16[lab] = dict(result="PASS", attempts=len(attempts), passes=passes)
    res["T02"] = dict(highest_stable_qps=stable, qp16_16mib=hot16, matrix=matrix)

    # T03 (from the T01 runs and the snapshots around them)
    t03 = {}
    for c, s in DIRS:
        lab = label(c, s)
        hw = jsonl(run_dir(plain, c, f"T01-{lab}") / "hardware.log")
        names = {r.get("test") for r in hw if r.get("status") == "PASS"}
        before = [x for x in snaps if x.get("label") == f"T01-{lab}-before"]
        after = [x for x in snaps if x.get("label") == f"T01-{lab}-after"]
        detail = dict(foreign_qp_rejected="foreign_qp_rejected" in names,
                      abrupt_client_disconnect="abrupt_client_disconnect" in names,
                      reconnect_reads=any(r.get("test") == "read" for r in hw), leases_zero="cache" in names)
        same = {}
        for host in (c, s):
            b = next((x for x in before if x.get("host") == host), None)
            e = next((x for x in after if x.get("host") == host), None)
            if b and e:
                same[host] = dict(rdma_before=counts(b.get("rdma")), rdma_after=counts(e.get("rdma")),
                                  server_fds_before=(b.get("server") or {}).get("fds"),
                                  server_fds_after=(e.get("server") or {}).get("fds"))
                same[host]["back_to_baseline"] = (same[host]["rdma_before"] == same[host]["rdma_after"] and
                                                  same[host]["server_fds_before"] == same[host]["server_fds_after"])
        detail["resources"] = same
        if not hw:
            t03[lab] = dict(result="NOT RUN", **detail)
        else:
            good = all(detail[k] for k in ("foreign_qp_rejected", "abrupt_client_disconnect", "reconnect_reads",
                                           "leases_zero")) and same and all(v["back_to_baseline"] for v in same.values())
            t03[lab] = dict(result="PASS" if good else "FAIL", **detail)
    res["T03"] = t03

    # T04
    t04 = {}
    for c, s in DIRS:
        lab = label(c, s)
        ev = jsonl(Path(plain) / c / "reports" / f"T04-{lab}.jsonl")
        meta = next((x for x in steps if x.get("step") == f"T04-{lab}" and x.get("phase") == "end"), {})
        if not ev:
            t04[lab] = dict(result="NOT RUN")
            continue
        last = ev[-1]
        pid_same = meta.get("server_pid_before") and meta.get("server_pid_before") == meta.get("server_pid_after")
        cycles = [dict(event=e["event"], cycle=e.get("cycle"), elapsed=e.get("elapsed")) for e in ev
                  if e["event"] in ("LINK_DOWN", "LINK_UP", "CYCLE_READ_OK", "PASS", "FAIL")]
        ok = last["event"] == "PASS" and bool(pid_same)
        t04[lab] = dict(result="PASS" if ok else "FAIL", final=last, server_pid_unchanged=bool(pid_same),
                        instance_id=next((e.get("instance_id") for e in ev if e["event"] == "baseline"), None),
                        timeline=cycles, method="ip link down/up of the client's test ENI (Ethernet/RXE equivalent)")
    res["T04"] = t04

    # T05
    soak = next((x for x in steps if x.get("step") == "T05" and x.get("phase") == "start"), None)
    if not soak:
        res["T05"] = dict(result="NOT RUN")
    else:
        lab = soak["direction"]
        d = run_dir(plain, lab[0], "T05-" + lab)
        hw = jsonl(d / "hardware.log")
        end = next((x for x in steps if x.get("step") == "T05" and x.get("phase") == "end"), None)
        soak_row = next((r for r in hw if r.get("test") == "soak"), None)
        writes = next((r for r in hw if r.get("test") == "soak_writes"), None)
        samples = jsonl(Path(plain) / lab[0] / "xusb4logs" / "sampler-client.jsonl")
        probe_errors = sum(1 for x in samples if "probe_error" in x)
        lat = [max(x["probe_ms"]) for x in samples if x.get("probe_ms")]
        fds = [x["process"]["fds"] for x in samples if x.get("process")]
        hours = ((end or {}).get("unix_time", time.time()) - soak["unix_time"]) / 3600
        st = hardware_status(d)
        result = ("RUNNING" if not end else "PASS" if st == "PASS" and soak_row else "FAIL")
        res["T05"] = dict(result=result, direction=lab, qps=soak.get("qps"), planned_hours=soak.get("hours"),
                          actual_hours=round(hours, 2), soak=soak_row, soak_writes=writes,
                          samples=len(samples), probe_errors=probe_errors,
                          probe_max_ms=dict(first=lat[0] if lat else None, last=lat[-1] if lat else None,
                                            worst=max(lat) if lat else None),
                          client_fds=dict(first=fds[0] if fds else None, last=fds[-1] if fds else None),
                          end=end)
    return res


# The run ------------------------------------------------------------------------------------------

class Chain:
    def __init__(self, a, inbox):
        self.a = a
        self.inbox = Path(inbox)
        state = self.inbox / "state.json"
        self.watch = state.exists()
        self.st = json.loads(state.read_text()) if self.watch else {"chain": a.run_id, "instances": {}, "enis": []}
        self.chain = self.st["chain"]
        self.name = f"rp-xusb4-{self.chain}"
        self.dir = Path("aws_runs") / a.run_id          # public: state and sealed evidence only
        self.dir.mkdir(parents=True, exist_ok=True)
        self.key_file = self.dir / "ssh_key"
        self.plain = Path(a.plain or os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "xusb4", self.chain))
        self.plain.mkdir(parents=True, exist_ok=True)
        if self.watch:
            shutil.copy(self.inbox / "ssh_key", self.key_file)
            os.chmod(self.key_file, 0o600)
            if (self.inbox / "plain").is_dir():
                shutil.copytree(self.inbox / "plain", self.plain, dirs_exist_ok=True)
        self.reply_pub = self.inbox / "reply.pub.pem"
        self.lock = threading.Lock()

    # Bookkeeping.

    def save(self):
        (self.dir / "state.json").write_text(json.dumps(self.st, indent=1))

    def step(self, step, phase, **fields):
        row = dict(step=step, phase=phase, unix_time=time.time(),
                   utc=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), **fields)
        with self.lock:
            with open(self.plain / "steps.jsonl", "a") as f:
                f.write(json.dumps(row, sort_keys=True) + "\n")
        log(f"{step} {phase}" + (f" (exit {fields['exit']})" if "exit" in fields else ""))

    def aws(self, *args, **kw):
        return aws(self.a.region, *args, **kw)

    def ssh_base(self, host):
        ip = self.st["instances"][host]["public_ip"]
        return ["ssh", "-i", str(self.key_file), "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
                "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=30", f"ubuntu@{ip}"]

    def ssh(self, host, cmd, timeout=900, check=True, stdin=None):
        r = subprocess.run(self.ssh_base(host) + [cmd], capture_output=True, text=stdin is None, timeout=timeout,
                           stdin=stdin if stdin is not None else subprocess.DEVNULL)
        if not isinstance(r.stdout, str):
            r.stdout, r.stderr = r.stdout.decode(errors="replace"), r.stderr.decode(errors="replace")
        if check and r.returncode != 0:
            raise RuntimeError(f"{host}: exit {r.returncode}: {(r.stderr or r.stdout).strip()[-300:]}")
        return r

    def put(self, host, src, dest):
        with open(src, "rb") as f:
            self.ssh(host, f"cat > {shlex.quote(dest)}", stdin=f, timeout=1200)

    def parallel(self, fn, hosts=HOSTS):
        errors = {}

        def one(h):
            try:
                fn(h)
            except Exception as e:
                errors[h] = e
        ts = [threading.Thread(target=one, args=(h,)) for h in hosts]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        if errors:
            raise RuntimeError("; ".join(f"{h}: {e}" for h, e in errors.items()))

    def my_ip(self):
        with urllib.request.urlopen("https://checkip.amazonaws.com", timeout=10) as r:
            return r.read().decode().strip()

    def allow_me(self):
        r = self.aws("ec2", "authorize-security-group-ingress", "--group-id", self.st["sg"], "--protocol", "tcp",
                     "--port", "22", "--cidr", f"{self.my_ip()}/32", check=False, parse=False)
        if r.returncode != 0 and "Duplicate" not in r.stderr:
            raise RuntimeError(r.stderr.strip()[:300])

    # Creation.

    def up(self):
        a = self.a
        worst, per_hour = ceiling(a.region, a.type, a.max_hours)
        if worst > a.budget_usd:
            raise RuntimeError(f"at most ${worst:.2f} in {a.max_hours} h is over the budget ${a.budget_usd}")
        log(f"${per_hour:.4f}/h for the two; at most ${worst:.2f} ({a.max_hours} h self-delete)")
        ami = self.aws("ssm", "get-parameters", "--names", UBUNTU_SSM)["Parameters"][0]["Value"]
        zone = zones_offering(a.region, a.type)[0]
        vpc = self.aws("ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"][0]
        mgmt = self.aws("ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc['VpcId']}",
                        f"Name=availability-zone,Values={zone}", "Name=default-for-az,Values=true")["Subnets"][0]["SubnetId"]
        k = self.aws("ec2", "create-key-pair", "--key-name", self.name, "--key-type", "ed25519")
        self.st["key"] = self.name
        self.key_file.write_text(k["KeyMaterial"])
        os.chmod(self.key_file, 0o600)
        self.save()
        sg = self.aws("ec2", "create-security-group", "--group-name", self.name, "--description", "eXiom USB4 dual host",
                      "--vpc-id", vpc["VpcId"])["GroupId"]
        self.st["sg"] = sg
        self.save()
        self.allow_me()
        self.aws("ec2", "authorize-security-group-ingress", "--group-id", sg, "--protocol", "-1", "--source-group", sg)
        cidr = free_cidr(a.region, vpc)
        subnet = self.aws("ec2", "create-subnet", "--vpc-id", vpc["VpcId"], "--cidr-block", cidr, "--availability-zone",
                          zone, "--tag-specifications", json.dumps([{"ResourceType": "subnet", "Tags": [
                              {"Key": "Name", "Value": self.name}]}]))["Subnet"]["SubnetId"]
        self.st["subnet"] = dict(id=subnet, cidr=cidr)
        self.save()
        minutes = int(a.max_hours * 60)
        self.st["terminates_at"] = time.time() + minutes * 60
        for host in HOSTS:
            r = self.aws("ec2", "run-instances", "--image-id", ami, "--instance-type", a.type, "--count", "1",
                         "--key-name", self.name, "--subnet-id", mgmt, "--security-group-ids", sg,
                         "--associate-public-ip-address", "--instance-initiated-shutdown-behavior", "terminate",
                         "--user-data", f"#!/bin/bash\nshutdown -h +{minutes}\n",
                         "--block-device-mappings", json.dumps([{"DeviceName": "/dev/sda1", "Ebs": {
                             "VolumeSize": DISK_GIB, "VolumeType": "gp3", "DeleteOnTermination": True}}]),
                         "--tag-specifications", json.dumps([{"ResourceType": "instance", "Tags": [
                             {"Key": "Name", "Value": f"{self.name}-{host}"}]}]))
            self.st["instances"][host] = dict(id=r["Instances"][0]["InstanceId"], type=a.type)
            self.save()
            log(f"{host}: {self.st['instances'][host]['id']} ({a.type}), terminates itself in {minutes} min")
        ids = [v["id"] for v in self.st["instances"].values()]
        self.aws("ec2", "wait", "instance-running", "--instance-ids", *ids, parse=False)
        for index, host in enumerate(HOSTS):
            e = self.aws("ec2", "create-network-interface", "--subnet-id", subnet, "--groups", sg,
                         "--tag-specifications", json.dumps([{"ResourceType": "network-interface", "Tags": [
                             {"Key": "Name", "Value": self.name}]}]))["NetworkInterface"]
            self.st["enis"].append(dict(host=host, id=e["NetworkInterfaceId"], mac=e["MacAddress"], ip=e["PrivateIpAddress"]))
            self.save()
            att = self.aws("ec2", "attach-network-interface", "--network-interface-id", e["NetworkInterfaceId"],
                           "--instance-id", self.st["instances"][host]["id"], "--device-index", "1")
            self.aws("ec2", "modify-network-interface-attribute", "--network-interface-id", e["NetworkInterfaceId"],
                     "--attachment", f"AttachmentId={att['AttachmentId']},DeleteOnTermination=true", parse=False)
        for host, v in self.st["instances"].items():
            inst = self.aws("ec2", "describe-instances", "--instance-ids", v["id"])["Reservations"][0]["Instances"][0]
            v["public_ip"] = inst.get("PublicIpAddress")
            v["private_ip"] = inst["PrivateIpAddress"]
        self.save()

        def wait_ssh(h):
            for _ in range(60):
                try:
                    if self.ssh(h, "cloud-init status --wait >/dev/null 2>&1; true", timeout=600, check=False).returncode == 0:
                        return
                except subprocess.TimeoutExpired:
                    pass
                time.sleep(10)
            raise RuntimeError("no SSH after 10 min")
        self.parallel(wait_ssh)
        log("both hosts answer SSH")

    def test_ip(self, host):
        return next(e["ip"] for e in self.st["enis"] if e["host"] == host)

    def peer(self, host):
        return "B" if host == "A" else "A"

    def pkg(self):
        return "$(ls -d ~/pkg/*/extensions/exiom_usb4 | head -1)"

    # Set-up.

    def iface_cmd(self, host, mtu=1500):
        e = next(x for x in self.st["enis"] if x["host"] == host)
        prefix = ipaddress.ip_network(self.st["subnet"]["cidr"]).prefixlen
        return (f"for d in $(ls /sys/class/net); do [ \"$(cat /sys/class/net/$d/address)\" = \"{e['mac']}\" ] && IF=$d; done; "
                f"[ \"$IF\" = {NET} ] || {{ sudo ip link set $IF down; sudo ip link set $IF name {NET}; }}; "
                f"sudo ip link set {NET} mtu {mtu} up; sudo ip addr flush dev {NET}; "
                f"sudo ip addr add {e['ip']}/{prefix} dev {NET}; sudo sysctl -qw net.ipv6.conf.{NET}.disable_ipv6=1; ")

    def setup(self, host):
        zip_path = next(self.inbox.glob("*.zip"))
        self.ssh(host, "mkdir -p ~/pkg ~/harness ~/reports ~/xusb4logs")
        self.put(host, zip_path, f"/home/ubuntu/{zip_path.name}")
        for f in HARNESS.glob("*.py"):
            self.put(host, f, f"/home/ubuntu/harness/{f.name}")
        self.ssh(host, "for i in $(seq 60); do [ $(ls /sys/class/net | wc -l) -ge 3 ] && break; sleep 2; done", timeout=180)
        self.ssh(host, self.iface_cmd(host), timeout=120)
        r = self.ssh(host, APT + "apt_install unzip build-essential pkg-config libibverbs-dev librdmacm-dev rdma-core "
                     "ibverbs-utils iproute2 ethtool python3 python3-openpyxl linux-modules-extra-$(uname -r); "
                     f"cd ~/pkg && unzip -q -o ../{shlex.quote(zip_path.name)} && sha256sum ../{shlex.quote(zip_path.name)} && "
                     "sudo modprobe rdma_rxe && sudo modprobe rdma_ucm && "
                     f"(rdma link show | grep -q ' {DEV}/' || sudo rdma link add {DEV} type rxe netdev {NET}) && "
                     "rdma link show && echo setup-ok", timeout=2400)
        if "setup-ok" not in r.stdout:
            raise RuntimeError(f"set-up did not finish: {r.stdout[-300:]}")
        self.st["instances"][host]["package_sha256"] = r.stdout.split()[0] if r.stdout.split() else None
        log(f"{host}: set up")

    def software_check(self, host):
        """The manual's first step: install.sh (simulation: unit tests, simulation matrix, native build)."""
        r = self.ssh(host, f"cd {self.pkg()} && sudo ./install.sh --output ~/reports/prep-software > /dev/null 2>&1; echo $?",
                     timeout=1800, check=False)
        self.step(f"prep-software-{host}", "end", exit=int((r.stdout.strip() or "1").split()[-1]))

    def preflight(self, host):
        p = self.peer(host)
        cmd = (f"cd {self.pkg()} && sudo python3 -c 'from usb4_pool import check; "
               f"check(\"{NET}\", \"{DEV}\", \"{self.test_ip(host)}\", \"{self.test_ip(p)}\", \"dual\"); print(\"preflight-ok\")'")
        r = self.ssh(host, cmd, check=False)
        self.step(f"preflight-{host}", "end", exit=r.returncode, detail=(r.stdout + r.stderr).strip()[-300:])
        return r.returncode == 0

    def survey(self, label="survey"):
        out = {}
        for host in HOSTS:
            r = self.ssh(host, "cat /etc/os-release | grep -E '^(PRETTY_NAME|VERSION_ID)='; uname -r; nproc; free -m | head -2; "
                         f"ip -br addr; ip -d link show {NET} | head -3; ethtool -i {NET} | head -3; rdma link show; "
                         f"ibv_devinfo -v -d {DEV} | grep -E 'state|active_mtu|max_mtu|GID' | head -12; "
                         f"ulimit -l; sha256sum ~/*.zip", check=False)
            out[host] = dict(instance=self.st["instances"][host], test_ip=self.test_ip(host), text=r.stdout)
        r = self.ssh("A", f"ping -c 20 -i 0.2 -q -I {NET} {self.test_ip('B')} | tail -1", check=False)
        out["rtt_A_to_B"] = r.stdout.strip()
        out["subnet"] = self.st["subnet"]
        (self.plain / f"{label}.json").write_text(json.dumps(out, indent=1))

    def set_mtu(self, mtu):
        for host in HOSTS:
            self.ssh(host, f"sudo ip link set {NET} mtu {mtu}")
        time.sleep(3)
        ok = True
        for host in HOSTS:
            size = mtu - 28
            r = self.ssh(host, f"ping -c 3 -M do -s {size} -I {NET} {self.test_ip(self.peer(host))} | tail -2", check=False)
            ok &= r.returncode == 0
        mtus = {h: self.ssh(h, f"ibv_devinfo -d {DEV} | grep -E 'active_mtu'", check=False).stdout.strip() for h in HOSTS}
        self.step("mtu", "end", mtu=mtu, path_ok=ok, rxe=mtus)
        if not ok:
            for host in HOSTS:
                self.ssh(host, f"sudo ip link set {NET} mtu 1500")
            self.step("mtu", "end", mtu=1500, note=f"{mtu} not carried end to end: back to 1500")
        return ok

    # The fixture server (systemd units, so they outlive any SSH session).

    def serve(self, host, tag):
        unit = f"xusb4-serve-{tag}"
        p = self.peer(host)
        cmd = (f"X={self.pkg()}; F=$(sudo mktemp -d /var/tmp/xusb4-fixture.XXXXXX); "
               f"sudo systemd-run --unit {unit} --property=LimitMEMLOCK=infinity --working-directory=$X "
               f"/usr/bin/python3 -u native_endpoint.py serve --mode dual --net {NET} --dev {DEV} "
               f"--local {self.test_ip(host)} --peer {self.test_ip(p)} --port {PORT} --root $F --fixture-writes "
               f"--cache-mib {CACHE_MIB} --prefetch-depth {PREFETCH} >/dev/null 2>&1; "
               f"for i in $(seq 100); do sudo journalctl -u {unit} -o cat | grep -qx ready && break; sleep 0.2; done; "
               f"sudo journalctl -u {unit} -o cat | grep -qx ready && systemctl show -p MainPID --value {unit}")
        r = self.ssh(host, cmd, check=False)
        pid = r.stdout.strip().split()[-1] if r.stdout.strip() else ""
        if not pid.isdigit():
            self.ssh(host, f"sudo journalctl -u {unit} -o cat > ~/xusb4logs/server-{tag}.log; "
                     f"sudo systemctl stop {unit}; sudo systemctl reset-failed {unit}", check=False)
            raise RuntimeError(f"{host}: fixture server {tag} did not become ready")
        return unit, int(pid)

    def unserve(self, host, unit, tag):
        self.ssh(host, f"sudo systemctl stop {unit}; sudo journalctl -u {unit} -o cat > ~/xusb4logs/server-{tag}.log; "
                 f"sudo systemctl reset-failed {unit} 2>/dev/null; true", check=False)

    def server_pid(self, host, unit):
        r = self.ssh(host, f"systemctl show -p MainPID --value {unit}", check=False)
        return int(r.stdout.strip() or 0)

    def snapshot(self, tag, server_host=None, unit=None):
        for host in HOSTS:
            row = dict(label=tag, host=host, unix_time=time.time())
            r = self.ssh(host, "rdma -j resource show", check=False)
            try:
                row["rdma"] = json.loads(r.stdout)
            except ValueError:
                row["rdma"] = r.stdout.strip()[:300]
            if host == server_host and unit:
                pid = self.server_pid(host, unit)
                r = self.ssh(host, f"sudo ls /proc/{pid}/fd | wc -l; grep -E 'Threads|VmRSS' /proc/{pid}/status", check=False)
                lines = r.stdout.split("\n")
                row["server"] = dict(pid=pid, fds=int(lines[0]) if lines and lines[0].strip().isdigit() else None,
                                     status=" ".join(lines[1:]).split())
            else:
                # The client asks the server for its status (leases, instance ID).
                p = self.peer(host)
                if server_host == p:
                    r = self.ssh(host, f"cd {self.pkg()} && sudo python3 native_endpoint.py status --mode dual "
                                 f"--net {NET} --dev {DEV} --local {self.test_ip(host)} --peer {self.test_ip(p)} --port {PORT}",
                                 check=False, timeout=120)
                    try:
                        row["server_status"] = ast.literal_eval(r.stdout.strip().splitlines()[-1])
                    except Exception:
                        row["server_status"] = (r.stdout + r.stderr).strip()[-300:]
            with self.lock:
                with open(self.plain / "snapshots.jsonl", "a") as f:
                    f.write(json.dumps(row, sort_keys=True, default=str) + "\n")

    def client(self, c, cmd, timeout):
        """A command in the package directory on the client host, as root, memlock unlimited."""
        full = (f"cd {self.pkg()} && sudo bash -c {shlex.quote('ulimit -l unlimited; ' + cmd)}")
        r = self.ssh(c, full, timeout=timeout, check=False)
        return r.returncode

    def opts(self, c):
        s = self.peer(c)
        return (f"--mode dual --local {self.test_ip(c)} --peer {self.test_ip(s)} --net {NET} --dev {DEV} "
                f"--port {PORT}")

    # T01..T04.

    def t01(self, c, s):
        lab = label(c, s)
        unit, pid = self.serve(s, f"T01-{lab}")
        self.snapshot(f"T01-{lab}-before", s, unit)
        self.step(f"T01-{lab}", "start", server_pid=pid)
        code = self.client(c, f"./install.sh {self.opts(c)} --buffers {BUFFERS} --qps 1 "
                              f"--output /home/ubuntu/reports/T01-{lab} > /dev/null 2>&1", timeout=3600)
        self.snapshot(f"T01-{lab}-after", s, unit)
        self.step(f"T01-{lab}", "end", exit=code, server_pid_after=self.server_pid(s, unit))
        self.unserve(s, unit, f"T01-{lab}")

    def t02(self, c, s):
        lab = label(c, s)
        unit, pid = self.serve(s, f"T02-{lab}")
        self.snapshot(f"T02-{lab}-before", s, unit)
        self.step(f"T02-{lab}", "start", server_pid=pid)
        out = f"/home/ubuntu/reports/T02-{lab}"
        code = self.client(c, f"./install.sh {self.opts(c)} --buffers {BUFFERS} --output {out} > /dev/null 2>&1",
                           timeout=4 * 3600)
        self.step(f"T02-{lab}", "matrix", exit=code)
        hot = f"env PYTHONPATH=$PWD python3 -u /home/ubuntu/harness/hot_repeat.py {self.opts(c).replace('--mode dual ', '')}"
        code1 = self.client(c, f"mkdir -p {out}; {hot} --repeats 5 > {out}/hot_short.jsonl 2> {out}/hot_short.err",
                            timeout=3600)
        self.step(f"T02-{lab}", "hot-short", exit=code1)
        code2 = self.client(c, f"{hot} --repeats 3 --sustain-seconds 60 > {out}/hot_sustain.jsonl 2> {out}/hot_sustain.err",
                            timeout=3600)
        self.step(f"T02-{lab}", "hot-sustain", exit=code2)
        self.snapshot(f"T02-{lab}-after", s, unit)
        self.step(f"T02-{lab}", "end", server_pid_after=self.server_pid(s, unit))
        self.unserve(s, unit, f"T02-{lab}")

    def t04(self, c, s):
        lab = label(c, s)
        unit, pid = self.serve(s, f"T04-{lab}")
        self.snapshot(f"T04-{lab}-before", s, unit)
        self.step(f"T04-{lab}", "start", server_pid=pid)
        code = self.client(c, f"env PYTHONPATH=$PWD timeout 5m python3 -u /home/ubuntu/harness/burst_dual.py "
                              f"--local {self.test_ip(c)} --peer {self.test_ip(s)} --net {NET} --dev {DEV} --port {PORT} "
                              f"--output /home/ubuntu/reports/T04-{lab}.jsonl > /home/ubuntu/reports/T04-{lab}.out 2>&1",
                           timeout=900)
        # The link is up again whatever happened (the harness leaves it up; this makes sure).
        self.ssh(c, f"sudo ip link set {NET} up", check=False)
        after = self.server_pid(s, unit)
        self.snapshot(f"T04-{lab}-after", s, unit)
        self.step(f"T04-{lab}", "end", exit=code, server_pid_before=pid, server_pid_after=after)
        self.unserve(s, unit, f"T04-{lab}")

    def guard(self, name, fn, *args):
        """A test that raises (its server did not start, an SSH timeout) is recorded and the next one runs."""
        try:
            return fn(*args)
        except Exception as e:
            self.step(name, "error", error=f"{type(e).__name__}: {str(e)[:300]}")
            for host in HOSTS:   # No fixture server of a broken test is left running.
                self.ssh(host, "for u in $(systemctl list-units --plain --no-legend 'xusb4-serve-*' | awk '{print $1}'); "
                         "do sudo systemctl stop $u; done; true", check=False)
            return None

    # T05.

    def start_soak(self):
        self.collect()
        verdict = judge(self.plain)
        q = verdict["T02"]["highest_stable_qps"]
        if not q:
            self.step("T05", "skipped", note="no QP level was stable in T02 (both directions)")
            return False
        c, s = "A", "B"
        lab = label(c, s)
        unit, pid = self.serve(s, "soak")
        self.st["soak"] = dict(server_unit=unit, server_pid=pid, direction=lab, qps=q, hours=self.a.soak_hours)
        self.save()
        out = f"/home/ubuntu/reports/T05-{lab}"
        # The exit code to a file: a transient unit that ends is gone, its status with it.
        inner = (f"/bin/bash $X/install.sh {self.opts(c)} --buffers {BUFFERS} --qps {q} --soak-hours {self.a.soak_hours} "
                 f"--output {out}; echo $? > /home/ubuntu/xusb4logs/soak.exit")
        soak = (f"X={self.pkg()}; rm -f ~/xusb4logs/soak.exit; sudo systemd-run --unit xusb4-soak "
                f"--property=LimitMEMLOCK=infinity --working-directory=$X --setenv=X=$X /bin/bash -c {shlex.quote(inner)} "
                f">/dev/null 2>&1; echo started")
        self.ssh(c, soak)
        self.step("T05", "start", direction=lab, qps=q, hours=self.a.soak_hours, server_pid=pid)
        hours = self.a.soak_hours + 2
        sampler = ("sudo systemd-run --unit {u} --working-directory={x} --on-active=600 "
                   "/usr/bin/python3 -u /home/ubuntu/harness/sampler.py --unit {target} --every 300 --hours {h} "
                   "--output /home/ubuntu/xusb4logs/{f} {extra}")
        x = self.ssh(c, f"echo {self.pkg()}").stdout.strip()
        self.ssh(c, sampler.format(u="xusb4-sampler", x=x, target="xusb4-soak", h=hours, f="sampler-client.jsonl",
                                   extra=f"--probe {self.opts(c).replace('--mode dual ', '')}") + " >/dev/null 2>&1")
        xs = self.ssh(s, f"echo {self.pkg()}").stdout.strip()
        self.ssh(s, sampler.format(u="xusb4-sampler", x=xs, target=unit, h=hours, f="sampler-server.jsonl", extra="")
                 .replace("--on-active=600 ", "") + " >/dev/null 2>&1")
        return True

    def soak_state(self):
        """running / done / none."""
        if "soak" not in self.st:
            return "none"
        r = self.ssh("A", "cat ~/xusb4logs/soak.exit 2>/dev/null || systemctl is-active xusb4-soak", check=False)
        state = r.stdout.strip()
        if state in ("active", "activating"):
            return "running"
        return "done"   # The exit file, or the unit gone without one (killed: judged from the evidence).

    def finish_soak(self):
        soak = self.st["soak"]
        s = soak["direction"][-1]
        pid_after = self.server_pid(s, soak["server_unit"])
        r = self.ssh("A", "cat ~/xusb4logs/soak.exit 2>/dev/null", check=False)
        self.ssh("A", "sudo journalctl -u xusb4-soak -o cat > ~/xusb4logs/soak-client.log; "
                 "sudo systemctl stop xusb4-sampler; sudo systemctl reset-failed xusb4-soak xusb4-sampler 2>/dev/null; true",
                 check=False)
        self.ssh(s, "sudo systemctl stop xusb4-sampler; true", check=False)
        self.snapshot("T05-after", s, soak["server_unit"])
        self.unserve(s, soak["server_unit"], "soak")
        code = r.stdout.strip()
        self.step("T05", "end", exit=int(code) if code.lstrip("-").isdigit() else None, server_pid_before=soak["server_pid"],
                  server_pid_after=pid_after)
        self.st["soak"]["finished"] = True
        self.save()

    # Evidence out.

    def collect(self):
        for host in HOSTS:
            d = self.plain / host
            d.mkdir(exist_ok=True)
            r = subprocess.run(self.ssh_base(host) + ["sudo tar czf - -C /home/ubuntu reports xusb4logs 2>/dev/null"],
                               capture_output=True, timeout=600)
            if r.returncode == 0 and r.stdout:
                with tempfile.NamedTemporaryFile(suffix=".tgz") as t:
                    t.write(r.stdout)
                    t.flush()
                    subprocess.run(["tar", "xzf", t.name, "-C", str(d)], check=False)
        (self.plain / "summary.json").write_text(json.dumps(judge(self.plain), indent=1, default=str))
        shutil.copy(self.dir / "state.json", self.plain / "state.json") if (self.dir / "state.json").exists() else None

    def publish(self):
        """The evidence, sealed for the owner (with the SSH key: the owner can always take the hosts
        over), to branch aws-results/<chain>."""
        if not self.reply_pub.exists():
            return
        sealed = Path(tempfile.mkdtemp()) / self.chain
        sealed.mkdir(parents=True)
        with tempfile.TemporaryDirectory() as td:
            box = Path(td) / "evidence"
            shutil.copytree(self.plain, box / "plain")
            shutil.copy(self.key_file, box / "ssh_key")
            apb.seal_as(box, "evidence", self.reply_pub, sealed / "evidence")
        (sealed / "state.json").write_text(json.dumps(self.st, indent=1))
        steps = [json.loads(x) for x in (self.plain / "steps.jsonl").read_text().splitlines()] \
            if (self.plain / "steps.jsonl").exists() else []
        (sealed / "progress.txt").write_text("".join(f"{x['utc']} {x['step']} {x['phase']}"
                                                     f"{' exit ' + str(x['exit']) if 'exit' in x else ''}\n" for x in steps))
        subprocess.run(["bash", str(Path(__file__).resolve().parent / "aws_push_reports.sh"), self.chain, str(sealed)],
                       timeout=300, check=False)
        shutil.rmtree(sealed.parent, ignore_errors=True)

    def progress(self):
        try:
            self.collect()
        except Exception as e:
            log(f"collect: {type(e).__name__}")
        try:
            self.publish()
        except Exception as e:
            log(f"publish: {type(e).__name__}")

    # Hand-over to the next job of the chain.

    def handover(self):
        repo = os.environ["GITHUB_REPOSITORY"]
        remote = github_remote()
        title = f"xusb4 watch:{self.chain}"
        t0 = time.time()
        subprocess.run(["gh", "workflow", "run", "aws-test.yml", "--repo", repo, "--ref", self.a.ref,
                        "-f", "mode=exiom_usb4", "-f", f"xusb4=watch:{self.chain}", "-f", f"region={self.a.region}",
                        "-f", f"type={self.a.type}", "-f", f"max_hours={self.a.max_hours}",
                        "-f", f"budget_usd={self.a.budget_usd}"], check=True, timeout=120)
        run_id = None
        for _ in range(60):
            out = subprocess.run(["gh", "run", "list", "--repo", repo, "--workflow", "aws-test.yml", "--limit", "20",
                                  "--json", "databaseId,displayTitle,createdAt"], capture_output=True, text=True).stdout
            for r in json.loads(out or "[]"):
                created = datetime.datetime.fromisoformat(r["createdAt"].replace("Z", "+00:00")).timestamp()
                if r["displayTitle"] == title and created >= t0 - 60 and str(r["databaseId"]) != self.a.run_id.removeprefix("gh-"):
                    run_id = r["databaseId"]
            if run_id:
                break
            time.sleep(10)
        if not run_id:
            raise RuntimeError("the next job did not appear")
        log(f"next job gh-{run_id}")
        key_branch = f"aws-private-key/gh-{run_id}"
        deadline = time.time() + 40 * 60
        while subprocess.run(["git", "ls-remote", "--exit-code", remote, f"refs/heads/{key_branch}"],
                             capture_output=True).returncode != 0:
            if time.time() > deadline:
                raise RuntimeError("the next job published no key in 40 min")
            time.sleep(15)
        with tempfile.TemporaryDirectory() as td:
            kd = Path(td) / "k"
            subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", key_branch, remote, str(kd)], check=True)
            box = Path(td) / "handover"
            box.mkdir()
            self.collect()
            self.st["handed_from"] = self.a.run_id
            (box / "state.json").write_text(json.dumps(self.st, indent=1))
            shutil.copy(self.key_file, box / "ssh_key")
            shutil.copy(self.reply_pub, box / "reply.pub.pem")
            shutil.copytree(self.plain, box / "plain")
            out = Path(td) / "out"
            out.mkdir()
            apb.seal_as(box, "handover", next(kd.glob("public.pem")), out / "bundle")
            subprocess.run(["git", "init", "-q"], cwd=out, check=True)
            subprocess.run(["git", "checkout", "-q", "-b", f"aws-private/gh-{run_id}"], cwd=out, check=True)
            subprocess.run(["git", "add", "-A"], cwd=out, check=True)
            subprocess.run(["git", "-c", "user.name=github-actions", "-c",
                            "user.email=41898282+github-actions[bot]@users.noreply.github.com", "commit", "-qm",
                            f"hand-over of {self.chain}"], cwd=out, check=True)
            subprocess.run(["git", "push", "-q", "-f", remote, f"aws-private/gh-{run_id}"], cwd=out, check=True)
        (self.dir / "handed_over").write_text(f"gh-{run_id}\n")
        log(f"hosts handed over to gh-{run_id}")

    # The job.

    def go(self):
        a = self.a
        t0 = time.time()
        stop_at = t0 + a.job_minutes * 60
        if not self.watch:
            self.step("prep", "start", chain=self.chain)
            self.up()
            self.parallel(self.setup)
            self.save()
            self.parallel(self.software_check)
            ok = all(self.preflight(h) for h in HOSTS)
            self.survey("survey")
            self.step("prep", "end", preflight=ok)
            self.progress()
            if not ok:
                raise RuntimeError("preflight failed: see the evidence")
            for test in (self.t01, "mtu", self.t02, self.t04):
                if test == "mtu":
                    self.guard("mtu", lambda: self.set_mtu(9001))
                    self.guard("survey-mtu", lambda: self.survey("survey-mtu"))
                    continue
                for c, s in DIRS:
                    self.guard(f"{test.__name__.upper()}-{label(c, s)}", test, c, s)
                    self.progress()
            self.guard("T05", self.start_soak)
            self.progress()
        else:
            self.allow_me()
            self.step("watch", "start", job=a.run_id)
        last = time.time()
        while True:
            state = self.soak_state()
            if state != "running":
                if state == "done" and not self.st["soak"].get("finished"):
                    self.finish_soak()
                self.progress()
                self.step("chain", "end", verdict={k: v.get("result", v.get("highest_stable_qps")) if isinstance(v, dict)
                                                   else v for k, v in judge(self.plain).items()})
                self.progress()
                return 0
            if time.time() - last >= a.progress_every:
                last = time.time()
                self.progress()
            if time.time() > stop_at:
                self.progress()
                self.handover()
                return 0
            time.sleep(30)

    # Deletion.

    def find(self):
        inst = self.aws("ec2", "describe-instances", "--filters", f"Name=tag:Name,Values={self.name}-*",
                        "Name=instance-state-name,Values=pending,running,stopping,stopped")
        self.st["instances"] = {}
        for res in inst.get("Reservations", []):
            for i in res["Instances"]:
                host = next((t["Value"] for t in i.get("Tags", []) if t["Key"] == "Name"), i["InstanceId"])
                self.st["instances"][host] = dict(id=i["InstanceId"])
        self.st["enis"] = [dict(id=e["NetworkInterfaceId"]) for e in self.aws(
            "ec2", "describe-network-interfaces", "--filters", f"Name=tag:Name,Values={self.name}")["NetworkInterfaces"]]
        sn = self.aws("ec2", "describe-subnets", "--filters", f"Name=tag:Name,Values={self.name}")["Subnets"]
        if sn:
            self.st["subnet"] = dict(id=sn[0]["SubnetId"])
        sg = self.aws("ec2", "describe-security-groups", "--filters", f"Name=group-name,Values={self.name}")["SecurityGroups"]
        if sg:
            self.st["sg"] = sg[0]["GroupId"]
        if self.aws("ec2", "describe-key-pairs", "--key-names", self.name, check=False, parse=False).returncode == 0:
            self.st["key"] = self.name

    def down(self):
        self.find()
        st = self.st
        ids = [v["id"] for v in st["instances"].values()]
        if ids:
            self.aws("ec2", "terminate-instances", "--instance-ids", *ids, check=False, parse=False)
            self.aws("ec2", "wait", "instance-terminated", "--instance-ids", *ids, check=False, parse=False)
            log(f"terminated {' '.join(ids)}")
        for e in st.get("enis", []):
            self.aws("ec2", "delete-network-interface", "--network-interface-id", e["id"], check=False, parse=False)
        if st.get("subnet"):
            for _ in range(10):
                if self.aws("ec2", "delete-subnet", "--subnet-id", st["subnet"]["id"], check=False, parse=False).returncode == 0:
                    break
                time.sleep(15)
        if st.get("sg"):
            for _ in range(10):
                if self.aws("ec2", "delete-security-group", "--group-id", st["sg"], check=False, parse=False).returncode == 0:
                    break
                time.sleep(15)
        if st.get("key"):
            self.aws("ec2", "delete-key-pair", "--key-name", st["key"], check=False, parse=False)
        log(f"everything of {self.name} deleted")


# The job's inbox: a key pair, the public half out, the sealed bundle in ------------------------------

def github_remote():
    """This repository with the job's token (REMOTE_URL: another remote, a bare repository in tests)."""
    if os.environ.get("REMOTE_URL"):
        return os.environ["REMOTE_URL"]
    return f"https://x-access-token:{os.environ['GH_TOKEN']}@github.com/{os.environ['GITHUB_REPOSITORY']}"


def receive(run_id, inbox, wait_minutes=45):
    remote = github_remote()
    kd = Path(tempfile.mkdtemp())
    apb.keygen(kd)
    with tempfile.TemporaryDirectory() as td:
        shutil.copy(kd / "public.pem", Path(td) / "public.pem")
        for args in (["init", "-q"], ["checkout", "-q", "-b", f"aws-private-key/{run_id}"], ["add", "-A"],
                     ["-c", "user.name=github-actions", "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                      "commit", "-qm", f"public key of {run_id}"], ["push", "-q", "-f", remote, f"aws-private-key/{run_id}"]):
            subprocess.run(["git", *args], cwd=td, check=True, capture_output=True)
    log(f"public key out (branch aws-private-key/{run_id}); waiting for the sealed bundle")
    deadline = time.time() + wait_minutes * 60
    branch = f"aws-private/{run_id}"
    while subprocess.run(["git", "ls-remote", "--exit-code", remote, f"refs/heads/{branch}"],
                         capture_output=True).returncode != 0:
        if time.time() > deadline:
            raise RuntimeError(f"no bundle in {wait_minutes} min")
        time.sleep(15)
    with tempfile.TemporaryDirectory() as td:
        subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", branch, remote, td], check=True)
        name = apb.unseal(Path(td) / "bundle", kd / "key.pem", Path(inbox).parent)
        if (Path(td) / "reply.pub.pem").exists():
            shutil.copy(Path(td) / "reply.pub.pem", Path(inbox).parent / name / "reply.pub.pem")
    for b in (branch, f"aws-private-key/{run_id}"):
        subprocess.run(["git", "push", "-q", remote, "--delete", b], capture_output=True)
    shutil.rmtree(kd, ignore_errors=True)
    return Path(inbox).parent / name


def owner_seal(a):
    """The owner (start of a chain): the package and the owner's public key, sealed for the job."""
    remote = a.remote or "https://github.com/RoCEPool/rocepool-fs.git"
    key_branch = f"aws-private-key/{a.run_id}"
    deadline = time.time() + a.wait_minutes * 60
    while subprocess.run(["git", "ls-remote", "--exit-code", remote, f"refs/heads/{key_branch}"],
                         capture_output=True).returncode != 0:
        if time.time() > deadline:
            raise SystemExit("no key branch")
        time.sleep(10)
    with tempfile.TemporaryDirectory() as td:
        kd = Path(td) / "k"
        subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", key_branch, remote, str(kd)], check=True)
        box = Path(td) / "start"
        box.mkdir()
        shutil.copy(a.package, box / Path(a.package).name)
        out = Path(td) / "out"
        out.mkdir()
        apb.seal_as(box, "start", kd / "public.pem", out / "bundle")
        shutil.copy(a.reply_pub, out / "reply.pub.pem")
        for args in (["init", "-q"], ["checkout", "-q", "-b", f"aws-private/{a.run_id}"], ["add", "-A"],
                     ["-c", "user.name=owner", "-c", "user.email=owner@localhost", "commit", "-qm",
                      f"bundle for {a.run_id}"], ["push", "-q", "-f", remote, f"aws-private/{a.run_id}"]):
            subprocess.run(["git", *args], cwd=out, check=True, capture_output=True)
    print(f"sealed bundle pushed for {a.run_id}")


def owner_open(a):
    remote = a.remote or "https://github.com/RoCEPool/rocepool-fs.git"
    with tempfile.TemporaryDirectory() as td:
        subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", f"aws-results/{a.chain}", remote, td], check=True)
        stem = Path(td) / a.chain / "evidence"
        into = Path(a.into)
        if into.exists():
            shutil.rmtree(into)
        apb.unseal(stem, Path(a.key), into)
        print(into / "evidence")


def parse_spec(spec):
    """--xusb4: 'start', 'start:soak=0.5' or 'watch:<chain>'."""
    kind, _, rest = spec.partition(":")
    if kind == "start":
        soak = 24.0
        for part in filter(None, rest.split(",")):
            k, _, v = part.partition("=")
            if k == "soak":
                soak = float(v)
            else:
                raise ValueError(f"unknown option {k}")
        if not 0 < soak <= 24:
            raise ValueError("soak hours 0..24")
        return dict(kind="start", soak=soak)
    if kind == "watch" and re.fullmatch(r"gh-\d+", rest):
        return dict(kind="watch", chain=rest)
    raise ValueError(f"bad --xusb4 {spec!r}")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=("probe", "job", "down", "owner-seal", "owner-open", "judge"))
    p.add_argument("--region", default="us-east-2")
    p.add_argument("--type", default="c7i.xlarge")
    p.add_argument("--run-id", default="local")
    p.add_argument("--chain")
    p.add_argument("--xusb4", default="start")
    p.add_argument("--ref", default="ami-subscribed")
    p.add_argument("--max-hours", default=28, type=float)
    p.add_argument("--budget-usd", default=30, type=float)
    p.add_argument("--job-minutes", default=270, type=float, help="when this job hands the hosts over")
    p.add_argument("--progress-every", default=150, type=int)
    p.add_argument("--plain", help="where the evidence is kept in plain (never published)")
    p.add_argument("--package")
    p.add_argument("--reply-pub")
    p.add_argument("--key")
    p.add_argument("--into")
    p.add_argument("--remote")
    p.add_argument("--wait-minutes", default=45, type=float)
    a = p.parse_args(argv)
    if a.what == "probe":
        return probe(a)
    if a.what == "owner-seal":
        return owner_seal(a)
    if a.what == "owner-open":
        return owner_open(a)
    if a.what == "judge":
        print(json.dumps(judge(a.plain), indent=1, default=str))
        return 0
    if a.what == "down":
        a.run_id = a.chain or a.run_id
        c = Chain(a, tempfile.mkdtemp())
        c.down()
        return 0
    spec = parse_spec(a.xusb4)
    a.soak_hours = spec.get("soak", 24.0)
    inbox = receive(a.run_id, Path(tempfile.mkdtemp()) / "inbox")
    c = Chain(a, inbox)
    if spec["kind"] == "watch" and c.chain != spec["chain"]:
        raise SystemExit("the hand-over is for another chain")
    try:
        return c.go()
    except Exception:
        log("the chain stops here: evidence out, hosts deleted")
        c.progress()
        (c.dir / "failed").write_text("1\n")
        raise


if __name__ == "__main__":
    sys.exit(main())
