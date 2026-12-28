#!/usr/bin/env python3
"""The smallest U55C cluster of exiom-native-fiber on AWS: emulated cards, rxe on the GPU servers.

    aws_u55c.py probe --region R                       # no cost: AMI, types, zones, ENIs, quota
    aws_u55c.py run --run-id ID --region R --exiom DIR --max-hours H --budget-usd B
    aws_u55c.py down --run-id ID --region R             # what a run left (from aws_runs/ID)

Two memory servers (i4i.large: the emulator of exiom-native-fiber's U55C card, its NVMe on the
instance store) and two GPU servers (c7i.large: a dual-port RoCE NIC as two rxe devices). Each
cable is a subnet of its own holding two network interfaces (ENIs), one of each end:

    cable 1  gpu1 port 0 -- ms1 card port 0   (primary of gpu1)
    cable 2  gpu1 port 1 -- ms2 card port 1   (backup of gpu1)
    cable 3  gpu2 port 0 -- ms2 card port 0   (primary of gpu2)
    cable 4  gpu2 port 1 -- ms1 card port 1   (backup of gpu2)

The card ports take the address of their ENIs (exiom's eni: links). Then exiom's
bench/u55c_emu/cluster_run.py runs the scenario from here over SSH (put, cross reads, flush, crash,
failover, restart from NVMe, recovery), the same as its rxe workflow does on one host.

Kept in aws_runs/ID: survey.json (each host as found: CPU, memory, disks, interfaces, kernel,
rdma devices; the RTT and NVMe sync-write time), steps.jsonl and summary.json (every operation,
phase times, rxe and card counters), each memory server's emulator output, each host's dmesg.
Every --progress-every seconds what is there goes out through --progress-hook.

Everything it creates is tagged rp-u55c-ID and deleted at the end (instances terminate themselves
after --max-hours whatever happens).
"""

import argparse
import ipaddress
import json
import os
import shlex
import subprocess
import sys
import threading
import time
import urllib.request

UBUNTU_SSM = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
TYPES = {"ms": "i4i.large", "gpu": "c7i.large"}
PRICE = {"i4i.large": 0.172, "c7i.large": 0.0892}   # on-demand USD/h, us-east-2
DISK_GIB = 30
CABLES = [  # (gpu, gpu port, memory server, card port)
    ("gpu1", 0, "ms1", 0),
    ("gpu1", 1, "ms2", 1),
    ("gpu2", 0, "ms2", 0),
    ("gpu2", 1, "ms1", 1),
]
HOSTS = ["ms1", "ms2", "gpu1", "gpu2"]
APT = ("APT='-o Acquire::Retries=5 -o Acquire::http::Timeout=30'; "
       "apt_install() { sudo apt-get $APT update -q >/dev/null; sudo apt-get $APT install -y -q \"$@\" >/dev/null && return 0; "
       "for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.sources; do [ -f \"$f\" ] && "
       "sudo sed -i -E 's#https?://[a-z0-9.-]*\\.ec2\\.archive\\.ubuntu\\.com#http://archive.ubuntu.com#g' \"$f\"; done; "
       "sleep 10; sudo apt-get $APT update -q >/dev/null; sudo apt-get $APT install -y -q \"$@\" >/dev/null; }; ")

def aws(region, *args, check=True, parse=True):
    r = subprocess.run(["aws", "--region", region, "--output", "json", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"aws {' '.join(args[:2])}: {r.stderr.strip()[:600]}")
    if not parse:
        return r
    return json.loads(r.stdout) if r.stdout.strip() else {}

def log(msg):
    print(f"[aws {time.strftime('%H:%M:%S', time.gmtime())}] {msg}", flush=True)

def ceiling(hours):
    per_hour = 2*PRICE[TYPES["ms"]] + 2*PRICE[TYPES["gpu"]]
    disk = 4*DISK_GIB*0.08/730
    return (per_hour + disk)*hours, per_hour

# Survey (no cost) ---------------------------------------------------------------------------------

def zones_with_both(region):
    zones = None
    for t in TYPES.values():
        offers = aws(region, "ec2", "describe-instance-type-offerings", "--location-type", "availability-zone",
                     "--filters", f"Name=instance-type,Values={t}")["InstanceTypeOfferings"]
        z = {o["Location"] for o in offers}
        zones = z if zones is None else zones & z
    return sorted(zones or [])

def probe(a):
    ok = True
    ami = aws(a.region, "ssm", "get-parameters", "--names", UBUNTU_SSM)["Parameters"][0]["Value"]
    log(f"Ubuntu 24.04 AMI {ami}")
    for role, t in TYPES.items():
        info = aws(a.region, "ec2", "describe-instance-types", "--instance-types", t)["InstanceTypes"][0]
        enis = info["NetworkInfo"]["MaximumNetworkInterfaces"]
        store = info.get("InstanceStorageInfo", {}).get("TotalSizeInGB", 0)
        log(f"{role}: {t}: {info['VCpuInfo']['DefaultVCpus']} vCPU, {info['MemoryInfo']['SizeInMiB'] // 1024} GiB, "
            f"{enis} ENIs (3 needed), instance store {store} GB, network {info['NetworkInfo']['NetworkPerformance']}")
        ok &= enis >= 3
        r = aws(a.region, "ec2", "run-instances", "--dry-run", "--image-id", ami, "--instance-type", t, "--count", "2",
                check=False, parse=False)
        would = "DryRunOperation" in r.stderr
        log(f"run-instances 2 x {t} (dry run): {'would succeed' if would else r.stderr.strip()[:300]}")
        ok &= would
    zones = zones_with_both(a.region)
    log(f"zones offering both: {zones}")
    ok &= bool(zones)
    q = aws(a.region, "service-quotas", "get-service-quota", "--service-code", "ec2", "--quota-code", "L-1216C47A",
            check=False).get("Quota", {}).get("Value")
    running = aws(a.region, "ec2", "describe-instances", "--filters", "Name=instance-state-name,Values=pending,running",
                  "--query", "Reservations[].Instances[].InstanceType")
    used = sum(aws(a.region, "ec2", "describe-instance-types", "--instance-types", t)["InstanceTypes"][0]["VCpuInfo"]["DefaultVCpus"]
               for t in (running or []))
    log(f"on-demand standard vCPU quota {q}, in use {used}, this run needs 8")
    ok &= q is None or q - used >= 8
    vpc = aws(a.region, "ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"]
    log(f"default VPC: {vpc[0]['VpcId'] + ' ' + vpc[0]['CidrBlock'] if vpc else 'none'}")
    ok &= bool(vpc)
    if vpc:
        free = free_cidrs(a.region, vpc[0], 4)
        log(f"free /24 blocks for the cables: {free}")
        ok &= len(free) == 4
    worst, per_hour = ceiling(a.max_hours)
    log(f"cost: ${per_hour:.3f}/h for the four, at most ${worst:.2f} in {a.max_hours} h (budget ${a.budget_usd})")
    ok &= worst <= a.budget_usd
    log("probe: " + ("everything this run needs is there" if ok else "something is missing (above)"))
    return 0 if ok else 1

def free_cidrs(region, vpc, n):
    used = [ipaddress.ip_network(s["CidrBlock"]) for s in
            aws(region, "ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc['VpcId']}")["Subnets"]]
    out = []
    for net in ipaddress.ip_network(vpc["CidrBlock"]).subnets(new_prefix=24):
        if not any(net.overlaps(u) for u in used):
            out.append(str(net))
            if len(out) == n:
                break
    return out

# Run ----------------------------------------------------------------------------------------------

class Run:
    def __init__(self, a):
        self.a = a
        self.name = f"rp-u55c-{a.run_id}"
        self.dir = os.path.abspath(os.path.join("aws_runs", a.run_id))
        os.makedirs(self.dir, exist_ok=True)
        self.key_file = os.path.join(self.dir, "ssh_key")
        self.st = {"instances": {}, "subnets": [], "enis": []}

    def save(self):
        json.dump(self.st, open(os.path.join(self.dir, "u55c_state.json"), "w"), indent=1)

    def aws(self, *args, **kw):
        return aws(self.a.region, *args, **kw)

    def tags(self, kind):
        return json.dumps([{"ResourceType": kind, "Tags": [{"Key": "Name", "Value": self.name}]}])

    def ssh_prefix(self, host):
        ip = self.st["instances"][host]["public_ip"]
        return (f"ssh -n -i {self.key_file} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
                f"-o LogLevel=ERROR -o ConnectTimeout=15 -o ServerAliveInterval=30 ubuntu@{ip}")

    def ssh(self, host, cmd, timeout=900, check=True):
        r = subprocess.run(self.ssh_prefix(host) + " " + shlex.quote(cmd), shell=True, capture_output=True,
                           text=True, timeout=timeout)
        if check and r.returncode != 0:
            raise RuntimeError(f"{host}: {cmd[:80]}: {(r.stderr or r.stdout).strip()[-600:]}")
        return r

    def parallel(self, hosts, fn):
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

    # Creation.

    def up(self):
        a = self.a
        worst, per_hour = ceiling(a.max_hours)
        if worst > a.budget_usd:
            raise RuntimeError(f"at most ${worst:.2f} in {a.max_hours} h is over the budget ${a.budget_usd}")
        log(f"${per_hour:.3f}/h for the four; at most ${worst:.2f} ({a.max_hours} h self-delete)")
        ami = self.aws("ssm", "get-parameters", "--names", UBUNTU_SSM)["Parameters"][0]["Value"]
        zone = zones_with_both(a.region)[0]
        vpc = self.aws("ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"][0]
        mgmt = [s for s in self.aws("ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc['VpcId']}",
                f"Name=availability-zone,Values={zone}", "Name=default-for-az,Values=true")["Subnets"]][0]["SubnetId"]
        log(f"zone {zone}, AMI {ami}, management subnet {mgmt}")
        k = self.aws("ec2", "create-key-pair", "--key-name", self.name, "--key-type", "ed25519")
        self.st["key"] = self.name
        self.save()
        with open(self.key_file, "w") as f:
            f.write(k["KeyMaterial"])
        os.chmod(self.key_file, 0o600)
        sg = self.aws("ec2", "create-security-group", "--group-name", self.name, "--description", "u55c cluster",
                      "--vpc-id", vpc["VpcId"])["GroupId"]
        self.st["sg"] = sg
        self.save()
        with urllib.request.urlopen("https://checkip.amazonaws.com", timeout=10) as r:
            me = r.read().decode().strip()
        self.aws("ec2", "authorize-security-group-ingress", "--group-id", sg, "--protocol", "tcp", "--port", "22",
                 "--cidr", f"{me}/32")
        self.aws("ec2", "authorize-security-group-ingress", "--group-id", sg, "--protocol", "-1",
                 "--source-group", sg)  # Everything between the hosts of the run.
        for i, cidr in enumerate(free_cidrs(a.region, vpc, 4)):
            s = self.aws("ec2", "create-subnet", "--vpc-id", vpc["VpcId"], "--cidr-block", cidr,
                         "--availability-zone", zone, "--tag-specifications", self.tags("subnet"))["Subnet"]["SubnetId"]
            self.st["subnets"].append(dict(cable=i + 1, id=s, cidr=cidr))
            self.save()
        log(f"cables: {[(s['cable'], s['cidr']) for s in self.st['subnets']]}")
        minutes = int(a.max_hours*60)
        user_data = f"#!/bin/bash\nshutdown -h +{minutes}\n"
        for host in HOSTS:
            t = TYPES["ms" if host.startswith("ms") else "gpu"]
            r = self.aws("ec2", "run-instances", "--image-id", ami, "--instance-type", t, "--count", "1",
                "--key-name", self.name, "--subnet-id", mgmt, "--security-group-ids", sg,
                "--associate-public-ip-address", "--instance-initiated-shutdown-behavior", "terminate",
                "--user-data", user_data,
                "--block-device-mappings", json.dumps([{"DeviceName": "/dev/sda1", "Ebs": {"VolumeSize": DISK_GIB,
                    "VolumeType": "gp3", "DeleteOnTermination": True}}]),
                "--tag-specifications", json.dumps([{"ResourceType": "instance", "Tags": [
                    {"Key": "Name", "Value": f"{self.name}-{host}"}]}]))
            iid = r["Instances"][0]["InstanceId"]
            self.st["instances"][host] = dict(id=iid, type=t)
            self.save()
            log(f"{host}: {iid} ({t}), terminates itself in {minutes} min")
        ids = [v["id"] for v in self.st["instances"].values()]
        self.aws("ec2", "wait", "instance-running", "--instance-ids", *ids, parse=False)
        for c, (gpu, gport, ms, cport) in enumerate(CABLES):
            subnet = self.st["subnets"][c]["id"]
            for host, index, end in ((gpu, gport + 1, "gpu"), (ms, cport + 1, "card")):
                e = self.aws("ec2", "create-network-interface", "--subnet-id", subnet, "--groups", sg,
                             "--tag-specifications", self.tags("network-interface"))["NetworkInterface"]
                self.st["enis"].append(dict(cable=c + 1, host=host, index=index, end=end, id=e["NetworkInterfaceId"],
                                            mac=e["MacAddress"], ip=e["PrivateIpAddress"]))
                self.save()
                att = self.aws("ec2", "attach-network-interface", "--network-interface-id", e["NetworkInterfaceId"],
                               "--instance-id", self.st["instances"][host]["id"], "--device-index", str(index))
                self.aws("ec2", "modify-network-interface-attribute", "--network-interface-id", e["NetworkInterfaceId"],
                         "--attachment", f"AttachmentId={att['AttachmentId']},DeleteOnTermination=true", parse=False)
        for host, v in self.st["instances"].items():
            inst = self.aws("ec2", "describe-instances", "--instance-ids", v["id"])["Reservations"][0]["Instances"][0]
            v["public_ip"] = inst.get("PublicIpAddress")
            v["private_ip"] = inst["PrivateIpAddress"]
        self.save()
        log("ENIs: " + ", ".join(f"cable {e['cable']} {e['host']}#{e['index']} {e['ip']}" for e in self.st["enis"]))
        def wait_ssh(h):
            for _ in range(60):
                try:
                    if self.ssh(h, "cloud-init status --wait >/dev/null 2>&1; true", timeout=600, check=False).returncode == 0:
                        return
                except subprocess.TimeoutExpired:
                    pass
                time.sleep(10)
            raise RuntimeError("no SSH after 10 min")
        self.parallel(HOSTS, wait_ssh)
        log("all four answer SSH")

    # Set-up.

    def iface_cmd(self, host):
        """Shell: names the data interfaces by their ENI's MAC (cable-N), up, address, MTU 1500."""
        lines = []
        for e in self.st["enis"]:
            if e["host"] != host:
                continue
            prefix = ipaddress.ip_network(self.st["subnets"][e["cable"] - 1]["cidr"]).prefixlen
            lines.append(
                f"for d in $(ls /sys/class/net); do [ \"$(cat /sys/class/net/$d/address)\" = \"{e['mac']}\" ] && IF=$d; done; "
                f"sudo ip link set $IF down; sudo ip link set $IF name c{e['cable']}; sudo ip link set c{e['cable']} mtu 1500 up; "
                f"sudo ip addr flush dev c{e['cable']}; sudo ip addr add {e['ip']}/{prefix} dev c{e['cable']}; "
                f"sudo sysctl -qw net.ipv6.conf.c{e['cable']}.disable_ipv6=1; "
                f"sudo ethtool -K c{e['cable']} tso off gso off gro off >/dev/null 2>&1; ")
        return "".join(lines)

    def setup(self, host):
        x = self.a.exiom
        # The tree of exiom-native-fiber, without its git history.
        subprocess.run(f"tar czf - -C {shlex.quote(x)} --exclude=.git . | {self.ssh_prefix(host).replace('ssh -n', 'ssh')} "
                       f"'mkdir -p exiom && tar xzf - -C exiom'", shell=True, check=True, timeout=600)
        # Wait for the ENIs to show up (hot-plugged).
        self.ssh(host, "for i in $(seq 60); do [ $(ls /sys/class/net | wc -l) -ge 4 ] && break; sleep 2; done", timeout=180)
        self.ssh(host, self.iface_cmd(host), timeout=120)
        if host.startswith("ms"):
            cmd = (APT + "apt_install python3-venv git iptables ethtool nvme-cli; "
                   # The instance store: the card's NVMe tier.
                   "d=$(lsblk -dnpo NAME,MODEL | grep -i 'Instance Storage' | head -1 | cut -d' ' -f1); "
                   "sudo mkfs.ext4 -q -F $d && sudo mkdir -p /nvme && sudo mount $d /nvme && sudo chown ubuntu /nvme; "
                   "sudo iptables -A INPUT -p udp --dport 4791 -j DROP; "
                   "python3 -m venv ~/venv && ~/venv/bin/pip install -q setuptools && "
                   "cd ~ && wget -q https://raw.githubusercontent.com/enjoy-digital/litex/master/litex_setup.py && "
                   "~/venv/bin/python litex_setup.py --clone-depth=1 init install > litex_setup.log 2>&1 && "
                   "~/venv/bin/python -c 'import migen, litex' && echo setup-ok")
        else:
            cmd = (APT + "apt_install rdma-core ibverbs-utils python3-pyverbs ethtool linux-modules-extra-$(uname -r) || "
                   "apt_install rdma-core ibverbs-utils python3-pyverbs ethtool; "
                   "sudo modprobe rdma_rxe && "
                   + "".join(f"sudo rdma link add rxe_c{e['cable']} type rxe netdev c{e['cable']}; "
                             for e in self.st["enis"] if e["host"] == host)
                   + "rdma link show; python3 -c 'import pyverbs' && echo setup-ok")
        r = self.ssh(host, cmd, timeout=1800)
        if "setup-ok" not in r.stdout:
            raise RuntimeError(f"{host}: set-up did not finish: {r.stdout[-400:]} {r.stderr[-400:]}")
        log(f"{host}: set up")

    def survey(self):
        """Each host as found, and the network and NVMe as measured (before the scenario)."""
        out = {}
        for host in HOSTS:
            r = self.ssh(host, "uname -r; nproc; lscpu | grep -E 'Model name|MHz' | head -2; free -m | head -2; "
                         "lsblk -dno NAME,SIZE,MODEL; ip -br addr; rdma link show 2>/dev/null; "
                         "ethtool -i c1 2>/dev/null | head -2; ethtool -i c2 2>/dev/null | head -2", check=False)
            out[host] = dict(text=r.stdout)
        for e in self.st["enis"]:
            if e["end"] != "gpu":
                continue
            peer = next(p for p in self.st["enis"] if p["cable"] == e["cable"] and p["end"] == "card")
            r = self.ssh(e["host"], f"ping -c 20 -i 0.2 -q -I c{e['cable']} {peer['ip']} | tail -1", check=False)
            out[f"cable{e['cable']}_rtt"] = r.stdout.strip()
        for ms in ("ms1", "ms2"):
            r = self.ssh(ms, "cd /nvme && dd if=/dev/zero of=sync.test bs=4k count=500 oflag=dsync 2>&1 | tail -1; rm -f sync.test",
                         check=False)
            out[f"{ms}_nvme_sync_4k"] = r.stdout.strip()
        json.dump(out, open(os.path.join(self.dir, "survey.json"), "w"), indent=1)
        for k, v in out.items():
            if not isinstance(v, dict):
                log(f"{k}: {v}")

    def config(self):
        mss = {}
        for n, ms in ((1, "ms1"), (2, "ms2")):
            links = {e["index"] - 1: f"eni:c{e['cable']}" for e in self.st["enis"] if e["host"] == ms}
            ip = self.st["instances"][ms]["private_ip"]
            start = (f"cd ~/exiom; nohup sudo setsid ~/venv/bin/python -u bench/u55c_emu/emulator.py "
                     f"--mac 02:00:00:e7:10:0{n} --ip 10.255.0.{n} --link {links[0]} --link {links[1]} "
                     f"--state /nvme/{ms} --port 7471 --listen {ip} --region-bytes {1 << 20} --hbm-bytes {256 << 10} "
                     f"> /nvme/{ms}.out 2>> /nvme/{ms}.err < /dev/null & echo $! > /nvme/{ms}.pid")
            p = self.ssh_prefix(ms)
            mss[ms] = dict(start=f"{p} {shlex.quote(start)}",
                           ready=f"{p} 'grep ready /nvme/{ms}.out 2>/dev/null'",
                           alive=f"{p} 'pgrep -f \"[e]mulator.py.*--state /nvme/{ms}\" > /dev/null'")
        gpus = {}
        for gpu in ("gpu1", "gpu2"):
            paths = []
            for e in sorted((e for e in self.st["enis"] if e["host"] == gpu), key=lambda e: e["index"]):
                ms = next(p for p in self.st["enis"] if p["cable"] == e["cable"] and p["end"] == "card")
                paths.append(f"rxe_c{e['cable']}@{self.st['instances'][ms['host']]['private_ip']}:7471#{ms['index'] - 1}")
            gpus[gpu] = dict(run=f"{self.ssh_prefix(gpu)} sudo", remote=True, python="python3",
                             node="exiom/bench/u55c_emu/rxe_node.py", paths=paths)
        c = dict(memory_servers=mss, gpus=gpus)
        path = os.path.join(self.dir, "config.json")
        json.dump(c, open(path, "w"), indent=1)
        return path

    def collect(self):
        for ms in ("ms1", "ms2"):
            r = self.ssh(ms, f"tail -c 200000 /nvme/{ms}.err; echo; cat /nvme/{ms}.out", check=False, timeout=120)
            open(os.path.join(self.dir, f"{ms}_emulator.txt"), "w").write(r.stdout)
        for host in HOSTS:
            r = self.ssh(host, "sudo dmesg | tail -80", check=False, timeout=120)
            open(os.path.join(self.dir, f"{host}_dmesg.txt"), "w").write(r.stdout)

    def hook(self):
        if self.a.progress_hook:
            subprocess.run(["bash", "-c", self.a.progress_hook], timeout=300)

    def go(self):
        a = self.a
        t0 = time.time()
        self.up()
        self.parallel(HOSTS, self.setup)
        log(f"set up in {(time.time() - t0) / 60:.1f} min")
        self.survey()
        self.hook()
        cfg = self.config()
        p = subprocess.Popen([sys.executable, "-u", os.path.join(a.exiom, "bench", "u55c_emu", "cluster_run.py"),
                              "--config", cfg, "--out", self.dir], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        out = open(os.path.join(self.dir, "cluster_run.txt"), "w")
        def reader():
            for line in p.stdout:
                out.write(line)
                out.flush()
                print(line, end="", flush=True)
        t = threading.Thread(target=reader, daemon=True)
        t.start()
        last = time.time()
        deadline = t0 + a.max_hours*3600 - 600
        while p.poll() is None:
            time.sleep(5)
            if time.time() - last >= a.progress_every:
                last = time.time()
                self.hook()
            if time.time() > deadline:
                log("out of time")
                p.kill()
        t.join(timeout=30)
        self.collect()
        log(f"scenario {'passed' if p.returncode == 0 else 'failed'} ({(time.time() - t0) / 60:.1f} min in all)")
        return p.returncode

    # Deletion.

    def find(self):
        """What a run left, by its tags (its state file lost: a cancelled job)."""
        inst = self.aws("ec2", "describe-instances", "--filters", f"Name=tag:Name,Values={self.name}-*",
                        "Name=instance-state-name,Values=pending,running,stopping,stopped")
        for res in inst.get("Reservations", []):
            for i in res["Instances"]:
                host = next((t["Value"] for t in i.get("Tags", []) if t["Key"] == "Name"), i["InstanceId"])
                self.st["instances"][host] = dict(id=i["InstanceId"])
        for e in self.aws("ec2", "describe-network-interfaces", "--filters",
                          f"Name=tag:Name,Values={self.name}")["NetworkInterfaces"]:
            self.st["enis"].append(dict(id=e["NetworkInterfaceId"]))
        for sn in self.aws("ec2", "describe-subnets", "--filters", f"Name=tag:Name,Values={self.name}")["Subnets"]:
            self.st["subnets"].append(dict(id=sn["SubnetId"]))
        sg = self.aws("ec2", "describe-security-groups", "--filters", f"Name=group-name,Values={self.name}")["SecurityGroups"]
        if sg:
            self.st["sg"] = sg[0]["GroupId"]
        if self.aws("ec2", "describe-key-pairs", "--key-names", self.name, check=False, parse=False).returncode == 0:
            self.st["key"] = self.name
        log(f"left by {self.name}: {len(self.st['instances'])} instances, {len(self.st['enis'])} ENIs, "
            f"{len(self.st['subnets'])} subnets, security group {self.st.get('sg', 'none')}, key {self.st.get('key', 'none')}")

    def down(self):
        st = self.st
        ids = [v["id"] for v in st["instances"].values()]
        if ids:
            self.aws("ec2", "terminate-instances", "--instance-ids", *ids, check=False, parse=False)
            self.aws("ec2", "wait", "instance-terminated", "--instance-ids", *ids, check=False, parse=False)
            log(f"terminated {' '.join(ids)}")
        for e in st["enis"]:  # Deleted with their instance; any left (not attached) here.
            self.aws("ec2", "delete-network-interface", "--network-interface-id", e["id"], check=False, parse=False)
        for s in st["subnets"]:
            for _ in range(10):
                if self.aws("ec2", "delete-subnet", "--subnet-id", s["id"], check=False, parse=False).returncode == 0:
                    break
                time.sleep(15)
        if st["subnets"]:
            log(f"deleted subnets {' '.join(s['id'] for s in st['subnets'])}")
        if st.get("sg"):
            for _ in range(10):
                if self.aws("ec2", "delete-security-group", "--group-id", st["sg"], check=False, parse=False).returncode == 0:
                    break
                time.sleep(15)
            log(f"deleted security group {st['sg']}")
        if st.get("key"):
            self.aws("ec2", "delete-key-pair", "--key-name", st["key"], check=False, parse=False)
        if os.path.exists(self.key_file):
            os.remove(self.key_file)
        log("everything of the run deleted")

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=("probe", "run", "down"))
    p.add_argument("--region", default="us-east-2")
    p.add_argument("--run-id", default="local")
    p.add_argument("--exiom", default=None, help="Tree of exiom-native-fiber (copied to the hosts).")
    p.add_argument("--max-hours", default=1.5, type=float)
    p.add_argument("--budget-usd", default=2.0, type=float)
    p.add_argument("--progress-every", default=150, type=int)
    p.add_argument("--progress-hook", default="")
    a = p.parse_args()
    if a.what == "probe":
        return probe(a)
    r = Run(a)
    if a.what == "down":
        state = os.path.join(r.dir, "u55c_state.json")
        if os.path.exists(state):
            r.st = json.load(open(state))
        else:
            r.find()
        r.down()
        return 0
    try:
        return r.go()
    finally:
        r.down()

if __name__ == "__main__":
    sys.exit(main())
