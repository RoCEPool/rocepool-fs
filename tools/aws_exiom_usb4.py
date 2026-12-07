#!/usr/bin/env python3
"""AWS hosts for exiom-native-fiber's RoCE-over-USB4 test plan (bench/usb4_dual/plan.py of
RoCEPool/exiom-native-fiber), on its Ethernet/RXE link ("dual" mode): the same RoCE stack and the
eXiom USB4 Linux test package (RC4), without the USB4 controller.

    aws_exiom_usb4.py probe --region R --type T --max-hours H --budget-usd B   # no cost
    aws_exiom_usb4.py job --run-id ID --exiom DIR ...                          # one GitHub job
    aws_exiom_usb4.py owner-seal --run-id ID --package ZIP --reply-pub PEM     # the owner's hand-over
    aws_exiom_usb4.py owner-open --chain ID --key PEM --into DIR               # the owner reads
    aws_exiom_usb4.py down --chain ID --region R                               # by tags

This tool makes the hosts and carries them; the plan (its tests, harnesses and verdicts) is
exiom-native-fiber's. Two hosts A and B (Ubuntu 24.04): the management interface (SSH) and a test
interface (a second ENI, under its own predictable name) in a subnet of its own, RXE device rxet0
on it, the package unzipped.

The package is private and this repository is public: it reaches the run sealed for a key the run
makes (tools/aws_private_bundle.py), and everything the run brings back leaves sealed for its
owner's key. The console and the public branches carry steps, exit codes and the hosts' state only.

A GitHub job lasts at most 6 h and the soak 24 h, so one chain of jobs runs the plan: the first
creates the hosts, runs the plan up to the start of the soak; near its end it starts the next job
and hands it the hosts (the SSH key and the evidence so far, sealed for that job's own key); the
last one finishes the soak, judges T01 to T05 and deletes everything. Every --progress-every
seconds the evidence goes out sealed to branch aws-results/<chain>. The hosts terminate themselves
after --max-hours whatever happens.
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
DEV, PORT = "rxet0", 19980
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
        return "~/pkg/*/extensions/exiom_usb4"

    # Set-up of the hosts (the plan's own prep does the rest: install.sh --deps, preflight, survey).

    def net(self, host):
        """The test interface's own name: found by its MAC, never renamed (runs gh-47842026655 and
        gh-47851783902: udev renamed a "t0" back to its predictable name, after boot and after a
        link cycle, and the package's checks lost the interface)."""
        return self.st["instances"][host]["net"]

    def iface_cmd(self, host, mtu=1500):
        """Found by its MAC; networkd (re)applies the address; MTU set here; then one link cycle and
        the subnet's route must be back by itself (what T04 relies on)."""
        e = next(x for x in self.st["enis"] if x["host"] == host)
        cidr = self.st["subnet"]["cidr"]
        return (f"IF=; for d in $(ls /sys/class/net); do [ \"$(cat /sys/class/net/$d/address)\" = \"{e['mac']}\" ] && IF=$d; done; "
                "[ -n \"$IF\" ] || { echo no-interface; exit 3; }; "
                f"sudo ip link set $IF mtu {mtu} up; sudo networkctl reconfigure $IF; "
                f"for i in $(seq 30); do ip -4 addr show dev $IF | grep -q ' {e['ip']}/' && break; sleep 1; done; "
                f"sudo sysctl -qw net.ipv6.conf.$IF.disable_ipv6=1; "
                f"sudo ip link set $IF down; sleep 1; sudo ip link set $IF up; "
                f"for i in $(seq 30); do ip route show dev $IF | grep -q '^{cidr} ' && break; sleep 1; done; "
                f"ip route show dev $IF | grep -q '^{cidr} ' && echo route-back-after-cycle || echo route-NOT-back-after-cycle; "
                f"echo mtu-now $(cat /sys/class/net/$IF/mtu); echo ifname $IF")

    def setup(self, host):
        zip_path = next(self.inbox.glob("*.zip"))
        self.ssh(host, "mkdir -p ~/pkg")
        self.put(host, zip_path, f"/home/ubuntu/{zip_path.name}")
        self.ssh(host, "for i in $(seq 60); do [ $(ls /sys/class/net | wc -l) -ge 3 ] && break; sleep 2; done", timeout=180)
        # systemd-networkd holds the test interface's static address, as a deployment would, so the
        # address and its route come back after a link loss (run gh-47854024115: configured by hand,
        # the subnet's route was gone after T04's link cycle). No DHCP (it set MTU 9001, run
        # gh-47836923509), no MTU of its own (the plan sets it). 00-: before netplan's 10-netplan-*.
        e = next(x for x in self.st["enis"] if x["host"] == host)
        prefix = ipaddress.ip_network(self.st["subnet"]["cidr"]).prefixlen
        conf = (f"[Match]\\nMACAddress={e['mac']}\\n\\n[Link]\\nRequiredForOnline=no\\n\\n[Network]\\n"
                f"Address={e['ip']}/{prefix}\\nDHCP=no\\nLinkLocalAddressing=no\\nIPv6AcceptRA=no\\n"
                "ConfigureWithoutCarrier=yes\\n")
        self.ssh(host, f"printf '{conf}' | sudo tee /etc/systemd/network/00-xusb4-test.network >/dev/null && "
                       "sudo networkctl reload", timeout=120)
        self.ssh(host, APT + "apt_install unzip rdma-core ibverbs-utils iproute2 ethtool && "
                       f"cd ~/pkg && unzip -q -o ../{shlex.quote(zip_path.name)} && echo unpacked", timeout=2400)
        self.st["instances"][host]["zip"] = f"/home/ubuntu/{zip_path.name}"
        self.link_up(host)
        ok, detail = self.package_check(host)
        if not ok:
            self.note(host, "package-check-failed " + detail)
            raise RuntimeError(f"{host}: the package's preflight fails: {detail}")
        self.note(host, "package-check-ok")
        log(f"{host}: set up")

    def note(self, host, line):
        log(f"{host}: {line[:200]}")
        self.st["instances"][host].setdefault("setup", []).append(line[:600])
        self.save()

    def link_up(self, host):
        """The test interface (MTU 1500, static address), RXE on it; idempotent (after a reboot too)."""
        r = self.ssh(host, self.iface_cmd(host), timeout=120)
        name = next((ln.split()[1] for ln in r.stdout.splitlines() if ln.startswith("ifname ")), None)
        if not name:
            raise RuntimeError(f"{host}: test interface not found: {r.stdout[-200:]}")
        self.st["instances"][host]["net"] = name
        self.note(host, f"test interface {name}")
        for ln in r.stdout.splitlines():
            if ln.startswith(("route-", "mtu-now")):
                self.note(host, ln)
        if "route-back-after-cycle" not in r.stdout:
            raise RuntimeError(f"{host}: the test subnet's route did not come back after a link cycle")
        NET = name
        r = self.ssh(host, APT + "echo kernel $(uname -r); "
                     "if modinfo rdma_rxe >/dev/null 2>&1; then echo rxe-in-kernel-modules; "
                     "else apt_install linux-modules-extra-$(uname -r) && echo rxe-from-modules-extra; fi; "
                     # rdma-core's rdma-ndd rewrites every device's node_desc to "<host> <device>"; the
                     # package's preflight knows a kernel RXE device by node_desc "rxe", RXE's own
                     # default (runs gh-47838924790, gh-47840346480). rdma-ndd off, the default back.
                     "sudo systemctl disable --now rdma-ndd.service >/dev/null 2>&1; "
                     "sudo systemctl mask rdma-ndd.service >/dev/null 2>&1; "
                     "systemctl is-active rdma-ndd.service >/dev/null 2>&1 && echo rdma-ndd-still-active || echo rdma-ndd-off; "
                     "sudo modprobe rdma_rxe && sudo modprobe rdma_ucm && "
                     f"(rdma link show | grep -q ' {DEV}/' || sudo rdma link add {DEV} type rxe netdev {NET}) && "
                     f"nd=$(cat /sys/class/infiniband/{DEV}/node_desc); "
                     f"if [ \"$nd\" != rxe ]; then echo -n rxe | sudo tee /sys/class/infiniband/{DEV}/node_desc >/dev/null; "
                     "echo \"node_desc-was '$nd'-set-to-rxe\"; fi; "
                     f"echo mtu $(cat /sys/class/net/{NET}/mtu) && echo link-ok", timeout=2400)
        if "link-ok" not in r.stdout:
            raise RuntimeError(f"{host}: RXE not up: {(r.stdout + r.stderr)[-300:]}")
        for line in r.stdout.splitlines():
            if line.startswith(("kernel ", "rxe-", "mtu ", "rdma-ndd", "node_desc")):
                self.note(host, line)

    def package_check(self, host):
        """The package's own preflight, here, with the exact bytes of the RXE device's node_desc."""
        p = self.peer(host)
        NET = self.net(host)
        r = self.ssh(host, f"cd {self.pkg()} && sudo python3 -c 'import pathlib; "
                           f"print(\"node_desc\", repr(pathlib.Path(\"/sys/class/infiniband/{DEV}/node_desc\").read_bytes()))' && "
                           f"sudo python3 -c 'from usb4_pool import check; check(\"{NET}\", \"{DEV}\", "
                           f"\"{self.test_ip(host)}\", \"{self.test_ip(p)}\", \"dual\"); print(\"check-ok\")'",
                     check=False, timeout=120)
        for line in r.stdout.splitlines():
            if line.startswith("node_desc"):
                self.note(host, line)
        detail = (r.stdout + r.stderr).strip().splitlines()[-1:] or [""]
        return "check-ok" in r.stdout, detail[0][:300]

    def hosts_json(self):
        """The plan's hosts.json: SSH through this job's key, the test interface, the package."""
        path = self.dir / "hosts.json"
        hosts = {}
        for host in HOSTS:
            hosts[host] = dict(ssh=self.ssh_base(host), net=self.net(host), dev=DEV, ip=self.test_ip(host),
                               package=self.pkg(), zip=self.st["instances"][host].get("zip"))
        path.write_text(json.dumps(dict(mode="dual", port=PORT, jumbo_mtu=9001, hosts=hosts), indent=1))
        return path

    def plan(self):
        sys.path.insert(0, str(Path(self.a.exiom).resolve() / "bench" / "usb4_dual"))
        import plan as exiom_plan
        return exiom_plan.Plan(self.hosts_json(), self.plain, self.a.soak_hours)

    # Evidence out.

    def collect(self):
        self.plan().collect()
        if (self.dir / "state.json").exists():
            shutil.copy(self.dir / "state.json", self.plain / "aws_state.json")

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
                        "-f", f"budget_usd={self.a.budget_usd}", "-f", f"exiom_ref={self.a.exiom_sha}"],
                       check=True, timeout=120)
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
        self.st["exiom"] = a.exiom_sha
        if not self.watch:
            self.step("aws", "start", chain=self.chain, exiom=a.exiom_sha)
            self.up()
            self.parallel(self.setup)
            self.save()
            self.step("aws", "hosts ready")
            self.plan().run(progress=self.progress)
            self.progress()
        else:
            self.allow_me()
            self.step("watch", "start", job=a.run_id)
        last = time.time()
        while True:
            plan = self.plan()
            state = plan.soak_status()
            if state != "running":
                if state == "done":
                    plan.soak_finish()
                self.progress()
                verdict = json.loads((self.plain / "summary.json").read_text()) if (self.plain / "summary.json").exists() else {}
                self.step("chain", "end", verdict={k: v.get("result", v.get("highest_stable_qps")) if isinstance(v, dict)
                                                   else v for k, v in verdict.items()})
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
    """--xusb4: 'start', 'start:soak=0.5' ('start:soak=0': T01..T04 only) or 'watch:<chain>'."""
    kind, _, rest = spec.partition(":")
    if kind == "start":
        soak = 24.0
        for part in filter(None, rest.split(",")):
            k, _, v = part.partition("=")
            if k == "soak":
                soak = float(v)
            else:
                raise ValueError(f"unknown option {k}")
        if not 0 <= soak <= 24:
            raise ValueError("soak hours 0..24")
        return dict(kind="start", soak=soak)
    if kind == "watch" and re.fullmatch(r"gh-\d+", rest):
        return dict(kind="watch", chain=rest)
    raise ValueError(f"bad --xusb4 {spec!r}")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=("probe", "job", "down", "owner-seal", "owner-open"))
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
    p.add_argument("--exiom", help="a checkout of RoCEPool/exiom-native-fiber (its bench/usb4_dual runs the plan)")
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
    if a.what == "down":
        a.run_id = a.chain or a.run_id
        c = Chain(a, tempfile.mkdtemp())
        c.down()
        return 0
    spec = parse_spec(a.xusb4)
    a.soak_hours = spec.get("soak", 24.0)
    a.exiom_sha = subprocess.run(["git", "-C", a.exiom, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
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
