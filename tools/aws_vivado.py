#!/usr/bin/env python3
"""Vivado on one rented AWS host with the FPGA Developer AMI (Vivado and its license included).

    aws_vivado.py probe --region R --type T                # no cost: the AMI, a dry run, the quota
    aws_vivado.py run --run-id ID --region R --type T --bundle DIR --max-hours H

``run``: makes a key pair and a security group (SSH from this host only), starts the instance
(it terminates itself after --max-hours whatever happens), copies DIR there, runs DIR/run.sh,
brings DIR back every --progress-every seconds into aws_runs/ID (and runs --progress-hook), and
at the end; then deletes the instance, the group and the key. Uses the aws CLI.
"""

import argparse
import json
import os
import subprocess
import sys
import re
import time
import urllib.request

AMI_NAME = "*FPGA Developer AMI*"

def aws(region, *args, check=True, parse=True):
    r = subprocess.run(["aws", "--region", region, "--output", "json", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"aws {' '.join(args[:2])}: {r.stderr.strip()[:600]}")
    if not parse:
        return r
    return json.loads(r.stdout) if r.stdout.strip() else {}

def log(msg):
    print(f"[aws {time.strftime('%H:%M:%S', time.gmtime())}] {msg}", flush=True)

def find_ami(region, itype=None):
    """The newest FPGA Developer AMI on Ubuntu (login ubuntu), else the newest one; with ``itype``,
    the newest one this account can launch (a dry run each: a new AMI may be a Marketplace
    product the account has not subscribed to)."""
    imgs = aws(region, "ec2", "describe-images", "--owners", "aws-marketplace", "amazon",
               "--filters", f"Name=name,Values={AMI_NAME}", "Name=architecture,Values=x86_64",
               "Name=state,Values=available").get("Images", [])
    # The highest version first (a newer date can carry an older version: 1.17.3 published after
    # 1.19.2), then the newest.
    def version(i):
        m = re.search(r"(\d+)\.(\d+)\.(\d+)", i["Name"])
        return tuple(int(x) for x in m.groups()) if m else (0, 0, 0)
    imgs.sort(key=lambda i: (version(i), i.get("CreationDate", "")), reverse=True)
    for i in imgs[:8]:
        log(f"AMI {i['ImageId']} {i.get('CreationDate', '')[:10]} {i['Name']}")
    ubuntu = [i for i in imgs if "ubuntu" in (i["Name"] + i.get("Description", "")).lower()]
    pick = (ubuntu or imgs or [None])[0]
    if itype:
        for i in (ubuntu or imgs)[:12]:
            if dry_run(region, i["ImageId"], itype):
                pick = i
                break
    if not pick:
        raise RuntimeError(f"no image named {AMI_NAME} in {region}")
    user = "ubuntu" if pick in ubuntu else ("rocky" if "rocky" in pick["Name"].lower() else "ec2-user")
    root = pick["BlockDeviceMappings"][0]["Ebs"].get("VolumeSize", 0)
    log(f"using {pick['ImageId']} ({pick['Name']}), login {user}, root disk {root} GiB")
    return pick["ImageId"], user, pick["RootDeviceName"], root

def dry_run(region, ami, itype):
    r = aws(region, "ec2", "run-instances", "--dry-run", "--image-id", ami, "--instance-type", itype, "--count", "1",
            check=False, parse=False)
    ok = "DryRunOperation" in r.stderr
    log(f"run-instances {itype} (dry run): {'would succeed' if ok else r.stderr.strip()[:500]}")
    return ok

def probe(a):
    ami, user, _, root = find_ami(a.region, a.type)
    ok = dry_run(a.region, ami, a.type)
    t = aws(a.region, "ec2", "describe-instance-types", "--instance-types", a.type)["InstanceTypes"][0]
    log(f"{a.type}: {t['VCpuInfo']['DefaultVCpus']} vCPU, {t['MemoryInfo']['SizeInMiB'] // 1024} GiB")
    q = aws(a.region, "service-quotas", "get-service-quota", "--service-code", "ec2", "--quota-code", "L-1216C47A",
            check=False).get("Quota", {}).get("Value")
    log(f"on-demand standard vCPU quota: {q}")
    running = aws(a.region, "ec2", "describe-instances", "--filters", "Name=instance-state-name,Values=pending,running",
                  "--query", "Reservations[].Instances[].[InstanceId,InstanceType]")
    log(f"running instances: {running or 'none'}")
    return 0 if ok else 1

class Run:
    def __init__(self, a):
        self.a = a
        self.dir = os.path.join("aws_runs", a.run_id)
        os.makedirs(self.dir, exist_ok=True)
        self.key_file = os.path.join(self.dir, "ssh_key")
        self.st = {}

    def save(self):
        with open(os.path.join(self.dir, "vivado_state.json"), "w") as f:
            json.dump(self.st, f, indent=1)

    def ssh(self, ip, user, cmd, timeout=600, check=True):
        r = subprocess.run(["ssh", "-n", "-i", self.key_file, "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
                            "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=30",
                            f"{user}@{ip}", cmd], capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
        if check and r.returncode != 0:
            raise RuntimeError(f"ssh {cmd[:60]}: {r.stderr.strip()[:400]}")
        return r

    def fetch(self, ip, user, remote, local):
        subprocess.run(["bash", "-c",
            f"ssh -i {self.key_file} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "
            f"{user}@{ip} 'cd {remote} && tar czf - --exclude=*.dcp --exclude=top.v --exclude=.Xil "
            f"$(ls -d */ 2>/dev/null) *.txt 2>/dev/null' | tar xzf - -C {local}"], timeout=600)

    def up(self):
        a = self.a
        ami, user, rootdev, root = find_ami(a.region, a.type)
        if not dry_run(a.region, ami, a.type):
            raise RuntimeError("the dry run failed (see above)")
        name = f"rp-vivado-{a.run_id}"
        k = aws(a.region, "ec2", "create-key-pair", "--key-name", name, "--key-type", "ed25519")
        self.st["key"] = name
        self.save()
        with open(self.key_file, "w") as f:
            f.write(k["KeyMaterial"])
        os.chmod(self.key_file, 0o600)
        vpc = aws(a.region, "ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"][0]["VpcId"]
        sg = aws(a.region, "ec2", "create-security-group", "--group-name", name, "--description", "vivado run",
                 "--vpc-id", vpc)["GroupId"]
        self.st["sg"] = sg
        self.save()
        with urllib.request.urlopen("https://checkip.amazonaws.com", timeout=10) as r:
            me = r.read().decode().strip()
        aws(a.region, "ec2", "authorize-security-group-ingress", "--group-id", sg, "--protocol", "tcp", "--port", "22",
            "--cidr", f"{me}/32")
        minutes = int(a.max_hours * 60)
        user_data = f"#!/bin/bash\nshutdown -h +{minutes}\n"
        disk = max(root, a.disk_gib)
        r = aws(a.region, "ec2", "run-instances", "--image-id", ami, "--instance-type", a.type, "--count", "1",
                "--key-name", name, "--security-group-ids", sg,
                "--instance-initiated-shutdown-behavior", "terminate", "--user-data", user_data,
                "--block-device-mappings", json.dumps([{"DeviceName": rootdev, "Ebs": {"VolumeSize": disk,
                    "VolumeType": "gp3", "DeleteOnTermination": True}}]),
                "--tag-specifications", json.dumps([{"ResourceType": "instance", "Tags": [{"Key": "Name", "Value": name}]}]))
        iid = r["Instances"][0]["InstanceId"]
        self.st.update(instance=iid, user=user)
        self.save()
        log(f"instance {iid} ({a.type}, {disk} GiB), terminates itself in {minutes} min")
        aws(a.region, "ec2", "wait", "instance-running", "--instance-ids", iid, parse=False)
        ip = aws(a.region, "ec2", "describe-instances", "--instance-ids", iid)["Reservations"][0]["Instances"][0]["PublicIpAddress"]
        self.st["ip"] = ip
        self.save()
        for _ in range(60):
            try:
                if self.ssh(ip, user, "true", timeout=30, check=False).returncode == 0:
                    break
            except subprocess.TimeoutExpired:
                pass
            time.sleep(10)
        else:
            raise RuntimeError("no SSH after 10 min")
        log(f"{ip} answers SSH")
        return ip, user

    def go(self):
        a = self.a
        t0 = time.time()
        ip, user = self.up()
        log(self.ssh(ip, user, "nproc; free -g | head -2; df -h / | tail -1").stdout.strip().replace("\n", " | "))
        subprocess.run(["bash", "-c", f"tar czf - -C {a.bundle} . | ssh -i {self.key_file} -o StrictHostKeyChecking=no "
                        f"-o UserKnownHostsFile=/dev/null -o LogLevel=ERROR {user}@{ip} 'mkdir -p job && tar xzf - -C job'"],
                       check=True, timeout=600)
        # Detached from the SSH session (no descriptor of it left open), then checked.
        try:
            self.ssh(ip, user, "cd job && (setsid nohup bash run.sh > run.out 2>&1 < /dev/null &) ; exit 0",
                     timeout=60, check=False)
        except subprocess.TimeoutExpired:
            pass
        time.sleep(20)
        r = self.ssh(ip, user, "pgrep -f 'bash run.sh' > /dev/null && echo running; cat job/run.out 2>/dev/null | tail -3", check=False)
        if "running" not in r.stdout:
            raise RuntimeError("run.sh is not running: " + r.stdout.strip()[:400])
        log("run.sh started")
        out = os.path.join(self.dir, "job")
        os.makedirs(out, exist_ok=True)
        deadline = t0 + a.max_hours * 3600 - 600
        last = 0
        while True:
            time.sleep(30)
            r = self.ssh(ip, user, "cat job/progress.txt 2>/dev/null; cat job/tool.txt 2>/dev/null | head -3", check=False)
            done = "all finished" in r.stdout
            if done or time.time() - last >= a.progress_every:
                last = time.time()
                self.fetch(ip, user, "job", out)
                stages = self.ssh(ip, user, "cd job && for d in */; do echo \"$d $(grep -E '^(Starting|Phase [0-9]+ |route_design|synth_design|place_design|opt_design|phys_opt_design) ' $d/vivado.log 2>/dev/null | tail -1)\"; done", check=False).stdout
                log(f"progress ({(time.time() - t0) / 60:.0f} min): " + " ; ".join(r.stdout.strip().splitlines()[-6:]))
                log("stages: " + " ; ".join(stages.strip().splitlines()))
                if a.progress_hook:
                    subprocess.run(["bash", "-c", a.progress_hook], timeout=300)
            if done:
                log("all configurations finished")
                return 0
            if time.time() > deadline:
                log("out of time: what is there comes back")
                self.fetch(ip, user, "job", out)
                return 1

    def down(self):
        a, st = self.a, self.st
        if st.get("instance"):
            aws(a.region, "ec2", "terminate-instances", "--instance-ids", st["instance"], check=False, parse=False)
            log(f"terminated {st['instance']}")
            aws(a.region, "ec2", "wait", "instance-terminated", "--instance-ids", st["instance"], check=False, parse=False)
        if st.get("sg"):
            for _ in range(10):
                if aws(a.region, "ec2", "delete-security-group", "--group-id", st["sg"], check=False, parse=False).returncode == 0:
                    break
                time.sleep(15)
            log(f"deleted security group {st['sg']}")
        if st.get("key"):
            aws(a.region, "ec2", "delete-key-pair", "--key-name", st["key"], check=False, parse=False)
            log(f"deleted key pair {st['key']}")
        if os.path.exists(self.key_file):
            os.remove(self.key_file)

def release(region, run_id):
    """Everything run ``run_id`` created, found by its name (rp-vivado-<run id>): for a run whose
    job was cancelled before its own clean-up (its state file is gone with the runner)."""
    name = f"rp-vivado-{run_id}"
    ids = aws(region, "ec2", "describe-instances", "--filters", f"Name=tag:Name,Values={name}",
              "Name=instance-state-name,Values=pending,running,stopping,stopped",
              "--query", "Reservations[].Instances[].InstanceId") or []
    if ids:
        aws(region, "ec2", "terminate-instances", "--instance-ids", *ids, check=False, parse=False)
        log(f"terminated {' '.join(ids)} ({name})")
        aws(region, "ec2", "wait", "instance-terminated", "--instance-ids", *ids, check=False, parse=False)
    sgs = aws(region, "ec2", "describe-security-groups", "--filters", f"Name=group-name,Values={name}",
              "--query", "SecurityGroups[].GroupId") or []
    for sg in sgs:
        for _ in range(10):
            if aws(region, "ec2", "delete-security-group", "--group-id", sg, check=False, parse=False).returncode == 0:
                log(f"deleted security group {sg}")
                break
            time.sleep(15)
    aws(region, "ec2", "delete-key-pair", "--key-name", name, check=False, parse=False)
    return len(ids)

def reap(region):
    """Instances of Vivado runs (rp-vivado-gh-<id>) whose GitHub run is over: released."""
    rows = aws(region, "ec2", "describe-instances", "--filters", "Name=tag:Name,Values=rp-vivado-gh-*",
               "Name=instance-state-name,Values=pending,running",
               "--query", "Reservations[].Instances[].Tags[?Key=='Name'].Value[]") or []
    for name in sorted(set(rows)):
        rid = name[len("rp-vivado-gh-"):]
        r = subprocess.run(["gh", "run", "view", rid, "--json", "status", "-q", ".status"], capture_output=True, text=True)
        status = r.stdout.strip() or "unknown"
        if status in ("completed",):
            log(f"{name}: its run is {status}: releasing")
            release(region, f"gh-{rid}")
        else:
            log(f"{name}: its run is {status}: left")

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=("probe", "run", "down", "reap"))
    p.add_argument("--region", default="us-east-2")
    p.add_argument("--type", default="r6i.2xlarge")
    p.add_argument("--run-id", default="local")
    p.add_argument("--bundle", default=None, help="Directory with run.sh (copied to the host).")
    p.add_argument("--max-hours", default=5.0, type=float)
    p.add_argument("--disk-gib", default=0, type=int, help="Root disk, at least the AMI's.")
    p.add_argument("--progress-every", default=150, type=int)
    p.add_argument("--progress-hook", default="")
    a = p.parse_args()
    if a.what == "probe":
        return probe(a)
    if a.what == "down":
        release(a.region, a.run_id)
        return 0
    if a.what == "reap":
        reap(a.region)
        return 0
    r = Run(a)
    try:
        return r.go()
    finally:
        r.down()

if __name__ == "__main__":
    sys.exit(main())
