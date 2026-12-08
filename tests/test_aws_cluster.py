"""tools/aws_cluster.py end to end against a fake aws CLI and fake ssh/scp:
the resources it creates (and with what), the host setup per mode, the
run on the head node, the reports fetched, and that everything is released
-- also when a step fails."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOOL = os.path.join(ROOT, "tools", "aws_cluster.py")


class AwsClusterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.bin = os.path.join(self.tmp, "bin")
        os.makedirs(self.bin)
        for name, src in (("aws", "fake_aws.py"), ("ssh", "fake_ssh.py"), ("scp", "fake_ssh.py")):
            os.symlink(os.path.join(ROOT, "tests", "fakes", src), os.path.join(self.bin, name))
        self.aws_log = os.path.join(self.tmp, "aws.log")
        self.ssh_log = os.path.join(self.tmp, "ssh.log")
        self.run_ids = []

    def tearDown(self):
        for rid in self.run_ids:
            shutil.rmtree(os.path.join(ROOT, "aws_runs", rid), ignore_errors=True)
        try:
            os.rmdir(os.path.join(ROOT, "aws_runs"))
        except OSError:
            pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_tool(self, *args, env_extra=None, run_id="rp-test"):
        self.run_ids.append(run_id)
        env = dict(os.environ, FAKE_AWS_LOG=self.aws_log, FAKE_SSH_LOG=self.ssh_log, **(env_extra or {}))
        return subprocess.run([sys.executable, TOOL, "run", "--run-id", run_id, "--aws", os.path.join(self.bin, "aws"),
                               "--ssh", os.path.join(self.bin, "ssh"), "--scp", os.path.join(self.bin, "scp"),
                               "--poll", "0", "--ssh-cidr", "203.0.113.7/32", *args],
                              capture_output=True, text=True, env=env, timeout=300)

    def calls(self, log):
        with open(log) as f:
            return [json.loads(l) for l in f]

    def aws_calls(self, *prefix):
        return [c for c in self.calls(self.aws_log) if c[:len(prefix)] == list(prefix)]

    def test_layouts_reach_the_head_and_are_checked_first(self):
        # one IO500 per layout of the same hosts: the head's run.sh gets the bench mode and the layouts
        r = self.run_tool("--mode", "efa", "--nodes", "6", "--layouts", "6c,4c,4+2,2+2", "--layout-stonewall", "60",
                          run_id="rp-test-layouts")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        start = next(c for c in self.calls(self.ssh_log) if "run.sh" in c[-1])
        self.assertIn("ROCEPOOL_BENCH=layouts ROCEPOOL_LAYOUTS=6c,4c,4+2,2+2 ROCEPOOL_LAYOUT_STONEWALL=60 ",
                      start[-1])
        # a layout these hosts cannot hold (4+4 on 6), or a bad stonewall, stops before anything is created
        for bad in (("--layouts", "4+4"), ("--layouts", "4x2"), ("--layouts", "4+2", "--layout-stonewall", "long")):
            os.path.exists(self.aws_log) and os.unlink(self.aws_log)
            r = self.run_tool("--mode", "efa", "--nodes", "6", *bad, run_id="rp-test-layouts-bad")
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("--layouts", r.stderr)
            self.assertFalse(os.path.exists(self.aws_log) and self.aws_calls("ec2", "run-instances"), bad)

    def test_configs_reach_the_head_and_are_checked_first(self):
        # --layouts configs:...: one IO500 per named configuration of the same code on the same hosts
        r = self.run_tool("--mode", "efa", "--nodes", "3", "--layouts", "configs:base,dc,async,base",
                          "--layout-stonewall", "60", run_id="rp-test-configs")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        start = next(c for c in self.calls(self.ssh_log) if "run.sh" in c[-1])
        self.assertIn("ROCEPOOL_BENCH=configs ROCEPOOL_CONFIGS=base,dc,async,base ROCEPOOL_CONFIG_STONEWALL=60 ",
                      start[-1])
        # only some phases (an A/B of what a change touches): through to the head as given
        os.path.exists(self.ssh_log) and os.unlink(self.ssh_log)
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--layouts", "configs:base,dc,base,dc@md",
                          "--layout-stonewall", "30", run_id="rp-test-configs-md")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        start = next(c for c in self.calls(self.ssh_log) if "run.sh" in c[-1])
        self.assertIn("ROCEPOOL_CONFIGS=base,dc,base,dc@md ", start[-1])
        for bad in (("--layouts", "configs:base,nosuch"), ("--layouts", "configs:base", "--layout-stonewall", "valid"),
                    ("--layouts", "configs:base,dc@nosuch")):
            os.path.exists(self.aws_log) and os.unlink(self.aws_log)
            r = self.run_tool("--mode", "efa", "--nodes", "3", *bad, run_id="rp-test-configs-bad")
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertFalse(os.path.exists(self.aws_log) and self.aws_calls("ec2", "run-instances"), bad)

    def test_efa_run_creates_runs_fetches_and_releases(self):
        r = self.run_tool("--mode", "efa", "--nodes", "3", "--quick")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        # instances: EFA interface in the subnet of an AZ that offers the type, placement group, safety shutdown
        run = self.aws_calls("ec2", "run-instances")[0]
        nic = json.loads(run[run.index("--network-interfaces") + 1])[0]
        self.assertEqual(nic["InterfaceType"], "efa")
        self.assertEqual(nic["SubnetId"], "subnet-a")
        self.assertEqual(nic["Groups"], ["sg-1"])
        self.assertEqual(run[run.index("--count") + 1], "3")
        self.assertEqual(run[run.index("--instance-type") + 1], "c6in.32xlarge")
        self.assertEqual(run[run.index("--instance-initiated-shutdown-behavior") + 1], "terminate")
        self.assertIn("shutdown -h +360", run[run.index("--user-data") + 1])
        self.assertEqual(json.loads(run[run.index("--placement") + 1])["GroupName"], "rp-test")
        ebs = json.loads(run[run.index("--block-device-mappings") + 1])[0]["Ebs"]
        self.assertEqual((ebs["VolumeType"], ebs["Throughput"], ebs["Iops"]), ("gp3", 1000, 16000))
        # security group: all traffic among members, SSH only from here
        ing = self.aws_calls("ec2", "authorize-security-group-ingress")
        self.assertEqual(json.loads(ing[0][ing[0].index("--ip-permissions") + 1])[0]["UserIdGroupPairs"],
                         [{"GroupId": "sg-1"}])
        self.assertIn("203.0.113.7/32", ing[1])
        self.assertTrue(self.aws_calls("ec2", "authorize-security-group-egress"))
        # hosts: EFA installer, root SSH between hosts
        ssh = self.calls(self.ssh_log)
        setup = [c for c in ssh if "ROCEPOOL_SETUP" in c[-1]]
        self.assertEqual(len(setup), 3)
        self.assertIn("efa_installer.sh -y", setup[0][-1])
        self.assertNotIn("rdma link add", setup[0][-1])
        self.assertEqual(sum("authorized_keys" in c[-1] and "ssh-ed25519 AAAAfake" in c[-1] for c in ssh), 3)
        # run.sh on the head with the other two as peers, by private IP
        start = next(c for c in ssh if "run.sh" in c[-1])
        self.assertIn("root@54.0.0.1", start)
        self.assertIn("--peers root@172.31.0.2=172.31.0.2,root@172.31.0.3=172.31.0.3", start[-1])
        self.assertIn("--quick", start[-1])
        self.assertIn("--ip 172.31.0.1", start[-1])
        # the NIC speed and type AWS states, for the hardware record (ENA has no link speed)
        self.assertIn("ROCEPOOL_NIC_GBPS=200 ", start[-1])
        self.assertIn("ROCEPOOL_INSTANCE_TYPE=c6in.32xlarge ", start[-1])
        self.assertTrue(any(c[0] == "scp" and c[-1] == "root@54.0.0.1:/root/rocepool.tar.gz" for c in ssh))
        # reports home, score shown, everything released
        d = os.path.join(ROOT, "aws_runs", "rp-test")
        self.assertTrue(os.path.exists(os.path.join(d, "onsite_io500_valid.json")))
        self.assertIn("IO500 score 123.4", r.stdout)
        for c in (("ec2", "terminate-instances"), ("ec2", "delete-placement-group"), ("ec2", "delete-security-group"),
                  ("ec2", "delete-key-pair")):
            self.assertTrue(self.aws_calls(*c), c)
        st = json.load(open(os.path.join(d, "state.json")))
        self.assertTrue(st["down"])
        self.assertEqual(st["instances"], [])
        self.assertEqual(oct(os.stat(os.path.join(d, "ssh_key")).st_mode & 0o777), "0o600")
        # the shipped tree has run.sh and no caches
        import tarfile
        names = tarfile.open(os.path.join(d, "rocepool.tar.gz")).getnames()
        self.assertIn("rocepool/run.sh", names)
        self.assertFalse([n for n in names if "/.bench_cache" in n or "/aws_runs" in n])

    def test_a_private_command_keeps_its_output_on_the_cluster_and_fetches_what_it_names(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "bash private/entry.sh", "--quiet-command",
                          "--fetch", "private_out.tgz", "--fetch", "../etc/passwd", "--fetch", "/etc/shadow",
                          env_extra={"FAKE_SCP_EXTRA": "private_out.tgz"}, run_id="rp-private")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn("  | ", r.stdout, "the command's output is not echoed")
        self.assertIn("command started", r.stdout)
        run_dir = os.path.join(ROOT, "aws_runs", "rp-private")
        self.assertTrue(os.path.exists(os.path.join(run_dir, "private_out.tgz")), "fetched by name")
        scps = [c for c in self.calls(self.ssh_log) if c[0] == "scp"]
        self.assertFalse(any("passwd" in " ".join(c) or "shadow" in " ".join(c) for c in scps),
                         "nothing outside the tree is fetched")
        # the negative twin: without --quiet-command the output is echoed as before
        r2 = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "true", run_id="rp-loud")
        self.assertIn("  | [PASS] io500", r2.stdout)

    def test_a_run_that_outlasts_the_safety_limit_is_fetched_before_the_hosts_power_off(self):
        # the hosts power off --max-hours after boot; following the command until
        # --max-hours after it *started* meant fetching from terminated hosts
        import time
        t0 = time.monotonic()
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "sleep infinity", "--max-hours", "0.06",
                          "--fetch", "private_out.tgz", env_extra={"FAKE_SSH_RUNNING": "1",
                                                                     "FAKE_SCP_EXTRA": "private_out.tgz"},
                          run_id="rp-limit")
        self.assertLess(time.monotonic() - t0, 120, "stopped following at the margin, not at 0.06 h after start")
        self.assertNotEqual(r.returncode, 0, "no exit code: not a success")
        self.assertIn("no exit code before the hosts' safety limit", r.stdout)
        self.assertTrue(os.path.exists(os.path.join(ROOT, "aws_runs", "rp-limit", "private_out.tgz")),
                        "what the head had is fetched")
        scps = [c for c in self.calls(self.ssh_log) if c[0] == "scp"]
        self.assertTrue(scps and all("ConnectTimeout=10" in c for c in scps),
                        "an unreachable host costs seconds per file, not the TCP connect timeout")
        self.assertTrue(self.aws_calls("ec2", "terminate-instances"), "released as always")

    def test_progress_is_written_back_while_the_command_runs(self):
        # every --progress-every seconds: the head's output and *_progress.json
        # come back into the run directory and the hook publishes them, so a
        # run cut short keeps its partial evidence
        hook_log = os.path.join(self.tmp, "hook.log")
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "long job",
                          "--progress-every", "0.01", "--progress-hook", f"echo \"$RUN_DIR\" >> {hook_log}",
                          env_extra={"FAKE_SSH_RUNNING_POLLS": "4",
                                     "FAKE_SSH_PROGRESS": "aws_run.out\nkvcache_e2e_progress.json\n../x_progress.json",
                                     "FAKE_SCP_EXTRA": "aws_run.out,kvcache_e2e_progress.json"},
                          run_id="rp-progress")
        run_dir = os.path.join(ROOT, "aws_runs", "rp-progress")
        for f in ("aws_run.out", "kvcache_e2e_progress.json", "progress_pulled.json"):
            self.assertTrue(os.path.exists(os.path.join(run_dir, f)), f)
        self.assertEqual(json.load(open(os.path.join(run_dir, "progress_pulled.json")))["files"],
                         ["aws_run.out", "kvcache_e2e_progress.json"], "only names in the tree")
        hooks = open(hook_log).read().split()
        self.assertGreaterEqual(len(hooks), 2, "written back repeatedly, not once")
        self.assertTrue(all(h == run_dir for h in hooks), "the hook is told where the run directory is")
        self.assertIn("progress written back", r.stdout)
        self.assertTrue(self.aws_calls("ec2", "terminate-instances"), "released as always")

    def test_progress_write_back_is_off_for_a_private_command_and_never_fails_the_run(self):
        hook_log = os.path.join(self.tmp, "hook.log")
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "bash private/entry.sh", "--quiet-command",
                          "--progress-every", "0.01", "--progress-hook", f"echo x >> {hook_log}",
                          env_extra={"FAKE_SCP_EXTRA": "aws_run.out"}, run_id="rp-progress-private")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertFalse(os.path.exists(hook_log), "a private run's output stays on the cluster")
        r2 = self.run_tool("--mode", "efa", "--nodes", "2", "--command", "long job",
                           "--progress-every", "0.01", "--progress-hook", "exit 7",
                           env_extra={"FAKE_SSH_RUNNING_POLLS": "3"}, run_id="rp-progress-hookfail")
        self.assertIn("progress hook failed (7)", r2.stdout)
        self.assertEqual(r2.returncode, 0, "a failing hook does not fail the run")

    def test_rxe_mode_sets_up_soft_roce_without_efa(self):
        r = self.run_tool("--mode", "rxe", "--nodes", "2")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        run = self.aws_calls("ec2", "run-instances")[0]
        self.assertNotIn("InterfaceType", run[run.index("--network-interfaces") + 1])
        self.assertEqual(run[run.index("--instance-type") + 1], "c6in.16xlarge")
        setup = [c for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]][0][-1]
        self.assertIn("modprobe rdma_rxe", setup)
        self.assertIn("rdma link add rxe0 type rxe netdev $dev", setup)
        self.assertIn("mtu 9001", setup)
        self.assertNotIn("efa_installer", setup)
        start = next(c for c in self.calls(self.ssh_log) if "run.sh" in c[-1])[-1]
        self.assertNotIn("--quick", start)  # the valid 300 s run

    def test_gpu_mode_one_host_on_the_deep_learning_ami_without_rdma(self):
        r = self.run_tool("--mode", "gpu", "--nodes", "1", "--type", "g6e.2xlarge", "--command", "true",
                          env_extra={"FAKE_AWS_NVME_GB": "450", "FAKE_AWS_NO_EFA": "1", "FAKE_AWS_G_QUOTA": "128",
                                     "FAKE_AWS_SSM_MISSING": "ubuntu-24.04"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("AMI: base-oss-nvidia-driver-gpu-ubuntu-22.04", r.stdout, "24.04 missing: the 22.04 one")
        ssm = [c for c in self.aws_calls("ssm", "get-parameters") if any("deeplearning" in x for x in c)][0]
        self.assertIn("/aws/service/deeplearning/ami/x86_64/base-oss-nvidia-driver-gpu-ubuntu-22.04/latest/ami-id", ssm,
                      "AWS's Deep Learning parameters say x86_64, not Canonical's amd64")
        self.assertFalse(any("/amd64/" in x for x in ssm))
        run = self.aws_calls("ec2", "run-instances")[0]
        self.assertNotEqual(run[run.index("--image-id") + 1], "ami-0123456789abcdef0", "not the plain Ubuntu AMI")
        self.assertNotIn("InterfaceType", run[run.index("--network-interfaces") + 1])
        setup = [c for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]][0][-1]
        self.assertIn("nvidia-smi -L", setup)
        self.assertIn("grep -q nvidia", setup, "Docker must have the NVIDIA runtime")
        self.assertIn("mount --bind /opt/dlami/nvme /nvmedata", setup, "the AMI's NVMe mount is reused")
        self.assertIn("findmnt -rn -S $d", setup, "a mounted instance-store device is never formatted")
        self.assertNotIn("efa_installer", setup)
        self.assertNotIn("rdma_rxe", setup)

    def test_gpu_mode_two_hosts_with_efa_talk_rdma_in_one_placement_group(self):
        # 2 x g6e.8xlarge (one L40S each, EFA): the cluster GPU-prefetch validation
        r = self.run_tool("--mode", "gpu", "--nodes", "2", "--type", "g6e.8xlarge", "--command", "true",
                          env_extra={"FAKE_AWS_G_QUOTA": "64", "FAKE_AWS_VCPUS": "g6e.8xlarge=32"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("gpu hosts with EFA (RDMA between them)", r.stdout)
        run = self.aws_calls("ec2", "run-instances")
        self.assertEqual(len(run), 1)
        nics = json.loads(run[0][run[0].index("--network-interfaces") + 1])
        self.assertEqual(nics[0].get("InterfaceType"), "efa")
        self.assertIn("GroupName", json.loads(run[0][run[0].index("--placement") + 1]))
        setups = [c[-1] for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]]
        self.assertEqual(len(setups), 2)
        for x in setups:
            self.assertIn("nvidia-smi -L", x)
            self.assertIn("fi_info -p efa -t FI_EP_RDM", x, "EFA checked (installed when the AMI lacks it)")
        cmd = [c[-1] for c in self.calls(self.ssh_log) if "PEER_IPS=" in c[-1]]
        self.assertTrue(cmd and "PEER_IPS=172.31.0.2" in cmd[0], cmd)

    def test_gpu_efa_needs_the_placement_group_no_fallback_without_it(self):
        r = self.run_tool("--mode", "gpu", "--nodes", "2", "--type", "g6e.8xlarge",
                          env_extra={"FAKE_AWS_G_QUOTA": "64", "FAKE_AWS_VCPUS": "g6e.8xlarge=32",
                                     "FAKE_AWS_NO_CAPACITY": "g6e.8xlarge@us-east-1a,g6e.8xlarge@us-east-1d"})
        self.assertNotEqual(r.returncode, 0)
        places = [json.loads(c[c.index("--placement") + 1]) for c in self.aws_calls("ec2", "run-instances")]
        self.assertTrue(places and all("GroupName" in x for x in places),
                        "never launched outside the placement group (EFA would not work there)")

    def test_gpu_efa_on_refuses_a_type_without_efa_and_off_keeps_tcp(self):
        r = self.run_tool("--mode", "gpu", "--nodes", "2", "--type", "g6e.2xlarge", "--gpu-efa", "on",
                          env_extra={"FAKE_AWS_NO_EFA": "1", "FAKE_AWS_G_QUOTA": "128"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("has no EFA (--gpu-efa on)", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))
        r = self.run_tool("--mode", "gpu", "--nodes", "2", "--type", "g6e.8xlarge", "--gpu-efa", "off",
                          "--command", "true", env_extra={"FAKE_AWS_G_QUOTA": "64", "FAKE_AWS_VCPUS": "g6e.8xlarge=32"},
                          run_id="rp-test2")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("without EFA (TCP between them)", r.stdout)
        run = self.aws_calls("ec2", "run-instances")[-1]
        self.assertNotIn("InterfaceType", run[run.index("--network-interfaces") + 1])

    def test_gpu_mode_without_a_deep_learning_ami_stops_before_creating_instances(self):
        r = self.run_tool("--mode", "gpu", "--nodes", "1", "--type", "g6e.2xlarge",
                          env_extra={"FAKE_AWS_NO_EFA": "1", "FAKE_AWS_G_QUOTA": "128",
                                     "FAKE_AWS_SSM_MISSING": "deeplearning"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("no Deep Learning Base AMI", r.stdout + r.stderr)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))

    def test_local_nvme_is_assembled_and_mounted(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--quick", env_extra={"FAKE_AWS_NVME_GB": "30000"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        setup = [c for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]][0][-1]
        self.assertIn("mdadm --create $md --run --level=0", setup)
        self.assertIn("raid0 /dev/md0", setup)
        self.assertIn("Instance Storage", setup)       # the instance store only, never the EBS disk
        self.assertIn("mount -o noatime $dev /nvmedata", setup)
        self.assertIn("xfs_layout", setup)              # the default; raw on request (tests/test_nvme_layout.py)
        # and without local NVMe, none of it
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--quick", run_id="rp-test2")
        setup = [c for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]][-1][-1]
        self.assertNotIn("mdadm", setup)

    def test_type_without_efa_is_refused_and_nothing_left_behind(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--type", "m5.large", env_extra={"FAKE_AWS_NO_EFA": "1"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("has no EFA", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))
        self.assertFalse(self.aws_calls("ec2", "create-security-group"))

    def test_low_vcpu_quota_stops_before_creating_anything(self):
        r = self.run_tool("--mode", "rxe", "--nodes", "3", env_extra={"FAKE_AWS_VCPU_QUOTA": "64"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("vCPU quota", r.stdout)
        self.assertIn("--desired-value 384", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "create-key-pair"))
        self.assertFalse(self.aws_calls("ec2", "run-instances"))

    def test_two_network_cards_get_an_efa_only_interface_each(self):
        """hpc6id.32xlarge: 200 Gb/s only with an EFA on each of its 2 cards"""
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--type", "hpc6id.32xlarge", "--quick",
                          env_extra={"FAKE_AWS_CARDS": "2", "FAKE_AWS_HPC_QUOTA": "640"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        run = self.aws_calls("ec2", "run-instances")[0]
        nics = json.loads(run[run.index("--network-interfaces") + 1])
        self.assertEqual([(n["NetworkCardIndex"], n["DeviceIndex"], n["InterfaceType"]) for n in nics],
                         [(0, 0, "efa"), (1, 0, "efa-only")])
        # AWS refuses a public IP at launch with several interfaces: an Elastic
        # IP per instance on its primary interface, released at the end
        self.assertTrue(all("AssociatePublicIpAddress" not in n for n in nics))
        allocs = self.aws_calls("ec2", "allocate-address")
        self.assertEqual(len(allocs), 2)
        assoc = self.aws_calls("ec2", "associate-address")
        self.assertEqual([c[c.index("--network-interface-id") + 1] for c in assoc], ["eni-0-0", "eni-1-0"])
        released = [c[c.index("--allocation-id") + 1] for c in self.aws_calls("ec2", "release-address")]
        self.assertEqual(sorted(released), sorted(c[c.index("--allocation-id") + 1] for c in assoc))
        self.assertTrue(all(n["SubnetId"] == nics[0]["SubnetId"] and n["Groups"] == ["sg-1"] for n in nics))
        self.assertIn("2 EFA interfaces per instance", r.stdout)
        # the HPC quota was the one checked
        q = self.aws_calls("service-quotas", "get-service-quota")
        self.assertEqual(q[0][q[0].index("--quota-code") + 1], "L-F7808C92")

    def test_too_few_elastic_ips_stops_before_creating_anything(self):
        r = self.run_tool("--mode", "efa", "--nodes", "6", "--type", "hpc6id.32xlarge",
                          env_extra={"FAKE_AWS_CARDS": "2", "FAKE_AWS_HPC_QUOTA": "5000", "FAKE_AWS_EIP_QUOTA": "5",
                                     "FAKE_AWS_EIPS_USED": "1"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("need 6 Elastic IPs; the quota is 5 with 1 allocated", r.stdout)
        self.assertIn("--quota-code L-0263D0A3 --desired-value 7", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))
        self.assertFalse(self.aws_calls("ec2", "allocate-address"))

    def test_one_card_keeps_one_interface(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--quick")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        run = self.aws_calls("ec2", "run-instances")[0]
        nics = json.loads(run[run.index("--network-interfaces") + 1])
        self.assertEqual(len(nics), 1)
        self.assertTrue(nics[0]["AssociatePublicIpAddress"])
        self.assertFalse(self.aws_calls("ec2", "allocate-address"))

    def test_hpc_quota_too_low_stops_before_creating_anything(self):
        r = self.run_tool("--mode", "efa", "--nodes", "6", "--type", "hpc6id.32xlarge",
                          env_extra={"FAKE_AWS_CARDS": "2", "FAKE_AWS_HPC_QUOTA": "0"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("vCPU quota for on-demand HPC instances is 0", r.stdout)
        self.assertIn("--quota-code L-F7808C92 --desired-value 768", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))

    def test_g_quota_too_low_stops_before_creating_anything(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", "--type", "g6e.8xlarge",
                          env_extra={"FAKE_AWS_G_QUOTA": "0"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("vCPU quota for on-demand G and VT instances is 0", r.stdout)
        self.assertIn("--quota-code L-DB2E81BA --desired-value 256", r.stdout)
        self.assertFalse(self.aws_calls("ec2", "run-instances"))

    def test_quota_codes_per_family(self):
        sys.path.insert(0, os.path.join(ROOT, "tools"))
        try:
            import aws_cluster
        finally:
            sys.path.pop(0)
        for itype, code in (("c6in.32xlarge", "L-1216C47A"), ("hpc6id.32xlarge", "L-F7808C92"),
                            ("g6e.8xlarge", "L-DB2E81BA"), ("g4dn.xlarge", "L-DB2E81BA"),
                            ("vt1.3xlarge", "L-DB2E81BA"), ("p5.48xlarge", "L-417A185B")):
            self.assertEqual(aws_cluster.quota_for(itype)[0], code, itype)

    def test_az_without_capacity_moves_to_the_next(self):
        r = self.run_tool("--mode", "efa", "--nodes", "2", env_extra={"FAKE_AWS_NO_CAPACITY": "us-east-1a"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        runs = self.aws_calls("ec2", "run-instances")
        self.assertEqual([json.loads(c[c.index("--placement") + 1])["AvailabilityZone"] for c in runs],
                         ["us-east-1a", "us-east-1d"])
        nic = json.loads(runs[1][runs[1].index("--network-interfaces") + 1])[0]
        self.assertEqual(nic["SubnetId"], "subnet-d")
        self.assertIn("no c6in.32xlarge capacity in us-east-1a", r.stdout)

    def test_no_capacity_anywhere_fails_clearly_and_releases(self):
        r = self.run_tool("--mode", "rxe", "--nodes", "2", env_extra={"FAKE_AWS_NO_CAPACITY": "us-east-1a,us-east-1d"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("no capacity for 2 x c6in.16xlarge", r.stdout)
        # rxe: each AZ with the placement group, then each without
        runs = self.aws_calls("ec2", "run-instances")
        self.assertEqual([("GroupName" in json.loads(c[c.index("--placement") + 1])) for c in runs],
                         [True, True, False, False])
        for c in (("ec2", "delete-placement-group"), ("ec2", "delete-security-group"), ("ec2", "delete-key-pair")):
            self.assertTrue(self.aws_calls(*c), c)

    def test_failure_after_launch_still_releases(self):
        # a setup that never says SETUP_OK: instances exist, so they must be terminated
        bad = os.path.join(self.bin, "ssh")
        os.unlink(bad)
        with open(bad, "w") as f:
            f.write(f"#!/bin/sh\necho \"$@\" >> {self.ssh_log}.raw\ncase \"$*\" in *cloud-init*) echo up;; esac\n"
                    "exit 0\n")
        os.chmod(bad, 0o755)
        r = self.run_tool("--mode", "efa", "--nodes", "2")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("setup failed", r.stdout)
        self.assertTrue(self.aws_calls("ec2", "terminate-instances"))
        self.assertTrue(self.aws_calls("ec2", "delete-security-group"))

    def test_keep_then_down(self):
        r = self.run_tool("--mode", "rxe", "--nodes", "2", "--keep", run_id="rp-keep")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertFalse(self.aws_calls("ec2", "terminate-instances"))
        self.assertIn("down --run-id rp-keep", r.stdout)
        env = dict(os.environ, FAKE_AWS_LOG=self.aws_log, FAKE_SSH_LOG=self.ssh_log)
        lst = subprocess.run([sys.executable, TOOL, "list"], capture_output=True, text=True, env=env)
        self.assertIn("rp-keep", lst.stdout)
        d = subprocess.run([sys.executable, TOOL, "down", "--run-id", "rp-keep", "--aws", os.path.join(self.bin, "aws"),
                            "--poll", "0"], capture_output=True, text=True, env=env)
        self.assertEqual(d.returncode, 0, d.stdout + d.stderr)
        term = self.aws_calls("ec2", "terminate-instances")[0]
        self.assertEqual(term[term.index("--instance-ids") + 1:term.index("--instance-ids") + 3], ["i-0000", "i-0001"])


    # ---- GPU hosts joined to an EFA cluster (--gpu-type / --gpu-nodes) -------------
    GPU = ("--mode", "efa", "--nodes", "2", "--type", "c6in.32xlarge", "--gpu-type", "g6e.12xlarge",
           "--gpu-nodes", "1", "--command", "true")
    GPU_ENV = {"FAKE_AWS_G_QUOTA": "128", "FAKE_AWS_VCPUS": "g6e.12xlarge=48"}

    def launches(self):
        out = []
        for c in self.aws_calls("ec2", "run-instances"):
            out.append({"type": c[c.index("--instance-type") + 1], "image": c[c.index("--image-id") + 1],
                        "placement": json.loads(c[c.index("--placement") + 1]),
                        "nics": json.loads(c[c.index("--network-interfaces") + 1]),
                        "count": int(c[c.index("--count") + 1])})
        return out

    def test_gpu_hosts_join_the_efa_cluster_in_its_zone_and_placement_group(self):
        r = self.run_tool(*self.GPU, env_extra=self.GPU_ENV)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        gpu, storage = self.launches()
        self.assertEqual((gpu["type"], gpu["count"], storage["type"], storage["count"]),
                         ("g6e.12xlarge", 1, "c6in.32xlarge", 2), "the GPU group first: its capacity is scarcer")
        self.assertNotEqual(gpu["image"], "ami-0123456789abcdef0", "GPU hosts on the Deep Learning AMI")
        self.assertEqual(storage["image"], "ami-0123456789abcdef0")
        self.assertEqual(gpu["placement"], storage["placement"], "same AZ, same cluster placement group")
        self.assertIn("GroupName", gpu["placement"])
        self.assertEqual(gpu["nics"][0].get("InterfaceType"), "efa", "GPU hosts reach the pool over EFA")
        setups = [c[-1] for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]]
        g = [x for x in setups if "nvidia-smi -L" in x]
        self.assertEqual(len(g), 1)
        self.assertIn("fi_info -p efa", g[0], "EFA checked on the GPU host")
        self.assertEqual(sum("efa_installer.sh -y >/tmp/efa_install.log 2>&1 || (tail" in x and "nvidia-smi" not in x
                             for x in setups), 2, "storage hosts set up as before")
        self.assertFalse(any("--skip-kmod" in x for x in setups), "an EFA cluster installs EFA as before")
        cmd = [c[-1] for c in self.calls(self.ssh_log) if "GPU_IPS=" in c[-1]]
        self.assertTrue(cmd and "GPU_IPS=172.31.0.1" in cmd[0], cmd)
        self.assertIn("HEAD_IP=172.31.0.2 PEER_IPS=172.31.0.3 ", cmd[0], "head and peers are the storage hosts only")
        keyed = [c for c in self.calls(self.ssh_log) if "grep -qF" in c[-1] and "ssh-keygen" not in c[-1]]
        self.assertEqual(len(keyed), 3, "the head's key on both storage hosts and the GPU host")
        term = self.aws_calls("ec2", "terminate-instances")
        self.assertEqual(sorted(term[-1][term[-1].index("--instance-ids") + 1:][:3]),
                         ["i-0000", "i-1000", "i-1001"], "everything released at the end")
        self.assertIn("gpu0_kernel.txt", r.stdout, "the GPU host's kernel log is fetched")

    def test_a_zone_without_gpu_capacity_is_skipped_for_both_groups(self):
        r = self.run_tool(*self.GPU, env_extra={**self.GPU_ENV, "FAKE_AWS_NO_CAPACITY": "g6e.12xlarge@us-east-1a"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        zones = [(l["type"], l["placement"]["AvailabilityZone"]) for l in self.launches()]
        self.assertEqual(zones, [("g6e.12xlarge", "us-east-1a"), ("g6e.12xlarge", "us-east-1d"),
                                 ("c6in.32xlarge", "us-east-1d")])

    def test_storage_that_does_not_fit_rolls_back_the_gpu_group_and_moves_on(self):
        r = self.run_tool(*self.GPU, env_extra={**self.GPU_ENV, "FAKE_AWS_NO_CAPACITY": "c6in.32xlarge@us-east-1a"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        zones = [(l["type"], l["placement"]["AvailabilityZone"]) for l in self.launches()]
        self.assertEqual(zones, [("g6e.12xlarge", "us-east-1a"), ("c6in.32xlarge", "us-east-1a"),
                                 ("g6e.12xlarge", "us-east-1d"), ("c6in.32xlarge", "us-east-1d")])
        first = self.aws_calls("ec2", "terminate-instances")[0]
        self.assertEqual(first[first.index("--instance-ids") + 1:][:1], ["i-0000"],
                         "the GPU host launched in us-east-1a is released before trying us-east-1d")
        self.assertIn("releasing i-0000", r.stdout)

    def test_no_zone_for_both_fails_clearly_and_releases_everything(self):
        r = self.run_tool(*self.GPU, env_extra={**self.GPU_ENV,
                                                "FAKE_AWS_NO_CAPACITY": "c6in.32xlarge@us-east-1a,c6in.32xlarge@us-east-1d"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("no capacity for 1 x g6e.12xlarge + 2 x c6in.32xlarge", r.stdout)
        launched = {c[c.index("--instance-ids") + 1] for c in self.aws_calls("ec2", "terminate-instances")}
        self.assertTrue({"i-0000", "i-2000"} <= launched, "both GPU hosts it launched are released")

    def test_gpu_hosts_beside_tcp_storage_hosts_need_no_efa(self):
        """--mode rxe: a memory host and a GPU host of small types without EFA (r6in.2xlarge +
        g6e.2xlarge); the pool runs over TCP, nothing asks for or sets up EFA"""
        r = self.run_tool("--mode", "rxe", "--nodes", "1", "--type", "r6in.2xlarge", "--gpu-type", "g6e.2xlarge",
                          "--gpu-nodes", "1", "--command", "true",
                          env_extra={"FAKE_AWS_G_QUOTA": "64", "FAKE_AWS_VCPUS": "g6e.2xlarge=8,r6in.2xlarge=8",
                                     "FAKE_AWS_NO_EFA": "g6e.2xlarge,r6in.2xlarge"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        gpu, storage = self.launches()
        self.assertEqual((gpu["type"], storage["type"]), ("g6e.2xlarge", "r6in.2xlarge"))
        self.assertEqual(gpu["placement"]["AvailabilityZone"], storage["placement"]["AvailabilityZone"])
        self.assertTrue(all("InterfaceType" not in n for x in (gpu, storage) for n in x["nics"]), "no EFA interface")
        setups = [c[-1] for c in self.calls(self.ssh_log) if "ROCEPOOL_SETUP" in c[-1]]
        g = [x for x in setups if "nvidia-smi -L" in x]
        self.assertEqual(len(g), 1)
        self.assertNotIn("fi_info -p efa", g[0], "no EFA on the GPU host")
        self.assertTrue(any("rdma_rxe" in x for x in setups if "nvidia-smi" not in x), "the storage host as in rxe mode")
        self.assertIn("(gpu g6e.2xlarge, TCP)", r.stdout)
        # the pool between them is libfabric over tcp: its user-space part on both hosts (gt-43)
        self.assertEqual(len(setups), 2)
        for x in setups:
            self.assertIn("efa_installer.sh -y --skip-kmod", x)
            self.assertIn("fi_info -p tcp", x)
        cmd = [c[-1] for c in self.calls(self.ssh_log) if "GPU_IPS=" in c[-1]]
        self.assertTrue(cmd and "GPU_IPS=172.31.0.1" in cmd[0], cmd)

    def test_gpu_hosts_need_a_storage_mode_efa_where_asked_and_their_own_quota_before_anything_is_created(self):
        r = self.run_tool("--mode", "gpu", "--nodes", "1", "--type", "c6in.16xlarge", "--gpu-type", "g6e.12xlarge",
                          "--gpu-nodes", "1",
                          env_extra=self.GPU_ENV)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("use --mode efa", r.stdout)
        self.assertEqual(self.aws_calls("ec2", "run-instances"), [])
        r = self.run_tool(*self.GPU, env_extra={**self.GPU_ENV, "FAKE_AWS_NO_EFA": "g6e.12xlarge"}, run_id="rp-test3")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("g6e.12xlarge has no EFA", r.stdout, "--mode efa still needs EFA on the GPU hosts")
        self.assertEqual(self.aws_calls("ec2", "run-instances"), [])
        r = self.run_tool(*self.GPU, env_extra={**self.GPU_ENV, "FAKE_AWS_G_QUOTA": "32"}, run_id="rp-test2")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("vCPU quota for on-demand G and VT instances is 32, this run needs 48", r.stdout)
        self.assertEqual(self.aws_calls("ec2", "run-instances"), [])

class SurveyTests(unittest.TestCase):
    """run --survey: free -- queries and dry runs only, nothing is created"""
    setUp, tearDown = AwsClusterTests.setUp, AwsClusterTests.tearDown
    run_tool, calls, aws_calls = AwsClusterTests.run_tool, AwsClusterTests.calls, AwsClusterTests.aws_calls
    TWO = ("--mode", "rxe", "--nodes", "1", "--type", "r6in.2xlarge", "--gpu-type", "g6e.2xlarge", "--gpu-nodes", "1",
           "--survey")
    ENV = {"FAKE_AWS_G_QUOTA": "64", "FAKE_AWS_VCPUS": "g6e.2xlarge=8,r6in.2xlarge=8",
           "FAKE_AWS_NO_EFA": "g6e.2xlarge,r6in.2xlarge", "FAKE_AWS_GPU": "g6e.2xlarge=L40S:46068",
           "FAKE_AWS_BW": "g6e.2xlarge=5:20,r6in.2xlarge=12.5:40"}
    CREATING = ("create-key-pair", "create-security-group", "create-placement-group", "terminate-instances",
                "allocate-address")

    def created(self):
        made = [c for c in self.calls(self.aws_log) if any(x in c for x in self.CREATING)]
        made += [c for c in self.aws_calls("ec2", "run-instances") if "--dry-run" not in c]
        return made

    def survey_doc(self, run_id):
        return json.load(open(os.path.join(ROOT, "aws_runs", run_id, "survey.json")))

    def test_the_survey_reports_every_group_and_creates_nothing(self):
        r = self.run_tool(*self.TWO, env_extra=self.ENV, run_id="rp-survey1")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.created(), [], "a survey creates nothing")
        d = self.survey_doc("rp-survey1")
        g, st = d["groups"]["gpu"], d["groups"]["storage"]
        self.assertEqual(g["gpus"], [{"name": "NVIDIA L40S", "count": 1, "memory_mib": 46068}])
        self.assertEqual((g["baseline_gbps"], g["peak_gbps"], st["baseline_gbps"]), (5.0, 20.0, 12.5))
        self.assertEqual(g["setup"]["libfabric_from"], "EFA installer, user space only (--skip-kmod)")
        self.assertTrue(st["setup"]["rxe"] and st["setup"]["libfabric"])
        self.assertEqual((g["dry_run"], st["dry_run"]), ("ok", "ok"))
        self.assertTrue(g["ami"]["name"])
        self.assertEqual(d["status"], "PASS")
        self.assertIn("sustained 5.0, burst 20.0 Gbit/s", r.stdout)

    def test_unmet_needs_and_a_refused_dry_run_fail_the_survey(self):
        r = self.run_tool(*self.TWO, "--need-gpu-mem-gib", "80", "--need-gbps", "10",
                          env_extra={**self.ENV, "FAKE_AWS_DRYRUN_DENY": "1"}, run_id="rp-survey2")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertEqual(self.created(), [])
        why = "\n".join(self.survey_doc("rp-survey2")["problems"])
        self.assertIn("gpu: g6e.2xlarge has 45.0 GPU memory GiB, needs 80.0", why)
        self.assertIn("gpu: g6e.2xlarge has 5.0 sustained network Gbit/s, needs 10.0", why)
        self.assertIn("UnauthorizedOperation", why)

    def test_an_rxe_cluster_without_gpu_hosts_installs_no_libfabric(self):
        r = self.run_tool("--mode", "rxe", "--nodes", "2", "--survey", "--need-libfabric", run_id="rp-survey3")
        self.assertEqual(r.returncode, 1)
        self.assertIn("would not install libfabric", "\n".join(self.survey_doc("rp-survey3")["problems"]))


class AptRetryTests(unittest.TestCase):
    """the setup script's apt helpers (aws_cluster.APT_FUNCS), run by bash against a fake
    apt-get that fails while the sources still name the region's EC2 mirror (gt-42: 503s)"""

    def run_script(self, fail_until_switch: bool):
        sys.path.insert(0, os.path.join(ROOT, "tools"))
        import aws_cluster
        with tempfile.TemporaryDirectory() as td:
            src = os.path.join(td, "ubuntu.sources")
            with open(src, "w") as f:
                f.write("Types: deb\nURIs: http://us-east-2.ec2.archive.ubuntu.com/ubuntu/\nSuites: noble\n")
            bindir = os.path.join(td, "bin")
            os.mkdir(bindir)
            with open(os.path.join(bindir, "sudo"), "w") as f:
                f.write('#!/bin/bash\nexec "$@"\n')
            with open(os.path.join(bindir, "apt-get"), "w") as f:
                f.write("#!/bin/bash\necho \"$*\" >> %s/calls\n" % td +
                        ("grep -q ec2.archive %s && [[ \" $* \" == *' install '* ]] && exit 100\n" % src
                         if fail_until_switch else "") + "exit 0\n")
            for x in ("sudo", "apt-get"):
                os.chmod(os.path.join(bindir, x), 0o755)
            funcs = aws_cluster.APT_FUNCS.replace("/etc/apt/sources.list /etc/apt/sources.list.d/*.sources "
                                                  "/etc/apt/sources.list.d/*.list", src)
            script = "set -euo pipefail\n" + funcs + "\napt_update\napt_install gcc make\necho DONE\n"
            r = subprocess.run(["bash", "-c", script], capture_output=True, text=True,
                               env=dict(os.environ, PATH=bindir + ":" + os.environ["PATH"]), timeout=120)
            with open(os.path.join(td, "calls")) as f:
                calls = f.read().splitlines()
            with open(src) as f:
                sources = f.read()
        return r, calls, sources

    def test_a_clean_install_does_not_touch_the_sources(self):
        r, calls, sources = self.run_script(False)
        self.assertIn("DONE", r.stdout, r.stderr)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all("Acquire::Retries=5" in c for c in calls))
        self.assertIn("ec2.archive.ubuntu.com", sources)

    def test_a_failing_mirror_is_replaced_and_the_install_goes_again(self):
        r, calls, sources = self.run_script(True)
        self.assertIn("DONE", r.stdout, r.stderr)
        self.assertIn("switching to archive.ubuntu.com", r.stderr)
        self.assertIn("URIs: http://archive.ubuntu.com/ubuntu/", sources)
        self.assertEqual(sum(" install " in f" {c} " for c in calls), 2)


if __name__ == "__main__":
    unittest.main()
