"""tools/aws_exiom_usb4.py without AWS: the spec of a job and the sealed hand-overs through a git
remote (the test plan itself and its verdicts are tested in exiom-native-fiber)."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import aws_exiom_usb4 as x  # noqa: E402

class Spec(unittest.TestCase):
    def test_spec(self):
        self.assertEqual(x.parse_spec("start"), dict(kind="start", soak=24.0))
        self.assertEqual(x.parse_spec("start:soak=0.25"), dict(kind="start", soak=0.25))
        self.assertEqual(x.parse_spec("start:soak=0"), dict(kind="start", soak=0.0))
        self.assertEqual(x.parse_spec("watch:gh-123"), dict(kind="watch", chain="gh-123"))
        for bad in ("watch:../x", "start:soak=30", "start:x=1", "go"):
            with self.assertRaises(ValueError):
                x.parse_spec(bad)


class Handover(unittest.TestCase):
    """receive() (a job) against owner_seal() (the owner), through a bare repository."""

    def test_start_bundle(self):
        td = Path(tempfile.mkdtemp())
        try:
            bare = td / "remote.git"
            subprocess.run(["git", "init", "-q", "--bare", str(bare)], check=True)
            os.environ["REMOTE_URL"] = str(bare)
            pkg = td / "eXiom_USB4_Linux_Test_RC4.zip"
            pkg.write_bytes(os.urandom(4096))
            owner = td / "owner"
            import aws_private_bundle as apb
            pub = apb.keygen(owner)
            args = x.main.__defaults__  # noqa: F841
            a = type("A", (), dict(remote=str(bare), run_id="gh-1", wait_minutes=1, package=str(pkg),
                                    reply_pub=str(pub)))()
            t = threading.Thread(target=x.owner_seal, args=(a,))
            t.start()
            inbox = x.receive("gh-1", td / "job" / "inbox", wait_minutes=1)
            t.join(60)
            self.assertEqual(inbox.name, "start")
            self.assertEqual((inbox / pkg.name).read_bytes(), pkg.read_bytes())
            self.assertEqual((inbox / "reply.pub.pem").read_bytes(), pub.read_bytes())
            # Both branches are gone once the bundle is in.
            out = subprocess.run(["git", "ls-remote", str(bare)], capture_output=True, text=True).stdout
            self.assertNotIn("aws-private", out)
        finally:
            os.environ.pop("REMOTE_URL", None)
            shutil.rmtree(td)

    def test_evidence_sealed_for_owner(self):
        td = Path(tempfile.mkdtemp())
        try:
            import aws_private_bundle as apb
            owner = td / "owner"
            pub = apb.keygen(owner)
            box = td / "evidence"
            (box / "plain").mkdir(parents=True)
            (box / "plain" / "steps.jsonl").write_text("{}\n")
            (box / "ssh_key").write_text("KEY")
            apb.seal_as(box, "evidence", pub, td / "out" / "evidence")
            blob = (td / "out" / "evidence.tar.enc").read_bytes()
            self.assertNotIn(b"KEY", blob)
            apb.unseal(td / "out" / "evidence", owner / "key.pem", td / "open")
            self.assertEqual((td / "open" / "evidence" / "ssh_key").read_text(), "KEY")
        finally:
            shutil.rmtree(td)


if __name__ == "__main__":
    unittest.main()
