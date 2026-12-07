#!/usr/bin/env python3
"""T04 on AWS: the package's three-cycle link test (usb4_replug_burst.py) over Ethernet/RXE, the
cable pulled by this script instead of a person.

usb4_replug_burst.exercise() runs unchanged, with two substitutions only:

- its preflight check is the package's own check() in "dual" mode (an ENA interface, not
  thunderbolt-net); every other check (RXE device ACTIVE on the interface, RoCE v2 GID of the local
  address, route to the peer through the interface) is the package's;
- its prompt (Enter to start) is answered by this script, which then takes the test interface
  down and up three times (`ip link set`), on the host the test runs on: the carrier the package
  watches is that interface's.

Each cycle: link down; held down until the package reports an I/O error (an existing QP failed)
or --hold-max seconds; link up; wait for the package's CYCLE_READ_OK before the next cycle. Every
event goes to the JSONL file (the package's events and this script's LINK_SET_DOWN/LINK_SET_UP).
Needs root (ip link). Nothing else on the network is changed.

    sudo burst_dual.py --local A --peer B --net t0 --dev rxet0 --output t04.jsonl
"""
import argparse
import builtins
import json
import subprocess
import sys
import threading
import time
from pathlib import Path


class Driver:
    def __init__(self, net, hold_max, settle, link=None):
        self.net = net
        self.hold_max = hold_max
        self.settle = settle
        self.link = link or self.ip_link
        self.events = []
        self.cond = threading.Condition()
        self.go = threading.Event()
        self.stopped = threading.Event()
        self.error = None

    def ip_link(self, state):
        subprocess.run(["ip", "link", "set", "dev", self.net, state], check=True, timeout=30)

    def seen(self, event, **fields):
        with self.cond:
            self.events.append((event, fields))
            self.cond.notify_all()

    def wait_for(self, predicate, timeout):
        deadline = time.monotonic() + timeout
        with self.cond:
            while True:
                for i, (event, fields) in enumerate(self.events):
                    if predicate(event, fields):
                        del self.events[:i + 1]
                        return event, fields
                left = deadline - time.monotonic()
                if left <= 0:
                    return None
                self.cond.wait(left)

    def answer_prompt(self, prompt=""):
        """Stands for the person pressing Enter: starts the cable cycles."""
        self.go.set()
        return ""

    def cycles(self, record, n=3, window=90):
        self.go.wait()
        if self.stopped.is_set():
            return
        time.sleep(self.settle)
        try:
            for cycle in range(1, n + 1):
                if self.stopped.is_set():
                    return
                self.link("down")
                record("LINK_SET_DOWN", cycle=cycle)
                if not self.wait_for(lambda e, f: e == "LINK_DOWN", 10):
                    record("DRIVER_NOTE", cycle=cycle, note="no LINK_DOWN seen within 10 s")
                # Held down until an existing QP fails (the package's IO_RETRY) or hold_max.
                got = self.wait_for(lambda e, f: e == "IO_RETRY", self.hold_max)
                if not got:
                    record("DRIVER_NOTE", cycle=cycle, note=f"no I/O error within {self.hold_max} s of link down")
                self.link("up")
                record("LINK_SET_UP", cycle=cycle)
                if not self.wait_for(lambda e, f: e == "CYCLE_READ_OK" and f.get("cycle") == cycle, window):
                    record("DRIVER_NOTE", cycle=cycle, note="no CYCLE_READ_OK: stopping the cycles")
                    return
        except Exception as error:   # The link is left up whatever happens.
            self.error = error
            record("DRIVER_ERROR", error=str(error))
        finally:
            try:
                self.link("up")
            except Exception:
                pass


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--local", required=True)
    p.add_argument("--peer", required=True)
    p.add_argument("--net", required=True)
    p.add_argument("--dev", required=True)
    p.add_argument("--port", type=int, default=19980)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--hold-max", type=float, default=16,
                   help="longest a link stays down waiting for an existing QP to fail (s)")
    p.add_argument("--settle", type=float, default=1.0)
    a = p.parse_args(argv)

    import usb4_pool
    import usb4_replug_burst as burst

    package_check = usb4_pool.check

    def check_dual(net, dev, local, peer, mode="usb4"):
        return package_check(net, dev, local, peer, "dual")

    burst.check = check_dual
    driver = Driver(a.net, a.hold_max, a.settle)
    builtins.input = driver.answer_prompt
    lock = threading.Lock()
    with a.output.open("x", encoding="utf-8", buffering=1) as log:
        def record(event, **fields):
            row = json.dumps(dict(event=event, unix_time=time.time(), **fields), ensure_ascii=False)
            with lock:
                log.write(row + "\n")
                print(row, flush=True)
            driver.seen(event, **fields)

        record("HARNESS", note="AWS Ethernet/RXE equivalent of usb4_replug_burst.py: link cycled by ip link",
               net=a.net, hold_max=a.hold_max)
        t = threading.Thread(target=driver.cycles, args=(record,), daemon=True)
        t.start()
        try:
            burst.exercise(a, record)
            code = 0
        except (OSError, RuntimeError, AssertionError, subprocess.SubprocessError,
                EOFError, KeyboardInterrupt, KeyError, TimeoutError) as error:
            record("FAIL", error=str(error) or type(error).__name__)
            code = 1
        driver.stopped.set()
        driver.go.set()
        t.join(timeout=120)
        try:
            driver.link("up")
        except Exception:
            pass
    return code


if __name__ == "__main__":
    sys.exit(main())
