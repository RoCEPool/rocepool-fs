#!/usr/bin/env python3
"""Repeat one read load of the eXiom USB4 test package (default 16 QP x 16 MiB) and say, for every
attempt that fails, in which phase it failed: connect (a new QP), lease (the lease RPC), transfer
(the RDMA READ and its completion), release (the release RPC or the wait for the leases to return
to their baseline), prefetch, or checksum.

Run from the package's extensions/exiom_usb4 directory (it imports hardware_acceptance and
native_endpoint from there) against a fixture server started with --fixture-writes:

    hot_repeat.py --local A --peer B --net t0 --dev rxet0 --repeats 5 --sustain-seconds 0
    hot_repeat.py ... --repeats 3 --sustain-seconds 60

One JSON line per attempt (and one for the set-up and one summary) on stdout.
"""
import argparse
import json
import random
import sys
import threading
import time
import traceback
import uuid


def emit(**row):
    print(json.dumps(row, sort_keys=True), flush=True)


class Phases:
    """The phase each thread is in, from wrappers around the package's Client."""

    def __init__(self):
        self.local = threading.local()
        self.first = None
        self.lock = threading.Lock()

    def set(self, phase):
        self.local.phase = phase

    def get(self):
        return getattr(self.local, "phase", "setup")

    def failed(self, error):
        with self.lock:
            if self.first is None:
                self.first = dict(phase=self.get(), error=str(error)[:500], type=type(error).__name__,
                                  at=time.time())

    def reset(self):
        with self.lock:
            self.first = None


RPC_PHASE = {"lease": "lease", "release": "release", "prefetch": "prefetch", "status": "release",
             "stage": "write", "commit": "write"}


def instrument(client_class, phases):
    """Wrap Client.__init__, rpc and move so a failure carries its phase."""
    init, rpc, move = client_class.__init__, client_class.rpc, client_class.move

    def wrapped_init(self, *a, **k):
        phases.set("connect")
        try:
            return init(self, *a, **k)
        except BaseException as error:
            phases.failed(error)
            raise

    def wrapped_rpc(self, **request):
        phases.set(RPC_PHASE.get(request.get("op"), "rpc"))
        try:
            return rpc(self, **request)
        except BaseException as error:
            # A busy cache or a full queue is retried by the package itself: not a failure.
            if not any(t in str(error) for t in ("cache busy", "queue full", "evicted")):
                phases.failed(error)
            raise

    def wrapped_move(self, *a, **k):
        phases.set("transfer")
        try:
            return move(self, *a, **k)
        except BaseException as error:
            phases.failed(error)
            raise

    client_class.__init__, client_class.rpc, client_class.move = wrapped_init, wrapped_rpc, wrapped_move


def classify(error, first):
    """The phase of an attempt's failure: the first failing call, else from the error itself."""
    text = str(error)
    if "mismatch" in text:
        return "checksum"
    if "did not return" in text:
        return "release"
    if first:
        return first["phase"]
    return "unknown"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for flag in ("local", "peer", "net", "dev"):
        p.add_argument("--" + flag, required=True)
    p.add_argument("--port", type=int, default=19980)
    p.add_argument("--qps", type=int, default=16)
    p.add_argument("--size", type=int, default=16 << 20)
    p.add_argument("--buffers", type=int, choices=[2, 3, 4], default=2)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--sustain-seconds", type=float, default=0,
                   help="0: the package's own load (buffers x 2 reads a QP); else read for this long")
    p.add_argument("--attempt-timeout", type=float, default=600)
    a = p.parse_args(argv)

    import hardware_acceptance as ha
    from native_endpoint import Client, Native
    from usb4_pool import check

    phases = Phases()
    instrument(Client, phases)
    check(a.net, a.dev, a.local, a.peer, "dual")
    native = Native(a.local, a.peer, a.dev)
    conn = Client(native, f"{a.peer}:{a.port}")
    baseline = conn.rpc(op="status")
    if baseline["leases"]:
        raise SystemExit("the fixture server is in use (leases outstanding)")
    name = f"hot-{uuid.uuid4().hex}"
    data = bytearray(random.Random(a.size).randbytes(max(a.size, a.size * 2)))
    conn.write(name, data)
    if conn.read(name, 0, a.size) != bytes(data[:a.size]):
        raise SystemExit("set-up write/readback mismatch")
    emit(test="hot_setup", status="PASS", file=name, bytes=len(data), instance_id=baseline.get("instance_id"),
         qps=a.qps, size=a.size, buffers=a.buffers, sustain_seconds=a.sustain_seconds)
    failures = 0
    for attempt in range(1, a.repeats + 1):
        phases.reset()
        started = time.time()
        row = dict(test="hot_attempt", attempt=attempt, qps=a.qps, size=a.size, sustain_seconds=a.sustain_seconds,
                   started=started)
        result = {}

        def body():
            until = time.monotonic() + a.sustain_seconds if a.sustain_seconds else None
            try:
                ha.run_reads(a, native, name, data, a.qps, a.size, until=until)
                phases.set("release")
                ha.wait_baseline(conn, baseline["leases"])
                result["ok"] = True
            except BaseException as error:
                result["error"] = error
                result["trace"] = traceback.format_exc()[-1500:]

        t = threading.Thread(target=body, daemon=True)
        t.start()
        t.join(a.attempt_timeout)
        row["seconds"] = time.time() - started
        if t.is_alive():
            row.update(status="FAIL", phase=(phases.first or {}).get("phase", "hung"),
                       error=f"attempt still running after {a.attempt_timeout} s", first=phases.first)
            failures += 1
            emit(**row)
            break      # A hung attempt holds QPs: the next would not be independent.
        if result.get("ok"):
            row.update(status="PASS")
        else:
            error = result["error"]
            row.update(status="FAIL", phase=classify(error, phases.first), error=str(error)[:500],
                       first=phases.first, trace=result["trace"])
            failures += 1
            # The leases of the failed attempt must come back before the next one.
            try:
                status = ha.wait_baseline(conn, baseline["leases"])
                row["leases_after"] = status["leases"]
            except BaseException as error2:
                row["leases_after_error"] = str(error2)[:300]
                try:
                    conn.close()
                    conn = Client(native, f"{a.peer}:{a.port}")
                except BaseException:
                    pass
        emit(**row)
    emit(test="hot_summary", attempts=attempt, failures=failures, status="PASS" if not failures else "FAIL")
    conn.close()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
