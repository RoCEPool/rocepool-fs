"""tools/phase_breakdown.py: a phase's time by drives, server threads, locks,
cache and clients, from two snapshots; reports without the drive counters
say None, not zero."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools.io500_model import phase_deltas  # noqa: E402
from tools.phase_breakdown import breakdown, lines  # noqa: E402

G = 1 << 30


def ost(b_in, io=True):
    v = {"kind": "ost", "bytes_in": b_in, "bytes_out": 0, "handler_cpu_ns": b_in // 10, "by_op": {},
         "transport": {"reqs": b_in >> 20, "busy_ns": b_in, "thread_ns": 4 * b_in, "queue_ns": (b_in >> 20) * 2000000}}
    if io:
        v.update(tier_io={"writes": b_in >> 20, "write_bytes": 2 * b_in, "write_ns": 3 * 10 ** 9 if b_in else 0,
                          "write_busy_ns": 10 ** 9 if b_in else 0}, ost_lock={"waits": 1, "wait_ns": (b_in >> 20) * 500000},
                 writeback_why={"full": b_in >> 20, "old": 0, "room": 0, "barrier": 0})
    return v


def report(io=True):
    host = {"user": 0.0, "idle": 0.0, "cores": 4, "disks": {"nvme0n1": dict.fromkeys(
        ("reads", "read_bytes", "read_s", "writes", "write_bytes", "write_s", "busy_s"), 0)}}
    end = {"user": 6.0, "idle": 2.0, "cores": 4, "disks": {"nvme0n1": {
        "reads": 0, "read_bytes": 0, "read_s": 0, "writes": 1000, "write_bytes": 4 * G, "write_s": 4.0, "busy_s": 1.0}}}
    snap = lambda ph, t, n, h: {"phase": ph, "t": t, "servers": {"a:1": ost(n, io), "b:1": ost(n // 2, io)}, "hosts": {0: h}, "procs": []}
    pts = [{"t": float(t), "phase": "ior-hard-write", "osts": {"a:1": {"bytes_in": t * G, "bytes_out": 0}}} for t in range(3)]
    return {"nodes": 1, "phases": {"ior-hard-write": {"value": 1.5}}, "client_wait": {}, "timeline": pts,
            "snapshots": [snap("ior-hard-write", 0.0, 0, host), snap("end", 2.0, 2 * G, end)]}


class PhaseBreakdownTests(unittest.TestCase):
    def test_where_a_write_phase_went(self):
        r = breakdown(report())["ior-hard-write"]
        self.assertEqual(r["drives"]["bytes_per_client_byte"], 2.0)
        self.assertEqual(r["drives"]["busy_share"], 0.5)
        self.assertEqual(r["drives"]["depth_while_busy"], 3.0)
        self.assertEqual(r["server_threads"]["lock_wait_ms_per_request"], 0.5)
        self.assertEqual(r["server_threads"]["busy_share"], 0.25)
        self.assertEqual(r["host_cpu_busy"], {"0": 0.75})
        self.assertEqual(r["real_drives"]["0"]["nvme0n1"], {"gib_s": 2.0, "busy_share": 0.5, "ms_per_call": 4.0, "depth": 2.0})
        self.assertEqual(r["gib_s_over_time"], [1.0, 1.0])
        self.assertEqual(len(lines({"ior-hard-write": r})), 1)

    def test_a_report_without_the_drive_counters(self):
        r = breakdown(report(io=False))["ior-hard-write"]
        self.assertIsNone(r["drives"]["busy_share"])
        self.assertIsNone(r["server_threads"]["lock_wait_ms_per_request"])

    def test_the_model_reads_hosts_that_list_their_disks(self):
        self.assertEqual(phase_deltas(report())["ior-hard-write"]["hosts"][0]["user"], 6.0)


if __name__ == "__main__":
    unittest.main()
