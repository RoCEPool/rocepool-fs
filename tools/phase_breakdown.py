#!/usr/bin/env python3
"""Where an IO500 phase's time went, from io500_run.py's report: per phase the
drives (rate, busy share, depth), the servers' threads (busy, queue, lock
waits), the RAM cache, the clients' waits and the slowest server -- and the
seconds each phase spent far below its own best rate (the timeline).

    python3 tools/phase_breakdown.py report.json [...]
"""
import json
import statistics
import sys

GIB = 1 << 30


def _delta(b, a):
    if isinstance(b, dict):
        a = a if isinstance(a, dict) else {}
        return {k: _delta(v, a.get(k)) for k, v in b.items() if isinstance(v, (int, float, dict)) and not isinstance(v, bool)}
    return b - (a if isinstance(a, (int, float)) else 0)


def _sum(ds, *path):
    t = 0
    for d in ds:
        for k in path:
            d = d.get(k, {}) if isinstance(d, dict) else {}
        t += d if isinstance(d, (int, float)) else 0
    return t


def _div(a, b, nd=2):
    return round(a / b, nd) if b else None


def breakdown(report: dict) -> dict:
    out = {}
    snaps = report.get("snapshots") or []
    nodes = max(1, report.get("nodes") or 1)
    for s0, s1 in zip(snaps, snaps[1:]):
        ph, val = s0["phase"], (report.get("phases") or {}).get(s0["phase"], {}).get("value")
        if not ph.startswith("ior") or not val:
            continue
        secs = s1["t"] - s0["t"]
        ost = {a: _delta(v, s0["servers"].get(a)) for a, v in s1["servers"].items()
               if isinstance(v, dict) and v.get("kind") == "ost" and isinstance(s0["servers"].get(a), dict)}
        if not ost:
            continue
        ds = list(ost.values())
        w = "write" in ph
        n = _sum(ds, "transport", "reqs") or 1
        k = "write" if w else "read"
        io_b, io_ns, io_busy, io_n = (_sum(ds, "tier_io", f"{k}{x}") for x in ("_bytes", "_ns", "_busy_ns", "s"))
        moved = [_sum([d], "bytes_in" if w else "bytes_out") for d in ds]
        wait = (report.get("client_wait") or {}).get(ph, {})
        known = any("tier_io" in v for v in s1["servers"].values() if isinstance(v, dict))  # not in reports before 2026-12-27
        r = {
            "gib_s": round(val, 2), "gib_s_per_node": round(val / nodes, 2), "seconds": round(secs, 1),
            "drives": {"gib_s": _div(io_b / GIB, secs), "bytes_per_client_byte": _div(io_b, sum(moved)),
                       "busy_share": _div(io_busy / 1e9, secs * len(ds)), "gib_s_while_busy": _div(io_b / GIB * len(ds), io_busy / 1e9),
                       "depth_while_busy": _div(io_ns, io_busy, 1), "ms_per_call": _div(io_ns / 1e6, io_n)},
            "server_threads": {"busy_share": _div(_sum(ds, "transport", "busy_ns"), _sum(ds, "transport", "thread_ns")),
                               **{f"{x}_ms_per_request": _div(_sum(ds, "transport", f"{x}_ns") / 1e6, n, 3)
                                  for x in ("queue", "handler", "pull_remote", "send", "offload_queue")},
                               "handler_cpu_ms_per_request": _div(_sum(ds, "handler_cpu_ns") / 1e6, n, 3),
                               "lock_wait_ms_per_request": _div(_sum(ds, "ost_lock", "wait_ns") / 1e6, n, 3)},
            "clients": {**{f"bulk_{x}": (wait.get("bulk") or {}).get(x) for x in ("post_us", "reply_us")},
                        "requests_in_flight_per_rank": wait.get("share_of_rank_time_in_requests")},
            "slowest_ost_vs_median": _div(min(moved), statistics.median(moved)),
        }
        if w:
            r["writeback_why"] = {x: _sum(ds, "writeback_why", x) for x in ("full", "old", "room", "barrier")}
        else:
            r["share_from_ram"] = round(max(0.0, 1 - io_b / sum(moved)), 2) if known and sum(moved) else None
        if not known:
            r["drives"] = dict.fromkeys(r["drives"])
            r["server_threads"]["lock_wait_ms_per_request"] = None
        cpu = [(h, _delta(v, s0["hosts"].get(a, {}))) for a, v in s1["hosts"].items() if "idle" in v and "idle" in s0["hosts"].get(a, {})
               for h in [a]]
        r["host_cpu_busy"] = {str(h): _div(1 - c["idle"] / max(1e-9, sum(c.get(x, 0) for x in (
            "user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"))), 1) for h, c in cpu}
        md = {str(a): {x: d for x, d in _delta(v["disks"], s0["hosts"].get(a, {}).get("disks", {})).items() if d.get(f"{k}_bytes")}
              for a, v in s1["hosts"].items() if v.get("disks")}
        if any(md.values()):  # the real drives (/proc/diskstats), the md array beside its members
            r["real_drives"] = {h: {x: {"gib_s": _div(d[f"{k}_bytes"] / GIB, secs), "busy_share": _div(d["busy_s"], secs),
                                        "ms_per_call": _div(d[f"{k}_s"] * 1e3, d[f"{k}s"]), "depth": _div(d["read_s"] + d["write_s"], secs, 1)}
                                    for x, d in v.items()} for h, v in md.items()}
        out[ph] = r
        pts = [p for p in report.get("timeline") or [] if p["phase"] == ph]
        rate = []
        for a, b in zip(pts, pts[1:]):
            dt = b["t"] - a["t"]
            d = sum(v.get(x, 0) - a["osts"].get(o, {}).get(x, 0) for o, v in b["osts"].items() for x in ("bytes_in", "bytes_out"))
            if dt > 0:
                rate.append(round(d / dt / GIB, 2))
        if rate:
            r["gib_s_over_time"] = rate
    return out


def lines(b: dict) -> list:
    out = []
    for ph, r in b.items():
        d, t, c = r["drives"], r["server_threads"], r["clients"]
        out.append(f"{ph}: {r['gib_s_per_node']} GiB/s per node; drives busy {d['busy_share']}, {d['gib_s_while_busy']} GiB/s while busy, "
                   f"depth {d['depth_while_busy']}, x{d['bytes_per_client_byte']} bytes; server threads busy {t['busy_share']}, queue "
                   f"{t['queue_ms_per_request']} ms, handler {t['handler_ms_per_request']} ms (CPU {t['handler_cpu_ms_per_request']}, "
                   f"locks {t['lock_wait_ms_per_request']}); in flight per rank {c['requests_in_flight_per_rank']}; slowest OST "
                   f"{r['slowest_ost_vs_median']} of the median"
                   + (f"; from RAM {r['share_from_ram']}" if "share_from_ram" in r else f"; written back {r['writeback_why']}"))
    return out


if __name__ == "__main__":
    for f in sys.argv[1:]:
        print(f"== {f}")
        print("\n".join(lines(breakdown(json.load(open(f))))))
