#!/usr/bin/env python3
"""Front-end wait attribution between two `onyx-storage status` samples.

    front_wait_delta.py <status_a> <status_b> <window_seconds>

Reads the `front_wait:` line (src/metrics/front_wait.rs):
- ring park clock: % of the window with >= 1 / 8 / 16 / 32 appenders parked on a
  full LV2 ring at once (>= 32 = the default io-worker pool stood still);
- io-worker queue wait of writes, split by whether the worker that took the
  write was already idle when it was queued (wake + run-queue latency only) or
  still busy (FIFO behind work, incl. a ring park);
- durable dispatch (diagnostic builds): advance -> dispatcher wake, and wake ->
  completion handed to the queue thread.
"""
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def parse(path):
    for line in ANSI.sub("", open(path, errors="replace").read()).splitlines():
        if line.startswith("front_wait:"):
            return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
    sys.exit(f"{path}: no front_wait line (binary predates the counters?)")


a, b = parse(sys.argv[1]), parse(sys.argv[2])
window = float(sys.argv[3])
d = {k: b.get(k, 0) - a.get(k, 0) for k in b}
ns = window * 1e9
print("ring park (% of window):  " + "  ".join(
    f">={t}: {100 * d[f'ring_park_ge{t}_ns'] / ns:5.1f}" for t in (1, 8, 16, 32)))
print(f"ring park entries/s: {d['ring_park_entries'] / window:,.1f}   parked now: {b['ring_parked_now']}")
qi_n, qb_n = d["qwait_idle_n"], d["qwait_busy_n"]
tot = max(qi_n + qb_n, 1)
tot_ns = max(d["qwait_idle_ns"] + d["qwait_busy_ns"], 1)
for name, n, t in (("idle worker (wake)", qi_n, d["qwait_idle_ns"]),
                   ("busy worker (FIFO)", qb_n, d["qwait_busy_ns"])):
    print(f"write qwait {name:<20} {100 * n / tot:5.1f} % of writes  "
          f"mean {t / max(n, 1) / 1e3:8.1f} us  {100 * t / tot_ns:5.1f} % of qwait  "
          f"per write {t / tot / 1e3:7.1f} us")
dn = d["dispatch_n"]
if dn:
    print(f"durable dispatch: n={dn:,}  advance->wake {d['dispatch_wake_ns'] / dn / 1e3:.1f} us  "
          f"wake->completion {d['dispatch_service_ns'] / dn / 1e3:.1f} us")
else:
    print("durable dispatch: no samples (release build, or no dispatched writes)")
