#!/usr/bin/env python3
"""Go-phase vs mean write IOPS from samp2.sh's 5 s /proc/diskstats series.

    go_phase_iops.py <diskstats> <t_from> <t_to> [device-regex]

Pure write at QD256 runs stop-and-go (ring stalls), so the window mean mixes
go phases and stalls. For every 5 s interval inside [t_from, t_to] (epoch
seconds, e.g. the contents of two t.sN files) this computes the summed write
IOPS of the matching devices (default: ublk block devices) and prints the mean,
the percentiles (p75 = the go-phase rate the pre-registered experiments judge
on), and the share of intervals below half of p90 (stall share).
"""
import re
import sys
from collections import defaultdict

path, t_from, t_to = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
dev_re = re.compile(sys.argv[4] if len(sys.argv) > 4 else r"^ublkb\d+$")
samples = defaultdict(dict)  # t -> dev -> writes completed
for line in open(path):
    f = line.split()
    if len(f) < 9 or not dev_re.match(f[3]):
        continue
    samples[float(f[0])][f[3]] = int(f[8])
ts = sorted(t for t in samples if t_from - 5.5 <= t <= t_to + 0.5)
rates = []
for prev, cur in zip(ts, ts[1:]):
    if prev < t_from - 0.5 or cur > t_to + 0.5:
        continue
    devs = samples[prev].keys() & samples[cur].keys()
    w = sum(samples[cur][d] - samples[prev][d] for d in devs)
    rates.append(w / (cur - prev))
if not rates:
    sys.exit("no intervals in range")
s = sorted(rates)
pct = lambda p: s[min(len(s) - 1, int(p * (len(s) - 1) + 0.5))]
mean = sum(rates) / len(rates)
p90 = pct(0.90)
stall = sum(r < p90 / 2 for r in rates) / len(rates)
print(f"intervals={len(rates)} mean={mean:,.0f} p10={pct(0.10):,.0f} p50={pct(0.50):,.0f} "
      f"p75={pct(0.75):,.0f} p90={p90:,.0f} stall_share={100 * stall:.1f}% "
      f"(mean/p75={mean / max(pct(0.75), 1):.2f})")
