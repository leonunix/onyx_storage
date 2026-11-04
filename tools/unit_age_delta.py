#!/usr/bin/env python3
"""Flush-unit age at each flusher hand-off, from two `onyx-storage status` dumps.

    unit_age_delta.py before.txt after.txt

The `flush_unit_age:` line carries, per stage, units seen (`n`), summed age
(`us`), and how many were already older than 250 ms / 1 s / 4 s. A unit's age
is the time since the coalescer built it, so walking the stages downstream
the first one whose >4 s count turns non-zero is where old units waited.
`hit_commit_wait` is a duration instead: a dedup worker blocked on the commit
worker's answer for a hit chunk. `post_commit_in` / `applied` count JOBS (the
oldest unit of each), not units.

Why: LV2 ring space is released only up to the oldest un-applied entry. On
nvme-box (2026-11-02, 4 KiB pure write) a few thousand admitted entries pinned
the whole ring for ~13 s while every timed stage stayed under 1.5 s.
"""
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAGES = ["dedup_in", "compress_in", "writer_in", "commit_queued", "commit_start",
          "post_commit_in", "applied", "hit_commit_wait"]
FIELDS = ["n", "us", "250ms", "1s", "4s"]


def parse(path):
    for line in ANSI.sub("", open(path, errors="replace").read()).splitlines():
        if line.startswith("flush_unit_age:"):
            return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
    sys.exit(f"{path}: no flush_unit_age line (binary predates the counter?)")


a, b = parse(sys.argv[1]), parse(sys.argv[2])
print(f"{'stage':<16} {'n':>12} {'mean ms':>9} {'>250ms':>10} {'>1s':>10} {'>4s':>10} {'>4s ppm':>9}")
for stage in STAGES:
    d = {f: b.get(f"{stage}_{f}", 0) - a.get(f"{stage}_{f}", 0) for f in FIELDS}
    n = d["n"]
    mean = d["us"] / n / 1e3 if n else 0.0
    ppm = d["4s"] / n * 1e6 if n else 0.0
    print(f"{stage:<16} {n:>12,} {mean:>9.2f} {d['250ms']:>10,} {d['1s']:>10,} {d['4s']:>10,} {ppm:>9.1f}")
