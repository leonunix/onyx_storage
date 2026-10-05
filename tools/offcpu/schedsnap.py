#!/usr/bin/env python3
"""Fast schedstat snapshot of every thread of a pid: `tid comm run_ns runq_ns slices`.

    schedsnap.py <pid> <outfile>

⚠ A shell loop over ~300 `/proc/<pid>/task/*/schedstat` takes ~27 s under load
on the box, which smears the window; this takes milliseconds.
"""
import os
import sys

pid, out = sys.argv[1], sys.argv[2]
base = f"/proc/{pid}/task"
lines = []
for tid in os.listdir(base):
    try:
        comm = open(f"{base}/{tid}/comm").read().strip().replace(" ", "_")
        st = open(f"{base}/{tid}/schedstat").read().strip()
    except OSError:
        continue  # thread exited between listdir and read
    lines.append(f"{tid} {comm} {st}\n")
open(out, "w").writelines(lines)
