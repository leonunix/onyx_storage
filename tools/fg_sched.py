#!/usr/bin/env python3
"""Scheduling class of an engine's FOREGROUND threads, set / read from outside.

    fg_sched.py <pid> <comm regex> <mode> [on|off]

  mode  rr:<prio>     on = SCHED_RR at <prio>, off = SCHED_OTHER
        fifo:<prio>   on = SCHED_FIFO at <prio>, off = SCHED_OTHER
        slice:<us>    on = SCHED_OTHER with an EEVDF custom slice of <us> (the
                      kernel clamps it to 100 us .. 100 ms; Linux >= 6.12),
                      off = the default slice (`sysctl_sched_base_slice`)

Without on/off it only reads back. Prints `set=<n> fg=<m>` (threads in the
`on` state / threads matched), then `on` / `off` / `mixed` — the self-proof
line of the `fg-rt` / `fg-slice` pseudo-knobs in `wait_knob_ab.sh`.

nvme-box 2026-10-15 (QD256 randrw 70/30, all 44 confined CPUs ~busy in bursts):
the 32 ublk io workers spent as long RUNNABLE as on CPU (runq/run 0.99, ~90 us
per wake), and 60-70 % of that wait was behind ANOTHER foreground thread. CFS /
EEVDF picks a wakee's CPU first and only then asks whether it may preempt, so
neither nice (`bg-nice`, a measured no-op) nor a shorter slice (`slice:100`,
-10..-28 % per wake) reaches it; RT wakeup places the task on a CPU running
something of LOWER priority (`find_lowest_rq`) and preempts it. 6.12's
`fair_server` keeps 5 % of every CPU for CFS, so the background cannot starve.

`slice:` passes each thread's nice back unchanged (`sched_setattr` sets it from
the struct). Threads already in an RT / DEADLINE / IDLE class are left alone by
`slice:`; `rr:` / `fifo:` move only SCHED_OTHER threads and their own class back.
"""
import ctypes
import os
import re
import struct
import sys

SYS_SCHED_SETATTR = 314
SYS_SCHED_GETATTR = 315
ATTR = "IIQiIQQQII"  # struct sched_attr, SCHED_ATTR_SIZE_VER1 = 56 bytes
SIZE = struct.calcsize(ATTR)
libc = ctypes.CDLL(None, use_errno=True)


def getattr_(tid):
    buf = ctypes.create_string_buffer(SIZE)
    if libc.syscall(SYS_SCHED_GETATTR, tid, buf, SIZE, 0) != 0:
        return None
    f = struct.unpack(ATTR, buf.raw)
    return {"policy": f[1], "nice": f[3], "prio": f[4], "runtime": f[5]}


def setattr_(tid, policy, nice, prio, runtime_ns):
    buf = ctypes.create_string_buffer(
        struct.pack(ATTR, SIZE, policy, 0, nice, prio, runtime_ns, 0, 0, 0, 0)
    )
    return libc.syscall(SYS_SCHED_SETATTR, tid, buf, 0) == 0


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    pid, pattern = int(sys.argv[1]), re.compile(sys.argv[2])
    kind, _, arg = sys.argv[3].partition(":")
    want = sys.argv[4] if len(sys.argv) > 4 else None
    if kind not in ("rr", "fifo", "slice") or not arg.isdigit() or want not in (None, "on", "off"):
        sys.exit(__doc__)
    value = int(arg)
    rt_policy = {"rr": os.SCHED_RR, "fifo": os.SCHED_FIFO}.get(kind)
    slice_ns = value * 1000

    def is_on(attr):
        if rt_policy is not None:
            return attr["policy"] == rt_policy and attr["prio"] == value
        return attr["policy"] == os.SCHED_OTHER and attr["runtime"] == slice_ns

    def movable(attr):
        if rt_policy is not None:
            return attr["policy"] in (os.SCHED_OTHER, rt_policy)
        return attr["policy"] == os.SCHED_OTHER

    on = total = 0
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            comm = open(f"/proc/{pid}/task/{tid}/comm").read().strip()
        except OSError:
            continue
        if not pattern.match(comm):
            continue
        attr = getattr_(int(tid))
        if attr is None or not movable(attr):
            continue
        if want is not None:
            if rt_policy is not None:
                if want == "on":
                    setattr_(int(tid), rt_policy, 0, value, 0)
                else:
                    setattr_(int(tid), os.SCHED_OTHER, 0, 0, 0)
            else:
                setattr_(int(tid), os.SCHED_OTHER, attr["nice"], 0, slice_ns if want == "on" else 0)
            attr = getattr_(int(tid)) or attr
        total += 1
        on += is_on(attr)
    print(f"set={on} fg={total}")
    if total and on == total:
        print("on")
    elif on == 0:
        print("off")
    else:
        print("mixed")


if __name__ == "__main__":
    main()
