#!/usr/bin/env python3
"""Report a `census.sh` run: every section whose phase ran, in judge order.

    report.py <census dir> [--top N]

  phases  throughput + mean latency per phase window, so every section can be
          read against the load it saw. `sched` carries no tracing. ⛔ It is
          NOT a price for the instruments: the phases are sequential and the
          box swings with the checkpoint cycle (2026-10-05: the untraced window
          ran at 660 MiB/s, the next two traced ones at 1260 and 1039). Price
          an instrument only over repeated runs.
  contention  chunklet batch lock waits by holder (same group / alias / reader),
          per LD role and table, over the untraced window.
  sched   on-CPU and runqueue wait by thread class (schedstat delta). Runqueue
          wait is time RUNNABLE but not running — CPU oversubscription.
  offcpu  the census class's voluntary sleeps by waker comm and by kernel sleep
          site, plus runqueue time after each wake and after each preemption.
  waker   who wakes the class, from which kernel context (IRQ vs task).
  futex   futex WAIT pairs on the class, by first user frames.
  locks   contended parking_lot RwLock / Mutex time, by waiting class + caller.

`thr` everywhere = thread-seconds per wall second (busy-thread equivalents).
"""
import collections
import os
import re
import subprocess
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def cls(comm):
    """`ublk-io-worker-12` / `metaio-3` / `flusher-coalesc` -> role class."""
    c = re.sub(r"/\d+(:\d+)?$", "", comm.strip())
    return re.sub(r"[-_]?\d+$", "", c) or c or "<none>"


def read_float(path):
    try:
        return float(open(path).read().strip())
    except (OSError, ValueError):
        return None


def read_lines(path):
    """`name: k=v k=v` lines -> {name: {k: int}} (status and knob replies)."""
    out = collections.defaultdict(dict)
    if not os.path.exists(path):
        return out
    for line in ANSI.sub("", open(path, errors="replace").read()).splitlines():
        name, sep, rest = line.partition(":")
        pairs = re.findall(r"(\w+)=(\d+)", rest if sep else line)
        for k, v in pairs:
            out[name.strip() if sep else ""][k] = int(v)
    return out


# --------------------------------------------------------------------- phases
def phases(d):
    rows = []
    for ph in ("sched", "offcpu", "waker", "futex", "locks"):
        t0, t1 = read_float(f"{d}/t.{ph}.start"), read_float(f"{d}/t.{ph}.end")
        if t0 is None or t1 is None or not os.path.exists(f"{d}/status.{ph}.end"):
            continue
        a, b = read_lines(f"{d}/status.{ph}.start"), read_lines(f"{d}/status.{ph}.end")
        ra, rb = read_lines(f"{d}/lv3reads.{ph}.start"), read_lines(f"{d}/lv3reads.{ph}.end")
        w = t1 - t0

        def delta(sect, key, x=a, y=b):
            return y.get(sect, {}).get(key, 0) - x.get(sect, {}).get(key, 0)

        rd_ops, wr_ops = delta("volume_ops", "read"), delta("volume_ops", "write")
        wm_calls = delta("chunklet_rt_write_many", "calls")
        rows.append({
            "phase": ph, "secs": w,
            "rd_mibs": delta("volume_bytes", "read") / w / (1 << 20),
            "wr_mibs": delta("volume_bytes", "write") / w / (1 << 20),
            "rd_us": delta("user_io_latency_ns", "read_total") / rd_ops / 1e3 if rd_ops else 0,
            "wr_us": delta("user_io_latency_ns", "write_total") / wr_ops / 1e3 if wr_ops else 0,
            "wm_calls": wm_calls / w,
            "wm_lock_thr": delta("chunklet_rt_write_many", "range_lock_ns") / 1e9 / w,
            "wm_lock_us": delta("chunklet_rt_write_many", "range_lock_ns") / wm_calls / 1e3 if wm_calls else 0,
            "rd_lock_thr": delta("", "range_lock_ns", ra, rb) / 1e9 / w,
            "unlocked": delta("", "unlocked", ra, rb) / w,
            "fallbacks": delta("", "fallbacks", ra, rb) / w,
            "ring": b.get("buffer_physical_fill_pct", {}),
        })
    if not rows:
        return
    ref = next((r for r in rows if r["phase"] == "sched"), None)
    print("== phase windows (sched = no tracing = reference; a traced bracket includes attach + map dump)")
    print(f"{'phase':7s} {'secs':>5s} {'rd MiB/s':>9s} {'wr MiB/s':>9s} {'vs ref':>7s} {'rd us':>7s} {'wr us':>7s}"
          f" {'LDwr call/s':>11s} {'wr rlock thr':>12s} {'us/call':>8s} {'rd rlock thr':>12s} {'unlocked/s':>10s} {'fallbk/s':>8s}")
    for r in rows:
        tot = r["rd_mibs"] + r["wr_mibs"]
        vs = f"{100 * (tot / (ref['rd_mibs'] + ref['wr_mibs']) - 1):+6.1f}%" if ref and ref is not r else "    ref"
        print(f"{r['phase']:7s} {r['secs']:5.0f} {r['rd_mibs']:9.1f} {r['wr_mibs']:9.1f} {vs:>7s} {r['rd_us']:7.0f} {r['wr_us']:7.0f}"
              f" {r['wm_calls']:11,.0f} {r['wm_lock_thr']:12.2f} {r['wm_lock_us']:8.0f} {r['rd_lock_thr']:12.2f}"
              f" {r['unlocked']:10,.0f} {r['fallbacks']:8,.0f}")
    print("   (LDwr / wr rlock = chunklet write_many_at over ALL LDs: LV3 + LV2 + meta; `rd rlock` = LV3 locked reads)\n")


# ---------------------------------------------------------------------- sched
def sched(d, top):
    def load(p):
        out = {}
        for line in open(p):
            f = line.split()
            if len(f) == 5:
                out[f[0]] = (f[1], int(f[2]), int(f[3]), int(f[4]))
        return out

    if not os.path.exists(f"{d}/sched.end"):
        return
    a, b = load(f"{d}/sched.start"), load(f"{d}/sched.end")
    w = read_float(f"{d}/t.sched.end") - read_float(f"{d}/t.sched.start")
    agg = collections.defaultdict(lambda: [0, 0, 0, 0])
    for tid, (comm, run, rq, sl) in b.items():
        if tid not in a:
            continue
        g = agg[cls(comm)]
        g[0] += 1
        g[1] += run - a[tid][1]
        g[2] += rq - a[tid][2]
        g[3] += sl - a[tid][3]
    tot_run = sum(g[1] for g in agg.values())
    tot_rq = sum(g[2] for g in agg.values())
    print(f"== sched: window {w:.1f}s  engine on-CPU {tot_run / 1e9 / w:.2f} CPUs,"
          f" runqueue wait {tot_rq / 1e9 / w:.2f} thr (sorted by runqueue wait)")
    print(f"{'class':22s} {'thr':>4s} {'onCPU':>7s} {'runq':>7s} {'runq/run':>8s} {'slices/s':>10s} {'us/slice':>8s} {'runq us/slice':>13s}")
    for c, (n, run, rq, sl) in sorted(agg.items(), key=lambda kv: -kv[1][2])[:top]:
        print(f"{c[:22]:22s} {n:4d} {run / 1e9 / w:7.2f} {rq / 1e9 / w:7.2f} {rq / run if run else 0:8.2f}"
              f" {sl / w:10,.0f} {run / sl / 1e3 if sl else 0:8.1f} {rq / sl / 1e3 if sl else 0:13.1f}")
    print()


# --------------------------------------------------------------------- offcpu
SCHED_FRAMES = ("__schedule", "schedule", "schedule_hrtimeout_range", "schedule_hrtimeout_range_clock",
                "schedule_timeout", "__x64_sys", "do_syscall_64", "entry_SYSCALL_64")


def bt_maps(text):
    """bpftrace map dump -> {map: {key: value}}; a stack key becomes a frame tuple."""
    maps = collections.defaultdict(dict)
    for m in re.finditer(r"^@(\w+)\[([^\n\]]*)\]: (\d+)$", text, re.M):
        maps[m.group(1)][m.group(2)] = int(m.group(3))
    for m in re.finditer(r"^@(\w+): (\d+)$", text, re.M):
        maps[m.group(1)][""] = int(m.group(2))
    # stack-keyed, stack FIRST: @name[\n frames \n, other]: v
    for m in re.finditer(r"^@(\w+)\[\n(.*?)\n, ([^\n\]]*)\]: (\d+)$", text, re.M | re.S):
        frames = tuple(re.sub(r"\+\d+$", "", f.strip()) for f in m.group(2).splitlines() if f.strip())
        key = (frames, cls(m.group(3)))
        maps[m.group(1)][key] = maps[m.group(1)].get(key, 0) + int(m.group(4))
    # stack-keyed, stack SECOND: @name[other, \n frames \n]: v
    for m in re.finditer(r"^@(\w+)\[([^\n,]*), \n(.*?)\n\]: (\d+)$", text, re.M | re.S):
        frames = tuple(re.sub(r"\+\d+$", "", f.strip()) for f in m.group(3).splitlines() if f.strip())
        key = (frames, cls(m.group(2)))
        maps[m.group(1)][key] = maps[m.group(1)].get(key, 0) + int(m.group(4))
    return maps


def trace_secs(d, phase):
    """Seconds the bpftrace program actually traced (interval:s:N after attach).
    The status bracket is longer — it spans attach and the map dump."""
    secs = read_float(f"{d}/secs.{phase}")
    if secs is None:
        secs = read_float(f"{d}/t.{phase}.end") - read_float(f"{d}/t.{phase}.start")
    return secs


def too_big(path):
    """A healthy map dump is well under 10 MB. Hundreds of MB means bpftrace
    printed a runtime warning per event (2026-10-05: 737 MB in 3 s from deletes
    of missing keys) — the regexes would take many minutes, and the run is bad."""
    mb = os.path.getsize(path) / 1e6
    if mb > 100:
        print(f"== {os.path.basename(path)}: {mb:.0f} MB — bpftrace runtime warnings? not parsed\n")
        return True
    return False


def offcpu(d, top):
    path = f"{d}/offcpu.txt"
    if not os.path.exists(path) or too_big(path):
        return
    w = trace_secs(d, "offcpu")
    comm = open(f"{d}/comm").read().strip() if os.path.exists(f"{d}/comm") else "?"
    maps = bt_maps(open(path, errors="replace").read())
    by = collections.defaultdict(lambda: [0, 0, 0])
    for i, name in enumerate(("w_n", "w_sleep_ns", "w_runq_ns")):
        for k, v in maps[name].items():
            by[cls(k)][i] += v
    tot_n = sum(v[0] for v in by.values()) or 1
    tot_s = sum(v[1] for v in by.values())
    tot_r = sum(v[2] for v in by.values())
    pre_n, pre_ns = sum(maps["pre_n"].values()), sum(maps["pre_ns"].values())
    dropped = sum(maps["dropped"].values())
    print(f"== offcpu: {comm} over {w:.0f}s ({dropped} wake-before-sleep races dropped)")
    print(f"preemptions {pre_n / w:,.0f}/s, runqueue after preempt {pre_ns / 1e9 / w:.2f} thr"
          f" ({pre_ns / pre_n / 1e3 if pre_n else 0:.0f} us each)")
    print(f"voluntary sleeps {tot_n / w:,.0f}/s, asleep {tot_s / 1e9 / w:.2f} thr,"
          f" runqueue after wake {tot_r / 1e9 / w:.2f} thr ({tot_r / tot_n / 1e3:.0f} us each)")
    print(f"\n{'waker comm (NOT causal)':24s} {'wakes/s':>9s} {'%n':>6s} {'sleep thr':>9s} {'mean us':>8s} {'runq thr':>9s} {'runq us':>8s}")
    for k, (n, s, r) in sorted(by.items(), key=lambda kv: -kv[1][0])[:top]:
        print(f"{k[:24]:24s} {n / w:9,.0f} {100 * n / tot_n:5.1f}% {s / 1e9 / w:9.2f} {s / n / 1e3:8.0f} {r / 1e9 / w:9.2f} {r / n / 1e3:8.0f}")

    def site(frames):
        keep = [f for f in frames if not f.startswith(SCHED_FRAMES)]
        return " < ".join(keep[:3]) or " < ".join(frames[:3]) or "<no kstack>"

    agg = collections.defaultdict(lambda: [0, 0])
    for i, name in enumerate(("sleeps", "sleep_ns")):
        for k, v in maps[name].items():
            frames = k[0] if isinstance(k, tuple) else ()
            agg[site(frames)][i] += v
    print(f"\n{'sleep site (kernel, sched frames dropped)':72s} {'n/s':>8s} {'thr':>6s} {'mean us':>8s}")
    for s, (n, ns) in sorted(agg.items(), key=lambda kv: -kv[1][1])[:top]:
        print(f"{s[:72]:72s} {n / w:8,.0f} {ns / 1e9 / w:6.2f} {ns / n / 1e3 if n else 0:8.0f}")
    print()


# ---------------------------------------------------------------------- waker
GENERIC_WAKE = ("try_to_wake_up", "wake_up_q", "wake_up_process", "__wake_up_common", "__wake_up",
                "autoremove_wake_function", "default_wake_function", "pollwake")


def waker(d, top):
    path = f"{d}/waker.txt"
    if not os.path.exists(path) or too_big(path):
        return
    w = trace_secs(d, "waker")
    maps = bt_maps(open(path, errors="replace").read())
    mech = collections.defaultdict(collections.Counter)
    for (frames, wcomm), n in maps["ctx"].items():
        if any(f.startswith("nvme_irq") for f in frames):
            m = "IRQ: nvme completion"
        elif any("irq" in f.lower() for f in frames):
            m = "IRQ: other  " + " < ".join(f for f in frames if not f.startswith(GENERIC_WAKE))[:60]
        else:
            m = " < ".join([f for f in frames if not f.startswith(GENERIC_WAKE)][:3]) or "<no kstack>"
        mech[m][wcomm] += n
    tot = sum(sum(c.values()) for c in mech.values()) or 1
    print(f"== waker: kernel context of every wake over {w:.0f}s ({tot / w:,.0f} wakes/s)")
    for m, c in sorted(mech.items(), key=lambda kv: -sum(kv[1].values()))[:top]:
        n = sum(c.values())
        who = ", ".join(f"{k} {100 * v / n:.0f}%" for k, v in c.most_common(4))
        print(f"{100 * n / tot:5.1f}% {n / w:9,.0f}/s  {m[:80]}")
        print(f"{'':23s}on-CPU comm: {who}")
    print()


# ---------------------------------------------------------------------- futex
def futex(d, top):
    path = f"{d}/futex.txt"
    if not os.path.exists(path):
        return
    recs, cur = [], None
    for line in open(path, errors="replace"):
        m = re.match(r"\s*(\d+)\s+([\d.]+):\s+syscalls:sys_(enter|exit)_futex:\s*(.*)", line)
        if m:
            if cur:
                recs.append(cur)
            ua = re.search(r"uaddr=(0x[0-9a-f]+)", m.group(4))
            cur = [int(m.group(1)), float(m.group(2)), m.group(3), ua.group(1) if ua else None, []]
            continue
        f = line.strip().split(None, 1)
        if cur and len(f) == 2 and re.match(r"[0-9a-f]+$", f[0]):
            cur[4].append(f[1])
    if cur:
        recs.append(cur)
    if not recs:
        print("== futex: no records\n")
        return
    w = recs[-1][1] - recs[0][1]
    pending = {}
    by = collections.defaultdict(lambda: [0, 0.0, set(), []])
    for tid, t, kind, ua, frames in recs:
        if kind == "enter":
            pending[tid] = (t, ua, frames)
        elif tid in pending:
            s, ua0, fr = pending.pop(tid)
            # fr[0] is the libc syscall stub; the next frames name the wait.
            key = " < ".join(re.sub(r"::h[0-9a-f]{16}$", "", x)[:70] for x in fr[1:4]) or "<no ustack>"
            g = by[key]
            g[0] += 1
            g[1] += t - s
            g[2].add(ua0)
            g[3].append(t - s)
    n_all = sum(g[0] for g in by.values())
    print(f"== futex: {w:.1f}s, {n_all / w:,.0f} paired waits/s, asleep {sum(g[1] for g in by.values()) / w:.2f} thr"
          f" (perf may drop records under load — rank, compare rates within the window)")
    print(f"{'n/s':>8s} {'thr':>6s} {'mean us':>8s} {'p50 us':>8s} {'p99 us':>8s} {'uaddrs':>6s}  first user frames")
    for k, (n, s, uas, xs) in sorted(by.items(), key=lambda kv: -kv[1][1])[:top]:
        xs.sort()

        def p(q):
            return xs[min(len(xs) - 1, int(q * len(xs)))] * 1e6

        print(f"{n / w:8,.0f} {s / w:6.2f} {s / n * 1e6:8.0f} {p(.5):8.0f} {p(.99):8.0f} {len(uas):6d}  {k}")
    print()


# ---------------------------------------------------------------------- locks
def load_base(d, exe):
    """Runtime load base of the (PIE) engine binary: its offset-0 mapping."""
    for line in open(f"{d}/maps"):
        f = line.split()
        if len(f) >= 6 and f[5] == exe and int(f[2], 16) == 0:
            return int(f[0].split("-")[0], 16)
    return None


def locks(d, top):
    path = f"{d}/locks.txt"
    if not os.path.exists(path) or too_big(path):
        return
    w = trace_secs(d, "locks")
    exe = open(f"{d}/exe").read().strip()
    base = load_base(d, exe)
    want = open(f"{d}/build-id").read().strip() if os.path.exists(f"{d}/build-id") else ""
    have = subprocess.run(["readelf", "-n", exe], capture_output=True, text=True).stdout
    have = (re.findall(r"Build ID: ([0-9a-f]+)", have) or [""])[0]
    if not want or want != have:
        print(f"== locks: {exe} here is build {have or '?'}, the census traced {want or '?'}"
              f" — callers would resolve to garbage; run the report on the traced host\n")
        base = None
    text = open(path, errors="replace").read()
    m2 = collections.defaultdict(dict)
    for m in re.finditer(r"^@(\w+)\[([^,\]]+), (\d+)\]: (\d+)$", text, re.M):
        m2[m.group(1)][(m.group(2), int(m.group(3)))] = int(m.group(4))
    ras = {ra for kind in ("sh", "ex", "mx") for (_, ra) in m2[f"{kind}_ns"]}
    res = {}
    inside = sorted(ra for ra in ras if base and ra > base)
    if inside:
        # addr2line wants the address of the CALL, not the return address.
        out = subprocess.run(["addr2line", "-f", "-i", "-C", "-a", "-e", exe] + [hex(ra - base - 1) for ra in inside],
                             capture_output=True, text=True).stdout
        cur = None
        for line in out.splitlines():
            if line.startswith("0x"):
                cur = int(line, 16) + 1 + base
                res[cur] = []
            elif cur is not None:
                res[cur].append(line.strip())

    def where(ra):
        lines = res.get(ra, [])
        pairs = list(zip(lines[0::2], lines[1::2]))
        keep = [f"{re.sub(r'::h[0-9a-f]{16}$', '', f)[:80]} @ {re.sub(r'^.*/((src|chunklet|metadb)/)', r'\1', loc)}"
                for f, loc in pairs if "lock_api" not in f and "parking_lot::" not in f]
        return keep[:3] or [f"{hex(ra)} (unresolved: outside {os.path.basename(exe)})"]

    for kind, title in (("sh", "RwLock SHARED slow path"), ("ex", "RwLock EXCLUSIVE slow path"),
                        ("mx", "Mutex slow path")):
        agg = collections.defaultdict(lambda: [0, 0])
        for (comm, ra), ns in m2[f"{kind}_ns"].items():
            agg[(cls(comm), ra)][0] += ns
        for (comm, ra), n in m2[f"{kind}_n"].items():
            agg[(cls(comm), ra)][1] += n
        locks = collections.defaultdict(set)
        for (ra, lk) in m2[f"{kind}_lock"]:
            locks[int(ra)].add(lk)
        tot = sum(v[0] for v in agg.values())
        print(f"== locks, {title}: {tot / 1e9 / w:.2f} thr total over {w:.0f}s (probes may inflate: rank, cross-check)")
        for (c, ra), (ns, n) in sorted(agg.items(), key=lambda kv: -kv[1][0])[:top]:
            print(f"{ns / 1e9 / w:6.2f} thr {n / w:8,.0f}/s {ns / max(n, 1) / 1e3:8.0f} us  {len(locks[ra]):5d} locks  {c}")
            for loc in where(ra):
                print(f"        {loc}")
        print()


# ----------------------------------------------------------------- contention
def read_contention(path):
    """`chunklet_lock_contention: role=.. table=.. k=v ..` -> {(role, table): {k: v}}."""
    out = {}
    if not os.path.exists(path):
        return out
    for line in ANSI.sub("", open(path, errors="replace").read()).splitlines():
        if line.startswith("chunklet_lock_contention:"):
            kv = dict(re.findall(r"(\w+)=(\S+)", line))
            key = (kv.pop("role"), kv.pop("table"))  # before the RHS reads kv
            out[key] = {k: int(v) for k, v in kv.items()}
    return out


def contention(d, phase="sched"):
    """Why chunklet batch lock acquisitions waited, over one untraced window:
    `same_group` = the holder is in our group (grouping granularity / overlap),
    `alias` = another group hashed to our bucket, `reader` = readers held it."""
    a = read_contention(f"{d}/status.{phase}.start")
    b = read_contention(f"{d}/status.{phase}.end")
    if not b:
        return
    w = read_float(f"{d}/t.{phase}.end") - read_float(f"{d}/t.{phase}.start")
    print(f"== chunklet lock contention over the {phase} window ({w:.0f}s): per contended bucket, by holder")
    print(f"{'ld':5s} {'table':6s} {'calls/s':>9s} {'bkt/call':>8s}"
          + "".join(f" {c + '/s':>12s} {'thr':>5s} {'us':>7s}" for c in ("same_group", "alias", "reader")))
    for key in sorted(b):
        x, y = a.get(key, {}), b[key]
        dd = {k: y[k] - x.get(k, 0) for k in y}
        calls = dd["calls"]
        row = f"{key[0]:5s} {key[1]:6s} {calls / w:9,.0f} {dd["buckets"] / calls if calls else 0:8.1f}"
        for c in ("same_group", "alias", "reader"):
            n, ns = dd[c], dd[f"{c}_ns"]
            row += f" {n / w:12,.0f} {ns / 1e9 / w:5.2f} {ns / n / 1e3 if n else 0:7.0f}"
        print(row)
    print()


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = sys.argv[1]
    top = int(sys.argv[sys.argv.index("--top") + 1]) if "--top" in sys.argv else 15
    phases(d)
    contention(d)
    sched(d, top)
    offcpu(d, top)
    waker(d, top)
    futex(d, top)
    locks(d, top)


if __name__ == "__main__":
    main()
