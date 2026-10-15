#!/usr/bin/env python3
"""Report a `wait_knob_ab.sh` run in the order the judge has to read it.

Mechanism first, throughput last. Both knobs remove waiting work (crossbeam's
127-PAUSE + 4-`sched_yield` backoff before a receive parks); the direct effect
is fewer yields from the watched thread class. Whether the freed CPU turns into
MiB/s is a separate, weaker question, and park-first can cost wake latency.

    1. self-proof: the watched class's sched_yield/s follows the knob
    2. engine CPUs (utime + stime) and machine busy CPUs
    3. context switches/s, futex/s
    4. mean read/write latency (`user_io_latency_ns` / `volume_ops`)
    5. MiB/s, inside the same-arm bracket

Usage:  wait_knob_report.py <rundir>
"""
import os
import re
import sys
from collections import defaultdict

CLK_TCK = os.sysconf("SC_CLK_TCK")
# Thread comms are truncated to 15 bytes (`flusher-coalesce-shared-3` ->
# `flusher-coalesc`), so classes are grouped on that prefix.
WATCH_BY_KNOB = {
    "coalesce-try-recv": "flusher-coalesc",
    "lv2-park-first": "persistent-slot",
    "io-park-first": "ublk-io-worker-",
    "read-inline": "read-pool-fg",
    "durable-self-arm": "ublk-durable",
    # Self-proof is the knob reply's counters (unlocked/s, range_lock_ns/s).
    "lv3-unlocked-reads": "ublk-io-worker-",
    # No thread class follows this knob; see the flush table instead.
    "raw-split": "flusher-writer-",
    # Self-proof is the knob reply (unaligned_out_of_slice/s collapses under ON);
    # the judge is the LV3 table (grp thr, lv3 ms vs r6 ms), then write latency.
    "lane-affine-regions": "lv3-batch-exec-",
    # Self-proof is the knob reply: under ON the hashed range/stripe waits
    # (same_group_ns, alias_ns) stop moving and only exact_wait_ns moves. Judge:
    # LV3 lockthr, lv3 ms vs r6 ms, then write latency and MiB/s.
    "lv3-exact-locks": "lv3-batch-exec-",
    # Self-proof is the knob reply (passes/s and blocks/s move only under ON);
    # the judge is the regime table (free%, strp%, pc/unit, reclaim ≥ retire),
    # then MiB/s and latency. ⛔ A regime change: segments must be long.
    "reclaim-parallel": "gc-reclaim-",
    # Self-proof is the knob reply (in_place/s moves only under ON,
    # compactions/s collapses under ON); the watched class does the leaf writes.
    # Judge: engine CPU/GiB, then write latency, then MiB/s.
    "metadb-leaf-reuse": "metadb-ckpt",
    # Self-proof is the knob reply (direct_dma/s moves only under ON). Judge:
    # mean read latency, then io-worker memmove in a perf bracket.
    "read-direct": "ublk-io-worker-",
    # Self-proof is the knob reply (redirected/s only under ON); judge on the
    # ublk split's qwait, then MiB/s.
    "io-worker-jsq": "ublk-io-worker-",
    # Self-proof is the knob reply (exclusive/shared/unlocked per second follow
    # the arm; partial/s must be 0 for a block-write-lock OFF arm to be valid);
    # contended/s and wait_us/s are the lock census. Judge: fio e2e, then MiB/s.
    "block-write-lock": "ublk-io-worker-",
    "block-write-lock-shared": "ublk-io-worker-",
    # Self-proof is the knob reply (batched/s only under ON, scalar/s only
    # under OFF). Judge: ublk `rd worker` us/op, then fio read mean, MiB/s.
    "metadb-read-batch": "ublk-io-worker-",
    # Self-proof is the knob reply (batch_calls/s only under ON).
    "hazard-batch": "ublk-io-worker-",
    # Self-proof is the knob reply (skipped/s only under ON).
    "read-recheck-gen": "ublk-io-worker-",
    # Self-proof is the knob reply (pooled/s only under ON, fresh/s only OFF).
    "read-scratch": "ublk-io-worker-",
    # Self-proof is the knob reply (pooled/s only under ON).
    "chunklet-scratch": "ublk-io-worker-",
    # Self-proof is the knob reply (hits/s only under ON).
    "payload-pool": "ublk-io-worker-",
    # Self-proof is the knob reply (parks/s only under ON).
    "io-cascade-wake": "ublk-io-worker-",
    # Self-proof is the knob reply (wide/s only under ON).
    "io-workers-wide": "ublk-io-worker-",
    # Self-proof is the knob reply (write_pool/s only under ON).
    "io-write-pool": "ublk-io-worker-",
    # Pseudo-knob (renice of the background classes); the harness proves it.
    "bg-nice": "ublk-io-worker-",
    # Pseudo-knobs on the foreground classes' scheduling class; the proof is
    # the reply (set= vs fg=) and the schedstat table (foreground runqueue).
    "fg-rt": "ublk-io-worker-",
    "fg-slice": "ublk-io-worker-",
}


# Knobs whose arms are proven by their reply counters (or the flush table), not
# by a thread class's sched_yield rate.
REPLY_PROOF_KNOBS = {"raw-split", "durable-self-arm", "lv3-unlocked-reads",
                     "lane-affine-regions", "lv3-exact-locks", "reclaim-parallel",
                     "metadb-leaf-reuse", "read-direct", "io-worker-jsq",
                     "block-write-lock", "block-write-lock-shared", "metadb-read-batch",
                     "hazard-batch", "read-recheck-gen", "read-scratch", "chunklet-scratch", "payload-pool", "bg-nice",
                     "fg-rt", "fg-slice", "io-write-pool",
                     "io-workers-wide", "io-cascade-wake"}


def read_status(path):
    out = {}
    if not os.path.exists(path):
        return out
    # ⛔ status shares an ANSI-coloured writer with engine.log; strip first.
    text = re.sub(r"\x1b\[[0-9;]*m", "", open(path, errors="replace").read())
    for line in text.splitlines():
        if line.startswith("volume_bytes:"):
            for key, value in re.findall(r"(\w+)=(\d+)", line):
                out[f"bytes_{key}"] = int(value)
        elif line.startswith("volume_ops:"):
            for key, value in re.findall(r"(\w+)=(\d+)", line):
                out[f"ops_{key}"] = int(value)
        elif line.startswith("user_io_latency_ns:"):
            for key, value in re.findall(r"(\w+)=(\d+)", line):
                out[f"lat_{key}"] = int(value)
        elif line.startswith(("ublk_read_split_ns:", "ublk_write_split_ns:")):
            op = "rd" if line.startswith("ublk_read") else "wr"
            for key, value in re.findall(r"(\w+)=(\d+)", line):
                out[f"split_{op}_{key}"] = int(value)
        elif line.startswith("buffer_physical_fill_pct:"):
            out["ring_fill_pct"] = int(line.split(":")[1])
        elif line.startswith("front_write_ns:"):
            m = re.search(r"\bappend_backpressure_wait=(\d+)", line)
            if m:
                out["ring_wait_ns"] = int(m.group(1))
        elif line.startswith("buffer:"):
            m = re.search(r"\bappends=(\d+)", line)
            if m:
                out["appends"] = int(m.group(1))
        elif line.startswith("flush:"):
            for key in ("units", "written_units", "errors"):
                m = re.search(rf"\b{key}=(\d+)", line)
                if m:
                    out[f"flush_{key}"] = int(m.group(1))
        elif line.startswith("defrag:"):
            m = re.search(r"\braw_split_pieces=(\d+)", line)
            if m:
                out["raw_split_pieces"] = int(m.group(1))
        elif line.startswith("lv3_io:"):
            for key in ("write_batch_calls", "write_batch_ns"):
                m = re.search(rf"\b{key}=(\d+)", line)
                if m:
                    out[f"lv3_{key}"] = int(m.group(1))
        elif line.startswith("chunklet_r6_batch:"):
            for key in ("calls", "ops", "total_ns"):
                m = re.search(rf"\b{key}=(\d+)", line)
                if m:
                    out[f"r6_{key}"] = int(m.group(1))
        elif line.startswith("allocator_free_blocks:"):
            m = re.search(r"(\d+)/(\d+)", line)
            if m:
                out["free_blocks"], out["total_blocks"] = int(m.group(1)), int(m.group(2))
        elif line.startswith("allocator_contiguity:"):
            m = re.search(r"\bstripe_capable=(\d+)/(\d+)", line)
            if m:
                out["stripe_capable"], out["stripe_free"] = int(m.group(1)), int(m.group(2))
        elif line.startswith("gc:"):
            for key in ("cycles", "retired_in", "retired_reclaimed", "retired_depth"):
                m = re.search(rf"\b{key}=(\d+)", line)
                if m:
                    out[f"gc_{key}"] = int(m.group(1))
        elif line.startswith("chunklet_lock_contention:"):
            kv = dict(re.findall(r"(\w+)=(\S+)", line))
            tag = f"lc_{kv.get('role')}_{kv.get('table')}"
            for key in ("same_group_ns", "alias_ns", "reader_ns", "exact_wait_ns"):
                if key in kv:
                    out[f"{tag}_{key}"] = int(kv[key])
    return out


def read_float(path):
    try:
        return float(open(path).read().strip())
    except (OSError, ValueError):
        return None


def read_kv(path):
    out = {}
    if os.path.exists(path):
        for line in open(path):
            parts = line.split()
            if len(parts) == 2:
                out[parts[0]] = int(parts[1])
    return out


def read_yield(path):
    """{event: count} from a machine-wide `perf stat -x,` file."""
    out = {}
    if os.path.exists(path):
        for line in open(path, errors="replace"):
            f = line.strip().split(",")
            if len(f) >= 3 and f[0].replace(".", "").isdigit():
                out[f[2]] = float(f[0])
    return out


def thread_class(comm_tid):
    """`flusher-coalesc-4711` -> `flusher-coalesc`; `ublk-io-worke-12` alike.

    The tid is the trailing `-<digits>`; a per-index suffix that survived the
    15-byte truncation (`read-pool-fg-3`) is folded too, so a class is a role.
    """
    name = re.sub(r"-\d+$", "", comm_tid)
    return re.sub(r"[-_]?\d+$", "", name) or name


def read_yield_threads(path):
    """{thread class: count} from `perf stat --per-thread -x,`."""
    out = defaultdict(float)
    if os.path.exists(path):
        for line in open(path, errors="replace"):
            f = line.strip().split(",")
            # comm-tid,count,unit,event,...
            if len(f) >= 4 and f[1].replace(".", "").isdigit():
                out[thread_class(f[0])] += float(f[1])
    return out


# fio's latency histogram layout (stat.h, fio 3.x): 29 groups x 64 bins.
FIO_PLAT_BITS, FIO_PLAT_VAL = 6, 64


def plat_idx_to_val(idx):
    """fio's `plat_idx_to_val`: the mean value (ns) of histogram bin `idx`."""
    if idx < (FIO_PLAT_VAL << 1):
        return idx
    error_bits = (idx >> FIO_PLAT_BITS) - 1
    base = 1 << (error_bits + FIO_PLAT_BITS)
    k = idx % FIO_PLAT_VAL
    return base + (k + 0.5) * (1 << error_bits)


def read_fio_logs(run):
    """`(lat, hist)` from the harness's fio logs, per (job, interval end ms, ddir):
    lat = interval-mean total latency (ns, `lat_lat.N.log`), hist = that
    interval's clat histogram counts (`hist_clat_hist.N.log`, per interval,
    not cumulative). Empty when the run predates the logs."""
    lat, hist = {}, {}
    for name in os.listdir(run):
        m = re.fullmatch(r"lat_lat\.(\d+)\.log", name)
        if m:
            for line in open(os.path.join(run, name)):
                f = line.split(",")
                if len(f) >= 3:
                    lat[(m.group(1), int(f[0]), int(f[2]))] = int(f[1])
        m = re.fullmatch(r"hist_clat_hist\.(\d+)\.log", name)
        if m:
            for line in open(os.path.join(run, name)):
                f = line.split(",")
                if len(f) > 3:
                    hist[(m.group(1), int(f[0]), int(f[1]))] = [int(x) for x in f[3:]]
    return lat, hist


def fio_e2e(lat, hist, lo_ms, hi_ms, interval_ms=5000):
    """Host-side latency over fio-relative `[lo_ms, hi_ms]`, from the 5 s
    intervals that lie wholly inside it: per direction (0 read, 1 write) the
    sample-weighted mean of the interval means and the clat p50/p99/p99.9."""
    import bisect
    # lat and hist stamp the same interval a few ms apart, and the offset
    # drifts over a run (box 2026-10-08: 1 ms at t=5 s, 9 ms at t=1395 s), so
    # a fixed +-5 ms match dropped most late intervals and left the mean on a
    # biased subset (it printed below p50, or '-'). Pair each hist interval
    # with the nearest lat entry of the same job and direction instead.
    by_key = {}
    for (job, ms, d), v in lat.items():
        by_key.setdefault((job, d), []).append((ms, v))
    for entries in by_key.values():
        entries.sort()

    def nearest_mean(job, ms, d):
        entries = by_key.get((job, d))
        if not entries:
            return None
        i = bisect.bisect_left(entries, (ms,))
        best = min((entries[j] for j in (i - 1, i) if 0 <= j < len(entries)),
                   key=lambda e: abs(e[0] - ms))
        return best[1] if abs(best[0] - ms) <= interval_ms // 2 else None

    out = {}
    for ddir, tag in ((0, "rd"), (1, "wr")):
        bins = None
        wsum = wn = 0
        for (job, ms, d), counts in hist.items():
            if d != ddir or ms - interval_ms < lo_ms or ms > hi_ms:
                continue
            n = sum(counts)
            bins = counts if bins is None else [a + b for a, b in zip(bins, counts)]
            mean = nearest_mean(job, ms, d)
            if mean is not None:
                wsum += mean * n
                wn += n
        if not bins or not sum(bins):
            continue
        total = sum(bins)
        out[f"e2e_{tag}_mean"] = wsum / wn / 1e3 if wn else None
        for q, key in ((0.50, "p50"), (0.99, "p99"), (0.999, "p999")):
            acc, want = 0, q * total
            for idx, c in enumerate(bins):
                acc += c
                if acc >= want:
                    out[f"e2e_{tag}_{key}"] = plat_idx_to_val(idx) / 1e3
                    break
    return out


def sched_classes(run, seg):
    """`schedsnap.py` start/end of a segment -> {class: (onCPU thr, runq thr, slices/s)}."""
    def load(path):
        out = {}
        for line in open(path):
            f = line.split()
            if len(f) == 5:
                out[f[0]] = (f[1], int(f[2]), int(f[3]), int(f[4]))
        return out

    a_path, b_path = os.path.join(run, f"sched.{seg}.start"), os.path.join(run, f"sched.{seg}.end")
    t0, t1 = read_float(os.path.join(run, f"t.{seg}.start")), read_float(os.path.join(run, f"t.{seg}.end"))
    if not (os.path.exists(a_path) and os.path.exists(b_path)) or t0 is None or t1 is None:
        return {}
    a, b, wall = load(a_path), load(b_path), t1 - t0
    agg = defaultdict(lambda: [0, 0, 0])
    for tid, (comm, run_ns, rq_ns, slices) in b.items():
        if tid in a:
            g = agg[re.sub(r"[-_]?\d+$", "", comm) or comm]
            g[0] += run_ns - a[tid][1]
            g[1] += rq_ns - a[tid][2]
            g[2] += slices - a[tid][3]
    return {c: (g[0] / 1e9 / wall, g[1] / 1e9 / wall, g[2] / wall) for c, g in agg.items()}


def is_foreground(cls):
    """`affinity::name_uses_foreground_set`: ublk + LV2 commit-log lanes."""
    return cls.startswith(("ublk-", "persistent-slot", "ckuring-fg-"))


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    run = sys.argv[1]
    knob_name = open(os.path.join(run, "knob")).read().strip() if os.path.exists(os.path.join(run, "knob")) else "coalesce-try-recv"
    WATCH = WATCH_BY_KNOB.get(knob_name, knob_name)
    segments = [m.group(1) for n in os.listdir(run) if (m := re.fullmatch(r"t\.(\w+)\.start", n))]
    # Chronological, which is what the drift check needs.
    segments.sort(key=lambda s: read_float(os.path.join(run, f"t.{s}.start")) or 0)

    fio_t0 = read_float(os.path.join(run, "t.fio.start"))
    fio_lat, fio_hist = read_fio_logs(run) if fio_t0 is not None else ({}, {})

    rows = []
    for seg in segments:
        p = lambda name: os.path.join(run, name)  # noqa: E731
        start, end = read_status(p(f"status.{seg}.start")), read_status(p(f"status.{seg}.end"))
        t0, t1 = read_float(p(f"t.{seg}.start")), read_float(p(f"t.{seg}.end"))
        if not start or not end or t0 is None or t1 is None:
            continue
        wall = t1 - t0
        delta = lambda key: end.get(key, 0) - start.get(key, 0)  # noqa: E731
        ticks0, ticks1 = read_float(p(f"ticks.{seg}.start")), read_float(p(f"ticks.{seg}.end"))
        m0, m1 = read_kv(p(f"stat.{seg}.start")), read_kv(p(f"stat.{seg}.end"))
        ys = read_yield(p(f"yield.{seg}"))
        threads = read_yield_threads(p(f"yield_thread.{seg}"))
        knob_path = p(f"knob.{seg}")
        knob = open(knob_path).read().strip() if os.path.exists(knob_path) else "?"
        # perf counts cover MEASURE, not the status window around it (which
        # also holds the status calls); fall back to wall only if unrecorded.
        perf_secs = read_float(p("measure")) or wall
        e2e = fio_e2e(fio_lat, fio_hist, (t0 - fio_t0) * 1e3, (t1 - fio_t0) * 1e3) if fio_hist else {}
        rows.append({
            **e2e,
            "seg": seg,
            "knob": knob,
            "yield_s": ys.get("syscalls:sys_enter_sched_yield", 0) / perf_secs if ys else None,
            "futex_s": ys.get("syscalls:sys_enter_futex", 0) / perf_secs if ys else None,
            "coal_s": threads.get(WATCH, 0) / perf_secs if threads else None,
            "threads": {k: v / perf_secs for k, v in threads.items()},
            "eng_cpu": (ticks1 - ticks0) / CLK_TCK / wall if ticks0 is not None and ticks1 is not None else None,
            "busy_cpu": (m1["busy"] - m0["busy"]) / CLK_TCK / wall if m0 and m1 else None,
            "ctxt_s": (m1["ctxt"] - m0["ctxt"]) / wall if m0 and m1 else None,
            "rd_us": delta("lat_read_total") / delta("ops_read") / 1e3 if delta("ops_read") else None,
            "split": {
                (op, key): delta(f"split_{op}_{key}") / delta(ops) / 1e3 if delta(ops) else None
                for op, ops in (("rd", "ops_read"), ("wr", "ops_write"))
                for key in ("queue_wait", "worker", "completion_wait")
            },
            "wr_us": delta("lat_write_total") / delta("ops_write") / 1e3 if delta("ops_write") else None,
            "mibs": (delta("bytes_write") + delta("bytes_read")) / wall / (1 << 20),
            "write_mibs": delta("bytes_write") / wall / (1 << 20),
            "ring": end.get("ring_fill_pct"),
            "units_s": delta("flush_units") / wall,
            "written_s": delta("flush_written_units") / wall,
            "errors_s": delta("flush_errors") / wall,
            "split_s": delta("raw_split_pieces") / wall,
            "lv3_calls_s": delta("lv3_write_batch_calls") / wall,
            "lv3_ops_call": delta("r6_ops") / delta("r6_calls") if delta("r6_calls") else None,
            "lv3_ms": delta("lv3_write_batch_ns") / delta("lv3_write_batch_calls") / 1e6
            if delta("lv3_write_batch_calls") else None,
            "r6_ms": delta("r6_total_ns") / delta("r6_calls") / 1e6 if delta("r6_calls") else None,
            "lv3_grp_thr": delta("lc_lv3_range_same_group_ns") / 1e9 / wall,
            "lv3_exact_thr": (delta("lc_lv3_range_exact_wait_ns") + delta("lc_lv3_stripe_exact_wait_ns")) / 1e9 / wall,
            # Every LV3 key-lock wait, both tables, every class: the judge for
            # `lv3-exact-locks`, which trades hashed waits for exact ones.
            "lv3_lock_thr": sum(
                delta(f"lc_lv3_{table}_{key}")
                for table in ("range", "stripe")
                for key in ("same_group_ns", "alias_ns", "reader_ns", "exact_wait_ns")
            ) / 1e9 / wall,
            "meta_alias_thr": (delta("lc_meta_range_alias_ns") + delta("lc_meta_stripe_alias_ns")) / 1e9 / wall,
            # Regime: the allocator's free space at the END of the segment and
            # the retire/reclaim balance over it (`reclaim-parallel`'s judge).
            "free_pct": 100 * end["free_blocks"] / end["total_blocks"] if end.get("total_blocks") else None,
            "stripe_pct": 100 * end["stripe_capable"] / end["stripe_free"] if end.get("stripe_free") else None,
            "retire_s": delta("gc_retired_in") / wall,
            "reclaim_s": delta("gc_retired_reclaimed") / wall,
            "depth_m": end["gc_retired_depth"] / 1e6 if "gc_retired_depth" in end else None,
            "gc_cyc_min": 60 * delta("gc_cycles") / wall,
            "iops": (delta("ops_read") + delta("ops_write")) / wall,
            "ring_wait_us": delta("ring_wait_ns") / delta("appends") / 1e3 if delta("appends") else None,
            "sched": sched_classes(run, seg),
            "rd_kib_op": delta("bytes_read") / delta("ops_read") / 1024 if delta("ops_read") else None,
        })

    if not rows:
        sys.exit(f"no complete segments in {run}")

    def fmt(v, spec):
        if v is not None:
            return format(v, spec)
        width = re.match(r"\d*", spec).group(0)
        return format("-", ">" + width) if width else "-"

    print(f"== {run}   knob {knob_name}: A = on, B = off (baseline); watched class {WATCH}\n")
    print(
        f"{'seg':>4} {'knob':>4} {'yield/s':>10} {'watched/s':>10} {'futex/s':>10} "
        f"{'engCPU':>7} {'busyCPU':>7} {'ctxsw/s':>10} {'rd us':>7} {'wr us':>7} {'MiB/s':>8} {'wrMiB/s':>8} {'ring%':>6}"
    )
    for r in rows:
        print(
            f"{r['seg']:>4} {r['knob']:>4} {fmt(r['yield_s'], '10,.0f')} {fmt(r['coal_s'], '10,.0f')} "
            f"{fmt(r['futex_s'], '10,.0f')} {fmt(r['eng_cpu'], '7.2f')} {fmt(r['busy_cpu'], '7.2f')} "
            f"{fmt(r['ctxt_s'], '10,.0f')} {fmt(r['rd_us'], '7.0f')} {fmt(r['wr_us'], '7.0f')} {r['mibs']:>8.1f} {r['write_mibs']:>8.1f} "
            f"{r['ring'] if r['ring'] is not None else '-':>6}"
        )

    # Flush outcome per segment: produced vs written units and failed attempts.
    # `raw-split`'s self-proof lives here (pieces only under ON, errors only
    # under OFF), not in the yield columns.
    print(f"\n{'seg':>4} {'knob':>4} {'units/s':>10} {'written/s':>10} {'written%':>8} {'errors/s':>9} {'split/s':>9}")
    for r in rows:
        pct = 100 * r["written_s"] / r["units_s"] if r["units_s"] else 0
        print(f"{r['seg']:>4} {r['knob']:>4} {r['units_s']:>10,.0f} {r['written_s']:>10,.0f} {pct:>7.1f}% "
              f"{r['errors_s']:>9,.0f} {r['split_s']:>9,.0f}")

    # LV3 batch writes and chunklet's lock census. `lv3 ms - r6 ms` is the
    # runtime wrapper around the RAID6 work, mostly the outer range lock;
    # `grp thr` is that lock's wait on SAME-GROUP holders (`lane-affine-regions`
    # targets it), `metaAl` the meta LD's hash-alias wait (it should not move).
    print(f"\n{'seg':>4} {'knob':>4} {'lv3 c/s':>8} {'ops/c':>6} {'lv3 ms':>7} {'r6 ms':>6} {'grp thr':>8} {'exact':>6} {'lockthr':>8} {'metaAl':>7}")
    for r in rows:
        print(f"{r['seg']:>4} {r['knob']:>4} {r['lv3_calls_s']:>8,.0f} {fmt(r['lv3_ops_call'], '6.0f')} "
              f"{fmt(r['lv3_ms'], '7.1f')} {fmt(r['r6_ms'], '6.1f')} {r['lv3_grp_thr']:>8.2f} "
              f"{r['lv3_exact_thr']:>6.2f} {r['lv3_lock_thr']:>8.2f} {r['meta_alias_thr']:>7.2f}")

    # Regime and reclaim balance. In steady state the write rate settles at the
    # reclaim rate (memory `reclaim_rate_is_the_steady_state_governor`); free%,
    # stripe% and pieces/unit say which regime the segment ended in.
    print(f"\n{'seg':>4} {'knob':>4} {'free%':>6} {'strp%':>6} {'pc/unit':>7} {'retire/s':>9} {'reclaim/s':>9} "
          f"{'depthM':>7} {'gc/min':>6} {'CPU/GiB':>7} {'IOPS':>8} {'rdKiB/op':>8}")
    for r in rows:
        pcu = r["written_s"] / r["units_s"] if r["units_s"] else None
        cpu_gib = r["eng_cpu"] / (r["mibs"] / 1024) if r["eng_cpu"] is not None and r["mibs"] else None
        print(f"{r['seg']:>4} {r['knob']:>4} {fmt(r['free_pct'], '6.1f')} {fmt(r['stripe_pct'], '6.1f')} "
              f"{fmt(pcu, '7.2f')} {r['retire_s']:>9,.0f} {r['reclaim_s']:>9,.0f} {fmt(r['depth_m'], '7.1f')} "
              f"{r['gc_cyc_min']:>6.2f} {fmt(cpu_gib, '7.1f')} {r['iops']:>8,.0f} {fmt(r['rd_kib_op'], '8.2f')}")
    sizes = [r["rd_kib_op"] for r in rows if r["rd_kib_op"]]
    if sizes and (max(sizes) - min(sizes)) / min(sizes) > 0.05:
        print(f"⚠ read KiB/op moved {min(sizes):.2f}..{max(sizes):.2f} across segments — the IO size "
              "distribution is not stationary (fio random map without --norandommap?): MiB/s and IOPS "
              "are confounded; compare latency at equal size, or rerun.")

    # ublk split per op: `user_io_latency_ns` starts at the queue callback, so
    # a knob that speeds the queue thread up moves waiting from the kernel side
    # (unmeasured) into qwait here: engine latency can rise while end-to-end
    # falls (2026-10-08 ublk-write-direct: rd/wr lat +4..8 %, all of it qwait,
    # MiB/s +3 % every pair). At fixed QD the end-to-end judge is IOPS.
    if any(r["split"][("rd", "worker")] for r in rows):
        print(f"\n{'seg':>4} {'knob':>4}   rd qwait  rd worker  rd cwait   wr qwait  wr worker  wr cwait  (us/op)")
        for r in rows:
            sp = r["split"]
            print(f"{r['seg']:>4} {r['knob']:>4} " + " ".join(
                fmt(sp[(op, key)], "10.0f")
                for op in ("rd", "wr") for key in ("queue_wait", "worker", "completion_wait")))

    # Host-side (fio) latency: everything the engine's own counters cannot
    # see — fio's submit/reap CPU, the kernel ublk path, the queue thread.
    if any("e2e_rd_p99" in r for r in rows):
        print(f"\n{'seg':>4} {'knob':>4}  fio(e2e) us: rd mean    p50    p99  p99.9 | wr mean    p50    p99  p99.9")
        for r in rows:
            g = lambda k: fmt(r.get(k), "6.0f")  # noqa: E731
            print(f"{r['seg']:>4} {r['knob']:>4}                {g('e2e_rd_mean')} {g('e2e_rd_p50')} {g('e2e_rd_p99')} "
                  f"{g('e2e_rd_p999')} |    {g('e2e_wr_mean')} {g('e2e_wr_p50')} {g('e2e_wr_p99')} {g('e2e_wr_p999')}")

    # Knobs whose reply carries counters (`k=v` on its first line): their
    # per-second deltas are a self-proof that does not depend on yields.
    counter_rows = []
    for r in rows:
        def counters(name):
            path = os.path.join(run, name)
            if not os.path.exists(path):
                return {}
            return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", open(path).read())}
        c0 = counters(f"knobreply.{r['seg']}.start")
        c1 = counters(f"knobreply.{r['seg']}.end")
        if c0 and c1:
            counter_rows.append((r, {k: (c1[k] - c0.get(k, 0)) / (read_float(os.path.join(run, "measure")) or 1) for k in c1}))
    if counter_rows:
        keys = list(counter_rows[0][1])
        print(f"\n{'seg':>4} {'knob':>4} " + " ".join(f"{k + '/s':>16}" for k in keys))
        for r, c in counter_rows:
            print(f"{r['seg']:>4} {r['knob']:>4} " + " ".join(f"{c.get(k, 0):>16,.0f}" for k in keys))

    # Self-proof: ON must take coalesce's yields to (near) zero, OFF must not.
    on = [r["coal_s"] for r in rows if r["knob"] == "on" and r["coal_s"] is not None]
    off = [r["coal_s"] for r in rows if r["knob"] == "off" and r["coal_s"] is not None]
    if knob_name in REPLY_PROOF_KNOBS:
        print(f"\n(self-proof for {knob_name} is the knob-reply counter table above, not yields)")
    elif not on or not off:
        print("\n⛔ SELF-PROOF MISSING: no per-thread yield counts — nothing below is attributable.")
    elif max(on) >= 0.5 * min(off):
        print(f"\n⛔ SELF-PROOF FAILED: {WATCH} yields ON {max(on):,.0f}/s vs OFF {min(off):,.0f}/s — "
              "the arms are not the arms they are labelled as.")
    rings = [r["ring"] for r in rows if r["ring"] is not None]
    if rings and max(rings) - min(rings) > 10:
        print(f"\n⚠ ring% moved {min(rings)}..{max(rings)} across segments — compare only adjacent "
              "A/B pairs with matching ring%.")

    def arm(prefix, key):
        return [r[key] for r in rows if r["seg"].startswith(prefix) and r.get(key) is not None]

    mean = lambda xs: sum(xs) / len(xs) if xs else None  # noqa: E731
    # Who waits for a CPU, per segment (thread-seconds per second). Foreground
    # = ublk + LV2 commit-log lanes. `us/w` = runqueue wait per slice.
    if any(r["sched"] for r in rows):
        print(f"\n{'seg':>4} {'knob':>4} {'FG cpu':>7} {'FG runq':>7} {'BG cpu':>7} {'BG runq':>7} "
              f"{'iow cpu':>7} {'iow runq':>8} {'iow us/w':>8} {'lv2 us/w':>8} {'ring us/ap':>10}")
        for r in rows:
            sc = r["sched"]
            if not sc:
                continue
            fg = [sum(v[i] for c, v in sc.items() if is_foreground(c)) for i in range(2)]
            bg = [sum(v[i] for c, v in sc.items() if not is_foreground(c)) for i in range(2)]
            per_wait = lambda c: 1e6 * sc[c][1] / sc[c][2] if c in sc and sc[c][2] else None  # noqa: E731
            iow = sc.get("ublk-io-worker-", (None, None, None))
            r["fg_runq"], r["bg_runq"], r["iow_us_w"] = fg[1], bg[1], per_wait("ublk-io-worker-")
            print(f"{r['seg']:>4} {r['knob']:>4} {fg[0]:7.2f} {fg[1]:7.2f} {bg[0]:7.2f} {bg[1]:7.2f} "
                  f"{fmt(iow[0], '7.2f')} {fmt(iow[1], '8.2f')} {fmt(per_wait('ublk-io-worker-'), '8.1f')} "
                  f"{fmt(per_wait('persistent-slot'), '8.1f')} {fmt(r['ring_wait_us'], '10.1f')}")

    print("\n-- arm means (A = on, B = baseline), with each arm's own spread")
    for key, label, better in (
        ("coal_s", "watched y/s", "lower"),
        ("yield_s", "yield/s", "lower"),
        ("eng_cpu", "engine CPU", "lower"),
        ("busy_cpu", "busy CPU", "lower"),
        ("ctxt_s", "ctx-sw/s", "lower"),
        ("futex_s", "futex/s", "lower"),
        ("rd_us", "read lat us", "lower"),
        ("wr_us", "write lat us", "lower"),
        ("e2e_rd_mean", "fio rd mean", "lower"),
        ("e2e_rd_p99", "fio rd p99", "lower"),
        ("e2e_wr_mean", "fio wr mean", "lower"),
        ("e2e_wr_p99", "fio wr p99", "lower"),
        ("mibs", "MiB/s", "higher"),
        ("iops", "IOPS", "higher"),
        ("write_mibs", "write MiB/s", "higher"),
        ("lv3_grp_thr", "LV3 grp thr", "lower"),
        ("lv3_lock_thr", "LV3 lock thr", "lower"),
        ("lv3_ms", "LV3 ms/call", "lower"),
        ("fg_runq", "FG runq thr", "lower"),
        ("bg_runq", "BG runq thr", "lower"),
        ("iow_us_w", "io-wk runq/sl", "lower"),
        ("ring_wait_us", "ring us/app", "lower"),
    ):
        a, b = arm("A", key), arm("B", key)
        if not a or not b:
            continue
        ma, mb = mean(a), mean(b)
        delta = 100.0 * (ma - mb) / mb if mb else float("nan")
        spread = lambda xs, m: 100.0 * (max(xs) - min(xs)) / m if m else float("nan")  # noqa: E731
        verdict = "EFFECT > both spreads" if abs(delta) > max(spread(a, ma), spread(b, mb)) else "inside the spread"
        print(
            f"   {label:<12} A {ma:>11,.2f} (±{spread(a, ma):5.1f}%)   B {mb:>11,.2f} (±{spread(b, mb):5.1f}%)"
            f"   A vs B {delta:+7.1f}%  ({better}; {verdict})"
        )

    print("\n-- sched_yield/s by thread class (arm mean, top 12 by baseline)")
    classes = defaultdict(lambda: {"A": [], "B": []})
    for r in rows:
        for name, rate in r["threads"].items():
            classes[name][r["seg"][0]].append(rate)
    top = sorted(classes.items(), key=lambda kv: -(mean(kv[1]["B"]) or 0))[:12]
    for name, arms in top:
        print(f"   {name:<18} A {mean(arms['A']) or 0:>11,.0f}   B {mean(arms['B']) or 0:>11,.0f}")


if __name__ == "__main__":
    main()
