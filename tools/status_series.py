#!/usr/bin/env python3
"""Regime timeline from a series of `status` snapshots: one row per interval.

    status_series.py <dir>          # <dir>/s.NN status dumps + <dir>/t.NN epoch stamps

Take the series with a plain loop on the box (no tracing):

    for i in $(seq -w 0 30); do date +%s.%N >$D/t.$i; onyx-storage -c $C status >$D/s.$i 2>/dev/null; sleep 30; done

Why a timeline: the box swings between regimes inside one fio run (memory
`two_regimes_healthy_vs_degraded`), and a mechanism can exist in only one of
them. 2026-10-05: LV3 batch writes waited ~62 ms/call on each other at ring 93 %
and not at all at ring 56 %, in the same process. A single window answers
"how much", only a series answers "when, and next to what".

Columns:
  ring%      buffer_physical_fill_pct at the END of the interval
  bp_us      append backpressure wait per append (ring full)
  lv3 c/s    LV3 batch calls/s; ops/c = ops per call (batch size)
  lv3 ms     lv3_io write_batch_ns per call; r6 ms = the RAID6 work inside it —
             the difference is the runtime wrapper (mostly the outer range lock)
  grp thr    LV3 outer range lock wait on SAME-GROUP holders (chunklet census)
  ex thr     LV3 exact-lock waits, both tables (`lv3_exact_locks`)
  mAl thr    meta LD alias wait, range + stripe tables
  ckpt/s     metadb flush (checkpoint) calls/s; ck ms = mean duration
"""
import os
import re
import sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def parse(path):
    out = {}
    for line in ANSI.sub("", open(path, errors="replace").read()).splitlines():
        name, sep, rest = line.partition(":")
        if not sep:
            continue
        name = name.strip()
        if name == "chunklet_lock_contention":
            kv = dict(re.findall(r"(\w+)=(\S+)", rest))
            name = f"lc.{kv.pop('role', '?')}.{kv.pop('table', '?')}"
            pairs = kv.items()
        else:
            pairs = re.findall(r"(\w+)=(\d+)", rest)
            m = re.match(r"\s*(\d+)\s*$", rest)
            if m and not pairs:
                out[name] = int(m.group(1))
        for k, v in pairs:
            if v.isdigit():
                out[f"{name}.{k}"] = int(v)
    return out


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = sys.argv[1]
    idx = sorted(f[2:] for f in os.listdir(d) if f.startswith("s.") and os.path.exists(f"{d}/t.{f[2:]}"))
    snaps = [(float(open(f"{d}/t.{i}").read()), parse(f"{d}/s.{i}")) for i in idx]
    snaps = [(t, s) for t, s in snaps if s]
    if len(snaps) < 2:
        sys.exit("need >= 2 snapshots")
    t_first = snaps[0][0]
    hdr = (f"{'t s':>5s} {'ring%':>5s} {'rd MiB/s':>8s} {'wr MiB/s':>8s} {'rd ms':>6s} {'wr ms':>6s} {'bp_us':>6s}"
           f" {'lv3 c/s':>7s} {'ops/c':>6s} {'lv3 ms':>7s} {'r6 ms':>6s} {'grp thr':>7s} {'ex thr':>6s} {'mAl thr':>7s}"
           f" {'ckpt/s':>6s} {'ck ms':>7s}")
    print(hdr)
    for (t0, a), (t1, b) in zip(snaps, snaps[1:]):
        w = t1 - t0

        def dl(k):
            return b.get(k, 0) - a.get(k, 0)

        def per(k, n, scale=1.0):
            return dl(k) / n * scale if n else 0.0

        rd_ops, wr_ops = dl("volume_ops.read"), dl("volume_ops.write")
        appends = dl("buffer.appends")
        lv3c = dl("lv3_io.write_batch_calls")
        r6c = dl("chunklet_r6_batch.calls")
        flushes = dl("metadb_flush.calls")
        meta_alias = dl("lc.meta.range.alias_ns") + dl("lc.meta.stripe.alias_ns")
        print(f"{t1 - t_first:5.0f} {b.get('buffer_physical_fill_pct', 0):5d}"
              f" {dl('volume_bytes.read') / w / 2**20:8.1f} {dl('volume_bytes.write') / w / 2**20:8.1f}"
              f" {per('user_io_latency_ns.read_total', rd_ops, 1e-6):6.2f} {per('user_io_latency_ns.write_total', wr_ops, 1e-6):6.2f}"
              f" {per('front_write_ns.append_backpressure_wait', appends, 1e-3):6.0f}"
              f" {lv3c / w:7.0f} {per('chunklet_r6_batch.ops', r6c):6.0f}"
              f" {per('lv3_io.write_batch_ns', lv3c, 1e-6):7.1f} {per('chunklet_r6_batch.total_ns', r6c, 1e-6):6.1f}"
              f" {dl('lc.lv3.range.same_group_ns') / 1e9 / w:7.2f}"
              f" {(dl('lc.lv3.range.exact_wait_ns') + dl('lc.lv3.stripe.exact_wait_ns')) / 1e9 / w:6.2f}"
              f" {meta_alias / 1e9 / w:7.2f}"
              f" {flushes / w:6.2f} {per('metadb_flush.total_us', flushes, 1e-3):7.0f}")


if __name__ == "__main__":
    main()
