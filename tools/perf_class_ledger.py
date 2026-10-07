#!/usr/bin/env python3
"""Per-thread-CLASS CPU ledger from a `perf_engine.sh` run: which class, then which leaf.

Companion to `perf_engine_report.py` (which answers "engine vs the rest of the
machine" and kernel-vs-user buckets). This one answers the next question —
*which thread class burns the engine's CPUs, and on what* — in CPU-seconds per
second (= CPUs), so a class's row is directly comparable across runs.

    perf_class_ledger.py <rundir> [flat|idle] classes             # every engine class
    perf_class_ledger.py <rundir> [flat|idle] syms <prefix> [--top=N]
    perf_class_ledger.py <rundir> [flat|idle] buckets <prefix> [-v]
    perf_class_ledger.py <rundir> [flat|idle] who <symbol-regex>   # which classes hit a leaf

`<prefix>` is matched against the thread comm (`ublk-io-worker`, `metadb-ckpt`, …).
Classes strip trailing digits / `-N` so 16 `metadb-ckpt-NN` threads are one row.

⛔ Bucket by LEAF symbol on the FLAT profile. LBR call-graph stacks on this box
stitch stale frames (write-path leaves under chunklet read frames, 2026-10-06 p3),
so they are only good for inclusive *shape*, never for magnitudes.

The `perf script` text is cached as `<which>.script.gz` next to the data, so the
second query is seconds, not minutes. Was `/tmp/{comm_syms,leaf_bucket}.py`.
"""
import collections
import gzip
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from perf_engine_report import record_seconds, soften  # noqa: E402

LINE = re.compile(r"^\s*(.+?)\s+(\d+)/(\d+)\s+([0-9a-f]+)\s+(.*?)\s+\((.*)\)\s*$")

USER_BUCKETS = [
    ("metadb", r"onyx_metadb"),
    ("chunklet", r"onyx_chunklet"),
    ("LV2 buffer (commit_log)", r"buffer::commit_log"),
    ("hazard", r"space::hazard"),
    ("crc", r"crc32|crc_u64"),
    ("xxh3", r"xxh"),
    ("memcpy/memmove/memset", r"__mem(move|cpy|set|cmp)"),
    ("jemalloc", r"_rjem|je_|tcache|edata|arena|do_rallocx|extent_"),
    ("crossbeam/std sync", r"crossbeam|parking_lot|std::sync|pthread_mutex|futex|Condvar|Mutex"),
    ("dashmap", r"dashmap"),
    ("hash (sip/std)", r"hash::sip|BuildHasher|DefaultHasher|hash_one|Hasher"),
    ("onyx read path", r"zone::manager|read_pool|io::block_backend|io::aligned"),
    ("onyx ublk frontend", r"frontend|libublk|ublk"),
    ("onyx other", r"onyx_storage"),
    ("time", r"clock_gettime|Instant|Timespec|vdso"),
    ("btree/vec/std", r"alloc::|core::|std::|<alloc|<core|<std"),
]
KERNEL_BUCKETS = [
    ("k: block+nvme", r"^(nvme|blk|bio|submit_bio|__blk|sbitmap|__submit_bio|dma_|iommu|__bio)"),
    ("k: io_uring", r"^(io_|__io_)"),
    ("k: gup/pin", r"gup|grab_folio|try_get_folio|pin_user|unpin"),
    ("k: sched+wake", r"sched|wake|enqueue|dequeue|update_curr|update_load|pick_|idle_cpu|"
                      r"select_idle|__switch|finish_task|ttwu|load_avg|cfs|vruntime|eevdf|resched"),
    ("k: IPI/TLB", r"flush_tlb|smp_call|llist"),
    ("k: irq entry/exit", r"irq|iret|apic|sync_regs|entry|bhb|its_return|exit_to_user|mitig|"
                          r"SYSRET|thunk"),
    ("k: locks", r"spin_lock|_raw_|queued_spin|mutex"),
    ("k: fget/fput", r"fget|fput|fdget"),
    ("k: futex", r"futex"),
    ("k: copy", r"copy|memcpy|memset|iov_iter"),
    ("k: rcu/timer", r"rcu|ktime|hrtimer|timer|clock"),
]
USER_BUCKETS = [(b, re.compile(r)) for b, r in USER_BUCKETS]
KERNEL_BUCKETS = [(b, re.compile(r)) for b, r in KERNEL_BUCKETS]


def script_lines(rundir, which):
    data = os.path.join(rundir, f"{which}.data")
    cache = os.path.join(rundir, f"{which}.script.gz")
    if not os.path.exists(cache) or os.path.getmtime(cache) < os.path.getmtime(data):
        # ⚠ `sym`/`dso` print EMPTY unless `ip` is in the field list.
        out = subprocess.run(
            ["perf", "script", "-i", data, "-F", "comm,pid,tid,ip,sym,dso", "--no-inline"],
            capture_output=True, check=True,
        ).stdout
        with gzip.open(cache + ".tmp", "wb") as handle:
            handle.write(out)
        os.replace(cache + ".tmp", cache)
    return gzip.open(cache, "rt", errors="replace")


def samples(rundir, which, engine_pid):
    """(comm, kernel?, symbol) for every sample on the engine process."""
    for raw in script_lines(rundir, which):
        m = LINE.match(raw)
        if not m:
            continue
        comm, pid, _tid, ip, sym, dso = m.groups()
        if pid != engine_pid:
            continue
        kern = dso.startswith("[kernel") or int(ip, 16) >= 0xFFFF800000000000
        sym = soften(re.sub(r"\+0x[0-9a-f]+$", "", sym))
        yield comm.strip(), kern, sym


def thread_class(comm):
    return re.sub(r"[-_]?\d+$", "", comm) or comm


def main():
    argv = [a for a in sys.argv[1:] if not a.startswith("-")]
    if len(argv) < 2:
        sys.exit(__doc__)
    rundir = argv[0]
    which = argv[1] if argv[1] in ("flat", "idle") else "flat"
    rest = argv[2:] if argv[1] in ("flat", "idle") else argv[1:]
    mode = rest[0] if rest else "classes"
    prefix = rest[1] if len(rest) > 1 else ""
    top = 40
    for a in sys.argv[1:]:
        if a.startswith("--top="):
            top = int(a.split("=", 1)[1])
    verbose = "-v" in sys.argv[1:]

    engine_pid = open(os.path.join(rundir, "engine.pid")).read().strip()
    rate = 299.0  # perf_engine.sh records flat and idle at -F 299
    secs = record_seconds(os.path.join(rundir, f"{which}.data"))
    if not secs:
        sys.exit("FAIL: no record duration in the perf header")
    cpus = lambda n: n / rate / secs  # noqa: E731

    if mode == "classes":
        total = collections.Counter()
        kern = collections.Counter()
        threads = collections.defaultdict(set)
        for comm, k, _sym in samples(rundir, which, engine_pid):
            cls = thread_class(comm)
            total[cls] += 1
            kern[cls] += k
            threads[cls].add(comm)
        n = sum(total.values())
        print(f"== engine pid {engine_pid}, {which}, {secs:.1f} s record: {cpus(n):.2f} CPUs")
        print(f"{'CPUs':>6} {'kern':>5} {'share':>6} {'thr':>4}  class")
        for cls, c in total.most_common():
            print(f"{cpus(c):6.2f} {cpus(kern[cls]):5.2f} {100 * c / n:5.1f}% "
                  f"{len(threads[cls]):4d}  {cls}")
        return

    if mode == "who":
        pat = re.compile(prefix)
        rows = collections.Counter()
        n = 0
        for comm, _k, sym in samples(rundir, which, engine_pid):
            if pat.search(sym):
                n += 1
                rows[(thread_class(comm), sym[:110])] += 1
        print(f"== /{prefix}/: {cpus(n):.3f} CPUs")
        for (cls, sym), c in rows.most_common(top):
            print(f"{cpus(c):6.3f} {100 * c / max(1, n):5.1f}%  {cls:24s} {sym}")
        return

    rows = collections.Counter()
    examples = collections.defaultdict(collections.Counter)
    n = k = 0
    for comm, is_k, sym in samples(rundir, which, engine_pid):
        if not comm.startswith(prefix):
            continue
        n += 1
        k += is_k
        if mode == "syms":
            rows[("K " if is_k else "U ") + sym[:150]] += 1
        else:
            rules = KERNEL_BUCKETS if is_k else USER_BUCKETS
            label = next((b for b, r in rules if r.search(sym)),
                         "k: other" if is_k else "u: other")
            rows[label] += 1
            examples[label][sym[:110]] += 1
    if not n:
        sys.exit(f"FAIL: no engine samples on comm prefix '{prefix}'")
    print(f"== {prefix or 'engine'}: {cpus(n):.2f} CPUs  (kernel {cpus(k):.2f}, "
          f"user {cpus(n - k):.2f}; {n} samples, {secs:.1f} s)")
    for label, c in rows.most_common(top if mode == "syms" else None):
        print(f"{cpus(c):6.3f} {100 * c / n:5.1f}%  {label}")
        if verbose and mode == "buckets":
            for sym, cc in examples[label].most_common(5):
                print(f"{'':14}{cpus(cc):5.3f}  {sym}")


if __name__ == "__main__":
    main()
