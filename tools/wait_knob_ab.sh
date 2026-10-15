#!/bin/bash
# Interleaved A/B for a WAIT-STRATEGY runtime knob, INSIDE ONE PROCESS.
#
#   KNOB=<ipc knob> wait_knob_ab.sh <tag> [config]
#
# Knobs (A = on, B = off = baseline):
#   coalesce-try-recv  a pooled coalesce driver passes `ready_wait = ZERO` on
#                      every pass but one per rotation, and used to hand that to
#                      crossbeam's `recv_timeout`, whose Backoff (127 PAUSE + 4
#                      `sched_yield`) runs BEFORE the deadline check. `on` probes
#                      with `try_recv`. Watch class: flusher-coalesc.
#   lv2-park-first     the LV2 commit-log sync threads (prepare, write lanes,
#                      coordinator) receive with crossbeam's spin+yield `recv`.
#                      `on` parks at once (one-operation `Select`). Watch
#                      class: persistent-slot. ⚠ The lanes sit on the ack path,
#                      so mean write latency is a judge, not a footnote.
#   io-park-first      foreground IO path: a ublk io worker waiting for its next
#                      request and `ZoneManager` waiting for a read-pool reply.
#                      Watch class: ublk-io-worker-. ⚠ Both waits are inside the
#                      user IO latency, so mean read latency is a judge.
#   read-inline        a foreground host read's LV3 reads run on the calling
#                      ublk / direct-io worker as one chunklet `read_many_at`
#                      instead of one read-pool request (and two wakes) per
#                      extent. Watch class: read-pool-fg (idle under ON). ⚠ Mean
#                      read latency is THE judge; wakes/s is the mechanism.
#   durable-self-arm   a ublk write owing LV2 durability is parked on its
#                      dispatcher group by the io worker, which arms the wake
#                      itself, instead of being sent down the dispatcher channel
#                      (one dispatcher wake per write). Watch class: ublk-durable.
#                      Self-proof is the knob reply's counters (self_parked moves
#                      only under ON, routed only under OFF). ⚠ The dispatcher
#                      sits on the write ack path: mean write latency is THE judge.
#   lv3-unlocked-reads a healthy LV3 read (nothing to reconstruct) skips
#                      chunklet's outer range lock, which an LV3 batch write holds
#                      for the whole call over 4 MiB lock groups. Self-proof is the
#                      knob reply: unlocked/s > 0 only under ON, range_lock_ns/s
#                      collapses under ON. ⚠ The wait sat on the foreground read
#                      path: mean read latency is THE judge, then write MiB/s (the
#                      LV3 writers also queued behind readers).
#   lane-affine-regions  every region walk a flush lane makes (unaligned exact
#                      and one-block refills, the short-extent fallback, the
#                      aligned region claim) starts at the lane's own slice of
#                      regions instead of region 0, so writers stop interleaving
#                      their blocks in the same low regions and concurrent LV3
#                      batches stop meeting in one 4 MiB group of chunklet's
#                      outer range lock. Default OFF. Self-proof is the knob
#                      reply: unaligned_out_of_slice share collapses under ON.
#                      Judge: the report's LV3 table (grp thr, lv3 ms vs r6 ms),
#                      then write latency, then MiB/s.
#   lv3-exact-locks    LV3's chunklet key lock tables (outer range + inner
#                      stripe) use exact ranges instead of hashed buckets grouped
#                      1024 stripes to a bucket, so two LV3 batches exclude each
#                      other only when they share a stripe. Each flip quiesces
#                      LV3 for an instant. Default OFF. Self-proof is the knob
#                      reply: under ON the hashed range/stripe waits stop moving
#                      and only exact waits move. Judge: the report's LV3 table
#                      (lockthr, lv3 ms vs r6 ms), then write latency, MiB/s.
#   reclaim-parallel   the retired set is reclaimed by `gc.reclaim_workers`
#                      threads, each over its own slice of shards, back to back
#                      until caught up, instead of one 1,048,576-block batch per
#                      GC cycle (5 s sleep + single-thread work). Default ON
#                      (2026-10-07: MiB/s +24 %, read lat −26 %, write −15 %).
#                      Self-proof is the knob reply: passes/s and blocks/s move
#                      only under ON. ⛔ It changes the REGIME (free space,
#                      fragmentation), whose time constant is tens of minutes:
#                      run `ATTACH=1 SEGMENTS="B1 A1 B2" SETTLE=600 MEASURE=900`
#                      or longer, and judge on the report's regime table.
#   raw-split          an uncompressed unit no free run can hold whole is split
#                      into one-block units instead of failing its allocation
#                      (SpaceExhausted) and retrying. Self-proof is the report's
#                      flush table: split/s > 0 only under ON, errors/s only
#                      under OFF. The yield self-proof line does not apply.
#   metadb-leaf-reuse  an L2P leaf overwrite whose old unit dies with it
#                      rewrites that unit-dict entry in place instead of
#                      compacting the whole leaf page (`compact_in_place_full`,
#                      which ran once per written LBA on incompressible data:
#                      102k/s at 99k LBAs/s, 1.9 CPU of metadb-ckpt). Default
#                      ON. Self-proof is the knob reply: in_place/s moves only
#                      under ON, compactions/s collapses under ON. It shortens
#                      the checkpoint, which governs the LV2 ring: drain-side,
#                      so `SETTLE=120 MEASURE=300`. Judge: engine CPU/GiB, then
#                      write latency, then MiB/s.
#   read-direct        a foreground host read's LV3 reads are decoded straight
#                      into the ublk buffer (raw extents DMA there, CRC in place;
#                      compressed units decompress there) instead of one `Vec`
#                      per read that the zone manager copies in. Default ON.
#                      Self-proof is the knob reply: direct_dma/s moves only
#                      under ON. ⚠ It is on the read path: mean read latency is
#                      THE judge, then io-worker memmove in a perf bracket.
#   io-worker-jsq      a ublk request goes to the io worker group (4 channels of
#                      8) with the fewest outstanding requests instead of
#                      round-robin, which queues behind a busy group while
#                      another group's workers are parked. Default ON
#                      (2026-10-08 jsq1: qwait and engine latency down every
#                      pair, MiB/s flat).
#                      Self-proof is the knob reply: redirected/s moves only
#                      under ON. Judge: the report's ublk split (rd/wr qwait),
#                      then MiB/s (= end-to-end at fixed QD), then latency.
#   block-write-lock   a whole-block append takes its blocks' stripes in the zone
#                      manager's 4096-stripe table (d201090), held across the
#                      WHOLE `append_deferred` — ring backpressure and stage-permit
#                      waits included. `off` takes none: ⛔ valid ONLY on an
#                      aligned-only load (fio's default blockalign = min bs = 4k);
#                      the reply's partial/s must stay 0. Default ON. Self-proof is
#                      the knob reply: exclusive/s (or shared/s) moves only under
#                      ON, unlocked/s only under OFF; contended/s and wait_us/s are
#                      the lock census. Judge: fio e2e latency, then MiB/s.
#   block-write-lock-shared  whole-block appends take those stripes SHARED (a
#                      partial RMW still takes its block's stripe exclusively), so
#                      two unrelated whole-block appends hashing to one stripe stop
#                      queueing behind each other. Correct both ways. Default ON
#                      (2026-10-09 bwl2: contended/s 0 under ON; MiB/s and fio
#                      read mean better every pair, +0.5..+2.3 % / −0.7..−2.5 %
#                      drift-corrected). Self-proof: shared/s moves only under
#                      ON, exclusive/s only under OFF. Judge as block-write-lock.
#   metadb-read-batch  metadb `multi_get` probes the L2P buffer with one lock
#                      per ring slot per shard batch (and skips the read view
#                      when the buffer answered the whole batch) instead of up
#                      to three slot mutexes per LBA. Default ON. Self-proof is
#                      the knob reply: batched/s moves only under ON, scalar/s
#                      only under OFF. ⚠ It is on the read path (twice per host
#                      read: lookup + post-pin re-check): the report's ublk `rd
#                      worker` us/op is the mechanism, mean read latency THE
#                      judge, then MiB/s.
#   hazard-batch       a host read pins all its LV3 blocks with ONE hazard
#                      guard (`pin_batch`, shards by 8-block group, one lock per
#                      run) instead of one `pin_many` guard per mapped LBA (own
#                      Vec, Arc clone, two process-wide counter RMWs, one lock
#                      per block). Default ON. Self-proof is the knob reply:
#                      batch_calls/s moves only under ON. Judge as
#                      metadb-read-batch.
#   read-recheck-gen   a host read under 32 LBAs skips its post-pin metadata
#                      re-check (the second multi_get) when the hazard table's
#                      free generation did not move between its lookup and its
#                      pins. Default ON (2026-10-09 rcg: io worker time and
#                      engine read latency lower in all 7 pairs, fio read mean
#                      ~2 %). Self-proof is the knob
#                      reply: skipped/s moves only under ON; free_generation/s
#                      is the rate that forces a re-check under ON. Judge as
#                      metadb-read-batch.
#   read-scratch       a host read runs on its thread's reused Vecs (zone
#                      manager, inline read pool, pin_batch, metadb multi_get)
#                      instead of ~40 fresh ones per read. Default ON (2026-10-14
#                      rsb1: io-worker allocator −0.41 CPU; rs1: e2e inside
#                      spread). Self-proof is the knob reply: pooled/s moves only
#                      under ON, fresh/s only under OFF. Mechanism is the io
#                      workers' allocator samples (perf_knob_bracket.sh); this
#                      harness only answers "no regression": read latency, MiB/s.
#   chunklet-scratch   chunklet's healthy read path (R6 carve, SQE build, CQ
#                      drain lists) runs on its thread's reused Vecs. Default
#                      ON (2026-10-14 csb1: io-worker allocator −0.19 CPU; cs1:
#                      read latency −2.6..−7.8 % ON in 3/3 pairs, inside
#                      spread). Self-proof is the knob reply: pooled/s moves
#                      only under ON. Judge as read-scratch.
#   payload-pool       LV2 write payloads come from / go back to bounded
#                      per-length free lists (src/mem/payload.rs) instead of a
#                      jemalloc large-class allocation on the io worker and a
#                      free on a flusher. Default ON (2026-10-14: v1 FIFO
#                      channel REGRESSED MiB/s 3.5-7.9 % on cold buffers; v2
#                      warm LIFO stacks: ppb2 engine allocator −0.23 CPU,
#                      pp3/pp4 e2e inside spread, write worker lower 6/6). Self-proof
#                      is the knob reply: hits/s moves only under ON (evicted/s = oldest buffers dropped from a full class). Judge as
#                      read-scratch, plus the flusher classes' allocator time.
#   io-write-pool      every non-READ ublk request goes to a separate pool of
#                      `ublk.write_io_workers` threads (`ublk-io-wr-*`, default
#                      8) instead of the shared io worker pool, so a read never
#                      queues behind a write parked on a full LV2 ring.
#                      Default OFF. Self-proof is the knob reply: write_pool/s
#                      moves only under ON. Judge: the report's ublk split (rd
#                      qwait first, wr qwait second), then fio read AND write
#                      e2e latency, then MiB/s.
#   io-workers-wide    the shared ublk io worker pool serves with all
#                      `ublk.io_workers_wide` workers it was spawned with
#                      instead of the first `io_workers` (rounded up to groups
#                      of 8). Default OFF; needs io_workers_wide > io_workers in
#                      the config. Self-proof is the knob reply: wide/s moves
#                      only under ON. Judge: MiB/s (= e2e at fixed QD) and the
#                      ublk split rd qwait, then fio read/write e2e.
#   io-cascade-wake    an idle ublk io worker parks on its group's cascade parker
#                      instead of inside the crossbeam channel; the queue thread
#                      wakes at most one worker per group while no wake is in
#                      flight and the worker that takes an item wakes the next
#                      ones the backlog needs. Default OFF. Self-proof is the
#                      knob reply: parks/s moves only under ON (sender_wakes vs
#                      worker_wakes says who paid). Judge: the ublk queue
#                      threads' CPU (schedstat), MiB/s, rd qwait, fio e2e.
#   bg-nice            PSEUDO-knob, no engine side (see `bg_nice` below): the
#                      background thread classes run at nice BG_NICE (default 5)
#                      instead of 0, so under CPU contention the ublk io workers
#                      (which spend about as long runnable-but-waiting as on CPU)
#                      win the runqueue; idle CPUs still go to the background.
#                      Self-proof is the reply: reniced= equals bg= under ON, 0
#                      under OFF. ⚠ The drain runs in those classes: judge read
#                      AND write e2e latency, MiB/s and the ring% / regime table.
#                      ⛔ 2026-10-09, nice 5, 7 pairs over 2 runs: no effect
#                      (st3 MiB/s +3..5 % ON, st4 +0.6/−2.4/+1.5/+3.0 % OFF).
#   fg-rt              PSEUDO-knob, no engine side (`tools/fg_sched.py`): the
#                      foreground classes (FG_CLASSES: ublk io workers, queue
#                      threads, durability dispatchers, LV2 commit-log lanes —
#                      `affinity::name_uses_foreground_set`) run SCHED_RR at
#                      FG_RT_PRIO (default 1) instead of SCHED_OTHER, so a woken
#                      foreground thread preempts a background one on another
#                      CPU instead of queueing behind whatever its own CPU runs.
#                      Self-proof is the reply: set= equals fg= under ON, 0 under
#                      OFF; mechanism is the per-segment schedstat
#                      (`sched.<seg>.*`): foreground runqueue wait collapses
#                      under ON. ⚠ The background (the drain) loses the CPU the
#                      foreground gains: judge read AND write e2e latency, MiB/s
#                      and ring%, and the write worker's ring-space wait.
#   fg-slice           PSEUDO-knob, same classes: SCHED_OTHER with an EEVDF
#                      custom slice of FG_SLICE_US (default 100; Linux >= 6.12)
#                      instead of the 3 ms default, so PREEMPT_SHORT lets a woken
#                      foreground thread preempt a long-slice one on ITS CPU.
#                      Self-proof and judge as fg-rt.
#
# CPU ledger #2 (2026-10-01) counted 1.17 M sched_yield/s machine-wide (memory
# `cpu_ledger_2_channel_spin_yield`).
#
# JUDGE ORDER -- mechanism first, throughput last:
#
#   1. self-proof   -- per-thread sched_yield/s of the watched class must
#                      collapse under ON and come back under OFF. If it does not
#                      follow the knob, the arms are one arm.
#   2. engine CPUs  -- utime+stime of the engine process over the window
#   3. ctx-sw/s     -- /proc/stat `ctxt`, machine-wide
#   4. latency      -- mean read/write latency from `user_io_latency_ns`
#   5. throughput   -- status delta, inside the same-arm bracket
set -u

TAG=${1:?usage: KNOB=<knob> wait_knob_ab.sh <tag> [config]}
CFG=${2:-/root/onyx_storage/config/nvme-chunklet.toml}
B=/root/onyx_storage/target/release/onyx-storage
OUT=/root/waitab/$TAG
# Fixed burn: on this pool the ring oscillates under checkpoint pressure and
# never satisfies a stillness gate (memory `metadb_page_pool`, p2). Match
# regimes on ring%/MiB/s in the report instead.
BURN=${BURN:-1200}
# A flip changes the next probe; nothing has to drain. Settle only covers the
# status/perf start-up skew.
SETTLE=${SETTLE:-15}
MEASURE=${MEASURE:-120}
# QD256 j16d16 4k-32k randrw 70/30 — the canonical shape. ⛔ Any other QD must
# be agreed first and stated in the conclusion (memory
# `qd_ladder_congestion_collapse`).
RWMIX=${RWMIX:-70}
JOBS=${JOBS:-16}
DEPTH=${DEPTH:-16}
SEGMENTS=${SEGMENTS:-"A1 B1 A2 B2 A3 B3"}
ATTACH=${ATTACH:-0}
# ⛔ `--norandommap` by default. Without it fio keeps a per-job random map and
# TRIMS each IO to the still-unwritten blocks at its offset, so the mean IO size
# slides as the map fills (2026-10-07 rp1: read 17.75 → 11.28 KiB/op over 57 min,
# with partial resets) — every MiB/s or IOPS comparison between segments far
# apart in fio time is confounded by it. FIO_EXTRA="" restores the old shape.
FIO_EXTRA=${FIO_EXTRA---norandommap}
KNOB=${KNOB:?set KNOB=coalesce-try-recv|lv2-park-first|io-park-first|read-inline|raw-split|durable-self-arm|lv3-unlocked-reads|lane-affine-regions|lv3-exact-locks|reclaim-parallel|metadb-leaf-reuse|read-direct|io-worker-jsq|block-write-lock|block-write-lock-shared|metadb-read-batch|hazard-batch|read-recheck-gen|read-scratch|chunklet-scratch|payload-pool|io-write-pool|io-workers-wide|io-cascade-wake|bg-nice|fg-rt|fg-slice}

mkdir -p "$OUT"
echo "$MEASURE" >"$OUT/measure"
echo "$KNOB" >"$OUT/knob"
SOCK=$(sed -n 's/^socket_path *= *"\(.*\)"/\1/p' "$CFG" | head -1)

# ⚠ `start` opens the chunklet pool twice inside ONE process and the second
# flock can race the first one's release (memory
# `chunklet_fresh_pool_double_open_flock_race`): wait until every PD is
# lockable, drop the stale socket, retry ONLY that failure.
start_engine() {
    local attempt pid busy d
    for attempt in 1 2 3 4 5 6 7 8; do
        for _ in $(seq 1 30); do
            busy=0
            for d in /dev/nvme[0-9]n1; do
                flock -n "$d" true 2>/dev/null || busy=1
            done
            [ "$busy" = 0 ] && break
            sleep 1
        done
        [ -n "$SOCK" ] && rm -f "$SOCK" "$SOCK.io"
        echo "=== start attempt $attempt $(date -Is)" >>"$OUT/engine.log"
        RUST_LOG=${RUST_LOG:-"info,onyx_storage::io::block_backend=error,onyx_chunklet::pool::ld_ops=error"} \
            nohup "$B" -c "$CFG" start -v fio-volume >>"$OUT/engine.log" 2>&1 </dev/null &
        pid=$!
        for _ in $(seq 1 20); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 1
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "engine pid $pid (start attempt $attempt)" >>"$OUT/plan"
            ENGINE_PID=$pid
            return 0
        fi
        if ! tail -5 "$OUT/engine.log" | grep -qE "flock|held by another|PoolLocked"; then
            echo "FAIL: engine exited, and not on the flock race (see $OUT/engine.log)" >&2
            return 1
        fi
        sleep 3
    done
    echo "FAIL: engine lost the flock race 8 times in a row" >&2
    return 1
}

if [ "$ATTACH" = "0" ]; then
    start_engine || exit 1
fi
ENGINE_PID=${ENGINE_PID:-$(pgrep -x onyx-storage | head -1)}
[ -n "$ENGINE_PID" ] || { echo "FAIL: no onyx-storage process" >&2; exit 1; }

UBLK=""
for _ in $(seq 1 360); do
    UBLK=$(ls -1 /dev/ublkb* 2>/dev/null | head -1)
    [ -n "$UBLK" ] && break
    if ! kill -0 "$ENGINE_PID" 2>/dev/null; then
        echo "FAIL: engine died before ublk came up (see $OUT/engine.log)" >&2
        exit 1
    fi
    sleep 2
done
[ -n "$UBLK" ] || { echo "FAIL: no /dev/ublkb* (see $OUT/engine.log)" >&2; exit 1; }
sleep 5

# ⚠ Every knob read / flip goes through here. 2026-10-09: one flip failed
# instantly with no reply (stderr was discarded, so the cause is unknown) and
# voided a whole restart bracket. Up to 3 tries, 5 s apart; a failed try's
# stderr is kept in $OUT/cli_errors.log.
# `bg-nice` is a pseudo-knob with no engine side: `on` renices every engine
# thread of a BACKGROUND class to BG_NICE (default 5), `off` back to 0. The
# foreground — ublk io workers, ublk queue threads, the durability dispatchers
# and the LV2 commit-log lanes (`persistent-slot`, on the write ack path) — is
# never touched. Reply: `reniced=` background threads at BG_NICE, `bg=` all
# background threads, then on/off. Threads spawned after a flip keep nice 0.
BG_CLASSES='^(flusher-|lv3-batch-|onyx-metadb-app|metaio|metadb-|gc-|dedup-scanner|read-pool|onyx-lineage)'
bg_nice() {
    local want=${1:-} n=${BG_NICE:-5} val task comm total=0 at=0 nice
    if [ -n "$want" ]; then
        case "$want" in on) val=$n ;; off) val=0 ;; *) echo "error: bg-nice [on|off]"; return ;; esac
        for task in /proc/$ENGINE_PID/task/*; do
            comm=$(cat "$task/comm" 2>/dev/null) || continue
            [[ $comm =~ $BG_CLASSES ]] && renice -n "$val" -p "${task##*/}" >/dev/null 2>&1
        done
    fi
    for task in /proc/$ENGINE_PID/task/*; do
        comm=$(cat "$task/comm" 2>/dev/null) || continue
        [[ $comm =~ $BG_CLASSES ]] || continue
        total=$((total + 1))
        nice=$(awk '{print $19}' "$task/stat" 2>/dev/null)
        [ "$nice" = "$n" ] && at=$((at + 1))
    done
    echo "reniced=$at bg=$total"
    if [ "$at" -gt 0 ] && [ "$at" -eq "$total" ]; then echo on; elif [ "$at" -eq 0 ]; then echo off; else echo mixed; fi
}

# `fg-rt` / `fg-slice`: pseudo-knobs on the foreground classes' scheduling
# class (`tools/fg_sched.py`, which prints `set=<n> fg=<m>` then on/off/mixed).
FG_CLASSES='^(ublk-|persistent-slot|ckuring-fg-)'
fg_sched() {
    local mode
    case "$KNOB" in
        fg-rt) mode="rr:${FG_RT_PRIO:-1}" ;;
        fg-slice) mode="slice:${FG_SLICE_US:-100}" ;;
    esac
    python3 /root/onyx_storage/tools/fg_sched.py "$ENGINE_PID" "$FG_CLASSES" "$mode" ${1:+"$1"}
}

knob() {
    if [ "$1" = bg-nice ]; then
        bg_nice "${2:-}" | tail -1
        return 0
    fi
    case "$1" in fg-rt|fg-slice)
        fg_sched "${2:-}" | tail -1
        return 0 ;;
    esac
    local try out err
    err=$(mktemp)
    for try in 1 2 3; do
        out=$("$B" -c "$CFG" "$@" 2>"$err" | tail -1)
        case "$out" in on|off) rm -f "$err"; echo "$out"; return 0 ;; esac
        { echo "=== $(date -Is) try $try: $* -> '$out'"; cat "$err"; } >>"$OUT/cli_errors.log"
        sleep 5
    done
    rm -f "$err"
    echo "$out"
}

# ⭐ Self-proof of the SWITCH, both ways, before any measurement. An engine
# built before this knob answers with an error, which fails here — that is the
# "rsync ≠ rebuild" guard. ⚠ `tail -1`, stderr dropped: the CLI logs first.
SHIPPED=$(knob $KNOB)
case "$SHIPPED" in on|off) ;; *)
    echo "FAIL: $KNOB reads '$SHIPPED' — engine predates this knob? (rsync ≠ rebuild)" >&2
    exit 2 ;;
esac
echo "$KNOB starts at '$SHIPPED' (restored after the segments)" >>"$OUT/plan"
for want in off on; do
    got=$(knob $KNOB "$want")
    if [ "$got" != "$want" ]; then
        echo "FAIL self-proof: asked for '$want', engine echoed '$got'" >&2
        exit 2
    fi
done
echo "self-proof ok: $KNOB moves both ways" >>"$OUT/plan"
# ⛔ The proof ends on `on`. Burn on the SHIPPED value: for a default-off knob
# the burn would otherwise run the arm under test (2026-10-07, reclaim-parallel:
# the workers reclaimed through the first 7 min of the burn).
got=$(knob $KNOB "$SHIPPED")
if [ "$got" != "$SHIPPED" ]; then
    echo "FAIL: could not restore $KNOB to '$SHIPPED' before the burn (echoed '$got')" >&2
    exit 2
fi

# ⛔ Every OTHER runtime knob must be on its shipped value, or this measures
# whatever an earlier A/B left behind (2026-10-01: a ledger nearly profiled a
# pool-OFF engine).
OTHERS="metadb-page-pool metadb-ckpt-pool mem-arena mem-arena-lv2 coalesce-try-recv lv2-park-first read-inline raw-split durable-self-arm lv3-unlocked-reads reclaim-parallel metadb-leaf-reuse read-direct io-worker-jsq block-write-lock block-write-lock-shared metadb-read-batch hazard-batch read-recheck-gen read-scratch chunklet-scratch payload-pool"
for k in $OTHERS; do
    [ "$k" = "$KNOB" ] && continue
    got=$(knob $k)
    if [ "$got" != on ]; then
        echo "FAIL: $k reads '$got', not the shipped 'on'" >&2
        exit 2
    fi
done
echo "other knobs read back on: $OTHERS (minus $KNOB)" >>"$OUT/plan"

# The knob's full reply (counters, not just on/off) for the report.
knob_reply() {
    case "$KNOB" in
        bg-nice) bg_nice ;;
        fg-rt|fg-slice) fg_sched ;;
        *) "$B" -c "$CFG" $KNOB 2>/dev/null ;;
    esac
}

NSEG=$(echo "$SEGMENTS" | wc -w)
RUNTIME=$((BURN + NSEG * (SETTLE + MEASURE + 60) + 300))
# fio's log timestamps are ms since its start: the report maps segments onto
# them with this (host-side end-to-end latency per segment, `lat_*`/`hist_*`).
date +%s.%N >"$OUT/t.fio.start"
fio --name=onyx-waitab --filename="$UBLK" --direct=1 --ioengine=io_uring \
    --rw=randrw --rwmixread="$RWMIX" --bsrange=4k-32k --iodepth="$DEPTH" \
    --numjobs="$JOBS" --runtime="$RUNTIME" --time_based --group_reporting \
    --refill_buffers $FIO_EXTRA --write_bw_log="$OUT/bw" --log_avg_msec=5000 \
    --write_lat_log="$OUT/lat" --write_hist_log="$OUT/hist" --log_hist_msec=5000 \
    >"$OUT/fio.log" 2>&1 </dev/null &
FIOPID=$!
echo "fio pid $FIOPID ublk=$UBLK runtime ${RUNTIME}s segments: $SEGMENTS extra: '$FIO_EXTRA'" >>"$OUT/plan"

# Engine CPU ticks (utime + stime), fields 14/15 of /proc/<pid>/stat. The comm
# field has no spaces here, so plain field numbering holds.
engine_ticks() {
    awk '{print $14 + $15}' "/proc/$ENGINE_PID/stat" 2>/dev/null
}

# Machine-wide: busy ticks, total ticks, context switches.
machine_snapshot() {
    awk '/^cpu / {t=0; for (i=2; i<=NF; i++) t+=$i; print "busy", t-$5-$6; print "total", t}
         /^ctxt / {print "ctxt", $2}' /proc/stat
}

sleep "$BURN"
echo "burn done after ${BURN}s $(date -Is)" >>"$OUT/plan"

for seg in $SEGMENTS; do
    case "$seg" in
        A*) want=on ;;
        B*) want=off ;;
    esac
    got=$(knob $KNOB "$want")
    if [ "$got" != "$want" ]; then
        echo "FAIL: segment $seg wanted '$want', engine echoed '$got'" >&2
        exit 2
    fi
    echo "$got" >"$OUT/knob.$seg"
    sleep "$SETTLE"

    date +%s.%N >"$OUT/t.$seg.start"
    engine_ticks >"$OUT/ticks.$seg.start"
    machine_snapshot >"$OUT/stat.$seg.start"
    "$B" -c "$CFG" status >"$OUT/status.$seg.start" 2>/dev/null
    knob_reply >"$OUT/knobreply.$seg.start"
    # Per-thread schedstat (on-CPU / runqueue ns): the mechanism of any knob
    # that moves who waits for a CPU. Milliseconds, not the ~27 s of a shell loop.
    python3 /root/onyx_storage/tools/offcpu/schedsnap.py "$ENGINE_PID" "$OUT/sched.$seg.start"
    # Both perf runs sit inside the status window. Counting, not recording: at
    # ~1 M events/s a `perf record` of the tracepoint is itself the load.
    perf stat -a -x, -e syscalls:sys_enter_sched_yield,syscalls:sys_enter_futex \
        -- sleep "$MEASURE" 2>"$OUT/yield.$seg" &
    STATPID=$!
    perf stat --per-thread -p "$ENGINE_PID" -x, -e syscalls:sys_enter_sched_yield \
        -- sleep "$MEASURE" 2>"$OUT/yield_thread.$seg" &
    THRPID=$!
    wait "$STATPID" "$THRPID" 2>/dev/null
    "$B" -c "$CFG" status >"$OUT/status.$seg.end" 2>/dev/null
    python3 /root/onyx_storage/tools/offcpu/schedsnap.py "$ENGINE_PID" "$OUT/sched.$seg.end"
    knob_reply >"$OUT/knobreply.$seg.end"
    machine_snapshot >"$OUT/stat.$seg.end"
    engine_ticks >"$OUT/ticks.$seg.end"
    date +%s.%N >"$OUT/t.$seg.end"
    echo "segment $seg ($want) done $(date -Is)" >>"$OUT/plan"
done

# ⛔ Leave the engine on the SHIPPED arm. The last segment is B (off).
got=$(knob $KNOB "$SHIPPED")
echo "knob restored to '$got' after the segments" >>"$OUT/plan"
[ "$got" = "$SHIPPED" ] || echo "⚠ FAILED to restore $KNOB to $SHIPPED (engine echoed '$got')" >&2

echo "done; engine and fio still running. Report with:"
echo "  tools/wait_knob_report.py $OUT"
echo "Stop with:  pkill -x fio; $B -c $CFG stop"
