#!/bin/bash
# Off-CPU census of one engine thread class (default: the ublk io workers):
# WHAT do they sleep on, WHO wakes them, and how long do they then wait for a CPU.
#
#   tools/offcpu/census.sh <tag> [config]
#   PHASES="sched offcpu" SECS=30 tools/offcpu/census.sh n1
#
# ATTACHES to a running engine under load (start the engine + fio first, past the
# burn). Every phase is its own window so one instrument's cost never lands in
# another's numbers, and every window is bracketed by `status` so `report.py`
# can print the load each section saw (⛔ not a price for the instrument: the box
# swings with the checkpoint cycle between sequential windows). ⚠ The bracket
# also spans bpftrace's attach + map dump (~25 s for uprobes); rates of a traced
# section divide by the TRACED seconds (`secs.<phase>`), not the bracket:
#
#   sched   /proc schedstat of every engine thread, NO tracing — on-CPU and
#           runqueue wait by class. The untraced window.
#   offcpu  offcpu.bt: per voluntary sleep of $COMM, the sleep's kernel stack x
#           the waker's comm, sleep time, runqueue time after the wake; plus
#           runqueue time after an involuntary preemption.
#   waker   wakerstack.bt: the waker's KERNEL STACK. ⛔ A waker comm is NOT
#           causal: an NVMe completion IRQ bills its wake to whatever thread it
#           interrupted (2026-10-05: 86.6 % of io-worker wakes were nvme_irq).
#   futex   perf futex WAIT enter/exit pairs on the $COMM tids, by user frames
#           (dwarf: only 2-3 frames survive here, enough to name the wait).
#   locks   uprobes on parking_lot's RwLock (shared / exclusive) and Mutex slow
#           paths, ALL engine threads: who waited for which lock, from which
#           caller. ⚠ The probes can inflate the waits they measure (9.3 thr vs
#           5.6 by perf once; ~1.1x another time) — rank, cross-check against a
#           counter before quoting.
#
# ⛔ Sampling/tracing only. Never gdb-attach or SIGSTOP a live ublk engine: the
#    kernel ublk timeout kills the device.
# ⛔ Never rebuild the binary while this runs: the uprobe offsets and every
#    symbol belong to the binary the engine was started from.
set -u

TAG=${1:?usage: census.sh <tag> [config]}
CFG=${2:-/root/onyx_storage/config/nvme-chunklet.toml}
B=/root/onyx_storage/target/release/onyx-storage
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=/root/offcpu/$TAG
PHASES=${PHASES:-"sched offcpu waker futex locks"}
SECS=${SECS:-20}            # sched / offcpu / locks windows
WAKER_SECS=${WAKER_SECS:-3} # kstack per wake is expensive
FUTEX_SECS=${FUTEX_SECS:-5}  # ~135 MB/s of dwarf records
# Thread-name prefix of the class under census. comm is truncated to 15 bytes.
COMM=${COMM:-ublk-io-worker}

PID=$(pgrep -x onyx-storage | head -1)
[ -n "$PID" ] || { echo "FAIL: no onyx-storage process" >&2; exit 1; }
EXE=$(readlink "/proc/$PID/exe")
case "$EXE" in *" (deleted)")
    echo "FAIL: $EXE — the binary was rebuilt under the engine; symbols are void" >&2
    exit 1 ;;
esac
pgrep -x fio >/dev/null || echo "⚠ no fio running — census of an idle engine" >&2

mkdir -p "$OUT"
echo "$PID" >"$OUT/pid"
echo "$COMM" >"$OUT/comm"
cp "/proc/$PID/maps" "$OUT/maps"
echo "$EXE" >"$OUT/exe"
# report.py resolves lock callers with addr2line against $EXE and refuses on a
# different build (a report run on another host's binary resolved to garbage).
readelf -n "$EXE" | awk '/Build ID/ {print $3}' >"$OUT/build-id"
NTHR=$(grep -l "^$COMM" /proc/"$PID"/task/*/comm 2>/dev/null | wc -l)
echo "$NTHR" >"$OUT/nthreads"
echo "census pid=$PID comm=$COMM threads=$NTHR phases='$PHASES' $(date -Is)" >"$OUT/plan"

# Literal substitution into a bpftrace template: strncmp needs a constant length.
render() {
    sed -e "s|@@COMM@@|$COMM|g" -e "s|@@COMMLEN@@|${#COMM}|g" "$1"
}

bracket() {  # bracket <phase> start|end
    date +%s.%N >"$OUT/t.$1.$2"
    "$B" -c "$CFG" status >"$OUT/status.$1.$2" 2>/dev/null
    # LV3 read-side range-lock counters live only in this knob's reply.
    "$B" -c "$CFG" lv3-unlocked-reads >"$OUT/lv3reads.$1.$2" 2>/dev/null
}

# parking_lot slow paths: RwLock shared (sh) / exclusive (ex), Mutex (mx). Entry
# on the RAW address (offset 0, from nm): a symbol uprobe is placed after the
# prologue, where the uretprobe has already swapped [sp] for its trampoline, so
# the caller read there is garbage. ⚠ Offsets are per BUILD — always regenerate.
gen_locks() {
    local syms addr sym kind
    syms=$(nm "$EXE" | grep -E '(parking_lot10raw_rwlock9RawRwLock(16lock_shared_slow|19lock_exclusive_slow)|parking_lot9raw_mutex8RawMutex9lock_slow)17h')
    for want in lock_shared_slow lock_exclusive_slow RawMutex9lock_slow; do
        if ! grep -q "$want" <<<"$syms"; then
            echo "FAIL: parking_lot $want not found in $EXE" >&2
            return 1
        fi
    done
    while read -r addr _ sym; do
        case "$sym" in
            *lock_shared_slow*) kind=sh ;;
            *lock_exclusive_slow*) kind=ex ;;
            *) kind=mx ;;
        esac
        cat <<EOF
uprobe:$EXE:0x$addr
/pid == \$1/
{
  @${kind}0[tid] = nsecs; @${kind}ra[tid] = *uptr((uint64 *)reg("sp")); @${kind}lk[tid] = arg0;
}
uretprobe:$EXE:$sym
/@${kind}0[tid]/
{
  \$d = nsecs - @${kind}0[tid]; \$ra = @${kind}ra[tid]; \$lk = @${kind}lk[tid];
  @${kind}_ns[comm, \$ra] = sum(\$d); @${kind}_n[comm, \$ra] = count();
  @${kind}_lock[\$ra, \$lk] = sum(\$d);
  delete(@${kind}0[tid]); delete(@${kind}ra[tid]); delete(@${kind}lk[tid]);
}
EOF
    done <<<"$syms"
    # In-flight entries are not results: drop them before bpftrace prints maps.
    echo 'interval:s:$2 {'
    for kind in sh ex mx; do
        echo "  clear(@${kind}0); clear(@${kind}ra); clear(@${kind}lk);"
    done
    echo '  exit();'
    echo '}'
}

for phase in $PHASES; do
    echo "phase $phase start $(date -Is)" >>"$OUT/plan"
    case "$phase" in
    sched)
        bracket sched start
        python3 "$HERE/schedsnap.py" "$PID" "$OUT/sched.start"
        sleep "$SECS"
        python3 "$HERE/schedsnap.py" "$PID" "$OUT/sched.end"
        bracket sched end
        ;;
    offcpu)
        render "$HERE/offcpu.bt" >"$OUT/offcpu.bt"
        bracket offcpu start
        echo "$SECS" >"$OUT/secs.offcpu"
        bpftrace "$OUT/offcpu.bt" "$PID" "$SECS" >"$OUT/offcpu.txt" 2>&1
        bracket offcpu end
        ;;
    waker)
        render "$HERE/wakerstack.bt" >"$OUT/wakerstack.bt"
        bracket waker start
        echo "$WAKER_SECS" >"$OUT/secs.waker"
        bpftrace "$OUT/wakerstack.bt" "$WAKER_SECS" >"$OUT/waker.txt" 2>&1
        bracket waker end
        ;;
    futex)
        TIDS=$(grep -l "^$COMM" /proc/"$PID"/task/*/comm | sed 's|.*/task/\([0-9]*\)/comm|\1|' | paste -sd,)
        # WAIT-family ops only: FUTEX_WAIT|PRIVATE (128), WAIT_BITSET|PRIVATE
        # (137), with CLOCK_REALTIME (393), shared WAIT_BITSET|CLOCK_REALTIME (265).
        bracket futex start
        perf record -q -o "$OUT/futex.data" -t "$TIDS" \
            -e syscalls:sys_enter_futex --filter 'op==128||op==137||op==393||op==265' \
            --call-graph dwarf,12288 -e syscalls:sys_exit_futex/call-graph=no/ \
            -- sleep "$FUTEX_SECS" 2>"$OUT/futex.perf.err"
        bracket futex end
        ;;
    locks)
        gen_locks >"$OUT/locks.bt" || continue
        bracket locks start
        echo "$SECS" >"$OUT/secs.locks"
        bpftrace "$OUT/locks.bt" "$PID" "$SECS" >"$OUT/locks.txt" 2>&1
        bracket locks end
        ;;
    *)
        echo "unknown phase '$phase'" >&2
        ;;
    esac
done
# Post-processing AFTER every window: dwarf unwinding ~270 MB per 2 s of
# recording takes minutes of a CPU, which must not land in a later phase.
if [ -f "$OUT/futex.data" ] && [ ! -f "$OUT/futex.txt" ]; then
    perf script -i "$OUT/futex.data" -F tid,time,event,trace,ip,sym \
        >"$OUT/futex.txt" 2>/dev/null && rm -f "$OUT/futex.data"
fi
echo "done $(date -Is)" >>"$OUT/plan"
python3 "$HERE/report.py" "$OUT" | tee "$OUT/report.txt"
