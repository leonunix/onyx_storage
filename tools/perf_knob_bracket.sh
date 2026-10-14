#!/bin/bash
# Same-engine perf bracket for a runtime knob: flat `perf record -a` profiles of
# alternating OFF/ON segments on ONE running engine, under one fio.
#
#   KNOB=<ipc knob> perf_knob_bracket.sh <tag> [config]
#   KNOB="<knob> <knob> ..." perf_knob_bracket.sh <tag>   # a bundle: A = all on,
#                                    B = all off, each restored to its own value
#
# Why: an off-critical-path CPU cut does not show in CPU/GiB or MiB/s on this
# box — the engine runs ~41 of its 44 confined CPUs and other classes soak up
# freed CPU at equal throughput (memory `leaf_compact_per_insert_cpu`, lb
# bracket). The saving has to be settled PER SYMBOL, with the arms in one
# process. Read the result with:
#
#   tools/perf_class_ledger.py /root/perfrun/<tag>/<seg> flat who '<regex>'
#   tools/perf_class_ledger.py /root/perfrun/<tag>/<seg> flat classes
#
# The engine must already be up (this never starts or stops it). ⛔ Never
# rebuild the binary while it runs (build-id ⇒ every user symbol `[unknown]`).
# ⛔ Stop any other fio first: this one is the only load.
set -u
TAG=${1:?usage: KNOB=<knob> perf_knob_bracket.sh <tag> [config]}
C=${2:-/root/onyx_storage/config/nvme-chunklet.toml}
KNOB=${KNOB:?set KNOB=<ipc knob>}
B=/root/onyx_storage/target/release/onyx-storage
SNAP=/root/onyx_storage/tools/cpu_snapshot.py
D=/root/perfrun/$TAG
SEGMENTS=${SEGMENTS:-"B1 A1 B2 A2"}
BURN=${BURN:-180}
SETTLE=${SETTLE:-60}
PROFILE=${PROFILE:-60}
mkdir -p "$D"
P=$(pgrep -x onyx-storage | head -1)
[ -n "$P" ] || { echo "FAIL: no onyx-storage process" >&2; exit 1; }
if pgrep -x fio >/dev/null; then
    echo "FAIL: another fio is running — stop it first (pkill -x fio)" >&2
    exit 1
fi
UBLK=$(ls -1 /dev/ublkb* | head -1)
declare -A SHIPPED
for k in $KNOB; do
    SHIPPED[$k]=$("$B" -c "$C" $k 2>/dev/null | tail -1)
    case "${SHIPPED[$k]}" in on|off) ;; *) echo "FAIL: $k reads '${SHIPPED[$k]}'" >&2; exit 2 ;; esac
done
NSEG=$(echo "$SEGMENTS" | wc -w)
# Each segment also pays status / cpu_snapshot / perf start-up and the write of
# flat.data (~80 s measured, 2026-10-08 zcb1): fio must outlive the LAST profile,
# or that segment is void (zcb1/zcb2 A2 were).
RUNTIME=$((BURN + NSEG * (SETTLE + PROFILE + 150) + 300))
# QD256 j16d16 4k-32k randrw 70/30, --norandommap (memory `fio_randommap_trims_io_size`).
fio --name=bracket --filename="$UBLK" --direct=1 --ioengine=io_uring --rw=randrw \
    --rwmixread=70 --bsrange=4k-32k --iodepth=16 --numjobs=16 --runtime="$RUNTIME" \
    --time_based --group_reporting --refill_buffers --norandommap \
    >"$D/fio.log" 2>&1 </dev/null &
FIO=$!
shipped=""
for k in $KNOB; do shipped="$shipped $k=${SHIPPED[$k]}"; done
echo "knobs:$shipped engine=$P ublk=$UBLK segments: $SEGMENTS" >"$D/plan"
sleep "$BURN"
for seg in $SEGMENTS; do
    case $seg in A*) want=on ;; B*) want=off ;; esac
    for k in $KNOB; do
        got=$("$B" -c "$C" $k $want 2>/dev/null | tail -1)
        [ "$got" = "$want" ] || { echo "FAIL $seg: $k echoed $got" >&2; kill $FIO; exit 2; }
    done
    sleep "$SETTLE"
    R=$D/$seg
    mkdir -p "$R"
    echo "$P" >"$R/engine.pid"
    "$B" -c "$C" status >"$R/status.flat.start" 2>/dev/null
    python3 "$SNAP" "$R/cpu.flat.start"
    date +%s >"$R/t.flat.start"
    for k in $KNOB; do "$B" -c "$C" $k 2>/dev/null; done >"$R/knob.start"
    perf record -a -F 299 -o "$R/flat.data" -- sleep "$PROFILE" >"$R/perf.log" 2>&1
    for k in $KNOB; do "$B" -c "$C" $k 2>/dev/null; done >"$R/knob.end"
    "$B" -c "$C" status >"$R/status.flat.end" 2>/dev/null
    python3 "$SNAP" "$R/cpu.flat.end"
    date +%s >"$R/t.flat.end"
    echo "$seg ($want) done $(date -Is)" | tee -a "$D/plan"
done
for k in $KNOB; do
    got=$("$B" -c "$C" $k "${SHIPPED[$k]}" 2>/dev/null | tail -1)
    echo "restored $k to '$got' (shipped ${SHIPPED[$k]})" | tee -a "$D/plan"
done
kill $FIO
wait $FIO 2>/dev/null
echo "bracket done $(date -Is)" | tee -a "$D/plan"
