use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::buffer::pool::{AppendPayload, BufferAppendTicket, Request, WriteBufferPool};
use crate::error::OnyxResult;
use crate::io::engine::IoEngine;
use crate::io::repair::is_unit_good;
use crate::io::read_pool::{ForegroundDst, ForegroundRead, ReadPool};
use crate::mem::payload::Payload;
use crate::mem::scratch::{recycle_vec, Scratch, ScratchSet};
use crate::meta::schema::BlockmapValue;
use crate::meta::store::MetaStore;
use crate::metrics::EngineMetrics;
use crate::space::allocator::SpaceAllocator;
use crate::space::hazard::PbaHazardGuard;
use crate::types::{Lba, VolumeId, ZoneId, BLOCK_SIZE};
use crate::zone::read;
use onyx_metadb::VolumeOrdinal;

// Normal ublk reads top out at 1 MiB (256 LBAs in the detailed profile). Once
// metadb range reads only touch the leaf shards covered by the request, the
// range path is cheaper for medium/large reads because it skips per-LBA hole
// probes on sparse volumes. Tiny reads stay on multi_get: range iterator setup
// is measurably more expensive for the 4K-32K fio mix.
const RANGE_META_LOOKUP_MIN_LBAS: u32 = 32;
type ReadUnitKey = (u64, u16, u32);

struct ReadUnitGroup {
    mapping: BlockmapValue,
    members: Vec<(usize, u16)>, // (out_buf slot, offset_in_unit)
    _hazard_guards: Vec<PbaHazardGuard>,
}

struct RawExtentGroup {
    start_slot: usize,
    mappings: Vec<BlockmapValue>,
    _hazard_guards: Vec<PbaHazardGuard>,
}

struct PinnedMapping {
    slot: usize,
    mapping: BlockmapValue,
    hazard_guard: Option<PbaHazardGuard>,
}

enum ReadBatchOutcome {
    Complete,
    Retry(VolumeOrdinal),
}

/// One host read's per-call `Vec`s (`read-scratch`, see `crate::mem::scratch`),
/// from the buffer probe to the `read_foreground_into` hand-off. `carve_out`
/// and `with_dst` borrow the host buffer, so they rest empty as `'static`.
#[derive(Default)]
struct ReadScratch {
    buffer_hits: Vec<Option<crate::buffer::commit_log::PendingEntry>>,
    pending_lbas: Vec<u64>,
    pending_slots: Vec<u32>,
    l2p: Vec<Option<onyx_metadb::L2pValue>>,
    mappings: Vec<Option<BlockmapValue>>,
    mapped_units: Vec<(usize, BlockmapValue)>,
    pinned_units: Vec<PinnedMapping>,
    raw_extents: Vec<RawExtentGroup>,
    /// Emptied raw-extent mapping `Vec`s for the next read's extents, handed
    /// back by `ReadPool::read_foreground_into`. Kept by `clear`.
    extent_vecs: Vec<Vec<BlockmapValue>>,
    reads: Vec<ForegroundRead>,
    shapes: Vec<Option<Vec<u16>>>,
    ranges: Vec<(usize, usize)>,
    guards: Vec<Vec<PbaHazardGuard>>,
    carve_order: Vec<usize>,
    carve_out: Vec<Option<&'static mut [u8]>>,
    with_dst: Vec<(ForegroundRead, ForegroundDst<'static>)>,
}

impl ScratchSet for ReadScratch {
    fn clear(&mut self) {
        self.buffer_hits.clear();
        self.pending_lbas.clear();
        self.pending_slots.clear();
        self.l2p.clear();
        self.mappings.clear();
        self.mapped_units.clear();
        // Drops any hazard guard still held: a read's pins end with its call.
        self.pinned_units.clear();
        self.raw_extents.clear();
        self.reads.clear();
        self.shapes.clear();
        self.ranges.clear();
        self.guards.clear();
        self.carve_order.clear();
        self.carve_out.clear();
        self.with_dst.clear();
    }
}

thread_local! {
    static READ_SCRATCH: Cell<ReadScratch> = Cell::new(ReadScratch::default());
}

impl RawExtentGroup {
    /// `mappings` is an empty `Vec` to reuse (`ReadScratch::extent_vecs`).
    fn new(slot: usize, mapping: BlockmapValue, mut mappings: Vec<BlockmapValue>) -> Self {
        mappings.push(mapping);
        Self {
            start_slot: slot,
            mappings,
            _hazard_guards: Vec::new(),
        }
    }

    fn can_extend(&self, slot: usize, mapping: &BlockmapValue) -> bool {
        let Some(prev) = self.mappings.last() else {
            return false;
        };
        slot == self.start_slot + self.mappings.len()
            && is_single_raw_block(prev)
            && is_single_raw_block(mapping)
            && mapping.pba.0 == prev.pba.0 + 1
    }
}

#[inline]
fn is_single_raw_block(mapping: &BlockmapValue) -> bool {
    mapping.compression == 0
        && mapping.slot_offset == 0
        && mapping.unit_compressed_size == BLOCK_SIZE
        && mapping.unit_original_size == BLOCK_SIZE
        && mapping.unit_lba_count == 1
        && mapping.offset_in_unit == 0
}

fn push_read_unit_group(
    groups: &mut HashMap<ReadUnitKey, ReadUnitGroup>,
    slot: usize,
    mapping: BlockmapValue,
    hazard_guard: Option<PbaHazardGuard>,
) {
    let key: ReadUnitKey = (
        mapping.pba.0,
        mapping.slot_offset,
        mapping.unit_compressed_size,
    );
    let entry = groups.entry(key).or_insert_with(|| ReadUnitGroup {
        mapping,
        members: Vec::new(),
        _hazard_guards: Vec::new(),
    });
    if let Some(guard) = hazard_guard {
        entry._hazard_guards.push(guard);
    }
    entry.members.push((slot, mapping.offset_in_unit));
}

fn copy_pending_block(
    pending: &crate::buffer::commit_log::PendingEntry,
    lba: u64,
    vol_created_at: u64,
    dst: &mut [u8],
) -> bool {
    if vol_created_at != 0 && pending.vol_created_at != vol_created_at {
        return false;
    }
    let entry_end = pending.start_lba.0.saturating_add(pending.lba_count as u64);
    if lba < pending.start_lba.0 || lba >= entry_end {
        return false;
    }
    let Some(payload) = pending.payload.as_ref() else {
        return false;
    };
    let offset = (lba - pending.start_lba.0) as usize * BLOCK_SIZE as usize;
    let end = offset + BLOCK_SIZE as usize;
    if end > payload.len() {
        return false;
    }
    dst.copy_from_slice(&payload[offset..end]);
    true
}

/// Split `buf` into the byte ranges `(start, len)` (any order), returned in
/// the order given. `None` if two ranges overlap or one runs past the end.
#[cfg(test)]
fn carve_disjoint<'a>(buf: &'a mut [u8], ranges: &[(usize, usize)]) -> Option<Vec<&'a mut [u8]>> {
    let mut out = Vec::new();
    carve_disjoint_into(buf, ranges, &mut Vec::new(), &mut out)?;
    out.into_iter().collect()
}

/// [`carve_disjoint`] into `out` (one `Some` piece per range, in the order
/// given), sorting through `order`; both are cleared first and reusable.
fn carve_disjoint_into<'a>(
    buf: &'a mut [u8],
    ranges: &[(usize, usize)],
    order: &mut Vec<usize>,
    out: &mut Vec<Option<&'a mut [u8]>>,
) -> Option<()> {
    order.clear();
    order.extend(0..ranges.len());
    order.sort_unstable_by_key(|&i| ranges[i].0);
    out.clear();
    out.resize_with(ranges.len(), || None);
    let mut rest = buf;
    let mut base = 0usize;
    for &i in order.iter() {
        let (start, len) = ranges[i];
        let skip = start.checked_sub(base)?;
        if skip.checked_add(len)? > rest.len() {
            return None;
        }
        let (_, tail) = std::mem::take(&mut rest).split_at_mut(skip);
        let (piece, tail) = tail.split_at_mut(len);
        out[i] = Some(piece);
        rest = tail;
        base = start + len;
    }
    Some(())
}

/// Routes IO across LBAs.
///
/// Both reads and writes execute inline on the caller thread:
/// * Writes go straight into `WriteBufferPool::append` — same-zone ordering is
///   preserved by the per-shard append lock inside the pool.
/// * Reads run via `crate::zone::read::execute_read` — the buffer DashMap is
///   lock-free and `MetaStore::get_mapping` is a metadb point-get, so no
///   external serialization is needed.
///
/// `zone_count` / `zone_size_blocks` are kept for write-splitting at zone
/// boundaries (so a wide write doesn't span shards on disk) and for metric
/// labelling, but no per-zone worker threads are spawned anymore.
pub struct ZoneManager {
    zone_size_blocks: u64,
    zone_count: u32,
    io_engine: Arc<IoEngine>,
    buffer_pool: Arc<WriteBufferPool>,
    meta: Arc<MetaStore>,
    allocator: Option<Arc<SpaceAllocator>>,
    /// PBA lifecycle layer for discard cleanup (candidate-evict → retire →
    /// retry). `None` in meta-only / test setups with no allocator. Shares the
    /// flusher's instance in full mode so discard retire failures join the same
    /// retry queue + `pba_reclaim_stuck` gauge.
    pba_lifecycle: Option<crate::space::pba_lifecycle::PbaLifecycle>,
    metrics: Arc<EngineMetrics>,
    /// Optional LV3 read pool. When present, mapped reads dispatch here for
    /// batched io_uring submission + parallel decompression. When absent,
    /// reads fall back to inline `IoEngine::read_blocks` on the caller thread.
    read_pool: Option<Arc<ReadPool>>,
    /// Serialises writes into one 4 KiB block (see [`Self::submit_write_partial`]).
    block_locks: Box<[BlockLock]>,
}

/// `block_locks` stripes: a block's LBA hashes to one (volumes share them; a
/// collision only serialises two unrelated appends).
const BLOCK_LOCK_STRIPES_LOG2: u32 = 12;

#[repr(align(64))]
#[derive(Default)]
struct BlockLock(parking_lot::RwLock<()>);

/// A partial write's RMW holds its block's stripe exclusively from the read to
/// the append. A whole-block append only has to keep out of that window, not
/// out of another whole-block append (two of those into one block are ordered
/// by the buffer pool's append-order lock, as before the stripes existed).
/// `false` = every append takes its stripes exclusively (the d201090 shape):
/// two unrelated appends that hash to one stripe then queue behind each other,
/// with the lock held across the whole `append_deferred` — ring backpressure
/// and stage-permit waits included. `true` = whole-block appends take their
/// stripes shared.
///
/// Default on. nvme-box 2026-10-09 (QD256 randrw 70/30 4k-32k, one process,
/// 6 interleaved 180 s segments): exclusive stripes were contended ~100 times
/// a second, but once the ring backed up each of those waited 13-18 ms (up to
/// 1.8 s of io worker time a second); shared: zero contended. MiB/s +1.5 /
/// +5.7 / +3.2 % and fio mean read latency −2.6 / −6.9 / −3.4 % per pair
/// (each B against its neighbouring A segments, which cancels the run's
/// downward drift: +2.3 / +0.5 % and −2.5 / −0.7 %). Exclusive vs no stripes
/// at all on the same load (`block-write-lock`): −0.8 / −1.9 % MiB/s.
static BLOCK_WRITE_LOCK_SHARED: AtomicBool = AtomicBool::new(true);
/// `false` = whole-block appends take no stripe at all. ⛔ Correct ONLY while
/// no partial write runs (the race d201090 fixed comes back); it exists to
/// price the lock on an aligned-only load. `partial=` in the knob reply must
/// not move under `off`.
static BLOCK_WRITE_LOCK: AtomicBool = AtomicBool::new(true);
static BLOCK_LOCK_EXCLUSIVE: AtomicU64 = AtomicU64::new(0);
static BLOCK_LOCK_SHARED: AtomicU64 = AtomicU64::new(0);
static BLOCK_LOCK_SKIPPED: AtomicU64 = AtomicU64::new(0);
/// Stripe acquisitions that found the stripe held, and the time they waited.
static BLOCK_LOCK_CONTENDED: AtomicU64 = AtomicU64::new(0);
static BLOCK_LOCK_WAIT_NS: AtomicU64 = AtomicU64::new(0);
/// Partial-block RMWs (each one exclusive stripe acquisition).
static PARTIAL_BLOCK_WRITES: AtomicU64 = AtomicU64::new(0);

pub fn block_write_lock_enabled() -> bool {
    BLOCK_WRITE_LOCK.load(Ordering::Relaxed)
}

pub fn set_block_write_lock_enabled(enabled: bool) {
    BLOCK_WRITE_LOCK.store(enabled, Ordering::Relaxed);
}

pub fn block_write_lock_shared() -> bool {
    BLOCK_WRITE_LOCK_SHARED.load(Ordering::Relaxed)
}

pub fn set_block_write_lock_shared(enabled: bool) {
    BLOCK_WRITE_LOCK_SHARED.store(enabled, Ordering::Relaxed);
}

/// Since process start: `(exclusive, shared, unlocked)` whole-block chunk
/// appends, `contended` stripe acquisitions, their `wait_ns`, and `partial`
/// block RMWs.
pub fn block_lock_stats() -> BlockLockStats {
    BlockLockStats {
        exclusive: BLOCK_LOCK_EXCLUSIVE.load(Ordering::Relaxed),
        shared: BLOCK_LOCK_SHARED.load(Ordering::Relaxed),
        unlocked: BLOCK_LOCK_SKIPPED.load(Ordering::Relaxed),
        contended: BLOCK_LOCK_CONTENDED.load(Ordering::Relaxed),
        wait_ns: BLOCK_LOCK_WAIT_NS.load(Ordering::Relaxed),
        partial: PARTIAL_BLOCK_WRITES.load(Ordering::Relaxed),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BlockLockStats {
    pub exclusive: u64,
    pub shared: u64,
    pub unlocked: u64,
    pub contended: u64,
    pub wait_ns: u64,
    pub partial: u64,
}

/// A host read's post-pin re-check (the second metadata lookup, after the
/// hazard pins) is skipped when the hazard table's free generation did not
/// move between the first lookup and the pins (`PbaHazards::read_generation`):
/// no wait that may precede a free started in that window, so no block the
/// lookup returned can be freed under the read. `false` = always re-check.
///
/// Only the `multi_get` lookup qualifies: it is buffer-aware and takes the L2P
/// buffer before the read view (metadb `multi_get_ordered`), so what it returns
/// was current when it ran. The range scan reads the folded view only and can
/// return a mapping already superseded in metadb's L2P buffer — there the
/// re-check is what catches it, so reads of RANGE_META_LOOKUP_MIN_LBAS or more
/// always re-check.
///
/// Default on. nvme-box 2026-10-09 (QD256 randrw 70/30 4k-32k, one process,
/// interleaved segments, 3 x 120 s then 4 x 180 s): 99.9 % of reads skipped
/// the re-check (the generation moves ~17 times a second); every one of the 7
/// pairs had less io worker time per read (each OFF segment against its
/// neighbouring ON segments: +25 / +55 / +41 and +37 / +28 / +18 / +1 us) and
/// lower engine-side read latency (+13 / +25 / +13, +12 / +21 / +4 / +2 % OFF).
/// fio's own read mean moved less (5 of 7 pairs better, ~2 %): part of the
/// saved wait re-queues on the kernel / fio side.
static READ_RECHECK_GEN: AtomicBool = AtomicBool::new(true);

pub fn read_recheck_gen_enabled() -> bool {
    READ_RECHECK_GEN.load(Ordering::Relaxed)
}

pub fn set_read_recheck_gen_enabled(enabled: bool) {
    READ_RECHECK_GEN.store(enabled, Ordering::Relaxed);
}

/// Per-thread-slot `(skipped, rechecked)` counts of host reads that pinned
/// LV3 blocks — the knob's self-proof. Slots so the count is not one more
/// line every io worker writes on every read.
#[repr(align(64))]
struct RecheckSlot {
    skipped: AtomicU64,
    rechecked: AtomicU64,
}

const RECHECK_SLOTS: usize = 64;
static RECHECK_COUNTS: [RecheckSlot; RECHECK_SLOTS] = [const {
    RecheckSlot {
        skipped: AtomicU64::new(0),
        rechecked: AtomicU64::new(0),
    }
}; RECHECK_SLOTS];

thread_local! {
    static RECHECK_SLOT: usize = {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % RECHECK_SLOTS
    };
}

fn note_recheck(skipped: bool) {
    let slot = &RECHECK_COUNTS[RECHECK_SLOT.with(|s| *s)];
    if skipped {
        slot.skipped.fetch_add(1, Ordering::Relaxed);
    } else {
        slot.rechecked.fetch_add(1, Ordering::Relaxed);
    }
}

/// Since process start: `(skipped, rechecked)` post-pin re-checks.
pub fn read_recheck_stats() -> (u64, u64) {
    RECHECK_COUNTS.iter().fold((0, 0), |(s, r), slot| {
        (
            s + slot.skipped.load(Ordering::Relaxed),
            r + slot.rechecked.load(Ordering::Relaxed),
        )
    })
}

/// Held for its drop only.
#[allow(dead_code)]
enum BlockGuard<'a> {
    Exclusive(parking_lot::RwLockWriteGuard<'a, ()>),
    Shared(parking_lot::RwLockReadGuard<'a, ()>),
}

#[inline]
fn block_lock_stripe(lba: u64) -> usize {
    (lba.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - BLOCK_LOCK_STRIPES_LOG2)) as usize
}

#[inline]
#[cfg(any(test, feature = "diagnostic-metrics"))]
fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn with_foreground_io<T>(metrics: &Arc<EngineMetrics>, f: impl FnOnce() -> T) -> T {
    let _lease = metrics.begin_foreground_io();
    f()
}

/// RAII guard that records elapsed wall time on drop. Used so `submit_reads`
/// charges the total ns counter once on every exit (early-return paths and
/// the success path) without having to thread the bookkeeping through each
/// branch.
#[cfg(any(test, feature = "diagnostic-metrics"))]
struct ReadSubmitTimer<'a> {
    counter: &'a std::sync::atomic::AtomicU64,
    start: Instant,
}

#[cfg(any(test, feature = "diagnostic-metrics"))]
impl<'a> ReadSubmitTimer<'a> {
    fn new(counter: &'a std::sync::atomic::AtomicU64, start: Instant) -> Self {
        Self { counter, start }
    }
}

#[cfg(any(test, feature = "diagnostic-metrics"))]
impl Drop for ReadSubmitTimer<'_> {
    fn drop(&mut self) {
        self.counter
            .fetch_add(elapsed_ns(self.start), std::sync::atomic::Ordering::Relaxed);
    }
}

impl ZoneManager {
    pub fn new(
        zone_count: u32,
        zone_size_blocks: u64,
        meta: Arc<MetaStore>,
        buffer_pool: Arc<WriteBufferPool>,
        io_engine: Arc<IoEngine>,
    ) -> OnyxResult<Self> {
        Self::new_with_metrics(
            zone_count,
            zone_size_blocks,
            meta,
            buffer_pool,
            io_engine,
            Arc::new(EngineMetrics::default()),
            None,
            None,
        )
    }

    pub fn new_with_metrics(
        zone_count: u32,
        zone_size_blocks: u64,
        meta: Arc<MetaStore>,
        buffer_pool: Arc<WriteBufferPool>,
        io_engine: Arc<IoEngine>,
        metrics: Arc<EngineMetrics>,
        allocator: Option<Arc<SpaceAllocator>>,
        pba_lifecycle: Option<crate::space::pba_lifecycle::PbaLifecycle>,
    ) -> OnyxResult<Self> {
        Self::new_full(
            zone_count,
            zone_size_blocks,
            meta,
            buffer_pool,
            io_engine,
            metrics,
            allocator,
            pba_lifecycle,
            None,
        )
    }

    /// Full constructor that additionally takes a shared LV3 `ReadPool`. Pass
    /// `Some(pool)` in production (built from `config.storage.read_pool_workers`)
    /// so mapped reads enjoy batched io_uring + parallel decompress; pass
    /// `None` to keep the legacy inline LV3 path.
    pub fn new_full(
        zone_count: u32,
        zone_size_blocks: u64,
        meta: Arc<MetaStore>,
        buffer_pool: Arc<WriteBufferPool>,
        io_engine: Arc<IoEngine>,
        metrics: Arc<EngineMetrics>,
        allocator: Option<Arc<SpaceAllocator>>,
        pba_lifecycle: Option<crate::space::pba_lifecycle::PbaLifecycle>,
        read_pool: Option<Arc<ReadPool>>,
    ) -> OnyxResult<Self> {
        tracing::info!(
            zone_count,
            zone_size_blocks,
            read_pool_workers = read_pool.as_ref().map(|p| p.worker_count()).unwrap_or(0),
            "zone manager initialised (inline read/write — no zone worker threads)"
        );

        Ok(Self {
            zone_size_blocks,
            zone_count,
            io_engine,
            buffer_pool,
            meta,
            allocator,
            pba_lifecycle,
            metrics,
            read_pool,
            block_locks: (0..1usize << BLOCK_LOCK_STRIPES_LOG2)
                .map(|_| BlockLock::default())
                .collect(),
        })
    }

    /// Lock the stripes of LBAs `[start, start + count)`, in stripe order so two
    /// multi-block writers cannot deadlock (shared and exclusive alike: the
    /// order is global and `RwLock` is task-fair, so a queued exclusive
    /// acquisition cannot be starved by a stream of shared ones).
    fn lock_blocks(&self, start: u64, count: u64, shared: bool) -> Vec<BlockGuard<'_>> {
        let mut stripes: Vec<usize> = (start..start + count).map(block_lock_stripe).collect();
        stripes.sort_unstable();
        stripes.dedup();
        stripes
            .into_iter()
            .map(|stripe| {
                let lock = &self.block_locks[stripe].0;
                let free = if shared {
                    lock.try_read().map(BlockGuard::Shared)
                } else {
                    lock.try_write().map(BlockGuard::Exclusive)
                };
                free.unwrap_or_else(|| {
                    let started = Instant::now();
                    let guard = if shared {
                        BlockGuard::Shared(lock.read())
                    } else {
                        BlockGuard::Exclusive(lock.write())
                    };
                    BLOCK_LOCK_CONTENDED.fetch_add(1, Ordering::Relaxed);
                    BLOCK_LOCK_WAIT_NS.fetch_add(
                        started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        Ordering::Relaxed,
                    );
                    guard
                })
            })
            .collect()
    }

    /// Access the shared engine metrics.
    pub fn metrics(&self) -> &Arc<EngineMetrics> {
        &self.metrics
    }

    pub fn volume_ordinal(&self, vol_id: &str) -> OnyxResult<VolumeOrdinal> {
        self.meta.volume_ordinal_str(vol_id)
    }

    /// Determine which zone handles a given LBA
    pub fn zone_for_lba(&self, lba: Lba) -> ZoneId {
        let zone_idx = (lba.0 / self.zone_size_blocks) % self.zone_count as u64;
        ZoneId(zone_idx as u32)
    }

    /// Submit a write IO covering one or more contiguous LBAs.
    /// Automatically splits at zone boundaries to preserve the "same zone = serial" invariant.
    pub fn submit_write(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        data: &[u8],
        vol_created_at: u64,
    ) -> OnyxResult<()> {
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let total_start = Instant::now();
        let tickets =
            self.submit_write_deferred(vol_id, start_lba, lba_count, data, vol_created_at)?;
        for ticket in tickets {
            ticket.wait()?;
        }
        crate::diagnostic_metrics! {
            self.metrics.zone_submit_write_ns.fetch_add(
                total_start.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        Ok(())
    }

    /// A write that need not cover whole 4 KiB blocks (byte offset and length
    /// on 512 B sectors). A partial head/tail block is read, overlaid and
    /// appended again with its block lock held from the read to the append:
    /// any other write into that block — partial, or a whole-block append,
    /// which takes the same lock — lands either before the read or after the
    /// append, never between them where the append would overwrite it with
    /// the stale bytes the read saw. Whole blocks are appended under the same
    /// lock. Returns once every block is durable (waited outside the locks).
    pub fn submit_write_partial(
        &self,
        vol_id: &str,
        offset_bytes: u64,
        data: &[u8],
        vol_created_at: u64,
    ) -> OnyxResult<()> {
        let bs = BLOCK_SIZE as usize;
        let foreground_io = self.metrics.begin_foreground_io();
        let _request = Request::begin();
        let mut tickets = Vec::new();
        let mut done = 0usize;
        while done < data.len() {
            let cur = offset_bytes + done as u64;
            let lba = cur / bs as u64;
            let offset_in_block = (cur % bs as u64) as usize;
            let len = (data.len() - done).min(bs - offset_in_block);
            let src = &data[done..done + len];
            let volume = (vol_id, vol_created_at);
            let room = self.buffer_pool.claim_room(volume, Lba(lba), 1, false)?;
            let block_lock = self.lock_blocks(lba, 1, false);
            let append = |data: &[u8]| {
                let data = AppendPayload::Borrowed(data);
                self.buffer_pool.append_into(room, vol_id, Lba(lba), 1, data, vol_created_at)
            };
            let mut ticket = if len == bs {
                append(src)?
            } else {
                PARTIAL_BLOCK_WRITES.fetch_add(1, Ordering::Relaxed);
                let old = match self.buffer_pool.awaits_discard(vol_id, Lba(lba)) {
                    true => None,
                    false => self.submit_read_with_generation(vol_id, Lba(lba), vol_created_at)?,
                };
                let mut block = old.unwrap_or_default();
                block.resize(bs, 0);
                block[offset_in_block..offset_in_block + len].copy_from_slice(src);
                append(&block)?
            };
            drop(block_lock);
            ticket.attach_foreground_io_lease(Arc::clone(&foreground_io));
            tickets.push(ticket);
            done += len;
        }
        self.metrics
            .zone_write_dispatches
            .fetch_add(tickets.len() as u64, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .zone_write_lbas
            .fetch_add(tickets.len() as u64, std::sync::atomic::Ordering::Relaxed);
        for ticket in tickets {
            ticket.wait()?;
        }
        Ok(())
    }

    pub fn submit_write_deferred(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        data: &[u8],
        vol_created_at: u64,
    ) -> OnyxResult<Vec<BufferAppendTicket>> {
        self.submit_write_chunks(
            vol_id,
            start_lba,
            lba_count,
            vol_created_at,
            |offset, len| {
                data.get(offset..offset + len)
                    .map(AppendPayload::Borrowed)
                    .ok_or_else(|| {
                        crate::error::OnyxError::Config(format!(
                            "write payload is {} bytes, needs {}",
                            data.len(),
                            offset + len
                        ))
                    })
            },
        )
    }

    /// [`Self::submit_write_deferred`] without a source buffer: each zone
    /// chunk's payload is allocated here and `fill(dst, byte_offset)` writes
    /// the write's bytes `[byte_offset, byte_offset + dst.len())` into it, and
    /// the buffer pool takes that allocation as the entry payload. The ublk
    /// frontend fills it with a `pread` of the request from the kernel, so the
    /// kernel's copy is the only one between the host and the pool.
    pub fn submit_write_deferred_filled(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        vol_created_at: u64,
        mut fill: impl FnMut(&mut [std::mem::MaybeUninit<u8>], usize) -> OnyxResult<()>,
    ) -> OnyxResult<Vec<BufferAppendTicket>> {
        self.submit_write_chunks(
            vol_id,
            start_lba,
            lba_count,
            vol_created_at,
            |offset, len| {
                Payload::new_filled(len, |dst| fill(dst, offset)).map(AppendPayload::Owned)
            },
        )
    }

    /// The zone split shared by the write entry points: one LV2 append per
    /// zone the range touches, with `payload(byte_offset, byte_len)` supplying
    /// each chunk's bytes.
    fn submit_write_chunks<'a>(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        vol_created_at: u64,
        mut payload: impl FnMut(usize, usize) -> OnyxResult<AppendPayload<'a>>,
    ) -> OnyxResult<Vec<BufferAppendTicket>> {
        if lba_count == 0 {
            return Ok(Vec::new());
        }
        // Create the request lease before the first LV2 append. If reserve
        // or durability stalls before dispatch counters advance, flush QoS
        // must still see live foreground pressure. Every split ticket gets
        // the same Arc, so the gauge falls only after the last ticket is
        // completed, failed, or abandoned.
        let foreground_io = self.metrics.begin_foreground_io();
        let _request = Request::begin();
        let lock_blocks = block_write_lock_enabled();
        let shared = block_write_lock_shared();

        let first_zone = start_lba.0 / self.zone_size_blocks;
        let last_lba = start_lba.0 + lba_count as u64 - 1;
        let last_zone = last_lba / self.zone_size_blocks;
        let chunks = last_zone.saturating_sub(first_zone) + 1;

        let block_size = BLOCK_SIZE as usize;
        let mut remaining_lbas = lba_count as u64;
        let mut current_lba = start_lba.0;
        let mut data_offset = 0usize;
        let mut tickets = Vec::with_capacity(chunks as usize);

        while remaining_lbas > 0 {
            let zone_end_lba = ((current_lba / self.zone_size_blocks) + 1) * self.zone_size_blocks;
            let lbas_in_this_zone = remaining_lbas.min(zone_end_lba.saturating_sub(current_lba));
            let byte_len = lbas_in_this_zone as usize * block_size;
            let chunk = payload(data_offset, byte_len)?;
            let (at, count) = (Lba(current_lba), lbas_in_this_zone as u32);
            let room = self.buffer_pool.claim_room((vol_id, vol_created_at), at, count, false)?;
            // Held across the append only: once it returns the LBA index is
            // published, so a partial write that locks next reads these bytes.
            let blocks = if lock_blocks {
                let counter = if shared {
                    &BLOCK_LOCK_SHARED
                } else {
                    &BLOCK_LOCK_EXCLUSIVE
                };
                counter.fetch_add(1, Ordering::Relaxed);
                self.lock_blocks(current_lba, lbas_in_this_zone, shared)
            } else {
                BLOCK_LOCK_SKIPPED.fetch_add(1, Ordering::Relaxed);
                Vec::new()
            };
            let mut ticket =
                self.buffer_pool.append_into(room, vol_id, at, count, chunk, vol_created_at)?;
            drop(blocks);
            ticket.attach_foreground_io_lease(Arc::clone(&foreground_io));
            tickets.push(ticket);
            current_lba += lbas_in_this_zone;
            remaining_lbas -= lbas_in_this_zone;
            data_offset += byte_len;
        }

        self.metrics
            .zone_write_dispatches
            .fetch_add(chunks, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .zone_write_lbas
            .fetch_add(lba_count as u64, std::sync::atomic::Ordering::Relaxed);
        if chunks > 1 {
            self.metrics
                .zone_write_split_ops
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        Ok(tickets)
    }

    /// Submit a read IO. Executes inline on the caller thread — no zone-worker
    /// channel hop, no per-zone serialization. Returns `Ok(Some(data))` if
    /// mapped, `Ok(None)` if unmapped, `Err` on failure.
    pub fn submit_read(&self, vol_id: &str, lba: Lba) -> OnyxResult<Option<Vec<u8>>> {
        self.submit_read_with_generation(vol_id, lba, 0)
    }

    pub fn submit_read_with_generation(
        &self,
        vol_id: &str,
        lba: Lba,
        vol_created_at: u64,
    ) -> OnyxResult<Option<Vec<u8>>> {
        with_foreground_io(&self.metrics, || {
            self.metrics
                .zone_read_dispatches
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            read::execute_read(
                &self.meta,
                &self.buffer_pool,
                &self.io_engine,
                &self.metrics,
                self.read_pool.as_deref(),
                self.allocator.as_ref().map(|allocator| allocator.hazards()),
                vol_id,
                lba,
                vol_created_at,
            )
        })
    }

    /// Read any range of bytes. By ordinal: after a deletion another volume may have the name.
    pub fn read_bytes(
        &self,
        vol_id: &str,
        ordinal: VolumeOrdinal,
        offset: u64,
        vol_created_at: u64,
        out: &mut [u8],
    ) -> OnyxResult<()> {
        let bs = u64::from(BLOCK_SIZE);
        let first = offset / bs;
        let blocks = (offset + out.len() as u64).div_ceil(bs) - first;
        let read = |out: &mut [u8]| {
            let (first, blocks) = (Lba(first), blocks as u32);
            self.submit_reads_with_ordinal(vol_id, Some(ordinal), first, blocks, vol_created_at, out)
        };
        if out.len() as u64 == blocks * bs {
            return read(out);
        }
        let mut whole = vec![0; (blocks * bs) as usize];
        read(&mut whole)?;
        let begin = (offset % bs) as usize;
        out.copy_from_slice(&whole[begin..begin + out.len()]);
        Ok(())
    }

    /// Vectorized block-aligned read for a contiguous LBA range. Writes
    /// directly into `out_buf`, which must be `count * BLOCK_SIZE` bytes.
    ///
    /// Why it's faster than looping `submit_read_with_generation` per LBA:
    /// one `multi_get_mappings` instead of N metadb point gets; LBAs sharing
    /// a compression unit on disk do **one** io_uring read + **one**
    /// decompression, then fan out into N output slots; per-LBA `to_vec()`
    /// intermediate copies are eliminated by copying straight into `out_buf`.
    ///
    /// Unmapped LBAs are zero-filled. A unit-level error aborts the batch and
    /// returns the first error — callers (ublk) map it to EIO for the whole
    /// user IO, matching the previous per-LBA loop's behavior.
    pub fn submit_reads(
        &self,
        vol_id: &str,
        start_lba: Lba,
        count: u32,
        vol_created_at: u64,
        out_buf: &mut [u8],
    ) -> OnyxResult<()> {
        self.submit_reads_with_ordinal(vol_id, None, start_lba, count, vol_created_at, out_buf)
    }

    pub fn submit_reads_with_ordinal(
        &self,
        vol_id: &str,
        vol_ord: Option<VolumeOrdinal>,
        start_lba: Lba,
        count: u32,
        vol_created_at: u64,
        out_buf: &mut [u8],
    ) -> OnyxResult<()> {
        if count == 0 {
            return Ok(());
        }
        let _foreground_io = self.metrics.begin_foreground_io();
        let mut vol_ord = vol_ord;
        loop {
            match self.submit_reads_with_ordinal_once(
                vol_id,
                vol_ord,
                start_lba,
                count,
                vol_created_at,
                out_buf,
            )? {
                ReadBatchOutcome::Complete => return Ok(()),
                ReadBatchOutcome::Retry(ord) => vol_ord = Some(ord),
            }
        }
    }

    fn submit_reads_with_ordinal_once(
        &self,
        vol_id: &str,
        vol_ord: Option<VolumeOrdinal>,
        start_lba: Lba,
        count: u32,
        vol_created_at: u64,
        out_buf: &mut [u8],
    ) -> OnyxResult<ReadBatchOutcome> {
        use std::sync::atomic::Ordering;

        if count == 0 {
            return Ok(ReadBatchOutcome::Complete);
        }
        let bs = BLOCK_SIZE as usize;
        let total = count as usize * bs;
        if out_buf.len() < total {
            return Err(crate::error::OnyxError::Config(format!(
                "submit_reads: out_buf too small (got {} bytes, need {total})",
                out_buf.len()
            )));
        }

        self.metrics
            .zone_read_dispatches
            .fetch_add(count as u64, Ordering::Relaxed);
        self.metrics
            .read_submit_calls
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let total_start = Instant::now();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let _scope_total = ReadSubmitTimer::new(&self.metrics.read_submit_total_ns, total_start);

        // Pass 1: buffer lookups. Hits write directly into `out_buf`; misses
        // queue up for a single blockmap batch.
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let pass1_start = Instant::now();
        // Off `read-scratch`, a fresh set: the calls below keep their old shape.
        let mut scratch = Scratch::take(&READ_SCRATCH);
        let pooled = scratch.pooled();
        let s = &mut *scratch;
        // Always consult the buffer index. `pending_count` is an aggregate
        // diagnostic counter, not a publication barrier; append publishes the
        // LBA index before bumping it, so using it as a read-path shortcut can
        // make a just-acked buffered write look like a persistent hole.
        if pooled {
            self.buffer_pool.lookup_primary_range_into(
                vol_id,
                start_lba,
                count,
                &mut s.buffer_hits,
            )?;
        } else {
            s.buffer_hits = self
                .buffer_pool
                .lookup_primary_range(vol_id, start_lba, count)?;
        }
        for (i, hit) in s.buffer_hits.drain(..).enumerate() {
            let lba = start_lba.0 + i as u64;
            let slot = i;
            let dst = &mut out_buf[slot * bs..slot * bs + bs];
            let hit = hit
                .as_ref()
                .is_some_and(|pending| copy_pending_block(pending, lba, vol_created_at, dst));
            if hit {
                self.metrics
                    .read_buffer_hits
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics.buffer_read_ops.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .buffer_read_bytes
                    .fetch_add(bs as u64, Ordering::Relaxed);
            }
            if !hit {
                s.pending_lbas.push(lba);
                s.pending_slots.push(i as u32);
            }
        }
        crate::diagnostic_metrics! {
            self.metrics.read_submit_buffer_lookup_ns
                .fetch_add(elapsed_ns(pass1_start), Ordering::Relaxed);
        }

        if s.pending_lbas.is_empty() {
            return Ok(ReadBatchOutcome::Complete);
        }

        let hazards = self.allocator.as_deref().map(SpaceAllocator::hazards_ref);
        let lookup_ord = if hazards.is_some() {
            match vol_ord {
                Some(ord) => Some(ord),
                None => Some(self.meta.volume_ordinal_str(vol_id)?),
            }
        } else {
            None
        };

        // Pass 3 input: mapped LBAs still keyed by output slot. We sort after
        // metadata lookup so unordered range scans can still form contiguous
        // raw extents.
        s.mapped_units.reserve(s.pending_lbas.len());

        // Pass 2: for real read requests we are looking up one contiguous LBA
        // span. A range scan returns only mapped entries, which avoids paying
        // one point lookup per hole when the volume is still sparse. Small
        // reads stay on multi_get to keep the one-block path minimal.
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let pass2_start = Instant::now();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let meta_query_ns;
        // Sampled BEFORE the lookup whose mappings get pinned — see
        // READ_RECHECK_GEN for why only the multi_get lookup qualifies.
        let free_gen_before = match hazards {
            Some(hazards) if count < RANGE_META_LOOKUP_MIN_LBAS && read_recheck_gen_enabled() => {
                Some(hazards.read_generation())
            }
            _ => None,
        };
        if count >= RANGE_META_LOOKUP_MIN_LBAS {
            for &slot in &s.pending_slots {
                let slot = slot as usize;
                out_buf[slot * bs..slot * bs + bs].fill(0);
            }

            let end_lba = Lba(start_lba.0 + count as u64);
            #[cfg(any(test, feature = "diagnostic-metrics"))]
            let query_start = Instant::now();
            let mapped = if let Some(ord) = vol_ord {
                self.meta
                    .get_mappings_range_unordered_ord(ord, start_lba, end_lba)?
            } else {
                self.meta
                    .get_mappings_range_unordered_str(vol_id, start_lba, end_lba)?
            };
            #[cfg(any(test, feature = "diagnostic-metrics"))]
            {
                meta_query_ns = elapsed_ns(query_start);
            }
            let mut mapped_slot = vec![false; count as usize];
            if s.pending_lbas.len() == count as usize {
                for (lba, mapping) in mapped {
                    let slot = (lba.0 - start_lba.0) as usize;
                    if slot < count as usize {
                        mapped_slot[slot] = true;
                        if mapping.is_zero() {
                            out_buf[slot * bs..slot * bs + bs].fill(0);
                        } else {
                            s.mapped_units.push((slot, mapping));
                        }
                    }
                }
            } else {
                let mut pending_slot_by_lba: HashMap<u64, usize> =
                    HashMap::with_capacity(s.pending_lbas.len());
                for (lba, slot) in s.pending_lbas.iter().zip(s.pending_slots.iter().copied()) {
                    pending_slot_by_lba.insert(*lba, slot as usize);
                }
                for (lba, mapping) in mapped {
                    if let Some(slot) = pending_slot_by_lba.get(&lba.0).copied() {
                        mapped_slot[slot] = true;
                        if mapping.is_zero() {
                            out_buf[slot * bs..slot * bs + bs].fill(0);
                        } else {
                            s.mapped_units.push((slot, mapping));
                        }
                    }
                }
            }
            for (lba, slot) in s.pending_lbas.iter().zip(s.pending_slots.iter().copied()) {
                let slot = slot as usize;
                if mapped_slot.get(slot).copied().unwrap_or(false) {
                    continue;
                }
                let dst = &mut out_buf[slot * bs..slot * bs + bs];
                if let Some(pending) = self.buffer_pool.lookup(vol_id, Lba(*lba))? {
                    if copy_pending_block(&pending, *lba, vol_created_at, dst) {
                        self.metrics
                            .read_buffer_hits
                            .fetch_add(1, Ordering::Relaxed);
                        self.metrics.buffer_read_ops.fetch_add(1, Ordering::Relaxed);
                        self.metrics
                            .buffer_read_bytes
                            .fetch_add(bs as u64, Ordering::Relaxed);
                        continue;
                    }
                }
                self.metrics.read_unmapped.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            #[cfg(any(test, feature = "diagnostic-metrics"))]
            let query_start = Instant::now();
            match vol_ord {
                Some(ord) if pooled => self.meta.multi_get_mappings_raw_ord_into(
                    ord,
                    &s.pending_lbas,
                    &mut s.l2p,
                    &mut s.mappings,
                )?,
                Some(ord) => {
                    s.mappings = self.meta.multi_get_mappings_raw_ord(ord, &s.pending_lbas)?
                }
                None => {
                    let pending_lbas: Vec<Lba> = s.pending_lbas.iter().copied().map(Lba).collect();
                    s.mappings = self.meta.multi_get_mappings_str(vol_id, &pending_lbas)?;
                }
            }
            #[cfg(any(test, feature = "diagnostic-metrics"))]
            {
                meta_query_ns = elapsed_ns(query_start);
            }
            for (idx, mapping_opt) in s.mappings.drain(..).enumerate() {
                let slot = s.pending_slots[idx] as usize;
                match mapping_opt {
                    None => {
                        let lba = s.pending_lbas[idx];
                        let dst = &mut out_buf[slot * bs..slot * bs + bs];
                        if let Some(pending) = self.buffer_pool.lookup(vol_id, Lba(lba))? {
                            if copy_pending_block(&pending, lba, vol_created_at, dst) {
                                self.metrics
                                    .read_buffer_hits
                                    .fetch_add(1, Ordering::Relaxed);
                                self.metrics.buffer_read_ops.fetch_add(1, Ordering::Relaxed);
                                self.metrics
                                    .buffer_read_bytes
                                    .fetch_add(bs as u64, Ordering::Relaxed);
                                continue;
                            }
                        }
                        dst.fill(0);
                        self.metrics.read_unmapped.fetch_add(1, Ordering::Relaxed);
                    }
                    Some(mapping) => {
                        if mapping.is_zero() {
                            let dst = &mut out_buf[slot * bs..slot * bs + bs];
                            dst.fill(0);
                        } else {
                            s.mapped_units.push((slot, mapping));
                        }
                    }
                }
            }
        }
        crate::diagnostic_metrics! {
            self.metrics.read_submit_meta_get_ns
                .fetch_add(elapsed_ns(pass2_start), Ordering::Relaxed);
            self.metrics.read_submit_meta_query_ns
                .fetch_add(meta_query_ns, Ordering::Relaxed);
            self.metrics.read_submit_meta_route_ns.fetch_add(
                elapsed_ns(pass2_start).saturating_sub(meta_query_ns),
                Ordering::Relaxed,
            );
        }

        if s.mapped_units.is_empty() {
            return Ok(ReadBatchOutcome::Complete);
        }

        // `hazard-batch`: ONE guard pins the whole read; held to the end of
        // this call, i.e. past every LV3 read below.
        let mut _read_hazard_guard: Option<PbaHazardGuard> = None;
        s.pinned_units.reserve(s.mapped_units.len());
        if let (Some(hazards), Some(ord)) = (hazards, lookup_ord) {
            // Pin every PBA first, then re-check every mapping in ONE batched
            // lookup: each pin still happens before its own re-check, which is
            // all the hazard protocol needs. A point get per LBA paid metadb's
            // epoch pin, volume lookup, read-view acquire and a tree walk each
            // time; the batch pays them once and walks a contiguous read's
            // leaf once.
            let mut guards = Vec::new();
            if crate::space::hazard::hazard_batch_enabled() {
                _read_hazard_guard = Some(
                    hazards.pin_batch(
                        s.mapped_units
                            .iter()
                            .flat_map(|(_, mapping)| mapping.physical_pbas(BLOCK_SIZE)),
                    ),
                );
            } else {
                guards.reserve(s.mapped_units.len());
                for (_, mapping) in &s.mapped_units {
                    guards.push(hazards.pin_many(mapping.physical_pbas(BLOCK_SIZE)));
                }
            }
            let skip_recheck =
                free_gen_before.is_some_and(|before| before == hazards.read_generation());
            if free_gen_before.is_some() {
                note_recheck(skip_recheck);
            }
            if !skip_recheck {
                let lbas: Vec<u64> = s
                    .mapped_units
                    .iter()
                    .map(|(slot, _)| start_lba.0 + *slot as u64)
                    .collect();
                let current = self.meta.multi_get_mappings_raw_ord(ord, &lbas)?;
                if current
                    .iter()
                    .zip(&s.mapped_units)
                    .any(|(now, (_, mapping))| now.as_ref() != Some(mapping))
                {
                    return Ok(ReadBatchOutcome::Retry(ord));
                }
            }
            let mut guards = guards.into_iter();
            s.pinned_units.extend(
                s.mapped_units
                    .drain(..)
                    .map(|(slot, mapping)| PinnedMapping {
                        slot,
                        mapping,
                        hazard_guard: guards.next(),
                    }),
            );
        } else {
            s.pinned_units.extend(
                s.mapped_units
                    .drain(..)
                    .map(|(slot, mapping)| PinnedMapping {
                        slot,
                        mapping,
                        hazard_guard: None,
                    }),
            );
        }

        if s.pinned_units.is_empty() {
            return Ok(ReadBatchOutcome::Complete);
        }

        // Pass 3: split mapped LBAs into two shapes:
        // - raw single-block mappings with consecutive output slots and PBAs
        //   become one extent read (4K/8K/16K/32K as one SQE);
        // - compressed/packed units stay grouped by unit identity.
        let mut groups: HashMap<ReadUnitKey, ReadUnitGroup> = HashMap::new();
        s.pinned_units.sort_unstable_by_key(|unit| unit.slot);
        let mut current_raw: Option<RawExtentGroup> = None;
        for pinned in s.pinned_units.drain(..) {
            let slot = pinned.slot;
            let mapping = pinned.mapping;
            if is_single_raw_block(&mapping) {
                if let Some(raw) = current_raw.as_mut() {
                    if raw.can_extend(slot, &mapping) {
                        raw.mappings.push(mapping);
                        if let Some(guard) = pinned.hazard_guard {
                            raw._hazard_guards.push(guard);
                        }
                        continue;
                    }
                }
                if let Some(raw) = current_raw.take() {
                    s.raw_extents.push(raw);
                }
                // Off `read-scratch` this is the old `vec![mapping]`.
                let mappings = s.extent_vecs.pop().unwrap_or_else(|| Vec::with_capacity(1));
                let mut raw = RawExtentGroup::new(slot, mapping, mappings);
                if let Some(guard) = pinned.hazard_guard {
                    raw._hazard_guards.push(guard);
                }
                current_raw = Some(raw);
            } else {
                if let Some(raw) = current_raw.take() {
                    s.raw_extents.push(raw);
                }
                push_read_unit_group(&mut groups, slot, mapping, pinned.hazard_guard);
            }
        }
        if let Some(raw) = current_raw {
            s.raw_extents.push(raw);
        }

        // Pass 4: fan out unit reads. Send all first, then drain — the
        // ReadPool worker coalesces same-worker requests into one io_uring
        // submit, and other workers run in parallel.
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let pass4_start = Instant::now();
        let pass4_result = if let Some(pool) = self
            .read_pool
            .as_deref()
            .filter(|pool| pool.foreground_into_ready())
        {
            Self::read_lv3_into(pool, s, groups, out_buf)
        } else if let Some(pool) = self.read_pool.as_deref() {
            let mut reads = Vec::with_capacity(s.raw_extents.len() + groups.len());
            let mut raw_slots = Vec::with_capacity(s.raw_extents.len());
            let mut _hazard_guards = Vec::with_capacity(s.raw_extents.len());
            for raw in s.raw_extents.drain(..) {
                raw_slots.push(raw.start_slot);
                _hazard_guards.push(raw._hazard_guards);
                reads.push(ForegroundRead::RawExtent(raw.mappings));
            }
            let mut units: Vec<ReadUnitGroup> = Vec::with_capacity(groups.len());
            for (_, group) in groups.into_iter() {
                reads.push(ForegroundRead::Unit(group.mapping));
                units.push(group);
            }
            let raw_count = raw_slots.len();
            let mut result: OnyxResult<()> = Ok(());
            for (idx, reply) in pool.read_foreground(reads)?.into_iter().enumerate() {
                let payload = match reply {
                    Ok(payload) => payload,
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                };
                if idx < raw_count {
                    let start = raw_slots[idx] * bs;
                    let end = start + payload.len();
                    if end > out_buf.len() {
                        result = Err(crate::error::OnyxError::Compress(format!(
                            "raw extent output out of bounds: {start}..{end} > {}",
                            out_buf.len()
                        )));
                        break;
                    }
                    out_buf[start..end].copy_from_slice(&payload);
                } else if let Err(e) =
                    self.fan_out_unit(&payload, &units[idx - raw_count].members, out_buf)
                {
                    result = Err(e);
                    break;
                }
            }
            result
        } else {
            // Inline fallback: no pool configured. Still benefits from unit
            // coalescing — one IoEngine read + decompress per unit.
            let mut result: OnyxResult<()> = Ok(());
            for raw in s.raw_extents.drain(..) {
                let read_size = raw.mappings.len() * bs;
                let raw_payload = match self.io_engine.read_blocks(raw.mappings[0].pba, read_size) {
                    Ok(r) => r,
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                };
                let mut raw_payload = raw_payload;
                for (idx, mapping) in raw.mappings.iter().enumerate() {
                    let off = idx * bs;
                    let block = &mut raw_payload[off..off + bs];
                    if crc32fast::hash(block) != mapping.crc32 {
                        if let Some(right) = self.io_engine.reread_unit(mapping, &self.metrics) {
                            block.copy_from_slice(right.data.as_slice());
                        }
                    }
                    let actual_crc = crc32fast::hash(block);
                    if actual_crc != mapping.crc32 {
                        self.metrics.read_crc_errors.fetch_add(1, Ordering::Relaxed);
                        result = Err(crate::error::OnyxError::CrcMismatch {
                            expected: mapping.crc32,
                            actual: actual_crc,
                        });
                        break;
                    }
                }
                if result.is_err() {
                    break;
                }
                let start = raw.start_slot * bs;
                let end = start + raw_payload.len();
                out_buf[start..end].copy_from_slice(&raw_payload);
                self.metrics
                    .read_lv3_hits
                    .fetch_add(raw.mappings.len() as u64, Ordering::Relaxed);
                self.metrics
                    .lv3_read_decompressed_bytes
                    .fetch_add(read_size as u64, Ordering::Relaxed);
            }
            for (_, group) in groups.into_iter() {
                if result.is_err() {
                    break;
                }
                let read_size = group.mapping.compressed_read_size(bs);
                let raw = match self.io_engine.read_blocks(group.mapping.pba, read_size) {
                    Ok(r) => r,
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                };
                let again = (!is_unit_good(&raw, &group.mapping))
                    .then(|| self.io_engine.reread_unit(&group.mapping, &self.metrics))
                    .flatten();
                let raw = again.as_ref().map_or(&raw[..], |right| right.data.as_slice());
                let payload = match read::decode_unit(raw, &group.mapping, &self.metrics) {
                    Ok(p) => p,
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                };
                let payload_buf = payload.into_owned();
                if let Err(e) = self.fan_out_unit(&payload_buf, &group.members, out_buf) {
                    result = Err(e);
                    break;
                }
            }
            result
        };
        crate::diagnostic_metrics! {
            self.metrics.record_read_submit_unit_io_ns(elapsed_ns(pass4_start));
        }
        pass4_result.map(|_| ReadBatchOutcome::Complete)
    }

    /// Pass 4 decoded straight into `out_buf` (`ReadPool::read_foreground_into`):
    /// each raw extent gets its run of output blocks, each unit either its
    /// whole run (every LBA wanted, in order) or one block per wanted LBA.
    /// The hazard guards stay held until the reads return. Takes
    /// `s.raw_extents`; their mapping `Vec`s end up in `s.extent_vecs`.
    fn read_lv3_into(
        pool: &ReadPool,
        s: &mut ReadScratch,
        groups: HashMap<ReadUnitKey, ReadUnitGroup>,
        out_buf: &mut [u8],
    ) -> OnyxResult<()> {
        let bs = BLOCK_SIZE as usize;
        let n = s.raw_extents.len() + groups.len();
        s.reads.reserve(n);
        // Per read: `None` = whole, `Some(offsets_in_unit)` = members.
        s.shapes.reserve(n);
        // `(byte start, len)` of every destination, in read order.
        s.ranges.reserve(n);
        s.guards.reserve(n);
        for raw in s.raw_extents.drain(..) {
            s.ranges
                .push((raw.start_slot * bs, raw.mappings.len() * bs));
            s.shapes.push(None);
            s.guards.push(raw._hazard_guards);
            s.reads.push(ForegroundRead::RawExtent(raw.mappings));
        }
        for (_, mut group) in groups {
            group.members.sort_unstable();
            let lbas = group.mapping.unit_lba_count as usize;
            let first_slot = group.members.first().map_or(0, |m| m.0);
            let whole = group.members.len() == lbas
                && group.mapping.unit_original_size as usize == lbas * bs
                && group
                    .members
                    .iter()
                    .enumerate()
                    .all(|(k, &(slot, offset))| slot == first_slot + k && offset as usize == k);
            if whole {
                s.ranges.push((first_slot * bs, lbas * bs));
                s.shapes.push(None);
            } else {
                s.ranges
                    .extend(group.members.iter().map(|&(slot, _)| (slot * bs, bs)));
                s.shapes
                    .push(Some(group.members.iter().map(|m| m.1).collect()));
            }
            s.guards.push(group._hazard_guards);
            s.reads.push(ForegroundRead::Unit(group.mapping));
        }
        let buf_len = out_buf.len();
        let mut pieces: Vec<Option<&mut [u8]>> = recycle_vec(std::mem::take(&mut s.carve_out));
        carve_disjoint_into(out_buf, &s.ranges, &mut s.carve_order, &mut pieces).ok_or_else(
            || {
                crate::error::OnyxError::Config(format!(
                    "foreground read destinations overlap or exceed the {buf_len}-byte buffer"
                ))
            },
        )?;
        let mut with_dst: Vec<(ForegroundRead, ForegroundDst<'_>)> =
            recycle_vec(std::mem::take(&mut s.with_dst));
        with_dst.reserve(s.reads.len());
        let mut piece_iter = pieces.drain(..).flatten();
        for (read, shape) in s.reads.drain(..).zip(s.shapes.drain(..)) {
            let dst = match shape {
                None => piece_iter.next().map(ForegroundDst::Whole),
                Some(offsets) => offsets
                    .into_iter()
                    .map(|offset| piece_iter.next().map(|block| (block, offset)))
                    .collect::<Option<Vec<_>>>()
                    .map(ForegroundDst::Members),
            };
            let dst = dst.ok_or_else(|| {
                crate::error::OnyxError::Config("foreground read destination missing".into())
            })?;
            with_dst.push((read, dst));
        }
        drop(piece_iter);
        s.carve_out = recycle_vec(pieces);
        let result = pool.read_foreground_into(&mut with_dst);
        for (read, _) in with_dst.drain(..) {
            if let ForegroundRead::RawExtent(mut mappings) = read {
                mappings.clear();
                s.extent_vecs.push(mappings);
            }
        }
        s.with_dst = recycle_vec(with_dst);
        result
    }

    /// Copy each `(slot, offset_in_unit)` member's 4 KB from the decoded unit
    /// payload into the caller's output buffer, bumping per-LBA metrics.
    fn fan_out_unit(
        &self,
        payload: &[u8],
        members: &[(usize, u16)],
        out_buf: &mut [u8],
    ) -> OnyxResult<()> {
        use std::sync::atomic::Ordering;
        let bs = BLOCK_SIZE as usize;
        for (slot, offset_in_unit) in members.iter().copied() {
            let off = offset_in_unit as usize * bs;
            let end = off + bs;
            if end > payload.len() {
                return Err(crate::error::OnyxError::Compress(format!(
                    "unit payload too small for offset_in_unit={offset_in_unit}: need {off}..{end}, have {}",
                    payload.len()
                )));
            }
            out_buf[slot * bs..slot * bs + bs].copy_from_slice(&payload[off..end]);
            self.metrics.read_lv3_hits.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .lv3_read_decompressed_bytes
                .fetch_add(bs as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Submit a DISCARD (TRIM) request for a range of LBAs.
    ///
    /// Invalidates buffer index entries, deletes blockmap mappings,
    /// decrements refcounts, and frees PBAs with zero refcount.
    /// No LV3 IO is performed — this is purely a metadata operation.
    ///
    /// Works through the range in pieces, since the mappings of a piece are held
    /// in memory: a discard of a whole multi-TiB volume is one call.
    pub fn submit_discard(&self, vol_id: &str, start_lba: Lba, lba_count: u64) -> OnyxResult<()> {
        if self.buffer_pool.defer_discard(vol_id, start_lba, lba_count) {
            return Ok(());
        }
        Self::in_pieces(start_lba, lba_count, |start, lbas| self.discard_piece(vol_id, start, lbas, false))
    }

    /// Do one of the discards that had to wait for a snapshot. Newer writes stay.
    pub(crate) fn discard_mappings(&self, vol_id: &str, start_lba: Lba, lbas: u64) -> OnyxResult<()> {
        Self::in_pieces(start_lba, lbas, |start, lbas| self.discard_piece(vol_id, start, lbas, true))
    }

    fn in_pieces(
        start: Lba,
        lbas: u64,
        mut piece: impl FnMut(Lba, u32) -> OnyxResult<()>,
    ) -> OnyxResult<()> {
        const PIECE_LBAS: u64 = 1 << 20;
        let end = start.0 + lbas;
        let mut start = start.0;
        while start < end {
            let count = PIECE_LBAS.min(end - start);
            piece(Lba(start), count as u32)?;
            start += count;
        }
        Ok(())
    }

    fn discard_piece(&self, vol_id: &str, start_lba: Lba, lbas: u32, spare_newer: bool) -> OnyxResult<()> {
        let vol = VolumeId(vol_id.to_string());
        self.buffer_pool.discard(vol_id, start_lba, lbas, spare_newer, |start, end| {
            self.delete_mappings(&vol, start, end)
        })
    }

    fn delete_mappings(&self, vol_id: &VolumeId, start: Lba, end: Lba) -> OnyxResult<()> {
        // Step 1: delete blockmap entries + decrement refcounts atomically
        let freed = self.meta.delete_blockmap_range(vol_id, start, end)?;

        // Step 2: return freed PBAs to allocator
        if let Some(pba_lifecycle) = &self.pba_lifecycle {
            pba_lifecycle.retire_committed_batch("discard", &freed);
            let blocks_freed: u64 = freed.iter().map(|extent| u64::from(extent.count)).sum();
            if blocks_freed > 0 {
                self.metrics
                    .discard_blocks_freed
                    .fetch_add(blocks_freed, std::sync::atomic::Ordering::Relaxed);
            }
        }

        Ok(())
    }

    /// Graceful shutdown — currently a no-op since reads/writes run inline.
    /// Kept on the API surface for callers (engine.rs) that expect to be able
    /// to call it.
    pub fn shutdown(&mut self) -> OnyxResult<()> {
        tracing::info!("zone manager stopped");
        Ok(())
    }

    pub fn zone_count(&self) -> u32 {
        self.zone_count
    }
}

impl Drop for ZoneManager {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod foreground_activity_tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn foreground_read_scope_releases_on_success_and_error() {
        let metrics = Arc::new(EngineMetrics::default());

        let success: Result<(), &'static str> = with_foreground_io(&metrics, || {
            assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 1);
            Ok(())
        });
        assert!(success.is_ok());
        assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 0);

        let failure: Result<(), &'static str> = with_foreground_io(&metrics, || {
            assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 1);
            Err("injected read failure")
        });
        assert_eq!(failure, Err("injected read failure"));
        assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod carve_tests {
    use super::carve_disjoint;

    #[test]
    fn carve_returns_pieces_in_request_order() {
        let mut buf: Vec<u8> = (0..16).collect();
        let pieces = carve_disjoint(&mut buf, &[(8, 4), (0, 2), (12, 4)]).unwrap();
        assert_eq!(pieces.len(), 3);
        assert_eq!(&*pieces[0], &[8, 9, 10, 11]);
        assert_eq!(&*pieces[1], &[0, 1]);
        assert_eq!(&*pieces[2], &[12, 13, 14, 15]);
    }

    #[test]
    fn carve_refuses_overlap_and_overrun() {
        let mut buf = vec![0u8; 16];
        assert!(carve_disjoint(&mut buf, &[(0, 8), (4, 4)]).is_none());
        assert!(carve_disjoint(&mut buf, &[(12, 8)]).is_none());
        assert!(carve_disjoint(&mut buf, &[(usize::MAX, 2)]).is_none());
        assert_eq!(carve_disjoint(&mut buf, &[]).unwrap().len(), 0);
    }
}
