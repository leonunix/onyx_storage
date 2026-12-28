use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, unbounded, Receiver, Sender};

use crate::affinity::{self, ThreadRole};
use crate::buffer::pipeline::{
    coalesce_pending, CoalesceUnit, CompressedPayload, CompressedUnit, RawBlockPayload,
};
use crate::buffer::commit_log::{AdmissionWalk, AdmissionWalkStop};
use crate::buffer::pool::WriteBufferPool;
use crate::config::FlushConfig;
use crate::dedup::config::DedupConfig;
use crate::error::OnyxResult;
use crate::io::engine::IoEngine;
use crate::lifecycle::VolumeLifecycleManager;
use crate::meta::schema::{BlockmapValue, ContentHash, DedupEntry, FLAG_DEDUP_SKIPPED};
use crate::meta::store::{DedupHitResult, MetaStore, RemapCleanup};
use crate::metrics::EngineMetrics;
use crate::packer::packer::{PackResult, Packer, SealedSlot};
use crate::panics::OnPanic;
use crate::space::allocator::SpaceAllocator;
use crate::space::extent::Extent;
use crate::space::hazard::PbaHazardGuard;
use crate::types::{CompressionAlgo, Lba, Pba, VolumeId, BLOCK_SIZE};

type CleanupBatch = Vec<RemapCleanup>;

/// Where a compress worker sends its output.
///
/// `Fixed` reproduces the historical one-lane-per-worker wiring exactly
/// (private per-shard pool, `FlushConfig::shared_compress_pool = false`).
/// `Shared` is for `shared_compress_pool = true`: a pool of workers reads
/// every shard's coalesced units off one channel, so a single worker's next
/// unit can belong to any shard — it routes by the unit's own `shard_idx`
/// (set by the coalescer) instead of by which lane it was spawned for.
pub(crate) enum CompressRoute {
    Fixed(Sender<CompressedUnit>),
    Shared(Arc<[Sender<CompressedUnit>]>, Arc<[LaneInbox]>),
}

/// Runtime switch `flush-compress-nonblocking`: a SHARED-pool compress worker
/// whose target lane's writer channel is full parks the unit in that lane's
/// [`LaneInbox`] and moves on to its next unit, instead of blocking on the one
/// full lane. Off = the blocking send, as before. Private pools (`Fixed`) are
/// unaffected: a worker that only feeds one lane has nothing else to do.
///
/// Why: nvme-box 2026-11-02, 4 KiB pure write at QD256 — the 8 shared compress
/// workers spent 4.6 thread-equivalents blocked sending to a few full lanes
/// (mean writer-channel length at send 206 of 1024) while the other lanes'
/// writers waited for units, and units already older than 4 s first appear at
/// `compress_in`: the convoy behind which a few thousand LV2 entries pinned the
/// ring's applied frontier for up to ~13 s.
static COMPRESS_NONBLOCKING: AtomicBool = AtomicBool::new(false);
/// Units parked in a lane inbox (switch on).
static INBOX_PUSHES: AtomicU64 = AtomicU64::new(0);
/// Deepest any lane inbox has been.
static INBOX_LEN_MAX: AtomicU64 = AtomicU64::new(0);

pub fn compress_nonblocking_enabled() -> bool {
    COMPRESS_NONBLOCKING.load(Ordering::Relaxed)
}

pub fn set_compress_nonblocking_enabled(enabled: bool) {
    COMPRESS_NONBLOCKING.store(enabled, Ordering::Relaxed);
}

/// `(pushes, len_max)` since start — the switch's self-proof: both move only
/// under `on`.
pub fn compress_nonblocking_stats() -> (u64, u64) {
    (
        INBOX_PUSHES.load(Ordering::Relaxed),
        INBOX_LEN_MAX.load(Ordering::Relaxed),
    )
}

/// A lane's overflow for compressed units its writer channel had no room for
/// (`flush-compress-nonblocking` on). The writer takes from it ahead of its
/// channel. Bounded without a cap of its own: the coalescer admits at most one
/// ready window of entries per lane, so a lane never has more units in flight.
#[derive(Default)]
pub(crate) struct LaneInbox {
    units: parking_lot::Mutex<VecDeque<CompressedUnit>>,
    len: AtomicUsize,
}

impl LaneInbox {
    fn push(&self, unit: CompressedUnit) {
        let mut units = self.units.lock();
        units.push_back(unit);
        self.len.store(units.len(), Ordering::Release);
        INBOX_PUSHES.fetch_add(1, Ordering::Relaxed);
        crate::metrics::record_counter_max(&INBOX_LEN_MAX, units.len() as u64);
    }

    pub(crate) fn pop(&self) -> Option<CompressedUnit> {
        if self.len.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut units = self.units.lock();
        let unit = units.pop_front();
        self.len.store(units.len(), Ordering::Release);
        unit
    }

    pub(crate) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }
}

impl CompressRoute {
    fn send(&self, unit: CompressedUnit) -> Result<(), crossbeam_channel::SendError<CompressedUnit>> {
        match self {
            CompressRoute::Fixed(tx) => tx.send(unit),
            CompressRoute::Shared(txs, inboxes) => {
                let lane = unit.shard_idx;
                if !compress_nonblocking_enabled() {
                    return txs[lane].send(unit);
                }
                match txs[lane].try_send(unit) {
                    Ok(()) => Ok(()),
                    Err(crossbeam_channel::TrySendError::Full(unit)) => {
                        inboxes[lane].push(unit);
                        Ok(())
                    }
                    Err(crossbeam_channel::TrySendError::Disconnected(unit)) => {
                        Err(crossbeam_channel::SendError(unit))
                    }
                }
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            CompressRoute::Fixed(tx) => tx.len(),
            // Only used for a send-latency metric; approximate with the
            // first lane rather than summing every shard's queue depth.
            CompressRoute::Shared(txs, _) => txs.first().map(Sender::len).unwrap_or(0),
        }
    }
}

/// Where a dedup worker sends a miss (a `CoalesceUnit` that still needs
/// compression). Same shape as [`CompressRoute`]: `Fixed` is this shard's own
/// compress input (`DedupConfig::shared_pool = false` — the historical
/// wiring); `Shared` is for `shared_pool = true`, where a pool worker's next
/// unit can belong to any shard and must be routed by the unit's own
/// `shard_idx` to the correct shard's compress input (whether that input
/// happens to itself be `CompressRoute::Fixed` or `::Shared` underneath is
/// irrelevant here — this table is built from each shard's resolved
/// `compress_tx`).
#[derive(Clone)]
pub(crate) enum MissRoute {
    Fixed(Sender<CoalesceUnit>),
    Shared(Arc<[Sender<CoalesceUnit>]>),
}

impl MissRoute {
    fn send(&self, unit: CoalesceUnit) -> Result<(), crossbeam_channel::SendError<CoalesceUnit>> {
        match self {
            MissRoute::Fixed(tx) => tx.send(unit),
            MissRoute::Shared(txs) => txs[unit.shard_idx].send(unit),
        }
    }

    fn len(&self) -> usize {
        match self {
            MissRoute::Fixed(tx) => tx.len(),
            MissRoute::Shared(txs) => txs.first().map(Sender::len).unwrap_or(0),
        }
    }
}

/// Where a dedup worker reports a completed seq batch. `Fixed` is this
/// shard's own `coalesce_loop` feedback channel (private mode). `Shared` is
/// for `DedupConfig::shared_pool = true`: a pool worker finishing a unit that
/// originated on shard N must land on shard N's `coalesce_loop` — that
/// thread's local `in_flight` map only tracks seqs *it* put in flight, so a
/// misrouted `done_tx` silently drops the completion and can stall the
/// shutdown drain. Unlike [`MissRoute`], the caller must pass the
/// originating `shard_idx` explicitly (`finish_prepared_dedup_unit` has it on
/// hand via `PreparedDedupUnit.unit.shard_idx`) rather than reading it off
/// the payload, since `Vec<u64>` carries no shard identity of its own.
#[derive(Clone)]
pub(crate) enum DoneRoute {
    Fixed(Sender<Vec<u64>>),
    Shared(Arc<[Sender<Vec<u64>>]>),
}

impl DoneRoute {
    fn send(
        &self,
        shard_idx: usize,
        seqs: Vec<u64>,
    ) -> Result<(), crossbeam_channel::SendError<Vec<u64>>> {
        match self {
            DoneRoute::Fixed(tx) => tx.send(seqs),
            DoneRoute::Shared(txs) => txs[shard_idx].send(seqs),
        }
    }
}

pub(crate) const DEFAULT_PACKED_META_BATCH_LBA_LIMIT: usize = 1024;

/// 3-stage flusher pipeline:
///   Stage 1 (coalescer): drain ready queue → filter in-flight → coalesce → dispatch
///   Stage 2 (N compress workers): parallel compression
///   Stage 3 (writer): write LV3 → update metadata → report completed seqs
///
/// The coalescer maintains an in-flight set of seq numbers currently being
/// processed by stages 2+3. This prevents the same entry from being dispatched
/// twice when the coalescer loops faster than the writer commits.
pub struct BufferFlusher {
    running: Arc<AtomicBool>,
    lanes: Vec<FlusherLane>,
    in_flight: Arc<FlusherInFlightTracker>,
    /// Per-shard RAM candidate cache. The first occurrence of a
    /// fingerprint lands here instead of dedup_index; the next
    /// sighting (verified by LV3 read-back) is promoted into the
    /// persistent dedup tables in the writer's atomic batch. The
    /// writer/dedup-worker integration that actually consumes this
    /// cache is staged as follow-up commits — this struct slot is
    /// pre-wired so the rest of the engine can already construct a
    /// flusher with a real cache and the integration commits don't
    /// have to re-touch the public constructor signature.
    candidate: crate::dedup::CandidateCache,
    /// Unified PBA lifecycle layer. The flusher's cleanup thread retires
    /// committed-dead PBAs through it (candidate-evict → retire → retry queue);
    /// the engine clones it via [`BufferFlusher::pba_lifecycle`] so the lineage
    /// drain, GC reclaim, and dedup scanner share the same retire-retry queue
    /// and `pba_reclaim_stuck` gauge.
    pba_lifecycle: crate::space::pba_lifecycle::PbaLifecycle,
    /// Sole consumer of the raw writer queue. It forms transaction-sized
    /// batches before executors can compete for individual jobs.
    commit_aggregator_handle: Option<JoinHandle<()>>,
    /// Commit executors consume already-formed batches and run the metadb
    /// commit, cleanup, and `mark_flushed` work.
    commit_worker_handles: Vec<JoinHandle<()>>,
    /// Drop these after shard writers join to close the raw queue. The
    /// aggregator then forwards its final partial batch and closes the
    /// executor queue.
    commit_worker_txs: Vec<Sender<writer::CommitJob>>,
    /// Phase 2.2: per-worker post_commit threads run mark_applied +
    /// candidate insert + stale dedup repair off the commit_worker
    /// hot path. Joined after commit workers (their senders drop on
    /// commit-worker exit, signalling drain).
    post_commit_handles: Vec<JoinHandle<()>>,
    /// Non-empty only when `FlushConfig::shared_compress_pool` is set —
    /// every lane's `FlusherLane::compress_handles` is empty in that mode.
    shared_compress_handles: Vec<JoinHandle<()>>,
    /// Non-empty only when `FlushConfig::shared_cleanup_pool` is set —
    /// every lane's `FlusherLane::cleanup_handle` is `None` in that mode.
    shared_cleanup_handles: Vec<JoinHandle<()>>,
    /// Non-empty only when `DedupConfig::shared_pool` is set — every lane's
    /// `FlusherLane::dedup_handles` is empty in that mode.
    shared_dedup_handles: Vec<JoinHandle<()>>,
    /// Non-empty only when `FlushConfig::shared_coalesce_pool` is set — every
    /// lane's `FlusherLane::coalesce_handle` is `None` in that mode. Joined in
    /// the same pass as the per-lane coalescers: this stage is the sole
    /// producer into dedup, so it must fully exit before that channel's senders
    /// count as dropped.
    shared_coalesce_handles: Vec<JoinHandle<()>>,
    /// Shared with the coalesce and compress workers.
    stripe_fill: StripeFill,
}

struct FlusherLane {
    coalesce_handle: Option<JoinHandle<()>>,
    dedup_handles: Vec<JoinHandle<()>>,
    compress_handles: Vec<JoinHandle<()>>,
    writer_handle: Option<JoinHandle<()>>,
    cleanup_handle: Option<JoinHandle<()>>,
}

/// Buffer-as-sole-journal Phase A drain summary. Returned from
/// [`BufferFlusher::drain_with_budget`] / [`BufferFlusher::drain_with_timeout`]
/// and the higher-level [`replay_buffer_pending`] helper so callers can confirm
/// replay quiescence before accepting client IO or comparing shadow state.
#[derive(Debug, Clone)]
pub struct BufferReplayStats {
    /// Pending-entry count observed when the drain loop started.
    pub pending_at_start: u64,
    /// Pending-entry count at exit. Zero iff the drain completed
    /// cleanly; non-zero iff `timed_out` is `true`.
    pub pending_at_exit: u64,
    /// Wall-clock duration spent inside the drain loop (not including
    /// flusher startup or teardown).
    pub elapsed: std::time::Duration,
    /// Set if the loop gave up before reaching quiescence — either the
    /// absolute cap expired or the drain stalled (see `stalled`). The
    /// caller decides whether to retry or escalate.
    pub timed_out: bool,
    /// Set when the give-up decision came from the **stall** detector
    /// (`pending_count()` failed to fall for `DrainBudget::stall`) rather
    /// than from an absolute cap. A stalled drain means "entries are
    /// stuck", which is actionable; an exhausted cap only means "the
    /// budget was smaller than the backlog".
    pub stalled: bool,
    /// Set with `stalled` when LV3 has no room for the rest. It has to wait in the log until
    /// something is deleted.
    pub lacks_room: bool,
}

impl BufferReplayStats {
    /// `true` iff replay reached quiescence inside the supplied
    /// budget. Callers gating client IO on a successful replay use
    /// this as the go/no-go signal.
    pub fn drained_clean(&self) -> bool {
        !self.timed_out && self.pending_at_exit == 0
    }

    /// Entries drained during the loop. Saturating because a producer that
    /// outlives the drain can push `pending_at_exit` above the start sample.
    pub fn drained(&self) -> u64 {
        self.pending_at_start.saturating_sub(self.pending_at_exit)
    }

    /// Observed drain rate in entries/s, or `None` when the window is too
    /// short to divide by. Used in the shutdown/recovery log lines so the
    /// operator can size the remaining wait instead of guessing.
    pub fn entries_per_sec(&self) -> Option<f64> {
        let secs = self.elapsed.as_secs_f64();
        if secs <= 0.0 {
            return None;
        }
        Some(self.drained() as f64 / secs)
    }
}

/// Termination policy for a flusher drain (shutdown, engine-open replay,
/// shard migration).
///
/// The P0 this replaces: shutdown drained with a hardcoded 60 s while the ring
/// can hold ~1.16 M entries at ~1300 entries/s (≈15 min), so the budget covered
/// 6.8 % of the work — and the constant was wrong *because* it was a constant.
/// Ring capacity and drain budget are independent quantities, so a fixed
/// wall-clock cap can never be right. The primary termination signal is
/// therefore **progress**: keep draining while `pending_count()` falls, and only
/// give up when it stops falling for `stall`.
#[derive(Debug, Clone, Copy)]
pub struct DrainBudget {
    /// Absolute wall-clock cap. `None` = no cap; the drain runs as long as it
    /// keeps making progress. Configured via `engine.shutdown_drain_timeout_ms`
    /// / `engine.recovery_timeout_ms` (0 = `None`).
    pub max_total: Option<Duration>,
    /// Give up once `pending_count()` has not decreased for this long. This is
    /// the "entries are genuinely stuck" detector.
    pub stall: Duration,
    /// Progress-log cadence. A 15-minute replay must not look like a hang.
    pub log_every: Duration,
}

impl DrainBudget {
    pub const DEFAULT_LOG_EVERY: Duration = Duration::from_secs(10);

    /// Progress-gated: no absolute cap, give up after `stall` without progress.
    pub fn progress_gated(stall: Duration) -> Self {
        Self {
            max_total: None,
            stall,
            log_every: Self::DEFAULT_LOG_EVERY,
        }
    }

    /// Legacy fixed-deadline behaviour, kept for callers that genuinely want a
    /// hard wall-clock bound (shard migration, tests). Stall == the same
    /// deadline, so the drain can never end earlier than the old code did.
    pub fn fixed(timeout: Duration) -> Self {
        Self {
            max_total: Some(timeout),
            stall: timeout,
            log_every: Self::DEFAULT_LOG_EVERY,
        }
    }

    /// Build from the config pair `(absolute_ms, stall_ms)`, where
    /// `absolute_ms == 0` means "no absolute cap" and `stall_ms == 0` falls
    /// back to the absolute cap (or a 60 s default when both are 0) so a
    /// mis-typed config can never produce an unbounded no-progress wait.
    pub fn from_config_ms(absolute_ms: u64, stall_ms: u64) -> Self {
        let max_total = (absolute_ms > 0).then(|| Duration::from_millis(absolute_ms));
        let stall = match (stall_ms, max_total) {
            (0, Some(cap)) => cap,
            (0, None) => Duration::from_secs(60),
            (ms, _) => Duration::from_millis(ms),
        };
        Self {
            max_total,
            stall,
            log_every: Self::DEFAULT_LOG_EVERY,
        }
    }
}

/// Buffer-as-sole-journal Phase A: drive the flusher pipeline once
/// against the buffer's currently-pending entries and stop, returning
/// drain statistics.
///
/// Used:
/// - On engine open in `metadb_journal_mode = "buffer"` (Phase C), to
///   bring metadb in-memory state up to the buffer tail before
///   accepting clients.
/// - In shadow validation (Phase B), to drive the shadow metadb's
///   in-memory state from the same buffer stream the WAL replay is
///   reconstructing, then assert state equivalence.
/// - In replay tests that need deterministic flusher quiescence.
///
/// `budget` bounds the quiescence polling window (see [`DrainBudget`]: progress
/// is the primary signal, an absolute cap is optional). Flusher lane teardown
/// still joins in-flight backend calls before returning, so a kernel IO that
/// never completes requires a process-level watchdog. Returns the
/// [`BufferReplayStats`] snapshot; the caller decides what to do with a
/// `timed_out` result.
#[allow(clippy::too_many_arguments)]
pub fn replay_buffer_pending(
    pool: Arc<WriteBufferPool>,
    meta: Arc<MetaStore>,
    lifecycle: Arc<VolumeLifecycleManager>,
    allocator: Arc<SpaceAllocator>,
    io_engine: Arc<IoEngine>,
    read_pool: Option<Arc<crate::io::read_pool::ReadPool>>,
    config: &FlushConfig,
    dedup_config: &DedupConfig,
    metrics: Arc<EngineMetrics>,
    budget: DrainBudget,
) -> BufferReplayStats {
    let mut flusher = BufferFlusher::start_with_metrics(
        pool.clone(),
        meta,
        lifecycle,
        allocator,
        io_engine,
        read_pool,
        config,
        dedup_config,
        metrics,
    );
    flusher.drain_with_budget(&pool, budget)
}

/// Hasher for the coalesce stage's per-seq sets and maps. Seqs are dense
/// u64s, so one Fibonacci multiply spreads them over the high bits hashbrown
/// probes with; SipHash's DoS resistance buys nothing for keys we mint
/// ourselves. Every admitted seq used to pay a SipHash `in_flight` probe and a
/// SipHash `seen` insert (CPU ledger #2: `try_enqueue_pending_seq` 7.3 % of
/// coalesce samples).
#[derive(Default, Clone, Copy)]
struct SeqHasher(u64);

impl std::hash::Hasher for SeqHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0.rotate_left(8) ^ b as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

type SeqBuildHasher = std::hash::BuildHasherDefault<SeqHasher>;
type SeqMap<V> = HashMap<u64, V, SeqBuildHasher>;
type SeqSet = std::collections::HashSet<u64, SeqBuildHasher>;

#[derive(Debug, Clone)]
struct ActiveSeq {
    vol_id: String,
    vol_created_at: u64,
}

struct PackedSlotRetry {
    sealed: SealedSlot,
    buffered_seqs: Vec<u64>,
    buffered_completions: Vec<Arc<crate::buffer::pipeline::DedupCompletion>>,
    retry_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkipReason {
    InFlight,
    RetryDeferred,
    HeldForSnapshot,
    AlreadySeen,
    NoPendingEntry,
    WriteWindow,
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnqueuePendingSeq {
    Queued,
    Skipped(SkipReason),
    WindowFull,
}

#[derive(Default)]
struct FlusherInFlightTracker {
    active: Mutex<HashMap<u64, ActiveSeq>>,
    /// Threads blocked in `wait_volume_generation_idle`. Only read and written
    /// under `active`; `track_seq_done` skips the notify (a `FUTEX_WAKE`
    /// syscall even with no waiter) when it is zero.
    active_waiters: AtomicUsize,
    retry_after: Mutex<HashMap<u64, Instant>>,
    /// `retry_after.len()`, published under its lock. Only failed writes
    /// `defer_retry`, so the map is almost always empty, and every pooled
    /// coalesce driver called `retry_ready` once per seq: the contended lock
    /// cost ~19k/s FUTEX_WAKE that woke nobody (nvme-box 2026-10-02, memory
    /// `futex_wasted_wakes`). `defer_retry` happens before the failing
    /// writer's `done_tx` send, so a coalescer that saw the done sees the
    /// count; a stale zero would only retry a failed seq early.
    retry_len: AtomicUsize,
    cv: Condvar,
}

impl FlusherInFlightTracker {
    fn track_seq_start(&self, seq: u64, vol_id: &str, vol_created_at: u64) {
        let mut active = self.active.lock().unwrap();
        active.entry(seq).or_insert_with(|| ActiveSeq {
            vol_id: vol_id.to_string(),
            vol_created_at,
        });
    }

    fn track_seq_done(&self, seq: u64) {
        let mut active = self.active.lock().unwrap();
        if active.remove(&seq).is_some() && self.active_waiters.load(Ordering::Relaxed) > 0 {
            self.cv.notify_all();
        }
    }

    fn defer_retry(&self, seqs: &[u64], delay: Duration) {
        if seqs.is_empty() {
            return;
        }
        let deadline = Instant::now() + delay;
        let mut retry_after = self.retry_after.lock().unwrap();
        for seq in seqs {
            retry_after.insert(*seq, deadline);
        }
        self.retry_len.store(retry_after.len(), Ordering::Release);
    }

    fn retry_ready(&self, seq: u64) -> bool {
        if self.retry_len.load(Ordering::Acquire) == 0 {
            return true;
        }
        let mut retry_after = self.retry_after.lock().unwrap();
        match retry_after.get(&seq).copied() {
            Some(deadline) if deadline > Instant::now() => false,
            Some(_) => {
                retry_after.remove(&seq);
                self.retry_len.store(retry_after.len(), Ordering::Release);
                true
            }
            None => true,
        }
    }

    fn wait_volume_generation_idle(
        &self,
        vol_id: &str,
        vol_created_at: u64,
        timeout: Duration,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        let mut active = self.active.lock().unwrap();
        loop {
            let still_active = active
                .values()
                .any(|seq| seq.vol_id == vol_id && seq.vol_created_at == vol_created_at);
            if !still_active {
                return true;
            }

            let now = Instant::now();
            if now >= deadline {
                return false;
            }

            let wait = deadline.saturating_duration_since(now);
            self.active_waiters.fetch_add(1, Ordering::Relaxed);
            let (guard, _) = self.cv.wait_timeout(active, wait).unwrap();
            active = guard;
            self.active_waiters.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

mod cleanup;
mod failpoints;
mod qos;
mod runtime;
mod stages;
mod writer;

use qos::{FlushAdmissionQos, FlushAdmissionQosConfig};
use stages::stripe_fill::{StripeFill, RUN_MAX_LBAS};

#[cfg(test)]
mod tests;

pub(crate) use writer::TARGET_OPS_PER_COMMIT;
/// Cutting of units no free run can hold — see `split_unplaceable_raw_units`
/// and `recut_into_blocks`.
/// Public because the IPC surface flips it live.
pub use writer::{raw_split_enabled, set_raw_split_enabled};
/// Dedup hit completer switches — see `stages::hit_completer`. Public because
/// the IPC surface flips them live.
pub use stages::hit_completer::{
    dedup_async_hit_enabled, dedup_async_hit_stats, dedup_hit_batch, set_dedup_async_hit_enabled,
    set_dedup_hit_batch,
};
/// LV3 write-bundle width (design D1) — see
/// [`crate::config::FlushConfig::stripe_run_max_stripes`]. Public because the IPC
/// surface flips it in a running engine; the A/B has to happen inside one process.
pub use writer::{
    set_stripe_run_max_stripes, stripe_run_env_override, stripe_run_max_stripes,
    MAX_STRIPE_RUN_STRIPES,
};
/// Writer-lane batch accumulation targets — see
/// [`crate::config::FlushConfig::writer_read_active_batch_target_units`]. Public
/// for the same reason as the bundle width above: the A/B has to happen inside
/// one process at one pool age.
pub use writer::{
    set_writer_batch_tuning, writer_batch_target_bytes, writer_batch_tuning,
    writer_read_active_batch_target_units,
};

/// Coalesce zero-wait ready probe (`try_recv` vs crossbeam's spin+yield
/// `recv_timeout(ZERO)`). Public because the IPC surface flips it live.
pub use stages::coalesce::{set_zero_wait_try_recv_enabled, zero_wait_try_recv_enabled};

pub use failpoints::{
    clear_test_dedup_hit_failpoint, clear_test_failpoint, clear_test_packed_pause_hook,
    install_test_dedup_hit_failpoint, install_test_failpoint, install_test_packed_pause_hook,
    release_test_packed_pause_hook, wait_for_test_packed_pause_hit, FlushFailStage,
    PackedPauseState,
};

use failpoints::{
    maybe_inject_dedup_hit_failure, maybe_inject_test_failure, maybe_inject_test_failure_packed,
    maybe_pause_before_packed_meta_write,
};

enum Allocation {
    Single(Pba),
    Extent(Extent),
}

impl Allocation {
    fn start_pba(&self) -> Pba {
        match self {
            Self::Single(pba) => *pba,
            Self::Extent(extent) => extent.start,
        }
    }

    fn free(&self, allocator: &SpaceAllocator) -> OnyxResult<()> {
        match self {
            Self::Single(pba) => {
                crate::space::pba_lifecycle::rollback_uncommitted_one(allocator, *pba)
            }
            Self::Extent(extent) => {
                crate::space::pba_lifecycle::rollback_uncommitted(allocator, *extent)
            }
        }
    }
}

impl BufferFlusher {
    const HEAD_RETRY_AGE_THRESHOLD: Duration = Duration::from_millis(500);
    const COALESCE_READY_WINDOW_BYTES: usize = 16 * 1024 * 1024;
    const COALESCE_IDLE_READY_WINDOW_BYTES: usize = 256 * 1024 * 1024;

    /// compress_workers / dedup.workers are now **per-lane** counts.
    /// No division — each lane gets the configured number of workers.
    fn per_lane_worker_count(configured: usize, _lane_count: usize) -> usize {
        configured.max(1)
    }

    fn elapsed_ns(start: Instant) -> u64 {
        start.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    fn record_elapsed(counter: &std::sync::atomic::AtomicU64, start: Instant) {
        counter.fetch_add(Self::elapsed_ns(start), Ordering::Relaxed);
    }

    /// Charge one PBA allocation attempt to the free pool that served it. `ns`
    /// and `ops` are always bumped together so a status delta yields a per-op
    /// mean, which is what separates "the pool got slower" from "we did more
    /// allocations".
    fn record_alloc_path(
        ns: &std::sync::atomic::AtomicU64,
        ops: &std::sync::atomic::AtomicU64,
        start: Instant,
    ) {
        Self::record_elapsed(ns, start);
        ops.fetch_add(1, Ordering::Relaxed);
    }

    fn is_full_raw_unit(unit: &CompressedUnit) -> bool {
        let bs = BLOCK_SIZE as usize;
        unit.compression == 0
            && unit.payload_len() == unit.original_size as usize
            && unit.payload_len() == unit.lba_count as usize * bs
            && unit.payload_len().is_multiple_of(bs)
    }

    fn blockmap_for_unit_position(
        unit: &CompressedUnit,
        base_pba: Pba,
        position: usize,
        slot_offset: u16,
        flags: u8,
    ) -> BlockmapValue {
        Self::blockmap_for_unit_position_with_raw_split(
            unit,
            base_pba,
            position,
            slot_offset,
            flags,
            false,
        )
    }

    fn blockmap_for_unit_position_with_raw_split(
        unit: &CompressedUnit,
        base_pba: Pba,
        position: usize,
        slot_offset: u16,
        flags: u8,
        split_full_raw_unit: bool,
    ) -> BlockmapValue {
        if split_full_raw_unit && slot_offset == 0 && Self::is_full_raw_unit(unit) {
            let block = unit.payload_block(position);
            return BlockmapValue {
                pba: Pba(base_pba.0 + position as u64),
                compression: 0,
                unit_compressed_size: BLOCK_SIZE,
                unit_original_size: BLOCK_SIZE,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: crc32fast::hash(block),
                slot_offset: 0,
                flags,
            };
        }

        BlockmapValue {
            pba: base_pba,
            compression: unit.compression,
            unit_compressed_size: unit.payload_len() as u32,
            unit_original_size: unit.original_size,
            unit_lba_count: unit.lba_count as u16,
            offset_in_unit: position as u16,
            crc32: unit.crc32,
            slot_offset,
            flags,
        }
    }

    /// Route a seq-guard-rejected PBA extent through the unified
    /// retire → grace → Gate-1 reclaim path instead of a direct free.
    ///
    /// A rejected fragment's payload is already on LV3 and its content
    /// hashes were computed before the commit, so the "never committed ⇒
    /// nothing can reference it" premise behind `rollback_uncommitted` is
    /// weaker here than for pre-IO failures: if a `(hash → pba)` pair ever
    /// leaks past the accepted-filtering (or a dedup verify races the
    /// reject), a direct free lets the next allocation clobber a byte-range
    /// something still trusts — the premature-free CRC class. The retire
    /// path evicts candidate-cache slots, waits out the reclaim grace, and
    /// re-checks rc==0 at Gate-1, turning any such leak into a visible
    /// retired-leak instead of corruption. Rejects are rare (a handful per
    /// hour under overwrite churn), so the grace-delayed space return has
    /// no hot-path or capacity cost.
    fn retire_rejected_extent(cleanup_tx: &Sender<CleanupBatch>, pba: Pba, blocks: u32) {
        let mut cleanup = RemapCleanup::new(
            BlockmapValue {
                pba,
                compression: 0,
                unit_compressed_size: 0,
                unit_original_size: 0,
                unit_lba_count: 0,
                offset_in_unit: 0,
                crc32: 0,
                slot_offset: 0,
                flags: 0,
            },
            blocks,
        );
        cleanup.pba_freed = true;
        if cleanup_tx.send(vec![cleanup]).is_err() {
            tracing::warn!(
                pba = pba.0,
                blocks,
                "flush: cleanup channel closed; rejected PBA leaked until restart"
            );
        }
    }

    fn free_unreferenced_raw_blocks(
        unit: &CompressedUnit,
        base_pba: Pba,
        live_positions: &[usize],
        allocator: &SpaceAllocator,
        context: &'static str,
    ) {
        let mut dead = Vec::new();
        Self::collect_unreferenced_raw_blocks(unit, base_pba, live_positions, &mut dead);
        for extent in dead {
            if let Err(e) = crate::space::pba_lifecycle::rollback_uncommitted(allocator, extent) {
                tracing::warn!(
                    pba = extent.start.0,
                    blocks = extent.count,
                    context,
                    error = %e,
                    "failed to free unreferenced raw block after metadata commit"
                );
            }
        }
    }

    /// Collect variant of [`Self::free_unreferenced_raw_blocks`] for the
    /// commit worker's batched cleanup: dead (superseded-before-commit)
    /// positions of a full raw unit are pushed onto `out` as extents instead
    /// of being freed one lock acquisition at a time. Adjacent dead positions
    /// coalesce WITHIN this unit only — never across units, so one unit's
    /// (never-expected) free failure can't leak another unit's blocks.
    fn collect_unreferenced_raw_blocks(
        unit: &CompressedUnit,
        base_pba: Pba,
        live_positions: &[usize],
        out: &mut Vec<Extent>,
    ) {
        if !Self::is_full_raw_unit(unit) {
            return;
        }

        let mut live = vec![false; unit.lba_count as usize];
        for &pos in live_positions {
            if let Some(slot) = live.get_mut(pos) {
                *slot = true;
            }
        }

        let mut run: Option<Extent> = None;
        for (pos, is_live) in live.into_iter().enumerate() {
            if is_live {
                if let Some(r) = run.take() {
                    out.push(r);
                }
                continue;
            }
            let pba = Pba(base_pba.0 + pos as u64);
            run = Some(match run {
                Some(r) if r.end_pba() == pba => Extent::new(r.start, r.count + 1),
                Some(r) => {
                    out.push(r);
                    Extent::single(pba)
                }
                None => Extent::single(pba),
            });
        }
        if let Some(r) = run {
            out.push(r);
        }
    }

    /// Once blockmap/refcount metadata has committed, reclaiming the old PBA is
    /// strictly best-effort. Failing this cleanup must not turn the flush into a
    /// retry loop, or the buffer head will stay pinned behind work that already
    /// committed successfully.
    fn latest_seq_for_lba(seq_lba_ranges: &[(u64, Lba, u32)], lba: Lba) -> u64 {
        seq_lba_ranges
            .iter()
            .filter_map(|(seq, start, count)| {
                (lba.0 >= start.0 && lba.0 < start.0 + *count as u64).then_some(*seq)
            })
            .max()
            .unwrap_or(0)
    }

    fn pending_entry_bytes(entry: &crate::buffer::commit_log::PendingEntry) -> usize {
        entry.lba_count as usize * BLOCK_SIZE as usize
    }

    fn try_enqueue_pending_seq(
        seq: u64,
        shard_idx: usize,
        pool: &WriteBufferPool,
        in_flight: &SeqMap<u32>,
        in_flight_tracker: &FlusherInFlightTracker,
        seen: &mut SeqSet,
        queued_bytes: &mut usize,
        new_entries: &mut Vec<Arc<crate::buffer::commit_log::PendingEntry>>,
        metrics: &EngineMetrics,
        ready_window_bytes: usize,
        skip_fully_superseded: bool,
        write_window: Duration,
        write_window_cutoff: Option<Instant>,
        bypass_write_window: bool,
    ) -> EnqueuePendingSeq {
        // Counted here rather than at the four call sites so the admission
        // ledger covers every path into the loop. `InFlight` is the one that
        // matters: an entry stays in the shard's `pending_seqs` index until it
        // is mark_flushed, so the whole in-flight admission window is re-walked
        // (and its Arcs re-cloned) on every cycle just to land here.
        if in_flight.contains_key(&seq) {
            metrics
                .flush_coalesce_admit_skip_inflight
                .fetch_add(1, Ordering::Relaxed);
            return EnqueuePendingSeq::Skipped(SkipReason::InFlight);
        }
        if !in_flight_tracker.retry_ready(seq) {
            metrics
                .flush_coalesce_admit_skip_other
                .fetch_add(1, Ordering::Relaxed);
            return EnqueuePendingSeq::Skipped(SkipReason::RetryDeferred);
        }
        if pool.holds_writes()
            && pool
                .get_pending_arc_for_shard(shard_idx, seq)
                .is_some_and(|entry| {
                    pool.is_held(&entry.vol_id, seq, entry.start_lba, entry.lba_count)
                })
        {
            return EnqueuePendingSeq::Skipped(SkipReason::HeldForSnapshot);
        }
        if !seen.insert(seq) {
            metrics
                .flush_coalesce_admit_skip_seen
                .fetch_add(1, Ordering::Relaxed);
            return EnqueuePendingSeq::Skipped(SkipReason::AlreadySeen);
        }

        let Some(meta) = pool.get_pending_arc_for_shard(shard_idx, seq) else {
            metrics
                .flush_coalesce_admit_skip_other
                .fetch_add(1, Ordering::Relaxed);
            return EnqueuePendingSeq::Skipped(SkipReason::NoPendingEntry);
        };

        // Recovered or memory-evicted entries have no resident payload and
        // must progress immediately. Live entries stay in cheap LV2 for the
        // configured overwrite window, then mature independently. This keeps
        // the overwrite-absorption benefit without releasing a whole epoch as
        // a periodic CPU/IO burst that competes with foreground durability.
        if !bypass_write_window
            && !write_window.is_zero()
            && meta.payload.is_some()
            && write_window_cutoff.is_none_or(|cutoff| meta.enqueued_at > cutoff)
        {
            metrics
                .flush_coalesce_admit_skip_window
                .fetch_add(1, Ordering::Relaxed);
            return EnqueuePendingSeq::Skipped(SkipReason::WriteWindow);
        }

        // Live appends record overwritten ranges on the newer PendingEntry;
        // the LV2 sync coordinator retires those ranges as soon as that newer
        // entry is durable. Rechecking every LBA here is therefore redundant
        // for resident entries and turns random-write drain into millions of
        // contended DashMap lookups. Keep the scan only as a recovery fallback
        // for payload-less entries reconstructed without superseded_ranges.
        if skip_fully_superseded
            && meta.payload.is_none()
            && pool.is_entry_fully_superseded(
                &meta.vol_id,
                meta.start_lba,
                meta.lba_count,
                seq,
                meta.vol_created_at,
            )
        {
            if let Err(err) = pool.mark_applied(seq, meta.start_lba, meta.lba_count) {
                tracing::warn!(
                    seq,
                    vol = %meta.vol_id,
                    error = %err,
                    "mark_applied failed for superseded entry; falling back to full flush"
                );
                // Fall through and enqueue normally so nothing is lost.
            } else {
                metrics
                    .coalesce_superseded_entries
                    .fetch_add(1, Ordering::Relaxed);
                metrics
                    .coalesce_superseded_lbas
                    .fetch_add(meta.lba_count as u64, Ordering::Relaxed);
                metrics
                    .flush_coalesce_admit_skip_other
                    .fetch_add(1, Ordering::Relaxed);
                return EnqueuePendingSeq::Skipped(SkipReason::Superseded);
            }
        }

        let estimated_bytes = Self::pending_entry_bytes(meta.as_ref());
        if !new_entries.is_empty()
            && queued_bytes.saturating_add(estimated_bytes) > ready_window_bytes
        {
            return EnqueuePendingSeq::WindowFull;
        }

        *queued_bytes = queued_bytes.saturating_add(Self::pending_entry_bytes(meta.as_ref()));
        new_entries.push(meta);
        metrics
            .flush_coalesce_admit_queued
            .fetch_add(1, Ordering::Relaxed);
        EnqueuePendingSeq::Queued
    }

    fn live_positions_for_unit(
        unit: &CompressedUnit,
        pool: &WriteBufferPool,
    ) -> OnyxResult<Vec<usize>> {
        let mut live = Vec::with_capacity(unit.lba_count as usize);
        for idx in 0..unit.lba_count as usize {
            let lba = Lba(unit.start_lba.0 + idx as u64);
            let latest_seq = Self::latest_seq_for_lba(&unit.seq_lba_ranges, lba);
            if pool.is_latest_lba_seq(&unit.vol_id, lba, latest_seq, unit.vol_created_at) {
                live.push(idx);
            }
        }
        Ok(live)
    }
}
