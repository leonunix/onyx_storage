use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{
    bounded, unbounded, Receiver, RecvTimeoutError, SendTimeoutError, Sender, TryRecvError,
    TrySendError,
};
use dashmap::DashMap;
use parking_lot::RwLock;

use crate::buffer::entry::{
    BufferEntry, EntryLink, StoredPayload, BUFFER_ENTRY_MAGIC, ENTRY_LINK_SIZE, MAX_ENTRY_SIZE,
    MIN_ENTRY_SIZE,
};
use crate::error::{OnyxError, OnyxResult};
use crate::io::aligned::{round_up, AlignedBuf};
use crate::io::block_backend::{slice_backend, BlockBackend};
use crate::io::device::RawDevice;
use crate::io::uring::{IoUringSession, LinkedOp, LinkedSubmitOutcome, UringOp, UringOpResult};
use crate::mem::payload::Payload;
use crate::mem::SlabArena;
use crate::meta::schema::MAX_VOLUME_ID_BYTES;
use crate::metrics::{BufferShardSnapshot, EngineMetrics, ForegroundIoLease};
use crate::panics::OnPanic;
use crate::types::{FastHasher, Lba, BLOCK_SIZE};

use self::holds::WriteHolds;
use self::pacing::SpacePacing;
use self::staging::{StageEnvelope, StagePermit, StageReorder, StageWindow};

const COMMIT_LOG_MAGIC: u32 = 0x4F43_4C47; // "OCLG"
const COMMIT_LOG_VERSION: u32 = 3;
const COMMIT_LOG_VERSION_V2: u32 = 2;
const LAYOUT_MIGRATION_MAGIC: u32 = 0x4F4D_4947; // "OMIG"
const LAYOUT_MIGRATION_VERSION: u32 = 1;
const LAYOUT_MIGRATION_EXTENSION_OFFSET: usize = 64;
const COMMIT_LOG_SUPERBLOCK_SIZE: u64 = 4096;
const MAX_SHARDS_ON_DISK: usize = 64;
/// DashMap internal shard count — high value reduces contention under many writers.
const DASHMAP_SHARDS: usize = 256;
/// A buffer index map on the fast hasher (see `types::FastHasher`).
fn fast_dashmap<K: Eq + std::hash::Hash, V>(shards: usize) -> DashMap<K, V, FastHasher> {
    DashMap::with_hasher_and_shard_amount(FastHasher::default(), shards)
}
/// Floor of the payload-order queue bound (`compact_payload_cache_order_if_needed`).
const PAYLOAD_ORDER_MIN_LEN: usize = 1024;
/// Fixed conflict domains for append ordering. Requests that overlap at any
/// `(volume, LBA)` acquire at least one common stripe; unrelated requests stay
/// parallel even when they share one physical LV2 shard.
const APPEND_ORDER_STRIPES: usize = 16 * 1024;

const SHARD_CHECKPOINT_MAGIC: u32 = 0x5348_434B; // "SHCK"
const SHARD_CHECKPOINT_VERSION: u32 = 1;
const SHARD_CHECKPOINT_SIZE: u64 = 4096;
/// Behind the extension that a layout migration puts into this page.
const SHARD_CHECKPOINT_LINKS_OFFSET: usize = 96;
/// Sequence numbers left out when a log is opened. An entry of the last run that recovery
/// did not find, because it is too far behind the others, has a number above the recovered
/// ones, and would pass for a new one after the next crash. More than can be on their way
/// at once.
const LOST_SEQ_ROOM: u64 = 1 << 20;
const PACKED_CHECKPOINT_MAGIC: u32 = 0x5043_4B54; // "PCKT"
const PACKED_CHECKPOINT_VERSION: u32 = 1;
const PACKED_CHECKPOINT_HEADER_SIZE: usize = 32;
const PACKED_CHECKPOINT_RECORD_SIZE: usize = 32;
const PACKED_CHECKPOINT_CRC_OFFSET: usize = 24;
/// `tail_seq`, `head_seq` and `acknowledged_seq` of all shards, behind their records. Zero
/// in pages of older versions, which in turn do not look at them.
const PACKED_CHECKPOINT_TAIL_SEQ_OFFSET: usize =
    PACKED_CHECKPOINT_HEADER_SIZE + MAX_SHARDS_ON_DISK * PACKED_CHECKPOINT_RECORD_SIZE;
const PACKED_CHECKPOINT_HEAD_SEQ_OFFSET: usize =
    PACKED_CHECKPOINT_TAIL_SEQ_OFFSET + MAX_SHARDS_ON_DISK * 8;
const PACKED_CHECKPOINT_ACKNOWLEDGED_SEQ_OFFSET: usize =
    PACKED_CHECKPOINT_HEAD_SEQ_OFFSET + MAX_SHARDS_ON_DISK * 8;
/// [`LinkedFrom`] of shard 0
const PACKED_CHECKPOINT_LINKED_OFFSET: usize =
    PACKED_CHECKPOINT_ACKNOWLEDGED_SEQ_OFFSET + MAX_SHARDS_ON_DISK * 8;
const PACKED_CHECKPOINT_SLOT_COUNT: usize = 2;
const BACKPRESSURE_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Hard ceiling on how long a GC RELOCATION append will wait for ring space,
/// regardless of the configured backpressure timeout.
///
/// Production configures wait-forever backpressure (`Duration::MAX`), which is
/// right for foreground appends and wrong for relocations: a rewrite append runs
/// on the gc-runner thread, and mandatory reclaim shares that thread, so a
/// relocation parked on an undrainable ring stops reclaim entirely. 1 s sits
/// inside `COMPACTOR_REWRITE_TIMEBOX_MS` (2 s, checked between candidates) so one
/// maximal park cannot overrun the cycle, and dropping the rewrite is free — the
/// candidate is re-selected next lap.
const RELOCATION_BACKPRESSURE_BUDGET: Duration = Duration::from_secs(1);
/// Ceiling on how long a GC RELOCATION append will wait for the append-order
/// stripe locks.
///
/// With `prewait_ring_space_outside_order` off (the default) the ring-space wait
/// happens INSIDE those locks, so a foreground appender parked on a full ring
/// holds them for as long as it waits — i.e. indefinitely. That makes the stripe
/// lock, not the ring, the FIRST place a relocation blocks, which is why bounding
/// `reserve_append` alone was not enough: box 2026-08-10 measured
/// `append_order_hold_max = 14.17 s` against `append_order_wait_max = 14.16 s`
/// and `gc: cycles` froze again after a single `ring_full_aborts`. 100 ms is far
/// above a healthy hold (microseconds) and far below anything that stalls reclaim.
const RELOCATION_ORDER_LOCK_BUDGET: Duration = Duration::from_millis(100);
const BACKEND_THROTTLE_ARM_NS: u64 = 30_000_000;
const BACKEND_THROTTLE_RELEASE_NS: u64 = 500_000_000;
const STAGING_CHANNEL_CAPACITY: usize = 32 * 1024;
/// Bound one sync epoch per shard. The previous unbounded drain could pull
/// millions of staged 4K writes into one Vec under fio, multiplying memory
/// before the device had a chance to fsync the first batch.
const SYNC_BATCH_MAX_ENTRIES: usize = 4096;
const SYNC_BATCH_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Most bytes one batched read of payloads back from the ring asks for. Half a
/// coalesce admission window (16 MiB): enough for every disk to have several
/// long reads at once, and the bound on the read buffer.
const HYDRATE_ROUND_MAX_BYTES: usize = 8 * 1024 * 1024;
/// How long the entry at the end of a full ring must have been unreadable before
/// appends to that shard fail instead of waiting.
const UNREADABLE_FAILS_APPENDS_AFTER: Duration =
    Duration::from_millis(if cfg!(test) { 200 } else { 30_000 });
static LV2_METRIC_CLOCK_START: OnceLock<Instant> = OnceLock::new();

fn lv2_metric_timestamp_ns(now: Instant) -> u64 {
    let start = *LV2_METRIC_CLOCK_START.get_or_init(|| now);
    (now.saturating_duration_since(start).as_nanos() as u64).saturating_add(1)
}

/// Coarse read-path filter for pending buffer entries. A read range whose
/// buckets are absent can skip the DashMap LBA index entirely. Collisions and
/// stale buckets are harmless false positives; false negatives are avoided by
/// installing buckets before publishing LBA index entries and removing them
/// only after the entry is fully retired.
const PENDING_LBA_BUCKET_BLOCKS: u64 = 256;

/// Default number of LV2 fdatasync chains a sync thread keeps in flight.
/// 2 overlaps batch N's flush with batch N+1's writes without unbounded SQ/CQ
/// pressure; deeper is opt-in via `buffer.lv2_sync_pipeline_depth`.
const LV2_SYNC_PIPELINE_DEPTH: usize = 2;

/// Default ZFS `zfs_commit_timeout_pct` analog: the LV2 OPEN batch seals after
/// `ema_write_latency * pct/100` (floored) of accumulation. 10% matches ZFS.
const LV2_COMMIT_TIMEOUT_PCT: u64 = 10;

#[derive(Debug, Clone, Copy)]
pub struct BufferRuntimeLimits {
    pub staging_channel_capacity: usize,
    /// Let producers enqueue after publication and restore physical reservation
    /// order in the single per-shard sync consumer.
    pub stage_reorder_enabled: bool,
    pub sync_batch_max_entries: usize,
    pub sync_batch_max_bytes: usize,
    /// Prepared-batch channel depth for each global root-write lane. Zero keeps
    /// the legacy dynamic depth of one slot per buffer shard.
    pub lv2_prepared_queue_depth_per_lane: usize,
    /// Number of LV2 global root-write lanes. Zero keeps the compiled default,
    /// `min(shards, 8)`. A shard always maps to exactly one lane
    /// (`shard_idx % lanes`), which the scalar prefix watermark requires.
    pub lv2_write_lanes: usize,
    pub throttle: ThrottleSettings,
    pub throttle_backend_debt: bool,
    /// Drain ring backpressure before taking the append-order stripes.
    pub prewait_ring_space_outside_order: bool,
    /// Resolved ZFS-style adaptive commit-window percent for the LV2 sync
    /// pipeline (>= 1). See `LV2_COMMIT_TIMEOUT_PCT`.
    pub lv2_commit_timeout_pct: u64,
    /// Resolved LV2 sync pipeline depth (>= 1). See `LV2_SYNC_PIPELINE_DEPTH`.
    pub lv2_sync_pipeline_depth: usize,
    /// Durability epochs per packed-checkpoint page write (>= 1). `1` writes one
    /// page per epoch (the long-shipped behaviour).
    pub lv2_checkpoint_epoch_interval: usize,
    /// Compress entries on their way into the log (`buffer.compress_log`).
    pub compress_log: bool,
    /// Spread the wait for log space over all writes (`buffer.pace_log_space`).
    pub pace_log_space: bool,
    /// Pin lane-publish on for this pool (tests); otherwise it follows
    /// [`set_lv2_lane_publish_enabled`].
    pub lv2_lane_publish: bool,
}

/// LV2 lane-publish: each root-write lane flushes the device after its own
/// write and advances / publishes its batches itself, instead of handing them
/// to the single durability coordinator (one wake hop and one serial stage per
/// write). The packed checkpoint page — a recovery start point, never a
/// durability record — is then written by a separate low-rate thread off the
/// ack path. Default off; read per lane epoch, so it flips on a running engine:
/// a shard always rides one lane, a lane's flush covers every write it already
/// finished, and a coordinator's late advance of an older batch is a
/// `fetch_max` no-op.
static LV2_LANE_PUBLISH: AtomicBool = AtomicBool::new(false);
static LV2_LANE_PUBLISH_EPOCHS: AtomicU64 = AtomicU64::new(0);
static LV2_LANE_FLUSH_NS: AtomicU64 = AtomicU64::new(0);
static LV2_LANE_PUBLISH_NS: AtomicU64 = AtomicU64::new(0);
static LV2_CKPT_THREAD_PAGES: AtomicU64 = AtomicU64::new(0);
static LV2_CKPT_THREAD_FAILURES: AtomicU64 = AtomicU64::new(0);
static LV2_CKPT_SYNC_PAGES: AtomicU64 = AtomicU64::new(0);

pub fn lv2_lane_publish_enabled() -> bool {
    LV2_LANE_PUBLISH.load(Ordering::Relaxed)
}

pub fn set_lv2_lane_publish_enabled(enabled: bool) {
    LV2_LANE_PUBLISH.store(enabled, Ordering::Relaxed);
}

/// Lane-publish self-proof: epochs published by lanes, their flush / publish
/// time, and the checkpoint thread's page writes and failed attempts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lv2LanePublishStats {
    pub lane_epochs: u64,
    pub lane_flush_ns: u64,
    pub lane_publish_ns: u64,
    pub ckpt_pages: u64,
    pub ckpt_failures: u64,
    /// Pages a lane had to write itself before acknowledging, the thread being
    /// too far behind.
    pub ckpt_sync_pages: u64,
}

pub fn lv2_lane_publish_stats() -> Lv2LanePublishStats {
    Lv2LanePublishStats {
        lane_epochs: LV2_LANE_PUBLISH_EPOCHS.load(Ordering::Relaxed),
        lane_flush_ns: LV2_LANE_FLUSH_NS.load(Ordering::Relaxed),
        lane_publish_ns: LV2_LANE_PUBLISH_NS.load(Ordering::Relaxed),
        ckpt_pages: LV2_CKPT_THREAD_PAGES.load(Ordering::Relaxed),
        ckpt_failures: LV2_CKPT_THREAD_FAILURES.load(Ordering::Relaxed),
        ckpt_sync_pages: LV2_CKPT_SYNC_PAGES.load(Ordering::Relaxed),
    }
}

/// ZFS-style hyperbolic write throttle on LV2 buffer fill.
///
/// All zero (the `Default`) disables the throttle: append fast-paths without
/// any clock read or atomic CAS. Activating the throttle requires both
/// `min_pct > 0` AND `scale_us > 0`.
///
/// Curve: `delay_us = scale_us * (fill - min_pct) / (max_pct - fill)`, capped
/// at `cap_us`. At `fill = max_pct` the gate falls through to the existing
/// condvar-based hard backpressure path inside `BufferShard::reserve_append`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ThrottleSettings {
    /// Fill % below which append pays no throttle.
    pub min_pct: u8,
    /// Fill % at which the hyperbolic divisor approaches zero (delay → cap).
    /// 0 means "use 100".
    pub max_pct: u8,
    /// Scale coefficient (microseconds). 0 disables.
    pub scale_us: u64,
    /// Per-call delay cap (microseconds). 0 means "use 100_000 = 100 ms".
    pub cap_us: u64,
}

impl ThrottleSettings {
    /// Resolve a configured value into the runtime effective curve. Returns
    /// `None` when the throttle is fully disabled, so callers can branch out
    /// of the slow path early.
    pub(crate) fn resolved(&self) -> Option<ThrottleSettings> {
        if self.min_pct == 0 || self.scale_us == 0 {
            return None;
        }
        let max_pct = if self.max_pct == 0 { 100 } else { self.max_pct };
        if max_pct <= self.min_pct {
            return None;
        }
        let cap_us = if self.cap_us == 0 {
            100_000
        } else {
            self.cap_us
        };
        Some(ThrottleSettings {
            min_pct: self.min_pct,
            max_pct,
            scale_us: self.scale_us,
            cap_us,
        })
    }

    /// Hyperbolic curve evaluation at whole-percent precision. Kept as a small
    /// convenience wrapper for configuration tests; the runtime path uses
    /// [`Self::delay_us_for_fill_basis_points`] so narrow dirty windows do not
    /// collapse into a one-percent step function.
    #[cfg(test)]
    pub(crate) fn delay_us_for_fill(&self, fill_pct: u8) -> u64 {
        self.delay_us_for_fill_basis_points(u32::from(fill_pct).saturating_mul(100))
    }

    pub(crate) fn delay_us_for_fill_basis_points(&self, fill_basis_points: u32) -> u64 {
        let min_basis_points = u32::from(self.min_pct).saturating_mul(100);
        let max_basis_points = u32::from(self.max_pct).saturating_mul(100);
        if fill_basis_points <= min_basis_points {
            return 0;
        }
        if fill_basis_points >= max_basis_points {
            return self.cap_us;
        }
        let num = u128::from(fill_basis_points - min_basis_points);
        let den = u128::from(max_basis_points - fill_basis_points);
        let delay = num.saturating_mul(u128::from(self.scale_us)) / den.max(1);
        delay.min(u128::from(self.cap_us)) as u64
    }

    /// Map a saturated commit-executor queue onto the same pressure interval
    /// used by the physical-ring curve. One queued batch per worker is normal
    /// pipeline occupancy; a second full wave means the metadata backend is no
    /// longer keeping up and reaches the throttle ceiling.
    pub(crate) fn executor_debt_basis_points(
        &self,
        worker_count: u64,
        active_workers: u64,
        queue_depth: u64,
    ) -> u32 {
        let workers = worker_count.max(1);
        if active_workers < workers || queue_depth <= workers {
            return 0;
        }
        let min_basis_points = u64::from(self.min_pct).saturating_mul(100);
        let max_basis_points = u64::from(self.max_pct).saturating_mul(100);
        let debt = queue_depth.saturating_sub(workers).min(workers + 1);
        let span = max_basis_points.saturating_sub(min_basis_points);
        min_basis_points
            .saturating_add(span.saturating_mul(debt) / (workers + 1))
            .min(max_basis_points) as u32
    }
}

impl BufferRuntimeLimits {
    pub fn from_config(
        _durable_payload_limit: u64,
        staging_channel_capacity: usize,
        sync_batch_max_entries: usize,
        sync_batch_max_bytes: usize,
        lv2_prepared_queue_depth_per_lane: usize,
        lv2_sync_pipeline_depth: usize,
        lv2_commit_timeout_pct: u64,
    ) -> Self {
        let defaults = Self::default();
        Self {
            staging_channel_capacity: if staging_channel_capacity == 0 {
                defaults.staging_channel_capacity
            } else {
                staging_channel_capacity
            },
            stage_reorder_enabled: defaults.stage_reorder_enabled,
            sync_batch_max_entries: if sync_batch_max_entries == 0 {
                defaults.sync_batch_max_entries
            } else {
                sync_batch_max_entries
            },
            sync_batch_max_bytes: if sync_batch_max_bytes == 0 {
                defaults.sync_batch_max_bytes
            } else {
                sync_batch_max_bytes
            },
            lv2_prepared_queue_depth_per_lane,
            lv2_write_lanes: defaults.lv2_write_lanes,
            throttle: defaults.throttle,
            throttle_backend_debt: defaults.throttle_backend_debt,
            prewait_ring_space_outside_order: defaults.prewait_ring_space_outside_order,
            lv2_commit_timeout_pct: if lv2_commit_timeout_pct == 0 {
                defaults.lv2_commit_timeout_pct
            } else {
                lv2_commit_timeout_pct
            },
            lv2_sync_pipeline_depth: if lv2_sync_pipeline_depth == 0 {
                defaults.lv2_sync_pipeline_depth
            } else {
                lv2_sync_pipeline_depth
            },
            lv2_checkpoint_epoch_interval: defaults.lv2_checkpoint_epoch_interval,
            compress_log: defaults.compress_log,
            pace_log_space: defaults.pace_log_space,
            lv2_lane_publish: defaults.lv2_lane_publish,
        }
    }

    pub fn with_throttle(mut self, throttle: ThrottleSettings) -> Self {
        self.throttle = throttle;
        self
    }

    pub fn with_backend_debt_throttle(mut self, enabled: bool) -> Self {
        self.throttle_backend_debt = enabled;
        self
    }

    pub fn with_prewait_ring_space(mut self, enabled: bool) -> Self {
        self.prewait_ring_space_outside_order = enabled;
        self
    }

    pub fn with_stage_reorder(mut self, enabled: bool) -> Self {
        self.stage_reorder_enabled = enabled;
        self
    }

    /// `0` keeps the compiled `min(shards, 8)` lane count.
    pub fn with_write_lanes(mut self, lanes: usize) -> Self {
        self.lv2_write_lanes = lanes;
        self
    }

    /// `0` keeps one page write per epoch.
    pub fn with_checkpoint_epoch_interval(mut self, epochs: usize) -> Self {
        self.lv2_checkpoint_epoch_interval = epochs.max(1);
        self
    }

    pub fn with_compress_log(mut self, enabled: bool) -> Self {
        self.compress_log = enabled;
        self
    }

    pub fn with_pace_log_space(mut self, enabled: bool) -> Self {
        self.pace_log_space = enabled;
        self
    }

    pub fn with_lane_publish(mut self, enabled: bool) -> Self {
        self.lv2_lane_publish = enabled;
        self
    }
}

impl Default for BufferRuntimeLimits {
    fn default() -> Self {
        Self {
            staging_channel_capacity: STAGING_CHANNEL_CAPACITY,
            stage_reorder_enabled: true,
            sync_batch_max_entries: SYNC_BATCH_MAX_ENTRIES,
            sync_batch_max_bytes: SYNC_BATCH_MAX_BYTES,
            lv2_prepared_queue_depth_per_lane: 0,
            lv2_write_lanes: 0,
            throttle: ThrottleSettings::default(),
            throttle_backend_debt: false,
            prewait_ring_space_outside_order: false,
            lv2_commit_timeout_pct: LV2_COMMIT_TIMEOUT_PCT,
            lv2_sync_pipeline_depth: LV2_SYNC_PIPELINE_DEPTH,
            lv2_checkpoint_epoch_interval: 1,
            compress_log: false,
            pace_log_space: false,
            lv2_lane_publish: false,
        }
    }
}

/// LV2 fdatasync watermark + targeted wakeup registry. Producers (`append`)
/// park here until the sync thread fdatasync's their seq or the shard's stage
/// stream is poisoned.
///
/// `advance` wakes ONLY the appenders whose seq is now durable; the ones still
/// waiting on a later (in-flight or still-OPEN) batch stay parked and
/// untouched. This mirrors ZFS's per-`zil_commit_waiter` cv signalling
/// (`zil_lwb_flush_vdevs_done` signals just the completed lwb's waiters). A
/// shared `notify_all` instead woke EVERY parked appender on the shard on every
/// fdatasync (with ~16 appenders/shard and a ~4-6 batch, ~60-75% of wakeups
/// were spurious re-parks), and forced them all to re-acquire one mutex to
/// re-check the predicate — a serialized herd per cycle. Worse, `notify_all`
/// synchronized the appenders into a lockstep convoy (wake-together →
/// IO-together → stage-together → park-together), the bursty sawtooth that
/// starved the sync thread between bursts. Targeted unpark removes both.
pub(crate) struct Lv2DurabilityWaiter {
    /// Monotonic max seq whose payload is fdatasync'd on LV2 for this shard.
    pub(crate) synced_seq: AtomicU64,
    /// Parked appenders plus the terminal stage fault. Locked only for brief
    /// register / drain / advance critical sections, never across a `park()`.
    state: parking_lot::Mutex<DurabilityState>,
}

#[derive(Default)]
struct DurabilityState {
    waiters: Vec<SeqWaiter>,
    poisoned: Option<String>,
}

/// One parked appender, tagged with the seq it is waiting for.
struct SeqWaiter {
    seq: u64,
    wake: DurabilityWake,
}

enum DurabilityWake {
    Thread(Arc<DurabilityParker>),
    Channel(Sender<()>),
}

/// A parked appender's wake handle. `done` is set (Release) before `unpark` so a
/// spurious `park()` return can't strand the appender after `advance` has
/// removed it from the registry; the appender's Acquire load pairs with it.
struct DurabilityParker {
    done: AtomicBool,
    thread: thread::Thread,
}

impl Lv2DurabilityWaiter {
    pub(crate) fn new(initial: u64) -> Self {
        Self {
            synced_seq: AtomicU64::new(initial),
            state: parking_lot::Mutex::new(DurabilityState::default()),
        }
    }

    fn wake(waiters: Vec<DurabilityWake>) {
        for waiter in waiters {
            match waiter {
                DurabilityWake::Thread(parker) => {
                    parker.done.store(true, Ordering::Release);
                    parker.thread.unpark();
                }
                DurabilityWake::Channel(tx) => {
                    let _ = tx.try_send(());
                }
            }
        }
    }

    pub(crate) fn poll(&self, seq: u64) -> OnyxResult<bool> {
        if self.synced_seq.load(Ordering::Acquire) >= seq {
            return Ok(true);
        }
        let state = self.state.lock();
        if self.synced_seq.load(Ordering::Acquire) >= seq {
            return Ok(true);
        }
        if let Some(reason) = &state.poisoned {
            return Err(OnyxError::MetaFenced(reason.clone()));
        }
        Ok(false)
    }

    /// Block until `synced_seq >= seq`. Returns the wait duration so the
    /// caller can attribute it to `buffer_append_wait_durable_ns`.
    pub(crate) fn wait_for(&self, seq: u64) -> OnyxResult<Duration> {
        // Fast path: already durable — no registration, no lock, no park.
        if self.synced_seq.load(Ordering::Acquire) >= seq {
            return Ok(Duration::ZERO);
        }
        let start = Instant::now();
        let parker = Arc::new(DurabilityParker {
            done: AtomicBool::new(false),
            thread: thread::current(),
        });
        {
            let mut state = self.state.lock();
            // Re-check under the lock: `advance` takes this same lock to drain,
            // so if it advanced past `seq` before we registered we observe the
            // new watermark here and skip parking. Closes the lost-wakeup race.
            if self.synced_seq.load(Ordering::Acquire) >= seq {
                return Ok(start.elapsed());
            }
            if let Some(reason) = &state.poisoned {
                return Err(OnyxError::MetaFenced(reason.clone()));
            }
            state.waiters.push(SeqWaiter {
                seq,
                wake: DurabilityWake::Thread(parker.clone()),
            });
        }
        // Park until `advance` unparks us. The re-check defends against a
        // spurious `park()` return, which leaves us registered so we re-park.
        loop {
            thread::park();
            match self.poll(seq)? {
                true => break,
                false => {
                    parker.done.store(false, Ordering::Release);
                }
            }
        }
        Ok(start.elapsed())
    }

    /// Advance the watermark and wake exactly the appenders whose seq is now
    /// durable. Called by the sync thread after fdatasync covers the batch.
    pub(crate) fn advance(&self, max_seq: u64) -> bool {
        // Collect the now-durable waiters under the lock; unpark AFTER releasing
        // it so woken appenders never touch this lock on their way out.
        let wake = {
            let mut state = self.state.lock();
            if state.poisoned.is_some() {
                return false;
            }
            let prev = self.synced_seq.fetch_max(max_seq, Ordering::Release);
            if prev >= max_seq {
                return true;
            }
            let mut wake = Vec::new();
            let mut i = 0;
            while i < state.waiters.len() {
                if state.waiters[i].seq <= max_seq {
                    wake.push(state.waiters.swap_remove(i).wake);
                } else {
                    i += 1;
                }
            }
            wake
        };
        Self::wake(wake);
        true
    }

    pub(crate) fn poison(&self, reason: impl Into<String>) {
        let wake = {
            let mut state = self.state.lock();
            if state.poisoned.is_some() {
                return;
            }
            state.poisoned = Some(reason.into());
            state.waiters.drain(..).map(|waiter| waiter.wake).collect()
        };
        Self::wake(wake);
    }

    fn arm_channel(&self, seq: u64, tx: &Sender<()>) -> OnyxResult<bool> {
        if self.synced_seq.load(Ordering::Acquire) >= seq {
            return Ok(true);
        }
        let mut state = self.state.lock();
        if self.synced_seq.load(Ordering::Acquire) >= seq {
            return Ok(true);
        }
        if let Some(reason) = &state.poisoned {
            return Err(OnyxError::MetaFenced(reason.clone()));
        }
        state.waiters.push(SeqWaiter {
            seq,
            wake: DurabilityWake::Channel(tx.clone()),
        });
        Ok(false)
    }
}

#[derive(Debug)]
pub struct PendingEntry {
    pub seq: u64,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
    pub payload_crc32: u32,
    pub vol_created_at: u64,
    /// Physical source for an in-memory GC relocation. This intent is not
    /// encoded in LV2; recovered entries deliberately fall back to ordinary
    /// writes and a later defrag sweep can retry any lost relocation intent.
    pub relocation_source: Option<crate::space::extent::Extent>,
    /// Payload data. `None` for recovered entries whose payload hasn't been
    /// loaded from the buffer device yet (lazy hydration to avoid OOM).
    pub payload: Option<Payload>,
    pub disk_offset: u64,
    pub disk_len: u32,
    /// In-memory residency start used for starvation diagnostics.
    pub enqueued_at: Instant,
    /// Monotonic timestamp recorded immediately before this entry's LV2
    /// durability watermark is advanced. Zero for recovered entries and for
    /// backends that do not use the global multi-shard sync path.
    durability_advanced_at_ns: AtomicU64,
    /// Older buffered ranges overwritten by this entry at append time.
    /// Once this entry is durable in the commit log, these ranges can be
    /// retired immediately instead of waiting for the flusher to rediscover
    /// that they are stale.
    pub superseded_ranges: Vec<(u64, Lba, u32)>,
}

impl Clone for PendingEntry {
    fn clone(&self) -> Self {
        Self {
            seq: self.seq,
            vol_id: self.vol_id.clone(),
            start_lba: self.start_lba,
            lba_count: self.lba_count,
            payload_crc32: self.payload_crc32,
            vol_created_at: self.vol_created_at,
            relocation_source: self.relocation_source,
            payload: self.payload.clone(),
            disk_offset: self.disk_offset,
            disk_len: self.disk_len,
            enqueued_at: self.enqueued_at,
            durability_advanced_at_ns: AtomicU64::new(
                self.durability_advanced_at_ns.load(Ordering::Relaxed),
            ),
            superseded_ranges: self.superseded_ranges.clone(),
        }
    }
}

#[cfg(test)]
impl PendingEntry {
    pub(crate) fn test_entry(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload: Payload,
        vol_created_at: u64,
        relocation_source: Option<crate::space::extent::Extent>,
    ) -> Self {
        Self {
            seq,
            vol_id: vol_id.to_string(),
            start_lba,
            lba_count,
            payload_crc32: crc32fast::hash(&payload),
            vol_created_at,
            relocation_source,
            payload: Some(payload),
            disk_offset: 0,
            disk_len: 0,
            enqueued_at: Instant::now(),
            durability_advanced_at_ns: AtomicU64::new(0),
            superseded_ranges: Vec::new(),
        }
    }
}

/// Lightweight recovery metadata — no payload clone.
#[derive(Debug, Clone)]
pub struct RecoveredMeta {
    pub seq: u64,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
    pub vol_created_at: u64,
}

/// Compact LBA key using Arc<str> to avoid per-insert String clones.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LbaKey {
    vol_id: Arc<str>,
    lba: Lba,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PendingBucketKey {
    vol_hash: u64,
    bucket: u64,
}

#[derive(Debug, Clone, Copy)]
struct LogRecord {
    seq: u64,
    disk_offset: u64,
    slot_count: u32,
}

/// An append's payload: borrowed and copied into a fresh `Arc` by the append,
/// or already owned and moved in. The ublk frontend reads a write's data from
/// the kernel straight into an owned `Arc` (`ZoneManager::submit_write_deferred_filled`),
/// so the kernel's copy is the only one before the payload is in the pool.
pub enum AppendPayload<'a> {
    Borrowed(&'a [u8]),
    Owned(Payload),
}

impl AppendPayload<'_> {
    fn len(&self) -> usize {
        match self {
            AppendPayload::Borrowed(bytes) => bytes.len(),
            AppendPayload::Owned(bytes) => bytes.len(),
        }
    }

    fn into_payload(self) -> Payload {
        match self {
            AppendPayload::Borrowed(bytes) => Payload::copy_from(bytes),
            AppendPayload::Owned(bytes) => bytes,
        }
    }
}

struct PreparedAppend {
    vol_id: String,
    vid: Arc<str>,
    start_lba: Lba,
    lba_count: u32,
    payload: Payload,
    payload_crc32: u32,
    /// The payload as the log stores it, where that takes fewer blocks.
    stored: Option<StoredPayload>,
    payload_len: u64,
    vol_created_at: u64,
    disk_len: u32,
    slot_count: u32,
    keys: Vec<LbaKey>,
}

#[derive(Debug, Clone, Copy)]
struct AppendReservation {
    seq: u64,
    /// Seq of the entry before it in the ring ([`EntryLink::previous`]).
    previous: u64,
    write_offset: u64,
    stage_order: u64,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    backpressured: bool,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    ring_lock_ns: u64,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    frontier_lock_ns: u64,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    ring_relock_ns: u64,
}

#[derive(Default)]
struct AppendStageTurn {
    next: parking_lot::Mutex<u64>,
    changed: parking_lot::Condvar,
}

#[cfg(test)]
struct TestStagePause {
    order: u64,
    hit_tx: Sender<()>,
    release_rx: Receiver<()>,
}

#[repr(align(64))]
struct AppendOrderStripe {
    lock: parking_lot::Mutex<()>,
}

impl Default for AppendOrderStripe {
    fn default() -> Self {
        Self {
            lock: parking_lot::Mutex::new(()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct GlobalSuperblock {
    shard_count: u32,
    version: u32,
    /// Its checksum covers the two above. Before 2026-12-26 it did not.
    checked: bool,
}

impl GlobalSuperblock {
    fn new(shard_count: usize) -> Self {
        Self {
            shard_count: shard_count as u32,
            version: COMMIT_LOG_VERSION,
            checked: true,
        }
    }

    fn is_v3(&self) -> bool {
        self.version >= COMMIT_LOG_VERSION
    }

    fn encode(&self) -> [u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize] {
        let mut buf = [0u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize];
        buf[0..4].copy_from_slice(&COMMIT_LOG_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&self.version.to_le_bytes());
        buf[8..12].copy_from_slice(&self.shard_count.to_le_bytes());
        if self.checked {
            let crc = crc32fast::hash(&buf[..12]);
            buf[16..20].copy_from_slice(&crc.to_le_bytes());
        }
        // All that older versions look at.
        let crc = crc32fast::hash(&buf[16..]);
        buf[12..16].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize]) -> Option<Self> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().ok()?);
        if magic != COMMIT_LOG_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
        if version != COMMIT_LOG_VERSION && version != COMMIT_LOG_VERSION_V2 {
            return None;
        }
        let expected_crc = u32::from_le_bytes(buf[12..16].try_into().ok()?);
        let actual_crc = crc32fast::hash(&buf[16..]);
        if expected_crc != actual_crc {
            return None;
        }
        let checked = buf[16..20] != [0; 4];
        if checked && buf[16..20] != crc32fast::hash(&buf[..12]).to_le_bytes() {
            return None;
        }
        let shard_count = u32::from_le_bytes(buf[8..12].try_into().ok()?);
        if shard_count == 0 || shard_count as usize > MAX_SHARDS_ON_DISK {
            return None;
        }
        Some(Self {
            shard_count,
            version,
            checked,
        })
    }
}

/// Crash-resumable handoff between two empty shard layouts. The marker replaces
/// the old superblock only after MetaDB covers every prior buffer sequence and
/// carries the local sequence floor until the new checkpoints and superblock
/// have both been published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LayoutMigrationMarker {
    shard_count: u32,
    max_seq: u64,
}

impl LayoutMigrationMarker {
    fn new(shard_count: usize, max_seq: u64) -> Self {
        Self {
            shard_count: shard_count as u32,
            max_seq,
        }
    }

    fn encode(&self) -> [u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize] {
        let mut buf = [0u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize];
        buf[0..4].copy_from_slice(&LAYOUT_MIGRATION_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&LAYOUT_MIGRATION_VERSION.to_le_bytes());
        buf[8..12].copy_from_slice(&self.shard_count.to_le_bytes());
        buf[16..24].copy_from_slice(&self.max_seq.to_le_bytes());
        let crc = Self::crc(&buf);
        buf[12..16].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Encode a redundant migration record that is also a valid empty shard-0
    /// checkpoint. The checkpoint half remains a normal recovery boundary after
    /// the final superblock is published; its extension disappears naturally on
    /// the next checkpoint update, so it can never become a stale migration
    /// command once the pool starts accepting writes.
    fn encode_checkpoint(&self) -> [u8; SHARD_CHECKPOINT_SIZE as usize] {
        let checkpoint = ShardCheckpoint {
            head_offset: 0,
            tail_offset: 0,
            max_seq: self.max_seq,
            used_bytes: 0,
            tail_seq: 0,
            head_seq: 0,
            acknowledged_seq: 0,
            linked: LinkedFrom::default(),
        };
        let mut buf = checkpoint.encode();
        let offset = LAYOUT_MIGRATION_EXTENSION_OFFSET;
        buf[offset..offset + 4].copy_from_slice(&LAYOUT_MIGRATION_MAGIC.to_le_bytes());
        buf[offset + 4..offset + 8].copy_from_slice(&LAYOUT_MIGRATION_VERSION.to_le_bytes());
        buf[offset + 8..offset + 12].copy_from_slice(&self.shard_count.to_le_bytes());
        buf[offset + 16..offset + 24].copy_from_slice(&self.max_seq.to_le_bytes());
        let crc = Self::checkpoint_crc(&buf);
        buf[offset + 12..offset + 16].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize]) -> Option<Self> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().ok()?);
        let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
        if magic != LAYOUT_MIGRATION_MAGIC || version != LAYOUT_MIGRATION_VERSION {
            return None;
        }
        let expected_crc = u32::from_le_bytes(buf[12..16].try_into().ok()?);
        if expected_crc != Self::crc(buf) {
            return None;
        }
        let shard_count = u32::from_le_bytes(buf[8..12].try_into().ok()?);
        let max_seq = u64::from_le_bytes(buf[16..24].try_into().ok()?);
        if shard_count == 0 || shard_count as usize > MAX_SHARDS_ON_DISK || max_seq == u64::MAX {
            return None;
        }
        Some(Self {
            shard_count,
            max_seq,
        })
    }

    fn decode_checkpoint(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> Option<Self> {
        let checkpoint = ShardCheckpoint::decode(buf)?;
        if checkpoint.head_offset != 0
            || checkpoint.tail_offset != 0
            || checkpoint.used_bytes != 0
            || checkpoint.max_seq == u64::MAX
        {
            return None;
        }

        let offset = LAYOUT_MIGRATION_EXTENSION_OFFSET;
        let magic = u32::from_le_bytes(buf[offset..offset + 4].try_into().ok()?);
        let version = u32::from_le_bytes(buf[offset + 4..offset + 8].try_into().ok()?);
        if magic != LAYOUT_MIGRATION_MAGIC || version != LAYOUT_MIGRATION_VERSION {
            return None;
        }
        let expected_crc = u32::from_le_bytes(buf[offset + 12..offset + 16].try_into().ok()?);
        if expected_crc != Self::checkpoint_crc(buf) {
            return None;
        }
        let shard_count = u32::from_le_bytes(buf[offset + 8..offset + 12].try_into().ok()?);
        let max_seq = u64::from_le_bytes(buf[offset + 16..offset + 24].try_into().ok()?);
        if shard_count == 0
            || shard_count as usize > MAX_SHARDS_ON_DISK
            || max_seq != checkpoint.max_seq
        {
            return None;
        }
        Some(Self {
            shard_count,
            max_seq,
        })
    }

    fn crc(buf: &[u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[..12]);
        hasher.update(&buf[16..]);
        hasher.finalize()
    }

    fn checkpoint_crc(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> u32 {
        let offset = LAYOUT_MIGRATION_EXTENSION_OFFSET;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[offset..offset + 12]);
        hasher.update(&buf[offset + 16..offset + 24]);
        hasher.finalize()
    }
}

// ── Per-shard checkpoint (recovery hint) ───────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShardCheckpoint {
    head_offset: u64,
    tail_offset: u64,
    max_seq: u64,
    used_bytes: u64,
    /// Seq of the entry at the tail, the oldest one in the ring. Whatever recovery
    /// reads below it was left there by an earlier lap: at the end of the ring, where
    /// an entry did not fit, or where space was reserved and nothing written yet.
    /// 0 = not known (empty ring, or written before 2026-12-26).
    tail_seq: u64,
    /// The last seq the shard had given out: what is in the ring has at most this
    /// one, what is appended after this checkpoint a higher one. 0 = not known.
    head_seq: u64,
    /// Seq of the newest entry in the ring that was on the disk by then: this one is
    /// still there, or space was freed up to it. 0 = none, or not known.
    acknowledged_seq: u64,
    linked: LinkedFrom,
}

/// Which entries of a shard have an [`EntryLink`]: those that have not are not believed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct LinkedFrom {
    /// The key of the links, 0 = none yet: the log is one of an older version. The shards
    /// have different ones, so that an entry of one is none in another.
    key: u64,
    /// The first seq with a link.
    seq: u64,
}

impl LinkedFrom {
    /// The key of shard `idx`. All of them are made of the one of shard 0, which is the one
    /// that a packed checkpoint has room for.
    fn shard_key(log_key: u64, idx: usize) -> u64 {
        log_key.rotate_left(idx as u32)
    }

    fn log_key(self, idx: usize) -> u64 {
        self.key.rotate_right(idx as u32)
    }
}

/// One complete checkpoint image for every shard in a global durability
/// domain. The 32-byte records keep all 64 supported shards inside one 4 KiB
/// block. Global/chunklet sync alternates two existing v3 checkpoint pages;
/// the v3 data-area offset therefore remains byte-for-byte unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PackedCheckpointTable {
    generation: u64,
    checkpoints: Vec<ShardCheckpoint>,
}

impl PackedCheckpointTable {
    #[cfg(test)]
    fn new(generation: u64, checkpoints: Vec<ShardCheckpoint>) -> OnyxResult<Self> {
        if checkpoints.len() < PACKED_CHECKPOINT_SLOT_COUNT
            || checkpoints.len() > MAX_SHARDS_ON_DISK
        {
            return Err(OnyxError::Config(format!(
                "packed checkpoint requires {}..={} shards, got {}",
                PACKED_CHECKPOINT_SLOT_COUNT,
                MAX_SHARDS_ON_DISK,
                checkpoints.len()
            )));
        }
        Ok(Self {
            generation,
            checkpoints,
        })
    }

    #[cfg(test)]
    fn encode(&self) -> [u8; SHARD_CHECKPOINT_SIZE as usize] {
        let mut buf = [0u8; SHARD_CHECKPOINT_SIZE as usize];
        Self::encode_into(self.generation, &self.checkpoints, &mut buf)
            .expect("packed checkpoint table was validated at construction");
        buf
    }

    fn encode_into(
        generation: u64,
        checkpoints: &[ShardCheckpoint],
        buf: &mut [u8],
    ) -> OnyxResult<()> {
        if checkpoints.len() < PACKED_CHECKPOINT_SLOT_COUNT
            || checkpoints.len() > MAX_SHARDS_ON_DISK
            || buf.len() != SHARD_CHECKPOINT_SIZE as usize
        {
            return Err(OnyxError::Config(format!(
                "invalid packed checkpoint encode: shards={} bytes={}",
                checkpoints.len(),
                buf.len()
            )));
        }
        buf.fill(0);
        buf[0..4].copy_from_slice(&PACKED_CHECKPOINT_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&PACKED_CHECKPOINT_VERSION.to_le_bytes());
        buf[8..12].copy_from_slice(&(checkpoints.len() as u32).to_le_bytes());
        buf[12..16].copy_from_slice(&(PACKED_CHECKPOINT_RECORD_SIZE as u32).to_le_bytes());
        buf[16..24].copy_from_slice(&generation.to_le_bytes());
        for (idx, checkpoint) in checkpoints.iter().enumerate() {
            let offset = PACKED_CHECKPOINT_HEADER_SIZE + idx * PACKED_CHECKPOINT_RECORD_SIZE;
            buf[offset..offset + 8].copy_from_slice(&checkpoint.head_offset.to_le_bytes());
            buf[offset + 8..offset + 16].copy_from_slice(&checkpoint.tail_offset.to_le_bytes());
            buf[offset + 16..offset + 24].copy_from_slice(&checkpoint.max_seq.to_le_bytes());
            buf[offset + 24..offset + 32].copy_from_slice(&checkpoint.used_bytes.to_le_bytes());
            let offset = PACKED_CHECKPOINT_TAIL_SEQ_OFFSET + idx * 8;
            buf[offset..offset + 8].copy_from_slice(&checkpoint.tail_seq.to_le_bytes());
            let offset = PACKED_CHECKPOINT_HEAD_SEQ_OFFSET + idx * 8;
            buf[offset..offset + 8].copy_from_slice(&checkpoint.head_seq.to_le_bytes());
            let offset = PACKED_CHECKPOINT_ACKNOWLEDGED_SEQ_OFFSET + idx * 8;
            buf[offset..offset + 8].copy_from_slice(&checkpoint.acknowledged_seq.to_le_bytes());
        }
        let at = PACKED_CHECKPOINT_LINKED_OFFSET;
        buf[at..at + 8].copy_from_slice(&checkpoints[0].linked.key.to_le_bytes());
        buf[at + 8..at + 16].copy_from_slice(&checkpoints[0].linked.seq.to_le_bytes());
        let crc = Self::crc(buf);
        buf[PACKED_CHECKPOINT_CRC_OFFSET..PACKED_CHECKPOINT_CRC_OFFSET + 4]
            .copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }

    fn decode(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> Option<Self> {
        if !Self::has_magic(buf) {
            return None;
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
        if version != PACKED_CHECKPOINT_VERSION {
            return None;
        }
        let shard_count = u32::from_le_bytes(buf[8..12].try_into().ok()?) as usize;
        let record_size = u32::from_le_bytes(buf[12..16].try_into().ok()?) as usize;
        if !(PACKED_CHECKPOINT_SLOT_COUNT..=MAX_SHARDS_ON_DISK).contains(&shard_count)
            || record_size != PACKED_CHECKPOINT_RECORD_SIZE
        {
            return None;
        }
        let expected_crc = u32::from_le_bytes(
            buf[PACKED_CHECKPOINT_CRC_OFFSET..PACKED_CHECKPOINT_CRC_OFFSET + 4]
                .try_into()
                .ok()?,
        );
        if expected_crc != Self::crc(buf) {
            return None;
        }
        let generation = u64::from_le_bytes(buf[16..24].try_into().ok()?);
        let mut checkpoints = Vec::with_capacity(shard_count);
        let number = |at: usize| u64::from_le_bytes(buf[at..at + 8].try_into().unwrap());
        for idx in 0..shard_count {
            let offset = PACKED_CHECKPOINT_HEADER_SIZE + idx * PACKED_CHECKPOINT_RECORD_SIZE;
            checkpoints.push(ShardCheckpoint {
                head_offset: number(offset),
                tail_offset: number(offset + 8),
                max_seq: number(offset + 16),
                used_bytes: number(offset + 24),
                tail_seq: number(PACKED_CHECKPOINT_TAIL_SEQ_OFFSET + idx * 8),
                head_seq: number(PACKED_CHECKPOINT_HEAD_SEQ_OFFSET + idx * 8),
                acknowledged_seq: number(PACKED_CHECKPOINT_ACKNOWLEDGED_SEQ_OFFSET + idx * 8),
                linked: LinkedFrom {
                    key: LinkedFrom::shard_key(number(PACKED_CHECKPOINT_LINKED_OFFSET), idx),
                    seq: number(PACKED_CHECKPOINT_LINKED_OFFSET + 8),
                },
            });
        }
        Some(Self {
            generation,
            checkpoints,
        })
    }

    fn has_magic(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> bool {
        u32::from_le_bytes(buf[0..4].try_into().expect("packed checkpoint magic slice"))
            == PACKED_CHECKPOINT_MAGIC
    }

    fn crc(buf: &[u8]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[..PACKED_CHECKPOINT_CRC_OFFSET]);
        hasher.update(&[0u8; 4]);
        hasher.update(&buf[PACKED_CHECKPOINT_CRC_OFFSET + 4..]);
        hasher.finalize()
    }

    fn slot_for_generation(generation: u64) -> usize {
        generation.saturating_sub(1) as usize % PACKED_CHECKPOINT_SLOT_COUNT
    }
}

/// One pool's packed checkpoint: the table, and the turn to write its page.
struct PackedCheckpoint {
    /// Serializes every page IO (reserve -> write -> flush -> commit): the
    /// lane-publish thread writes outside the state mutex, and a page that
    /// lands after a newer one in the same A/B slot would roll the durable
    /// table back — fatal when the newer page was the first to give a fresh
    /// shard a position. Taken BEFORE the state mutex, and kept while a failed
    /// write is retried, so it must belong to the pool whose device fails.
    page_io: parking_lot::Mutex<()>,
    state: parking_lot::Mutex<PackedCheckpointState>,
}

impl PackedCheckpoint {
    fn new(state: PackedCheckpointState) -> Self {
        Self {
            page_io: parking_lot::Mutex::new(()),
            state: parking_lot::Mutex::new(state),
        }
    }

    fn lock(&self) -> parking_lot::MutexGuard<'_, PackedCheckpointState> {
        self.state.lock()
    }
}

struct PackedCheckpointState {
    generation: u64,
    /// Highest generation handed out and not necessarily committed: the
    /// lane-publish checkpoint thread writes its page outside this mutex, so a
    /// second writer (coordinator, `persist_checkpoints`) must never reuse its
    /// number — two pages with one generation would leave open unable to tell
    /// which is newer.
    reserved: u64,
    checkpoints: Vec<ShardCheckpoint>,
    pending_checkpoints: Vec<ShardCheckpoint>,
    scratch: AlignedBuf,
}

impl PackedCheckpointState {
    fn new(generation: u64, checkpoints: Vec<ShardCheckpoint>) -> OnyxResult<Self> {
        let pending_checkpoints = checkpoints.clone();
        let scratch = AlignedBuf::new(SHARD_CHECKPOINT_SIZE as usize, false)?;
        Ok(Self {
            generation,
            reserved: generation,
            checkpoints,
            pending_checkpoints,
            scratch,
        })
    }

    fn begin_next(&mut self) -> OnyxResult<u64> {
        self.pending_checkpoints.clone_from(&self.checkpoints);
        self.next_generation()
    }

    /// Next generation WITHOUT resetting `pending`, for the amortised page
    /// write: several durability epochs fold their shards' positions into
    /// `pending` and only one of them encodes + writes, so the reset that
    /// [`Self::begin_next`] does would drop the skipped epochs' positions.
    fn next_generation(&self) -> OnyxResult<u64> {
        self.generation
            .max(self.reserved)
            .checked_add(1)
            .ok_or_else(|| OnyxError::Config("packed checkpoint generation exhausted".into()))
    }

    /// Claim the next generation for a page written OUTSIDE this mutex
    /// (lane-publish checkpoint thread) and return it with a snapshot of the
    /// positions folded so far. Lanes keep folding into `pending` meanwhile.
    fn reserve_pending(&mut self) -> OnyxResult<(u64, Vec<ShardCheckpoint>)> {
        let generation = self.next_generation()?;
        self.reserved = generation;
        Ok((generation, self.pending_checkpoints.clone()))
    }

    /// The page for `generation` (carrying `written`) is durable. Install it
    /// as the committed table unless a newer generation already landed.
    /// `pending` is left alone: it only ever moves forward (newest `max_seq`
    /// wins) and already holds everything `written` does.
    fn commit_written(&mut self, generation: u64, written: Vec<ShardCheckpoint>) {
        if generation > self.generation {
            self.generation = generation;
            self.checkpoints = written;
        }
    }

    /// Fold one epoch's shard position into `pending`, newest `max_seq` wins.
    fn fold_pending(&mut self, member_idx: usize, checkpoint: ShardCheckpoint) {
        let slot = &mut self.pending_checkpoints[member_idx];
        if checkpoint.max_seq >= slot.max_seq {
            *slot = checkpoint;
        }
    }

    fn encode_pending(&mut self, generation: u64) -> OnyxResult<()> {
        PackedCheckpointTable::encode_into(
            generation,
            &self.pending_checkpoints,
            self.scratch.as_mut_slice(),
        )
    }

    fn commit_pending(&mut self, generation: u64) {
        self.generation = generation;
        std::mem::swap(&mut self.checkpoints, &mut self.pending_checkpoints);
        // The swap leaves `pending` holding the PREVIOUS committed table. Later
        // epochs fold into `pending` directly (no `begin_next` reset), so
        // re-seed it from what was just committed or those folds would land on
        // a stale base.
        self.pending_checkpoints.clone_from(&self.checkpoints);
    }
}

#[cfg_attr(test, derive(Debug))]
enum PackedCheckpointLoad {
    /// Both reserved A/B pages are valid legacy shard checkpoints: read the
    /// original per-shard v3 pages and migrate on the first global durability
    /// epoch.
    Legacy,
    /// Highest-generation, CRC-valid full-shard table.
    Packed(PackedCheckpointTable),
    /// Packed format was present but neither slot was usable. Mixing in stale
    /// legacy pages after a packed migration can miss a wrapped epoch, so every
    /// shard must take the self-describing full-scan recovery path.
    Corrupt,
}

impl ShardCheckpoint {
    /// A freshly initialized v3 checkpoint. Open treats it as AUTHORITATIVE for
    /// an empty shard and scans nothing behind it (stale bytes of a prior format
    /// must not resurrect), and replaces it before anything is appended.
    fn is_fresh_empty(&self) -> bool {
        self.used_bytes == 0 && self.max_seq == 0 && self.head_offset == 0 && self.tail_offset == 0
    }

    fn encode(&self) -> [u8; SHARD_CHECKPOINT_SIZE as usize] {
        let mut buf = [0u8; SHARD_CHECKPOINT_SIZE as usize];
        buf[0..4].copy_from_slice(&SHARD_CHECKPOINT_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&SHARD_CHECKPOINT_VERSION.to_le_bytes());
        buf[8..16].copy_from_slice(&self.head_offset.to_le_bytes());
        buf[16..24].copy_from_slice(&self.tail_offset.to_le_bytes());
        buf[24..32].copy_from_slice(&self.max_seq.to_le_bytes());
        buf[32..40].copy_from_slice(&self.used_bytes.to_le_bytes());
        let crc = crc32fast::hash(&buf[0..40]);
        buf[40..44].copy_from_slice(&crc.to_le_bytes());
        buf[48..56].copy_from_slice(&self.tail_seq.to_le_bytes());
        buf[56..64].copy_from_slice(&self.head_seq.to_le_bytes());
        let crc = Self::seqs_crc(&buf);
        buf[44..48].copy_from_slice(&crc.to_le_bytes());
        let at = SHARD_CHECKPOINT_LINKS_OFFSET;
        buf[at..at + 8].copy_from_slice(&self.acknowledged_seq.to_le_bytes());
        buf[at + 8..at + 16].copy_from_slice(&self.linked.key.to_le_bytes());
        buf[at + 16..at + 24].copy_from_slice(&self.linked.seq.to_le_bytes());
        let crc = Self::links_crc(&buf);
        buf[at + 24..at + 28].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Over the checkpoint and what came last, `acknowledged_seq` and `linked`.
    fn links_crc(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> u32 {
        let at = SHARD_CHECKPOINT_LINKS_OFFSET;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[..64]);
        hasher.update(&buf[at..at + 24]);
        hasher.finalize()
    }

    /// Over the checkpoint and its tail and head seq, which older versions do not
    /// write and do not look at.
    fn seqs_crc(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[..44]);
        hasher.update(&buf[48..64]);
        hasher.finalize()
    }

    fn decode(buf: &[u8; SHARD_CHECKPOINT_SIZE as usize]) -> Option<Self> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().ok()?);
        if magic != SHARD_CHECKPOINT_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
        if version != SHARD_CHECKPOINT_VERSION {
            return None;
        }
        let expected_crc = u32::from_le_bytes(buf[40..44].try_into().ok()?);
        let actual_crc = crc32fast::hash(&buf[0..40]);
        if expected_crc != actual_crc {
            return None;
        }
        // What an older version does not write is zero. Anything else is damage.
        let written = |range: std::ops::Range<usize>| buf[range].iter().any(|byte| *byte != 0);
        let (tail_seq, head_seq) =
            if u32::from_le_bytes(buf[44..48].try_into().ok()?) == Self::seqs_crc(buf) {
                (
                    u64::from_le_bytes(buf[48..56].try_into().ok()?),
                    u64::from_le_bytes(buf[56..64].try_into().ok()?),
                )
            } else if written(44..64) {
                return None;
            } else {
                (0, 0)
            };
        let at = SHARD_CHECKPOINT_LINKS_OFFSET;
        let (acknowledged_seq, linked) =
            if u32::from_le_bytes(buf[at + 24..at + 28].try_into().ok()?) == Self::links_crc(buf) {
                (
                    u64::from_le_bytes(buf[at..at + 8].try_into().ok()?),
                    LinkedFrom {
                        key: u64::from_le_bytes(buf[at + 8..at + 16].try_into().ok()?),
                        seq: u64::from_le_bytes(buf[at + 16..at + 24].try_into().ok()?),
                    },
                )
            } else if written(at..at + 28) {
                return None;
            } else {
                (0, LinkedFrom::default())
            };
        Some(Self {
            head_offset: u64::from_le_bytes(buf[8..16].try_into().ok()?),
            tail_offset: u64::from_le_bytes(buf[16..24].try_into().ok()?),
            max_seq: u64::from_le_bytes(buf[24..32].try_into().ok()?),
            used_bytes: u64::from_le_bytes(buf[32..40].try_into().ok()?),
            tail_seq,
            head_seq,
            acknowledged_seq,
            linked,
        })
    }
}

// ── Ring state: only pointer arithmetic, very brief lock ────────────

struct RingState {
    used_bytes: u64,
    capacity_bytes: u64,
    reclaim_ready: u64,
    head_offset: u64,
    tail_offset: u64,
    /// See [`ShardCheckpoint::head_seq`]. Seqs are given out under this lock.
    head_seq: u64,
    /// Seq of the last entry that went into the ring, released or not. 0 = none yet.
    newest_entry: u64,
    /// See [`LinkedFrom::seq`].
    linked_from: u64,
    log_order: VecDeque<LogRecord>,
    flushed_seqs: HashSet<u64>,
    /// Sorted set of seqs that have been appended but not yet applied.
    /// Maintained as a sub-index of `log_order`: append inserts, the
    /// `mark_applied` → `note_applied` path removes. `release_below`
    /// touches `log_order` only — by then every reclaimed seq is
    /// already absent from this set (mark_applied precedes the
    /// checkpoint that admits the seq into the release_below cap).
    ///
    /// Why this exists: under buffer-as-sole-journal, `mark_applied`
    /// drops a seq's `pending_entries` slot but `log_order` keeps the
    /// `LogRecord` until `release_below` advances the ring head past
    /// it. Without this index, the coalescer's "next oldest pending
    /// entry" lookup has to walk the entire `log_order` (which is
    /// dominated by applied-but-not-released seqs in steady state)
    /// and DashMap-probe each one — perf showed 15.65% of all CPU
    /// burnt in `DashMap::_get` from that path.
    pending_seqs: BTreeSet<u64>,
    head_became_at: Option<Instant>,
    pacing: SpacePacing,
}

// ── Lifecycle: cancelled tracking only ──────────────────────────────
// "inflight" was a HashSet gating the flusher off non-durable entries
// when append acked before LV2 fdatasync. The current design has
// append() block until `lv2_durability.synced_seq >= seq`, so the
// flusher's readiness check is a single atomic load — no set, no lock.

struct LifecycleState {
    cancelled: HashSet<u64>,
}

// ── Flusher admission walk ──────────────────────────────────────────

/// Why an admission walk stopped. See `BufferShard::admission_walk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionWalkStop {
    /// No pending seq left at or below the LV2 durable watermark. The caller has
    /// admitted everything it is allowed to; the pace is set by LV2 durability.
    RangeExhausted,
    /// The caller's entry cap was reached — admissible work remains.
    EntryLimit,
    /// The caller's byte budget was filled — admissible work remains.
    ByteLimit,
}

/// Result of `BufferShard::admission_walk`: the entries plus the two facts the
/// plain entry list cannot express.
pub struct AdmissionWalk {
    pub entries: Vec<Arc<PendingEntry>>,
    pub stop: AdmissionWalkStop,
    /// `newest pending seq - synced_seq`: appends that are in the ring but not
    /// yet LV2-durable, so not yet admissible.
    pub undurable_debt: u64,
}

impl AdmissionWalk {
    fn empty() -> Self {
        Self {
            entries: Vec::new(),
            stop: AdmissionWalkStop::RangeExhausted,
            undurable_debt: 0,
        }
    }
}

// ── BufferShard ─────────────────────────────────────────────────────

/// See `BufferShard::unreadable_writes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableWrite {
    pub seq: u64,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
}

/// See `BufferShard::unreadable`.
struct UnreadableEntry {
    since: Instant,
    logged: Option<Instant>,
}

struct BufferShard {
    device: Arc<dyn BlockBackend>,
    ring: parking_lot::Mutex<RingState>,
    /// Signaled when ring space is freed (reclaim_log_prefix).
    ring_space_cv: parking_lot::Condvar,
    /// How long append() waits when the shard ring is temporarily full.
    backpressure_timeout: Duration,
    lba_index: DashMap<LbaKey, Arc<PendingEntry>, FastHasher>,
    latest_lba_seq: DashMap<LbaKey, (u64, u64), FastHasher>,
    write_holds: Arc<WriteHolds>,
    room: Arc<room::Lv3Room>,
    /// The `latest_lba_seq` from before a hold, where there is a later one.
    before_hold: DashMap<LbaKey, (u64, u64), FastHasher>,
    pending_lba_buckets: DashMap<PendingBucketKey, AtomicU32, FastHasher>,
    pending_entries: DashMap<u64, Arc<PendingEntry>, FastHasher>,
    pending_count: AtomicU64,
    append_ops: AtomicU64,
    append_bytes: AtomicU64,
    reserve_wait_ns: AtomicU64,
    /// Observe manifest-gated physical reclaim without changing its cadence.
    release_calls: AtomicU64,
    released_entries: AtomicU64,
    released_bytes: AtomicU64,
    last_release_cap: AtomicU64,
    /// Bytes of ring entries that have NOT yet been mark_applied. Increments
    /// on `reserve_log_space` by `slot_bytes(slot_count)` (== `disk_len` for
    /// the new entry); decrements when an entry leaves `pending_entries`
    /// (mark_applied / mark_flushed / discard / purge / supersede paths).
    /// Distinct from `RingState.used_bytes`, which is the physical ring
    /// occupancy and only drops on `release_below`. Drives the soft
    /// "in-flight pressure" metric (`fill_percentage`) used by dedup
    /// heuristics — post-Phase-D `used_bytes` only shrinks at checkpoint
    /// cadence, which would saturate `fill_percentage` under sustained
    /// load and starve those heuristics.
    pending_bytes: AtomicU64,
    flush_progress: DashMap<u64, HashSet<u16>, FastHasher>,
    staging_tx: Sender<StageEnvelope>,
    staging_rx: Receiver<StageEnvelope>,
    /// Reservation order is allocated while holding `ring`, so it has the same
    /// order as physical ring records and per-shard global seqs.
    next_reservation_order: AtomicU64,
    /// Legacy A/B arm for producer-side ordering. The consumer-reorder arm
    /// bypasses this turn and restores the physical reservation prefix in the
    /// shard's single sync consumer.
    stage_turn: AppendStageTurn,
    stage_window: Arc<StageWindow>,
    stage_reorder_enabled: bool,
    stage_fault: OnceLock<String>,
    persistence_fence: Arc<OnceLock<String>>,
    #[cfg(test)]
    fail_next_staging_send: AtomicBool,
    #[cfg(test)]
    stage_pause: parking_lot::Mutex<Option<TestStagePause>>,
    sync_batch_max_entries: usize,
    sync_batch_max_bytes: usize,
    /// The entries whose payload is in memory (`PendingEntry::payload`), in the order
    /// they came. When `payload_bytes_in_memory` exceeds `max_payload_memory`, the
    /// newest are dropped, see `evict_payload_cache_to_budget`.
    cached_payload_order: parking_lot::Mutex<VecDeque<u64>>,
    /// `cached_payload_order` length past which the live-entry count is taken
    /// again; read and written under that mutex. See
    /// `compact_payload_cache_order_if_needed`.
    payload_order_recount_at: AtomicUsize,
    /// Pending entries whose last read-back from the ring failed. Entries that
    /// left the ring meanwhile are only dropped by `unreadable_entries`.
    unreadable: parking_lot::Mutex<HashMap<u64, UnreadableEntry>>,
    /// See [`LinkedFrom::key`].
    link_key: u64,
    /// What was wrong with the log when it was opened.
    damage: parking_lot::Mutex<LogDamage>,
    lifecycle: parking_lot::Mutex<LifecycleState>,
    /// LV2 fdatasync watermark. Advanced by the sync thread after each
    /// successful fdatasync; append tickets park on it before returning
    /// to the caller, so every ack implies the payload is durable on LV2.
    pub(crate) lv2_durability: Arc<Lv2DurabilityWaiter>,
    /// Sender for the flusher's global ready channel. Appender publishes
    /// its own seq here after waking from the durability cvar, replacing the
    /// previous sync-thread-driven publish.
    pub(crate) ready_tx: Sender<u64>,
    /// Per-shard variant of `ready_tx` (the flusher's coalesce loop picks
    /// the shard channel for fairness).
    pub(crate) shard_ready_tx: Sender<u64>,
    io_lock: parking_lot::Mutex<()>,
    /// Intern cache: vol_id → Arc<str>. Typically 1-10 entries.
    /// Avoids per-insert Arc::from() allocation for LbaKey.
    vol_id_cache: RwLock<Vec<Arc<str>>>,
    metrics: Arc<OnceLock<Arc<EngineMetrics>>>,
    /// V3 checkpoint device — covers the 4KB checkpoint block preceding this
    /// shard's data area. None for v2 layout (no checkpoint).
    checkpoint_device: Option<Arc<dyn BlockBackend>>,
    /// Shared counter for total payload bytes in memory (across all shards).
    payload_bytes_in_memory: Arc<AtomicU64>,
    /// Global budget for durable in-memory buffer payload cache. 0 disables
    /// the resident cache (forces lazy hydration from LV2 on demand).
    max_payload_memory: u64,
    /// Global upper bound of seqs that have been mark_flushed'd (across all
    /// shards). Updated in `free_seq_allocation` to `max(current, seq)`.
    max_flushed_seq: Arc<AtomicU64>,
    /// Watermark of seqs whose DB commits have been fsync'd. Set by the
    /// engine-owned durability-watermark thread. `reclaim_log_prefix` only
    /// advances the tail past entries whose seq ≤ this.
    durable_seq: Arc<AtomicU64>,
    /// Slab arena for this shard's span buffers, created on first use by the
    /// thread running its sync loop (per-shard thread, or the `-global`
    /// coordinator when that topology is in force) — which is exactly the
    /// thread whose NUMA node the pre-faulted pages must land on.
    ///
    /// Why it exists: `encode_entries_into_spans` asked `AlignedBuf::new` for a
    /// span buffer per ~1.4 write ops, the thread-local pool missed almost
    /// always (its hit condition is `capacity >= size` and span length is a
    /// wide random variable under 4k-32k), and jemalloc served each
    /// `alloc_zeroed` off a recycled extent by purging it — one
    /// `MADV_DONTNEED` plus a TLB-shootdown IPI to all ~39 CPUs sharing the
    /// `mm`. Measured 2026-09-24 at ~12.9k madvise/s, 62 % of the box's total,
    /// for ~2.8 CPUs of the machine's 53.4 busy
    /// (memory `perf_inside_engine_first_cpu_ledger`).
    lv2_arena: OnceLock<Arc<SlabArena>>,
}

/// Deleted volumes since the engine started: the last generation of each name. A write to one
/// of them may still be under way when a new volume has the name. It must not get a higher seq
/// than the writes of that one: it would be taken for the newest, and then be dropped for its
/// generation.
#[derive(Default)]
struct GoneVolumes(HashMap<String, u64>);

impl GoneVolumes {
    fn has(&self, vol_id: &str, vol_created_at: u64) -> bool {
        self.0.get(vol_id).is_some_and(|last| vol_created_at <= *last)
    }
}

pub struct WriteBufferPool {
    root_device: Arc<dyn BlockBackend>,
    shards: Vec<BufferShardHandle>,
    next_seq: AtomicU64,
    /// Serialises a durability-frontier snapshot against the short interval
    /// between allocating a global seq and publishing it into a shard's
    /// `pending_seqs` index. Appends take the read side only through
    /// `publish_prepared`; frontier sampling takes the write side. This keeps
    /// concurrent appenders parallel while preventing a checkpoint from
    /// mistaking an allocated-but-not-yet-visible seq for an applied gap.
    frontier_gate: parking_lot::RwLock<GoneVolumes>,
    write_holds: Arc<WriteHolds>,
    /// See `trims`.
    commits: trims::UnderWay,
    moves: trims::UnderWay,
    discarding: trims::Discarding,
    room: Arc<room::Lv3Room>,
    append_order_stripes: Box<[AppendOrderStripe]>,
    routing_zone_size_blocks: u64,
    ready_rx: Receiver<u64>,
    shard_ready_rxs: Vec<Receiver<u64>>,
    metrics: Arc<OnceLock<Arc<EngineMetrics>>>,
    /// Total payload bytes currently held in memory across all shards.
    payload_bytes_in_memory: Arc<AtomicU64>,
    /// Maximum allowed durable in-memory payload cache bytes. 0 disables the
    /// resident cache (used by tests that need forced lazy hydration).
    max_payload_memory: u64,
    /// On-disk layout version — persisted on Drop. Must match the actual disk layout.
    disk_version: u32,
    /// Global/chunklet v3 checkpoints packed into alternating 4 KiB pages.
    /// `None` for the per-shard raw/io_uring path and legacy v2 layout.
    packed_checkpoint: Option<Arc<PackedCheckpoint>>,
    /// This pool's own lane-publish pin (`BufferRuntimeLimits::lv2_lane_publish`,
    /// flippable in tests), OR-ed with the process switch per lane epoch.
    lane_publish: Arc<AtomicBool>,
    /// See [`BufferRuntimeLimits::compress_log`].
    compress_log: AtomicBool,
    /// See [`BufferRuntimeLimits::pace_log_space`].
    pace_log_space: AtomicBool,
    /// Resolved hyperbolic throttle curve (`None` = disabled). Set once at
    /// pool open; each shard has an independent absolute-wakeup queue.
    throttle: Option<ThrottleSettings>,
    /// Monotonic anchor shared by the per-shard wakeup timestamps.
    throttle_anchor: Instant,
    /// Independent pacing state for each physical ring shard. Keeping wakeup
    /// queues separate prevents one hot shard from serializing producers that
    /// are headed to rings with available space.
    throttle_states: Vec<ShardThrottleState>,
    backend_debt_throttle_enabled: bool,
    /// Wait out LV2 ring backpressure before locking append-order stripes.
    prewait_ring_space: bool,
    /// Hysteresis for the device-wide commit-executor debt signal. Wakeup
    /// pacing remains per shard; only the advisory pressure state is global.
    backend_throttle_control: BackendThrottleControl,
    /// Highest seq that has ever been passed to `mark_flushed` across any shard.
    /// Updated by flusher writers when they ack a completed seq. Read by the
    /// durability-watermark background thread to decide how far `durable_seq`
    /// can be advanced after an fsync completes.
    ///
    /// NOTE: this is a global upper bound, not a "contiguous prefix". Use it
    /// as "this seq has been mark_flushed", not "all seqs up to this have
    /// been mark_flushed". The watermark thread captures this BEFORE calling
    /// sync, so any seq ≤ captured value is guaranteed to have had its DB
    /// writes issued before the fsync and is therefore durable afterwards.
    pub(crate) max_flushed_seq: Arc<AtomicU64>,
    /// Watermark of seqs that are guaranteed durable on metadb. Advanced
    /// only by the durability-watermark background thread after
    /// `MetaStore::sync_durable()` returns.
    ///
    /// Buffer ring reclaim path consults this: `reclaim_log_prefix` only
    /// advances the tail past entries whose seq ≤ `durable_seq`, even if
    /// `mark_flushed` has been called. This guarantees that a buffer entry
    /// is never physically overwritten before its DB writes hit disk.
    pub(crate) durable_seq: Arc<AtomicU64>,
    /// Metadb persistence fence. Empty = healthy. Set (once, latched) by the
    /// durability-watermark thread when metadb checkpoints have failed fatally
    /// (`CapacityExhausted` / "persistence subsystem failed") or repeatedly.
    /// Once set, [`append`](WriteBufferPool::append) fail-fasts new writes with
    /// the recorded reason instead of silently acking into a ring that can no
    /// longer be drained — the ENOSPC "ack is a lie" hole. Reads are never
    /// fenced. The fence only clears on process restart.
    meta_fence: Arc<OnceLock<String>>,
    /// Cancels RELOCATION appends (GC rewrites) that are parked on ring space.
    ///
    /// Production runs the ring in wait-forever backpressure mode
    /// (`Engine::buffer_backpressure_timeout` = `Duration::MAX`), so an appender
    /// that finds the ring full parks until the flusher frees space — with no
    /// shutdown escape. On a pool whose allocator can no longer serve a
    /// stripe-width run, the flusher cannot free space, and the gc-runner ends up
    /// pinned inside a rewrite append: box 2026-08-10 measured **10 ms of CPU in
    /// 60 s and zero GC cycles for 10 minutes** while the writer failed 652,404
    /// allocations. `GcRunner::stop()` is a join it cannot interrupt, and the
    /// shutdown drain that would free the ring runs AFTER that join, so `stop`
    /// inherited the same wait (>50 min observed).
    ///
    /// Relocation appends are optional background work — a dropped GC rewrite is
    /// re-selected on the next lap — so they are the safe thing to cancel.
    /// FOREGROUND appends are never cancelled: `ack` means durable, and that
    /// contract cannot be weakened by shutdown.
    relocation_cancelled: AtomicBool,
}

/// A prepared LV2 append that becomes acknowledgeable once its shard's
/// durability watermark reaches `seq`. This lets frontends wait outside the
/// request worker while preserving ack-after-fdatasync semantics.
pub struct BufferAppendTicket {
    shard: Arc<BufferShard>,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    pending: Arc<PendingEntry>,
    seq: u64,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    append_started: Instant,
    durability_wait_started: Instant,
    /// Shared by every LV2 shard ticket belonging to one foreground request.
    /// The final ticket drop releases the request's outstanding-IO lease.
    foreground_io_lease: Option<Arc<ForegroundIoLease>>,
}

impl BufferAppendTicket {
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn poll_durability(&self) -> OnyxResult<bool> {
        self.shard.lv2_durability.poll(self.seq)
    }

    /// Time from the LV2 watermark advance that made this append durable until
    /// an asynchronous frontend observed it. `None` means the watermark has not
    /// advanced yet (or the entry came from recovery without a live timestamp).
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    pub(crate) fn completion_dispatch_delay_ns(&self, observed_at: Instant) -> Option<u64> {
        let advanced_at = self
            .pending
            .durability_advanced_at_ns
            .load(Ordering::Acquire);
        (advanced_at != 0 && self.poll_durability().ok() == Some(true))
            .then(|| lv2_metric_timestamp_ns(observed_at).saturating_sub(advanced_at))
    }

    pub(crate) fn arm_wakeup(&self, tx: &Sender<()>) -> OnyxResult<bool> {
        self.shard.lv2_durability.arm_channel(self.seq, tx)
    }

    pub(crate) fn attach_foreground_io_lease(&mut self, lease: Arc<ForegroundIoLease>) {
        debug_assert!(self.foreground_io_lease.is_none());
        self.foreground_io_lease = Some(lease);
    }

    pub fn wait(self) -> OnyxResult<u64> {
        self.shard.wait_for_durable(self.seq)?;
        self.finish_at(Instant::now(), false)
    }

    pub fn finish(self) -> OnyxResult<u64> {
        self.finish_at(Instant::now(), false)
    }

    pub(crate) fn finish_dispatched(self) -> OnyxResult<u64> {
        self.finish_at(Instant::now(), true)
    }

    /// [`Self::finish_dispatched`] by a durability dispatcher that woke at
    /// `woke_at`: diagnostic builds split `watermark_dispatch` there
    /// (`front_wait: dispatch_wake_ns / dispatch_service_ns`).
    pub(crate) fn finish_dispatched_woke(self, woke_at: Instant) -> OnyxResult<u64> {
        crate::diagnostic_metrics! {
            let advanced_at = self
                .pending
                .durability_advanced_at_ns
                .load(Ordering::Acquire);
            if advanced_at != 0 {
                if let Some(metrics) = self.shard.metrics.get() {
                    let woke = lv2_metric_timestamp_ns(woke_at);
                    let start = woke.max(advanced_at);
                    let finished = lv2_metric_timestamp_ns(Instant::now());
                    metrics.front_wait.record_durable_dispatch(
                        woke.saturating_sub(advanced_at),
                        finished.saturating_sub(start),
                    );
                }
            }
        }
        let _ = woke_at;
        self.finish_dispatched()
    }

    fn finish_at(self, finished_at: Instant, _dispatched: bool) -> OnyxResult<u64> {
        if !self.poll_durability()? {
            return Err(OnyxError::MetaFenced(format!(
                "buffer append seq {} completed before LV2 durability",
                self.seq
            )));
        }
        let durable_wait_ns = finished_at
            .saturating_duration_since(self.durability_wait_started)
            .as_nanos() as u64;
        if let Some(lease) = &self.foreground_io_lease {
            lease.record_buffer_append_wait_durable_ns(durable_wait_ns);
        }
        crate::diagnostic_metrics! {
            if let Some(metrics) = self.shard.metrics.get() {
                metrics.record_buffer_append_wait_durable_ns(durable_wait_ns);
                metrics.buffer_append_total_ns.fetch_add(
                    finished_at
                        .saturating_duration_since(self.append_started)
                        .as_nanos() as u64,
                    Ordering::Relaxed,
                );
                if _dispatched {
                    let advanced_at = self
                        .pending
                        .durability_advanced_at_ns
                        .load(Ordering::Acquire);
                    if advanced_at != 0 {
                        metrics.record_buffer_lv2_watermark_dispatch_ns(
                            lv2_metric_timestamp_ns(finished_at).saturating_sub(advanced_at),
                        );
                    }
                }
            }
        }
        Ok(self.seq)
    }
}

#[derive(Default)]
struct ShardThrottleState {
    /// Absolute wakeup time in ns since `WriteBufferPool::throttle_anchor`.
    last_wakeup_ns: AtomicU64,
    /// Cached physical fill for this shard in basis points (100 = 1%).
    cached_fill_basis_points: AtomicU32,
    /// Append counter that drives the cached-fill refresh cadence.
    sample_counter: AtomicU32,
}

#[derive(Default)]
struct BackendThrottleControl {
    armed: AtomicBool,
    saturation_started_ns: AtomicU64,
    recovery_started_ns: AtomicU64,
    /// Device-wide pacing clock for backend debt. Unlike physical ring
    /// pressure, this signal is shared by every shard and must produce one
    /// aggregate foreground admission stream.
    last_wakeup_ns: AtomicU64,
}

impl BackendThrottleControl {
    fn pressure_basis_points(
        &self,
        throttle: ThrottleSettings,
        worker_count: u64,
        active_workers: u64,
        queue_depth: u64,
        now_ns: u64,
    ) -> u32 {
        let workers = worker_count.max(1);
        let saturated = active_workers >= workers && queue_depth > workers;
        let now_ns = now_ns.max(1);

        if !self.armed.load(Ordering::Relaxed) {
            if !saturated {
                self.saturation_started_ns.store(0, Ordering::Relaxed);
                return 0;
            }
            let started = self.saturation_started_ns.load(Ordering::Relaxed);
            if started == 0 {
                let _ = self.saturation_started_ns.compare_exchange(
                    0,
                    now_ns,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                return 0;
            }
            if now_ns.saturating_sub(started) < BACKEND_THROTTLE_ARM_NS {
                return 0;
            }
            self.armed.store(true, Ordering::Relaxed);
            self.recovery_started_ns.store(0, Ordering::Relaxed);
        }

        if queue_depth <= workers / 2 {
            let recovery_started = self.recovery_started_ns.load(Ordering::Relaxed);
            if recovery_started == 0 {
                let _ = self.recovery_started_ns.compare_exchange(
                    0,
                    now_ns,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            } else if now_ns.saturating_sub(recovery_started) >= BACKEND_THROTTLE_RELEASE_NS {
                self.armed.store(false, Ordering::Relaxed);
                self.saturation_started_ns.store(0, Ordering::Relaxed);
                self.recovery_started_ns.store(0, Ordering::Relaxed);
                return 0;
            }
        } else {
            self.recovery_started_ns.store(0, Ordering::Relaxed);
        }

        throttle.executor_debt_basis_points(workers, active_workers, queue_depth)
    }
}

static TEST_PURGE_FAIL_VOLUMES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
static TEST_SYNC_FAIL_REMAINING: OnceLock<Mutex<u32>> = OnceLock::new();

fn test_purge_fail_volumes() -> &'static Mutex<HashSet<String>> {
    TEST_PURGE_FAIL_VOLUMES.get_or_init(|| Mutex::new(HashSet::new()))
}

fn test_sync_fail_remaining() -> &'static Mutex<u32> {
    TEST_SYNC_FAIL_REMAINING.get_or_init(|| Mutex::new(0))
}

#[doc(hidden)]
pub fn install_purge_volume_failpoint(vol_id: &str) {
    test_purge_fail_volumes()
        .lock()
        .unwrap()
        .insert(vol_id.to_string());
}

#[doc(hidden)]
pub fn clear_purge_volume_failpoint(vol_id: &str) {
    test_purge_fail_volumes().lock().unwrap().remove(vol_id);
}

#[doc(hidden)]
pub fn install_buffer_sync_failpoint(remaining_hits: u32) {
    *test_sync_fail_remaining().lock().unwrap() = remaining_hits;
}

#[doc(hidden)]
pub fn clear_buffer_sync_failpoint() {
    *test_sync_fail_remaining().lock().unwrap() = 0;
}

struct ScanResult {
    max_seq: u64,
    used_bytes: u64,
    head_offset: u64,
    tail_offset: u64,
    log_order: VecDeque<LogRecord>,
    flushed_seqs: HashSet<u64>,
    /// Seq of the newest entry that was recovered, 0 = none.
    newest_entry: u64,
    /// Entries to be written to every copy of the log, see `settle_device`.
    rewrite: Vec<Rewrite>,
    /// Where entries start that did not get to the disk as a whole.
    erase: Vec<u64>,
    damage: LogDamage,
}

impl ScanResult {
    fn empty() -> Self {
        Self {
            max_seq: 0,
            used_bytes: 0,
            head_offset: 0,
            tail_offset: 0,
            log_order: VecDeque::new(),
            flushed_seqs: HashSet::new(),
            newest_entry: 0,
            rewrite: Vec::new(),
            erase: Vec::new(),
            damage: LogDamage::default(),
        }
    }
}

/// An entry that is missing in some copy, or that nobody was told of so far.
struct Rewrite {
    disk_offset: u64,
    disk_len: u32,
    seq: u64,
    /// The copy that has it, `None` = what [`BlockBackend::read_at`] returns.
    source: Option<usize>,
    /// Its link from now on.
    link: Option<EntryLink>,
}

/// What was found wrong with entries that had been acknowledged, most of it by recovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LogDamage {
    /// Seqs of entries that were damaged in one copy of the log and came from another one.
    restored: BTreeSet<u64>,
    /// Seqs of entries that have lost their payload in every copy.
    damaged: Vec<u64>,
    /// Seqs of entries of which nothing is left, or not what tells whether the one before
    /// it is there.
    lost: Vec<u64>,
}

struct BufferShardHandle {
    shard: Arc<BufferShard>,
    sync_wake_tx: Sender<()>,
    sync_shutdown: Arc<AtomicBool>,
    sync_thread: Option<JoinHandle<()>>,
}

#[derive(Debug, Clone)]
struct StagedEntry {
    pending: Arc<PendingEntry>,
    payload: Payload,
    /// What the log stores instead of `payload` ([`PreparedAppend::stored`]).
    stored: Option<StoredPayload>,
    /// [`AppendReservation::previous`]
    previous: u64,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    staged_at: Instant,
}

mod holds;
pub(crate) use holds::WriteHold;
mod pacing;
mod pool;
mod room;
pub use room::RoomSnapshot;
pub(crate) use room::{Request, Room};
mod shard;
mod staging;
mod trims;

#[cfg(test)]
mod crash_model;
#[cfg(test)]
mod damage_tests;
#[cfg(test)]
mod tests;
