use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::buffer::flush::BufferFlusher;
use crate::buffer::pool::{BufferRuntimeLimits, ThrottleSettings, WriteBufferPool, WriteHold};
use crate::chunklet_discard::{ChunkletDiscard, FreeSpace};
use crate::chunklet_scrub::{ChunkletScrub, Lv3};
use crate::chunklet_watchdog::{ChunkletWatchdog, WatchdogConfig};
use crate::config::{IoBackend as IoBackendConfig, OnyxConfig, StorageConfig};
use crate::dedup::scanner::DedupScanner;
use crate::disk_health::DiskHealthMonitor;
use crate::error::{OnyxError, OnyxResult};
use crate::gc::defrag_runner::DefragRunner;
use crate::gc::runner::GcRunner;
use crate::gc::{HeatMap, RefBitmap};
use crate::io::block_backend::{BlockBackend, ChunkletIoScheduler};
use crate::io::device::RawDevice;
use crate::io::engine::IoEngine;
use crate::io::read_pool::ReadPool;
use crate::io::superblock::{self, HeartbeatWriter};
use crate::io::uring::IoUringSession;
use crate::lifecycle::VolumeLifecycleManager;
use crate::meta::schema::BlockmapValue;
use crate::meta::store::{MetaStore, SnapshotInfo};
use crate::metrics::{
    ChunkletLockContentionSnapshot, ChunkletRecoverySnapshot, EngineMetrics,
    EngineMetricsSnapshot, EngineStatusSnapshot,
};
use crate::space::allocator::SpaceAllocator;
use crate::types::{CompressionAlgo, Lba, VolumeConfig, VolumeId, VolumeUuid};
use crate::volume::OnyxVolume;
use crate::zone::manager::ZoneManager;

mod deletions;
mod durability;
mod lineage;

use durability::DurabilityWatermarkHandle;
use deletions::Deletions;
use lineage::LineageFreedPbaDrainHandle;

/// TTL for the per-volume usage cache. Usage is cold capacity data derived from
/// an O(live-entries) L2P scan, so it is recomputed at most once per TTL per
/// volume rather than on every request.
const USAGE_CACHE_TTL_SECS: u64 = 60;

/// Shard-count changes are administrative startup operations and may need to
/// replay a large LV2 backlog. This bounds the quiescence observation window;
/// teardown can still wait on an in-flight kernel IO that cannot be cancelled.
const SHARD_MIGRATION_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// A per-handle "alive" flag. Set to false when the volume is deleted.
/// Each OnyxVolume holds its own Arc to this flag. The engine keeps Weak
/// references so it can invalidate all outstanding handles on delete.
pub type VolumeAliveFlag = Arc<AtomicBool>;

type LiveHandleRegistry = Vec<(String, Weak<AtomicBool>)>;

/// Keeps a volume in [`OnyxEngine::restoring`].
struct RestoringVolume<'a> {
    volumes: &'a Mutex<HashSet<String>>,
    name: String,
}

impl<'a> RestoringVolume<'a> {
    fn begin(volumes: &'a Mutex<HashSet<String>>, name: &str) -> OnyxResult<Self> {
        if !volumes.lock().unwrap().insert(name.to_string()) {
            return Err(OnyxError::Config(format!("volume '{name}' is already being restored")));
        }
        Ok(Self { volumes, name: name.to_string() })
    }
}

impl Drop for RestoringVolume<'_> {
    fn drop(&mut self) {
        self.volumes.lock().unwrap().remove(&self.name);
    }
}

fn register_live_handle(handles: &mut LiveHandleRegistry, name: &str, alive: &VolumeAliveFlag) {
    handles.retain(|(_, flag)| flag.strong_count() > 0);
    handles.push((name.to_string(), Arc::downgrade(alive)));
}

fn invalidate_live_handles_in(handles: &mut LiveHandleRegistry, name: &str) {
    handles.retain(|(vol_name, weak)| {
        let Some(flag) = weak.upgrade() else {
            return false;
        };
        if vol_name == name {
            flag.store(false, Ordering::Release);
        }
        true
    });
}

/// Top-level storage engine handle (librbd-style).
///
/// Owns all shared components. Use `open_volume()` to get per-volume IO handles.
/// Thread-safe: multiple threads can call methods concurrently.
pub struct OnyxEngine {
    meta: Arc<MetaStore>,
    #[allow(dead_code)]
    io_engine: Option<Arc<IoEngine>>,
    #[allow(dead_code)]
    allocator: Option<Arc<SpaceAllocator>>,
    #[allow(dead_code)]
    buffer_pool: Option<Arc<WriteBufferPool>>,
    flusher: Mutex<Option<BufferFlusher>>,
    gc_runner: Mutex<Option<GcRunner>>,
    /// Resident defragger. Its own thread on purpose: reclaim (mandatory space
    /// safety) and defrag (an optional optimiser) shared the `gc-runner` cycle
    /// until 2026-08-10, and defrag stretching that cycle 8.6 -> 13.7 s cost
    /// 23.7 GiB of unallocatable `retired_depth` — it starved the very reclaim
    /// its own targets wait on (memory:
    /// `gc_reclaim_defrag_criticality_inversion`). Stopped BEFORE the flusher so
    /// its quarantined free blocks are back in the pools for the shutdown drain.
    defrag_runner: Mutex<Option<DefragRunner>>,
    dedup_scanner: Mutex<Option<DedupScanner>>,
    /// Phase 4d: background PD-health watchdog. `Some` only in full mode with a
    /// chunklet backend and `[chunklet].watchdog_enabled`. Probes each live PD
    /// and auto-marks unresponsive ones Failed (and optionally auto-rebuilds).
    chunklet_watchdog: Mutex<Option<ChunkletWatchdog>>,
    /// Inline-degrade fast-isolation reactor. `Some` whenever a chunklet backend
    /// is live (independent of `watchdog_enabled`), because inline-degrade
    /// correctness depends on absorbed-write suspects being isolated promptly.
    chunklet_isolation: Mutex<Option<crate::chunklet_isolation::ChunkletIsolationReactor>>,
    /// `Some` with a chunklet backend and `[chunklet].discard_unused`.
    chunklet_discard: Mutex<Option<ChunkletDiscard>>,
    /// `Some` with LV3 on a chunklet LD.
    chunklet_scrub: Option<ChunkletScrub>,
    disk_health: DiskHealthMonitor,
    heartbeat_writer: Mutex<Option<HeartbeatWriter>>,
    /// Background thread that periodically syncs metadata, then advances
    /// the buffer pool's `durable_seq` watermark so ring reclaim can safely
    /// proceed. Keeps the hot path at `WriteOptions::sync = false`.
    durability_watermark: Mutex<Option<DurabilityWatermarkHandle>>,
    /// [[no-refcount-hot-path-design]] Rc-neutral path: drains
    /// `WalOp::FreePbas` outcomes from metadb's Lineage GC into the
    /// allocator's free list. Started in full mode, `None` in
    /// meta-only mode (no allocator to feed).
    lineage_drain: Mutex<Option<LineageFreedPbaDrainHandle>>,
    deletions: Deletions,
    #[allow(dead_code)]
    read_pool: Option<Arc<ReadPool>>,
    zone_manager: Option<Arc<ZoneManager>>,
    /// Live volume handles: (vol_name, alive_flag).
    /// delete_volume sets all matching flags to false.
    /// Entries with dropped handles are cleaned up lazily on subsequent
    /// open_volume/delete_volume calls.
    live_handles: Mutex<LiveHandleRegistry>,
    /// Volumes that a restore is working on; they cannot be opened.
    restoring: Mutex<HashSet<String>>,
    lifecycle: Arc<VolumeLifecycleManager>,
    metrics: Arc<EngineMetrics>,
    /// Cold-data cache of per-volume capacity usage, keyed by volume name.
    /// Recomputed lazily on read when older than [`USAGE_CACHE_TTL_SECS`].
    usage_cache: dashmap::DashMap<String, crate::meta::store::VolumeUsage>,
    /// Adaptive reclaim heat map (observe-only, Stage A). Shared with the GC
    /// runner (writer) and read by the status path. `None` in standby /
    /// meta-only mode or when the heat refresh is disabled.
    heat: Option<HeatMap>,
    generation_clock: AtomicU64,
    /// Concrete LV3 chunklet backend (full mode + chunklet backend only), the
    /// same `Arc` the IoEngine / ReadPool use. Held so an online `extend_ld` on
    /// LV3 can `swap_ld` a re-opened, larger handle into the shared cell. `None`
    /// on the RawDevice path or in meta-only mode. The meta LD's equivalent
    /// lives inside `MetaStore` (it self-contains its grow via `grow_meta_capacity`).
    lv3_ck_backend: Option<Arc<crate::io::block_backend::ChunkletBackend>>,
    /// Shared work-conserving write admission for the three chunklet LD roles.
    /// `None` preserves the legacy unconstrained caller fan-out.
    chunklet_io_scheduler: Option<Arc<ChunkletIoScheduler>>,
    config: OnyxConfig,
    shutdown_done: Mutex<bool>,
    /// Set when `shutdown()` could not drain the LV2 ring. `shutdown()` is
    /// idempotent, so the reason is remembered here and re-reported on every
    /// later call — a second `shutdown()` must not turn a dirty stop into a
    /// clean one.
    shutdown_incomplete: Mutex<Option<String>>,
}

impl OnyxEngine {
    fn buffer_backpressure_timeout() -> std::time::Duration {
        std::time::Duration::MAX
    }

    /// Auto-detect maximum buffer payload memory: 20% of system memory, capped at 8 GiB.
    fn auto_detect_max_payload_memory() -> u64 {
        let sys_mem = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("MemTotal:"))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|kb| kb.parse::<u64>().ok())
                    .map(|kb| kb * 1024) // kB → bytes
            })
            .unwrap_or(8 * 1024 * 1024 * 1024); // fallback 8 GiB
        let twenty_pct = sys_mem / 5;
        let cap = 8u64 * 1024 * 1024 * 1024; // 8 GiB
        let limit = twenty_pct.min(cap);
        tracing::info!(
            system_memory_mb = sys_mem / (1024 * 1024),
            buffer_memory_limit_mb = limit / (1024 * 1024),
            "buffer payload memory limit (20% of system memory, max 8 GiB)"
        );
        limit
    }

    fn current_time_nanos() -> u64 {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        u64::try_from(nanos).unwrap_or(u64::MAX)
    }

    fn build_read_pool(
        config: &OnyxConfig,
        lv3: &Arc<dyn crate::io::block_backend::BlockBackend>,
        metrics: Arc<EngineMetrics>,
    ) -> OnyxResult<Option<Arc<ReadPool>>> {
        let workers = config.storage.read_pool_workers;
        if workers == 0 {
            tracing::info!("read pool disabled (read_pool_workers=0) — LV3 reads run inline");
            return Ok(None);
        }
        // Chunklet: workers share the one LD backend (chunklet owns the cross-PD
        // io_uring); no per-worker fd.
        if config.chunklet.enabled {
            let pool = ReadPool::start_backend(
                workers,
                lv3.clone(),
                crate::types::RESERVED_BLOCKS,
                config.storage.block_size,
                config.storage.use_hugepages,
                metrics,
            )?;
            return Ok(Some(Arc::new(pool)));
        }
        // RawDevice: each worker opens its own fd + io_uring from the device
        // path, so the template handle is only needed for path + base_offset.
        let data_path = config.storage.data_device.as_ref().ok_or_else(|| {
            OnyxError::Config("storage.data_device is required to build the read pool".into())
        })?;
        let device = RawDevice::open(data_path)?;
        let pool = ReadPool::start(
            workers,
            config.storage.uring_sq_entries,
            &device,
            crate::types::RESERVED_BLOCKS,
            config.storage.block_size,
            config.storage.use_hugepages,
            metrics,
        )?;
        drop(device);
        Ok(Some(Arc::new(pool)))
    }

    fn build_heartbeat_writer(
        device: Arc<dyn crate::io::block_backend::BlockBackend>,
        node_id: u64,
        interval: std::time::Duration,
        storage: &StorageConfig,
    ) -> OnyxResult<HeartbeatWriter> {
        // io_uring heartbeat only when the device exposes a fd; a chunklet LD
        // (uring_target == None) falls back to the syscall write+flush path.
        match storage.io_backend {
            IoBackendConfig::Uring if device.uring_target().is_some() => {
                let session = Arc::new(IoUringSession::new(8)?);
                Ok(HeartbeatWriter::start_uring(
                    device, node_id, interval, session,
                ))
            }
            _ => Ok(HeartbeatWriter::start(device, node_id, interval)),
        }
    }

    fn build_io_engine(
        device: Arc<dyn crate::io::block_backend::BlockBackend>,
        storage: &StorageConfig,
        metrics: Arc<EngineMetrics>,
    ) -> OnyxResult<Arc<IoEngine>> {
        use crate::io::engine::IoBackend;
        // A chunklet backend exposes no single fd — it owns io_uring internally,
        // so we always drive it via the Syscall submission mode regardless of
        // storage.io_backend.
        if device.uring_target().is_none() {
            // Aggregation limits are process-wide statics read by the batcher's
            // aggregate loop; set them before the engine (and its batcher
            // threads) start.
            crate::io::engine::set_lv3_batch_tuning(
                storage.lv3_batch_coalesce_us,
                storage.lv3_batch_target_bytes,
                storage.lv3_batch_executors,
                storage.lv3_batch_idle_dispatch,
                storage.lv3_batch_min_dispatch_bytes,
            );
            return Ok(Arc::new(
                IoEngine::new_chunklet(device, storage.use_hugepages, metrics)
                    .with_full_stripe_writes(storage.raid_full_stripe_writes)
                    .with_stripe_lifetime_affinity(storage.stripe_group_lifetime_affinity),
            ));
        }
        match storage.io_backend {
            IoBackendConfig::Syscall => Ok(Arc::new(IoEngine::new_block(
                device,
                storage.use_hugepages,
                metrics,
                IoBackend::Syscall,
            ))),
            IoBackendConfig::Uring => {
                let session = Arc::new(IoUringSession::new(storage.uring_sq_entries)?);
                tracing::info!(
                    sq_entries = storage.uring_sq_entries,
                    "LV3 IoEngine using io_uring backend"
                );
                Ok(Arc::new(
                    IoEngine::new_block(
                        device,
                        storage.use_hugepages,
                        metrics,
                        IoBackend::Uring(session),
                    )
                    .with_per_shard_write_sessions(storage.lv3_per_shard_write_rings),
                ))
            }
        }
    }

    /// Open the chunklet RAID Pool ONCE per engine startup when
    /// `[chunklet].enabled`. Both LV3 and LV2 derive their LDs from this single
    /// pool (a second in-process `Pool::open` over the same PDs would be a
    /// distinct in-memory pool — two writers to one superblock). Returns `None`
    /// in the non-chunklet deployment so callers keep the `RawDevice` paths.
    fn acquire_chunklet_pool(config: &OnyxConfig) -> OnyxResult<Option<Arc<onyx_chunklet::Pool>>> {
        if config.chunklet.enabled {
            Ok(Some(crate::chunklet_pool::open_pool(&config.chunklet)?))
        } else {
            Ok(None)
        }
    }

    /// Tell the disks what is not in use, see [`crate::chunklet_discard`].
    fn start_discard(
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        config: &OnyxConfig,
        free_space: FreeSpace,
    ) -> Option<ChunkletDiscard> {
        let pool = chunklet_pool.clone().filter(|_| config.chunklet.discard_unused)?;
        let free_space = config.chunklet.discard_free_space.then_some(free_space);
        Some(ChunkletDiscard::start(pool, free_space))
    }

    fn start_scrub_of_lv3(
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        config: &OnyxConfig,
        lv3: impl FnOnce(&Arc<onyx_chunklet::Pool>, onyx_chunklet::LdId) -> Lv3,
    ) -> OnyxResult<Option<ChunkletScrub>> {
        let Some(pool) = chunklet_pool.as_ref().filter(|_| config.chunklet.enabled) else {
            return Ok(None);
        };
        let ld_id = config.chunklet.lv3_ld_id.as_deref().unwrap_or_default();
        let lv3 = lv3(pool, onyx_chunklet::ops::parse_ld_id(ld_id)?);
        let meta_ld = match config.meta.backend {
            crate::config::MetaBackendKind::Chunklet => config.chunklet.meta_ld_id.as_deref(),
            _ => None,
        };
        let meta_ld = meta_ld.map(onyx_chunklet::ops::parse_ld_id).transpose()?;
        let lap = std::time::Duration::from_secs_f64(config.chunklet.scrub_lap_days * 86400.0);
        Ok(Some(ChunkletScrub::start(lv3, meta_ld, lap)))
    }

    /// Check all of an LD now, as a job whose id this returns.
    pub fn start_scrub(&self, ld: &str) -> OnyxResult<u64> {
        let ld_id = onyx_chunklet::ops::parse_ld_id(ld)?;
        if let Some(scrub) = &self.chunklet_scrub {
            if let Some(job) = scrub.scrub_now(ld_id)? {
                return Ok(job);
            }
        }
        match self.chunklet_pool() {
            Some(pool) => crate::chunklet_ops::start_scrub(&pool, ld),
            None => Err(OnyxError::Config("chunklet backend not enabled".into())),
        }
    }

    /// Where on the disks a block of a volume is (`chunklet find-block`), for tests that damage it
    /// there. Out of date as soon as the block is written again or a disk is replaced.
    pub fn find_block(&self, volume: &str, lba: u64) -> OnyxResult<serde_json::Value> {
        let scrub = self.chunklet_scrub.as_ref();
        scrub.ok_or_else(|| OnyxError::Config("LV3 is not on chunklet".into()))?.find_block(volume, lba)
    }

    /// The same for 4 KiB at `offset` of an LD. `in_use` for pages of the metadata.
    pub fn find_in_ld(&self, ld: &str, offset: u64) -> OnyxResult<serde_json::Value> {
        let ld_id = onyx_chunklet::ops::parse_ld_id(ld)?;
        let pool = self.chunklet_pool();
        let pool = pool.ok_or_else(|| OnyxError::Config("chunklet backend not enabled".into()))?;
        let blocks = crate::chunklet_scrub::find_on_disks(&pool, ld_id, offset, 1)?;
        let scrub = self.chunklet_scrub.as_ref();
        let in_use = scrub.and_then(|scrub| scrub.is_meta_page_in_use(ld_id, offset));
        Ok(serde_json::json!({ "blocks": blocks, "in_use": in_use }))
    }

    /// Start the Phase-4d PD-health watchdog when a chunklet pool is live and
    /// `[chunklet].watchdog_enabled`. `None` otherwise (RawDevice path,
    /// meta-only mode, or watchdog off). Shared by `open` and
    /// `upgrade_from_meta_only`.
    fn build_chunklet_watchdog(
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        config: &OnyxConfig,
        metrics: &Arc<EngineMetrics>,
    ) -> Option<ChunkletWatchdog> {
        if let Some(pool) = chunklet_pool {
            // What a rebuild makes room for. The engine's own background IO is not in it.
            let metrics = metrics.clone();
            pool.set_user_io_count(move || {
                let ops = [&metrics.volume_read_ops, &metrics.volume_write_ops];
                ops.iter().map(|ops| ops.load(Ordering::Relaxed)).sum()
            });
        }
        if !config.chunklet.watchdog_enabled {
            return None;
        }
        let pool = chunklet_pool.as_ref()?.clone();
        Some(ChunkletWatchdog::start(
            pool,
            WatchdogConfig {
                interval: std::time::Duration::from_secs(
                    config.chunklet.watchdog_interval_secs.max(1),
                ),
                fail_threshold: config.chunklet.watchdog_fail_threshold.max(1),
                auto_failover: config.chunklet.auto_failover,
                auto_reintegrate: config.chunklet.auto_reintegrate,
                auto_rebalance: config.chunklet.auto_rebalance,
                rebalance_target_skew_pct: config.chunklet.rebalance_target_skew_pct,
                device_glob: config.chunklet.device_glob.clone(),
            },
        ))
    }

    /// Start the inline-degrade fast-isolation reactor whenever a chunklet pool
    /// is live. Unlike the watchdog this is NOT gated on `watchdog_enabled`:
    /// chunklet's RAID writes now ride through a member EIO on surviving
    /// redundancy, and that ride-through is only safe if the failed member is
    /// isolated promptly (epoch bump → degraded reopen). The reactor is the
    /// consumer of `Pool::suspect_events` that performs that isolation.
    /// `None` on the RawDevice / meta-only path (no pool to react to).
    fn build_chunklet_isolation(
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        config: &OnyxConfig,
    ) -> Option<crate::chunklet_isolation::ChunkletIsolationReactor> {
        let pool = chunklet_pool.as_ref()?.clone();
        Some(crate::chunklet_isolation::ChunkletIsolationReactor::start(
            pool,
            config.chunklet.auto_failover,
        ))
    }

    /// `meta.backend = "chunklet"` requires the chunklet pool to exist.
    fn validate_meta_backend(config: &OnyxConfig) -> OnyxResult<()> {
        if config.meta.backend == crate::config::MetaBackendKind::Chunklet
            && !config.chunklet.enabled
        {
            return Err(OnyxError::Config(
                "meta.backend = \"chunklet\" requires [chunklet].enabled = true".into(),
            ));
        }
        Ok(())
    }

    /// Publish `flush.stripe_run_max_stripes` (design D1) and make the slab arena
    /// able to serve the bundles it implies.
    ///
    /// A bundle buffer is `stripe_blocks * max_stripes` blocks, which is past the
    /// arena's default largest class (64 blocks = 256 KiB) as soon as the cap is
    /// more than ~10 stripes. Without the raise every bundle would fall back to the
    /// heap and bump `mem_arena.overflow` — i.e. D1 would silently re-pay the
    /// per-buffer cost the arena was landed to remove (41.03 -> 0.67 µs/buffer), and
    /// the A/B would measure the two changes fighting each other.
    fn apply_stripe_run_tuning(config: &OnyxConfig, stripe_blocks: u32) {
        let cap = crate::buffer::flush::set_stripe_run_max_stripes(
            config.flush.stripe_run_max_stripes,
        );
        if cap > 1 && stripe_blocks > 1 {
            crate::mem::raise_arena_max_class_blocks(stripe_blocks.saturating_mul(cap));
        }
    }

    /// Publish `[mem]` to the process-wide knobs `crate::mem` reads.
    ///
    /// Same shape as `io::engine::set_lv3_batch_tuning`: the arenas are created
    /// later, inside each writer thread, so this only has to run before the
    /// flusher starts. `0` on a numeric field keeps the compiled default.
    fn apply_mem_tuning(config: &OnyxConfig) {
        crate::mem::set_mem_tuning(
            config.mem.arena_enabled,
            config.mem.arena_max_bytes_per_lane,
            config.mem.arena_max_class_blocks,
            config.mem.arena_hugepage,
        );
    }

    /// Publish `[meta] page_pool_*` to metadb's process-wide `Page` buffer
    /// pool. Safe at any point: the pool only decides where the NEXT page
    /// buffer comes from and goes to.
    fn apply_metadb_page_pool(config: &OnyxConfig) {
        onyx_metadb::set_page_pool_max_free_bytes(Self::page_pool_cap_bytes(&config.meta));
        onyx_metadb::set_page_pool_enabled(config.meta.page_pool_enabled);
    }

    /// The pool's global-stack cap: the configured value, else an eighth of
    /// metadb's page cache budget with a 1 GiB floor. The pool has to cover
    /// the page-lifecycle swing between a checkpoint's seal and the release of
    /// the versions it replaces, and that swing grows with the dirty set the
    /// cache budget admits. Box 2026-09-29 under ring pressure: peak
    /// 853,728 free pages (3.26 GiB) on a 32 GiB cache, where a 1 GiB cap
    /// missed 8.7 % and overflowed 9.3k pages/s at the same time.
    fn page_pool_cap_bytes(meta: &crate::config::MetaConfig) -> usize {
        const FLOOR: usize = 1 << 30;
        if meta.page_pool_max_free_bytes > 0 {
            return usize::try_from(meta.page_pool_max_free_bytes).unwrap_or(usize::MAX);
        }
        (meta.block_cache_bytes() / 8).max(FLOOR)
    }

    fn configured_chunklet_io_scheduler(
        config: &OnyxConfig,
    ) -> OnyxResult<Option<Arc<ChunkletIoScheduler>>> {
        let chunklet = &config.chunklet;
        chunklet.validate_write_scheduler()?;
        let shares = [
            chunklet.write_foreground_active,
            chunklet.write_lv3_active,
            chunklet.write_meta_active,
        ];
        if chunklet.write_max_active == 0 {
            return Ok(None);
        }
        Ok(Some(Arc::new(ChunkletIoScheduler::new(
            chunklet.write_max_active,
            shares,
        )?)))
    }

    fn chunklet_role_backend(
        pool: &Arc<onyx_chunklet::Pool>,
        config: &OnyxConfig,
        role: crate::chunklet_pool::LdRoleSel,
        scheduler: &Option<Arc<ChunkletIoScheduler>>,
    ) -> OnyxResult<Arc<crate::io::block_backend::ChunkletBackend>> {
        match scheduler {
            Some(scheduler) => crate::chunklet_pool::scheduled_role_backend_from_pool(
                pool,
                &config.chunklet,
                role,
                scheduler,
            ),
            None => crate::chunklet_pool::role_backend_from_pool(pool, &config.chunklet, role),
        }
    }

    /// Open the metadb store on whichever backend `meta.backend` selects. The
    /// chunklet path resolves the meta-role LD from the shared `chunklet_pool`
    /// (so the pool is opened exactly once for meta + LV3 + LV2) and keeps that
    /// pool alive inside the backend.
    fn acquire_meta_store(
        config: &OnyxConfig,
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        scheduler: &Option<Arc<ChunkletIoScheduler>>,
    ) -> OnyxResult<MetaStore> {
        match config.meta.backend {
            crate::config::MetaBackendKind::Chunklet => {
                let pool = chunklet_pool.as_ref().ok_or_else(|| {
                    OnyxError::Config("meta.backend=chunklet but pool not opened (internal)".into())
                })?;
                // Concrete `Arc<ChunkletBackend>` (not upcast): `MetaStore` keeps
                // it in its grow handle so an online meta-LD `extend_ld` can
                // `swap_ld` it in place.
                let meta_backend = Self::chunklet_role_backend(
                    pool,
                    config,
                    crate::chunklet_pool::LdRoleSel::Meta,
                    scheduler,
                )?;
                tracing::info!(
                    capacity_bytes = meta_backend.size(),
                    "metadb on chunklet meta RAID LD"
                );
                MetaStore::open_on_meta_ld(&config.meta, meta_backend, pool.clone())
            }
            crate::config::MetaBackendKind::File => MetaStore::open(&config.meta),
        }
    }

    /// Acquire the LV3 device backend for both full-mode startup paths. With
    /// `[chunklet].enabled`, this resolves the LV3 LD from the shared pool (the
    /// returned `ChunkletBackend` keeps the Pool alive); otherwise it opens the
    /// single `storage.data_device` as a `RawDevice`. Either way the result is a
    /// `BlockBackend` the rest of startup treats uniformly.
    /// Returns the LV3 device backend plus, on the chunklet path, the concrete
    /// `Arc<ChunkletBackend>` (a clone of the same instance the IoEngine/ReadPool
    /// use) so an online `extend_ld` can `swap_ld` it. `None` concrete on the
    /// RawDevice path.
    fn acquire_lv3_device(
        config: &OnyxConfig,
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        scheduler: &Option<Arc<ChunkletIoScheduler>>,
    ) -> OnyxResult<(
        Arc<dyn crate::io::block_backend::BlockBackend>,
        Option<Arc<crate::io::block_backend::ChunkletBackend>>,
    )> {
        if config.chunklet.enabled {
            let pool = chunklet_pool.as_ref().ok_or_else(|| {
                OnyxError::Config("chunklet.enabled but pool not opened (internal)".into())
            })?;
            let backend = Self::chunklet_role_backend(
                pool,
                config,
                crate::chunklet_pool::LdRoleSel::Lv3,
                scheduler,
            )?;
            let device: Arc<dyn crate::io::block_backend::BlockBackend> = backend.clone();
            tracing::info!(capacity_bytes = device.size(), "LV3 on chunklet RAID LD");
            Ok((device, Some(backend)))
        } else {
            let data_path = config.storage.data_device.as_ref().ok_or_else(|| {
                OnyxError::Config("storage.data_device is required for full mode".into())
            })?;
            Ok((Arc::new(RawDevice::open(data_path)?), None))
        }
    }

    fn seed_generation_clock(meta: &MetaStore) -> OnyxResult<u64> {
        let max_existing = meta
            .list_volumes()?
            .into_iter()
            .map(|vol| vol.created_at)
            .max()
            .unwrap_or(0);
        Ok(Self::current_time_nanos().max(max_existing))
    }

    fn next_volume_generation(&self) -> u64 {
        let mut candidate = Self::current_time_nanos();
        loop {
            let observed = self.generation_clock.load(Ordering::Relaxed);
            if candidate <= observed {
                candidate = observed.saturating_add(1);
            }
            match self.generation_clock.compare_exchange(
                observed,
                candidate,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return candidate,
                Err(new_observed) => {
                    if candidate <= new_observed {
                        candidate = new_observed.saturating_add(1);
                    }
                }
            }
        }
    }

    /// Open buffer pool, handling shard count migration at startup if needed.
    fn open_buffer_pool(
        config: &OnyxConfig,
        chunklet_pool: &Option<Arc<onyx_chunklet::Pool>>,
        scheduler: &Option<Arc<ChunkletIoScheduler>>,
        meta: &Arc<MetaStore>,
        lifecycle: &Arc<VolumeLifecycleManager>,
        allocator: &Arc<SpaceAllocator>,
        io_engine: &Arc<IoEngine>,
        metrics: &Arc<EngineMetrics>,
    ) -> OnyxResult<Arc<WriteBufferPool>> {
        let max_payload_memory = if config.buffer.max_memory_mb > 0 {
            config.buffer.max_memory_mb as u64 * 1024 * 1024
        } else {
            Self::auto_detect_max_payload_memory()
        };
        let buffer_runtime_limits = BufferRuntimeLimits::from_config(
            max_payload_memory,
            config.buffer.staging_queue_entries,
            config.buffer.sync_batch_max_entries,
            config.buffer.sync_batch_max_bytes_mb as usize * 1024 * 1024,
            config.buffer.lv2_prepared_queue_depth_per_lane,
            config.buffer.lv2_sync_pipeline_depth,
            config.buffer.lv2_commit_timeout_pct,
        )
        .with_throttle(ThrottleSettings {
            min_pct: config.buffer.throttle_min_pct,
            max_pct: config.buffer.throttle_max_pct,
            scale_us: config.buffer.throttle_scale_us,
            cap_us: config.buffer.throttle_cap_us,
        })
        .with_backend_debt_throttle(config.buffer.throttle_backend_debt)
        .with_prewait_ring_space(config.buffer.prewait_ring_space_outside_order)
        .with_stage_reorder(config.buffer.stage_reorder_enabled)
        .with_write_lanes(config.buffer.lv2_write_lanes)
        .with_checkpoint_epoch_interval(config.buffer.lv2_checkpoint_epoch_interval)
        .with_compress_log(config.buffer.compress_log)
        .with_pace_log_space(config.buffer.pace_log_space);

        // Resolve the LV2 backend + whether onyx drives its own device-level
        // io_uring. A chunklet LD owns its cross-PD io_uring internally, so the
        // sync thread takes the write_many_at + flush path (uring_entries=None);
        // a `RawDevice` keeps the existing io_uring hot path.
        let (device, buffer_uring_entries): (
            Arc<dyn crate::io::block_backend::BlockBackend>,
            Option<u32>,
        ) = if config.chunklet.enabled {
            // LV2 = a chunklet RAID10 LD from the shared pool. It is a fresh
            // fixed-size region, so there is no RawDevice-style shard-count
            // migration probe (a dirty shard-count change surfaces as a
            // buffer-open error — online LV2 reshape is a Phase-4 concern).
            let pool = chunklet_pool.as_ref().ok_or_else(|| {
                OnyxError::Config("chunklet.enabled but pool not opened (internal)".into())
            })?;
            let backend: Arc<dyn crate::io::block_backend::BlockBackend> =
                Self::chunklet_role_backend(
                    pool,
                    config,
                    crate::chunklet_pool::LdRoleSel::Lv2,
                    scheduler,
                )?;
            tracing::info!(capacity_bytes = backend.size(), "LV2 on chunklet RAID LD");
            (backend, None)
        } else {
            let buf_path = config.buffer.device.as_ref().ok_or_else(|| {
                OnyxError::Config("buffer.device is required for full mode".into())
            })?;

            // Detect shard count change and migrate if needed
            let probe_dev = RawDevice::open(buf_path)?;
            let disk_shards = WriteBufferPool::read_disk_shard_count(&probe_dev)?;
            drop(probe_dev);

            if let Some(old_count) = disk_shards {
                if old_count != config.buffer.shards {
                    tracing::info!(
                        old_shards = old_count,
                        new_shards = config.buffer.shards,
                        "shard count changed — attempting online migration"
                    );
                    // Try direct open (auto-reinit if buffer already clean)
                    let try_dev = RawDevice::open(buf_path)?;
                    let direct = WriteBufferPool::open_with_options(
                        try_dev,
                        std::time::Duration::from_micros(config.buffer.group_commit_wait_us),
                        config.buffer.shards,
                        config.engine.zone_size_blocks,
                        Self::buffer_backpressure_timeout(),
                    );
                    match direct {
                        Ok(pool) => drop(pool), // clean, will reopen below
                        Err(direct_error) => {
                            // Drain unflushed entries with old shard layout
                            tracing::info!(
                                old_shards = old_count,
                                "opening buffer with old shard count to drain"
                            );
                            let old_dev = RawDevice::open(buf_path)?;
                            let old_pool = Arc::new(WriteBufferPool::open_with_options(
                                old_dev,
                                std::time::Duration::from_micros(
                                    config.buffer.group_commit_wait_us,
                                ),
                                old_count,
                                config.engine.zone_size_blocks,
                                Self::buffer_backpressure_timeout(),
                            )?);
                            old_pool.attach_metrics(metrics.clone());
                            let durable_manifest_seq = meta.durable_buffer_applied_watermark();
                            old_pool.ensure_next_seq_above(durable_manifest_seq)?;
                            old_pool.settle_recovery(durable_manifest_seq)?;
                            let old_pending = old_pool.pending_count();
                            // All of it may have been applied before a crash (or, in a
                            // legacy v2 layout, the probe cannot tell that it is empty).
                            let empty = old_pending == 0 && old_pool.physical_is_empty();
                            if old_pending == 0 && !empty {
                                return Err(OnyxError::Config(format!(
                                    "buffer shard migration refused destructive reinitialization: \
                                     new-layout probe failed ({direct_error}), but the old layout \
                                     recovered no pending entries"
                                )));
                            }
                            if old_pending > 0 {
                                tracing::info!(
                                    count = old_pending,
                                    "draining unflushed entries before shard migration"
                                );
                            } else {
                                tracing::info!(
                                    durable_manifest_seq,
                                    "migrating an empty buffer under the MetaDB sequence floor"
                                );
                            }
                            let mut temp_flusher = BufferFlusher::start_with_metrics(
                                old_pool.clone(),
                                meta.clone(),
                                lifecycle.clone(),
                                allocator.clone(),
                                io_engine.clone(),
                                // Drain-and-stop helper: no read pool
                                // available here, drop verify (the flusher
                                // is short-lived and writes through the
                                // existing trust-hash path).
                                None,
                                &config.flush,
                                &config.dedup,
                                metrics.clone(),
                            );
                            let drain = temp_flusher
                                .drain_with_timeout(&old_pool, SHARD_MIGRATION_DRAIN_TIMEOUT);
                            if !drain.drained_clean() {
                                return Err(OnyxError::Config(format!(
                                    "buffer shard migration did not drain within {} ms: \
                                     pending_start={} pending_exit={}",
                                    drain.elapsed.as_millis(),
                                    drain.pending_at_start,
                                    drain.pending_at_exit
                                )));
                            }

                            // The temporary pool has no durability-watermark
                            // thread. Complete the LV2 -> MetaDB handoff here
                            // before advertising its old layout as empty.
                            let applied_frontier =
                                durability::cover_applied_writes(&meta, io_engine, &old_pool)?;
                            let durable_frontier = meta.sync_durable()?;
                            if durable_frontier < applied_frontier {
                                return Err(OnyxError::Config(format!(
                                    "buffer shard migration checkpoint regressed: \
                                     applied_frontier={applied_frontier} \
                                     durable_frontier={durable_frontier}"
                                )));
                            }
                            old_pool
                                .durable_seq_handle()
                                .fetch_max(durable_frontier, Ordering::Release);
                            old_pool.release_below(durable_frontier)?;
                            if !old_pool.physical_is_empty() {
                                return Err(OnyxError::Config(format!(
                                    "buffer shard migration retained physical ring entries \
                                     after durable checkpoint {durable_frontier}"
                                )));
                            }
                            old_pool.persist_checkpoints()?;
                            tracing::info!(
                                applied_frontier,
                                durable_frontier,
                                "buffer shard migration persisted a durable empty old layout"
                            );
                            drop(temp_flusher);
                            drop(old_pool);

                            // Explicitly replace the drained layout instead of
                            // asking the next open to infer cleanliness from
                            // stale entry headers. Legacy v2 has no checkpoint
                            // pages, so inference can never distinguish its
                            // reclaimed records from live pending entries.
                            let reinit_dev = RawDevice::open(buf_path)?;
                            WriteBufferPool::reinitialize_empty_layout(
                                &reinit_dev,
                                config.buffer.shards,
                                durable_frontier,
                            )?;
                            drop(reinit_dev);
                            tracing::info!(
                                new_shards = config.buffer.shards,
                                "buffer drained — reinitializing with new shard layout"
                            );
                        }
                    }
                }
            }

            // Open buffer pool (auto-reinit if drained above, or normal open)
            let buf_dev = RawDevice::open(buf_path)?;
            let uring = match config.storage.io_backend {
                IoBackendConfig::Uring => Some(config.storage.uring_sq_entries),
                IoBackendConfig::Syscall => None,
            };
            (Arc::new(buf_dev), uring)
        };

        let pool = Arc::new(WriteBufferPool::open_with_options_full_and_limits(
            device,
            std::time::Duration::from_micros(config.buffer.group_commit_wait_us),
            config.buffer.shards,
            config.engine.zone_size_blocks,
            Self::buffer_backpressure_timeout(),
            max_payload_memory,
            buffer_uring_entries,
            buffer_runtime_limits,
        )?);
        let durable_manifest_seq = meta.durable_buffer_applied_watermark();
        if pool.ensure_next_seq_above(durable_manifest_seq)? {
            tracing::warn!(
                durable_manifest_seq,
                "raised LV2 sequence floor from durable metadb manifest"
            );
        }
        pool.settle_recovery(durable_manifest_seq)?;
        pool.attach_metrics(metrics.clone());
        let mappings = meta.clone();
        let is_mapped = move |vol_id: &str, start: Lba, blocks: u32| {
            let lbas: Vec<Lba> = (0..u64::from(blocks)).map(|i| Lba(start.0 + i)).collect();
            let has_blocks = |m: &Option<BlockmapValue>| m.is_some_and(|m| !m.is_zero());
            let mapped = mappings.multi_get_mappings_str(vol_id, &lbas);
            mapped.is_ok_and(|mapped| mapped.iter().all(has_blocks))
        };
        let wait = std::time::Duration::from_secs(config.buffer.no_space_wait_secs);
        pool.limit_to_room(allocator.clone(), is_mapped, wait);

        // --- Fast recovery: zero per-block IO ---
        // Pending entries are already in pending_entries + lba_index + ready_tx
        // after open(). The flusher will pick them up automatically and handles:
        //   - Same-LBA dedup via coalescer
        //   - vol_created_at generation checks (discards stale entries)
        //   - Idempotent re-flush of already-committed blocks
        // No per-block LV3 reads, no payload clones, no re-append — instant startup.
        let unflushed_count = pool.pending_count();
        if unflushed_count > 0 {
            tracing::info!(
                count = unflushed_count,
                "pending buffer entries will be flushed in background"
            );
        }

        Ok(pool)
    }

    fn invalidate_live_handles(&self, name: &str) {
        let mut handles = self.live_handles.lock().unwrap();
        invalidate_live_handles_in(&mut handles, name);
    }

    #[cfg(target_os = "linux")]
    fn validate_data_buffer_devices_disjoint(config: &OnyxConfig) -> OnyxResult<()> {
        // With chunklet, LV3 is a RAID LD (not storage.data_device) carved from
        // the chunklet pool; LV2 still lives on buffer.device. The data/buffer
        // single-device disjointness check does not apply.
        if config.chunklet.enabled {
            return Ok(());
        }
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        use std::path::{Path, PathBuf};

        #[derive(Debug)]
        struct BlockIdentity {
            dev: (u64, u64),
            sysfs: PathBuf,
        }

        fn linux_major(dev: u64) -> u64 {
            ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff)
        }

        fn linux_minor(dev: u64) -> u64 {
            (dev & 0xff) | ((dev >> 12) & !0xff)
        }

        fn block_identity(path: &Path) -> OnyxResult<Option<BlockIdentity>> {
            let meta = std::fs::metadata(path).map_err(|e| OnyxError::Device {
                path: path.to_path_buf(),
                reason: e.to_string(),
            })?;
            if !meta.file_type().is_block_device() {
                return Ok(None);
            }
            let major = linux_major(meta.rdev());
            let minor = linux_minor(meta.rdev());
            Ok(Some(BlockIdentity {
                dev: (major, minor),
                sysfs: PathBuf::from(format!("/sys/dev/block/{major}:{minor}")),
            }))
        }

        fn read_sysfs_dev(path: &Path) -> Option<(u64, u64)> {
            let text = std::fs::read_to_string(path.join("dev")).ok()?;
            let (major, minor) = text.trim().split_once(':')?;
            Some((major.parse().ok()?, minor.parse().ok()?))
        }

        fn collect_related(
            sysfs: &Path,
            dir_name: &str,
            out: &mut HashSet<(u64, u64)>,
        ) -> OnyxResult<()> {
            let dir = sysfs.join(dir_name);
            let Ok(entries) = std::fs::read_dir(&dir) else {
                return Ok(());
            };
            for entry in entries {
                let entry = entry.map_err(|e| OnyxError::Config(e.to_string()))?;
                let target = std::fs::canonicalize(entry.path()).unwrap_or_else(|_| entry.path());
                if let Some(dev) = read_sysfs_dev(&target) {
                    if out.insert(dev) {
                        collect_related(&target, "slaves", out)?;
                        collect_related(&target, "holders", out)?;
                    }
                }
            }
            Ok(())
        }

        let Some(data_path) = config.storage.data_device.as_ref() else {
            return Ok(());
        };
        let Some(buffer_path) = config.buffer.device.as_ref() else {
            return Ok(());
        };
        let Some(data) = block_identity(data_path)? else {
            return Ok(());
        };
        let Some(buffer) = block_identity(buffer_path)? else {
            return Ok(());
        };

        if data.dev == buffer.dev {
            return Err(OnyxError::Config(format!(
                "storage.data_device ({}) and buffer.device ({}) resolve to the same block device",
                data_path.display(),
                buffer_path.display()
            )));
        }

        let mut data_related = HashSet::new();
        collect_related(&data.sysfs, "slaves", &mut data_related)?;
        collect_related(&data.sysfs, "holders", &mut data_related)?;

        let mut buffer_related = HashSet::new();
        collect_related(&buffer.sysfs, "slaves", &mut buffer_related)?;
        collect_related(&buffer.sysfs, "holders", &mut buffer_related)?;

        if buffer_related.contains(&data.dev) || data_related.contains(&buffer.dev) {
            return Err(OnyxError::Config(format!(
                "storage.data_device ({}) overlaps buffer.device ({}) through block-device holder/slave topology; LV2 and LV3 must not share physical devices",
                data_path.display(),
                buffer_path.display()
            )));
        }

        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    fn validate_data_buffer_devices_disjoint(_config: &OnyxConfig) -> OnyxResult<()> {
        Ok(())
    }

    /// Reject configs that enable dedup with no LV3 read pool.
    ///
    /// With `storage.read_pool_workers == 0` the dedup pipeline runs in
    /// trust-hash mode — it skips the LV3 byte-compare that turns an
    /// `xxh3_64` fingerprint match into a *proven* duplicate (see
    /// `BufferFlusher::start_with_metrics` / `stages::dedup`). `xxh3_64`
    /// is not collision-resistant, so a single 64-bit collision would
    /// silently share two unrelated 4 KiB blocks → data corruption. Verify
    /// is correctness, not optimisation, so this combination is refused at
    /// startup rather than silently degraded.
    fn validate_dedup_read_pool(config: &OnyxConfig) -> OnyxResult<()> {
        if config.dedup.enabled && config.storage.read_pool_workers == 0 {
            return Err(OnyxError::Config(
                "dedup.enabled=true requires storage.read_pool_workers > 0: with no read pool the \
                 dedup verify step is skipped (trust-hash mode), and xxh3_64 is not \
                 collision-resistant, so a hash collision would silently share unrelated blocks. \
                 Set storage.read_pool_workers >= 1, or set dedup.enabled = false."
                    .into(),
            ));
        }
        Ok(())
    }

    /// Open the engine with full IO capability (data device + buffer + flusher + zones).
    ///
    /// Compression is per-volume (stored in VolumeConfig metadata), not engine-wide.
    pub fn open(config: &OnyxConfig) -> OnyxResult<Self> {
        Self::validate_data_buffer_devices_disjoint(config)?;
        Self::validate_dedup_read_pool(config)?;
        Self::validate_meta_backend(config)?;
        Self::apply_mem_tuning(config);
        Self::apply_metadb_page_pool(config);

        // 1. Chunklet RAID Pool (opened once; meta + LV3 + LV2 all share it) —
        //    None when [chunklet] is disabled. Opened BEFORE metadb because the
        //    meta LD lives inside this pool when `meta.backend = "chunklet"`.
        let chunklet_pool = Self::acquire_chunklet_pool(config)?;
        let chunklet_io_scheduler = Self::configured_chunklet_io_scheduler(config)?;

        // 2. MetaStore — on the meta LD (chunklet backend, from the shared pool)
        //    or the host FS (file backend).
        let meta = Arc::new(Self::acquire_meta_store(
            config,
            &chunklet_pool,
            &chunklet_io_scheduler,
        )?);
        let lifecycle = Arc::new(VolumeLifecycleManager::default());
        let metrics = Arc::new(EngineMetrics::default());
        let generation_clock = Self::seed_generation_clock(&meta)?;

        // (no shared deletion state needed — per-handle alive flags are used)

        // 3. LV3 device (RawDevice or chunklet RAID LD) + IO engine
        let (device, lv3_ck_backend) =
            Self::acquire_lv3_device(config, &chunklet_pool, &chunklet_io_scheduler)?;
        let device_size = device.size();

        // 2a. Validate / format LV3 superblock
        let mut superblock = match superblock::read_superblock(device.as_ref())? {
            Some(sb) => {
                if sb.device_size_bytes != device_size {
                    return Err(OnyxError::Config(format!(
                        "LV3 superblock device_size {} != actual {}",
                        sb.device_size_bytes, device_size
                    )));
                }
                tracing::info!(
                    uuid = sb.uuid_string(),
                    version = sb.version,
                    clean_shutdown = sb.is_clean_shutdown(),
                    "LV3 superblock validated"
                );
                sb
            }
            None => {
                // Check if the device is fresh (all zeros in block 0)
                let mut block0 = [0u8; 4096];
                device.read_at(&mut block0, 0)?;
                if block0.iter().all(|&b| b == 0) {
                    tracing::info!("fresh LV3 device — formatting");
                    superblock::format_device(device.as_ref())?
                } else {
                    return Err(OnyxError::Config(
                        "LV3 block 0 has data but invalid superblock (magic/CRC/version failed)"
                            .into(),
                    ));
                }
            }
        };

        // 2b. Recovery branch based on clean/dirty shutdown marker.
        //
        // metadb has no commit WAL: `MetaStore::open` brings back the last
        // published checkpoint, in which L2P, the refcount ledger and the
        // dedup index are one consistent cut (every page change is COW'd and
        // published with the manifest). Everything after it is re-derived by
        // the LV2 buffer replay below. There is no onyx-side rebuild.
        if superblock.is_clean_shutdown() {
            tracing::info!("clean shutdown marker present");
        } else {
            tracing::info!(
                "dirty startup detected — metadb reopened at its last published checkpoint; \
                 LV2 replay re-derives the rest (no onyx-side refcount rebuild)"
            );
            meta.recover_or_validate_refcount()?;
        }

        // 2c. Mark dirty before serving IO. The bit is cleared again only on
        //     graceful shutdown, so an unexpected exit automatically forces a
        //     dirty recovery on the next boot.
        superblock.set_clean_shutdown(false);
        superblock.update_crc();
        superblock::write_superblock(device.as_ref(), &superblock)?;

        let io_engine = Self::build_io_engine(device.clone(), &config.storage, metrics.clone())?;
        durability::flush_lv3_before_metadb(&meta, &io_engine);

        // 3. Space allocator
        // The allocator addresses PBAs through the IoEngine's `pba_offset`
        // (= RESERVED_BLOCKS): device block = pba + pba_offset. So it must be
        // built with the io-ADDRESSABLE capacity (raw device minus the reserved
        // offset), not the raw device size — otherwise the top RESERVED_BLOCKS
        // PBAs would translate past the device end and a boundary write (esp. a
        // multi-block full-stripe write) fails with chunklet "IO out of range".
        let allocator = Arc::new(SpaceAllocator::new_with_regions(
            device_size
                .saturating_sub(crate::types::RESERVED_BLOCKS * crate::types::BLOCK_SIZE as u64),
            config.buffer.shards,
            config.storage.allocator_regions,
        ));
        // Fixed LV3 RAID geometry → effective-capacity index for stripe-aligned
        // first-fit (set BEFORE rebuild so the rebuilt free list is indexed too;
        // rebuild preserves it).
        allocator.set_stripe_geometry(io_engine.stripe_blocks(), io_engine.stripe_phase());
        allocator.set_stripe_refill_run_stripes(config.storage.stripe_refill_run_stripes);
        allocator.set_stripe_refill_width_bias(config.storage.stripe_refill_width_bias);
        allocator.set_lane_affine_regions(config.storage.lane_affine_regions);
        Self::apply_stripe_run_tuning(config, io_engine.stripe_blocks());
        allocator.rebuild_from_metadata(&meta)?;

        // 4. Write buffer pool (with shard migration if needed)
        let buffer_pool = Self::open_buffer_pool(
            config,
            &chunklet_pool,
            &chunklet_io_scheduler,
            &meta,
            &lifecycle,
            &allocator,
            &io_engine,
            &metrics,
        )?;

        // LV3 read pool — built BEFORE the flusher so the dedup
        // workers can route candidate-hit / dedup_index-hit verifies
        // through it (`dedup::verify::batched_verify`). Also still
        // shared with ZoneManager for the foreground read path.
        let read_pool = Self::build_read_pool(config, &device, metrics.clone())?;

        // 5. Buffer-as-sole-journal recovery: any ring entries past the
        //    last metadb-applied seq are the only durable record of
        //    those commits. Drive them through a one-shot flusher
        //    before standing up the long-lived one so clients never see
        //    a state that contradicts the post-checkpoint buffer tail.
        //    On a clean shutdown this is a no-op (pending == 0).
        //    The budget is progress-gated by default (`recovery_timeout_ms = 0`):
        //    a deep ring legitimately takes minutes to replay, so aborting on a
        //    constant turned "slow open" into "cannot open at all". Only a
        //    genuine stall (pending not falling for
        //    `recovery_stall_timeout_ms`) refuses the open now.
        let recovery_budget = crate::buffer::flush::DrainBudget::from_config_ms(
            config.engine.recovery_timeout_ms,
            config.engine.recovery_stall_timeout_ms,
        );
        let recovery_stats = crate::buffer::flush::replay_buffer_pending(
            buffer_pool.clone(),
            meta.clone(),
            lifecycle.clone(),
            allocator.clone(),
            io_engine.clone(),
            read_pool.clone(),
            &config.flush,
            &config.dedup,
            metrics.clone(),
            recovery_budget,
        );
        if recovery_stats.lacks_room {
            // Without the engine nobody could make room. Reads find the rest in the log, as
            // they do for every write until it is flushed.
            tracing::error!(
                pending = recovery_stats.pending_at_exit,
                "LV3 has no room for what is left in the log: it stays there until something is \
                 deleted, and writes fail until then"
            );
        } else if recovery_stats.timed_out {
            let rate = recovery_stats
                .entries_per_sec()
                .map(|r| format!("{r:.0} entries/s"))
                .unwrap_or_else(|| "unmeasured".to_string());
            return Err(OnyxError::Config(if recovery_stats.stalled {
                format!(
                    "buffer replay stalled: pending {} of {} stopped falling for {} ms \
                     (drained {} in {} ms, {rate}); the remaining entries are stuck — \
                     investigate the flusher lanes, do NOT just raise the budget",
                    recovery_stats.pending_at_exit,
                    recovery_stats.pending_at_start,
                    config.engine.recovery_stall_timeout_ms,
                    recovery_stats.drained(),
                    recovery_stats.elapsed.as_millis(),
                )
            } else {
                format!(
                    "buffer replay hit the absolute engine.recovery_timeout_ms cap of {} ms \
                     while still making progress (pending {} of {}, drained {} at {rate}); \
                     set engine.recovery_timeout_ms = 0 to let a healthy replay finish",
                    config.engine.recovery_timeout_ms,
                    recovery_stats.pending_at_exit,
                    recovery_stats.pending_at_start,
                    recovery_stats.drained(),
                )
            }));
        }
        if recovery_stats.pending_at_start > 0 && recovery_stats.drained_clean() {
            tracing::info!(
                pending_at_start = recovery_stats.pending_at_start,
                elapsed_ms = recovery_stats.elapsed.as_millis() as u64,
                "buffer recovery drained cleanly"
            );
        }

        // 6. Background flusher
        let flusher = BufferFlusher::start_with_metrics(
            buffer_pool.clone(),
            meta.clone(),
            lifecycle.clone(),
            allocator.clone(),
            io_engine.clone(),
            read_pool.clone(),
            &config.flush,
            &config.dedup,
            metrics.clone(),
        );

        // Single unified PBA lifecycle layer (candidate-evict-before-free +
        // retire retry queue + lineage proof free), owned by the flusher and
        // shared with the lineage drain / GC reclaim / dedup scanner / zone
        // discard so they all use one retry queue + `pba_reclaim_stuck` gauge.
        let pba_lifecycle = flusher.pba_lifecycle();

        // 9. Zone manager
        let zone_manager = Arc::new(ZoneManager::new_full(
            config.engine.zone_count,
            config.engine.zone_size_blocks,
            meta.clone(),
            buffer_pool.clone(),
            io_engine.clone(),
            metrics.clone(),
            Some(allocator.clone()),
            Some(pba_lifecycle.clone()),
            read_pool.clone(),
        )?);

        // Stage-4 fold: when enabled, the GC heat walk feeds cold candidates
        // to the dedup scanner over this channel instead of the scanner
        // running its own live-L2P traversal. (None, None) ⇒ legacy paths.
        let (cold_tail_tx, cold_tail_rx) = build_cold_tail_fold_channel(&config, &read_pool);

        // Build the adaptive-reclaim heat map first so BOTH the GC runner (which
        // refreshes it) and the dedup scanner (§6 orphan reclaim reads it as a
        // cold-region selector) share the same map. When disabled, this is a
        // minimal 1-bucket map (allocates nothing; refresh + orphan reclaim gated
        // off). The scanner only gets a usable map when `heat_enabled`.
        let heat = build_heat_map(&config.gc, &allocator);
        let scanner_heat = config.gc.heat_enabled.then(|| heat.clone());
        // Stage-5 per-PBA orphan-reclaim bitmap (None unless per-PBA mode on):
        // GC fills it on the heat sweep, the dedup scanner reads it.
        let ref_bitmap = build_ref_bitmap(
            &config.gc,
            &config.dedup,
            &allocator,
            meta.rc_authoritative_reclaim(),
        );

        // 9. Dedup scanner (after flusher; re-processes skipped blocks)
        let dedup_scanner = if config.dedup.enabled {
            Some(DedupScanner::start_with_metrics(
                metrics.clone(),
                meta.clone(),
                io_engine.clone(),
                allocator.clone(),
                lifecycle.clone(),
                buffer_pool.clone(),
                flusher.candidate_cache(),
                read_pool.clone(),
                cold_tail_rx,
                scanner_heat,
                ref_bitmap.clone(),
                pba_lifecycle.clone(),
                config.dedup.clone(),
            ))
        } else {
            None
        };

        // 10. GC runner (after flusher). It always runs the physical
        // retired-PBA reclaimer; `gc.enabled` only gates rewrite scanning.
        //
        // The defragger is shared with the resident defrag thread below: that
        // thread owns the target lifecycle, the compactor only contributes the
        // live-pinned targets its L2P scan is the sole way to discover.
        let defragger = Arc::new(crate::gc::defrag::Defragger::new());
        let gc_runner = Some(GcRunner::start_with_defragger(
            metrics.clone(),
            meta.clone(),
            io_engine.clone(),
            buffer_pool.clone(),
            lifecycle.clone(),
            allocator.clone(),
            heat.clone(),
            ref_bitmap,
            cold_tail_tx,
            pba_lifecycle.clone(),
            defragger.clone(),
            config.gc.clone(),
        ));
        // 10b. Resident defragger (allocator-side only, own cadence).
        let defrag_runner = Some(DefragRunner::start(
            defragger,
            allocator.clone(),
            metrics.clone(),
            config.gc.clone(),
        ));
        let heat = config.gc.heat_enabled.then_some(heat);

        // 11. Heartbeat writer (after all other subsystems)
        let heartbeat_writer = if config.ha.enabled {
            Some(Self::build_heartbeat_writer(
                device.clone(),
                config.ha.node_id,
                std::time::Duration::from_millis(config.ha.heartbeat_interval_ms),
                &config.storage,
            )?)
        } else {
            None
        };

        tracing::info!("onyx engine opened (full mode)");

        // Start the durability watermark thread now that both meta and
        // buffer_pool are live. It is the sole driver of `durable_seq`
        // and the sole caller of `pool.release_below` — both advance
        // only on a confirmed metadb checkpoint outcome, since the
        // post-WAL buffer ring is the only durable record of commits
        // until then.
        let watermark = DurabilityWatermarkHandle::start(
            meta.clone(),
            io_engine.clone(),
            buffer_pool.clone(),
            buffer_pool.durable_seq_handle(),
            config.meta.checkpoint_interval(),
            config.meta.flush_dirty_pages_threshold,
            config.meta.checkpoint_ring_fill_pct,
        );
        let deletions = Deletions::new(&meta, Some(&pba_lifecycle));
        deletions.resume();
        let lineage_drain = LineageFreedPbaDrainHandle::start(
            meta.clone(),
            pba_lifecycle.clone(),
            std::time::Duration::from_millis(100),
        );

        let chunklet_watchdog = Self::build_chunklet_watchdog(&chunklet_pool, config, &metrics);
        let chunklet_isolation = Self::build_chunklet_isolation(&chunklet_pool, config);
        let free_space = FreeSpace {
            allocator: allocator.clone(),
            io: io_engine.clone(),
            metrics: metrics.clone(),
        };
        let chunklet_discard = Self::start_discard(&chunklet_pool, config, free_space);
        let disk_health = DiskHealthMonitor::start(chunklet_pool.as_ref());
        let lv3 = |pool: &Arc<onyx_chunklet::Pool>, ld_id| Lv3 {
            pool: pool.clone(),
            ld_id,
            meta: meta.clone(),
            allocator: allocator.clone(),
            io: io_engine.clone(),
            metrics: metrics.clone(),
        };
        let chunklet_scrub = Self::start_scrub_of_lv3(&chunklet_pool, config, lv3)?;

        Ok(Self {
            meta,
            io_engine: Some(io_engine),
            allocator: Some(allocator),
            buffer_pool: Some(buffer_pool),
            flusher: Mutex::new(Some(flusher)),
            gc_runner: Mutex::new(gc_runner),
            defrag_runner: Mutex::new(defrag_runner),
            dedup_scanner: Mutex::new(dedup_scanner),
            chunklet_watchdog: Mutex::new(chunklet_watchdog),
            chunklet_isolation: Mutex::new(chunklet_isolation),
            chunklet_discard: Mutex::new(chunklet_discard),
            chunklet_scrub,
            disk_health,
            heartbeat_writer: Mutex::new(heartbeat_writer),
            durability_watermark: Mutex::new(Some(watermark)),
            lineage_drain: Mutex::new(Some(lineage_drain)),
            deletions,
            read_pool,
            zone_manager: Some(zone_manager),
            live_handles: Mutex::new(Vec::new()),
            restoring: Mutex::new(HashSet::new()),
            lifecycle,
            metrics,
            heat,
            usage_cache: dashmap::DashMap::new(),
            generation_clock: AtomicU64::new(generation_clock),
            lv3_ck_backend,
            chunklet_io_scheduler,
            config: config.clone(),
            shutdown_done: Mutex::new(false),
            shutdown_incomplete: Mutex::new(None),
        })
    }

    /// Open engine in metadata-only mode (no data device, no IO).
    ///
    /// Only volume management operations (create/delete/list) are available.
    /// Attempting to open_volume() will fail.
    pub fn open_meta_only(config: &OnyxConfig) -> OnyxResult<Self> {
        Self::validate_meta_backend(config)?;
        // Meta-only mode has no LV3/LV2, so a file-backed metadb needs no pool.
        // A meta-LD-backed metadb must still open the pool (it holds the meta LD);
        // it stays alive inside `meta` and is reused by a later upgrade to active.
        let chunklet_pool = if config.meta.backend == crate::config::MetaBackendKind::Chunklet {
            Self::acquire_chunklet_pool(config)?
        } else {
            None
        };
        let chunklet_io_scheduler = Self::configured_chunklet_io_scheduler(config)?;
        let meta = Arc::new(Self::acquire_meta_store(
            config,
            &chunklet_pool,
            &chunklet_io_scheduler,
        )?);
        let lifecycle = Arc::new(VolumeLifecycleManager::default());
        let metrics = Arc::new(EngineMetrics::default());
        let generation_clock = Self::seed_generation_clock(&meta)?;

        tracing::info!("onyx engine opened (meta-only mode)");

        let deletions = Deletions::new(&meta, None);
        Ok(Self {
            meta,
            io_engine: None,
            allocator: None,
            buffer_pool: None,
            flusher: Mutex::new(None),
            gc_runner: Mutex::new(None),
            defrag_runner: Mutex::new(None),
            dedup_scanner: Mutex::new(None),
            chunklet_watchdog: Mutex::new(None),
            chunklet_isolation: Mutex::new(None),
            chunklet_discard: Mutex::new(None),
            chunklet_scrub: None,
            disk_health: DiskHealthMonitor::default(),
            heartbeat_writer: Mutex::new(None),
            durability_watermark: Mutex::new(None),
            lineage_drain: Mutex::new(None),
            deletions,
            read_pool: None,
            zone_manager: None,
            live_handles: Mutex::new(Vec::new()),
            restoring: Mutex::new(HashSet::new()),
            lifecycle,
            metrics,
            heat: None,
            usage_cache: dashmap::DashMap::new(),
            generation_clock: AtomicU64::new(generation_clock),
            lv3_ck_backend: None,
            chunklet_io_scheduler,
            config: config.clone(),
            shutdown_done: Mutex::new(false),
            shutdown_incomplete: Mutex::new(None),
        })
    }

    /// Create a new volume. Refused if there is one of that name: writes made with the old
    /// one's generation would be dropped although they had returned.
    pub fn create_volume(
        &self,
        name: &str,
        size_bytes: u64,
        compression: CompressionAlgo,
    ) -> OnyxResult<()> {
        self.lifecycle.with_write_lock(name, || {
            let id = VolumeId(name.to_string());
            if self.meta.get_volume(&id)?.is_some() {
                return Err(OnyxError::Config(format!("volume '{name}' already exists")));
            }
            let vol = VolumeConfig {
                id,
                size_bytes,
                block_size: 4096,
                compression,
                created_at: self.next_volume_generation(),
                zone_count: self.config.engine.zone_count,
            };
            self.meta.put_volume(&vol)?;
            self.metrics
                .volume_create_ops
                .fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                name,
                size_bytes,
                generation = vol.created_at,
                "volume created"
            );
            Ok(())
        })
    }

    /// Delete a volume with its snapshots, returning the number of blocks freed.
    ///
    /// Under the volume's lifecycle write lock it only disappears: buffered
    /// writes are purged, the name is given up and handles stop working. What it
    /// holds is given up after that, which on a large volume takes long enough
    /// to matter to the flusher lanes that take this lock. If the engine stops
    /// meanwhile, the next start goes on.
    pub fn delete_volume(&self, name: &str) -> OnyxResult<usize> {
        self.delete_volume_with(name, || || {})
    }

    /// The same. `disappeared` runs once there is no such volume any more, and before there can
    /// be another one of that name. What it returns runs after that, before what the volume
    /// holds is given up.
    pub(crate) fn delete_volume_with<Then: FnOnce()>(
        &self,
        name: &str,
        disappeared: impl FnOnce() -> Then,
    ) -> OnyxResult<usize> {
        let begun = self.lifecycle.with_write_lock(name, || {
            let vol_id = VolumeId(name.to_string());
            let Some(volume) = self.meta.get_volume(&vol_id)? else {
                tracing::info!(name, "delete_volume: volume not found, nothing to do");
                return Ok(None);
            };
            // Before the purge: a refused deletion must not cost a write.
            self.meta.refuse_if_cloned(&vol_id)?;
            if let Some(pool) = &self.buffer_pool {
                pool.purge_volume(name)?;
            }
            let deletion = self.meta.begin_delete_volume(&vol_id)?;
            self.invalidate_live_handles(name);
            if let Some(pool) = &self.buffer_pool {
                pool.volume_is_gone(name, volume.created_at);
            }
            self.metrics.remove_volume_metrics(name);
            self.usage_cache.remove(name);
            self.metrics
                .volume_delete_ops
                .fetch_add(1, Ordering::Relaxed);
            Ok::<_, OnyxError>(deletion.map(|deletion| (deletion, volume.created_at, disappeared())))
        })?;
        let Some((deletion, generation, then)) = begun else {
            return Ok(0);
        };
        then();

        if let Some(flusher) = self.flusher.lock().unwrap().as_ref() {
            let timeout = std::time::Duration::from_secs(60);
            if !flusher.wait_volume_generation_idle(name, generation, timeout) {
                tracing::warn!(
                    name,
                    generation,
                    timeout_secs = timeout.as_secs(),
                    "timed out waiting for old-generation flusher work to retire"
                );
            }
        }

        let freed_blocks = self.deletions.finish(deletion)?;
        tracing::info!(name, generation, freed_blocks, "volume deleted");
        Ok(freed_blocks)
    }

    /// List all volumes.
    pub fn list_volumes(&self) -> OnyxResult<Vec<VolumeConfig>> {
        self.meta.list_volumes()
    }

    pub fn volume_uuid(&self, name: &str) -> OnyxResult<VolumeUuid> {
        self.meta.volume_uuid(&VolumeId(name.to_string()))
    }

    // ── Snapshot lifecycle (see docs/onyx-phase2-snapshots.md) ──────────────

    /// Take a named snapshot of `volume` as it is now: every write that has
    /// returned is in it, and none that begins later. O(1) in metadb: the COW L2P
    /// roots are ref-counted, no data is copied. It takes as long as the write
    /// buffer needs to work off what it holds; the volume's new writes stay in
    /// there meanwhile, and return as always.
    pub fn create_snapshot(&self, volume: &str, snap_name: &str) -> OnyxResult<SnapshotInfo> {
        let one_at_a_time = self.lifecycle.snapshot_lock(volume);
        let _one_at_a_time = one_at_a_time.lock().unwrap();
        let generation = {
            let volume = VolumeId(volume.to_string());
            self.meta.check_new_snapshot(&volume, snap_name)?.created_at
        };
        let later_writes = self.buffer_pool.as_ref().map(|pool| pool.hold_writes(volume));
        let snapshot = match &later_writes {
            Some(writes) => self.wait_buffer_applied(writes.from_seq().saturating_sub(1)),
            None => Ok(()),
        }
        .and_then(|()| self.snapshot_settled_volume(volume, generation, snap_name));
        if let Some(later_writes) = later_writes {
            later_writes.release_writes();
            self.discard_after_snapshot(volume, &later_writes);
        }
        snapshot
    }

    fn snapshot_settled_volume(
        &self,
        volume: &str,
        generation: u64,
        snap_name: &str,
    ) -> OnyxResult<SnapshotInfo> {
        let vol_id = VolumeId(volume.to_string());
        self.lifecycle.with_write_lock(volume, || {
            // There may be another one of that name by now.
            if self.meta.get_volume(&vol_id)?.map(|volume| volume.created_at) != Some(generation) {
                return Err(OnyxError::VolumeDeleted(volume.to_string()));
            }
            let created_at = self.next_volume_generation();
            let info = self.meta.create_snapshot(&vol_id, snap_name, created_at)?;
            self.metrics
                .snapshot_create_ops
                .fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                volume,
                snapshot = snap_name,
                snapshot_id = info.snapshot_id,
                "snapshot created"
            );
            Ok(info)
        })
    }

    /// Do the discards that came while the writes were held.
    fn discard_after_snapshot(&self, volume: &str, held: &WriteHold) {
        let Some(zones) = &self.zone_manager else { return };
        // Each piece under the lock, so that none of them gets into other contents of the
        // volume: deleting it drops the rest, see `WriteBufferPool::purge_volume`.
        let next = || {
            let Some((start, lbas)) = held.next_discard() else { return Ok(false) };
            zones.discard_mappings(volume, start, lbas).map(|()| true)
        };
        loop {
            match self.lifecycle.with_read_lock(volume, next) {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    tracing::warn!(volume, %error, "discards given up, their space stays in use");
                    return;
                }
            }
        }
    }

    /// Wait until metadb has every write up to `last`.
    fn wait_buffer_applied(&self, last: u64) -> OnyxResult<()> {
        const STALLED: std::time::Duration = std::time::Duration::from_secs(60);
        let Some(pool) = &self.buffer_pool else {
            return Ok(());
        };
        let mut applied = pool.applied_frontier();
        let mut progressed = std::time::Instant::now();
        while applied < last {
            std::thread::sleep(std::time::Duration::from_millis(10));
            let now = pool.applied_frontier();
            if now > applied {
                progressed = std::time::Instant::now();
            } else if progressed.elapsed() > STALLED {
                return Err(OnyxError::Config(format!(
                    "the write buffer has made no progress for {} s",
                    STALLED.as_secs()
                )));
            }
            applied = now;
        }
        Ok(())
    }

    /// List snapshots, optionally filtered to one volume.
    pub fn list_snapshots(&self, volume: Option<&str>) -> OnyxResult<Vec<SnapshotInfo>> {
        self.meta.list_snapshots(volume)
    }

    /// Capacity accounting for one volume. Usage is **cold data**: an L2P scan is
    /// O(live entries) (seconds on a large volume), so results are served from a
    /// per-volume TTL cache ([`USAGE_CACHE_TTL_SECS`]) and only recomputed when
    /// stale or missing. The returned `computed_at` tells callers how fresh it is.
    pub fn volume_usage(&self, volume: &str) -> OnyxResult<crate::meta::store::VolumeUsage> {
        let now = Self::current_time_nanos() / 1_000_000_000;
        if let Some(cached) = self.usage_cache.get(volume) {
            if now.saturating_sub(cached.computed_at) < USAGE_CACHE_TTL_SECS {
                return Ok(cached.clone());
            }
        }
        let usage = self.compute_volume_usage(volume, now)?;
        self.usage_cache.insert(volume.to_string(), usage.clone());
        Ok(usage)
    }

    /// Uncached L2P scan that produces a fresh [`VolumeUsage`]. See
    /// [`Self::volume_usage`] for the caching wrapper.
    fn compute_volume_usage(
        &self,
        volume: &str,
        now_secs: u64,
    ) -> OnyxResult<crate::meta::store::VolumeUsage> {
        use std::collections::HashSet;
        let vol_id = VolumeId(volume.to_string());
        let cfg = self
            .meta
            .get_volume(&vol_id)?
            .ok_or_else(|| OnyxError::VolumeNotFound(volume.to_string()))?;
        let block_size = u64::from(cfg.block_size);
        let lba_count = if block_size == 0 {
            0
        } else {
            cfg.size_bytes / block_size
        };

        let mut mapped_lbas: u64 = 0;
        // Each compressed unit (identified by base PBA + packer slot offset) is
        // counted once for the physical/original tallies even though every member
        // LBA carries the same unit fields.
        let mut seen_units: HashSet<(u64, u16)> = HashSet::new();
        let mut orig_bytes: u64 = 0;
        let mut phys_bytes: u64 = 0;
        self.meta.scan_blockmap_range(
            &vol_id,
            crate::types::Lba(0),
            lba_count,
            &mut |_lba, v| {
                if v.is_zero() {
                    return;
                }
                mapped_lbas += 1;
                if seen_units.insert((v.pba.0, v.slot_offset)) {
                    orig_bytes += u64::from(v.unit_original_size);
                    phys_bytes += u64::from(v.unit_compressed_size);
                }
            },
        )?;

        let mapped_bytes = mapped_lbas.saturating_mul(block_size);
        let ratio = |num: u64, den: u64| -> f64 {
            if den == 0 {
                0.0
            } else {
                num as f64 / den as f64
            }
        };
        Ok(crate::meta::store::VolumeUsage {
            volume: volume.to_string(),
            logical_size_bytes: cfg.size_bytes,
            mapped_lbas,
            mapped_bytes,
            physical_bytes: phys_bytes,
            unique_blocks: seen_units.len() as u64,
            dedup_ratio: ratio(mapped_bytes, orig_bytes),
            compress_ratio: ratio(orig_bytes, phys_bytes),
            data_reduction_ratio: ratio(mapped_bytes, phys_bytes),
            computed_at: now_secs,
        })
    }

    /// Delete a snapshot, returning the number of blocks freed: those that only
    /// it still held. As with a volume, only the name goes under the volume's
    /// lock, which its reads and writes take too.
    pub fn delete_snapshot(&self, volume: &str, snap_name: &str) -> OnyxResult<usize> {
        let begun = self.lifecycle.with_write_lock(volume, || {
            self.meta
                .begin_delete_snapshot(&VolumeId(volume.to_string()), snap_name)
        })?;
        let Some(deletion) = begun else {
            return Ok(0);
        };
        self.metrics
            .snapshot_delete_ops
            .fetch_add(1, Ordering::Relaxed);
        let freed_blocks = self.deletions.finish(deletion)?;
        tracing::info!(
            volume,
            snapshot = snap_name,
            freed_blocks,
            "snapshot deleted"
        );
        Ok(freed_blocks)
    }

    /// Clone a snapshot into a new writable volume `new_name`. The clone shares
    /// the snapshot's L2P pages copy-on-write; the source volume is untouched.
    /// The new volume is created but not opened.
    pub fn clone_snapshot(
        &self,
        volume: &str,
        snap_name: &str,
        new_name: &str,
    ) -> OnyxResult<VolumeConfig> {
        // The source must stay. A volume that has the new name may just be going.
        self.lifecycle.with_clone_locks(volume, new_name, || {
            let created_at = self.next_volume_generation();
            let cfg = self.meta.clone_snapshot(
                &VolumeId(volume.to_string()),
                snap_name,
                new_name,
                created_at,
            )?;
            self.metrics
                .snapshot_clone_ops
                .fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                source = volume,
                snapshot = snap_name,
                clone = new_name,
                "snapshot cloned into new volume"
            );
            Ok(cfg)
        })
    }

    /// Restore a volume in place to a named snapshot (destructive rollback):
    /// every write made since the snapshot is discarded. Backed by metadb's
    /// `restore_volume_to_snapshot` (snapshot→current diff replayed through the
    /// remap path), which can be run again if it is cut short; the diverged PBAs
    /// are retired by the drain thread.
    ///
    /// The volume must be **stopped** (no live IO handle) — restore rewrites the
    /// L2P out from under any reader. The engine quiesces residual buffered
    /// writes and folds the metadb L2P buffer before diffing.
    pub fn restore_snapshot(&self, volume: &str, snap_name: &str) -> OnyxResult<()> {
        let one_at_a_time = self.lifecycle.snapshot_lock(volume);
        let _one_at_a_time = one_at_a_time.lock().unwrap();
        let vol_id = VolumeId(volume.to_string());
        // Quiesce so the snapshot→current diff sees fully-settled state: drop any
        // residual pending buffer entries and drain in-flight flush work for this
        // volume. metadb's `restore_volume_to_snapshot` does a forced BFG sync
        // itself (to fold staged commits + the L2P buffer for the diff), so no
        // onyx-side `sync_durable` is needed here.
        let (_restoring, generation) = self.lifecycle.with_write_lock(volume, || {
            // Before the purge: a refused restore must not cost a write.
            if self.has_active_handle(volume) {
                return Err(OnyxError::Config(format!(
                    "cannot restore volume '{volume}' while it is in use: \
                     start the engine without it, or stop the engine, and try again"
                )));
            }
            let snapshots = self.meta.list_snapshots(Some(volume))?;
            if !snapshots.iter().any(|snap| snap.name == snap_name) {
                return Err(OnyxError::Config(format!(
                    "snapshot '{snap_name}' not found for volume '{volume}'"
                )));
            }
            let generation = self.meta.get_volume(&vol_id)?.map(|volume| volume.created_at);
            let restoring = RestoringVolume::begin(&self.restoring, volume)?;
            if let Some(pool) = &self.buffer_pool {
                pool.purge_volume(volume)?;
            }
            Ok((restoring, generation))
        })?;
        if let Some(generation) = generation {
            if let Some(flusher) = self.flusher.lock().unwrap().as_ref() {
                flusher.wait_volume_generation_idle(
                    volume,
                    generation,
                    std::time::Duration::from_secs(60),
                );
            }
        }

        let stats = self.lifecycle.with_write_lock(volume, || {
            // The write log may still hold writes made since the snapshot, although
            // metadb has them, and a crash would bring them back: the restored
            // mappings have no seq that they lose against. They belong to the old
            // generation.
            if let Some(mut volume) = self.meta.get_volume(&vol_id)? {
                volume.created_at = self.next_volume_generation();
                self.meta.put_volume(&volume)?;
            }
            self.meta.restore_snapshot(&vol_id, snap_name)
        })?;

        // Restore rewrote the L2P wholesale; drop any cached usage so a read
        // within the TTL recomputes against the rolled-back state.
        self.usage_cache.remove(volume);
        self.metrics
            .snapshot_restore_ops
            .fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            volume,
            snapshot = snap_name,
            lbas_remapped = stats.lbas_remapped,
            lbas_deleted = stats.lbas_deleted,
            "volume restored to snapshot"
        );
        // The restore remaps dead-listed the diverged PBAs; nudge a checkpoint so
        // lineage GC surfaces them for the drain thread to retire.
        let _ = self.meta.request_durable_checkpoint();
        Ok(())
    }

    /// Whether `name` currently has a live, served IO handle (an `OnyxVolume`
    /// is open). Restore and other L2P-rewriting ops must refuse while true.
    fn has_active_handle(&self, name: &str) -> bool {
        let handles = self.live_handles.lock().unwrap();
        handles.iter().any(|(vol_name, weak)| {
            vol_name == name
                && weak
                    .upgrade()
                    .is_some_and(|flag| flag.load(Ordering::Acquire))
        })
    }

    /// Open a volume for IO. Requires full engine mode.
    pub fn open_volume(&self, name: &str) -> OnyxResult<OnyxVolume> {
        self.with_open_volume(name, |_, volume| Ok(volume))
    }

    /// Open a volume and give it to `serve`, before anybody can delete it.
    pub(crate) fn with_open_volume<T>(
        &self,
        name: &str,
        serve: impl FnOnce(&VolumeConfig, OnyxVolume) -> OnyxResult<T>,
    ) -> OnyxResult<T> {
        self.lifecycle.with_read_lock(name, || {
            // The restore ends the generation that the handle would write with.
            if self.restoring.lock().unwrap().contains(name) {
                return Err(OnyxError::Config(format!(
                    "volume '{name}' is being restored to a snapshot, try again when that is done"
                )));
            }
            let zm = self
                .zone_manager
                .as_ref()
                .ok_or_else(|| OnyxError::Config("cannot open volume in meta-only mode".into()))?;

            let vol_id = VolumeId(name.to_string());
            let vol_config = self
                .meta
                .get_volume(&vol_id)?
                .ok_or_else(|| OnyxError::VolumeNotFound(name.to_string()))?;
            let vol_ord = self.meta.volume_ordinal_str(name)?;

            let alive = Arc::new(AtomicBool::new(true));
            register_live_handle(&mut self.live_handles.lock().unwrap(), name, &alive);
            self.metrics.volume_open_ops.fetch_add(1, Ordering::Relaxed);

            let vol_lock = self.lifecycle.get_lock(name);
            let volume = OnyxVolume::new(
                name.to_string(),
                vol_ord,
                vol_config.size_bytes,
                vol_config.created_at,
                zm.clone(),
                alive,
                vol_lock,
                self.metrics.clone(),
            );
            serve(&vol_config, volume)
        })
    }

    /// Graceful shutdown: stop flusher, then zone manager.
    ///
    /// Returns [`OnyxError::ShutdownIncomplete`] when the LV2 ring could not be
    /// drained. The entries stay durable in the ring and the LV3 superblock is
    /// deliberately left dirty in that case, but the caller MUST NOT report a
    /// successful stop: the previous behaviour (discard the drain result, stamp
    /// the superblock clean, print "engine stopped") silently handed a
    /// six-figure backlog to the startup replay, which then refused to open.
    pub fn shutdown(&self) -> OnyxResult<()> {
        let mut done = self.shutdown_done.lock().unwrap();
        if *done {
            // Idempotent — but a repeat call must not launder a dirty stop.
            return self.shutdown_outcome();
        }
        *done = true;

        // Stop the PD-health watchdog first: it is independent of the data
        // path (only reads PD liveness + spawns rebuild jobs), and stopping it
        // early keeps it from kicking a fresh auto-failover mid-shutdown.
        if let Some(mut wd) = self.chunklet_watchdog.lock().unwrap().take() {
            wd.stop();
        }
        // Stop the inline-degrade isolation reactor alongside the watchdog — it
        // likewise only marks PDs failed + spawns rebuild jobs, so quiescing it
        // early avoids a fresh isolation/failover racing shutdown.
        if let Some(mut r) = self.chunklet_isolation.lock().unwrap().take() {
            r.stop();
        }
        if let Some(mut discard) = self.chunklet_discard.lock().unwrap().take() {
            discard.stop();
        }
        if let Some(scrub) = &self.chunklet_scrub {
            scrub.stop();
        }
        self.disk_health.stop();

        // Stop heartbeat writer first
        if let Some(mut hb) = self.heartbeat_writer.lock().unwrap().take() {
            hb.stop();
        }

        // Stop dedup scanner
        if let Some(mut scanner) = self.dedup_scanner.lock().unwrap().take() {
            scanner.stop();
        }

        // Cancel GC relocation appends BEFORE joining the GC runner. In
        // wait-forever backpressure mode a rewrite append that finds the ring
        // full parks with no shutdown escape, `gc.stop()` below is a join that
        // cannot interrupt it, and the drain that would free the ring runs after
        // that join — box 2026-08-10: the gc-runner sat at 10 ms of CPU per
        // minute and `stop` was still waiting 50 minutes later. A dropped
        // relocation is free (re-selected next lap); foreground appends are
        // untouched, because `ack` means durable.
        if let Some(pool) = self.buffer_pool.as_ref() {
            pool.cancel_relocation_appends();
        }

        self.deletions.stop();

        // Stop GC (it injects into buffer pool)
        if let Some(mut gc) = self.gc_runner.lock().unwrap().take() {
            gc.stop();
        }

        // Then the resident defragger, in this order: it shares the target set
        // with the compactor, so stopping the compactor first means nothing can
        // re-quarantine after the defragger releases. It MUST stop before the
        // flusher's drain below — a quarantine holds its window's free blocks out
        // of the allocatable pools, and the drain needs them back.
        if let Some(mut defrag) = self.defrag_runner.lock().unwrap().take() {
            defrag.stop();
        }

        // Then stop the flusher, draining the buffer so recovered pending
        // entries do not accumulate across restarts. The budget is
        // progress-gated by default: the drain runs to completion however deep
        // the ring is, and only a genuine stall aborts it. The result is
        // load-bearing from here on — it decides the clean marker and this
        // function's return value.
        let drain_stats = if let Some(mut flusher) = self.flusher.lock().unwrap().take() {
            if let Some(pool) = self.buffer_pool.as_ref() {
                let budget = crate::buffer::flush::DrainBudget::from_config_ms(
                    self.config.engine.shutdown_drain_timeout_ms,
                    self.config.engine.shutdown_drain_stall_timeout_ms,
                );
                Some(flusher.drain_with_budget(pool, budget))
            } else {
                flusher.stop();
                None
            }
        } else {
            None
        };
        if let Some(pool) = self.buffer_pool.as_ref() {
            pool.refuse_writes();
        }
        let ring_dirty = drain_stats
            .as_ref()
            .is_some_and(|stats| !stats.drained_clean());
        if let Some(stats) = drain_stats.as_ref().filter(|_| ring_dirty) {
            let reason = format!(
                "buffer drain did not finish: pending {} of {} still unflushed after {} ms \
                 ({}; drained {} at {}); the LV2 ring stays dirty and the next open will \
                 replay it",
                stats.pending_at_exit,
                stats.pending_at_start,
                stats.elapsed.as_millis(),
                if stats.lacks_room {
                    "LV3 has no room for them"
                } else if stats.stalled {
                    "the drain STALLED — entries are stuck"
                } else {
                    "the absolute engine.shutdown_drain_timeout_ms cap expired while still \
                     progressing"
                },
                stats.drained(),
                stats
                    .entries_per_sec()
                    .map(|r| format!("{r:.0} entries/s"))
                    .unwrap_or_else(|| "an unmeasured rate".to_string()),
            );
            tracing::error!(
                pending_at_exit = stats.pending_at_exit,
                pending_at_start = stats.pending_at_start,
                stalled = stats.stalled,
                elapsed_ms = stats.elapsed.as_millis() as u64,
                entries_per_s = stats.entries_per_sec().unwrap_or(0.0) as u64,
                "shutdown drain incomplete — leaving the LV2 ring dirty and failing the stop"
            );
            *self.shutdown_incomplete.lock().unwrap() = Some(reason);
        }

        // Drain per-lane allocator caches back to the global free list
        if let Some(ref allocator) = self.allocator {
            allocator.drain_lane_caches();
        }

        // Zone manager shutdown is handled by Drop (it sends Shutdown to all workers)
        // We can't call shutdown(&mut self) through Arc, but Drop handles it.

        // Stop the durability watermark thread. Its final sync covers
        // everything the flusher has mark_flushed'd right up to now, so by the
        // time the thread has joined, metadb is durable for all acked writes.
        if let Some(mut watermark) = self.durability_watermark.lock().unwrap().take() {
            watermark.stop();
        }

        // Stop the lineage-freed PBA drain. It runs a final drain pass
        // before joining so any PBAs the GC surfaced between the last
        // tick and shutdown are returned to the allocator before we
        // checkpoint metadb durably.
        if let Some(mut drain) = self.lineage_drain.lock().unwrap().take() {
            drain.stop();
        }

        // Belt-and-suspenders: one more explicit sync in case new writes
        // arrived between the watermark thread's final tick and now. Stamp
        // only the contiguous applied prefix, then use the frontier returned
        // from the committed manifest for ring release below.
        let covered = match (&self.io_engine, &self.buffer_pool) {
            (Some(io), Some(pool)) => {
                durability::cover_applied_writes(&self.meta, io, pool).map(|_| ())
            }
            _ => Ok(()),
        };
        let durable_buffer_seq = match covered.and_then(|()| self.meta.sync_durable()) {
            Ok(seq) => seq,
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "failed to sync_durable at shutdown — forcing dirty recovery on next boot"
                );
                return self.shutdown_outcome();
            }
        };

        // The final checkpoint retires its old metadata pages only after the
        // manifest is durable. Drain those pages and publish a following
        // free-list bitmap before setting the clean marker; otherwise strict
        // verification sees allocated L2P orphans and the device fast-open path
        // permanently loses the reclaimed capacity.
        if let Err(e) = self.meta.drain_deferred_reclaim_durable() {
            tracing::error!(
                error = %e,
                "failed to durably drain deferred metadb reclaim at shutdown -- forcing dirty recovery on next boot"
            );
            return self.shutdown_outcome();
        }

        // Drive one final reclaim pass. The durability watermark thread has
        // Re-run release with the exact manifest frontier returned above so
        // applied entries can leave the ring without crossing a lower seq
        // that was still pending when the checkpoint was built.
        if let Some(pool) = self.buffer_pool.as_ref() {
            pool.durable_seq_handle()
                .fetch_max(durable_buffer_seq, std::sync::atomic::Ordering::Release);
            if let Err(e) = pool.release_below(durable_buffer_seq) {
                tracing::warn!(
                    durable_buffer_seq,
                    error = %e,
                    "final release_below at shutdown failed"
                );
            }
            if let Err(e) = pool.advance_tail() {
                tracing::warn!(
                    error = %e,
                    "final advance_tail at shutdown failed — pending entries may persist"
                );
            }
            if let Err(e) = pool.persist_checkpoints() {
                tracing::error!(
                    error = %e,
                    "failed to persist final LV2 shard checkpoints — forcing dirty recovery on next boot"
                );
                return self.shutdown_outcome();
            }
        }

        // Stamp the LV3 superblock with FLAG_CLEAN_SHUTDOWN so the next boot
        // can skip dirty recovery. This is the last persistent act of the
        // engine — by this point flusher has drained, cleanup_tx is idle, and
        // the refcount CF is consistent with the per-volume blockmap CFs.
        //
        // A drain that did not finish must NOT land here: the ring still holds
        // unapplied entries, so the on-disk state is by definition not the clean
        // one the marker advertises.
        if ring_dirty {
            tracing::warn!(
                "leaving the LV3 superblock DIRTY — the buffer drain did not finish, so the \
                 next open must run the dirty-recovery path and replay the ring tail"
            );
        } else if let Some(ref io_engine) = self.io_engine {
            match superblock::read_superblock(io_engine.device().as_ref()) {
                Ok(Some(mut sb)) => {
                    sb.set_clean_shutdown(true);
                    sb.update_crc();
                    if let Err(e) = superblock::write_superblock(io_engine.device().as_ref(), &sb) {
                        tracing::error!(
                            error = %e,
                            "failed to write clean-shutdown superblock — next boot will do dirty recovery"
                        );
                    } else {
                        tracing::info!("LV3 superblock marked clean");
                    }
                }
                Ok(None) => {
                    tracing::warn!("LV3 superblock missing at shutdown — cannot mark clean");
                }
                Err(e) => {
                    tracing::error!(error = %e, "reading LV3 superblock failed at shutdown");
                }
            }
        }

        // With LV3 on a pool there is a scrub, also if metadb is not on it.
        if let Some(scrub) = &self.chunklet_scrub {
            if let Err(e) = scrub.pool().note_writes_done() {
                tracing::warn!("the next open will check the parity of the last writes: {e}");
            }
        }

        if self.shutdown_incomplete.lock().unwrap().is_some() {
            return self.shutdown_outcome();
        }

        tracing::info!("onyx engine shut down");
        Ok(())
    }

    /// The recorded verdict of this engine's shutdown: `Err` iff the LV2 ring
    /// could not be drained. Every exit path out of [`Self::shutdown`] goes
    /// through here, including the early ones, so a metadb/checkpoint failure
    /// during teardown can never mask an undrained ring.
    fn shutdown_outcome(&self) -> OnyxResult<()> {
        match self.shutdown_incomplete.lock().unwrap().as_ref() {
            Some(reason) => Err(OnyxError::ShutdownIncomplete(reason.clone())),
            None => Ok(()),
        }
    }

    /// Upgrade from a meta-only engine to full mode, reusing the existing MetaStore.
    ///
    /// The old engine's MetaStore Arc (and, on chunklet, the Pool it opened) is
    /// shared with the new engine rather than opened a second time. For a
    /// chunklet-backed metadb this is load-bearing: the pool now takes an
    /// exclusive `flock` on every member PD (see `Pool::open`), so a second
    /// `Pool::open` on the same devices would be rejected outright — and even if
    /// it weren't, two in-memory pools would tear the shared superblock.
    pub fn upgrade_from_meta_only(meta: Arc<MetaStore>, config: &OnyxConfig) -> OnyxResult<Self> {
        Self::validate_dedup_read_pool(config)?;
        Self::validate_meta_backend(config)?;
        Self::apply_mem_tuning(config);
        Self::apply_metadb_page_pool(config);
        let lifecycle = Arc::new(VolumeLifecycleManager::default());
        let metrics = Arc::new(EngineMetrics::default());
        let generation_clock = Self::seed_generation_clock(&meta)?;

        // Chunklet RAID Pool (opened once; meta + LV3 + LV2 share it) + LV3
        // device. If metadb already opened the pool (meta lives on the meta LD),
        // REUSE it — a second `Pool::open` on the same PDs would tear the pool
        // superblock. Only open a fresh pool when metadb is file-backed but the
        // data plane is on chunklet.
        Self::validate_data_buffer_devices_disjoint(config)?;
        let chunklet_pool = match meta.chunklet_pool() {
            Some(pool) => Some(pool),
            None => Self::acquire_chunklet_pool(config)?,
        };
        let configured_scheduler = Self::configured_chunklet_io_scheduler(config)?;
        let existing_scheduler = meta.chunklet_io_scheduler();
        let chunklet_io_scheduler = match (existing_scheduler, configured_scheduler) {
            (Some(existing), Some(configured)) => {
                let existing_snapshot = existing.snapshot();
                let configured_snapshot = configured.snapshot();
                if existing_snapshot.total_limit != configured_snapshot.total_limit
                    || existing_snapshot.foreground_reserved
                        != configured_snapshot.foreground_reserved
                    || existing_snapshot.lv3_reserved != configured_snapshot.lv3_reserved
                    || existing_snapshot.meta_reserved != configured_snapshot.meta_reserved
                {
                    return Err(OnyxError::Config(
                        "chunklet write scheduler cannot change during meta-only to full upgrade"
                            .into(),
                    ));
                }
                Some(existing)
            }
            (Some(_), None) => {
                return Err(OnyxError::Config(
                    "chunklet write scheduler cannot be disabled during meta-only to full upgrade"
                        .into(),
                ));
            }
            (None, Some(_)) if meta.chunklet_pool().is_some() => {
                return Err(OnyxError::Config(
                    "cannot enable chunklet write scheduler after an unscheduled meta-LD open; restart directly in full mode"
                        .into(),
                ));
            }
            (None, configured) => configured,
        };
        let (device, lv3_ck_backend) =
            Self::acquire_lv3_device(config, &chunklet_pool, &chunklet_io_scheduler)?;
        let device_size = device.size();

        // Validate / format LV3 superblock
        match superblock::read_superblock(device.as_ref())? {
            Some(sb) => {
                if sb.device_size_bytes != device_size {
                    return Err(OnyxError::Config(format!(
                        "LV3 superblock device_size {} != actual {}",
                        sb.device_size_bytes, device_size
                    )));
                }
                tracing::info!(
                    uuid = sb.uuid_string(),
                    version = sb.version,
                    "LV3 superblock validated (upgrade)"
                );
            }
            None => {
                let mut block0 = [0u8; 4096];
                device.read_at(&mut block0, 0)?;
                if block0.iter().all(|&b| b == 0) {
                    tracing::info!("fresh LV3 device — formatting (upgrade)");
                    superblock::format_device(device.as_ref())?;
                } else {
                    return Err(OnyxError::Config(
                        "LV3 block 0 has data but invalid superblock (magic/CRC/version failed)"
                            .into(),
                    ));
                }
            }
        }

        let io_engine = Self::build_io_engine(device.clone(), &config.storage, metrics.clone())?;
        durability::flush_lv3_before_metadb(&meta, &io_engine);

        // Space allocator
        // The allocator addresses PBAs through the IoEngine's `pba_offset`
        // (= RESERVED_BLOCKS): device block = pba + pba_offset. So it must be
        // built with the io-ADDRESSABLE capacity (raw device minus the reserved
        // offset), not the raw device size — otherwise the top RESERVED_BLOCKS
        // PBAs would translate past the device end and a boundary write (esp. a
        // multi-block full-stripe write) fails with chunklet "IO out of range".
        let allocator = Arc::new(SpaceAllocator::new_with_regions(
            device_size
                .saturating_sub(crate::types::RESERVED_BLOCKS * crate::types::BLOCK_SIZE as u64),
            config.buffer.shards,
            config.storage.allocator_regions,
        ));
        allocator.set_stripe_geometry(io_engine.stripe_blocks(), io_engine.stripe_phase());
        allocator.set_stripe_refill_run_stripes(config.storage.stripe_refill_run_stripes);
        allocator.set_stripe_refill_width_bias(config.storage.stripe_refill_width_bias);
        allocator.set_lane_affine_regions(config.storage.lane_affine_regions);
        Self::apply_stripe_run_tuning(config, io_engine.stripe_blocks());
        allocator.rebuild_from_metadata(&meta)?;

        // Write buffer pool (with shard migration if needed)
        let buffer_pool = Self::open_buffer_pool(
            config,
            &chunklet_pool,
            &chunklet_io_scheduler,
            &meta,
            &lifecycle,
            &allocator,
            &io_engine,
            &metrics,
        )?;

        // LV3 read pool — needed by the flusher's dedup verify-on-hit
        // path. Built before the flusher so the read pool is wired up
        // by the time the dedup workers spawn.
        let read_pool = Self::build_read_pool(config, &device, metrics.clone())?;

        // Background flusher
        let flusher = BufferFlusher::start_with_metrics(
            buffer_pool.clone(),
            meta.clone(),
            lifecycle.clone(),
            allocator.clone(),
            io_engine.clone(),
            read_pool.clone(),
            &config.flush,
            &config.dedup,
            metrics.clone(),
        );

        let pba_lifecycle = flusher.pba_lifecycle();

        // Zone manager — reuses the read_pool built above for the
        // flusher's dedup verify path.
        let zone_manager = Arc::new(ZoneManager::new_full(
            config.engine.zone_count,
            config.engine.zone_size_blocks,
            meta.clone(),
            buffer_pool.clone(),
            io_engine.clone(),
            metrics.clone(),
            Some(allocator.clone()),
            Some(pba_lifecycle.clone()),
            read_pool.clone(),
        )?);

        // Stage-4 fold: cold-tail channel (see the full-open path). (None,
        // None) ⇒ legacy paths.
        let (cold_tail_tx, cold_tail_rx) = build_cold_tail_fold_channel(&config, &read_pool);

        // Shared heat map (GC refreshes it; dedup scanner reads it for §6 orphan
        // reclaim). See the full-open path.
        let heat = build_heat_map(&config.gc, &allocator);
        let scanner_heat = config.gc.heat_enabled.then(|| heat.clone());
        // Stage-5 per-PBA orphan-reclaim bitmap (None unless per-PBA mode on).
        let ref_bitmap = build_ref_bitmap(
            &config.gc,
            &config.dedup,
            &allocator,
            meta.rc_authoritative_reclaim(),
        );

        // Dedup scanner
        let dedup_scanner = if config.dedup.enabled {
            Some(DedupScanner::start_with_metrics(
                metrics.clone(),
                meta.clone(),
                io_engine.clone(),
                allocator.clone(),
                lifecycle.clone(),
                buffer_pool.clone(),
                flusher.candidate_cache(),
                read_pool.clone(),
                cold_tail_rx,
                scanner_heat,
                ref_bitmap.clone(),
                pba_lifecycle.clone(),
                config.dedup.clone(),
            ))
        } else {
            None
        };

        // GC runner. It always runs the physical retired-PBA reclaimer;
        // `gc.enabled` only gates rewrite scanning.
        let defragger = Arc::new(crate::gc::defrag::Defragger::new());
        let gc_runner = Some(GcRunner::start_with_defragger(
            metrics.clone(),
            meta.clone(),
            io_engine.clone(),
            buffer_pool.clone(),
            lifecycle.clone(),
            allocator.clone(),
            heat.clone(),
            ref_bitmap,
            cold_tail_tx,
            pba_lifecycle.clone(),
            defragger.clone(),
            config.gc.clone(),
        ));
        let defrag_runner = Some(DefragRunner::start(
            defragger,
            allocator.clone(),
            metrics.clone(),
            config.gc.clone(),
        ));
        let heat = config.gc.heat_enabled.then_some(heat);

        // Heartbeat writer
        let heartbeat_writer = if config.ha.enabled {
            Some(Self::build_heartbeat_writer(
                device.clone(),
                config.ha.node_id,
                std::time::Duration::from_millis(config.ha.heartbeat_interval_ms),
                &config.storage,
            )?)
        } else {
            None
        };

        tracing::info!("onyx engine upgraded to full mode");

        let watermark = DurabilityWatermarkHandle::start(
            meta.clone(),
            io_engine.clone(),
            buffer_pool.clone(),
            buffer_pool.durable_seq_handle(),
            config.meta.checkpoint_interval(),
            config.meta.flush_dirty_pages_threshold,
            config.meta.checkpoint_ring_fill_pct,
        );
        let deletions = Deletions::new(&meta, Some(&pba_lifecycle));
        deletions.resume();
        let lineage_drain = LineageFreedPbaDrainHandle::start(
            meta.clone(),
            pba_lifecycle.clone(),
            std::time::Duration::from_millis(100),
        );

        let chunklet_watchdog = Self::build_chunklet_watchdog(&chunklet_pool, config, &metrics);
        let chunklet_isolation = Self::build_chunklet_isolation(&chunklet_pool, config);
        let free_space = FreeSpace {
            allocator: allocator.clone(),
            io: io_engine.clone(),
            metrics: metrics.clone(),
        };
        let chunklet_discard = Self::start_discard(&chunklet_pool, config, free_space);
        let disk_health = DiskHealthMonitor::start(chunklet_pool.as_ref());
        let lv3 = |pool: &Arc<onyx_chunklet::Pool>, ld_id| Lv3 {
            pool: pool.clone(),
            ld_id,
            meta: meta.clone(),
            allocator: allocator.clone(),
            io: io_engine.clone(),
            metrics: metrics.clone(),
        };
        let chunklet_scrub = Self::start_scrub_of_lv3(&chunklet_pool, config, lv3)?;

        Ok(Self {
            meta,
            io_engine: Some(io_engine),
            allocator: Some(allocator),
            buffer_pool: Some(buffer_pool),
            flusher: Mutex::new(Some(flusher)),
            gc_runner: Mutex::new(gc_runner),
            defrag_runner: Mutex::new(defrag_runner),
            dedup_scanner: Mutex::new(dedup_scanner),
            chunklet_watchdog: Mutex::new(chunklet_watchdog),
            chunklet_isolation: Mutex::new(chunklet_isolation),
            chunklet_discard: Mutex::new(chunklet_discard),
            chunklet_scrub,
            disk_health,
            heartbeat_writer: Mutex::new(heartbeat_writer),
            durability_watermark: Mutex::new(Some(watermark)),
            lineage_drain: Mutex::new(Some(lineage_drain)),
            deletions,
            read_pool,
            zone_manager: Some(zone_manager),
            live_handles: Mutex::new(Vec::new()),
            restoring: Mutex::new(HashSet::new()),
            lifecycle,
            metrics,
            heat,
            usage_cache: dashmap::DashMap::new(),
            generation_clock: AtomicU64::new(generation_clock),
            lv3_ck_backend,
            chunklet_io_scheduler,
            config: config.clone(),
            shutdown_done: Mutex::new(false),
            shutdown_incomplete: Mutex::new(None),
        })
    }

    /// Update GC config on a running engine (hot-reload). Both defrag halves are
    /// gated by the same trigger latch and knobs, so the resident defragger gets
    /// the same config.
    pub fn update_gc_config(&self, config: crate::gc::config::GcConfig) {
        if let Some(defrag) = self.defrag_runner.lock().unwrap().as_ref() {
            defrag.update_config(config.clone());
        }
        if let Some(gc) = self.gc_runner.lock().unwrap().as_ref() {
            gc.update_config(config);
        }
    }

    /// Update dedup scanner config on a running engine (hot-reload).
    pub fn update_dedup_config(&self, config: crate::dedup::config::DedupConfig) {
        if let Some(scanner) = self.dedup_scanner.lock().unwrap().as_ref() {
            scanner.update_config(config);
        }
    }

    /// Whether the engine is in full IO mode (not meta-only / standby).
    pub fn is_full_mode(&self) -> bool {
        self.zone_manager.is_some()
    }

    /// Access the MetaStore (for advanced use / testing).
    pub fn meta(&self) -> &Arc<MetaStore> {
        &self.meta
    }

    /// Access the ZoneManager (for frontends like ublk).
    pub fn zone_manager(&self) -> Option<&Arc<ZoneManager>> {
        self.zone_manager.as_ref()
    }

    /// Access the WriteBufferPool (for testing / inspection).
    pub fn buffer_pool(&self) -> Option<&Arc<WriteBufferPool>> {
        self.buffer_pool.as_ref()
    }

    /// Access the IoEngine (for testing / inspection).
    pub fn io_engine(&self) -> Option<&Arc<IoEngine>> {
        self.io_engine.as_ref()
    }

    /// Access the SpaceAllocator (for testing / inspection).
    pub fn allocator(&self) -> Option<&Arc<SpaceAllocator>> {
        self.allocator.as_ref()
    }

    pub fn metrics_snapshot(&self) -> EngineMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn volume_metrics_snapshot(&self) -> Vec<(String, crate::metrics::VolumeMetricsSnapshot)> {
        self.metrics.volume_metrics_snapshot()
    }

    /// The shared chunklet pool handle when running on the chunklet backend,
    /// `None` on the file backend. Reaches it through `MetaStore`, which owns
    /// the single `Pool::open` (all three role LDs derive from it), so online
    /// operator ops (`chunklet_ops`) act on the same pool the engine serves IO
    /// from rather than a second, superblock-tearing open.
    pub fn chunklet_pool(&self) -> Option<Arc<onyx_chunklet::Pool>> {
        self.meta.chunklet_pool()
    }

    /// Online-extend a chunklet role LD by `additional_rows` and propagate the
    /// new capacity into the live engine — no restart. `role` is `"lv3"` or
    /// `"meta"`:
    /// - **lv3**: `extend_ld` → `open_ld` → `swap_ld` the shared backend →
    ///   `SpaceAllocator::grow_capacity` (new dense PBAs at the top) → rewrite
    ///   the LV3 superblock's `device_size_bytes` so the next boot's size check
    ///   matches the grown LD.
    /// - **meta**: `extend_ld` → `open_ld` → `MetaStore::grow_meta_capacity`
    ///   (swap + OMET superblock rewrite + metadb page-device widen, clearing any
    ///   `CapacityExhausted`).
    ///
    /// Returns the new LD capacity in bytes. `extend_ld` holds only the LD read
    /// lock, so live IO continues; the extra rows are additive (old rows/parity
    /// untouched).
    /// Switch LV3's chunklet key locks between exact ranges and hashed buckets
    /// (`chunklet.lv3_exact_locks`). Returns the previous mode. Quiesces LV3 for
    /// the instant of the switch (chunklet takes the LD's `io_lock` for write).
    pub fn set_lv3_exact_locks(&self, exact: bool) -> OnyxResult<bool> {
        let pool = self
            .chunklet_pool()
            .ok_or_else(|| OnyxError::Config("chunklet backend not enabled".into()))?;
        let id = self.config.chunklet.lv3_ld_id.as_deref().ok_or_else(|| {
            OnyxError::Config("[chunklet] lv3_ld_id is not configured".into())
        })?;
        let ld_id = onyx_chunklet::ops::parse_ld_id(id)?;
        crate::chunklet_pool::set_lv3_exact_locks(&pool, ld_id, exact)
    }

    /// Switch `chunklet.meta_exact_locks` on the running engine. Returns the
    /// previous mode.
    pub fn set_meta_exact_locks(&self, exact: bool) -> OnyxResult<bool> {
        let (pool, ld_id) = self.meta_ld()?;
        crate::chunklet_pool::set_meta_exact_locks(&pool, ld_id, exact)
    }

    /// The metadata LD's `(range, stripe)` lock census.
    pub fn meta_lock_contention(
        &self,
    ) -> OnyxResult<(onyx_chunklet::LockContentionStats, onyx_chunklet::LockContentionStats)> {
        let (pool, ld_id) = self.meta_ld()?;
        pool.lock_contention_of(ld_id)
            .ok_or_else(|| OnyxError::Config(format!("chunklet pool has no LD {ld_id}")))
    }

    fn meta_ld(&self) -> OnyxResult<(Arc<onyx_chunklet::Pool>, onyx_chunklet::types::LdId)> {
        let pool = self
            .chunklet_pool()
            .ok_or_else(|| OnyxError::Config("chunklet backend not enabled".into()))?;
        let id = self.config.chunklet.meta_ld_id.as_deref().ok_or_else(|| {
            OnyxError::Config("[chunklet] meta_ld_id is not configured".into())
        })?;
        Ok((pool, onyx_chunklet::ops::parse_ld_id(id)?))
    }

    /// Whether writes are compressed on their way into the log
    /// (`buffer.compress_log`); `None` without a write buffer.
    pub fn compress_log(&self) -> Option<bool> {
        self.buffer_pool.as_ref().map(|pool| pool.compress_log())
    }

    pub fn set_compress_log(&self, enabled: bool) {
        if let Some(pool) = &self.buffer_pool {
            pool.set_compress_log(enabled);
        }
    }

    /// Whether writes into a nearly full log are let in at the speed at which space comes
    /// back (`buffer.pace_log_space`); `None` without a write buffer.
    pub fn pace_log_space(&self) -> Option<bool> {
        self.buffer_pool.as_ref().map(|pool| pool.pace_log_space())
    }

    pub fn set_pace_log_space(&self, enabled: bool) {
        if let Some(pool) = &self.buffer_pool {
            pool.set_pace_log_space(enabled);
        }
    }

    /// Whether compressed units are made to fill a stripe
    /// (`flush.compress_fill_stripe`); `None` without a running flusher.
    pub fn compress_fill_stripe(&self) -> Option<bool> {
        let flusher = self.flusher.lock().unwrap();
        flusher.as_ref().map(BufferFlusher::compress_fill_stripe)
    }

    /// Takes effect with the next unit; what is on disk stays as it is.
    pub fn set_compress_fill_stripe(&self, enabled: bool) {
        if let Some(flusher) = self.flusher.lock().unwrap().as_ref() {
            flusher.set_compress_fill_stripe(enabled);
        }
    }

    /// LV3's `(range, stripe)` lock census, `None` without a chunklet LV3.
    pub fn lv3_lock_contention(
        &self,
    ) -> Option<(onyx_chunklet::LockContentionStats, onyx_chunklet::LockContentionStats)> {
        let pool = self.chunklet_pool()?;
        let id = self.config.chunklet.lv3_ld_id.as_deref()?;
        pool.lock_contention_of(onyx_chunklet::ops::parse_ld_id(id).ok()?)
    }

    pub fn chunklet_extend(&self, role: &str, additional_rows: u16) -> OnyxResult<u64> {
        let pool = self
            .chunklet_pool()
            .ok_or_else(|| OnyxError::Config("chunklet backend not enabled".into()))?;
        match role {
            "lv3" => {
                let id_str = self.config.chunklet.lv3_ld_id.as_deref().ok_or_else(|| {
                    OnyxError::Config("[chunklet] lv3_ld_id is not configured".into())
                })?;
                let ld_id = onyx_chunklet::ops::parse_ld_id(id_str)?;
                let new_cap = pool.extend_ld(ld_id, additional_rows)?;
                let new_ld = pool.open_ld(ld_id)?;
                let backend = self.lv3_ck_backend.as_ref().ok_or_else(|| {
                    OnyxError::Config("LV3 is not on a chunklet LD (cannot online-extend)".into())
                })?;
                backend.swap_ld(new_ld);
                if let Some(alloc) = &self.allocator {
                    // Same io-addressable transform the allocator was built with.
                    let io_addressable = new_cap.saturating_sub(
                        crate::types::RESERVED_BLOCKS * crate::types::BLOCK_SIZE as u64,
                    );
                    alloc.grow_capacity(io_addressable)?;
                }
                if let Some(mut sb) = superblock::read_superblock(backend.as_ref())? {
                    sb.device_size_bytes = new_cap;
                    sb.update_crc();
                    superblock::write_superblock(backend.as_ref(), &sb)?;
                }
                tracing::info!(
                    role = "lv3",
                    additional_rows,
                    new_cap,
                    "chunklet online extend complete"
                );
                Ok(new_cap)
            }
            "meta" => {
                let id_str = self.config.chunklet.meta_ld_id.as_deref().ok_or_else(|| {
                    OnyxError::Config("[chunklet] meta_ld_id is not configured".into())
                })?;
                let ld_id = onyx_chunklet::ops::parse_ld_id(id_str)?;
                let new_cap = pool.extend_ld(ld_id, additional_rows)?;
                let new_ld = pool.open_ld(ld_id)?;
                self.meta.grow_meta_capacity(new_ld)?;
                tracing::info!(
                    role = "meta",
                    additional_rows,
                    new_cap,
                    "chunklet online extend complete"
                );
                Ok(new_cap)
            }
            other => Err(OnyxError::Config(format!(
                "unknown chunklet extend role '{other}' (use 'lv3' or 'meta'; \
                 lv2/buffer online-extend is not supported)"
            ))),
        }
    }

    pub fn status_snapshot(&self) -> OnyxResult<EngineStatusSnapshot> {
        let contiguity = self
            .allocator
            .as_ref()
            .map(|alloc| alloc.contiguity_stats());
        let dedup_migration = self.meta.dedup_migration_status();
        let chunklet_pool = self.meta.chunklet_pool();
        let chunklet_pd_io_scheduler = chunklet_pool
            .as_ref()
            .and_then(|pool| pool.io_scheduler_snapshot())
            .map(Into::into);
        let chunklet_io_execution = chunklet_pool
            .as_ref()
            .and_then(|pool| pool.io_execution_snapshot())
            .map(Into::into);
        // Process-global counters, so they only mean anything when a chunklet
        // pool is actually carrying the write path.
        let chunklet_write_path = chunklet_pool
            .as_ref()
            .map(|_| onyx_chunklet::write_path_stats().into());
        let mut chunklet_lock_contention = Vec::new();
        if let Some(pool) = chunklet_pool.as_ref() {
            let roles = [
                ("lv3", &self.config.chunklet.lv3_ld_id),
                ("lv2", &self.config.chunklet.lv2_ld_id),
                ("meta", &self.config.chunklet.meta_ld_id),
            ];
            for (role, id) in roles {
                let Some(ld_id) = id
                    .as_deref()
                    .and_then(|id| onyx_chunklet::ops::parse_ld_id(id).ok())
                else {
                    continue;
                };
                if let Some((range, stripe)) = pool.lock_contention_of(ld_id) {
                    chunklet_lock_contention.push(ChunkletLockContentionSnapshot::new(
                        role, "range", range,
                    ));
                    chunklet_lock_contention.push(ChunkletLockContentionSnapshot::new(
                        role, "stripe", stripe,
                    ));
                }
            }
        }
        Ok(EngineStatusSnapshot {
            mode: if self.zone_manager.is_some() {
                "active".to_string()
            } else {
                "standby".to_string()
            },
            volume_count: self.meta.list_volumes()?.len(),
            live_handle_count: self
                .live_handles
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, flag)| flag.strong_count() > 0)
                .count(),
            zone_count: self.zone_manager.as_ref().map(|zm| zm.zone_count()),
            buffer_pending_entries: self.buffer_pool.as_ref().map(|pool| pool.pending_count()),
            buffer_fill_pct: self.buffer_pool.as_ref().map(|pool| pool.fill_percentage()),
            buffer_physical_fill_pct: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.physical_fill_percentage()),
            buffer_next_seq: self.buffer_pool.as_ref().map(|pool| pool.next_sequence()),
            buffer_applied_frontier: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.applied_frontier()),
            buffer_durable_seq: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.durable_sequence()),
            metadb_durable_buffer_seq: self.meta.durable_buffer_applied_watermark(),
            buffer_payload_memory_bytes: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.payload_memory_bytes()),
            buffer_payload_memory_limit_bytes: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.payload_memory_limit_bytes()),
            chunklet_io_scheduler: self
                .chunklet_io_scheduler
                .as_ref()
                .map(|scheduler| scheduler.snapshot()),
            chunklet_pd_io_scheduler,
            chunklet_io_execution,
            chunklet_write_path,
            chunklet_lock_contention,
            chunklet_recovery: chunklet_pool
                .as_ref()
                .map(|pool| ChunkletRecoverySnapshot::of(pool)),
            chunklet_scrub: self.chunklet_scrub.as_ref().map(ChunkletScrub::snapshot),
            lv3_room: self.buffer_pool.as_ref().and_then(|pool| pool.room_snapshot()),
            disk_health: self.disk_health.snapshot(),
            metadb_memory: self.meta.memory_stats().ok(),
            buffer_shards: self
                .buffer_pool
                .as_ref()
                .map(|pool| pool.shard_snapshots())
                .unwrap_or_default(),
            allocator_free_blocks: self
                .allocator
                .as_ref()
                .map(|alloc| alloc.free_block_count()),
            allocator_total_blocks: self
                .allocator
                .as_ref()
                .map(|alloc| alloc.total_block_count()),
            allocator_free_extents: contiguity.map(|c| c.free_extents),
            allocator_largest_run_blocks: contiguity.map(|c| c.largest_run_blocks as u64),
            allocator_stripe_capable_blocks: contiguity.and_then(|c| c.stripe_capable_blocks),
            allocator_free_blocks_in_set: contiguity.map(|c| c.free_blocks_in_set),
            allocator_stripe_reserve_blocks: contiguity.map(|c| c.stripe_reserve_blocks),
            allocator_quarantine_target_blocks: contiguity.map(|c| c.quarantine_target_blocks),
            allocator_quarantine_free_blocks: contiguity.map(|c| c.quarantine_free_blocks),
            allocator_supply: self.allocator.as_ref().map(|alloc| alloc.supply_stats()),
            allocator_regions: self.allocator.as_ref().map(|alloc| alloc.region_stats()),
            free_lock: self
                .allocator
                .as_ref()
                .map(|alloc| alloc.free_lock_stats()),
            retired_lock: self
                .allocator
                .as_ref()
                .map(|alloc| alloc.retired_lock_stats()),
            heat: self.heat.as_ref().map(|h| h.cached_summary()),
            meta_fenced: self
                .buffer_pool
                .as_ref()
                .and_then(|pool| pool.meta_fence_reason().map(str::to_string)),
            panicked_threads: crate::panics::summary(),
            // chunklet topology/health: read-only `pool.metrics()` (holds only
            // `state.read()`, safe against live IO). None on the file backend or
            // if the metrics read errors — status must never fail on it.
            chunklet: chunklet_pool
                .and_then(|pool| pool.metrics().ok())
                .map(|m| onyx_chunklet::ops::PoolSnapshot::from_metrics(&m)),
            dedup_cuckoo_buckets: dedup_migration.new_bucket_count,
            dedup_resize_growing: dedup_migration.growing,
            dedup_resize_old_buckets: dedup_migration.old_bucket_count,
            metrics: self.metrics.snapshot(),
        })
    }

    pub fn status_report(&self) -> OnyxResult<String> {
        Ok(self.status_snapshot()?.render_text())
    }
}

impl Drop for OnyxEngine {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Build the adaptive-reclaim heat map for the GC runner. When the refresh is
/// disabled we still hand the runner a valid handle, but size it to a single
/// bucket so it allocates essentially nothing (the refresh step is gated off at
/// runtime, and the engine stores `None` so status reports no heat section).
fn build_heat_map(gc: &crate::gc::config::GcConfig, allocator: &Arc<SpaceAllocator>) -> HeatMap {
    if !gc.heat_enabled {
        return HeatMap::new(0, gc.heat_bucket_size_blocks);
    }
    let hm = HeatMap::new(allocator.total_block_count(), gc.heat_bucket_size_blocks);
    tracing::info!(
        buckets = hm.n_buckets(),
        memory_mib = hm.memory_bytes() / (1024 * 1024),
        bucket_blocks = hm.bucket_size_blocks(),
        total_pbas = hm.total_pbas(),
        "heat map: adaptive-reclaim refresh enabled (observe-only)"
    );
    hm
}

/// Build the Stage-5 per-PBA referenced bitmap, or `None` when per-PBA orphan
/// reclaim is off or refcounts are authoritative (then `dedup::orphans` decides
/// from the refcounts, without a bitmap). Returning `None` allocates nothing — the GC writer and dedup
/// reader stay on the §6 region-selector path. Only built when the heat refresh
/// is on (the bitmap rides the heat sweep's live-L2P walk), orphan reclaim is
/// enabled, and the per-PBA selector flag is set. Sized from device capacity ×
/// (K+1) snapshots; logs the projected resident footprint like `build_heat_map`.
fn build_ref_bitmap(
    gc: &crate::gc::config::GcConfig,
    dedup: &crate::dedup::config::DedupConfig,
    allocator: &Arc<SpaceAllocator>,
    rc_authoritative: bool,
) -> Option<RefBitmap> {
    if rc_authoritative
        || !(gc.heat_enabled && dedup.orphan_reclaim_enabled && dedup.orphan_reclaim_per_pba)
    {
        return None;
    }
    let k = dedup.orphan_reclaim_clean_sweeps.clamp(1, 4) as usize;
    let rb = RefBitmap::new(allocator.total_block_count(), k);
    tracing::info!(
        total_pbas = rb.total_pbas(),
        clean_sweeps = rb.k(),
        snapshot_mib = (rb.n_words() * 8) / (1024 * 1024),
        projected_resident_mib = rb.projected_resident_bytes() / (1024 * 1024),
        "dedup: Stage-5 per-PBA orphan-reclaim bitmap enabled"
    );
    Some(rb)
}

/// Stage-4 fold: build the cold-tail channel that lets the GC heat-refresh
/// walk feed cold candidates to the dedup scanner, eliminating the scanner's
/// own duplicate live-L2P traversal (`docs/adaptive-reclaim-heatmap.md`
/// Stage 4). Returns `(producer, consumer)` endpoints when the fold is
/// enabled, else `(None, None)` — which leaves both subsystems on their
/// legacy paths (zero behavior change). The fold requires:
///   - `gc.heat_fold_cold_tail_enabled` (the flag),
///   - `gc.heat_enabled` (there must be a heat walk to ride),
///   - a configured `ReadPool` (cold-tail's LV3 reads are batched through it),
///   - `dedup.enabled` (there is a scanner to consume the channel).
fn build_cold_tail_fold_channel(
    config: &OnyxConfig,
    read_pool: &Option<Arc<ReadPool>>,
) -> (
    Option<crossbeam_channel::Sender<crate::dedup::ColdTailTarget>>,
    Option<crossbeam_channel::Receiver<crate::dedup::ColdTailTarget>>,
) {
    let enabled = config.gc.heat_fold_cold_tail_enabled
        && config.gc.heat_enabled
        && config.dedup.enabled
        && read_pool.is_some();
    if !enabled {
        if config.gc.heat_fold_cold_tail_enabled {
            tracing::info!(
                heat_enabled = config.gc.heat_enabled,
                dedup_enabled = config.dedup.enabled,
                read_pool = read_pool.is_some(),
                "cold-tail fold requested but a prerequisite is off; running legacy paths"
            );
        }
        return (None, None);
    }
    let cap = config.gc.heat_fold_channel_capacity.max(1);
    let (tx, rx) = crossbeam_channel::bounded(cap);
    tracing::info!(
        capacity = cap,
        push_max_per_cycle = config.gc.heat_fold_push_max_per_cycle,
        "cold-tail fold enabled: dedup scanner drains the GC heat-refresh walk"
    );
    (Some(tx), Some(rx))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> OnyxConfig {
        // Every OnyxConfig field is `#[serde(default)]`, so an empty document
        // yields the all-defaults config.
        toml::from_str("").expect("empty toml -> all serde defaults")
    }

    #[test]
    fn page_pool_cap_is_an_eighth_of_the_page_cache_with_a_1gib_floor() {
        const GIB: usize = 1 << 30;
        let mut meta = default_config().meta;
        meta.block_cache_mb = 32 * 1024;
        assert_eq!(OnyxEngine::page_pool_cap_bytes(&meta), 4 * GIB);
        meta.block_cache_mb = 2 * 1024;
        assert_eq!(OnyxEngine::page_pool_cap_bytes(&meta), GIB, "the floor");
        meta.page_pool_max_free_bytes = 512 << 20;
        assert_eq!(OnyxEngine::page_pool_cap_bytes(&meta), 512 << 20, "explicit config wins");
    }

    #[test]
    fn dedup_enabled_without_read_pool_is_rejected() {
        let mut cfg = default_config();
        cfg.dedup.enabled = true;
        cfg.storage.read_pool_workers = 0;
        assert!(
            OnyxEngine::validate_dedup_read_pool(&cfg).is_err(),
            "dedup + no read pool must be refused (trust-hash mode is unsafe)"
        );
    }

    #[test]
    fn dedup_enabled_with_read_pool_is_ok() {
        let mut cfg = default_config();
        cfg.dedup.enabled = true;
        cfg.storage.read_pool_workers = 4;
        assert!(OnyxEngine::validate_dedup_read_pool(&cfg).is_ok());
    }

    #[test]
    fn dedup_disabled_without_read_pool_is_ok() {
        let mut cfg = default_config();
        cfg.dedup.enabled = false;
        cfg.storage.read_pool_workers = 0;
        assert!(OnyxEngine::validate_dedup_read_pool(&cfg).is_ok());
    }

    #[test]
    fn chunklet_write_scheduler_requires_complete_shares() {
        let mut cfg = default_config();
        cfg.chunklet.enabled = true;
        cfg.chunklet.write_max_active = 24;
        cfg.chunklet.write_foreground_active = 9;
        cfg.chunklet.write_lv3_active = 6;
        cfg.chunklet.write_meta_active = 10;
        assert!(OnyxEngine::configured_chunklet_io_scheduler(&cfg).is_err());

        cfg.chunklet.write_meta_active = 9;
        let scheduler = OnyxEngine::configured_chunklet_io_scheduler(&cfg)
            .unwrap()
            .unwrap();
        let snapshot = scheduler.snapshot();
        assert_eq!(snapshot.total_limit, 24);
        assert_eq!(snapshot.foreground_reserved, 9);
        assert_eq!(snapshot.lv3_reserved, 6);
        assert_eq!(snapshot.meta_reserved, 9);
    }

    #[test]
    fn chunklet_write_scheduler_is_disabled_only_when_all_knobs_are_zero() {
        let mut cfg = default_config();
        assert!(OnyxEngine::configured_chunklet_io_scheduler(&cfg)
            .unwrap()
            .is_none());
        cfg.chunklet.write_lv3_active = 1;
        assert!(OnyxEngine::configured_chunklet_io_scheduler(&cfg).is_err());
    }

    #[test]
    fn live_handle_registry_does_not_retain_disconnected_sessions() {
        let mut handles = LiveHandleRegistry::new();

        for _ in 0..128 {
            let alive = Arc::new(AtomicBool::new(true));
            let observer = Arc::downgrade(&alive);
            register_live_handle(&mut handles, "bench", &alive);
            assert_eq!(handles.len(), 1);
            drop(alive);
            assert!(observer.upgrade().is_none());
        }

        let active = Arc::new(AtomicBool::new(true));
        register_live_handle(&mut handles, "bench", &active);
        assert_eq!(handles.len(), 1, "expired session entries must be pruned");

        let other = Arc::new(AtomicBool::new(true));
        register_live_handle(&mut handles, "other", &other);
        invalidate_live_handles_in(&mut handles, "bench");
        assert!(!active.load(Ordering::Acquire));
        assert!(other.load(Ordering::Acquire));
    }

    /// A volume "source" with the snapshot "s", which has 7 in its first block, and an empty "v".
    fn small_engine() -> (tempfile::TempDir, OnyxEngine) {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, size: u64| {
            let path = dir.path().join(name);
            std::fs::File::create(&path).unwrap().set_len(size).unwrap();
            Some(path)
        };
        let mut config = default_config();
        config.meta.path = Some(dir.path().join("meta"));
        config.storage.data_device = file("data", 64 << 20);
        config.buffer.device = file("log", 4096 + (16 << 20));
        config.buffer.capacity_mb = 16;
        config.buffer.shards = 1;
        config.gc.enabled = false;
        let engine = OnyxEngine::open(&config).unwrap();
        for name in ["source", "v"] {
            engine.create_volume(name, 1 << 20, CompressionAlgo::None).unwrap();
        }
        engine.open_volume("source").unwrap().write(0, &[7; 4096]).unwrap();
        engine.create_snapshot("source", "s").unwrap();
        (dir, engine)
    }

    /// The old device goes by the name, so it must have been told to stop by then.
    #[test]
    fn nobody_gets_the_name_of_a_deleted_volume_before_its_device_is_stopping() {
        let (_dir, engine) = small_engine();
        let engine = &engine;
        let create = || engine.create_volume("v", 1 << 20, CompressionAlgo::None).map(|_| ());
        let clone = || engine.clone_snapshot("source", "s", "v").map(|_| ());
        for take_name in [&create as &(dyn Fn() -> OnyxResult<()> + Sync), &clone] {
            std::thread::scope(|scope| {
                let (done, taken) = std::sync::mpsc::channel();
                let deleted = engine.delete_volume_with("v", || {
                    scope.spawn(move || done.send(take_name()).unwrap());
                    let early = taken.recv_timeout(std::time::Duration::from_millis(200));
                    assert!(early.is_err(), "{early:?}");
                    move || taken.recv().unwrap().unwrap()
                });
                deleted.unwrap();
            });
        }
        assert!(engine.clone_snapshot("source", "s", "source").is_err());
        engine.shutdown().unwrap();
    }

    /// Discards wait for a snapshot that is being made. Those of a volume that is deleted
    /// meanwhile must not be done on the next one with its name.
    #[test]
    fn a_discard_that_waits_for_a_snapshot_goes_with_its_volume() {
        let (_dir, engine) = small_engine();
        let old = engine.open_volume("v").unwrap();
        let hold = engine.buffer_pool().unwrap().hold_writes("v");
        old.discard(0, 1 << 20).unwrap();
        engine.delete_volume("v").unwrap();
        let late = old.discard(0, 1 << 20);
        assert!(matches!(late, Err(OnyxError::VolumeDeleted(_))), "{late:?}");
        engine.clone_snapshot("source", "s", "v").unwrap();
        hold.release_writes();
        engine.discard_after_snapshot("v", &hold);
        drop(hold);
        let clone = engine.open_volume("v").unwrap();
        assert_eq!(clone.read(0, 4096).unwrap(), [7; 4096]);
        engine.shutdown().unwrap();
    }

    /// A deletion that comes while a volume gets its device has to find that device.
    #[test]
    fn a_volume_stays_until_its_device_is_registered() {
        let (_dir, engine) = small_engine();
        let engine = &engine;
        std::thread::scope(|scope| {
            let (done, deleted) = std::sync::mpsc::channel();
            let opened = engine.with_open_volume("v", |config, _| {
                assert_eq!(config.id.0, "v");
                scope.spawn(move || done.send(engine.delete_volume("v")).unwrap());
                let early = deleted.recv_timeout(std::time::Duration::from_millis(200));
                assert!(early.is_err(), "{early:?}");
                Ok(())
            });
            opened.unwrap();
            deleted.recv().unwrap().unwrap();
        });
        engine.shutdown().unwrap();
    }

    /// One that is smaller than a block as well as one of whole blocks.
    #[test]
    fn a_late_read_of_a_deleted_volume_gets_nothing_of_the_next_one() {
        let (_dir, engine) = small_engine();
        let old = engine.meta().get_volume(&VolumeId("v".into())).unwrap().unwrap();
        let ordinal = engine.meta().volume_ordinal_str("v").unwrap();
        engine.delete_volume("v").unwrap();
        engine.clone_snapshot("source", "s", "v").unwrap();
        let zones = engine.zone_manager().unwrap();
        for (offset, len) in [(0, 4096), (512, 512), (1024, 8192)] {
            let mut data = vec![0; len];
            let _ = zones.read_bytes("v", ordinal, offset, old.created_at, &mut data);
            assert!(data.iter().all(|byte| *byte == 0), "{len} bytes at {offset}");
        }
        let clone = engine.open_volume("v").unwrap();
        assert_eq!(clone.read(3584, 1024).unwrap(), [[7; 512], [0; 512]].concat());
        engine.shutdown().unwrap();
    }
}
