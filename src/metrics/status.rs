use std::fmt::Write;

use serde::Serialize;

use super::{BufferShardSnapshot, EngineMetricsSnapshot, MetaMemorySnapshot};
use crate::gc::heatmap::HeatSummary;

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletPdIoClassSnapshot {
    pub class: String,
    pub configured_min_blocks: u64,
    pub queued_blocks: u64,
    pub queued_blocks_max: u64,
    pub active_blocks: u64,
    pub active_blocks_max: u64,
    pub wait_events: u64,
    pub wait_ns: u64,
    pub wait_max_ns: u64,
    pub admission_events: u64,
    pub admitted_blocks: u64,
    pub borrow_events: u64,
    pub borrowed_blocks: u64,
    pub borrowed_blocks_max: u64,
    pub borrowed_blocks_total: u64,
    pub reclaim_events: u64,
    pub reclaimed_blocks: u64,
    pub completed_blocks: u64,
    pub error_blocks: u64,
    pub service_ns: u64,
    pub service_max_ns: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletPdIoPdSnapshot {
    pub pd_id: String,
    pub max_active_blocks: u64,
    pub total_queued_blocks: u64,
    pub total_queued_blocks_max: u64,
    pub total_active_blocks: u64,
    pub total_active_blocks_max: u64,
    pub flush_waiters: u64,
    pub flush_fenced: bool,
    pub classes: Vec<ChunkletPdIoClassSnapshot>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletPdIoSchedulerSnapshot {
    pub pds: Vec<ChunkletPdIoPdSnapshot>,
}

impl From<onyx_chunklet::io::SchedulerSnapshot> for ChunkletPdIoSchedulerSnapshot {
    fn from(snapshot: onyx_chunklet::io::SchedulerSnapshot) -> Self {
        Self {
            pds: snapshot
                .pds
                .into_iter()
                .map(|pd| ChunkletPdIoPdSnapshot {
                    pd_id: pd.pd_id.to_string(),
                    max_active_blocks: pd.max_active_blocks,
                    total_queued_blocks: pd.total_queued_blocks,
                    total_queued_blocks_max: pd.total_queued_blocks_max,
                    total_active_blocks: pd.total_active_blocks,
                    total_active_blocks_max: pd.total_active_blocks_max,
                    flush_waiters: pd.flush_waiters,
                    flush_fenced: pd.flush_fenced,
                    classes: pd
                        .classes
                        .into_iter()
                        .map(|class| ChunkletPdIoClassSnapshot {
                            class: chunklet_io_class_label(class.class).to_string(),
                            configured_min_blocks: class.configured_min_blocks,
                            queued_blocks: class.queued_blocks,
                            queued_blocks_max: class.queued_blocks_max,
                            active_blocks: class.active_blocks,
                            active_blocks_max: class.active_blocks_max,
                            wait_events: class.wait_events,
                            wait_ns: class.wait_ns,
                            wait_max_ns: class.wait_max_ns,
                            admission_events: class.admission_events,
                            admitted_blocks: class.admitted_blocks,
                            borrow_events: class.borrow_events,
                            borrowed_blocks: class.borrowed_blocks,
                            borrowed_blocks_max: class.borrowed_blocks_max,
                            borrowed_blocks_total: class.borrowed_blocks_total,
                            reclaim_events: class.reclaim_events,
                            reclaimed_blocks: class.reclaimed_blocks,
                            completed_blocks: class.completed_blocks,
                            error_blocks: class.error_blocks,
                            service_ns: class.service_ns,
                            service_max_ns: class.service_max_ns,
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletIoExecutionClassSnapshot {
    pub class: String,
    pub batches: u64,
    pub groups: u64,
    pub ops: u64,
    pub queue_wait_ns: u64,
    pub queue_wait_max_ns: u64,
    pub execute_ns: u64,
    pub execute_max_ns: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletIoExecutionSnapshot {
    pub enabled: bool,
    pub foreground_workers: usize,
    pub background_workers: usize,
    pub foreground_cpus: Vec<usize>,
    pub background_cpus: Vec<usize>,
    pub cpu_sets_disjoint: bool,
    pub classes: Vec<ChunkletIoExecutionClassSnapshot>,
}

/// chunklet's batched-write attribution (`onyx_chunklet::write_path`). Sums over
/// the process lifetime, so difference two `status` reads.
///
/// ⚠ The phases are per RAID6 BATCH while `lv3_batch`/`submit.io` on the onyx
/// side are per blocked REQUEST. `r6_total_ns / r6_batch_calls` is the number
/// that lines up with `lv3_io.write_batch_ns / write_batch_calls`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletWritePathSnapshot {
    /// `RuntimeLogicalDisk::write_many_at` — the wrapper OUTSIDE the RAID6
    /// ledger, covering every raid level. Box-measured 2026-08-14 as 23.84 of
    /// 54.22 ms per LV3 call (44 %) that no counter could see, because it was
    /// instrumented only as a `tracing::warn!`. `rt_total_ns - rt_inner_ns` is
    /// that gap; the four legs must cover it.
    pub rt_write_many_calls: u64,
    pub rt_write_many_keys: u64,
    pub rt_lifecycle_ns: u64,
    pub rt_key_build_ns: u64,
    pub rt_range_lock_ns: u64,
    pub rt_inner_ns: u64,
    pub rt_total_ns: u64,
    pub r6_batch_calls: u64,
    pub r6_batch_ops: u64,
    pub r6_batch_stripes: u64,
    pub r6_batch_serial_bails: u64,
    pub r6_plan_ns: u64,
    pub r6_lock_ns: u64,
    pub r6_read_ns: u64,
    pub r6_compute_ns: u64,
    pub r6_write_ns: u64,
    pub r6_total_ns: u64,
    pub r6_total_ns_max: u64,
    /// One entry per chunklet `IoClass`: LV2 (foreground), LV3 (drain_data),
    /// metadb (drain_meta), maintenance. Mixing them would report a merge factor
    /// and wave width belonging to no actual caller.
    pub submit: Vec<ChunkletSubmitClassSnapshot>,
}

/// One LD lock table's contention census (chunklet `LockContentionStats`).
///
/// Box-measured 2026-10-05 (QD256 randrw 70/30, aged pool): an LV3 batch write
/// spent ~62 of 101 ms per call in the OUTER `range_locks.write_keys` waiting on
/// other LV3 batches, after reads had stopped taking that lock. `same_group` vs
/// `alias` tells whether that is grouping granularity (neighbouring keys of two
/// batches share a 4 MiB group) or hash aliasing (different groups, one bucket):
/// they want opposite fixes, finer groups vs more buckets.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletLockContentionSnapshot {
    /// `lv3` / `lv2` / `meta`.
    pub role: String,
    /// `range` = the runtime wrapper's outer table; `stripe` = the inner table
    /// the RAID write paths and rebuild share.
    pub table: String,
    pub write_calls: u64,
    pub write_buckets: u64,
    pub same_group: u64,
    pub same_group_ns: u64,
    pub alias: u64,
    pub alias_ns: u64,
    pub reader: u64,
    pub reader_ns: u64,
    /// Exact mode: batched exclusive acquisitions that waited, and that wait.
    pub exact_waits: u64,
    pub exact_wait_ns: u64,
    pub exact_mode: bool,
}

impl ChunkletLockContentionSnapshot {
    pub fn new(role: &str, table: &str, s: onyx_chunklet::LockContentionStats) -> Self {
        Self {
            role: role.to_string(),
            table: table.to_string(),
            write_calls: s.write_calls,
            write_buckets: s.write_buckets,
            same_group: s.same_group,
            same_group_ns: s.same_group_ns,
            alias: s.alias,
            alias_ns: s.alias_ns,
            reader: s.reader,
            reader_ns: s.reader_ns,
            exact_waits: s.exact_waits,
            exact_wait_ns: s.exact_wait_ns,
            exact_mode: s.exact_mode,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletSubmitClassSnapshot {
    pub class: String,
    pub calls: u64,
    pub waves: u64,
    /// `io_uring_enter` calls spent waiting those waves out — the direct read on
    /// `uring_coalesced_wait`: ~`waves` when coalesced, ~`sqes` when every
    /// staggered NVMe completion gets its own wake.
    pub enters: u64,
    pub ops: u64,
    pub sqes: u64,
    pub bounce_bytes: u64,
    /// Bounce buffers allocated. `copy_ns / bounce_allocs` separates "the copy is
    /// slow" from "the allocation is slow".
    pub bounce_allocs: u64,
    /// `bounce_ns` split into its three mutually-exclusive parts: adjacency
    /// grouping, bounce alloc + copy, and building the per-SQE descriptors. Was
    /// one opaque counter until 2026-08-02, when the LV2 class measured 205
    /// µs/call — ~10x what a linear copy of `bounce_bytes` can explain.
    pub group_ns: u64,
    pub copy_ns: u64,
    pub build_ns: u64,
    pub bounce_ns: u64,
    pub wait_ns: u64,
    /// `uring-spin`: waits that found their CQEs while spinning (sleeps that
    /// never happened), waits that spun out the budget and slept anyway, and
    /// the time spent spinning (inside `wait_ns`). All zero while the class does
    /// not spin.
    pub spin_hits: u64,
    pub spin_misses: u64,
    pub spin_ns: u64,
}

impl From<onyx_chunklet::WritePathStats> for ChunkletWritePathSnapshot {
    fn from(s: onyx_chunklet::WritePathStats) -> Self {
        Self {
            rt_write_many_calls: s.rt_write_many_calls,
            rt_write_many_keys: s.rt_write_many_keys,
            rt_lifecycle_ns: s.rt_lifecycle_ns,
            rt_key_build_ns: s.rt_key_build_ns,
            rt_range_lock_ns: s.rt_range_lock_ns,
            rt_inner_ns: s.rt_inner_ns,
            rt_total_ns: s.rt_total_ns,
            r6_batch_calls: s.r6_batch_calls,
            r6_batch_ops: s.r6_batch_ops,
            r6_batch_stripes: s.r6_batch_stripes,
            r6_batch_serial_bails: s.r6_batch_serial_bails,
            r6_plan_ns: s.r6_plan_ns,
            r6_lock_ns: s.r6_lock_ns,
            r6_read_ns: s.r6_read_ns,
            r6_compute_ns: s.r6_compute_ns,
            r6_write_ns: s.r6_write_ns,
            r6_total_ns: s.r6_total_ns,
            r6_total_ns_max: s.r6_total_ns_max,
            submit: onyx_chunklet::io::IoClass::ALL
                .iter()
                .zip(s.submit.iter())
                .map(|(class, c)| ChunkletSubmitClassSnapshot {
                    class: chunklet_io_class_label(*class).to_string(),
                    calls: c.calls,
                    waves: c.waves,
                    enters: c.enters,
                    ops: c.ops,
                    sqes: c.sqes,
                    bounce_bytes: c.bounce_bytes,
                    bounce_allocs: c.bounce_allocs,
                    group_ns: c.group_ns,
                    copy_ns: c.copy_ns,
                    build_ns: c.build_ns,
                    bounce_ns: c.bounce_ns(),
                    wait_ns: c.wait_ns,
                    spin_hits: c.spin_hits,
                    spin_misses: c.spin_misses,
                    spin_ns: c.spin_ns,
                })
                .collect(),
        }
    }
}

impl From<onyx_chunklet::io::IoExecutionSnapshot> for ChunkletIoExecutionSnapshot {
    fn from(snapshot: onyx_chunklet::io::IoExecutionSnapshot) -> Self {
        Self {
            enabled: snapshot.enabled,
            foreground_workers: snapshot.foreground_workers,
            background_workers: snapshot.background_workers,
            foreground_cpus: snapshot.foreground_cpus,
            background_cpus: snapshot.background_cpus,
            cpu_sets_disjoint: snapshot.cpu_sets_disjoint,
            classes: snapshot
                .classes
                .into_iter()
                .map(|class| ChunkletIoExecutionClassSnapshot {
                    class: chunklet_io_class_label(class.class).to_string(),
                    batches: class.batches,
                    groups: class.groups,
                    ops: class.ops,
                    queue_wait_ns: class.queue_wait_ns,
                    queue_wait_max_ns: class.queue_wait_max_ns,
                    execute_ns: class.execute_ns,
                    execute_max_ns: class.execute_max_ns,
                })
                .collect(),
        }
    }
}

/// What moves members of the LDs, and whether a disk that fails could be replaced.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChunkletRecoverySnapshot {
    pub priority: String,
    /// `rebuild`, `rebalance`, or `idle`.
    pub work: String,
    /// Whether it makes room for user IO now.
    pub user_io_busy: bool,
    pub bytes_per_sec: u64,
    pub bytes_left: u64,
    /// Chunklets of one disk that would find no place on the others if it failed.
    pub short_chunklets: usize,
    /// Some sets have a member on every disk, so a failed one waits for a new disk.
    pub needs_new_disk: bool,
    /// Writes to RAID5/6 LDs first put down which stripes they are for.
    pub write_intents: bool,
    /// How many of those records were written, the time that took, their bytes on all disks,
    /// and how often a write had to wait for a free place.
    pub intent_records: u64,
    pub intent_ns: u64,
    pub intent_bytes: u64,
    pub intent_waits: u64,
    /// Of the stripes that a crash caught in a write, how many the open looked at and how many
    /// had wrong parity.
    pub crash_checked: u64,
    pub crash_repaired: u64,
    /// With parity that is not known to be right now.
    pub unreliable_stripes: usize,
}

impl ChunkletRecoverySnapshot {
    pub fn of(pool: &onyx_chunklet::Pool) -> Self {
        let status = pool.recovery_status();
        let room = pool.recovery_room().unwrap_or_default();
        let writes = onyx_chunklet::write_path_stats();
        let crash = pool.recovered_writes();
        Self {
            priority: status.priority.to_string(),
            work: status.work.map_or("idle", |work| work.as_str()).to_string(),
            user_io_busy: status.busy,
            bytes_per_sec: status.bytes_per_sec,
            bytes_left: status.bytes_left,
            short_chunklets: room.short.map_or(0, |(_, n)| n),
            needs_new_disk: room.needs_new_disk,
            write_intents: pool.write_intents_enabled(),
            intent_records: writes.intent_calls,
            intent_ns: writes.intent_ns,
            intent_bytes: writes.intent_bytes,
            intent_waits: writes.intent_waits,
            crash_checked: crash.checked,
            crash_repaired: crash.repaired,
            unreliable_stripes: pool.unreliable_stripes(),
        }
    }

    fn render(&self, out: &mut String) {
        let _ = writeln!(
            out,
            "chunklet_recovery: priority={} work={} user_io={} rate_mib_s={} left_gib={} eta_min={} \
             short_chunklets={} needs_new_disk={}",
            self.priority,
            self.work,
            if self.user_io_busy { "busy" } else { "idle" },
            self.bytes_per_sec >> 20,
            self.bytes_left >> 30,
            match self.bytes_per_sec {
                0 => "-".to_string(),
                rate => (self.bytes_left / rate).div_ceil(60).to_string(),
            },
            self.short_chunklets,
            u8::from(self.needs_new_disk),
        );
        if self.short_chunklets > 0 {
            let _ = writeln!(
                out,
                "RECOVERY_ROOM_LOW: if another disk fails, {} chunklets of it find no place on \
                 the others; add a disk (`onyx-storage chunklet add-disk`)",
                self.short_chunklets,
            );
        }
        let _ = writeln!(
            out,
            "chunklet_write_intents: {} records={} ns={} bytes={} waits={} crash_checked={} \
             crash_repaired={} unreliable_stripes={}",
            if self.write_intents { "on" } else { "off" },
            self.intent_records,
            self.intent_ns,
            self.intent_bytes,
            self.intent_waits,
            self.crash_checked,
            self.crash_repaired,
            self.unreliable_stripes,
        );
        if self.unreliable_stripes > 0 {
            let _ = writeln!(
                out,
                "PARITY_UNRELIABLE: {} stripes were caught in a write that failed or that a crash \
                 cut short, and disks are missing to repair them; what they hold of the missing \
                 disks can be wrong, and then fails its checksum when it is read",
                self.unreliable_stripes,
            );
        }
    }
}

pub(crate) fn chunklet_io_class_label(class: onyx_chunklet::io::IoClass) -> &'static str {
    match class {
        onyx_chunklet::io::IoClass::Foreground => "foreground",
        onyx_chunklet::io::IoClass::DrainData => "drain_data",
        onyx_chunklet::io::IoClass::DrainMeta => "drain_meta",
        onyx_chunklet::io::IoClass::Maintenance => "maintenance",
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct EngineStatusSnapshot {
    /// "active", "standby", or "meta-only"
    pub mode: String,
    pub volume_count: usize,
    pub live_handle_count: usize,
    pub zone_count: Option<u32>,
    pub buffer_pending_entries: Option<u64>,
    /// Unapplied logical work as a percentage of LV2 capacity.
    pub buffer_fill_pct: Option<u8>,
    /// Fullest shard's physical ring occupancy, including applied entries
    /// retained until the next metadb checkpoint covers them.
    pub buffer_physical_fill_pct: Option<u8>,
    /// Next LV2 sequence that will be allocated.
    pub buffer_next_seq: Option<u64>,
    /// Highest contiguous LV2 sequence whose mutations are applied in memory.
    pub buffer_applied_frontier: Option<u64>,
    /// Manifest frontier observed by the engine durability-watermark thread.
    pub buffer_durable_seq: Option<u64>,
    /// Buffer frontier stored in the currently committed metadb manifest.
    pub metadb_durable_buffer_seq: u64,
    pub buffer_payload_memory_bytes: Option<u64>,
    pub buffer_payload_memory_limit_bytes: Option<u64>,
    pub chunklet_io_scheduler: Option<crate::io::block_backend::ChunkletIoSchedulerSnapshot>,
    /// Per-PD block scheduler inside chunklet, after RAID fanout. Independent
    /// of the legacy Onyx-side batch admission snapshot above.
    pub chunklet_pd_io_scheduler: Option<ChunkletPdIoSchedulerSnapshot>,
    /// Persistent chunklet io_uring execution pools and per-class work totals.
    pub chunklet_io_execution: Option<ChunkletIoExecutionSnapshot>,
    /// Phase split inside chunklet's batched RAID6 write + its submit waves.
    pub chunklet_write_path: Option<ChunkletWritePathSnapshot>,
    /// Why batched exclusive lock acquisitions waited, per LD role and table.
    pub chunklet_lock_contention: Vec<ChunkletLockContentionSnapshot>,
    pub chunklet_recovery: Option<ChunkletRecoverySnapshot>,
    pub chunklet_scrub: Option<crate::chunklet_scrub::ScrubSnapshot>,
    pub lv3_room: Option<crate::buffer::pool::RoomSnapshot>,
    /// What each disk of the pool said about itself last.
    pub disk_health: Vec<crate::disk_health::DiskHealth>,
    pub metadb_memory: Option<MetaMemorySnapshot>,
    pub buffer_shards: Vec<BufferShardSnapshot>,
    pub allocator_free_blocks: Option<u64>,
    pub allocator_total_blocks: Option<u64>,
    /// Free-pool contiguity (fragmentation) snapshot: fragment count, largest
    /// contiguous run, whole-stripe-capable blocks, and the free-set block
    /// total they are measured against (excludes lane caches). None in
    /// meta-only/standby or (for stripe_capable) without RAID geometry.
    pub allocator_free_extents: Option<u64>,
    pub allocator_largest_run_blocks: Option<u64>,
    pub allocator_stripe_capable_blocks: Option<u64>,
    pub allocator_free_blocks_in_set: Option<u64>,
    pub allocator_stripe_reserve_blocks: Option<u64>,
    pub allocator_quarantine_target_blocks: Option<u64>,
    pub allocator_quarantine_free_blocks: Option<u64>,
    /// Aligned-path lane-cache supply. `allocs_per_refill` is the amplification
    /// the lane cache actually buys; at 1.0 every full-stripe allocation
    /// serializes on the global free lock. Monotonic counters — difference two
    /// `status` reads.
    pub allocator_supply: Option<crate::space::allocator::AllocSupplyStats>,
    /// Address-region sharding shape + traffic. `regions` is what turns the
    /// summed `free_lock` holds into a per-lock occupancy.
    pub allocator_regions: Option<crate::space::allocator::AllocRegionStats>,
    /// Per-site `free_pools` wait/hold attribution — see
    /// `crate::space::allocator::FreeLockSite`. Answers "who held the free lock
    /// while the writer waited", which no other metric can.
    pub free_lock: Option<Vec<crate::space::allocator::LockSiteStats>>,
    /// Per-site retired-shard wait/hold attribution — see
    /// `crate::space::allocator::RetiredLockSite`. The retire/free batch paths
    /// take this lock INSIDE their region hold, so their wait here is reported
    /// as `free_lock` hold: this table is what splits a region hold into "waited
    /// for the retired set" vs "did work". Sharded on the same layout as
    /// `free_lock`, so divide the summed holds by `allocator_regions.regions` for
    /// a per-lock busy fraction.
    pub retired_lock: Option<Vec<crate::space::allocator::LockSiteStats>>,
    /// Adaptive reclaim heat-map summary (None when the map is disabled or in
    /// standby). Observe-only in Stage A.
    pub heat: Option<HeatSummary>,
    /// Metadb persistence fence reason, if tripped. `Some` means the durability
    /// path has latched off new writes (metadb checkpoints failing fatally or
    /// repeatedly); the engine must be restarted to clear it.
    pub meta_fenced: Option<String>,
    /// Threads that panicked since the start ([`crate::panics`]).
    #[serde(default)]
    pub panicked_threads: Option<String>,
    /// chunklet pool topology + health snapshot: `Some` under the chunklet
    /// backend, `None` on the file backend or if the live `pool.metrics()` read
    /// fails. Serialized verbatim into `status-json`; the text form renders a
    /// pool summary plus a per-LD line for any degraded/rebuilding LD.
    pub chunklet: Option<onyx_chunklet::ops::PoolSnapshot>,
    /// Live cuckoo dedup-index bucket count (modulus). Grows online as the
    /// unique-hash working set reveals itself (see the online-resize scanner).
    pub dedup_cuckoo_buckets: u64,
    /// True while an online cuckoo modulus resize (Growing phase) is in flight.
    pub dedup_resize_growing: bool,
    /// The OLD (smaller, draining) modulus during a resize; 0 when not resizing.
    pub dedup_resize_old_buckets: u64,
    pub metrics: EngineMetricsSnapshot,
}

/// `META_HEADROOM_LOW` threshold: unallocated + free share of the meta device.
const META_HEADROOM_LOW_PCT: f64 = 10.0;
/// `DEDUP_INDEX_FULL` threshold: where promotes stop (`Db::dedup_index_has_room`).
const DEDUP_MAX_FILL_PCT: u64 = onyx_metadb::dedup::MAX_FILL_PCT;

/// Something that somebody has to look at, by the name it has in the status text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Alert {
    pub code: String,
    pub message: String,
}

impl EngineStatusSnapshot {
    /// The lines of [`Self::render_text`] that start with a name in capitals.
    pub fn alerts(&self) -> Vec<Alert> {
        let text = self.render_text();
        let alert = |line: &str| {
            let (code, message) = line.split_once(": ")?;
            let is_alert = code.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
            is_alert.then(|| Alert { code: code.into(), message: message.into() })
        };
        text.lines().filter_map(alert).collect()
    }

    pub fn render_text(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "mode: {}", self.mode);
        if let Some(reason) = &self.meta_fenced {
            let _ = writeln!(out, "META_FENCED: {} (restart required)", reason);
        }
        if let Some(panics) = &self.panicked_threads {
            let _ = writeln!(out, "THREADS_PANICKED: {panics} (restart required)");
        }
        let in_shards = |count: fn(&BufferShardSnapshot) -> usize| -> usize {
            self.buffer_shards.iter().map(count).sum()
        };
        let lost = in_shards(|shard| shard.lost_entries);
        if lost > 0 {
            let _ = writeln!(
                out,
                "LV2_WRITES_LOST: at least {lost} acknowledged writes were damaged in every copy of \
                 LV2 when the engine started; their blocks have older data (see the log)"
            );
        }
        let metrics = &self.metrics;
        if metrics.lv3_units_damaged > 0 {
            let _ = writeln!(
                out,
                "DATA_DAMAGED: {} times data in LV3 was damaged and could not be repaired; reads \
                 of it fail (see the log)",
                metrics.lv3_units_damaged
            );
        }
        if metrics.lv3_units_repaired > 0 {
            let _ = writeln!(
                out,
                "DATA_REPAIRED: {} times a disk gave back other data than was written; it was \
                 repaired from the rest of the stripe, {} blocks in all ({} did not take it). See \
                 the log for the disk",
                metrics.lv3_units_repaired, metrics.lv3_blocks_repaired, metrics.lv3_blocks_not_repaired
            );
        }
        let restored = in_shards(|shard| shard.restored_entries);
        if restored > 0 {
            let _ = writeln!(
                out,
                "LV2_COPY_DAMAGED: {restored} acknowledged writes were damaged in one copy of LV2 \
                 and came from another; one of its disks returns wrong data (see the log)"
            );
        }
        let unreadable = in_shards(|shard| shard.unreadable_entries);
        if unreadable > 0 {
            let _ = writeln!(
                out,
                "LV2_UNREADABLE: {unreadable} acknowledged writes cannot be read back from LV2 \
                 (`log-unreadable` lists them; `log-unreadable drop` gives them up)"
            );
        }
        let _ = writeln!(out, "uptime_secs: {}", self.metrics.uptime_secs);
        let _ = writeln!(out, "volumes: {}", self.volume_count);
        let _ = writeln!(out, "live_handles: {}", self.live_handle_count);
        if let Some(zone_count) = self.zone_count {
            let _ = writeln!(out, "zones: {}", zone_count);
        }
        if let Some(pending) = self.buffer_pending_entries {
            let _ = writeln!(out, "buffer_pending_entries: {}", pending);
        }
        if let Some(fill_pct) = self.buffer_fill_pct {
            let _ = writeln!(out, "buffer_fill_pct: {}", fill_pct);
        }
        if let Some(fill_pct) = self.buffer_physical_fill_pct {
            let _ = writeln!(out, "buffer_physical_fill_pct: {}", fill_pct);
        }
        if let Some(next_seq) = self.buffer_next_seq {
            let _ = writeln!(out, "buffer_next_seq: {}", next_seq);
        }
        if let Some(frontier) = self.buffer_applied_frontier {
            let _ = writeln!(out, "buffer_applied_frontier: {}", frontier);
        }
        if let Some(durable_seq) = self.buffer_durable_seq {
            let _ = writeln!(out, "buffer_durable_seq: {}", durable_seq);
        }
        let _ = writeln!(
            out,
            "metadb_durable_buffer_seq: {}",
            self.metadb_durable_buffer_seq
        );
        if let Some(payload_bytes) = self.buffer_payload_memory_bytes {
            let limit = self.buffer_payload_memory_limit_bytes.unwrap_or(0);
            let _ = writeln!(
                out,
                "buffer_payload_memory_bytes: {}/{}",
                payload_bytes, limit
            );
        }
        if let Some(scheduler) = &self.chunklet_io_scheduler {
            let _ = writeln!(
                out,
                "chunklet_write_scheduler: active={}/{} max={} fg={}/{}({} waiters) lv3={}/{}({} waiters) meta={}/{}({} waiters)",
                scheduler.total_active,
                scheduler.total_limit,
                scheduler.total_max_active,
                scheduler.foreground.active,
                scheduler.foreground.reserved,
                scheduler.foreground.waiters,
                scheduler.lv3.active,
                scheduler.lv3.reserved,
                scheduler.lv3.waiters,
                scheduler.meta.active,
                scheduler.meta.reserved,
                scheduler.meta.waiters,
            );
        }
        if let Some(scheduler) = &self.chunklet_pd_io_scheduler {
            let active: u64 = scheduler.pds.iter().map(|pd| pd.total_active_blocks).sum();
            let queued: u64 = scheduler.pds.iter().map(|pd| pd.total_queued_blocks).sum();
            let flush_waiters: u64 = scheduler.pds.iter().map(|pd| pd.flush_waiters).sum();
            let max_per_pd = scheduler
                .pds
                .first()
                .map(|pd| pd.max_active_blocks)
                .unwrap_or(0);
            let _ = writeln!(
                out,
                "chunklet_pd_write_scheduler: pds={} active_blocks={} queued_blocks={} max_blocks_per_pd={} flush_waiters={}",
                scheduler.pds.len(),
                active,
                queued,
                max_per_pd,
                flush_waiters,
            );
        }
        if let Some(execution) = &self.chunklet_io_execution {
            let batches: u64 = execution.classes.iter().map(|class| class.batches).sum();
            let groups: u64 = execution.classes.iter().map(|class| class.groups).sum();
            let ops: u64 = execution.classes.iter().map(|class| class.ops).sum();
            let queue_wait_ns: u64 = execution
                .classes
                .iter()
                .map(|class| class.queue_wait_ns)
                .sum();
            let execute_ns: u64 = execution.classes.iter().map(|class| class.execute_ns).sum();
            let _ = writeln!(
                out,
                "chunklet_io_execution: enabled={} foreground_workers={} background_workers={} foreground_cpus={:?} background_cpus={:?} cpu_sets_disjoint={} batches={} groups={} ops={} queue_wait_ns={} execute_ns={}",
                execution.enabled,
                execution.foreground_workers,
                execution.background_workers,
                execution.foreground_cpus,
                execution.background_cpus,
                execution.cpu_sets_disjoint,
                batches,
                groups,
                ops,
                queue_wait_ns,
                execute_ns,
            );
        }
        if let Some(recovery) = &self.chunklet_recovery {
            recovery.render(&mut out);
        }
        if let Some(scrub) = &self.chunklet_scrub {
            scrub.render(&mut out);
        }
        if let Some(room) = &self.lv3_room {
            room.render(&mut out);
        }
        crate::disk_health::render(&self.disk_health, &mut out);
        if let Some(wp) = &self.chunklet_write_path {
            // The wrapper ABOVE the per-level ledger. `total - inner` is what
            // `chunklet_r6_batch` structurally cannot see, and `keys/calls` is the
            // outer range-lock footprint that made concurrent batches serialize.
            let _ = writeln!(
                out,
                "chunklet_rt_write_many: calls={} keys={} lifecycle_ns={} key_build_ns={} range_lock_ns={} inner_ns={} total_ns={}",
                wp.rt_write_many_calls,
                wp.rt_write_many_keys,
                wp.rt_lifecycle_ns,
                wp.rt_key_build_ns,
                wp.rt_range_lock_ns,
                wp.rt_inner_ns,
                wp.rt_total_ns,
            );
            // Phases must SUM to `total`: a growing residual means the batched
            // write grew a leg nothing measures.
            let _ = writeln!(
                out,
                "chunklet_r6_batch: calls={} ops={} stripes={} serial_bails={} plan_ns={} lock_ns={} read_ns={} compute_ns={} write_ns={} total_ns={} total_ns_max={}",
                wp.r6_batch_calls,
                wp.r6_batch_ops,
                wp.r6_batch_stripes,
                wp.r6_batch_serial_bails,
                wp.r6_plan_ns,
                wp.r6_lock_ns,
                wp.r6_read_ns,
                wp.r6_compute_ns,
                wp.r6_write_ns,
                wp.r6_total_ns,
                wp.r6_total_ns_max,
            );
            // `buckets/calls` is the footprint; each contended bucket is counted
            // once by who held it (same group / other group / readers), with the
            // wait for that bucket alone.
            for c in &self.chunklet_lock_contention {
                let _ = writeln!(
                    out,
                    "chunklet_lock_contention: role={} table={} calls={} buckets={} same_group={} same_group_ns={} alias={} alias_ns={} reader={} reader_ns={} exact_waits={} exact_wait_ns={} exact_mode={}",
                    c.role,
                    c.table,
                    c.write_calls,
                    c.write_buckets,
                    c.same_group,
                    c.same_group_ns,
                    c.alias,
                    c.alias_ns,
                    c.reader,
                    c.reader_ns,
                    c.exact_waits,
                    c.exact_wait_ns,
                    u8::from(c.exact_mode),
                );
            }
            // `waves/calls` = stop-and-wait barriers per batch
            // (`uring_write_chunk_ops`); `ops/sqes` = adjacency merge factor;
            // `enters/waves` = wakes per barrier, i.e. the direct read on
            // `uring_coalesced_wait` (1.0 when coalesced, ~sqes/waves when not).
            // `group/copy/build_ns` are the pre-submit stage split (they sum to
            // `bounce_ns`); `bounce_allocs` turns `copy_ns` into a per-allocation
            // cost, which is what separates a slow copy from a slow allocator.
            for c in wp.submit.iter().filter(|c| c.calls > 0) {
                let _ = writeln!(
                    out,
                    "chunklet_submit_{}: calls={} waves={} enters={} ops={} sqes={} \
                     bounce_bytes={} bounce_allocs={} group_ns={} copy_ns={} build_ns={} \
                     bounce_ns={} wait_ns={} spin_hits={} spin_misses={} spin_ns={}",
                    c.class,
                    c.calls,
                    c.waves,
                    c.enters,
                    c.ops,
                    c.sqes,
                    c.bounce_bytes,
                    c.bounce_allocs,
                    c.group_ns,
                    c.copy_ns,
                    c.build_ns,
                    c.bounce_ns,
                    c.wait_ns,
                    c.spin_hits,
                    c.spin_misses,
                    c.spin_ns,
                );
            }
        }
        if let Some(metadb) = &self.metadb_memory {
            let rc_checkpoint_mode = match metadb.rc_checkpoint_mode {
                0 => "threads-off/all-slots",
                1 => "threads-on/legacy",
                2 => "threads-on/streaming",
                _ => "unknown",
            };
            let _ = writeln!(out, "metadb_rc_checkpoint_mode: {rc_checkpoint_mode}");
            let _ = writeln!(
                out,
                "metadb_block_cache_bytes: usage={} pinned={} capacity={}",
                metadb.block_cache_usage_bytes.unwrap_or(0),
                metadb.block_cache_pinned_usage_bytes.unwrap_or(0),
                metadb.block_cache_capacity_bytes.unwrap_or(0)
            );
            let _ = writeln!(
                out,
                "metadb_meta_bytes: memtables_current={} memtables_total={} table_readers={}",
                metadb.cur_size_all_mem_tables_bytes,
                metadb.size_all_mem_tables_bytes,
                metadb.estimate_table_readers_mem_bytes
            );
            if let Some(total) = metadb.total_estimate_bytes() {
                let _ = writeln!(out, "metadb_total_estimate_bytes: {}", total);
            }
            let _ = writeln!(
                out,
                "metadb_state: last_applied_lsn={} high_water_pages={} free_list_pages={} capacity_pages={}",
                metadb.last_applied_lsn,
                metadb.high_water_pages,
                metadb.free_list_pages,
                metadb.meta_capacity_pages
            );
            if let Some(headroom_pct) = metadb
                .meta_headroom_pct()
                .filter(|pct| *pct < META_HEADROOM_LOW_PCT)
            {
                // Copy-on-write checkpoints allocate before they free; below
                // this the refcount condenses start being postponed and the
                // next burst can end in CapacityExhausted (= META_FENCED).
                let _ = writeln!(
                    out,
                    "META_HEADROOM_LOW: {headroom_pct:.1}% of the meta device is unallocated or free \
                     (condenses postponed: {})",
                    metadb.flush_rc_condense_deferred_headroom
                );
            }
            let _ = writeln!(
                out,
                "metadb_dedup_lsm: index_ssts={} index_records={}",
                metadb.dedup_index_ssts, metadb.dedup_index_records
            );
            let _ = writeln!(
                out,
                "metadb_dedup_cuckoo: entries={} slots={} l0_distinct_fps={} l0_approx_bytes={} \
                 l1_entries={}",
                metadb.dedup_entries,
                metadb.dedup_slots,
                metadb.dedup_l0_distinct_fps, metadb.dedup_l0_approx_bytes, metadb.dedup_l1_entries
            );
            if metadb.dedup_entries * 100 >= metadb.dedup_slots.max(1) * DEDUP_MAX_FILL_PCT {
                let _ = writeln!(
                    out,
                    "DEDUP_INDEX_FULL: {} of {} slots are used, so it takes no new entries and \
                     new duplicates are stored in full (dedup.cuckoo_auto_resize lets it grow)",
                    metadb.dedup_entries, metadb.dedup_slots
                );
            }
            if self.dedup_resize_growing {
                let _ = writeln!(
                    out,
                    "metadb_dedup_resize: GROWING {} -> {} buckets (migrating)",
                    self.dedup_resize_old_buckets, self.dedup_cuckoo_buckets
                );
            } else {
                let _ = writeln!(
                    out,
                    "metadb_dedup_resize: steady {} buckets",
                    self.dedup_cuckoo_buckets
                );
            }
            let _ = writeln!(
                out,
                "metadb_cache: hits={} misses={} evictions={} pages={}/{} pinned_pages={} pin_budget_bytes={}",
                metadb.cache_hits,
                metadb.cache_misses,
                metadb.cache_evictions,
                metadb.cache_current_pages,
                metadb.cache_capacity_bytes / 4096,
                metadb.cache_pinned_pages,
                metadb.cache_pin_budget_bytes
            );
            let _ = writeln!(
                out,
                "metadb_page_pool: enabled={} takes={} fresh={} releases={} overflow={} bypass={} free_pages={}/{} peak_free_pages={}",
                u8::from(metadb.page_pool_enabled),
                metadb.page_pool_takes,
                metadb.page_pool_fresh,
                metadb.page_pool_releases,
                metadb.page_pool_overflow,
                metadb.page_pool_bypass,
                metadb.page_pool_free_pages,
                metadb.page_pool_max_free_pages,
                metadb.page_pool_peak_free_pages
            );
            let _ = writeln!(
                out,
                "metadb_leaves: seq_clamps={}",
                metadb.leaf_seq_clamps
            );
            let _ = writeln!(
                out,
                "metadb_pending: dispatch={} deferred_free={} dedup_lane_q={} l2p_apply_q={} l2p_priv={} l2p_retired={} l2p_buf_total={} l2p_buf_dirty={} rc_apply_q={} rc_priv={} rc_retired={} rc_buf_total={} rc_buf_dirty={}",
                metadb.pending_dispatch,
                metadb.pending_deferred_free,
                metadb.pending_dedup_lane_queue,
                metadb.pending_l2p_apply_queue,
                metadb.pending_l2p_private_pages,
                metadb.pending_l2p_retired_pages,
                metadb.pending_l2p_pagebuf_total,
                metadb.pending_l2p_pagebuf_dirty,
                metadb.pending_rc_apply_queue,
                metadb.pending_rc_private_pages,
                metadb.pending_rc_retired_pages,
                metadb.pending_rc_pagebuf_total,
                metadb.pending_rc_pagebuf_dirty
            );
            let _ = writeln!(
                out,
                "metadb_flush: calls={} pages={} bytes={} total_us={} max_us={} gate_us={} gate_max_us={} sample_us={} sample_max_us={} io_us={} io_max_us={} manifest_us={} manifest_max_us={} install_us={} install_max_us={} reclaim_us={} reclaim_max_us={} reclaim_budget_pages={} reclaim_selected_pages={} reclaim_reclaimed_pages={} reclaim_blocked_pages={}",
                metadb.flush_calls,
                metadb.flush_pages_written,
                metadb.flush_io_bytes_total,
                metadb.flush_total_us,
                metadb.flush_total_max_us,
                metadb.flush_gate_wait_us,
                metadb.flush_gate_wait_max_us,
                metadb.flush_sample_us,
                metadb.flush_sample_max_us,
                metadb.flush_io_us,
                metadb.flush_io_max_us,
                metadb.flush_manifest_us,
                metadb.flush_manifest_max_us,
                metadb.flush_install_us,
                metadb.flush_install_max_us,
                metadb.flush_reclaim_us,
                metadb.flush_reclaim_max_us,
                metadb.flush_reclaim_budget_pages,
                metadb.flush_reclaim_selected_pages,
                metadb.flush_reclaim_reclaimed_pages,
                metadb.flush_reclaim_blocked_pages
            );
            let _ = writeln!(
                out,
                "metadb_lineage_gc: advanced={} dead_pbas={} dropped_dedup_shared={} skipped_rc={} skipped_snap={} skipped_descendant={} blocked_rc0_pbas={}",
                metadb.lineage_gc_head_advanced,
                metadb.lineage_gc_head_dead_pbas,
                metadb.lineage_gc_head_dropped_dedup_shared,
                metadb.lineage_gc_head_skipped_rc,
                metadb.lineage_gc_head_skipped_snap,
                metadb.lineage_gc_head_skipped_descendant,
                metadb.lineage_gc_head_blocked_rc0_pbas
            );
            let _ = writeln!(
                out,
                "metadb_meta_io_write: calls={} ops={} bytes={} us={} max_us={} batch_ops_max={} batch_bytes_max={}",
                metadb.meta_io_write_calls,
                metadb.meta_io_write_ops,
                metadb.meta_io_write_bytes,
                metadb.meta_io_write_us,
                metadb.meta_io_write_max_us,
                metadb.meta_io_write_batch_ops_max,
                metadb.meta_io_write_batch_bytes_max
            );
            let _ = writeln!(
                out,
                "metadb_meta_io_read: calls={} ops={} bytes={} us={} max_us={} batch_ops_max={}",
                metadb.meta_io_read_calls,
                metadb.meta_io_read_ops,
                metadb.meta_io_read_bytes,
                metadb.meta_io_read_us,
                metadb.meta_io_read_max_us,
                metadb.meta_io_read_batch_ops_max
            );
            let _ = writeln!(
                out,
                "metadb_meta_io_fsync: calls={} us={} max_us={}",
                metadb.meta_io_fsync_calls, metadb.meta_io_fsync_us, metadb.meta_io_fsync_max_us
            );
            let _ = writeln!(
                out,
                "metadb_write_uring_lock: acquires={} wait_us={} wait_max_us={}",
                metadb.meta_io_write_uring_lock_acquires,
                metadb.meta_io_write_uring_lock_wait_us,
                metadb.meta_io_write_uring_lock_wait_max_us
            );
            let _ = writeln!(
                out,
                "metadb_io_submitter: iterations={} sqes_submitted={} channel_pending_max={} submit_batch_size_max={} inflight_max={} bg_deferred={} bg_inflight_max={} bg_deferred_max={}",
                metadb.io_submitter_iterations,
                metadb.io_submitter_sqes_submitted,
                metadb.io_submitter_channel_pending_max,
                metadb.io_submitter_submit_batch_size_max,
                metadb.io_submitter_inflight_max,
                metadb.io_submitter_bg_deferred,
                metadb.io_submitter_bg_inflight_max,
                metadb.io_submitter_bg_deferred_max,
            );
            let _ = writeln!(
                out,
                "metadb_commit_ops: total={} per_tx_max={}",
                metadb.commit_ops, metadb.commit_ops_per_tx_max,
            );
            let _ = writeln!(
                out,
                "metadb_flush_kind: steady_calls={} steady_total_us={} steady_total_max_us={} steady_sample_us={} steady_sample_max_us={} forced_calls={} forced_total_us={} forced_total_max_us={} forced_sample_us={} forced_sample_max_us={}",
                metadb.flush_calls_steady,
                metadb.flush_total_us_steady,
                metadb.flush_total_max_us_steady,
                metadb.flush_sample_us_steady,
                metadb.flush_sample_max_us_steady,
                metadb.flush_calls_forced,
                metadb.flush_total_us_forced,
                metadb.flush_total_max_us_forced,
                metadb.flush_sample_us_forced,
                metadb.flush_sample_max_us_forced
            );
            let _ = writeln!(
                out,
                "metadb_flush_sample_work: l2p_dirty_pages={} l2p_dirty_pages_max={} rc_drained_deltas={} rc_drained_deltas_max={} rc_fresh_pages={} rc_fresh_pages_max={} rc_staged_pages={} rc_staged_pages_max={}",
                metadb.flush_sample_l2p_dirty_pages,
                metadb.flush_sample_l2p_dirty_pages_max,
                metadb.flush_sample_rc_drained_deltas,
                metadb.flush_sample_rc_drained_deltas_max,
                metadb.flush_sample_rc_fresh_pages,
                metadb.flush_sample_rc_fresh_pages_max,
                metadb.flush_sample_rc_staged_pages,
                metadb.flush_sample_rc_staged_pages_max
            );
            let _ = writeln!(
                out,
                "metadb_flush_rc_checkpoint: fold_lock_wait_us={} fold_lock_wait_max_us={} fold_service_us={} fold_service_max_us={} stream_calls={} stream_pages={} stream_service_us={} stream_max_chunk_us={} stream_max_chunk_pages={} delta_shadow_runs={} delta_shadow_records={} delta_shadow_pages={} delta_shadow_payload_bytes={} delta_shadow_encode_us={} delta_shadow_encode_max_us={} delta_shadow_verify_us={} delta_shadow_verify_max_us={} delta_shadow_errors={} read_underflow_floored={} mutation_underflow_clamped={} staged_overlay_hits={}",
                metadb.flush_rc_fold_lock_wait_us,
                metadb.flush_rc_fold_lock_wait_max_us,
                metadb.flush_rc_fold_service_us,
                metadb.flush_rc_fold_service_max_us,
                metadb.flush_rc_stream_calls,
                metadb.flush_rc_stream_pages,
                metadb.flush_rc_stream_service_us,
                metadb.flush_rc_stream_max_chunk_us,
                metadb.flush_rc_stream_max_chunk_pages,
                metadb.flush_rc_delta_shadow_runs,
                metadb.flush_rc_delta_shadow_records,
                metadb.flush_rc_delta_shadow_pages,
                metadb.flush_rc_delta_shadow_payload_bytes,
                metadb.flush_rc_delta_shadow_encode_us,
                metadb.flush_rc_delta_shadow_encode_max_us,
                metadb.flush_rc_delta_shadow_verify_us,
                metadb.flush_rc_delta_shadow_verify_max_us,
                metadb.flush_rc_delta_shadow_errors,
                metadb.rc_read_underflow_floored_total,
                metadb.rc_mutation_underflow_clamped_total,
                metadb.rc_staged_overlay_hits_total
            );
            // condense vs append is the only way to tell whether the delta-run
            // amortisation (rc_condense_interval_cycles) is actually holding, or
            // whether every forced flush is folding the whole base array anyway.
            let _ = writeln!(
                out,
                "metadb_flush_rc_segments: appends={} condenses={} condenses_postponed_headroom={} pages={} bytes={} dir_pages={} overlay_entries_max={}",
                metadb.flush_rc_segment_appends,
                metadb.flush_rc_segment_condenses,
                metadb.flush_rc_condense_deferred_headroom,
                metadb.flush_rc_segment_pages,
                metadb.flush_rc_segment_bytes,
                metadb.flush_rc_segment_dir_pages,
                metadb.flush_rc_segment_overlay_entries_max
            );
            let _ = writeln!(
                out,
                "metadb_flush_sample_breakdown: lock_us={} lock_max_us={} l2p_walk_us={} l2p_walk_max_us={} rc_checkpoint_wall_us={} rc_checkpoint_wall_max_us={}",
                metadb.flush_sample_lock_us,
                metadb.flush_sample_lock_max_us,
                metadb.flush_sample_l2p_walk_us,
                metadb.flush_sample_l2p_walk_max_us,
                metadb.flush_sample_rc_drain_us,
                metadb.flush_sample_rc_drain_max_us
            );
            let _ = writeln!(
                out,
                "metadb_flush_prepare: dedup_drain_us={} dedup_drain_max_us={} l2p_fold_us={} l2p_fold_max_us={}",
                metadb.flush_dedup_drain_us,
                metadb.flush_dedup_drain_max_us,
                metadb.flush_l2p_fold_us,
                metadb.flush_l2p_fold_max_us
            );
            let _ = writeln!(
                out,
                "metadb_l2p_checkpoint_pipeline: attempts={} completed={} skipped={} errors={} work_us={} work_max_us={} wait_us={} wait_max_us={}",
                metadb.l2p_prefold_attempts,
                metadb.l2p_prefold_completed,
                metadb.l2p_prefold_skipped,
                metadb.l2p_prefold_errors,
                metadb.l2p_prefold_us,
                metadb.l2p_prefold_max_us,
                metadb.l2p_prefold_wait_us,
                metadb.l2p_prefold_wait_max_us
            );
            let _ = writeln!(
                out,
                "metadb_l2p_fold_pipeline: shard_cycles={} entries={} leaves={} chunks={} work_us={} shard_max_us={} plan_us={} plan_max_us={} tree_wait_us={} tree_wait_max_us={} apply_us={} apply_max_us={} publish_us={} publish_max_us={} finish_us={} finish_max_us={} sync_phase_us={} sync_phase_max_us={}",
                metadb.l2p_buffer_compaction_cycles,
                metadb.l2p_buffer_compaction_entries,
                metadb.l2p_buffer_compaction_leaves,
                metadb.l2p_buffer_compaction_chunks,
                metadb.l2p_buffer_compaction_us,
                metadb.l2p_buffer_compaction_max_us,
                metadb.l2p_buffer_compaction_plan_us,
                metadb.l2p_buffer_compaction_plan_max_us,
                metadb.l2p_buffer_compaction_tree_wait_us,
                metadb.l2p_buffer_compaction_tree_wait_max_us,
                metadb.l2p_buffer_compaction_apply_us,
                metadb.l2p_buffer_compaction_apply_max_us,
                metadb.l2p_buffer_compaction_publish_us,
                metadb.l2p_buffer_compaction_publish_max_us,
                metadb.l2p_buffer_compaction_finish_us,
                metadb.l2p_buffer_compaction_finish_max_us,
                metadb.flush_l2p_fold_us,
                metadb.flush_l2p_fold_max_us
            );
            let _ = writeln!(
                out,
                "metadb_flush_io_breakdown: seal_us={} seal_max_us={} page_write_us={} page_write_max_us={} rc_meta_us={} rc_meta_max_us={} fsync_us={} fsync_max_us={}",
                metadb.flush_io_seal_us,
                metadb.flush_io_seal_max_us,
                metadb.flush_io_page_write_us,
                metadb.flush_io_page_write_max_us,
                metadb.flush_io_rc_meta_us,
                metadb.flush_io_rc_meta_max_us,
                metadb.flush_io_sync_us,
                metadb.flush_io_sync_max_us
            );
            let _ = writeln!(
                out,
                "metadb_flush_publish: barrier_wait_us={} barrier_wait_max_us={} gate_wait_us={} gate_wait_max_us={} gate_hold_us={} gate_hold_max_us={} manifest_us={} manifest_max_us={} stage_us={} stage_max_us={} publish_us={} publish_max_us={} cleanup_us={} cleanup_max_us={}",
                metadb.flush_publish_barrier_wait_us,
                metadb.flush_publish_barrier_wait_max_us,
                metadb.flush_gate_wait_us,
                metadb.flush_gate_wait_max_us,
                metadb.flush_gate_hold_us,
                metadb.flush_gate_hold_max_us,
                metadb.flush_manifest_us,
                metadb.flush_manifest_max_us,
                metadb.flush_manifest_stage_us,
                metadb.flush_manifest_stage_max_us,
                metadb.flush_manifest_publish_us,
                metadb.flush_manifest_publish_max_us,
                metadb.flush_manifest_cleanup_us,
                metadb.flush_manifest_cleanup_max_us
            );
            let _ = writeln!(
                out,
                "metadb_async_reclaim: cycles={} selected_pages={} reclaimed_pages={} cycle_us={} cycle_max_us={}",
                metadb.async_reclaim_cycles,
                metadb.async_reclaim_selected_pages,
                metadb.async_reclaim_reclaimed_pages,
                metadb.async_reclaim_cycle_us,
                metadb.async_reclaim_cycle_max_us
            );
            let _ = writeln!(
                out,
                "metadb_rc_drainer: cycles={} wakes={} preempts={} drained_entries={} pages_built={} cycle_us={} cycle_max_us={} overlay_size_max_pages={} checkpoint_wait_us={} checkpoint_wait_max_us={} backpressure_fallbacks={} pool_refills={}",
                metadb.rc_drainer_cycles,
                metadb.rc_drainer_wakes,
                metadb.rc_drainer_preempts,
                metadb.rc_drainer_drained_entries,
                metadb.rc_drainer_pages_built,
                metadb.rc_drainer_cycle_us,
                metadb.rc_drainer_cycle_max_us,
                metadb.rc_drainer_overlay_size_max_pages,
                metadb.rc_drainer_checkpoint_wait_us,
                metadb.rc_drainer_checkpoint_wait_max_us,
                metadb.rc_drainer_backpressure_fallbacks,
                metadb.rc_drainer_pool_refills
            );
            let _ = writeln!(
                out,
                "metadb_commit: attempts={} success={} errors={} empty={} ops={} wal_body_bytes={} wal_body_bytes_max={} total_us={} max_us={} drop_gate_wait_us={} drop_gate_wait_max_us={} bfg_admission_wait_us={} bfg_admission_wait_max_us={} wal_submit_us={} wal_submit_max_us={} apply_wait_us={} apply_wait_max_us={} apply_gate_wait_us={} apply_gate_wait_max_us={} finish_global_wait_us={} finish_global_wait_max_us={} apply_us={} apply_max_us={} plan_us={} plan_max_us={} encode_us={} encode_max_us={} unlogged_gate_wait_us={} unlogged_gate_wait_max_us={} checkpoint_unlogged_us={} checkpoint_unlogged_max_us={} read_held_us={} read_held_max_us={}",
                metadb.commit_attempts,
                metadb.commit_success,
                metadb.commit_errors,
                metadb.commit_empty,
                metadb.commit_ops,
                metadb.commit_wal_body_bytes,
                metadb.commit_wal_body_bytes_max,
                metadb.commit_total_us,
                metadb.commit_total_max_us,
                metadb.commit_drop_gate_wait_us,
                metadb.commit_drop_gate_wait_max_us,
                metadb.commit_bfg_admission_wait_us,
                metadb.commit_bfg_admission_wait_max_us,
                metadb.commit_wal_submit_us,
                metadb.commit_wal_submit_max_us,
                metadb.commit_apply_wait_us,
                metadb.commit_apply_wait_max_us,
                metadb.commit_apply_gate_wait_us,
                metadb.commit_apply_gate_wait_max_us,
                metadb.commit_finish_global_wait_us,
                metadb.commit_finish_global_wait_max_us,
                metadb.commit_apply_us,
                metadb.commit_apply_max_us,
                metadb.commit_plan_us,
                metadb.commit_plan_max_us,
                metadb.commit_encode_us,
                metadb.commit_encode_max_us,
                metadb.commit_unlogged_gate_wait_us,
                metadb.commit_unlogged_gate_wait_max_us,
                metadb.commit_checkpoint_unlogged_us,
                metadb.commit_checkpoint_unlogged_max_us,
                metadb.commit_read_held_us,
                metadb.commit_read_held_max_us,
            );
            let _ = writeln!(
                out,
                "metadb_commit_direct_apply: count={} us={} max_us={}",
                metadb.commit_direct_apply_count,
                metadb.commit_direct_apply_us,
                metadb.commit_direct_apply_max_us,
            );
            let _ = writeln!(
                out,
                "metadb_commit_apply_split: l2p_wait_us={} l2p_wait_max_us={} rc_enqueue_us={} rc_enqueue_max_us={} rc_wait_us={} rc_wait_max_us={} dedup_enqueue_us={} dedup_enqueue_max_us={} dedup_wait_us={} dedup_wait_max_us={}",
                metadb.commit_apply_l2p_wait_us,
                metadb.commit_apply_l2p_wait_max_us,
                metadb.commit_apply_rc_enqueue_us,
                metadb.commit_apply_rc_enqueue_max_us,
                metadb.commit_apply_rc_wait_us,
                metadb.commit_apply_rc_wait_max_us,
                metadb.commit_apply_dedup_enqueue_us,
                metadb.commit_apply_dedup_enqueue_max_us,
                metadb.commit_apply_dedup_wait_us,
                metadb.commit_apply_dedup_wait_max_us
            );
            let _ = writeln!(
                out,
                "metadb_wal: submits={} batches={} records={} bytes={} rotates={} fsyncs={} write_us={} write_max_us={} fsync_us={} fsync_max_us={} batch_records_max={} batch_bytes_max={}",
                metadb.wal_submit_calls,
                metadb.wal_batches,
                metadb.wal_records,
                metadb.wal_bytes,
                metadb.wal_rotates,
                metadb.wal_fsyncs,
                metadb.wal_write_us,
                metadb.wal_write_max_us,
                metadb.wal_fsync_us,
                metadb.wal_fsync_max_us,
                metadb.wal_batch_records_max,
                metadb.wal_batch_bytes_max
            );
            let _ = writeln!(
                out,
                "metadb_wal_submit_breakdown: queue_wait_us={} queue_wait_max_us={} writer_busy_us={} writer_busy_max_us={} wake_roundtrip_us={} wake_roundtrip_max_us={}",
                metadb.wal_queue_wait_us,
                metadb.wal_queue_wait_max_us,
                metadb.wal_writer_busy_us,
                metadb.wal_writer_busy_max_us,
                metadb.wal_wake_roundtrip_us,
                metadb.wal_wake_roundtrip_max_us
            );
            let _ = writeln!(
                out,
                "metadb_range_delete: calls={} success={} errors={} noop={} captured={} chunks={} total_us={} max_us={}",
                metadb.range_delete_calls,
                metadb.range_delete_success,
                metadb.range_delete_errors,
                metadb.range_delete_noop,
                metadb.range_delete_captured_entries,
                metadb.range_delete_chunks,
                metadb.range_delete_total_us,
                metadb.range_delete_total_max_us
            );
            let _ = writeln!(
                out,
                "metadb_apply_by_op: l2p_put={}/{} (max={}) l2p_delete={}/{} (max={}) l2p_remap={}/{} (max={}) l2p_remap_range={}/{}/{} (max={}) l2p_range_delete={}/{} (max={}) refcount={}/{} (max={}) dedup={}/{} (max={})",
                metadb.apply_l2p_put_count,
                metadb.apply_l2p_put_us,
                metadb.apply_l2p_put_max_us,
                metadb.apply_l2p_delete_count,
                metadb.apply_l2p_delete_us,
                metadb.apply_l2p_delete_max_us,
                metadb.apply_l2p_remap_count,
                metadb.apply_l2p_remap_us,
                metadb.apply_l2p_remap_max_us,
                metadb.apply_l2p_remap_range_count,
                metadb.apply_l2p_remap_range_lbas,
                metadb.apply_l2p_remap_range_us,
                metadb.apply_l2p_remap_range_max_us,
                metadb.apply_l2p_range_delete_count,
                metadb.apply_l2p_range_delete_us,
                metadb.apply_l2p_range_delete_max_us,
                metadb.apply_refcount_count,
                metadb.apply_refcount_us,
                metadb.apply_refcount_max_us,
                metadb.apply_dedup_count,
                metadb.apply_dedup_us,
                metadb.apply_dedup_max_us
            );
            let _ = writeln!(
                out,
                "metadb_apply_refcount_batch: batches={} actions={} pbas={} sampled_pbas={} grouping_us={} (max={}) base_lookup_us={} (max={}) base_lookup_attempts={} epoch_retries={} fold_lock_wait_us={} (max={}) slot_lock_wait_us={} (max={}) pending_scan_us={} (max={}) delta_merge_us={} (max={})",
                metadb.apply_refcount_batch_count,
                metadb.apply_refcount_batch_actions,
                metadb.apply_refcount_batch_pbas,
                metadb.apply_refcount_breakdown_sampled_pbas,
                metadb.apply_refcount_pba_grouping_us,
                metadb.apply_refcount_pba_grouping_max_us,
                metadb.apply_refcount_base_page_lookup_us,
                metadb.apply_refcount_base_page_lookup_max_us,
                metadb.apply_refcount_base_lookup_attempts,
                metadb.apply_refcount_epoch_retries,
                metadb.apply_refcount_fold_lock_wait_us,
                metadb.apply_refcount_fold_lock_wait_max_us,
                metadb.apply_refcount_slot_lock_wait_us,
                metadb.apply_refcount_slot_lock_wait_max_us,
                metadb.apply_refcount_pending_slot_scan_us,
                metadb.apply_refcount_pending_slot_scan_max_us,
                metadb.apply_refcount_delta_merge_us,
                metadb.apply_refcount_delta_merge_max_us,
            );
            let _ = writeln!(
                out,
                "metadb_apply_lane_l2p: tasks={} queue_depth_max={} queue_wait_us={} queue_wait_max_us={} exec_us={} exec_max_us={} idle_us={} idle_max_us={} wakeups={} empty_wakeups={} burst_total={} burst_max={}",
                metadb.l2p_apply_lane_tasks,
                metadb.l2p_apply_lane_queue_depth_max,
                metadb.l2p_apply_lane_queue_wait_us,
                metadb.l2p_apply_lane_queue_wait_max_us,
                metadb.l2p_apply_lane_exec_us,
                metadb.l2p_apply_lane_exec_max_us,
                metadb.l2p_apply_lane_idle_us,
                metadb.l2p_apply_lane_idle_max_us,
                metadb.l2p_apply_lane_wakeups,
                metadb.l2p_apply_lane_empty_wakeups,
                metadb.l2p_apply_lane_burst_total,
                metadb.l2p_apply_lane_burst_max
            );
            let _ = writeln!(
                out,
                "metadb_apply_lane_rc: tasks={} queue_depth_max={} queue_wait_us={} queue_wait_max_us={} exec_us={} exec_max_us={} idle_us={} idle_max_us={} pending_set_wait_us={} pending_set_wait_max_us={} reserved_hold_us={} reserved_hold_max_us={} reserved_hold_active={} reserved_hold_active_max={} wakeups={} empty_wakeups={} burst_total={} burst_max={}",
                metadb.rc_apply_lane_tasks,
                metadb.rc_apply_lane_queue_depth_max,
                metadb.rc_apply_lane_queue_wait_us,
                metadb.rc_apply_lane_queue_wait_max_us,
                metadb.rc_apply_lane_exec_us,
                metadb.rc_apply_lane_exec_max_us,
                metadb.rc_apply_lane_idle_us,
                metadb.rc_apply_lane_idle_max_us,
                metadb.rc_apply_lane_pending_set_wait_us,
                metadb.rc_apply_lane_pending_set_wait_max_us,
                metadb.rc_apply_lane_reserved_hold_us,
                metadb.rc_apply_lane_reserved_hold_max_us,
                metadb.rc_apply_lane_reserved_hold_active,
                metadb.rc_apply_lane_reserved_hold_active_max,
                metadb.rc_apply_lane_wakeups,
                metadb.rc_apply_lane_empty_wakeups,
                metadb.rc_apply_lane_burst_total,
                metadb.rc_apply_lane_burst_max
            );
            let _ = writeln!(
                out,
                "metadb_dedup_lane: tasks={} ops={} queue_depth_max={} ready_queue_wait_us={} ready_queue_wait_max_us={} exec_us={} exec_max_us={} idle_us={} idle_max_us={} wakeups={} empty_wakeups={} burst_total={} burst_max={}",
                metadb.dedup_lane_tasks,
                metadb.dedup_lane_ops,
                metadb.dedup_lane_queue_depth_max,
                metadb.dedup_lane_ready_queue_wait_us,
                metadb.dedup_lane_ready_queue_wait_max_us,
                metadb.dedup_lane_exec_us,
                metadb.dedup_lane_exec_max_us,
                metadb.dedup_lane_idle_us,
                metadb.dedup_lane_idle_max_us,
                metadb.dedup_lane_wakeups,
                metadb.dedup_lane_empty_wakeups,
                metadb.dedup_lane_burst_total,
                metadb.dedup_lane_burst_max
            );
            let _ = writeln!(
                out,
                "metadb_l2p_get: calls={} lock_wait_us={} lock_wait_max_us={} tree_walk_us={} tree_walk_max_us={}",
                metadb.l2p_get_calls,
                metadb.l2p_get_lock_wait_us,
                metadb.l2p_get_lock_wait_max_us,
                metadb.l2p_get_tree_walk_us,
                metadb.l2p_get_tree_walk_max_us
            );
            let _ = writeln!(
                out,
                "metadb_l2p_multi_get: calls={} lbas={} pin_us={} pin_max_us={} volume_us={} volume_max_us={} sort_us={} sort_max_us={} view_us={} view_max_us={} tree_us={} tree_max_us={}",
                metadb.l2p_multi_get_calls,
                metadb.l2p_multi_get_lbas,
                metadb.l2p_multi_get_pin_us,
                metadb.l2p_multi_get_pin_max_us,
                metadb.l2p_multi_get_volume_us,
                metadb.l2p_multi_get_volume_max_us,
                metadb.l2p_multi_get_sort_us,
                metadb.l2p_multi_get_sort_max_us,
                metadb.l2p_multi_get_view_us,
                metadb.l2p_multi_get_view_max_us,
                metadb.l2p_multi_get_tree_us,
                metadb.l2p_multi_get_tree_max_us
            );
            let _ = writeln!(
                out,
                "metadb_cleanup: calls={} success={} errors={} noop={} pbas={} hashes_found={} forward_checks={} tombstones={} tx_ops={} total_us={} max_us={} scan_us={} scan_max_us={} forward_check_us={} forward_check_max_us={} commit_us={} commit_max_us={}",
                metadb.cleanup_calls,
                metadb.cleanup_success,
                metadb.cleanup_errors,
                metadb.cleanup_noop,
                metadb.cleanup_pbas,
                metadb.cleanup_hashes_found,
                metadb.cleanup_forward_checks,
                metadb.cleanup_tombstones_emitted,
                metadb.cleanup_tx_ops,
                metadb.cleanup_total_us,
                metadb.cleanup_total_max_us,
                metadb.cleanup_scan_us,
                metadb.cleanup_scan_max_us,
                metadb.cleanup_forward_check_us,
                metadb.cleanup_forward_check_max_us,
                metadb.cleanup_commit_us,
                metadb.cleanup_commit_max_us
            );
        }
        if let (Some(free), Some(total)) = (self.allocator_free_blocks, self.allocator_total_blocks)
        {
            let _ = writeln!(out, "allocator_free_blocks: {}/{}", free, total);
        }
        if let (Some(extents), Some(largest), Some(in_set)) = (
            self.allocator_free_extents,
            self.allocator_largest_run_blocks,
            self.allocator_free_blocks_in_set,
        ) {
            let capable = self.allocator_stripe_capable_blocks;
            let capable_pct = match capable {
                Some(cap) if in_set > 0 => Some(cap * 100 / in_set),
                _ => None,
            };
            let _ = writeln!(
                out,
                "allocator_contiguity: free_extents={} largest_run={} stripe_capable={}/{} ({}%) reserve={} quarantine={}/{}",
                extents,
                largest,
                capable.unwrap_or(0),
                in_set,
                capable_pct.map_or_else(|| "-".to_string(), |p| p.to_string()),
                self.allocator_stripe_reserve_blocks.unwrap_or(0),
                self.allocator_quarantine_free_blocks.unwrap_or(0),
                self.allocator_quarantine_target_blocks.unwrap_or(0),
            );
        }
        if let Some(s) = self.allocator_supply {
            let _ = writeln!(
                out,
                // Raw monotonic counters first so two `status` reads can be
                // differenced (`tools/flush_delta.py` only parses integer tokens);
                // the ratios are for eyeballing a single read and are NOT
                // differenceable.
                "allocator_supply: aligned_allocs={} refills={} refill_blocks={} \
                 refill_runs={} drains={} drain_blocks={} drain_skips={} wide_hits={} \
                 wide_misses={} allocs_per_refill={:.2} blocks_per_refill={:.1} \
                 runs_per_refill={:.1} blocks_per_run={:.1}",
                s.aligned_allocs,
                s.refills,
                s.refill_blocks,
                s.refill_runs,
                s.drains,
                s.drain_blocks,
                s.drain_skips,
                s.wide_hits,
                s.wide_misses,
                s.allocs_per_refill(),
                s.blocks_per_refill(),
                s.runs_per_refill(),
                // The contiguity the write path actually consumes: one stripe per
                // run (6.15 on the 2026-08-01 box) is what collapses chunklet's
                // adjacency merge to 1.02x. See `storage.stripe_refill_run_stripes`.
                s.blocks_per_run(),
            );
            // Design D1's mechanism read, on its own line so the histogram can grow
            // without disturbing the `allocator_supply` token order that
            // `tools/flush_delta.py` differences. `stripes_per_run` 1.0 (or all-zero
            // counters) = one stripe per LV3 op, the pre-D1 shape.
            let _ = writeln!(
                out,
                "allocator_stripe_runs: allocs={} stripes={} stripes_per_run={:.2} \
                 hist_1={} hist_2={} hist_4={} hist_8={} hist_16={} hist_32={} hist_64={}",
                s.stripe_run_allocs,
                s.stripe_run_stripes,
                s.stripes_per_run(),
                s.stripe_run_width_hist[0],
                s.stripe_run_width_hist[1],
                s.stripe_run_width_hist[2],
                s.stripe_run_width_hist[3],
                s.stripe_run_width_hist[4],
                s.stripe_run_width_hist[5],
                s.stripe_run_width_hist[6],
            );
        }
        if let Some(r) = self.allocator_regions {
            // `regions` is NOT a counter to difference — it is the divisor
            // `tools/flush_delta.py` needs to report `lock busy` per lock instead
            // of as a sum over N locks.
            let _ = writeln!(
                out,
                "allocator_regions: regions={} region_blocks={} switches={} \
                 refill_misses={} serialized={}",
                r.regions,
                r.region_blocks,
                r.switches,
                r.refill_misses,
                u8::from(r.serialized),
            );
        }
        // One line per site that ever took the lock, for each of the three
        // allocator locks. `acquisitions`/`items`/`wait_ns`/`hold_ns` are
        // monotonic (difference two reads); the `_max` fields are high-water
        // marks and do NOT difference. `items` is the extent count covered by
        // the hold — the divisor that turns a per-acquisition cost into a
        // per-extent one, which is what separates "the hold got cut into more
        // pieces" from "the work got more expensive".
        for (prefix, table) in [
            ("free_lock", &self.free_lock),
            ("retired_lock", &self.retired_lock),
        ] {
            let Some(sites) = table else { continue };
            for s in sites.iter().filter(|s| s.acquisitions > 0) {
                let _ = writeln!(
                    out,
                    // Site goes in the LINE PREFIX, not a `site=` token: the
                    // status parsers key on `<prefix>.<field>`, so 13 lines
                    // sharing one prefix would silently overwrite each other and
                    // leave only the last site.
                    "{}.{}: acquisitions={} items={} wait_ns={} wait_ns_max={} \
                     hold_ns={} hold_ns_max={} wait_us={:.2} hold_us={:.2} \
                     wait_max_ms={:.2} hold_max_ms={:.2}",
                    prefix,
                    s.site,
                    s.acquisitions,
                    s.items,
                    s.wait_ns,
                    s.wait_ns_max,
                    s.hold_ns,
                    s.hold_ns_max,
                    s.wait_us(),
                    s.hold_us(),
                    s.wait_ns_max as f64 / 1e6,
                    s.hold_ns_max as f64 / 1e6,
                );
            }
        }
        if let Some(ck) = &self.chunklet {
            let _ = writeln!(
                out,
                "chunklet_pool: id={} pds={}/{} healthy (failed={} draining={} drained={}) lds={} cpgs={}",
                ck.pool_id,
                ck.healthy_pds,
                ck.pd_count,
                ck.failed_pds,
                ck.draining_pds,
                ck.drained_pds,
                ck.ld_count,
                ck.cpg_count,
            );
            let _ = writeln!(
                out,
                "chunklet_capacity: used={}/{} user_bytes spare={} bad={} migrating={} (raw={})",
                ck.used_bytes,
                ck.user_bytes,
                ck.spare_bytes,
                ck.bad_bytes,
                ck.migrating_bytes,
                ck.raw_bytes,
            );
            // A disk that is not told what is unused gets slower the longer it is in use.
            let unused: u32 = ck.pds.iter().map(|pd| pd.free_chunklets + pd.spare_chunklets).sum();
            let discarded: u32 = ck.pds.iter().map(|pd| pd.discarded_chunklets).sum();
            let _ = writeln!(
                out,
                "chunklet_discard: unused_chunklets={unused} discarded_chunklets={discarded} \
                 lv3_free_runs={} lv3_free_gib={}",
                self.metrics.free_space_discards,
                self.metrics.free_space_discarded_blocks >> 18,
            );
            for pd in &ck.pds {
                if let Some(error) = &pd.discard_error {
                    let _ = writeln!(out, "  chunklet_pd[{}] discard: {error}", pd.pd_id);
                }
            }
            // One line per LD that is not fully healthy (any member down/degraded
            // or a rebuild target). Healthy LDs stay quiet to keep status terse.
            for ld in &ck.lds {
                let degraded = ld.unavailable_members
                    + ld.bad_members
                    + ld.failed_members
                    + ld.draining_members
                    + ld.drained_members;
                if degraded > 0 {
                    let _ = writeln!(
                        out,
                        "  chunklet_ld[{}] {} degraded: unavailable={} bad={} failed={} draining={} drained={} (members={})",
                        ld.ld_id,
                        ld.raid_level,
                        ld.unavailable_members,
                        ld.bad_members,
                        ld.failed_members,
                        ld.draining_members,
                        ld.drained_members,
                        ld.member_count,
                    );
                }
            }
        }
        let _ = writeln!(
            out,
            "volume_ops: create={} delete={} open={} read={} write={} discard={}",
            self.metrics.volume_create_ops,
            self.metrics.volume_delete_ops,
            self.metrics.volume_open_ops,
            self.metrics.volume_read_ops,
            self.metrics.volume_write_ops,
            self.metrics.volume_discard_ops
        );
        let _ = writeln!(
            out,
            "volume_bytes: read={} write={}",
            self.metrics.volume_read_bytes, self.metrics.volume_write_bytes
        );
        let _ = writeln!(
            out,
            "read_path: buffer_hits={} lv3_hits={} unmapped={} crc_errors={} crc_fg={} dedup_verify_mismatches={} crc_dedup_scanner={} decompress_errors={}",
            self.metrics.read_buffer_hits,
            self.metrics.read_lv3_hits,
            self.metrics.read_unmapped,
            self.metrics.read_crc_errors,
            self.metrics.read_crc_errors_foreground,
            self.metrics.dedup_verify_mismatches,
            self.metrics.read_crc_errors_dedup_scanner,
            self.metrics.read_decompress_errors
        );
        let _ = writeln!(
            out,
            "buffer: appends={} append_bytes={} write_ops={} write_bytes={} read_ops={} read_bytes={} lookup_hits={} lookup_misses={} backpressure_events={} throttle_count={} throttle_us_total={} throttle_us_max={} backend_debt_throttle_count={} backend_debt_throttle_us_total={} backend_debt_throttle_us_max={} hydration_skips={} hydration_head_bypass={}",
            self.metrics.buffer_appends,
            self.metrics.buffer_append_bytes,
            self.metrics.buffer_write_ops,
            self.metrics.buffer_write_bytes,
            self.metrics.buffer_read_ops,
            self.metrics.buffer_read_bytes,
            self.metrics.buffer_lookup_hits,
            self.metrics.buffer_lookup_misses,
            self.metrics.buffer_backpressure_events,
            self.metrics.buffer_throttle_count,
            self.metrics.buffer_throttle_us_total,
            self.metrics.buffer_throttle_us_max,
            self.metrics.buffer_backend_debt_throttle_count,
            self.metrics.buffer_backend_debt_throttle_us_total,
            self.metrics.buffer_backend_debt_throttle_us_max,
            self.metrics.buffer_hydration_skipped_due_to_mem_limit,
            self.metrics.buffer_hydration_head_bypass_count
        );
        let _ = writeln!(
            out,
            "buffer_lookup_split: index_ns={} hydrate_ns={} hydrate_ops={}",
            self.metrics.buffer_lookup_index_ns,
            self.metrics.buffer_lookup_hydrate_ns,
            self.metrics.buffer_lookup_hydrate_ops
        );
        let _ = writeln!(
            out,
            "buffer_payload_cache: evict_entries={} evict_bytes={}",
            self.metrics.buffer_payload_cache_evict_entries,
            self.metrics.buffer_payload_cache_evict_bytes
        );
        let _ = writeln!(
            out,
            "buffer_coalesce_hydrate: ns={} ops={} entries={} memory={} disk={}",
            self.metrics.buffer_coalesce_hydrate_ns,
            self.metrics.buffer_coalesce_hydrate_ops,
            self.metrics.buffer_coalesce_hydrate_entries,
            self.metrics.buffer_coalesce_hydrate_memory_entries,
            self.metrics.buffer_coalesce_hydrate_disk_entries,
        );
        let _ = writeln!(
            out,
            "lv3_io: read_ops={} read_compressed_bytes={} read_decompressed_bytes={} write_ops={} write_compressed_bytes={} write_batch_calls={} write_batch_ops={} write_batch_bytes={} write_batch_ns={} write_batch_ns_max={} write_batch_inflight={} write_batch_inflight_max={} write_slab_allocs={} write_slab_bytes={}",
            self.metrics.lv3_read_ops,
            self.metrics.lv3_read_compressed_bytes,
            self.metrics.lv3_read_decompressed_bytes,
            self.metrics.lv3_write_ops,
            self.metrics.lv3_write_compressed_bytes,
            self.metrics.lv3_write_batch_calls,
            self.metrics.lv3_write_batch_ops,
            self.metrics.lv3_write_batch_bytes,
            self.metrics.lv3_write_batch_ns,
            self.metrics.lv3_write_batch_ns_max,
            self.metrics.lv3_write_batch_inflight,
            self.metrics.lv3_write_batch_inflight_max,
            self.metrics.lv3_write_slab_allocs,
            self.metrics.lv3_write_slab_bytes
        );
        // Slab arena health. `hits/takes` is the reuse rate that replaced the
        // 2.7 %-ceiling thread-local parking lot; `grow_bytes` is cumulative and
        // therefore also the arenas' resident footprint, since they never shrink.
        // `overflow` counting up means a lane hit its cap or asked for a size past
        // the class table and silently went back to the heap. `zero_bytes` is what
        // the run layout actually left as a gap — the work the removed blanket
        // `fill(0)` used to do on every byte.
        let _ = writeln!(
            out,
            "mem_arena: takes={} hits={} grows={} grow_bytes={} overflow={} zero_bytes={}",
            self.metrics.mem_arena_takes,
            self.metrics.mem_arena_hits,
            self.metrics.mem_arena_grows,
            self.metrics.mem_arena_grow_bytes,
            self.metrics.mem_arena_overflow,
            self.metrics.mem_slab_zero_bytes
        );
        // The LV2 commit-log sync arena, reported separately so the LV3 series
        // above keeps its historical meaning. This one exists to kill the
        // `alloc_zeroed` -> jemalloc purge -> `madvise` -> cross-CPU TLB
        // shootdown chain that was 62 % of the box's 20.7k madvise/s
        // (memory `perf_inside_engine_first_cpu_ledger`), so `hits/takes` ~ 1 and
        // `overflow` = 0 IS the proof that the chain is gone. `overflow` counting
        // up means a span was wider than the class table and went back to the
        // heap — i.e. still paying the madvise.
        let _ = writeln!(
            out,
            "mem_arena_lv2: takes={} hits={} grows={} grow_bytes={} overflow={}",
            self.metrics.mem_arena_lv2_takes,
            self.metrics.mem_arena_lv2_hits,
            self.metrics.mem_arena_lv2_grows,
            self.metrics.mem_arena_lv2_grow_bytes,
            self.metrics.mem_arena_lv2_overflow
        );
        let _ = writeln!(
            out,
            "read_pool: requests={} batches={} batch_ops={} queue_wait_ns={} coalesce_wait_ns={} alloc_ns={} submit_wait_ns={} decode_ns={} workers={} fg_workers={}",
            self.metrics.read_pool_requests,
            self.metrics.read_pool_batches,
            self.metrics.read_pool_batch_ops,
            self.metrics.read_pool_queue_wait_ns,
            self.metrics.read_pool_coalesce_wait_ns,
            self.metrics.read_pool_alloc_ns,
            self.metrics.read_pool_submit_wait_ns,
            self.metrics.read_pool_decode_ns,
            self.metrics.read_pool_worker_count,
            self.metrics.read_pool_foreground_worker_count
        );
        // Per-class split. The line above aggregates foreground reads with
        // DedupScanner / dedup-verify traffic, so its mean queue wait says
        // nothing about the foreground path on its own. `worker_busy_ns` divided
        // by the sample window is the mean number of busy workers, which is what
        // separates "the pool is at capacity" from "the requests are waiting on
        // something other than a free worker".
        for (label, class) in [("fg", 0usize), ("bg", 1usize)] {
            let Some(class) = self.metrics.read_pool_class.get(class) else {
                continue;
            };
            let _ = writeln!(
                out,
                "read_pool_{}: requests={} batches={} queue_wait_ns={} submit_wait_ns={} submit_batches={} decode_ns={} coalesce_wait_ns={} worker_busy_ns={} queued={} queued_peak={}",
                label,
                class.requests,
                class.batches,
                class.queue_wait_ns,
                class.submit_wait_ns,
                class.submit_batches,
                class.decode_ns,
                class.coalesce_wait_ns,
                class.worker_busy_ns,
                class.queued,
                class.queued_peak
            );
        }
        let purpose = |idx: usize| {
            self.metrics
                .read_pool_purpose_requests
                .get(idx)
                .copied()
                .unwrap_or(0)
        };
        let _ = writeln!(
            out,
            "read_pool_purpose: foreground={} dedup_verify={} dedup_verify_index={} dedup_verify_candidate={} dedup_scanner={}",
            purpose(0),
            purpose(1),
            purpose(2),
            purpose(3),
            purpose(4)
        );
        let _ = writeln!(
            out,
            "read_submit: calls={} total_ns={} buffer_lookup_ns={} meta_get_ns={} unit_io_ns={}",
            self.metrics.read_submit_calls,
            self.metrics.read_submit_total_ns,
            self.metrics.read_submit_buffer_lookup_ns,
            self.metrics.read_submit_meta_get_ns,
            self.metrics.read_submit_unit_io_ns
        );
        let _ = writeln!(
            out,
            "read_submit_meta_split: query_ns={} route_ns={}",
            self.metrics.read_submit_meta_query_ns, self.metrics.read_submit_meta_route_ns
        );
        let _ = writeln!(
            out,
            "user_io_latency_ns: read_total={} write_total={}",
            self.metrics.volume_read_total_ns, self.metrics.volume_write_total_ns
        );
        let _ = writeln!(
            out,
            "ublk_read_split_ns: queue_wait={} worker={} completion_wait={}",
            self.metrics.ublk_read_queue_wait_ns,
            self.metrics.ublk_read_worker_ns,
            self.metrics.ublk_read_completion_wait_ns
        );
        let _ = writeln!(
            out,
            "ublk_write_split_ns: queue_wait={} worker={} completion_wait={}",
            self.metrics.ublk_write_queue_wait_ns,
            self.metrics.ublk_write_worker_ns,
            self.metrics.ublk_write_completion_wait_ns
        );
        let _ = writeln!(
            out,
            "ublk_completion_drain: eventfd_calls={} eventfd_items={} eventfd_wait_ns={} opportunistic_calls={} opportunistic_items={} opportunistic_wait_ns={}",
            self.metrics.ublk_completion_drain_eventfd_calls,
            self.metrics.ublk_completion_drain_eventfd_items,
            self.metrics.ublk_completion_drain_eventfd_wait_ns,
            self.metrics.ublk_completion_drain_opportunistic_calls,
            self.metrics.ublk_completion_drain_opportunistic_items,
            self.metrics.ublk_completion_drain_opportunistic_wait_ns
        );
        let _ = writeln!(
            out,
            "front_write_ns: zone_submit={} zone_worker={} append_total={} append_prepare={} append_order_wait={} append_order_hold={} append_order_wait_max={} append_order_hold_max={} append_log_write={} append_wait_durable={} append_backpressure_wait={} sync_batches={} sync_flushes={} sync_batch_ns={} sync_sleep_ns={} sync_epochs={} ckpt_skipped_epochs={}",
            self.metrics.zone_submit_write_ns,
            self.metrics.zone_worker_write_ns,
            self.metrics.buffer_append_total_ns,
            self.metrics.buffer_append_prepare_ns,
            self.metrics.buffer_append_order_wait_ns,
            self.metrics.buffer_append_order_hold_ns,
            self.metrics.buffer_append_order_wait_max_ns,
            self.metrics.buffer_append_order_hold_max_ns,
            self.metrics.buffer_append_log_write_ns,
            self.metrics.buffer_append_wait_durable_ns,
            self.metrics.buffer_backpressure_wait_ns,
            self.metrics.buffer_sync_batches,
            self.metrics.buffer_sync_flushes,
            self.metrics.buffer_sync_batch_ns,
            self.metrics.buffer_sync_sleep_ns,
            self.metrics.buffer_sync_epochs_committed,
            self.metrics.buffer_lv2_checkpoint_skipped_epochs
        );
        let _ = writeln!(
            out,
            "append_order_detail: samples={} backpressure_skips={} reserve_ns={} reserve_ring_lock_ns={} reserve_frontier_lock_ns={} reserve_ring_relock_ns={} supersede_scan_ns={} index_publish_ns={} ring_publish_ns={} cache_publish_ns={} stage_turn_wait_ns={} stage_send_ns={}",
            self.metrics.buffer_append_detail_samples,
            self.metrics.buffer_append_detail_backpressure_skips,
            self.metrics.buffer_append_reserve_ns,
            self.metrics.buffer_append_reserve_ring_lock_ns,
            self.metrics.buffer_append_reserve_frontier_lock_ns,
            self.metrics.buffer_append_reserve_ring_relock_ns,
            self.metrics.buffer_append_supersede_scan_ns,
            self.metrics.buffer_append_index_publish_ns,
            self.metrics.buffer_append_ring_publish_ns,
            self.metrics.buffer_append_cache_publish_ns,
            self.metrics.buffer_append_stage_turn_wait_ns,
            self.metrics.buffer_append_stage_send_ns,
        );
        let _ = writeln!(
            out,
            "stage_reorder: stage_window_wait_events={} stage_window_wait_ns={} out_of_order={} current={} max={} max_distance={} gap_events={} gap_wait_ns={} duplicate={} stale={} faults={}",
            self.metrics.buffer_append_stage_window_wait_events,
            self.metrics.buffer_append_stage_window_wait_ns,
            self.metrics.buffer_stage_reorder_out_of_order,
            self.metrics.buffer_stage_reorder_current,
            self.metrics.buffer_stage_reorder_max,
            self.metrics.buffer_stage_reorder_max_distance,
            self.metrics.buffer_stage_reorder_gap_events,
            self.metrics.buffer_stage_reorder_gap_wait_ns,
            self.metrics.buffer_stage_reorder_duplicate,
            self.metrics.buffer_stage_reorder_stale,
            self.metrics.buffer_stage_reorder_faults,
        );
        let _ = writeln!(
            out,
            "buffer_log: bytes={} payload_bytes={} compressed_entries={} entries={}",
            self.metrics.buffer_log_bytes,
            self.metrics.buffer_append_bytes,
            self.metrics.buffer_log_compressed_entries,
            self.metrics.buffer_appends,
        );
        let _ = writeln!(
            out,
            "buffer_sync_batch: entries={} bytes={} entries_max={} bytes_max={}",
            self.metrics.buffer_sync_entries,
            self.metrics.buffer_sync_bytes,
            self.metrics.buffer_sync_entries_max,
            self.metrics.buffer_sync_bytes_max
        );
        // Duty-cycle ledger of the global LV2 sync pipeline. Each stage's wall
        // clock is fully accounted, so `busy / (threads * interval)` says which
        // of the three stages is the serialization point behind
        // `append_wait_durable`. The coordinator runs on ONE thread.
        let _ = writeln!(
            out,
            "lv2_prepare: threads={} idle={} build={} send_block={} batches={}",
            self.metrics.buffer_lv2_prepare_threads,
            self.metrics.buffer_lv2_prepare_idle_ns,
            self.metrics.buffer_lv2_prepare_build_ns,
            self.metrics.buffer_lv2_prepare_send_block_ns,
            self.metrics.buffer_lv2_prepare_batches
        );
        let _ = writeln!(
            out,
            "lv2_lane: threads={} idle={} collect={} opsbuild={} write={} send_block={} epochs={}",
            self.metrics.buffer_lv2_lane_threads,
            self.metrics.buffer_lv2_lane_idle_ns,
            self.metrics.buffer_lv2_lane_collect_ns,
            self.metrics.buffer_lv2_lane_opsbuild_ns,
            self.metrics.buffer_lv2_lane_write_ns,
            self.metrics.buffer_lv2_lane_send_block_ns,
            self.metrics.buffer_lv2_lane_epochs
        );
        let _ = writeln!(
            out,
            "lv2_coord: idle={} ckpt_encode={} ckpt_write={} flush={} publish={} busy_max={} epochs={}",
            self.metrics.buffer_lv2_coord_idle_ns,
            self.metrics.buffer_lv2_coord_ckpt_encode_ns,
            self.metrics.buffer_lv2_coord_ckpt_write_ns,
            self.metrics.buffer_lv2_coord_flush_ns,
            self.metrics.buffer_lv2_coord_publish_ns,
            self.metrics.buffer_lv2_coord_busy_max_ns,
            self.metrics.buffer_lv2_coord_epochs
        );
        let _ = writeln!(
            out,
            "zone: write_dispatches={} write_splits={} write_lbas={} read_dispatches={}",
            self.metrics.zone_write_dispatches,
            self.metrics.zone_write_split_ops,
            self.metrics.zone_write_lbas,
            self.metrics.zone_read_dispatches
        );
        let _ = writeln!(
            out,
            "flush: coalesce_runs={} units={} lbas={} raw_bytes={} superseded_entries={} superseded_lbas={} compressed_units={} compressed_in={} compressed_out={} compression_bypass_units={} compression_bypass_bytes={} compress_run_units={} compress_run_lbas={} compress_run_attempts={} written_units={} written_bytes={} packed_slots={} packed_fragments={} packed_bytes={} stale_discards={} seq_rejects={} errors={}",
            self.metrics.coalesce_runs,
            self.metrics.coalesced_units,
            self.metrics.coalesced_lbas,
            self.metrics.coalesced_bytes,
            self.metrics.coalesce_superseded_entries,
            self.metrics.coalesce_superseded_lbas,
            self.metrics.compress_units,
            self.metrics.compress_input_bytes,
            self.metrics.compress_output_bytes,
            self.metrics.compress_bypass_units,
            self.metrics.compress_bypass_bytes,
            self.metrics.compress_run_units,
            self.metrics.compress_run_lbas,
            self.metrics.compress_run_attempts,
            self.metrics.flush_units_written,
            self.metrics.flush_unit_bytes,
            self.metrics.flush_packed_slots_written,
            self.metrics.flush_packed_fragments_written,
            self.metrics.flush_packed_bytes,
            self.metrics.flush_stale_discards,
            self.metrics.flush_seq_rejects,
            self.metrics.flush_errors
        );
        let _ = writeln!(
            out,
            "flush_writer_ns: total={} alloc={} io={} meta={} meta_build={} meta_commit={} meta_candidate={} meta_repair={} cleanup={} dedup_index={} mark_flushed={} precheck_live_pba={}",
            self.metrics.flush_writer_total_ns,
            self.metrics.flush_writer_alloc_ns,
            self.metrics.flush_writer_io_ns,
            self.metrics.flush_writer_meta_ns,
            self.metrics.flush_writer_meta_build_ns,
            self.metrics.flush_writer_meta_commit_ns,
            self.metrics.flush_writer_meta_candidate_ns,
            self.metrics.flush_writer_meta_repair_ns,
            self.metrics.flush_writer_cleanup_ns,
            self.metrics.flush_writer_dedup_index_ns,
            self.metrics.flush_writer_mark_flushed_ns,
            self.metrics.flush_writer_precheck_live_pba_ns
        );
        // Split of the `alloc` window above by serving free pool. A rising
        // `alloc` share is ambiguous in the aggregate: `aligned` degrades when
        // the stripe reserve's runs shorten, `unaligned` when the general pool
        // inflates with sub-stripe confetti, and `reserve_miss` is the direct
        // count of aligned attempts that found no stripe-capable run (each one
        // drains the lane caches and retries under the global free lock).
        let _ = writeln!(
            out,
            "flush_writer_alloc_split: aligned_ns={} aligned_ops={} unaligned_ns={} unaligned_ops={} reserve_miss_ns={} reserve_miss_ops={}",
            self.metrics.flush_writer_alloc_aligned_ns,
            self.metrics.flush_writer_alloc_aligned_ops,
            self.metrics.flush_writer_alloc_unaligned_ns,
            self.metrics.flush_writer_alloc_unaligned_ops,
            self.metrics.flush_writer_alloc_reserve_miss_ns,
            self.metrics.flush_writer_alloc_reserve_miss_ops
        );
        // Shape of the stripes the writer actually emitted. `single_volume` are
        // the exactly-full single-volume ones, i.e. the stripes that can be
        // freed as a whole and re-enter the stripe reserve without defrag IO.
        let _ = writeln!(
            out,
            "flush_writer_stripe_groups: total={} single_volume={}",
            self.metrics.flush_writer_stripe_groups_total,
            self.metrics.flush_writer_stripe_single_volume_groups
        );
        // Split of the `io` window above. Measured: only ~8 % of it is real LV3
        // write time, so this attributes the rest.
        let _ = writeln!(
            out,
            "flush_writer_io_split: bufalloc={} bufzero={} assemble={} submit={}",
            self.metrics.flush_writer_bufalloc_ns,
            self.metrics.flush_writer_bufzero_ns,
            self.metrics.flush_writer_assemble_ns,
            self.metrics.flush_writer_submit_ns
        );
        // Split of `submit` above. Compare `io` here against
        // `lv3_io.write_batch_ns`: the difference is IoEngine-side time that is
        // not the device write.
        let _ = writeln!(
            out,
            "lv3_batch: enqueue={} wait={} wait_calls={} pickup={} window={} exec_queue={} exec_prep={} device={} reply={} requests={} bytes_at_dispatch={} window_timeouts={} target_hits={} idle_dispatches={}",
            self.metrics.lv3_batch_enqueue_ns,
            self.metrics.lv3_batch_wait_ns,
            self.metrics.lv3_batch_wait_calls,
            self.metrics.lv3_batch_pickup_ns,
            self.metrics.lv3_batch_window_ns,
            self.metrics.lv3_batch_exec_queue_ns,
            self.metrics.lv3_batch_exec_prep_ns,
            self.metrics.lv3_batch_device_ns,
            self.metrics.lv3_batch_reply_ns,
            self.metrics.lv3_batch_requests,
            self.metrics.lv3_batch_bytes_at_dispatch,
            self.metrics.lv3_batch_window_timeouts,
            self.metrics.lv3_batch_target_hits,
            self.metrics.lv3_batch_idle_dispatches
        );
        let _ = writeln!(
            out,
            "flush_writer_submit_split: ops={} io={} rollback={} padding={}",
            self.metrics.flush_writer_submit_ops_ns,
            self.metrics.flush_writer_submit_io_ns,
            self.metrics.flush_writer_submit_rollback_ns,
            self.metrics.flush_writer_submit_padding_ns
        );
        // `wait_for_readers` runs INSIDE the writer's `io` window above, so this
        // is what separates real LV3 write time from hazard-table blocking.
        let hz = crate::space::hazard::PbaHazards::stats();
        let _ = writeln!(
            out,
            "hazard: wait_calls={} wait_blocks={} wait_ns={} wait_ns_max={} pin_calls={} pin_pbas={} \
             batch_calls={} batch_pbas={} free_generation={}",
            hz.wait_calls,
            hz.wait_blocks,
            hz.wait_ns,
            hz.wait_ns_max,
            hz.pin_calls,
            hz.pin_pbas,
            hz.batch_calls,
            hz.batch_pbas,
            hz.generation
        );
        let _ = writeln!(
            out,
            "flush_writer_meta: commits={} lbas={} pt_commits={} pt_lbas={} packed_commits={} packed_lbas={}",
            self.metrics.flush_writer_meta_commits,
            self.metrics.flush_writer_meta_lbas,
            self.metrics.flush_writer_meta_pt_commits,
            self.metrics.flush_writer_meta_pt_lbas,
            self.metrics.flush_writer_meta_packed_commits,
            self.metrics.flush_writer_meta_packed_lbas,
        );
        let _ = writeln!(
            out,
            "flush_qos: mode={} rate_bps={} foreground_bps={} foreground_outstanding={} durable_p99_ns={} logical_pct={} physical_pct={} payload_pct={} admitted_bytes={} wait_ns={} wait_events={} wait_max_ns={} waiters={} waiters_max={} idle_bypass={} emergency_bypass={} emergency_transitions={} rate_up={} rate_down={}",
            self.metrics.flush_qos_mode,
            self.metrics.flush_qos_rate_bytes_per_sec,
            self.metrics.flush_qos_foreground_bytes_per_sec,
            self.metrics.foreground_io_outstanding,
            self.metrics.flush_qos_durable_p99_ns,
            self.metrics.flush_qos_logical_fill_pct,
            self.metrics.flush_qos_physical_fill_pct,
            self.metrics.flush_qos_payload_fill_pct,
            self.metrics.flush_qos_admitted_bytes,
            self.metrics.flush_qos_wait_ns,
            self.metrics.flush_qos_wait_events,
            self.metrics.flush_qos_wait_max_ns,
            self.metrics.flush_qos_waiters,
            self.metrics.flush_qos_waiters_max,
            self.metrics.flush_qos_idle_bypasses,
            self.metrics.flush_qos_emergency_bypasses,
            self.metrics.flush_qos_emergency_transitions,
            self.metrics.flush_qos_rate_increases,
            self.metrics.flush_qos_rate_decreases,
        );
        let _ = writeln!(
            out,
            "flush_writer_batch: cycles={} cycles_full={} cycles_partial={} read_active_cycles={} drained_units={} drained_units_max={} rx_pending_max={} commit_send_ns={} commit_send_ops={} commit_send_len_max={} commit_worker_queue_wait_ns={} commit_worker_aggregator_residence_ns={} commit_worker_executor_queue_wait_ns={} commit_worker_service_ns={} commit_worker_jobs={} commit_worker_job_lbas={} commit_worker_drain_batches={} commit_worker_drain_jobs={} commit_worker_drain_lbas={} commit_worker_drain_jobs_max={} commit_worker_drain_lbas_max={} pt_batches={} pt_units={} pt_lbas={} pt_io_ops={} pt_units_max={} pt_lbas_max={} pt_io_ops_max={} packed_batches={} packed_slots={} packed_lbas={} packed_io_ops={} packed_slots_max={} packed_lbas_max={} packed_io_ops_max={}",
            self.metrics.flush_writer_cycles,
            self.metrics.flush_writer_cycles_full,
            self.metrics.flush_writer_cycles_partial,
            self.metrics.flush_writer_read_active_cycles,
            self.metrics.flush_writer_drained_units,
            self.metrics.flush_writer_drained_units_max,
            self.metrics.flush_writer_rx_pending_max,
            self.metrics.flush_writer_commit_send_ns,
            self.metrics.flush_writer_commit_send_ops,
            self.metrics.flush_writer_commit_send_len_max,
            self.metrics.flush_commit_worker_queue_wait_ns,
            self.metrics.flush_commit_worker_aggregator_residence_ns,
            self.metrics.flush_commit_worker_executor_queue_wait_ns,
            self.metrics.flush_commit_worker_service_ns,
            self.metrics.flush_commit_worker_jobs,
            self.metrics.flush_commit_worker_job_lbas,
            self.metrics.flush_commit_worker_drain_batches,
            self.metrics.flush_commit_worker_drain_jobs,
            self.metrics.flush_commit_worker_drain_lbas,
            self.metrics.flush_commit_worker_drain_jobs_max,
            self.metrics.flush_commit_worker_drain_lbas_max,
            self.metrics.flush_writer_pt_batches,
            self.metrics.flush_writer_pt_units,
            self.metrics.flush_writer_pt_lbas,
            self.metrics.flush_writer_pt_io_ops,
            self.metrics.flush_writer_pt_units_max,
            self.metrics.flush_writer_pt_lbas_max,
            self.metrics.flush_writer_pt_io_ops_max,
            self.metrics.flush_writer_packed_batches,
            self.metrics.flush_writer_packed_batch_slots,
            self.metrics.flush_writer_packed_batch_lbas,
            self.metrics.flush_writer_packed_batch_io_ops,
            self.metrics.flush_writer_packed_batch_slots_max,
            self.metrics.flush_writer_packed_batch_lbas_max,
            self.metrics.flush_writer_packed_batch_io_ops_max
        );
        let _ = writeln!(
            out,
            "commit_executor_load: queue_depth={} queue_depth_max={} limit={} active={} active_max={} executor_queue_wait_max_ns={} service_batches={}",
            self.metrics.flush_commit_executor_queue_depth,
            self.metrics.flush_commit_executor_queue_depth_max,
            self.metrics.flush_commit_executors_limit,
            self.metrics.flush_commit_executors_active,
            self.metrics.flush_commit_executors_active_max,
            self.metrics
                .flush_commit_worker_executor_queue_wait_max_ns,
            self.metrics.flush_commit_worker_service_batches,
        );
        let _ = writeln!(
            out,
            "commit_aggregator_seals: target={} capacity={} deadline={} adaptive_underfill={} pressure={} shutdown={}",
            self.metrics.flush_commit_aggregator_seals_target,
            self.metrics.flush_commit_aggregator_seals_capacity,
            self.metrics.flush_commit_aggregator_seals_deadline,
            self.metrics
                .flush_commit_aggregator_seals_adaptive_underfill,
            self.metrics.flush_commit_aggregator_seals_pressure,
            self.metrics.flush_commit_aggregator_seals_shutdown,
        );
        let _ = writeln!(
            out,
            "flush_stage_send: coalesce_ns={} coalesce_ops={} coalesce_len_sum={} coalesce_len_max={} dedup_ns={} dedup_ops={} dedup_len_sum={} dedup_len_max={} compress_ns={} compress_ops={} compress_len_sum={} compress_len_max={}",
            self.metrics.flush_stage_coalesce_send_ns,
            self.metrics.flush_stage_coalesce_send_ops,
            self.metrics.flush_stage_coalesce_send_len_sum,
            self.metrics.flush_stage_coalesce_send_len_max,
            self.metrics.flush_stage_dedup_send_ns,
            self.metrics.flush_stage_dedup_send_ops,
            self.metrics.flush_stage_dedup_send_len_sum,
            self.metrics.flush_stage_dedup_send_len_max,
            self.metrics.flush_stage_compress_send_ns,
            self.metrics.flush_stage_compress_send_ops,
            self.metrics.flush_stage_compress_send_len_sum,
            self.metrics.flush_stage_compress_send_len_max
        );
        let _ = writeln!(
            out,
            "flush_stage_busy: coalesce_active_ns={} coalesce_idle_ns={} dedup_active_ns={} dedup_idle_ns={} dedup_iters={} compress_active_ns={} compress_idle_ns={} commit_rx_idle_ns={} commit_rx_idle_iters={}",
            self.metrics.flush_coalesce_active_ns,
            self.metrics.flush_coalesce_idle_ns,
            self.metrics.flush_dedup_worker_active_ns,
            self.metrics.flush_dedup_worker_idle_ns,
            self.metrics.flush_dedup_worker_iters,
            self.metrics.flush_compress_worker_active_ns,
            self.metrics.flush_compress_worker_idle_ns,
            self.metrics.flush_commit_worker_rx_idle_ns,
            self.metrics.flush_commit_worker_rx_idle_iters
        );
        let _ = writeln!(
            out,
            "flush_coalesce_inside: pending_ns={} pending_ops={} phase2_dedup_ns={} phase3_sort_ns={} phase4_merge_ns={}",
            self.metrics.flush_coalesce_pending_ns,
            self.metrics.flush_coalesce_pending_ops,
            self.metrics.flush_coalesce_phase2_dedup_ns,
            self.metrics.flush_coalesce_phase3_sort_ns,
            self.metrics.flush_coalesce_phase4_merge_ns,
        );
        let _ = writeln!(
            out,
            "flush_coalesce_admit: walk_ns={} walk_calls={} walk_arcs={} stop_exhausted={} stop_budget={} undurable_debt_sum={} queued={} skip_inflight={} skip_seen={} skip_window={} skip_other={} loop_ns={} loop_iters={}",
            self.metrics.flush_coalesce_walk_ns,
            self.metrics.flush_coalesce_walk_calls,
            self.metrics.flush_coalesce_walk_arcs,
            self.metrics.flush_coalesce_walk_stop_exhausted,
            self.metrics.flush_coalesce_walk_stop_budget,
            self.metrics.flush_coalesce_walk_undurable_debt_sum,
            self.metrics.flush_coalesce_admit_queued,
            self.metrics.flush_coalesce_admit_skip_inflight,
            self.metrics.flush_coalesce_admit_skip_seen,
            self.metrics.flush_coalesce_admit_skip_window,
            self.metrics.flush_coalesce_admit_skip_other,
            self.metrics.flush_coalesce_loop_ns,
            self.metrics.flush_coalesce_loop_iters,
        );
        let _ = writeln!(
            out,
            "flush_unit_age: {}",
            crate::metrics::FlushUnitAgeStats::render(&self.metrics.flush_unit_age),
        );
        let _ = writeln!(
            out,
            "front_wait: {}",
            crate::metrics::FrontWaitStats::render(&self.metrics.front_wait),
        );
        let _ = writeln!(
            out,
            "flush_compress_inside: raw_build_ns={} codec_ns={} crc_ns={}",
            self.metrics.flush_compress_raw_build_ns,
            self.metrics.flush_compress_codec_ns,
            self.metrics.flush_compress_crc_ns,
        );
        let _ = writeln!(
            out,
            "flush_writer_mark: pt_calls={} pt_lbas={} pt_calls_max={} packed_calls={} packed_lbas={} packed_calls_max={}",
            self.metrics.flush_writer_pt_mark_calls,
            self.metrics.flush_writer_pt_mark_lbas,
            self.metrics.flush_writer_pt_mark_calls_max,
            self.metrics.flush_writer_packed_mark_calls,
            self.metrics.flush_writer_packed_mark_lbas,
            self.metrics.flush_writer_packed_mark_calls_max
        );
        let _ = writeln!(
            out,
            "flush_cleanup_thread: ns={} batches={}",
            self.metrics.flush_cleanup_thread_ns, self.metrics.flush_cleanup_thread_batches
        );
        let _ = writeln!(
            out,
            "flush_writer_precheck: live_pba_ops={} live_pba_failures={}",
            self.metrics.flush_writer_precheck_live_pba_ops,
            self.metrics.flush_writer_precheck_live_pba_failures
        );
        let _ = writeln!(
            out,
            "dedup: hits={} misses={} skipped_units={} hit_failures={} lookups={} live_checks={} stale_entries={} hit_commits={} promotions_committed={} promotions_failed={} promote_skipped_inflight={} cleanup_reconstruct_errors={} cleanup_delete_errors={} rescan_cycles={} rescan_skipped_cycles={} rescan_blocks={} rescan_hits={} rescan_misses={} rescan_errors={} cold_tail_blocks={} cold_tail_already_warm={} cold_tail_errors={} cold_tail_remaps={} cold_tail_drained={} orphan_demoted={} orphan_retired={} orphan_skipped_hot={} orphan_laps={} scrub_retired={} ref_bitmap_published={}",
            self.metrics.dedup_hits,
            self.metrics.dedup_misses,
            self.metrics.dedup_skipped_units,
            self.metrics.dedup_hit_failures,
            self.metrics.dedup_lookup_ops,
            self.metrics.dedup_live_check_ops,
            self.metrics.dedup_stale_index_entries,
            self.metrics.dedup_hit_commit_ops,
            self.metrics.dedup_promotions_committed,
            self.metrics.dedup_promotions_failed,
            self.metrics.dedup_promote_skipped_inflight,
            self.metrics.dedup_cleanup_reconstruct_errors,
            self.metrics.dedup_cleanup_delete_errors,
            self.metrics.dedup_rescan_cycles,
            self.metrics.dedup_rescan_skipped_cycles,
            self.metrics.dedup_rescan_blocks,
            self.metrics.dedup_rescan_hits,
            self.metrics.dedup_rescan_misses,
            self.metrics.dedup_rescan_errors,
            self.metrics.dedup_cold_tail_blocks,
            self.metrics.dedup_cold_tail_already_warm,
            self.metrics.dedup_cold_tail_errors,
            self.metrics.dedup_cold_tail_remaps,
            self.metrics.dedup_cold_tail_drained,
            self.metrics.dedup_orphan_demoted,
            self.metrics.dedup_orphan_retired,
            self.metrics.dedup_orphan_skipped_hot,
            self.metrics.dedup_orphan_laps,
            self.metrics.dedup_scrub_retired,
            self.metrics.dedup_ref_bitmap_published
        );
        let _ = writeln!(
            out,
            "dedup_ns: lookup={} live_check={} stale_delete={} hit_commit={}",
            self.metrics.dedup_lookup_ns,
            self.metrics.dedup_live_check_ns,
            self.metrics.dedup_stale_delete_ns,
            self.metrics.dedup_hit_commit_ns
        );
        let _ = writeln!(
            out,
            "gc: cycles={} paused_cycles={} candidates={} rewrite_attempts={} rewritten_blocks={} retired_in={} retired_reclaimed={} retired_depth={} grace_deferred={} rc_rejected={} compactable_dead={} slot_evac_cand={} slot_evac_blocks={} slot_evac_incomplete={} slot_evac_costcap={} lineage_freed={} lineage_idempotent={} reclaim_stuck={} premature_free_averted={} errors={}",
            self.metrics.gc_cycles,
            self.metrics.gc_paused_cycles,
            self.metrics.gc_candidates_found,
            self.metrics.gc_rewrite_attempts,
            self.metrics.gc_blocks_rewritten,
            self.metrics.pba_blocks_retired,
            self.metrics.gc_retired_blocks_reclaimed,
            self.metrics.gc_retired_blocks_depth,
            self.metrics.gc_reclaim_grace_deferred,
            self.metrics.gc_reclaim_rc_rejected,
            self.metrics.gc_compactable_dead_blocks,
            self.metrics.gc_slot_evac_candidates,
            self.metrics.gc_slot_evac_blocks,
            self.metrics.gc_slot_evac_incomplete_skips,
            self.metrics.gc_slot_evac_cost_cap_skips,
            self.metrics.gc_lineage_freed_blocks,
            self.metrics.gc_lineage_idempotent_frees,
            self.metrics.pba_reclaim_stuck,
            self.metrics.gc_reclaim_premature_free_averted,
            self.metrics.gc_errors
        );
        let _ = writeln!(
            out,
            "gc_reclaim_parallel: enabled={} workers={} passes={} idle_passes={} blocks={} busy_ns={}",
            u8::from(crate::gc::runner::reclaim_parallel_enabled()),
            self.metrics.gc_reclaim_parallel_workers,
            self.metrics.gc_reclaim_parallel_passes,
            self.metrics.gc_reclaim_parallel_idle_passes,
            self.metrics.gc_reclaim_parallel_blocks,
            self.metrics.gc_reclaim_parallel_busy_ns,
        );
        let _ = writeln!(
            out,
            "defrag: mode={} targets={} target_blocks={} quarantine_free={} reserve={} completed={} cancelled={} stale={} cycles={} laps={} retired_windows={} scan_timeboxed={} scan_lock_skip={} walk_skip={} ring_full_aborts={} classified={} clusters_ok={} clusters_rej={} candidates={} selected={} reappended={} dedup_rejected={} stripe_starved_batches={} group_aligned={} group_unaligned={} group_short={} group_fallback_units={} group_unused_blocks={} raw_split_units={} raw_split_pieces={} recut_units={} recut_blocks_before={} recut_blocks_after={}",
            self.metrics.gc_defrag_mode_active,
            self.metrics.gc_defrag_targets_active,
            self.metrics.gc_defrag_target_blocks,
            self.metrics.allocator_quarantine_free_blocks,
            self.metrics.allocator_stripe_reserve_blocks,
            self.metrics.gc_defrag_segments_completed,
            self.metrics.gc_defrag_segments_cancelled,
            self.metrics.gc_defrag_targets_stale,
            self.metrics.gc_defrag_cycles,
            self.metrics.gc_defrag_retired_laps,
            self.metrics.gc_defrag_retired_windows_selected,
            self.metrics.gc_defrag_scan_timeboxed,
            self.metrics.gc_defrag_scan_lock_skipped,
            self.metrics.gc_defrag_walk_skipped,
            self.metrics.gc_rewrite_ring_full_aborts,
            self.metrics.gc_defrag_windows_classified,
            self.metrics.gc_defrag_clusters_qualified,
            self.metrics.gc_defrag_clusters_rejected,
            self.metrics.gc_defrag_candidates,
            self.metrics.gc_defrag_blocks_selected,
            self.metrics.gc_defrag_blocks_moved,
            self.metrics.gc_defrag_dedup_hits_rejected,
            self.metrics.flush_writer_stripe_starved_batches,
            self.metrics.flush_writer_group_aligned_ops,
            self.metrics.flush_writer_group_unaligned_ops,
            self.metrics.flush_writer_group_short_extent_allocs,
            self.metrics.flush_writer_group_fallback_units,
            self.metrics.flush_writer_group_unused_blocks,
            self.metrics.flush_writer_raw_split_units,
            self.metrics.flush_writer_raw_split_pieces,
            self.metrics.flush_writer_recut_units,
            self.metrics.flush_writer_recut_blocks_before,
            self.metrics.flush_writer_recut_blocks_after
        );
        if let Some(h) = &self.heat {
            let _ = writeln!(
                out,
                "heat: buckets={} nonzero={} never_scanned={} epoch={} max_count={} bucket_blocks={} refresh_cycles={} lbas_scanned={} bumps={} sweeps={} adaptive_cycles={} reclaim_deferred={} reclaim_confirmed={} scans_skipped={} force_confirm={} defer_suppressed={} yield_milli={} cold_tail_pushed={} cold_tail_dropped={}",
                h.n_buckets,
                h.nonzero_buckets,
                h.never_scanned_buckets,
                h.current_epoch,
                h.max_count,
                h.bucket_size_blocks,
                self.metrics.heat_refresh_cycles,
                self.metrics.heat_refresh_lbas_scanned,
                self.metrics.heat_bumps,
                self.metrics.heat_sweeps_completed,
                self.metrics.heat_refresh_adaptive_cycles,
                self.metrics.gc_heat_deferred_extents,
                self.metrics.gc_heat_confirmed_extents,
                self.metrics.gc_heat_scans_skipped,
                self.metrics.gc_heat_force_confirm_passes,
                self.metrics.gc_heat_defer_suppressed,
                h.confirm_yield_milli,
                self.metrics.gc_heat_cold_tail_pushed,
                self.metrics.gc_heat_cold_tail_dropped
            );
        }
        let _ = writeln!(
            out,
            "discard: ops={} lbas={} blocks_freed={}",
            self.metrics.volume_discard_ops,
            self.metrics.volume_discard_lbas,
            self.metrics.discard_blocks_freed
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_reaches_status_text() {
        let with = |recovery| EngineStatusSnapshot {
            chunklet_recovery: Some(recovery),
            ..EngineStatusSnapshot::default()
        };
        let mut recovery = ChunkletRecoverySnapshot {
            priority: "low".into(),
            work: "rebuild".into(),
            user_io_busy: true,
            bytes_per_sec: 200 << 20,
            bytes_left: 600 << 30,
            ..Default::default()
        };
        let text = with(recovery.clone()).render_text();
        assert!(
            text.contains(
                "chunklet_recovery: priority=low work=rebuild user_io=busy rate_mib_s=200 \
                 left_gib=600 eta_min=52 short_chunklets=0 needs_new_disk=0"
            ),
            "{text}"
        );
        assert!(!text.contains("RECOVERY_ROOM_LOW"));
        (recovery.bytes_per_sec, recovery.short_chunklets) = (0, 7);
        let text = with(recovery.clone()).render_text();
        assert!(text.contains("eta_min=- short_chunklets=7"), "{text}");
        assert!(text.contains("RECOVERY_ROOM_LOW: if another disk fails, 7 chunklets"), "{text}");
        assert!(text.contains("chunklet_write_intents: off records=0"), "{text}");
        assert!(!text.contains("PARITY_UNRELIABLE"), "{text}");
        recovery.unreliable_stripes = 3;
        let text = with(recovery).render_text();
        assert!(text.contains("PARITY_UNRELIABLE: 3 stripes"), "{text}");
    }

    #[test]
    fn lock_contention_reaches_status_text() {
        let stats = onyx_chunklet::LockContentionStats {
            write_calls: 7,
            write_buckets: 70,
            same_group: 3,
            same_group_ns: 300,
            alias: 2,
            alias_ns: 200,
            reader: 1,
            reader_ns: 100,
            exact_waits: 4,
            exact_wait_ns: 400,
            exact_mode: true,
        };
        let status = EngineStatusSnapshot {
            chunklet_write_path: Some(ChunkletWritePathSnapshot::default()),
            chunklet_lock_contention: vec![ChunkletLockContentionSnapshot::new(
                "lv3", "range", stats,
            )],
            ..EngineStatusSnapshot::default()
        };
        assert!(status.render_text().contains(
            "chunklet_lock_contention: role=lv3 table=range calls=7 buckets=70 same_group=3 \
             same_group_ns=300 alias=2 alias_ns=200 reader=1 reader_ns=100 exact_waits=4 \
             exact_wait_ns=400 exact_mode=1"
        ));
    }

    #[test]
    fn durability_frontiers_reach_status_json_and_text() {
        let status = EngineStatusSnapshot {
            buffer_next_seq: Some(44),
            buffer_applied_frontier: Some(42),
            buffer_durable_seq: Some(41),
            metadb_durable_buffer_seq: 41,
            ..EngineStatusSnapshot::default()
        };

        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json["buffer_next_seq"], 44);
        assert_eq!(json["buffer_applied_frontier"], 42);
        assert_eq!(json["buffer_durable_seq"], 41);
        assert_eq!(json["metadb_durable_buffer_seq"], 41);

        let text = status.render_text();
        assert!(text.contains("buffer_next_seq: 44"));
        assert!(text.contains("buffer_applied_frontier: 42"));
        assert!(text.contains("buffer_durable_seq: 41"));
        assert!(text.contains("metadb_durable_buffer_seq: 41"));
    }

    #[test]
    fn stage_reorder_metrics_reach_status_text() {
        let status = EngineStatusSnapshot {
            metrics: EngineMetricsSnapshot {
                buffer_append_stage_window_wait_ns: 101,
                buffer_append_stage_window_wait_events: 2,
                buffer_stage_reorder_out_of_order: 3,
                buffer_stage_reorder_current: 4,
                buffer_stage_reorder_max: 5,
                buffer_stage_reorder_max_distance: 6,
                buffer_stage_reorder_gap_events: 7,
                buffer_stage_reorder_gap_wait_ns: 8,
                buffer_stage_reorder_duplicate: 9,
                buffer_stage_reorder_stale: 10,
                buffer_stage_reorder_faults: 11,
                ..EngineMetricsSnapshot::default()
            },
            ..EngineStatusSnapshot::default()
        };

        let text = status.render_text();
        assert!(text.contains(
            "stage_reorder: stage_window_wait_events=2 stage_window_wait_ns=101 \
             out_of_order=3 current=4 max=5 \
             max_distance=6 gap_events=7 gap_wait_ns=8 duplicate=9 stale=10 faults=11"
        ));
    }

    #[test]
    fn read_pool_class_split_reaches_status_text() {
        let status = EngineStatusSnapshot {
            metrics: EngineMetricsSnapshot {
                read_pool_requests: 7,
                read_pool_worker_count: 32,
                read_pool_foreground_worker_count: 16,
                read_pool_class: vec![
                    crate::metrics::snapshot::ReadPoolClassSnapshot {
                        requests: 4,
                        batches: 2,
                        queue_wait_ns: 400,
                        submit_wait_ns: 200,
                        submit_batches: 2,
                        worker_busy_ns: 900,
                        queued: 3,
                        queued_peak: 9,
                        ..Default::default()
                    },
                    crate::metrics::snapshot::ReadPoolClassSnapshot {
                        requests: 3,
                        batches: 1,
                        queue_wait_ns: 30_000,
                        ..Default::default()
                    },
                ],
                read_pool_purpose_requests: vec![4, 0, 0, 0, 3],
                ..EngineMetricsSnapshot::default()
            },
            ..EngineStatusSnapshot::default()
        };

        let text = status.render_text();
        assert!(text.contains("workers=32 fg_workers=16"));
        assert!(text.contains(
            "read_pool_fg: requests=4 batches=2 queue_wait_ns=400 submit_wait_ns=200 \
             submit_batches=2 decode_ns=0 coalesce_wait_ns=0 worker_busy_ns=900 queued=3 \
             queued_peak=9"
        ));
        assert!(text.contains("read_pool_bg: requests=3 batches=1 queue_wait_ns=30000"));
        assert!(text.contains("read_pool_purpose: foreground=4 dedup_verify=0"));
        assert!(text.contains("dedup_scanner=3"));
    }

    #[test]
    fn chunklet_execution_snapshot_reaches_json_and_text() {
        let classes = onyx_chunklet::io::IoClass::ALL
            .into_iter()
            .enumerate()
            .map(
                |(index, class)| onyx_chunklet::io::IoExecutionClassSnapshot {
                    class,
                    batches: index as u64 + 1,
                    groups: index as u64 + 11,
                    ops: index as u64 + 21,
                    queue_wait_ns: index as u64 + 31,
                    queue_wait_max_ns: index as u64 + 41,
                    execute_ns: index as u64 + 51,
                    execute_max_ns: index as u64 + 61,
                },
            )
            .collect();
        let status = EngineStatusSnapshot {
            chunklet_io_execution: Some(
                onyx_chunklet::io::IoExecutionSnapshot {
                    enabled: true,
                    foreground_workers: 8,
                    background_workers: 12,
                    foreground_cpus: vec![0, 2, 4, 6],
                    background_cpus: vec![1, 3, 5, 7],
                    cpu_sets_disjoint: true,
                    classes,
                }
                .into(),
            ),
            ..EngineStatusSnapshot::default()
        };

        let json = serde_json::to_value(&status).unwrap();
        let execution = &json["chunklet_io_execution"];
        assert_eq!(execution["enabled"], true);
        assert_eq!(execution["foreground_workers"], 8);
        assert_eq!(execution["background_workers"], 12);
        assert_eq!(
            execution["foreground_cpus"],
            serde_json::json!([0, 2, 4, 6])
        );
        assert_eq!(
            execution["background_cpus"],
            serde_json::json!([1, 3, 5, 7])
        );
        assert_eq!(execution["cpu_sets_disjoint"], true);
        let classes = execution["classes"].as_array().unwrap();
        assert_eq!(classes.len(), 4);
        assert_eq!(classes[0]["class"], "foreground");
        assert_eq!(classes[1]["class"], "drain_data");
        assert_eq!(classes[2]["class"], "drain_meta");
        assert_eq!(classes[3]["class"], "maintenance");
        assert_eq!(classes[3]["batches"], 4);
        assert_eq!(classes[3]["groups"], 14);
        assert_eq!(classes[3]["ops"], 24);
        assert_eq!(classes[3]["queue_wait_ns"], 34);
        assert_eq!(classes[3]["queue_wait_max_ns"], 44);
        assert_eq!(classes[3]["execute_ns"], 54);
        assert_eq!(classes[3]["execute_max_ns"], 64);

        assert!(status.render_text().contains(
            "chunklet_io_execution: enabled=true foreground_workers=8 background_workers=12 foreground_cpus=[0, 2, 4, 6] background_cpus=[1, 3, 5, 7] cpu_sets_disjoint=true"
        ));
    }

    #[test]
    fn a_full_dedup_index_is_reported() {
        let text = |dedup_entries, dedup_slots| {
            EngineStatusSnapshot {
                metadb_memory: Some(MetaMemorySnapshot {
                    dedup_entries,
                    dedup_slots,
                    ..MetaMemorySnapshot::default()
                }),
                ..EngineStatusSnapshot::default()
            }
            .render_text()
        };
        assert!(text(849, 1_000).contains("metadb_dedup_cuckoo: entries=849 slots=1000 "));
        assert!(!text(849, 1_000).contains("DEDUP_INDEX_FULL"));
        assert!(text(850, 1_000).contains("DEDUP_INDEX_FULL: 850 of 1000 slots"));
        assert!(!text(0, 0).contains("DEDUP_INDEX_FULL"), "not sampled");
    }

    #[test]
    fn meta_headroom_low_is_reported_only_below_the_threshold() {
        let with_headroom = |high_water_pages, free_list_pages| EngineStatusSnapshot {
            metadb_memory: Some(MetaMemorySnapshot {
                meta_capacity_pages: 1_000,
                high_water_pages,
                free_list_pages,
                flush_rc_condense_deferred_headroom: 3,
                ..MetaMemorySnapshot::default()
            }),
            ..EngineStatusSnapshot::default()
        };
        // 1000 - 990 + 40 = 50 pages = 5 %.
        let low = with_headroom(990, 40).render_text();
        assert!(low.contains("capacity_pages=1000"), "{low}");
        assert!(
            low.contains("META_HEADROOM_LOW: 5.0% of the meta device is unallocated or free (condenses postponed: 3)"),
            "{low}"
        );
        // 1000 - 900 + 100 = 200 pages = 20 %.
        assert!(!with_headroom(900, 100).render_text().contains("META_HEADROOM_LOW"));
        // A growable file backend has no fixed capacity.
        let file = EngineStatusSnapshot {
            metadb_memory: Some(MetaMemorySnapshot::default()),
            ..EngineStatusSnapshot::default()
        };
        assert!(!file.render_text().contains("META_HEADROOM_LOW"));
    }

    #[test]
    fn alerts_are_the_capital_lines_of_the_text() {
        assert_eq!(EngineStatusSnapshot::default().alerts(), []);
        let status = EngineStatusSnapshot {
            meta_fenced: Some("no space: at all".into()),
            buffer_shards: vec![BufferShardSnapshot {
                lost_entries: 2,
                ..Default::default()
            }],
            ..EngineStatusSnapshot::default()
        };
        let alerts = status.alerts();
        let codes: Vec<&str> = alerts.iter().map(|alert| &*alert.code).collect();
        assert_eq!(codes, ["META_FENCED", "LV2_WRITES_LOST"]);
        assert_eq!(alerts[0].message, "no space: at all (restart required)");
    }
}
