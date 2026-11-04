use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::meta::store::MetaStore;
use crate::space::pba_lifecycle::PbaLifecycle;

/// Handle for the lineage-freed PBA drain thread.
///
/// Phase 5 ([[no-refcount-hot-path-design]]) moves PBA retirement off the
/// hot write path: the engine's commit path no longer maintains rc, so
/// retiring an exclusive PBA happens later, when Lineage GC clears its
/// dead-list segment past every snap_pin and emits a `WalOp::FreePbas`.
/// The metadb backend converts those WAL outcomes into a crossbeam
/// channel; this thread drains the channel and returns each PBA to the
/// allocator's free list. Because the metadb rc==0 proof does NOT cover
/// rc-untracked L2P sharing (compressed/packed units whose member LBAs share
/// one base PBA), the drain re-verifies every surfaced extent against the
/// live L2P (hazard barrier + all-volume `referenced_extents`) before acting:
/// truly-unreferenced extents go to [`PbaLifecycle::free_lineage_gc_proven`]
/// (candidate-cache evicted, duplicate surfaces absorbed idempotently); any
/// still-referenced extent is retired for `GcRunner` to reclaim once its last
/// reference dies.
///
/// The thread parks for `interval` between drains; channel sends from the
/// FreedPbasSink wake it implicitly when production resumes, since the
/// next park interval expires and we re-check.
pub(super) struct LineageFreedPbaDrainHandle {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl LineageFreedPbaDrainHandle {
    pub(super) fn start(
        meta: Arc<MetaStore>,
        pba_lifecycle: PbaLifecycle,
        interval: std::time::Duration,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();
        let thread = std::thread::Builder::new()
            .name("onyx-lineage-drain".into())
            .spawn(move || {
                while !stop_clone.load(Ordering::Relaxed) {
                    Self::drain_once(&meta, &pba_lifecycle);
                    std::thread::sleep(interval);
                }
                // Final drain so PBAs the GC emitted right before
                // shutdown still make it back to the allocator; rc-async
                // stages still on metadb's lanes land first.
                meta.wait_apply_idle();
                Self::drain_once(&meta, &pba_lifecycle);
            })
            .expect("spawn lineage drain thread");
        Self {
            stop,
            thread: Some(thread),
        }
    }

    fn drain_once(meta: &Arc<MetaStore>, pba_lifecycle: &PbaLifecycle) {
        // rc-async commits report the extents their refcount stages drove to
        // zero here instead of in the commit outcome. They are exactly the
        // writer's post-commit cleanup set, so they take its path: retire
        // (candidate-evict inside), then GcRunner's gated reclaim.
        let rc_freed = meta.drain_rc_freed_extents();
        if !rc_freed.is_empty() {
            pba_lifecycle.retire_committed_batch("rc_async_freed", &rc_freed);
        }
        let pbas = meta.drain_lineage_freed_pbas();
        if pbas.is_empty() {
            return;
        }
        // Within-batch duplicate PBAs are folded here; cross-batch / cross-crash
        // duplicates are absorbed idempotently by `retire_committed`.
        let extents = crate::meta::backend::coalesce_free_pbas_to_extents(&pbas);
        if extents.is_empty() {
            return;
        }

        // Phase 5 lineage surfaces rc==0 dead PBAs as free CANDIDATES. We do NOT
        // direct-free them here. The metadb rc==0 proof does NOT cover
        // rc-untracked L2P sharing (compressed / packed multi-LBA units share
        // one base PBA), so freeing requires a live-L2P reverify — and a reverify
        // done HERE, immediately on surfacing, raced the metadata pipeline: a
        // sibling reference already committed to LV2 but whose metadb L2P apply
        // was still in flight was transiently invisible to the scan, so a direct
        // free corrupted the sibling's reads (CRC; see
        // fixb_soak_exposed_referenced_extents_race).
        //
        // Instead RETIRE every surfaced extent and let the unified
        // `GcRunner::reclaim_retired_extents` (Gate-1 rc==0 + hazard barrier +
        // buffer-aware `referenced_extents` + reclaim-age grace) be the SOLE
        // committed→free path — the same retire→reclaim path the writer's
        // post-commit cleanup uses, which has soaked clean for hours. A retired
        // PBA is not in the allocator free list (so it cannot be reused under
        // us), and the reclaim path's delay + age grace lets any in-flight
        // sibling reference settle into the L2P before the reverify decides.
        // `retire_committed_batch` evicts the candidate cache. Survivors of the
        // precheck retire in ONE lock-amortized batch — the old per-extent
        // `retire_committed` paid the full lane-scan + free/retired/age lock
        // cost per surfaced extent, contending the allocator at the overwrite
        // rate from this background thread.
        let allocator = pba_lifecycle.allocator();
        let survivors: Vec<_> = extents
            .into_iter()
            .filter(|extent| {
                // Idempotent duplicate-surface absorb (mirrors the old
                // free_lineage_gc_proven precheck): metadb legitimately
                // re-surfaces the same PBA across GC cycles (documented
                // duplicate FreePbas). If a prior surface already
                // retired+reclaimed it, the PBA is now free / still retired —
                // retiring again would hit "retire_extent overlaps free
                // extent" and churn the retry queue. Skip it. (Harmless even
                // without this — grace + GcRunner Gate-2 prevent any bad free
                // — but this keeps the log + retry queue clean.)
                !allocator.is_extent_free(*extent) && !allocator.is_retired(extent.start)
            })
            .collect();
        pba_lifecycle.retire_committed_batch("lineage_gc_surfaced", &survivors);
    }

    pub(super) fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for LineageFreedPbaDrainHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MetaConfig;
    use crate::dedup::CandidateCache;
    use crate::meta::schema::BlockmapValue;
    use crate::metrics::EngineMetrics;
    use crate::space::allocator::SpaceAllocator;
    use crate::types::{CompressionAlgo, Lba, Pba, VolumeConfig, VolumeId};

    /// rc-async commits report their freed extents through metadb's rc-freed
    /// sink; the drain retires the whole extent of the replaced mapping, as the
    /// writer's post-commit cleanup would have.
    #[test]
    fn drain_retires_rc_async_freed_extents_whole() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = MetaConfig {
            path: Some(dir.path().to_path_buf()),
            dedup_shards: 1,
            dedup_cuckoo_buckets: 1_000_000,
            dedup_l1_cache_entries: 256_000,
            rc_authoritative_reclaim: true,
            ..MetaConfig::default()
        };
        let meta = Arc::new(MetaStore::open(&cfg).unwrap());
        meta.set_rc_async_override(Some(true));
        let vol = VolumeConfig {
            id: VolumeId("vol-drain".to_string()),
            size_bytes: 4096 * 64,
            block_size: 4096,
            compression: CompressionAlgo::Lz4,
            created_at: 10,
            zone_count: 4,
        };
        meta.put_volume(&vol).unwrap();
        let allocator = Arc::new(SpaceAllocator::new(4096 * 4096, 0));
        let metrics = Arc::new(EngineMetrics::default());
        let lifecycle = PbaLifecycle::new(allocator.clone(), CandidateCache::new(1, 1), metrics);

        let old_extent = allocator.allocate_extent(3).unwrap();
        let new_extent = allocator.allocate_extent(3).unwrap();
        let unit = |pba| BlockmapValue {
            pba,
            compression: 1,
            unit_compressed_size: 9000,
            unit_original_size: 32768,
            unit_lba_count: 8,
            offset_in_unit: 0,
            crc32: 1,
            slot_offset: 0,
            flags: 0,
        };
        meta.atomic_batch_write(&vol.id, &[(Lba(0), unit(old_extent.start))], 1)
            .unwrap();
        let cleanups = meta
            .atomic_batch_write(&vol.id, &[(Lba(0), unit(new_extent.start))], 1)
            .unwrap();
        assert!(cleanups.is_empty(), "rc-async reports nothing in the outcome");
        assert!(meta.rc_async_stats().commits >= 2);

        meta.wait_apply_idle();
        LineageFreedPbaDrainHandle::drain_once(&meta, &lifecycle);
        for off in 0..3 {
            assert!(
                allocator.is_retired(Pba(old_extent.start.0 + off)),
                "block {off} of the freed unit retired"
            );
            assert!(!allocator.is_retired(Pba(new_extent.start.0 + off)));
        }
        assert_eq!(allocator.retired_block_count_exact(), 3);
    }
}
