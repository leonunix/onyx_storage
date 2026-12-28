//! Release of blocks that only the dedup index still holds.
//!
//! Every dedup_index entry counts as one reference on its block, so a block
//! whose last mapping was overwritten stays allocated until its entries are
//! deleted. With authoritative refcounts a block's count is its mappings plus
//! its entries, which makes the test exact and cheap: nothing maps the block
//! when its count is no higher than its number of entries. No L2P walk is
//! involved, so the time to release a block depends on the size of the index
//! and not on the size of the volumes.
//!
//! The entries of one block lie anywhere in the index (it is ordered by hash),
//! so the work alternates between two laps: count the entries of every block,
//! then compare with the refcounts and delete the entries of unmapped blocks.
//!
//! Between the two laps entries come and go, and a dedup hit can map a block
//! again. None of that can lose data: deleting an entry only drops its
//! reference, and the block itself still has to pass the GC's own refcount
//! check. A wrong verdict costs a later dedup hit, a missed one costs a lap.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;

use crate::background;
use crate::dedup::config::DedupConfig;
use crate::dedup::CandidateCache;
use crate::error::OnyxResult;
use crate::meta::schema::{BlockmapValue, ContentHash};
use crate::meta::store::MetaStore;
use crate::metrics::EngineMetrics;
use crate::space::allocator::SpaceAllocator;
use crate::space::extent::Extent;
use crate::types::{Pba, BLOCK_SIZE};

/// Index entries deleted per metadata commit.
const DELETE_BATCH: usize = 256;
/// How often the pacer wakes.
const TICK: Duration = Duration::from_secs(1);

/// Delete index entries that still have the given value and retire the blocks
/// this leaves without any reference. Returns, per entry, whether it was
/// deleted, and the number of blocks newly retired.
///
/// The candidate cache forgets the blocks FIRST, so a verifier cannot promote
/// one that is about to be retired (same order as the flusher's cleanup).
pub(crate) fn delete_entries_and_retire(
    meta: &MetaStore,
    candidate: &CandidateCache,
    allocator: &SpaceAllocator,
    entries: &[(ContentHash, BlockmapValue)],
) -> OnyxResult<(Vec<bool>, u64)> {
    for (_, mapping) in entries {
        candidate.remove_by_pba(mapping.pba);
    }
    let deleted = meta.delete_dedup_entries_if_match(entries)?;
    let mut units: Vec<Extent> = entries
        .iter()
        .zip(&deleted)
        .filter(|(_, &deleted)| deleted)
        .map(|((_, mapping), _)| Extent::new(mapping.pba, mapping.physical_blocks(BLOCK_SIZE)))
        .collect();
    units.sort_unstable();
    units.dedup();
    let heads: Vec<Pba> = units.iter().map(|unit| unit.start).collect();
    let refcounts = meta.multi_get_refcounts(&heads)?;
    let mut refcounts = refcounts.into_iter();
    units.retain(|_| refcounts.next() == Some(0));
    let (retired, failed) = allocator.retire_extents_batch(&units, Instant::now());
    for extent in failed {
        tracing::warn!(
            pba = extent.start.0,
            blocks = extent.count,
            trail = crate::space::free_trace::describe_pba(extent.start)
                .as_deref()
                .unwrap_or("-"),
            "dedup entry deleted but its unreferenced blocks could not be retired"
        );
    }
    Ok((deleted, retired))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StepStats {
    /// Entries of mapped blocks, left alone.
    pub kept: u64,
    pub deleted: u64,
    pub retired_blocks: u64,
    /// This step finished a pair of laps.
    pub lap_done: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Count,
    Delete,
}

pub(crate) struct OrphanReclaim {
    phase: Phase,
    next_step: usize,
    counts: EntryCounts,
}

impl OrphanReclaim {
    pub(crate) fn new() -> Self {
        Self {
            phase: Phase::Count,
            next_step: 0,
            counts: EntryCounts::new(),
        }
    }

    /// One step (256 index pages) of the current lap. A step that fails is not
    /// repeated: its blocks wait for the next pair of laps.
    pub(crate) fn step(
        &mut self,
        meta: &MetaStore,
        candidate: &CandidateCache,
        allocator: &SpaceAllocator,
    ) -> OnyxResult<StepStats> {
        let mut stats = StepStats::default();
        if self.next_step >= meta.dedup_lap_steps() {
            self.next_step = 0;
            self.phase = match self.phase {
                Phase::Count => Phase::Delete,
                Phase::Delete => {
                    self.counts.clear();
                    stats.lap_done = true;
                    Phase::Count
                }
            };
            return Ok(stats);
        }
        let step = self.next_step;
        self.next_step += 1;
        match self.phase {
            Phase::Count => {
                meta.visit_dedup_lap_step(step, |_, entry| self.counts.add(entry.pba))?;
            }
            Phase::Delete => {
                let mut entries = Vec::new();
                meta.visit_dedup_lap_step(step, |hash, entry| entries.push((hash, entry)))?;
                let blocks: Vec<Pba> = entries.iter().map(|(_, entry)| entry.pba).collect();
                let refcounts = meta.multi_get_refcounts(&blocks)?;
                let orphans: Vec<(ContentHash, BlockmapValue)> = entries
                    .iter()
                    .zip(refcounts)
                    .filter(|((_, entry), refcount)| self.counts.orphaned(entry.pba, *refcount))
                    .map(|((hash, entry), _)| (*hash, entry.to_blockmap_value()))
                    .collect();
                stats.kept = (entries.len() - orphans.len()) as u64;
                for batch in orphans.chunks(DELETE_BATCH) {
                    let (deleted, retired) =
                        delete_entries_and_retire(meta, candidate, allocator, batch)?;
                    stats.deleted += deleted.iter().filter(|&&deleted| deleted).count() as u64;
                    stats.retired_blocks += retired;
                }
            }
        }
        Ok(stats)
    }

    /// Thread body: laps for as long as the engine runs, each one spread evenly
    /// over `dedup.orphan_reclaim_lap_secs`.
    pub(crate) fn run(
        metrics: &EngineMetrics,
        meta: &MetaStore,
        candidate: &CandidateCache,
        allocator: &SpaceAllocator,
        config: &ArcSwap<DedupConfig>,
        running: &AtomicBool,
    ) {
        let mut reclaim = Self::new();
        let mut due = 0.0f64;
        while running.load(Ordering::Relaxed) {
            background::sleep(running, TICK);
            let cfg = config.load();
            if !cfg.orphan_reclaim_enabled || cfg.orphan_reclaim_max_per_cycle == 0 {
                continue;
            }
            let per_tick = meta.dedup_lap_steps() as f64 * TICK.as_secs_f64()
                / cfg.orphan_reclaim_lap_secs.max(1) as f64;
            // Never owe more than one extra tick: a stall is not made up for
            // with a burst.
            due = (due + per_tick).min(2.0 * per_tick.max(1.0));
            while due >= 1.0 && running.load(Ordering::Relaxed) {
                due -= 1.0;
                match reclaim.step(meta, candidate, allocator) {
                    Ok(stats) => {
                        let add = |counter: &std::sync::atomic::AtomicU64, n: u64| {
                            counter.fetch_add(n, Ordering::Relaxed);
                        };
                        add(&metrics.dedup_orphan_demoted, stats.deleted);
                        add(&metrics.dedup_orphan_retired, stats.retired_blocks);
                        add(&metrics.dedup_orphan_skipped_hot, stats.kept);
                        add(&metrics.dedup_orphan_laps, stats.lap_done.into());
                    }
                    Err(e) => {
                        metrics.dedup_rescan_errors.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(error = %e, "dedup orphan release: step failed");
                    }
                }
            }
        }
    }
}

/// Number of index entries per block: an open-addressing table with the block
/// number in the upper 48 bits of a slot and the count in the lower 16. 11-21 B
/// per block with an entry.
struct EntryCounts {
    slots: Vec<u64>,
    used: usize,
}

/// Count value of a block found orphaned. The verdict sticks for the rest of
/// the lap: deleting its first entry lowers the refcount, so comparing again
/// for the next one would not be meaningful.
const ORPHANED: u64 = 0xFFFF;

impl EntryCounts {
    fn new() -> Self {
        Self {
            slots: vec![0; 1024],
            used: 0,
        }
    }

    fn clear(&mut self) {
        self.slots.fill(0);
        self.used = 0;
    }

    fn add(&mut self, pba: Pba) {
        if (self.used + 1) * 4 > self.slots.len() * 3 {
            let doubled = vec![0; self.slots.len() * 2];
            for slot in std::mem::replace(&mut self.slots, doubled) {
                if slot != 0 {
                    let idx = self.find(Pba(slot >> 16));
                    self.slots[idx] = slot;
                }
            }
        }
        let idx = self.find(pba);
        let slot = &mut self.slots[idx];
        if *slot == 0 {
            *slot = pba.0 << 16;
            self.used += 1;
        }
        // One below ORPHANED: a block with that many entries is never released
        // here, which no 4 KiB of content can reach.
        if *slot & 0xFFFF < ORPHANED - 1 {
            *slot += 1;
        }
    }

    /// Whether `refcount` leaves no room for a mapping of `pba`.
    fn orphaned(&mut self, pba: Pba, refcount: u32) -> bool {
        let idx = self.find(pba);
        let slot = &mut self.slots[idx];
        // Zero: an entry added since the count lap passed its page.
        let entries = *slot & 0xFFFF;
        let orphaned = entries == ORPHANED || (entries > 0 && u64::from(refcount) <= entries);
        if orphaned {
            *slot |= ORPHANED;
        }
        orphaned
    }

    /// The slot of `pba`, or the empty one where it belongs.
    fn find(&self, pba: Pba) -> usize {
        let mask = self.slots.len() - 1;
        let hash = pba.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut idx = (hash >> 32) as usize & mask;
        while self.slots[idx] != 0 && self.slots[idx] >> 16 != pba.0 {
            idx = (idx + 1) & mask;
        }
        idx
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MetaConfig;
    use crate::meta::schema::DedupEntry;
    use crate::types::{Lba, VolumeId};

    struct Env {
        _dir: tempfile::TempDir,
        meta: MetaStore,
        allocator: SpaceAllocator,
        candidate: CandidateCache,
        vol: VolumeId,
        seq: std::cell::Cell<u64>,
    }

    impl Env {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let meta = MetaStore::open(&MetaConfig {
                path: Some(dir.path().to_path_buf()),
                dedup_cuckoo_buckets: 10_000,
                rc_authoritative_reclaim: true,
                ..MetaConfig::default()
            })
            .unwrap();
            meta.create_blockmap_cf("v").unwrap();
            Self {
                _dir: dir,
                meta,
                allocator: SpaceAllocator::new(64 << 20, 1),
                candidate: CandidateCache::new(1, 1024),
                vol: VolumeId("v".into()),
                seq: 1.into(),
            }
        }

        /// A unit of `lbas` LBAs stored in `bytes` bytes at `slot_offset`.
        fn unit(&self, pba: Pba, slot_offset: u16, bytes: u32, lbas: u16) -> BlockmapValue {
            BlockmapValue {
                pba,
                compression: 1,
                unit_compressed_size: bytes,
                unit_original_size: u32::from(lbas) * BLOCK_SIZE,
                unit_lba_count: lbas,
                offset_in_unit: 0,
                crc32: 7,
                slot_offset,
                flags: 0,
            }
        }

        /// Map `unit` at `lba`, and at `copy` as dedup hits that promote every
        /// block of it.
        fn write_and_dedup(&self, unit: BlockmapValue, lba: u64, copy: u64) {
            let at = |offset| BlockmapValue {
                offset_in_unit: offset,
                ..unit
            };
            self.write(lba, (0..unit.unit_lba_count).map(at).collect());
            let hits: Vec<(Lba, BlockmapValue, ContentHash)> = (0..unit.unit_lba_count)
                .map(|offset| {
                    let hash = (lba + u64::from(offset)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                    let hash = hash.to_be_bytes();
                    (Lba(copy + u64::from(offset)), at(offset), hash)
                })
                .collect();
            let promotes: Vec<(ContentHash, DedupEntry)> = hits
                .iter()
                .map(|(_, value, hash)| (*hash, value.to_dedup_entry()))
                .collect();
            let seqs = vec![self.next_seq(); hits.len()];
            self.meta
                .atomic_batch_dedup_hits_with_promote(&self.vol, &hits, &promotes, &seqs)
                .unwrap();
        }

        fn write(&self, lba: u64, values: Vec<BlockmapValue>) {
            let batch: Vec<_> = (lba..).map(Lba).zip(values).collect();
            let blocks = batch.len() as u32;
            self.meta
                .atomic_batch_write(&self.vol, &batch, blocks)
                .unwrap();
        }

        /// Overwrite `count` LBAs with a block of their own.
        fn overwrite(&self, lba: u64, count: u64) {
            for lba in lba..lba + count {
                let pba = self.allocator.allocate_one().unwrap();
                self.write(lba, vec![self.unit(pba, 0, BLOCK_SIZE, 1)]);
            }
        }

        fn next_seq(&self) -> u64 {
            self.seq.set(self.seq.get() + 1);
            self.seq.get()
        }

        /// Run one count lap and one delete lap.
        fn laps(&self, reclaim: &mut OrphanReclaim) -> StepStats {
            self.meta.sync_durable().unwrap();
            let mut sum = StepStats::default();
            loop {
                let stats = reclaim
                    .step(&self.meta, &self.candidate, &self.allocator)
                    .unwrap();
                sum.kept += stats.kept;
                sum.deleted += stats.deleted;
                sum.retired_blocks += stats.retired_blocks;
                if stats.lap_done {
                    return sum;
                }
            }
        }
    }

    #[test]
    fn a_block_is_released_only_after_its_last_mapping_is_gone() {
        let env = Env::new();
        let mut reclaim = OrphanReclaim::new();
        // Four LBAs in one unit that takes three blocks.
        let blocks = env.allocator.allocate_extent(3).unwrap();
        let unit = env.unit(blocks.start, 0, 3 * BLOCK_SIZE - 100, 4);
        env.write_and_dedup(unit, 0, 100);
        assert_eq!(env.meta.get_refcount(blocks.start).unwrap(), 4 + 4 + 4);

        let kept = |kept| StepStats {
            kept,
            ..StepStats::default()
        };
        assert_eq!(env.laps(&mut reclaim), kept(4));
        env.overwrite(0, 4);
        env.overwrite(100, 3);
        assert_eq!(env.laps(&mut reclaim), kept(4), "one LBA still maps it");
        env.overwrite(103, 1);
        assert_eq!(env.meta.get_refcount(blocks.start).unwrap(), 4);

        let stats = env.laps(&mut reclaim);
        assert_eq!((stats.deleted, stats.retired_blocks), (4, 3));
        assert_eq!(env.meta.get_refcount(blocks.start).unwrap(), 0);
        assert_eq!(env.allocator.retired_candidates(10), vec![blocks]);
        assert_eq!(env.laps(&mut reclaim), StepStats::default());
    }

    /// Units packed into one block share its refcount: the block goes when the
    /// last unit of it is unmapped, and then with the entries of all of them.
    #[test]
    fn a_shared_block_is_released_with_the_entries_of_all_its_units() {
        let env = Env::new();
        let mut reclaim = OrphanReclaim::new();
        let slot = env.allocator.allocate_one().unwrap();
        env.write_and_dedup(env.unit(slot, 0, 1500, 2), 0, 100);
        env.write_and_dedup(env.unit(slot, 1500, 900, 1), 10, 110);

        env.overwrite(0, 2);
        env.overwrite(100, 2);
        assert_eq!(env.laps(&mut reclaim).deleted, 0);
        env.overwrite(10, 1);
        env.overwrite(110, 1);
        let stats = env.laps(&mut reclaim);
        assert_eq!((stats.deleted, stats.retired_blocks), (3, 1));
        assert!(env.allocator.is_retired(slot));
    }

    /// A block only a snapshot still maps is not an orphan.
    #[test]
    fn a_snapshot_keeps_its_blocks() {
        let env = Env::new();
        let mut reclaim = OrphanReclaim::new();
        let blocks = env.allocator.allocate_extent(2).unwrap();
        env.write_and_dedup(env.unit(blocks.start, 0, 2 * BLOCK_SIZE - 9, 2), 0, 100);
        env.meta.create_snapshot(&env.vol, "s", 1).unwrap();
        env.overwrite(0, 2);
        env.overwrite(100, 2);
        assert_eq!(env.laps(&mut reclaim).deleted, 0);

        let deletion = env.meta.begin_delete_snapshot(&env.vol, "s").unwrap();
        env.meta
            .finish_deletion(deletion.unwrap(), &mut |freed| {
                assert!(freed.into_extents()?.is_empty(), "the dedup index still refers to them");
                Ok(())
            })
            .unwrap();
        let stats = env.laps(&mut reclaim);
        assert_eq!((stats.deleted, stats.retired_blocks), (2, 2));
    }

    #[test]
    fn counts_survive_growth_and_a_verdict_sticks() {
        let mut counts = EntryCounts::new();
        let block = |n: u64| Pba(n * 7919 + 1);
        for n in 0..50_000 {
            for _ in 0..n % 5 {
                counts.add(block(n));
            }
        }
        for n in 0..50_000u64 {
            let entries = (n % 5) as u32;
            assert!(!counts.orphaned(block(n), entries + 1), "{n}: mapped once");
            assert_eq!(counts.orphaned(block(n), entries), entries > 0, "{n}");
            assert_eq!(counts.orphaned(block(n), 9), entries > 0, "{n}: verdict");
        }
        counts.clear();
        assert!(!counts.orphaned(block(1), 0));
    }
}
