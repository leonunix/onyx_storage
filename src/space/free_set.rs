//! The free extents of one pool, answering "lowest-address extent with count
//! >= K" without walking the fragment belt under the region lock.
//!
//! Extents are kept by length: short runs ([`short_runs`]) in bitmaps whose
//! memory is bounded by the address range, long ones ([`long_runs`]) in tree
//! sets. On an aged pool nearly every free run is a few blocks long; as tree
//! entries the ~10^9 runs of a 49 TiB device would need on the order of 100 GB.
//!
//! ⚠ SELECTION MUST STAY FIRST-FIT-BY-ADDRESS. The indexes are used only to
//! *find* the lowest-address candidate faster — never to prefer a
//! smallest-sufficient (best-fit) extent. A size-indexed best-fit
//! deterministically corrupts the metadb L2P leaf codec (it assumes dense,
//! mostly-sequential PBAs; 2026-05-29 A/B: 3/3 best-fit runs broke
//! `compact_in_place`, 0/3 first-fit). The shadow property tests in this file
//! pin query-for-query equivalence with the plain linear scan.

mod long_runs;
mod short_runs;

use crate::space::extent::Extent;
use crate::types::Pba;
use long_runs::LongRuns;
use short_runs::ShortRuns;

/// Runs of at least this many blocks are "long". Keeps a short run inside two
/// bitmap chunks, and the number of long runs below `free blocks / 512`.
const SHORT_RUN_LIMIT: u32 = 512;

pub(crate) struct FreeSet {
    short: ShortRuns,
    long: LongRuns,
    /// Engine RAID geometry `(stripe_blocks, phase)`, fixed at startup.
    geom: Option<(u32, u32)>,
}

impl FreeSet {
    pub(crate) fn new() -> Self {
        Self {
            short: ShortRuns::new(),
            long: LongRuns::new(),
            geom: None,
        }
    }

    /// Configure the engine's fixed RAID geometry and (re)build the
    /// aligned-capacity indexes. Idempotent; `stripe <= 1` clears it.
    pub(crate) fn set_geometry(&mut self, stripe: u32, phase: u32) {
        self.geom = (stripe > 1).then_some((stripe, phase));
        self.short.set_geometry(stripe, phase);
        self.long.set_geometry(stripe, phase);
    }

    pub(crate) fn geometry(&self) -> Option<(u32, u32)> {
        self.geom
    }

    pub(crate) fn len(&self) -> usize {
        self.short.len() + self.long.len()
    }

    /// Σ count over the set — free blocks IN THIS SET (excludes lane-cached
    /// extents, which are drained out; the global `free_blocks` atomic counts
    /// those too, so ratios must use this for a consistent denominator).
    pub(crate) fn blocks_total(&self) -> u64 {
        self.short.blocks_total() + self.long.blocks_total()
    }

    /// Whole-stripe aligned capacity for the configured geometry; 0 when none
    /// is set. The stripe-floor matters: a confetti belt of 3-block fragments
    /// has nonzero raw aligned capacity but can host zero stripe writes, so
    /// summing the raw value would overstate capability ~33% and mask the
    /// defrag trigger. `stripe_capacity / blocks_total` = fraction of the free
    /// pool usable by stripe-aligned carves.
    pub(crate) fn stripe_capacity(&self) -> u64 {
        self.short.stripe_capacity() + self.long.stripe_capacity()
    }

    /// True when this set holds exactly `range` and nothing else.
    ///
    /// Structural counterpart to `blocks_total() == range.count`. Every insert
    /// here goes through [`Self::coalesce_insert`], so a fully-covered range is
    /// always ONE folded extent — which makes this the check to gate anything
    /// that publishes a whole range as free on. A block counter is a derived
    /// aggregate and can drift; the set contents are the authority.
    pub(crate) fn is_exactly(&self, range: Extent) -> bool {
        self.len() == 1 && self.first() == Some(range)
    }

    /// The lowest-address run starting at or after `pba`.
    fn next_from(&self, pba: Pba) -> Option<Extent> {
        let long = self.long.by_addr().range(Extent::single(pba)..).next();
        lower(self.short.next_from(pba.0), long.copied())
    }

    /// The runs starting at or after `from`, in address order.
    pub(crate) fn runs_from(&self, mut from: Pba) -> impl Iterator<Item = Extent> + '_ {
        std::iter::from_fn(move || {
            let run = self.next_from(from)?;
            from = Pba(run.start.0 + 1);
            Some(run)
        })
    }

    /// Every run, in address order.
    pub(crate) fn runs(&self) -> impl Iterator<Item = Extent> + '_ {
        self.runs_from(Pba(0))
    }

    /// The run with the greatest start `<= pba`, if it contains `pba` or ends
    /// exactly there.
    pub(crate) fn reaching(&self, pba: Pba) -> Option<Extent> {
        let long = self
            .long
            .by_addr()
            .range(..=Extent::single(pba))
            .next_back()
            .copied()
            .filter(|run| run.end_pba() >= pba);
        // Runs are disjoint, so both can reach `pba` only when one ends there
        // and the other starts there.
        match (self.short.reaching(pba.0), long) {
            (Some(a), Some(b)) => Some(if a.start > b.start { a } else { b }),
            (a, b) => a.or(b),
        }
    }

    /// The run starting exactly at `pba`.
    pub(crate) fn starting_at(&self, pba: Pba) -> Option<Extent> {
        self.reaching(pba).filter(|run| run.start == pba)
    }

    /// The runs sharing a block with `extent`, in address order.
    pub(crate) fn runs_overlapping(&self, extent: Extent) -> impl Iterator<Item = Extent> + '_ {
        let first = self
            .reaching(extent.start)
            .filter(|run| run.start < extent.start && run.end_pba() > extent.start);
        first.into_iter().chain(
            self.runs_from(extent.start)
                .take_while(move |run| run.start < extent.end_pba()),
        )
    }

    /// The lowest-address run sharing a block with `extent`.
    pub(crate) fn overlapping(&self, extent: Extent) -> Option<Extent> {
        self.runs_overlapping(extent).next()
    }

    /// Blocks of `extent` that are free in this set.
    pub(crate) fn overlap_blocks(&self, extent: Extent) -> u64 {
        self.runs_overlapping(extent)
            .map(|run| run.end_pba().min(extent.end_pba()).0 - run.start.max(extent.start).0)
            .sum()
    }

    /// Plain insert (no coalescing) — for split remainders that are never
    /// adjacent to another free extent by construction.
    ///
    /// The run must overlap nothing stored. A violation is always an upstream
    /// bug worth seeing, so it is logged; and it is folded, because storing
    /// both runs would hand the shared blocks to two writers and inflate
    /// `blocks_total`, which lets a defrag quarantine holding LIVE blocks look
    /// fully free. Both ended in foreground `CRC mismatch` on an LBA whose
    /// mapping was intact (2026-08-12).
    pub(crate) fn insert(&mut self, extent: Extent) {
        if let Some(existing) = self.overlapping(extent) {
            tracing::error!(
                start = extent.start.0,
                blocks = extent.count,
                existing_start = existing.start.0,
                existing_blocks = existing.count,
                "FreeSet::insert: run overlaps an already-free run — folding instead of \
                 corrupting the indexes"
            );
            self.coalesce_insert(extent);
            return;
        }
        self.store(extent);
    }

    fn store(&mut self, extent: Extent) {
        if extent.count < SHORT_RUN_LIMIT {
            self.short.insert(extent);
        } else {
            self.long.insert(extent);
        }
    }

    /// Remove the extent starting where `extent` does.
    pub(crate) fn remove(&mut self, extent: &Extent) -> bool {
        self.take(extent).is_some()
    }

    /// [`Self::remove`], returning the extent that was ACTUALLY stored.
    ///
    /// Callers that decided what to do with a run before removing it (the
    /// plan-then-mutate refill) must act on the stored span, not the one they
    /// planned: the probe only matches by start, so an intervening coalesce can
    /// leave a different span at that address. Acting on the planned count would
    /// hand out or re-insert blocks that were never in the run — a double
    /// allocation.
    pub(crate) fn take(&mut self, extent: &Extent) -> Option<Extent> {
        let taken = self
            .short
            .take(extent.start)
            .or_else(|| self.long.take(extent.start))?;
        if taken.count != extent.count {
            tracing::warn!(
                start = extent.start.0,
                probe_blocks = extent.count,
                stored_blocks = taken.count,
                "FreeSet::take: probe count differs from the stored run"
            );
        }
        Some(taken)
    }

    /// Lowest-address extent (any size).
    pub(crate) fn first(&self) -> Option<Extent> {
        self.next_from(Pba(0))
    }

    /// FIRST-FIT-BY-ADDRESS: the lowest-address extent with `count >=
    /// min_count`, exactly `runs().find(|e| e.count >= min_count)`.
    pub(crate) fn first_fit(&self, min_count: u32) -> Option<Extent> {
        lower(
            self.short.first_fit(min_count),
            self.long.first_fit(min_count),
        )
    }

    /// FIRST-FIT-BY-ADDRESS over the stripe-carve predicate: the
    /// lowest-address extent that can host an aligned `need`-block carve
    /// (`need` a multiple of `stripe`, alignment `(pba + phase) % stripe == 0`),
    /// i.e. whose [`eff_count`] is at least `need`.
    ///
    /// Indexed only for the configured geometry. Another one (tests,
    /// hypothetical multi-geometry callers) gets the same answer from a scan of
    /// the runs long enough — never let a hot path take it: in 2026-07 that scan
    /// cost 65 ms/call under the global free lock.
    pub(crate) fn first_fit_aligned(&self, need: u32, stripe: u32, phase: u32) -> Option<Extent> {
        debug_assert!(stripe > 1 && need > 0 && need.is_multiple_of(stripe));
        lower(
            self.short.first_fit_aligned(need, stripe, phase),
            self.long.first_fit_aligned(need, stripe, phase),
        )
    }

    /// Runs of at least `min_count` blocks, WIDEST FIRST (highest address first
    /// among equals).
    ///
    /// The supply side of design D1: a first-fit-by-address refill on an aged pool
    /// picks up the low-address singletons that a live block has pinned, which
    /// box-measured as 13 blocks (2.1 stripes) per run — so the write bundles it
    /// can then build are 2 stripes wide no matter how big the cap is. Walking
    /// by size hands the refill the region's intact material instead.
    ///
    /// Gathers and sorts the qualifying short runs on every call: acceptable for
    /// the off-by-default bias, not for a default path.
    ///
    /// ⚠ Only the stripe-reserve refill may use this, and only inside ONE region
    /// (`storage.stripe_refill_width_bias`). A GLOBAL widest-first pick is the
    /// best-fit policy that once corrupted the metadb L2P leaf codec by scattering
    /// a leaf's PBAs across the whole address space.
    pub(crate) fn widest_first(&self, min_count: u32) -> impl Iterator<Item = Extent> + '_ {
        let mut short: Vec<Extent> = std::iter::successors(self.short.next_from(0), |run| {
            self.short.next_from(run.start.0 + 1)
        })
        .filter(|run| run.count >= min_count)
        .collect();
        short.sort_unstable_by_key(|run| std::cmp::Reverse((run.count, run.start)));
        self.long.widest_first(min_count).chain(short)
    }

    /// Largest extent; the highest-address one among equals.
    pub(crate) fn largest(&self) -> Option<Extent> {
        self.long.largest().or_else(|| self.short.largest())
    }

    /// Insert `new`, folding it together with every stored run it touches.
    ///
    /// Folds OVERLAP as well as adjacency. Stored runs are disjoint by
    /// invariant, so an overlap means a caller released a block that was
    /// already free here; absorbing it keeps the set disjoint and
    /// `blocks_total` equal to the number of distinct free blocks. An overlap is
    /// always an upstream bug, so it is logged rather than absorbed quietly.
    pub(crate) fn coalesce_insert(&mut self, new: Extent) {
        let mut merged_start = new.start.0;
        let mut merged_end = new.end_pba().0;
        let mut overlapped = false;

        // At most one stored run contains or ends at `merged_start`, one starting
        // there included.
        if let Some(before) = self.reaching(Pba(merged_start)) {
            overlapped |= before.end_pba().0 > merged_start;
            merged_start = before.start.0;
            merged_end = merged_end.max(before.end_pba().0);
            self.remove(&before);
        }
        while let Some(after) = self.next_from(Pba(merged_start)) {
            if after.start.0 > merged_end {
                break;
            }
            overlapped |= after.start.0 < merged_end;
            merged_end = merged_end.max(after.end_pba().0);
            self.remove(&after);
        }

        if overlapped {
            tracing::error!(
                start = new.start.0,
                blocks = new.count,
                folded_start = merged_start,
                folded_blocks = merged_end - merged_start,
                "FreeSet::coalesce_insert: released run overlaps an already-free run — \
                 folding; the caller freed a block twice"
            );
        }

        self.store(Extent::new(
            Pba(merged_start),
            (merged_end - merged_start) as u32,
        ));
    }

    /// Test-only raw insert that keeps both indexes in sync — for tests that
    /// deliberately inject a free/retired inconsistency.
    #[cfg(test)]
    pub(crate) fn insert_for_test(&mut self, extent: Extent) {
        self.insert(extent);
    }

    /// Test-only full cross-index verification.
    #[cfg(test)]
    pub(crate) fn assert_consistent(&self) {
        self.short.assert_consistent();
        self.long.assert_consistent();
        // Disjointness. Overlapping stored runs make `blocks_total` count a
        // block twice and let `first_fit` hand the same block to two callers,
        // which is a data-integrity bug, not an accounting one.
        let mut prev_end = 0u64;
        let mut runs = 0;
        for run in self.runs() {
            assert!(
                run.start.0 >= prev_end,
                "overlapping stored runs: {run:?} starts before {prev_end}"
            );
            prev_end = run.end_pba().0;
            runs += 1;
        }
        assert_eq!(runs, self.len());
    }
}

/// The run with the lower start.
fn lower(a: Option<Extent>, b: Option<Extent>) -> Option<Extent> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Blocks of `run` from its first aligned PBA on: the largest aligned carve it
/// can host, before rounding to whole stripes.
fn eff_count(run: Extent, stripe: u32, phase: u32) -> u32 {
    let head = head_pad(run.start.0, stripe as u64, phase as u64);
    run.count.saturating_sub(head as u32)
}

/// `eff` rounded down to whole stripes.
fn stripe_floor(eff: u32, stripe: u32) -> u64 {
    (eff / stripe) as u64 * stripe as u64
}

/// Blocks below the first aligned PBA at/after `start`
/// (`(pba + phase) % stripe == 0`). Mirrors `SpaceAllocator::align_up_pba`.
fn head_pad(start: u64, stripe: u64, phase: u64) -> u64 {
    let r = (start + phase) % stripe;
    if r == 0 {
        0
    } else {
        stripe - r
    }
}

#[cfg(test)]
mod tests {
    //! Selection-identity pins. The load-bearing invariant is that every query
    //! answers EXACTLY what the old linear scan over the address-ordered set
    //! answered — first-fit-by-address, never best-fit (best-fit corrupts the
    //! metadb L2P leaf codec; see the module doc).
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::BTreeSet;

    /// The literal pre-FreeSet selection code, used as the oracle.
    fn shadow_first_fit(shadow: &BTreeSet<Extent>, k: u32) -> Option<Extent> {
        shadow.iter().find(|e| e.count >= k).copied()
    }

    fn shadow_hosts(e: Extent, need: u32, stripe: u32, phase: u32) -> bool {
        // carve_aligned_from_run's success predicate.
        let aligned = {
            let r = (e.start.0 + phase as u64) % stripe as u64;
            if r == 0 {
                e.start.0
            } else {
                e.start.0 + (stripe as u64 - r)
            }
        };
        aligned + need as u64 <= e.end_pba().0
    }

    fn shadow_first_fit_aligned(
        shadow: &BTreeSet<Extent>,
        need: u32,
        stripe: u32,
        phase: u32,
    ) -> Option<Extent> {
        shadow
            .iter()
            .find(|e| shadow_hosts(**e, need, stripe, phase))
            .copied()
    }

    fn shadow_largest(shadow: &BTreeSet<Extent>) -> Option<Extent> {
        shadow.iter().max_by_key(|e| e.count).copied()
    }

    /// FIRST-FIT pin: a lower-address big run must win over a higher-address
    /// tighter fit. This is the single test that fails if anyone ever
    /// "improves" the query to best-fit.
    #[test]
    fn first_fit_is_not_best_fit() {
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(100), 50));
        fs.insert(Extent::new(Pba(200), 10));
        assert_eq!(fs.first_fit(10), Some(Extent::new(Pba(100), 50)));
    }

    /// The hot-path short-circuit: on a stripe-reserve-shaped set (every extent
    /// a stripe multiple, so every extent qualifies for a one-stripe request)
    /// `first_fit` must skip the size-class walk and still answer exactly what
    /// the walk answered — the lowest-address extent.
    #[test]
    fn first_fit_short_circuit_matches_the_size_class_walk() {
        const STRIPE: u32 = 6;
        const PHASE: u32 = 2;
        let mut fs = FreeSet::new();
        let mut shadow = BTreeSet::new();
        // Aligned starts satisfy (start + 2) % 6 == 0: 4, 10, 16, ...
        // Deliberately many distinct size classes, inserted out of address order.
        // Disjoint, because a FreeSet's stored runs always are — overlapping runs
        // would double-count `blocks_total` and let `first_fit` hand the same
        // block to two callers.
        for (start, count) in [(118u64, 6u32), (4, 60), (64, 12), (94, 24), (76, 18)] {
            let e = Extent::new(Pba(start), count);
            fs.insert(e);
            shadow.insert(e);
        }
        fs.set_geometry(STRIPE, PHASE);

        // Every extent is >= one stripe ⇒ short-circuit territory.
        assert_eq!(fs.first_fit(STRIPE), shadow_first_fit(&shadow, STRIPE));
        assert_eq!(fs.first_fit(STRIPE), Some(Extent::new(Pba(4), 60)));
        assert_eq!(
            fs.first_fit_aligned(STRIPE, STRIPE, PHASE),
            shadow_first_fit_aligned(&shadow, STRIPE, STRIPE, PHASE)
        );
        // A request bigger than the smallest extent falls back to the walk and
        // must still agree.
        for need in [12u32, 18, 24, 60, 66] {
            assert_eq!(
                fs.first_fit(need),
                shadow_first_fit(&shadow, need),
                "need {need}"
            );
            assert_eq!(
                fs.first_fit_aligned(need, STRIPE, PHASE),
                shadow_first_fit_aligned(&shadow, need, STRIPE, PHASE),
                "aligned need {need}"
            );
        }
        // Short-circuit must NOT fire when a sub-stripe fragment is present: the
        // lowest-address extent no longer qualifies.
        let confetti = Extent::new(Pba(200), 1);
        fs.insert(confetti);
        shadow.insert(confetti);
        assert_eq!(fs.first_fit(STRIPE), shadow_first_fit(&shadow, STRIPE));
        let low = Extent::new(Pba(2), 1);
        fs.insert(low);
        shadow.insert(low);
        assert_eq!(
            fs.first_fit(STRIPE),
            shadow_first_fit(&shadow, STRIPE),
            "a 1-block extent at the lowest address must not be handed out for a \
             stripe request"
        );
        assert_eq!(fs.first_fit(1), Some(low));
        fs.assert_consistent();
    }

    /// A same-start insert used to keep the OLD extent in `by_addr` while
    /// pushing the NEW count into `by_size` / `by_eff` / `blocks_total`. In
    /// release (where the `debug_assert` is gone) that left a ghost size entry
    /// `first_fit` would hand out and an inflated block count that a defrag
    /// quarantine reads as "this window is fully free". Both surfaced as
    /// foreground `CRC mismatch` on intact mappings (box, 2026-08-12).
    #[test]
    fn duplicate_start_insert_folds_instead_of_corrupting_indexes() {
        const STRIPE: u32 = 6;
        let mut fs = FreeSet::new();
        fs.set_geometry(STRIPE, 2);
        fs.insert(Extent::new(Pba(100), 2));

        // Bigger span at the same start wins; counted once, not twice.
        fs.insert(Extent::new(Pba(100), 6));
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 6);
        assert_eq!(fs.first_fit(6), Some(Extent::new(Pba(100), 6)));

        // Smaller span at the same start is dropped, and must not shrink the
        // stored run or the count.
        fs.insert(Extent::new(Pba(100), 1));
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 6);
        assert_eq!(fs.first_fit(6), Some(Extent::new(Pba(100), 6)));
    }

    /// `coalesce_insert` folded only ADJACENT runs, so releasing a run that
    /// overlapped an already-free one stored both — double-counting the shared
    /// blocks and making them allocatable twice.
    #[test]
    fn coalesce_insert_folds_overlapping_runs() {
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(100), 4)); // 100..104

        // Overlaps the tail of the stored run and extends past it.
        fs.coalesce_insert(Extent::new(Pba(102), 4)); // 102..106
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 6, "100..106 is six distinct blocks");
        assert_eq!(fs.first_fit(1), Some(Extent::new(Pba(100), 6)));

        // Fully-contained re-release changes nothing.
        fs.coalesce_insert(Extent::new(Pba(101), 2));
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 6);

        // An exact duplicate of the stored run changes nothing.
        fs.coalesce_insert(Extent::new(Pba(100), 6));
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 6);

        // Bridging two stored runs still folds all three into one.
        fs.insert(Extent::new(Pba(110), 2)); // 110..112
        fs.coalesce_insert(Extent::new(Pba(105), 6)); // 105..111 overlaps both
        fs.assert_consistent();
        assert_eq!(fs.blocks_total(), 12, "100..112");
        assert_eq!(fs.first_fit(1), Some(Extent::new(Pba(100), 12)));
    }

    #[test]
    fn is_exactly_requires_one_run_covering_the_whole_range() {
        let range = Extent::new(Pba(60), 6);
        let mut fs = FreeSet::new();
        assert!(!fs.is_exactly(range), "empty set covers nothing");

        // Same block count, but split — a hole means it is NOT complete.
        fs.insert(Extent::new(Pba(60), 3));
        fs.insert(Extent::new(Pba(64), 3));
        assert_eq!(fs.blocks_total(), 6, "the counter alone says complete");
        assert!(!fs.is_exactly(range), "structure says otherwise");

        let mut fs = FreeSet::new();
        fs.coalesce_insert(Extent::new(Pba(60), 3));
        fs.coalesce_insert(Extent::new(Pba(63), 3));
        assert!(fs.is_exactly(range));
    }

    #[test]
    fn first_fit_fail_fast_and_edges() {
        let mut fs = FreeSet::new();
        assert_eq!(fs.first_fit(1), None);
        fs.insert(Extent::new(Pba(10), 4));
        fs.insert(Extent::new(Pba(20), 6));
        assert_eq!(fs.first_fit(7), None, "no run big enough");
        assert_eq!(fs.first_fit(5), Some(Extent::new(Pba(20), 6)));
        assert_eq!(fs.first_fit(1), Some(Extent::new(Pba(10), 4)));
    }

    /// Maintained aggregates (blocks_total / stripe_capacity) must track every
    /// mutation path: insert, remove, coalesce_insert, set_geometry (build,
    /// idempotent early-return, re-geometry, clear), and the
    /// u32::MAX extent edge. stripe_capacity floors eff to whole stripes —
    /// sub-stripe fragments contribute ZERO (they can host no stripe write).
    #[test]
    fn aggregates_track_all_mutation_paths() {
        const STRIPE: u32 = 6;
        const PHASE: u32 = 2;
        let mut fs = FreeSet::new();
        assert_eq!((fs.blocks_total(), fs.stripe_capacity()), (0, 0));

        // Insert/remove without geometry: stripe_capacity stays 0.
        fs.insert(Extent::new(Pba(10), 8));
        fs.insert(Extent::new(Pba(100), 5));
        assert_eq!((fs.blocks_total(), fs.stripe_capacity()), (13, 0));
        fs.assert_consistent();

        // Geometry build: Pba(10): (10+2)%6=0 → head 0 → eff 8 → floor 6.
        // Pba(100): (100+2)%6=0 → head 0 → eff 5 → floor 0 (sub-stripe!).
        fs.set_geometry(STRIPE, PHASE);
        assert_eq!(fs.stripe_capacity(), 6);
        // Idempotent early-return keeps them intact.
        fs.set_geometry(STRIPE, PHASE);
        assert_eq!((fs.blocks_total(), fs.stripe_capacity()), (13, 6));

        // Misaligned insert: Pba(30): (30+2)%6=2 → head 4 → eff 4 → floor 0.
        fs.insert(Extent::new(Pba(30), 8));
        assert_eq!((fs.blocks_total(), fs.stripe_capacity()), (21, 6));
        fs.assert_consistent();

        // coalesce_insert exercises remove + reinsert internally.
        fs.remove(&Extent::new(Pba(30), 8));
        fs.insert(Extent::new(Pba(18), 5));
        fs.coalesce_insert(Extent::new(Pba(23), 4)); // merges with [18,23)
                                                     // Sets now: [10,18) eff 8→6, [18,27) head 4 → eff 5→0, [100,105) eff 5→0.
        assert_eq!(fs.blocks_total(), 8 + 9 + 5);
        assert_eq!(fs.stripe_capacity(), 6);
        fs.assert_consistent();

        // Re-geometry (different stripe) rebuilds the sum:
        // [10,18): head_pad(10,4,0)=2 → eff 6 → floor 4;
        // [18,27): head 2 → eff 7 → floor 4; [100,105): head 0 → eff 5 → floor 4.
        fs.set_geometry(4, 0);
        assert_eq!(fs.stripe_capacity(), 12);
        fs.assert_consistent();
        // Clearing geometry zeroes stripe_capacity.
        fs.set_geometry(1, 0);
        assert_eq!(fs.stripe_capacity(), 0);
        fs.assert_consistent();

        // u32::MAX extents must not overflow the u64 sums.
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(0), u32::MAX));
        fs.insert(Extent::new(Pba(u32::MAX as u64), u32::MAX));
        assert_eq!(fs.blocks_total(), 2 * u32::MAX as u64);
        fs.set_geometry(STRIPE, PHASE);
        fs.assert_consistent();
    }

    /// count == u32::MAX is legal (rebuild splits >16 TiB gaps); the size-class
    /// cursor jump must not overflow.
    #[test]
    fn first_fit_handles_u32_max_counts() {
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(0), u32::MAX));
        fs.insert(Extent::new(Pba(u32::MAX as u64), u32::MAX));
        fs.insert(Extent::new(Pba(3 * u32::MAX as u64), 5));
        assert_eq!(fs.first_fit(u32::MAX), Some(Extent::new(Pba(0), u32::MAX)));
        assert_eq!(fs.first_fit(6), Some(Extent::new(Pba(0), u32::MAX)));
        assert_eq!(fs.first_fit(1), Some(Extent::new(Pba(0), u32::MAX)));
        fs.assert_consistent();
    }

    /// largest() must keep `max_by_key`'s last-wins tie: highest address among
    /// the maximal counts.
    #[test]
    fn largest_matches_max_by_key_tie_semantics() {
        let mut fs = FreeSet::new();
        let mut shadow = BTreeSet::new();
        for e in [
            Extent::new(Pba(10), 8),
            Extent::new(Pba(30), 8),
            Extent::new(Pba(50), 3),
        ] {
            fs.insert(e);
            shadow.insert(e);
        }
        assert_eq!(fs.largest(), shadow_largest(&shadow));
        assert_eq!(fs.largest(), Some(Extent::new(Pba(30), 8)));
    }

    /// A tight-but-aligned fragment at a lower address must beat a big run at a
    /// higher address, and vice versa — pure address order over the hosting set.
    #[test]
    fn first_fit_aligned_address_order_over_both_branches() {
        const STRIPE: u32 = 6;
        const PHASE: u32 = 2; // aligned starts: (pba+2)%6==0 -> 4,10,16,...
                              // Tight aligned fragment low, big run high.
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(10), 6)); // aligned, exactly need
        fs.insert(Extent::new(Pba(100), 40)); // big
        assert_eq!(
            fs.first_fit_aligned(6, STRIPE, PHASE),
            Some(Extent::new(Pba(10), 6))
        );
        // Big run low, tight aligned fragment high.
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(11), 40)); // big, misaligned start (hosts anyway)
        fs.insert(Extent::new(Pba(100), 6)); // aligned tight
        assert_eq!(
            fs.first_fit_aligned(6, STRIPE, PHASE),
            Some(Extent::new(Pba(11), 40))
        );
        // Misaligned tight fragment can't host; the aligned one further up wins.
        let mut fs = FreeSet::new();
        fs.insert(Extent::new(Pba(11), 6)); // tight, misaligned -> can't host
        fs.insert(Extent::new(Pba(22), 6)); // tight, aligned
        assert_eq!(
            fs.first_fit_aligned(6, STRIPE, PHASE),
            Some(Extent::new(Pba(22), 6))
        );
        assert_eq!(fs.first_fit_aligned(12, STRIPE, PHASE), None);
    }

    /// Shadow property test: random alloc/free traffic applied to FreeSet and
    /// a plain `BTreeSet<Extent>` in lockstep; every query must select the
    /// SAME extent as the literal old linear-scan code, and the side indexes
    /// must stay perfect mirrors. Even rounds configure the engine geometry
    /// (exercising the indexed path); odd rounds leave it unset and
    /// query random geometries (exercising the slack-scan fallback).
    #[test]
    fn shadow_equivalence_random_traffic() {
        let mut rng = StdRng::seed_from_u64(0x000a_110c_a70e);
        for round in 0..8usize {
            let mut fs = FreeSet::new();
            let mut shadow: BTreeSet<Extent> = BTreeSet::new();
            // Seed: one big run, mimicking a fresh allocator.
            let seed = Extent::new(Pba(8), 100_000);
            fs.insert(seed);
            shadow.insert(seed);
            let fixed_geom = if round % 2 == 0 {
                let stripe = [2u32, 6, 384][(round / 2) % 3];
                let phase = (round as u32 * 7) % stripe;
                fs.set_geometry(stripe, phase);
                Some((stripe, phase))
            } else {
                None
            };
            let mut allocated: Vec<Extent> = Vec::new();

            for op in 0..4_000 {
                if op % 512 == 0 {
                    fs.assert_consistent(); // includes aggregate recompute
                }
                // Queries first — every one must agree with the oracle.
                let k = rng.gen_range(1..=64u32);
                assert_eq!(
                    fs.first_fit(k),
                    shadow_first_fit(&shadow, k),
                    "round {round} k {k}"
                );
                let (stripe, phase) = fixed_geom.unwrap_or_else(|| {
                    let s = [2u32, 6, 384][rng.gen_range(0..3)];
                    (s, rng.gen_range(0..s))
                });
                let need = stripe * rng.gen_range(1..=2u32);
                assert_eq!(
                    fs.first_fit_aligned(need, stripe, phase),
                    shadow_first_fit_aligned(&shadow, need, stripe, phase),
                    "round {round} need {need} stripe {stripe} phase {phase}"
                );
                assert_eq!(fs.largest(), shadow_largest(&shadow));
                assert_eq!(fs.first(), shadow.iter().next().copied());

                // Mutation: alloc (front-carve a first-fit hit) or free one back.
                if rng.gen_bool(0.55) {
                    let want = rng.gen_range(1..=32u32);
                    if let Some(e) = fs.first_fit(want) {
                        assert_eq!(Some(e), shadow_first_fit(&shadow, want));
                        fs.remove(&e);
                        shadow.remove(&e);
                        let take = rng.gen_range(1..=e.count.min(want));
                        allocated.push(Extent::new(e.start, take));
                        if e.count > take {
                            let rest = Extent::new(Pba(e.start.0 + take as u64), e.count - take);
                            fs.insert(rest);
                            shadow.insert(rest);
                        }
                    }
                } else if !allocated.is_empty() {
                    let e = allocated.swap_remove(rng.gen_range(0..allocated.len()));
                    fs.coalesce_insert(e);
                    // Oracle coalesce: the literal old coalesce_and_insert.
                    let mut s = e.start.0;
                    let mut end = e.end_pba().0;
                    if let Some(b) = shadow.range(..=e).next_back().copied() {
                        if b.end_pba().0 == s {
                            s = b.start.0;
                            shadow.remove(&b);
                        }
                    }
                    if let Some(a) = shadow.range(Extent::new(Pba(end), 0)..).next().copied() {
                        if a.start.0 == end {
                            end = a.end_pba().0;
                            shadow.remove(&a);
                        }
                    }
                    shadow.insert(Extent::new(Pba(s), (end - s) as u32));
                }
            }
            assert!(
                fs.runs().eq(shadow.iter().copied()),
                "round {round} end-state"
            );
            fs.assert_consistent();
        }
    }

    /// Runs of every length around the short/long limit and the bitmap chunk
    /// size, anywhere in a high address range, against a plain address-ordered
    /// set: every query answers what a scan of that set answers.
    #[test]
    fn mixed_lengths_match_an_address_ordered_set() {
        let mut rng = StdRng::seed_from_u64(0x0005_1021);
        for round in 0..12u64 {
            let mut fs = FreeSet::new();
            let mut shadow: BTreeSet<Extent> = BTreeSet::new();
            let stripe = [6u32, 8, 384][round as usize % 3];
            let phase = rng.gen_range(0..stripe);
            let late_geometry = round % 2 == 1;
            if !late_geometry {
                fs.set_geometry(stripe, phase);
            }
            let base = [0u64, 5_000_000_123][round as usize / 3 % 2];
            let span = 40_000u64;
            for op in 0..3_000 {
                if late_geometry && op == 1_500 {
                    fs.set_geometry(stripe, phase);
                }
                let longest = [3u32, 40, 700, 3000][rng.gen_range(0..4)];
                let new = Extent::new(
                    Pba(base + rng.gen_range(0..span)),
                    rng.gen_range(1..=longest),
                );
                let touching: Vec<Extent> = shadow
                    .iter()
                    .copied()
                    .filter(|e| e.start <= new.end_pba() && e.end_pba() >= new.start)
                    .collect();
                let shares = |e: &&Extent| e.start < new.end_pba() && e.end_pba() > new.start;
                let overlapping: Vec<Extent> = touching.iter().filter(shares).copied().collect();
                assert!(fs.runs_overlapping(new).eq(overlapping.iter().copied()));
                assert_eq!(fs.overlapping(new), overlapping.first().copied());
                assert_eq!(
                    fs.overlap_blocks(new),
                    overlapping
                        .iter()
                        .map(|e| e.end_pba().0.min(new.end_pba().0) - e.start.0.max(new.start.0))
                        .sum::<u64>()
                );
                if rng.gen_bool(0.5) {
                    if overlapping.is_empty() && rng.gen_bool(0.3) {
                        // Touching runs stay separate runs.
                        fs.insert(new);
                        shadow.insert(new);
                    } else if overlapping.is_empty() {
                        fs.coalesce_insert(new);
                        let (mut start, mut end) = (new.start.0, new.end_pba().0);
                        if let Some(before) = touching.iter().find(|e| e.end_pba() == new.start) {
                            shadow.remove(before);
                            start = before.start.0;
                        }
                        // Upwards, the unfolded neighbours of a folded run go too.
                        while let Some(after) = shadow.take(&Extent::single(Pba(end))) {
                            end = after.end_pba().0;
                        }
                        shadow.insert(Extent::new(Pba(start), (end - start) as u32));
                    }
                } else if let Some(&gone) = touching.first() {
                    assert_eq!(fs.take(&gone), Some(gone));
                    shadow.remove(&gone);
                } else {
                    assert_eq!(fs.take(&new), None);
                }

                let from = Pba(base + rng.gen_range(0..span + 4_000));
                let probe = Extent::single(from);
                assert_eq!(fs.runs_from(from).next(), shadow.range(probe..).next().copied());
                let below = shadow.range(..=probe).next_back().copied();
                assert_eq!(fs.reaching(from), below.filter(|e| e.end_pba() >= from));
                assert_eq!(fs.starting_at(from), shadow.get(&probe).copied());
                assert_eq!(fs.largest(), shadow_largest(&shadow));
                assert_eq!(fs.len(), shadow.len());
                let min = [1, 5, 300, 511, 512, 513, 1500][rng.gen_range(0..7)];
                assert_eq!(fs.first_fit(min), shadow_first_fit(&shadow, min));
                for stripe in [stripe, 10] {
                    let need = stripe * rng.gen_range(1..=60);
                    assert_eq!(
                        fs.first_fit_aligned(need, stripe, phase % stripe),
                        shadow_first_fit_aligned(&shadow, need, stripe, phase % stripe),
                    );
                }
                if op % 100 == 0 {
                    fs.assert_consistent();
                    assert!(fs.runs().eq(shadow.iter().copied()));
                    let mut widest: Vec<Extent> =
                        shadow.iter().copied().filter(|e| e.count >= min).collect();
                    widest.sort_by_key(|e| std::cmp::Reverse((e.count, e.start)));
                    assert!(fs.widest_first(min).eq(widest));
                }
            }
        }
    }
}

#[cfg(test)]
mod starve_bench {
    use super::*;

    /// Reproduce the fragmented-belt stall state: millions of MISALIGNED
    /// tight-class fragments (sizes 6..=10 with phase-mismatched starts), NO
    /// run >= need+stripe-1. Measures one first_fit_aligned call.
    /// Run: cargo test --release --lib bench_first_fit_aligned_starved -- --ignored --nocapture
    #[test]
    #[ignore = "perf microbench"]
    fn bench_first_fit_aligned_starved() {
        const STRIPE: u32 = 6;
        const PHASE: u32 = 2; // aligned starts: (s+2)%6==0
        let mut fs = FreeSet::new();
        // 3M fragments, stride 16, sizes cycling 6..=10, starts arranged so
        // (start+PHASE)%STRIPE != 0 AND align_up(start)+6 > end (never hosts).
        let mut n = 0u64;
        let mut start = 16u64;
        while n < 3_000_000 {
            let count = 6 + (n % 5) as u32; // 6..=10
                                            // choose start with head_pad > count-6 => cannot host aligned 6
            let mut s = start;
            loop {
                let head = {
                    let r = (s + PHASE as u64) % STRIPE as u64;
                    if r == 0 {
                        0
                    } else {
                        STRIPE as u64 - r
                    }
                };
                if head > (count - 6) as u64 {
                    break;
                }
                s += 1;
            }
            fs.insert(Extent::new(Pba(s), count));
            start = s + count as u64 + 8; // gap so no coalescing/hosting
            n += 1;
        }
        let t = std::time::Instant::now();
        let r = fs.first_fit_aligned(6, STRIPE, PHASE);
        let el = t.elapsed();
        println!(
            "SCAN fallback over 3M misaligned tight fragments: {:?} result={:?}",
            el, r
        );
        assert!(r.is_none());
        // and the healthy comparison: one aligned fragment near the front
        fs.insert(Extent::new(Pba(4), 6)); // (4+2)%6==0 aligned
        let t = std::time::Instant::now();
        let r2 = fs.first_fit_aligned(6, STRIPE, PHASE);
        println!(
            "SCAN with an aligned fragment at low address: {:?} result={:?}",
            t.elapsed(),
            r2
        );
        fs.remove(&Extent::new(Pba(4), 6));

        // Now with the engine geometry configured: the by_eff cursor jump.
        let t = std::time::Instant::now();
        fs.set_geometry(STRIPE, PHASE);
        println!(
            "set_geometry index build over 3M extents: {:?}",
            t.elapsed()
        );
        let t = std::time::Instant::now();
        let r3 = fs.first_fit_aligned(6, STRIPE, PHASE);
        println!("EFF-INDEX starved miss: {:?} result={:?}", t.elapsed(), r3);
        assert!(r3.is_none());
        fs.insert(Extent::new(Pba(4), 6));
        let t = std::time::Instant::now();
        let r4 = fs.first_fit_aligned(6, STRIPE, PHASE);
        println!(
            "EFF-INDEX with aligned fragment: {:?} result={:?}",
            t.elapsed(),
            r4
        );
        assert_eq!(r4, Some(Extent::new(Pba(4), 6)));
    }
}
