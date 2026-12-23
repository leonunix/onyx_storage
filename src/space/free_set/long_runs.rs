//! Runs of at least [`SHORT_RUN_LIMIT`](super::SHORT_RUN_LIMIT) blocks: an
//! address-ordered `BTreeSet` (the authority) plus a size and an
//! aligned-capacity index. ~70 B per run, affordable because runs this long
//! are few: at most `free blocks / 512`.

use std::collections::BTreeSet;
use std::ops::Bound;

use super::{eff_count, head_pad, stripe_floor};
use crate::space::extent::Extent;
use crate::types::Pba;

pub(super) struct LongRuns {
    /// Authority. `Extent`'s `Ord` is start-only, so iteration is by address.
    by_addr: BTreeSet<Extent>,
    /// Side index mirroring `by_addr` exactly: one `(count, start)` per extent.
    /// Starts are unique (at most one extent per start in `by_addr`), so the
    /// pairs are unique too.
    by_size: BTreeSet<(u32, u64)>,
    /// Engine RAID geometry `(stripe_blocks, phase)`, fixed at startup. When
    /// set (stripe > 1), `by_eff` is maintained and `first_fit_aligned` for
    /// THIS geometry is a size-class cursor jump instead of a scan.
    geom: Option<(u32, u32)>,
    /// Effective-aligned-capacity index for the configured geometry: one
    /// `(count - head_pad(start), start)` per extent (saturating at 0). An
    /// extent can host an aligned `need`-carve iff `eff >= need`, so
    /// "lowest-address hosting extent" is the same cursor-jump argmin as
    /// [`Self::first_fit`] — this kills the fragmented-belt pathology where
    /// millions of misaligned tight fragments were linearly slack-checked
    /// under the global free lock (65 ms/call at 3M fragments, box-measured
    /// as multi-second front-end stalls).
    by_eff: BTreeSet<(u32, u64)>,
    /// Σ count over `by_addr` — free blocks IN THIS SET (excludes lane-cached
    /// extents, which are drained out; the global `free_blocks` atomic counts
    /// those too, so ratios must use this field for a consistent denominator).
    blocks_total: u64,
    /// Σ floor(eff_count / stripe) * stripe over `by_addr` — WHOLE-stripe
    /// aligned capacity for the configured geometry; 0 when `geom` is None.
    /// The stripe-floor matters: a confetti belt of 3-block fragments has
    /// nonzero raw eff (eff = count − head_pad) but can host zero stripe
    /// writes, so summing raw eff would overstate capability ~33% and mask
    /// the defrag trigger. `stripe_capacity / blocks_total` = fraction of the
    /// free pool usable by stripe-aligned carves.
    stripe_capacity: u64,
}

impl LongRuns {
    pub(super) fn new() -> Self {
        Self {
            by_addr: BTreeSet::new(),
            by_size: BTreeSet::new(),
            geom: None,
            by_eff: BTreeSet::new(),
            blocks_total: 0,
            stripe_capacity: 0,
        }
    }

    /// Configure the engine's fixed RAID geometry and (re)build the
    /// effective-capacity index. Idempotent; `stripe <= 1` clears it.
    pub(super) fn set_geometry(&mut self, stripe: u32, phase: u32) {
        if stripe <= 1 {
            self.geom = None;
            self.by_eff.clear();
            self.stripe_capacity = 0;
            return;
        }
        if self.geom == Some((stripe, phase)) && self.by_eff.len() == self.by_addr.len() {
            // by_eff (and therefore stripe_capacity) is maintained whenever
            // geom is set, so both are already correct here.
            debug_assert_eq!(
                self.stripe_capacity,
                self.by_eff
                    .iter()
                    .map(|&(eff, _)| stripe_floor(eff, stripe))
                    .sum::<u64>()
            );
            return;
        }
        self.geom = Some((stripe, phase));
        let mut capacity = 0u64;
        self.by_eff = self
            .by_addr
            .iter()
            .map(|e| {
                let eff = eff_count(*e, stripe, phase);
                capacity += stripe_floor(eff, stripe);
                (eff, e.start.0)
            })
            .collect();
        self.stripe_capacity = capacity;
    }

    /// The runs in address order.
    pub(super) fn by_addr(&self) -> &BTreeSet<Extent> {
        &self.by_addr
    }

    pub(super) fn len(&self) -> usize {
        self.by_addr.len()
    }

    /// Σ count over the set — O(1) maintained aggregate (excludes lane caches).
    pub(super) fn blocks_total(&self) -> u64 {
        self.blocks_total
    }

    /// Whole-stripe aligned capacity for the configured geometry — O(1)
    /// maintained aggregate; 0 when no geometry is set.
    pub(super) fn stripe_capacity(&self) -> u64 {
        self.stripe_capacity
    }

    /// Insert a run that overlaps nothing stored ([`super::FreeSet::insert`]
    /// checks).
    pub(super) fn insert(&mut self, extent: Extent) {
        debug_assert!(!self.by_addr.contains(&extent));
        self.by_addr.insert(extent);
        self.by_size.insert((extent.count, extent.start.0));
        self.blocks_total += extent.count as u64;
        if let Some((stripe, phase)) = self.geom {
            let eff = eff_count(extent, stripe, phase);
            self.by_eff.insert((eff, extent.start.0));
            self.stripe_capacity += stripe_floor(eff, stripe);
        }
        debug_assert_eq!(self.by_addr.len(), self.by_size.len());
    }

    /// Remove the run starting at `start`, returning it as stored.
    pub(super) fn take(&mut self, start: Pba) -> Option<Extent> {
        let taken = self.by_addr.take(&Extent::single(start))?;
        let removed = self.by_size.remove(&(taken.count, taken.start.0));
        debug_assert!(removed, "by_size missing {taken:?}");
        self.blocks_total -= taken.count as u64;
        if let Some((stripe, phase)) = self.geom {
            let eff = eff_count(taken, stripe, phase);
            let removed_eff = self.by_eff.remove(&(eff, taken.start.0));
            debug_assert!(removed_eff, "by_eff missing {taken:?}");
            self.stripe_capacity -= stripe_floor(eff, stripe);
        }
        debug_assert_eq!(self.by_addr.len(), self.by_size.len());
        Some(taken)
    }

    /// Lowest-address extent (any size).
    pub(super) fn first(&self) -> Option<Extent> {
        self.by_addr.iter().next().copied()
    }

    /// FIRST-FIT-BY-ADDRESS: the lowest-address extent with `count >=
    /// min_count`. Exactly equivalent to
    /// `by_addr.iter().find(|e| e.count >= min_count)` — both compute the
    /// minimum start over the same candidate set — but via a cursor jump over
    /// the distinct size classes in `by_size` (each class's first entry is that
    /// class's lowest address) instead of walking the fragment belt.
    pub(super) fn first_fit(&self, min_count: u32) -> Option<Extent> {
        // When even the SMALLEST extent in the set is big enough, the candidate
        // set is the whole set and the address-argmin is simply the lowest-address
        // extent — two descents instead of one per distinct size class.
        //
        // This is not a corner case, it is the hot path: `stripe_reserve` holds
        // only stripe-aligned extents whose count is a multiple of `stripe` (the
        // `insert_classified` invariant), and the flush writer asks for exactly
        // one stripe, so every reserve extent qualifies on every call. Box-scale
        // bench (`aged_pool_bench`, 24.6 M extents): the walk cost 7.3 us/call at
        // 64 distinct reserve size classes, all of it inside the global free lock.
        if self
            .by_size
            .first()
            .is_some_and(|&(smallest, _)| smallest >= min_count)
        {
            return self.first();
        }
        let mut best: Option<(u64, u32)> = None;
        let mut lower = Bound::Included((min_count, 0u64));
        while let Some(&(count, start)) = self.by_size.range((lower, Bound::Unbounded)).next() {
            if best.is_none_or(|(bs, _)| start < bs) {
                best = Some((start, count));
            }
            // Skip the rest of this size class. Exclusive bound on (count,
            // u64::MAX) instead of (count + 1, 0): count == u32::MAX is legal
            // (rebuild splits >16 TiB gaps into u32::MAX extents) and must not
            // overflow.
            lower = Bound::Excluded((count, u64::MAX));
        }
        best.map(|(start, count)| Extent::new(Pba(start), count))
    }

    /// FIRST-FIT-BY-ADDRESS over the stripe-carve predicate: the
    /// lowest-address extent that can host an aligned `need`-block carve
    /// (`need` a multiple of `stripe`, alignment `(pba + phase) % stripe == 0`).
    ///
    /// Equivalent to `by_addr.iter().find(|e| carve_aligned_from_run(e, need,
    /// stripe, phase).is_some())`. Carve succeeds iff
    /// `count >= need + head(start)` with `head ∈ [0, stripe-1]`, so the
    /// hosting set is exactly:
    ///   - every extent with `count >= need + stripe - 1` (hosts regardless of
    ///     start) — found via `first_fit`; this branch is correctness-required,
    ///     not an optimization (the no-lane direct path and the lock-release
    ///     window between a failed refill and this fallback can both see big
    ///     runs), and
    ///   - extents with `count ∈ [need, need+stripe-2]` whose start passes the
    ///     slack check — per size class the slack bound is fixed and starts
    ///     ascend, so the first passing entry is that class's argmin.
    ///
    /// The answer is the address-argmin over both.
    ///
    /// When `(stripe, phase)` matches the configured geometry this is a pure
    /// cursor jump over `by_eff` (hosting ⟺ `eff >= need`) — O(D·log N) even
    /// when the belt is millions of misaligned tight fragments. The
    /// slack-check scan below remains as the geometry-mismatch fallback
    /// (tests / hypothetical multi-geometry callers): identical selection,
    /// but O(class size) on a hostless fragmented belt — never let a hot path
    /// take it (the 2026-07-03 oscillation was exactly this scan at 65 ms/call
    /// under the global free lock).
    pub(super) fn first_fit_aligned(&self, need: u32, stripe: u32, phase: u32) -> Option<Extent> {
        debug_assert!(stripe > 1 && need > 0 && need.is_multiple_of(stripe));
        if self.geom == Some((stripe, phase)) {
            // Same short-circuit as `first_fit`, over the hosting predicate:
            // hosting ⟺ `eff >= need`, so if the smallest `eff` in the set
            // already hosts, every extent hosts and the answer is the
            // lowest-address one.
            if self
                .by_eff
                .first()
                .is_some_and(|&(smallest_eff, _)| smallest_eff >= need)
            {
                return self.first();
            }
            // Cursor jump over distinct eff classes >= need; each class's
            // first entry is that class's lowest address; argmin over classes.
            let mut best: Option<(u64, u32)> = None;
            let mut lower = Bound::Included((need, 0u64));
            while let Some(&(eff, start)) = self.by_eff.range((lower, Bound::Unbounded)).next() {
                if best.is_none_or(|(bs, _)| start < bs) {
                    best = Some((start, eff));
                }
                lower = Bound::Excluded((eff, u64::MAX));
            }
            return best.map(|(start, _)| {
                // Return the stored extent (count from by_addr, not eff).
                *self
                    .by_addr
                    .get(&Extent::single(Pba(start)))
                    .expect("by_eff start must exist in by_addr")
            });
        }

        let mut best: Option<Extent> = self.first_fit(need.saturating_add(stripe - 1));
        // Tight classes: count in [need, need+stripe-2]. Guard the upper bound
        // against u32 overflow (need close to u32::MAX).
        let tight_end = need.saturating_add(stripe - 1); // exclusive
        for count in need..tight_end {
            // Within one class the max hostable head is fixed: head <= count - need.
            let max_head = (count - need) as u64;
            for &(_, start) in self.by_size.range((count, 0u64)..(count, u64::MAX)) {
                if best.is_some_and(|b| b.start.0 <= start) {
                    // Every later entry in this class has a larger start; no
                    // improvement possible here.
                    break;
                }
                let head = head_pad(start, stripe as u64, phase as u64);
                if head <= max_head {
                    best = Some(Extent::new(Pba(start), count));
                    break; // first passing entry is this class's argmin
                }
            }
        }
        best
    }

    /// Runs of at least `min_count` blocks, WIDEST FIRST.
    ///
    /// The supply side of design D1: a first-fit-by-address refill on an aged pool
    /// picks up the low-address singletons that a live block has pinned, which
    /// box-measured as 13 blocks (2.1 stripes) per run — so the write bundles it
    /// can then build are 2 stripes wide no matter how big the cap is. Walking
    /// `by_size` backwards hands the refill the region's intact material instead.
    ///
    /// ⚠ Only the stripe-reserve refill may use this, and only inside ONE region
    /// (`storage.stripe_refill_width_bias`). A GLOBAL widest-first pick is the
    /// best-fit policy that once corrupted the metadb L2P leaf codec by scattering
    /// a leaf's PBAs across the whole address space; confined to a region the span
    /// is bounded by the region (~200 MiB at 2048 regions), orders of magnitude
    /// under leaf v5's 16 TiB limit.
    pub(super) fn widest_first(&self, min_count: u32) -> impl Iterator<Item = Extent> + '_ {
        self.by_size
            .range((min_count, 0)..)
            .rev()
            .map(|&(count, start)| Extent::new(Pba(start), count))
    }

    /// Largest extent. Matches the old `iter().max_by_key(|e| e.count)`
    /// last-wins tie semantics: `by_size.last()` is (max count, max start).
    pub(super) fn largest(&self) -> Option<Extent> {
        self.by_size
            .last()
            .map(|&(count, start)| Extent::new(Pba(start), count))
    }

    /// Test-only full cross-index verification.
    #[cfg(test)]
    pub(super) fn assert_consistent(&self) {
        assert_eq!(self.by_addr.len(), self.by_size.len());
        for e in &self.by_addr {
            assert!(
                self.by_size.contains(&(e.count, e.start.0)),
                "by_size missing ({}, {})",
                e.count,
                e.start.0
            );
        }
        assert_eq!(
            self.blocks_total,
            self.by_addr.iter().map(|e| e.count as u64).sum::<u64>(),
            "blocks_total aggregate drifted"
        );
        // Disjointness. Overlapping stored runs make `blocks_total` count a
        // block twice and let `first_fit` hand the same block to two callers,
        // which is a data-integrity bug, not an accounting one.
        let mut prev_end = 0u64;
        for e in &self.by_addr {
            assert!(
                e.start.0 >= prev_end,
                "overlapping stored runs: {:?} starts before {}",
                e,
                prev_end
            );
            prev_end = e.end_pba().0;
        }
        if let Some((stripe, phase)) = self.geom {
            assert_eq!(self.by_addr.len(), self.by_eff.len());
            for e in &self.by_addr {
                assert!(
                    self.by_eff
                        .contains(&(eff_count(*e, stripe, phase), e.start.0)),
                    "by_eff missing start {}",
                    e.start.0
                );
            }
            assert_eq!(
                self.stripe_capacity,
                self.by_addr
                    .iter()
                    .map(|e| stripe_floor(eff_count(*e, stripe, phase), stripe))
                    .sum::<u64>(),
                "stripe_capacity aggregate drifted"
            );
        } else {
            assert!(self.by_eff.is_empty());
            assert_eq!(
                self.stripe_capacity, 0,
                "stripe_capacity must be 0 without geometry"
            );
        }
    }
}
