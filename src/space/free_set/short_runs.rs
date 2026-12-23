//! Runs shorter than [`SHORT_RUN_LIMIT`]: two bitmaps per 1024-block chunk
//! (which blocks are free, and which of them start a run) and, over the chunks,
//! two max-trees that answer "first run at least this long" without walking the
//! fragments.
//!
//! Memory is bounded by the address range, not by the number of runs: 256 B per
//! chunk that holds a run, plus ~16 B per chunk of range. A tree set spends
//! ~70-100 B on EACH run, which an aged multi-TiB pool has hundreds of millions
//! of.

use std::ops::ControlFlow;

use super::{eff_count, stripe_floor, SHORT_RUN_LIMIT};
use crate::space::extent::Extent;
use crate::types::Pba;

const CHUNK_BLOCKS: u64 = 1024;
const WORDS: usize = (CHUNK_BLOCKS / 64) as usize;

// A run then reaches into at most the chunk after the one it starts in.
const _: () = assert!((SHORT_RUN_LIMIT as u64) < CHUNK_BLOCKS);

struct Chunk {
    free: [u64; WORDS],
    /// Set on the first block of every run, so two runs that happen to touch
    /// stay two runs, as in a set of extents.
    start: [u64; WORDS],
}

/// Complete binary tree over per-chunk maxima. `0` = no run starts there.
struct MaxTree {
    nodes: Vec<u16>,
}

impl MaxTree {
    fn new(leaves: usize) -> Self {
        debug_assert!(leaves.is_power_of_two());
        Self {
            nodes: vec![0; 2 * leaves],
        }
    }

    fn leaves(&self) -> usize {
        self.nodes.len() / 2
    }

    fn get(&self, leaf: usize) -> u16 {
        self.nodes[self.leaves() + leaf]
    }

    fn max(&self) -> u16 {
        self.nodes[1]
    }

    fn set(&mut self, leaf: usize, value: u16) {
        let mut node = self.leaves() + leaf;
        self.nodes[node] = value;
        while node > 1 {
            node /= 2;
            let max = self.nodes[2 * node].max(self.nodes[2 * node + 1]);
            if self.nodes[node] == max {
                break;
            }
            self.nodes[node] = max;
        }
    }

    /// Lowest leaf at or after `from` whose value is at least `min` (`min > 0`).
    fn first_at_least(&self, from: usize, min: u16) -> Option<usize> {
        let leaves = self.leaves();
        if from >= leaves {
            return None;
        }
        let mut node = leaves + from;
        // Climb until a subtree wholly at or after `from` qualifies…
        while self.nodes[node] < min {
            while node % 2 == 1 {
                node /= 2;
            }
            if node == 0 {
                return None;
            }
            node += 1;
        }
        // …then descend to its first qualifying leaf.
        while node < leaves {
            node *= 2;
            if self.nodes[node] < min {
                node += 1;
            }
        }
        Some(node - leaves)
    }

    /// Highest leaf whose value is at least `min` (`min > 0`).
    fn last_at_least(&self, min: u16) -> Option<usize> {
        if self.nodes[1] < min {
            return None;
        }
        let leaves = self.leaves();
        let mut node = 1;
        while node < leaves {
            node = 2 * node + 1;
            if self.nodes[node] < min {
                node -= 1;
            }
        }
        Some(node - leaves)
    }
}

pub(super) struct ShortRuns {
    /// Chunk number of `chunks[0]`. The covered range grows on demand, so a
    /// set costs what its region spans, wherever that lies.
    first_chunk: u64,
    /// `None` = no block of the chunk belongs to a run. Length = tree leaves.
    chunks: Vec<Option<Box<Chunk>>>,
    /// Longest run STARTING in each chunk.
    longest: MaxTree,
    /// Largest aligned capacity of a run starting in each chunk, for `geom`.
    widest: MaxTree,
    geom: Option<(u32, u32)>,
    len: usize,
    blocks_total: u64,
    stripe_capacity: u64,
}

impl ShortRuns {
    pub(super) fn new() -> Self {
        Self {
            first_chunk: 0,
            chunks: vec![None],
            longest: MaxTree::new(1),
            widest: MaxTree::new(1),
            geom: None,
            len: 0,
            blocks_total: 0,
            stripe_capacity: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn blocks_total(&self) -> u64 {
        self.blocks_total
    }

    pub(super) fn stripe_capacity(&self) -> u64 {
        self.stripe_capacity
    }

    pub(super) fn set_geometry(&mut self, stripe: u32, phase: u32) {
        let geom = (stripe > 1).then_some((stripe, phase));
        if self.geom == geom {
            return;
        }
        self.geom = geom;
        self.widest = MaxTree::new(self.chunks.len());
        let mut capacity = 0;
        if let Some((stripe, phase)) = geom {
            for idx in 0..self.chunks.len() {
                let mut widest = 0;
                self.each_run_in(idx, 0, |run| {
                    let eff = eff_count(run, stripe, phase);
                    capacity += stripe_floor(eff, stripe);
                    widest = widest.max(eff);
                    ControlFlow::Continue(())
                });
                self.widest.set(idx, widest as u16);
            }
        }
        self.stripe_capacity = capacity;
    }

    /// Insert a run that overlaps nothing stored.
    pub(super) fn insert(&mut self, run: Extent) {
        debug_assert!(run.count > 0 && run.count < SHORT_RUN_LIMIT);
        self.cover(run);
        self.for_each_word(run, |chunk, word, mask| {
            let chunk = chunk.get_or_insert_with(|| {
                Box::new(Chunk {
                    free: [0; WORDS],
                    start: [0; WORDS],
                })
            });
            debug_assert_eq!(chunk.free[word] & mask, 0, "overlaps a stored run");
            chunk.free[word] |= mask;
        });
        let (idx, bit) = self.locate(run.start.0).expect("covered above");
        self.chunks[idx].as_mut().expect("filled above").start[bit / 64] |= 1 << (bit % 64);
        self.len += 1;
        self.blocks_total += run.count as u64;
        if run.count as u16 > self.longest.get(idx) {
            self.longest.set(idx, run.count as u16);
        }
        if let Some((stripe, phase)) = self.geom {
            let eff = eff_count(run, stripe, phase);
            self.stripe_capacity += stripe_floor(eff, stripe);
            if eff as u16 > self.widest.get(idx) {
                self.widest.set(idx, eff as u16);
            }
        }
    }

    /// Remove the run starting at `start`, returning it as stored.
    pub(super) fn take(&mut self, start: Pba) -> Option<Extent> {
        let run = self.run_starting_at(start.0)?;
        let (idx, bit) = self.locate(start.0)?;
        self.chunks[idx].as_mut()?.start[bit / 64] &= !(1 << (bit % 64));
        self.for_each_word(run, |slot, word, mask| {
            let chunk = slot.as_mut().expect("a stored run has its chunks");
            chunk.free[word] &= !mask;
            if chunk.free == [0; WORDS] {
                *slot = None;
            }
        });
        self.len -= 1;
        self.blocks_total -= run.count as u64;
        let eff = self.geom.map(|(stripe, phase)| {
            let eff = eff_count(run, stripe, phase);
            self.stripe_capacity -= stripe_floor(eff, stripe);
            eff
        });
        let was_longest = run.count as u16 == self.longest.get(idx);
        let was_widest = eff.is_some_and(|eff| eff > 0 && eff as u16 == self.widest.get(idx));
        if was_longest || was_widest {
            self.recompute_maxima(idx);
        }
        Some(run)
    }

    /// Re-derive the maxima of chunk `idx` after a run that held one left. The
    /// old maxima are upper bounds, so the walk stops once both are met again.
    fn recompute_maxima(&mut self, idx: usize) {
        let (old_longest, old_widest) = (self.longest.get(idx), self.widest.get(idx));
        let (mut longest, mut widest) = (0u16, 0u16);
        self.each_run_in(idx, 0, |run| {
            longest = longest.max(run.count as u16);
            if let Some((stripe, phase)) = self.geom {
                widest = widest.max(eff_count(run, stripe, phase) as u16);
            }
            match longest == old_longest && widest == old_widest {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            }
        });
        self.longest.set(idx, longest);
        self.widest.set(idx, widest);
    }

    /// The run with the greatest start `<= pba`, if it reaches `pba` (contains
    /// it, or ends exactly there).
    pub(super) fn reaching(&self, pba: u64) -> Option<Extent> {
        // A short run that reaches `pba` starts less than SHORT_RUN_LIMIT below.
        let lowest = pba.saturating_sub(SHORT_RUN_LIMIT as u64 - 1);
        let mut at = pba;
        loop {
            let (word_lo, bit) = (at - at % 64, at % 64);
            let starts = self.start_word(word_lo) & (u64::MAX >> (63 - bit));
            if starts != 0 {
                let start = word_lo + 63 - starts.leading_zeros() as u64;
                return self
                    .run_starting_at(start)
                    .filter(|run| run.end_pba().0 >= pba);
            }
            if word_lo <= lowest {
                return None;
            }
            at = word_lo - 1;
        }
    }

    /// The run with the lowest start `>= pba`.
    pub(super) fn next_from(&self, pba: u64) -> Option<Extent> {
        let lowest = self.first_chunk * CHUNK_BLOCKS;
        let (idx, bit) = self.locate(pba.max(lowest))?;
        let first_in_chunk = |idx, from| {
            let mut found = None;
            self.each_run_in(idx, from, |run| {
                found = Some(run);
                ControlFlow::Break(())
            });
            found
        };
        first_in_chunk(idx, bit)
            .or_else(|| first_in_chunk(self.longest.first_at_least(idx + 1, 1)?, 0))
    }

    /// Lowest-address run of at least `min_count` blocks.
    pub(super) fn first_fit(&self, min_count: u32) -> Option<Extent> {
        self.first_in(&self.longest, min_count, |run| run.count >= min_count)
    }

    /// Lowest-address run that can host an aligned `need`-block carve.
    pub(super) fn first_fit_aligned(&self, need: u32, stripe: u32, phase: u32) -> Option<Extent> {
        let hosts = |run| eff_count(run, stripe, phase) >= need;
        if self.geom == Some((stripe, phase)) {
            self.first_in(&self.widest, need, hosts)
        } else {
            self.first_in(&self.longest, need, hosts)
        }
    }

    /// First run matching `accept`, looking only into chunks whose `tree` value
    /// is at least `min` (a necessary condition for a match).
    fn first_in(
        &self,
        tree: &MaxTree,
        min: u32,
        accept: impl Fn(Extent) -> bool,
    ) -> Option<Extent> {
        let min = u16::try_from(min.max(1)).ok()?;
        let mut from = 0;
        while let Some(idx) = tree.first_at_least(from, min) {
            let mut found = None;
            self.each_run_in(idx, 0, |run| {
                if accept(run) {
                    found = Some(run);
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            });
            if found.is_some() {
                return found;
            }
            from = idx + 1;
        }
        None
    }

    /// Longest run; the highest-address one among equals.
    pub(super) fn largest(&self) -> Option<Extent> {
        let count = self.longest.max();
        if count == 0 {
            return None;
        }
        let mut best = None;
        self.each_run_in(self.longest.last_at_least(count)?, 0, |run| {
            if run.count as u16 == count {
                best = Some(run);
            }
            ControlFlow::Continue(())
        });
        best
    }

    /// Call `f` for the runs starting in chunk `idx` at bit `from` or later, in
    /// address order.
    fn each_run_in(&self, idx: usize, from: usize, mut f: impl FnMut(Extent) -> ControlFlow<()>) {
        let Some(chunk) = &self.chunks[idx] else {
            return;
        };
        let base = (self.first_chunk + idx as u64) * CHUNK_BLOCKS;
        for word in from / 64..WORDS {
            let mut starts = chunk.start[word];
            if word == from / 64 {
                starts &= u64::MAX << (from % 64);
            }
            while starts != 0 {
                let bit = word * 64 + starts.trailing_zeros() as usize;
                starts &= starts - 1;
                let run = Extent::new(Pba(base + bit as u64), self.run_len(idx, bit));
                if f(run).is_break() {
                    return;
                }
            }
        }
    }

    fn run_starting_at(&self, start: u64) -> Option<Extent> {
        let (idx, bit) = self.locate(start)?;
        let chunk = self.chunks[idx].as_ref()?;
        (chunk.start[bit / 64] >> (bit % 64) & 1 == 1)
            .then(|| Extent::new(Pba(start), self.run_len(idx, bit)))
    }

    /// Length of the run whose first block is bit `bit` of chunk `idx`: up to
    /// the next block that is not free or starts another run.
    fn run_len(&self, idx: usize, bit: usize) -> u32 {
        let first = bit + 1;
        let mut word = first / 64;
        let mut keep = u64::MAX.checked_shl(first as u32 % 64).unwrap_or(0);
        let mut idx = idx;
        let mut len = (word * 64) as u32;
        loop {
            if word == WORDS {
                (idx, word) = (idx + 1, 0);
            }
            let stop = match self.chunks.get(idx) {
                Some(Some(chunk)) => (!chunk.free[word] | chunk.start[word]) & keep,
                _ => keep,
            };
            if stop != 0 {
                return len + stop.trailing_zeros() - bit as u32;
            }
            keep = u64::MAX;
            word += 1;
            len += 64;
        }
    }

    fn start_word(&self, pba: u64) -> u64 {
        self.locate(pba)
            .and_then(|(idx, bit)| Some(self.chunks[idx].as_ref()?.start[bit / 64]))
            .unwrap_or(0)
    }

    /// Chunk index and bit of `pba`, or `None` outside the covered range.
    fn locate(&self, pba: u64) -> Option<(usize, usize)> {
        let idx = (pba / CHUNK_BLOCKS).checked_sub(self.first_chunk)?;
        (idx < self.chunks.len() as u64).then_some((idx as usize, (pba % CHUNK_BLOCKS) as usize))
    }

    /// Call `f` with every bitmap word `run` touches and the run's bits in it.
    fn for_each_word(
        &mut self,
        run: Extent,
        mut f: impl FnMut(&mut Option<Box<Chunk>>, usize, u64),
    ) {
        let end = run.end_pba().0;
        let mut at = run.start.0;
        while at < end {
            let (idx, bit) = self.locate(at).expect("run inside the covered range");
            let n = (64 - at % 64).min(end - at);
            f(
                &mut self.chunks[idx],
                bit / 64,
                (u64::MAX >> (64 - n)) << (at % 64),
            );
            at += n;
        }
    }

    /// Grow the covered chunk range (doubling) until it includes `run`.
    fn cover(&mut self, run: Extent) {
        let lo = run.start.0 / CHUNK_BLOCKS;
        let hi = (run.end_pba().0 - 1) / CHUNK_BLOCKS;
        let old = self.first_chunk..self.first_chunk + self.chunks.len() as u64;
        if self.len == 0 && !(old.contains(&lo) && old.contains(&hi)) && self.chunks.len() == 1 {
            self.first_chunk = lo;
        }
        let old = self.first_chunk..self.first_chunk + self.chunks.len() as u64;
        if old.contains(&lo) && old.contains(&hi) {
            return;
        }
        let (min, max) = (old.start.min(lo), old.end.max(hi + 1));
        let leaves = (max - min).next_power_of_two();
        // Leave the slack on the side the range is growing towards.
        let first = if lo < old.start {
            max.saturating_sub(leaves)
        } else {
            min
        };
        let shift = (old.start - first) as usize;
        let mut chunks: Vec<Option<Box<Chunk>>> = Vec::new();
        chunks.resize_with(leaves as usize, || None);
        let (mut longest, mut widest) =
            (MaxTree::new(leaves as usize), MaxTree::new(leaves as usize));
        for (idx, chunk) in std::mem::take(&mut self.chunks).into_iter().enumerate() {
            chunks[idx + shift] = chunk;
            if self.longest.get(idx) > 0 {
                longest.set(idx + shift, self.longest.get(idx));
                widest.set(idx + shift, self.widest.get(idx));
            }
        }
        self.first_chunk = first;
        self.chunks = chunks;
        self.longest = longest;
        self.widest = widest;
    }

    /// Test-only: every maximum and aggregate re-derived from the bitmaps.
    #[cfg(test)]
    pub(super) fn assert_consistent(&self) {
        let (mut len, mut blocks, mut capacity) = (0, 0, 0);
        for idx in 0..self.chunks.len() {
            let (mut longest, mut widest) = (0, 0);
            self.each_run_in(idx, 0, |run| {
                assert!(run.count < SHORT_RUN_LIMIT, "{run:?} is not short");
                len += 1;
                blocks += run.count as u64;
                longest = longest.max(run.count);
                if let Some((stripe, phase)) = self.geom {
                    let eff = eff_count(run, stripe, phase);
                    capacity += stripe_floor(eff, stripe);
                    widest = widest.max(eff);
                }
                ControlFlow::Continue(())
            });
            assert_eq!(self.longest.get(idx) as u32, longest, "chunk {idx} longest");
            assert_eq!(self.widest.get(idx) as u32, widest, "chunk {idx} widest");
            if let Some(chunk) = &self.chunks[idx] {
                assert_ne!(chunk.free, [0; WORDS], "empty chunk {idx} kept");
            }
        }
        for tree in [&self.longest, &self.widest] {
            for node in 1..tree.leaves() {
                let max = tree.nodes[2 * node].max(tree.nodes[2 * node + 1]);
                assert_eq!(tree.nodes[node], max, "tree node {node}");
            }
        }
        let free: u64 = self
            .chunks
            .iter()
            .flatten()
            .flat_map(|chunk| chunk.free)
            .map(|word| u64::from(word.count_ones()))
            .sum();
        assert_eq!(free, blocks, "a free block outside every run");
        assert_eq!(
            (self.len, self.blocks_total, self.stripe_capacity),
            (len, blocks, capacity)
        );
    }
}
