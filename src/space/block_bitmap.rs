//! One bit per block of the data device, marked from many threads.
//!
//! The startup rebuild collects "which blocks are in use" here: 1.6 GiB for a
//! 49 TiB device, however full it is. A list of the used blocks took 16 B each
//! plus a sort, i.e. ~200 GB on the same device.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::types::Pba;

pub(crate) struct BlockBitmap {
    words: Vec<AtomicU64>,
    blocks: u64,
}

impl BlockBitmap {
    pub(crate) fn new(blocks: u64) -> Self {
        Self {
            words: (0..blocks.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            blocks,
        }
    }

    /// Mark one block. `false` when it lies beyond the bitmap.
    pub(crate) fn mark(&self, pba: Pba) -> bool {
        if pba.0 >= self.blocks {
            return false;
        }
        let bit = 1 << (pba.0 % 64);
        let word = &self.words[(pba.0 / 64) as usize];
        // A block shared by many mappings is marked once for each: skip the
        // locked write when the bit is already there.
        if word.load(Ordering::Relaxed) & bit == 0 {
            word.fetch_or(bit, Ordering::Relaxed);
        }
        true
    }

    pub(crate) fn marked_count(&self) -> u64 {
        self.words
            .iter()
            .map(|word| u64::from(word.load(Ordering::Relaxed).count_ones()))
            .sum()
    }

    /// Maximal runs of `start..end` that are marked (or, with `marked` false,
    /// that are not), as `(start, end)` in address order.
    pub(crate) fn runs(
        &self,
        start: u64,
        end: u64,
        marked: bool,
    ) -> impl Iterator<Item = (u64, u64)> + '_ {
        let end = end.min(self.blocks);
        let mut at = start;
        std::iter::from_fn(move || {
            let run_start = self.next(at, end, marked);
            if run_start >= end {
                return None;
            }
            at = self.next(run_start, end, !marked);
            Some((run_start, at))
        })
    }

    /// First block of `from..end` in state `marked`, or `end`.
    fn next(&self, from: u64, end: u64, marked: bool) -> u64 {
        let mut at = from;
        while at < end {
            let word = self.words[(at / 64) as usize].load(Ordering::Relaxed);
            let wanted = (if marked { word } else { !word }) >> (at % 64);
            if wanted != 0 {
                return (at + u64::from(wanted.trailing_zeros())).min(end);
            }
            at += 64 - at % 64;
        }
        end
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    #[test]
    fn runs_match_a_block_by_block_walk() {
        let mut rng = StdRng::seed_from_u64(7);
        for blocks in [1u64, 63, 64, 65, 1000] {
            for density in [0.0, 0.05, 0.5, 0.95, 1.0] {
                let map = BlockBitmap::new(blocks);
                let used: Vec<bool> = (0..blocks).map(|_| rng.gen_bool(density)).collect();
                for pba in (0..blocks).filter(|&pba| used[pba as usize]) {
                    assert!(map.mark(Pba(pba)));
                    assert!(map.mark(Pba(pba)), "marking twice is fine");
                }
                assert!(!map.mark(Pba(blocks)), "beyond the device");
                assert_eq!(
                    map.marked_count(),
                    used.iter().filter(|&&used| used).count() as u64
                );
                for marked in [false, true] {
                    let start = rng.gen_range(0..blocks);
                    let end = rng.gen_range(start..=blocks + 10);
                    let mut expected: Vec<(u64, u64)> = Vec::new();
                    for pba in (start..end.min(blocks)).filter(|&p| used[p as usize] == marked) {
                        match expected.last_mut() {
                            Some(run) if run.1 == pba => run.1 += 1,
                            _ => expected.push((pba, pba + 1)),
                        }
                    }
                    assert_eq!(map.runs(start, end, marked).collect::<Vec<_>>(), expected);
                }
            }
        }
    }
}
