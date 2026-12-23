use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::types::BLOCK_SIZE;

/// Compression units that fill a RAID stripe.
///
/// Units are cut to `base_lbas` LBAs, one stripe of raw data. When those shrink
/// to 4 or 5 of the stripe's 6 blocks, nothing else fits beside them and the
/// compression saves no space at all. So the coalescer leaves longer runs
/// together, and the compress stage gives each unit as many LBAs as it takes to
/// fill the stripe.
///
/// Not done by laying units across stripe boundaries: that saves less, and once
/// they are overwritten at random the space they leave is no longer whole
/// stripes, so that half of all writes and more become read-modify-write.
#[derive(Clone)]
pub(in crate::buffer::flush) struct StripeFill {
    enabled: Arc<AtomicBool>,
    base_lbas: u32,
    stripe_blocks: u32,
}

/// Longest run left together, in stripes of raw data. What remains at the end of
/// a run becomes a smaller unit, so longer runs leave fewer of those.
const RUN_STRIPES: u32 = 4;
/// 128 KiB: the largest unit any part of the engine is dimensioned for.
pub(in crate::buffer::flush) const RUN_MAX_LBAS: u32 = 32;

impl StripeFill {
    pub(in crate::buffer::flush) fn new(enabled: bool, base_lbas: u32, stripe_blocks: u32) -> Self {
        Self {
            enabled: Arc::new(AtomicBool::new(enabled)),
            base_lbas: base_lbas.max(1),
            stripe_blocks,
        }
    }

    /// Units longer than a stripe cannot be extended to one.
    fn applicable(&self) -> bool {
        self.stripe_blocks > 1 && self.base_lbas <= self.stripe_blocks
    }

    pub(in crate::buffer::flush) fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }

    pub(in crate::buffer::flush) fn enabled(&self) -> bool {
        self.applicable() && self.enabled.load(Ordering::Relaxed)
    }

    /// How many LBAs of a volume that compresses the coalescer may join.
    pub(super) fn run_lbas(&self) -> u32 {
        if self.enabled() {
            (self.stripe_blocks * RUN_STRIPES).min(RUN_MAX_LBAS)
        } else {
            self.base_lbas
        }
    }

    /// Whether a unit of `lba_count` LBAs is a run that is still to be cut.
    pub(super) fn is_run(&self, lba_count: u32) -> bool {
        self.applicable() && lba_count > self.base_lbas
    }

    /// Cut a run of `lbas` into units: how many LBAs each has, and its data.
    ///
    /// `compress(at, count)` returns the compressed form, `None` if compressing
    /// is not worth it. `lba_bytes` is what one LBA of this volume took last
    /// time (0 = unknown); with a good guess there is one attempt per unit.
    pub(super) fn cut(
        &self,
        lbas: usize,
        lba_bytes: &mut usize,
        mut compress: impl FnMut(usize, usize) -> Option<Vec<u8>>,
    ) -> Vec<(usize, Option<Vec<u8>>)> {
        let mut units = Vec::with_capacity(lbas.div_ceil(self.base_lbas as usize));
        let mut at = 0;
        while at < lbas {
            let unit = self.next_unit(lbas - at, lba_bytes, |count| compress(at, count));
            at += unit.0;
            units.push(unit);
        }
        units
    }

    fn next_unit(
        &self,
        left: usize,
        lba_bytes: &mut usize,
        mut compress: impl FnMut(usize) -> Option<Vec<u8>>,
    ) -> (usize, Option<Vec<u8>>) {
        const ATTEMPTS: usize = 4;
        const BLOCK: usize = BLOCK_SIZE as usize;
        let base = self.base_lbas as usize;
        let stripe = self.stripe_blocks as usize;
        if left <= base {
            return (left, compress(left));
        }
        // LBAs that one stripe holds in units of `count` LBAs and `blocks` blocks.
        let per_stripe = |count: usize, blocks: usize| count * (stripe / blocks);

        // Units of the base length that share a stripe without leaving a gap are
        // cheaper to read than one that fills it.
        let shares_stripe = |blocks: usize| blocks < stripe && stripe % blocks == 0;
        let mut count = match *lba_bytes {
            0 => base,
            bytes if shares_stripe((base * bytes).div_ceil(BLOCK)) => base,
            bytes => (stripe * BLOCK / bytes).clamp(base, left),
        };
        // The base length fits in any case, `too_long` LBAs do not.
        let mut fits = base;
        let mut too_long = left + 1;
        let mut at_base = None;
        let mut longer: Option<(usize, usize, Vec<u8>)> = None;
        for _ in 0..ATTEMPTS {
            let Some(data) = compress(count) else {
                *lba_bytes = BLOCK;
                if count == base {
                    return (base, None);
                }
                break;
            };
            *lba_bytes = data.len().div_ceil(count).max(1);
            let blocks = data.len().div_ceil(BLOCK).max(1);
            let next = stripe * BLOCK * count / data.len().max(1);
            if blocks > stripe {
                too_long = count;
            } else {
                fits = count;
                if count == base {
                    if shares_stripe(blocks) {
                        return (base, Some(data));
                    }
                    at_base = Some(data);
                } else if blocks == stripe {
                    return (count, Some(data));
                } else {
                    longer = Some((count, blocks, data));
                }
            }
            count = next.min(too_long - 1);
            if count <= fits {
                break;
            }
        }
        // Nothing fills the stripe: the run ends too early, or the data changes
        // its nature along it. Take what gets the most into one.
        let at_base = at_base.or_else(|| compress(base));
        let base_blocks = at_base
            .as_ref()
            .map_or(base, |data| data.len().div_ceil(BLOCK).max(1));
        match longer {
            Some((count, blocks, data))
                if per_stripe(count, blocks) > per_stripe(base, base_blocks) =>
            {
                (count, Some(data))
            }
            _ => (base, at_base),
        }
    }
}

/// What one LBA of each volume took last time, per compress worker.
#[derive(Default)]
pub(super) struct LbaBytes(HashMap<String, usize>);

impl LbaBytes {
    pub(super) fn of(&mut self, vol_id: &str) -> &mut usize {
        // Only a guess: forgetting deleted volumes this way is good enough.
        if self.0.len() > 1024 {
            self.0.clear();
        }
        if !self.0.contains_key(vol_id) {
            self.0.insert(vol_id.to_string(), 0);
        }
        self.0.get_mut(vol_id).expect("inserted above")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOCK: usize = BLOCK_SIZE as usize;

    /// Cut a run whose LBAs compress to `sizes` bytes each. Returns the LBAs and
    /// blocks per unit (0 blocks = stored raw), and the number of attempts.
    fn cut(sizes: &[usize], lba_bytes: &mut usize) -> (Vec<(usize, usize)>, usize) {
        let mut attempts = 0;
        let units = StripeFill::new(true, 6, 6).cut(sizes.len(), lba_bytes, |at, count| {
            attempts += 1;
            let bytes: usize = sizes[at..at + count].iter().sum();
            (bytes < count * BLOCK * 7 / 8).then(|| vec![0; bytes])
        });
        assert_eq!(units.iter().map(|unit| unit.0).sum::<usize>(), sizes.len());
        let blocks = |data: Option<Vec<u8>>| data.map_or(0, |data| data.len().div_ceil(BLOCK));
        let units = units.into_iter().map(|(count, data)| (count, blocks(data)));
        (units.collect(), attempts)
    }

    #[test]
    fn units_take_as_many_lbas_as_fill_the_stripe() {
        // 74 %: 6 LBAs need 5 blocks, 8 need 6.
        let mut lba_bytes = 0;
        let (units, attempts) = cut(&[3030; 24], &mut lba_bytes);
        assert_eq!(units, [(8, 6); 3]);
        assert_eq!(attempts, 4, "one more until the ratio is known");
        assert_eq!(cut(&[3030; 24], &mut lba_bytes), (vec![(8, 6); 3], 3));
        // 60 %: 6 LBAs need 4 blocks, 9 and 10 need 6.
        assert_eq!(cut(&[2457; 20], &mut 0).0, [(10, 6); 2]);
        // 84 %: 6 LBAs do not get smaller than 6 blocks, 7 do.
        assert_eq!(cut(&[3440; 21], &mut 0).0, [(7, 6); 3]);
    }

    #[test]
    fn units_that_share_a_stripe_or_do_not_compress_stay_short() {
        // 3, 2 and 1 blocks: two, three and six of them fill a stripe.
        assert_eq!(cut(&[1900; 24], &mut 0), (vec![(6, 3); 4], 4));
        assert_eq!(cut(&[1300; 24], &mut 0), (vec![(6, 2); 4], 4));
        assert_eq!(cut(&[100; 24], &mut 0), (vec![(6, 1); 4], 4));
        assert_eq!(cut(&[BLOCK; 24], &mut 0), (vec![(6, 0); 4], 4));
    }

    #[test]
    fn the_end_of_a_run_becomes_the_better_of_two_cuts() {
        // 7 LBAs of 74 % need 6 blocks: one stripe for all of them.
        assert_eq!(cut(&[3030; 7], &mut 0).0, [(7, 6)]);
        assert_eq!(cut(&[3030; 11], &mut 3030).0, [(8, 6), (3, 3)]);
        // 7 LBAs of 65 % fit in 5 blocks, 6 of them would need 4.
        assert_eq!(cut(&[2660; 7], &mut 0).0, [(7, 5)]);
        // 8 of 50 % would need 4 blocks and leave 2; 6 and 2 need 3 and 1.
        assert_eq!(cut(&[2040; 8], &mut 0).0, [(6, 3), (2, 1)]);
    }

    #[test]
    fn a_wrong_guess_costs_attempts_not_space() {
        // The volume was incompressible, or compressed very well, until now.
        for mut lba_bytes in [BLOCK, 1, 300, 5000] {
            let (units, attempts) = cut(&[3030; 24], &mut lba_bytes);
            assert_eq!(units, [(8, 6); 3]);
            assert!(attempts <= 6, "{attempts}");
        }
        // Compressible first, then not.
        let sizes: Vec<usize> = (0..24).map(|i| if i < 12 { 2000 } else { BLOCK }).collect();
        let (units, _) = cut(&sizes, &mut 0);
        for (count, blocks) in units {
            assert!(blocks <= 6 && (blocks > 0 || count <= 6), "{count} LBAs, {blocks} blocks");
        }
    }

    /// Whatever the data, a unit fits a stripe and the number of attempts stays
    /// bounded.
    #[test]
    fn any_data_is_cut_into_units_that_fit_a_stripe() {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut lba_bytes = 0;
        for _ in 0..2000 {
            let mut next = |below: usize| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 20) as usize % below
            };
            let lbas = 1 + next(24);
            let most = 1 + next(BLOCK + 16);
            let sizes: Vec<usize> = (0..lbas).map(|_| 1 + next(most)).collect();
            let (units, attempts) = cut(&sizes, &mut lba_bytes);
            assert!(units.iter().all(|&(count, blocks)| blocks <= 6 && (blocks > 0 || count <= 6)));
            assert!(attempts <= 5 * units.len(), "{attempts} for {units:?}");
        }
    }

    #[test]
    fn longer_runs_only_where_a_unit_is_at_most_a_stripe() {
        assert_eq!(StripeFill::new(true, 6, 6).run_lbas(), 24);
        assert_eq!(StripeFill::new(true, 8, 10).run_lbas(), 32);
        assert_eq!(StripeFill::new(false, 6, 6).run_lbas(), 6);
        // No stripes, or units that already span several.
        for (base, stripe) in [(6, 1), (32, 6)] {
            let fill = StripeFill::new(true, base, stripe);
            assert_eq!((fill.run_lbas(), fill.enabled()), (base, false));
            assert!(!fill.is_run(32));
        }
        // A run made before the switch went off is still cut.
        assert!(StripeFill::new(false, 6, 6).is_run(24));
    }
}
