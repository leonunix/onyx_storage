//! Which of the free space the disks know to be free.
//!
//! A flash disk that is not told what is unused moves it around for good, see
//! [`crate::chunklet_discard`]. A thread there takes free space out of the pool
//! ([`SpaceAllocator::take_untold`]), so that nobody writes to it, tells the disks, and puts
//! it back. What was told is noted with the region, for whole groups of stripes: a stripe
//! of its own costs a disk as much time as a long run. The note is only a saving. It is
//! lost at a restart, and space that is written and freed again loses it when it is freed.

use super::*;

/// Whole stripes with at least so many blocks are told together: 16 KiB per disk in a 6+2.
/// With one bit per group, 43 TiB take 60 MB.
const GROUP_BLOCKS: u64 = 24;
/// Free runs that one hold of a region's lock looks at.
const RUNS_PER_HOLD: usize = 512;
/// Holds of one [`SpaceAllocator::take_untold`], which may find nothing.
const HOLDS_PER_CALL: usize = 256;
/// A region is looked at again once this part of it was freed since.
const FREED_SHARE: u64 = 256;
/// Longest piece to take, if that is a group. If the engine dies while the disks are told,
/// the parity of what was out is wrong until it is told or written as a whole again.
const MAX_BLOCKS: u64 = 6144;

/// The groups that were told, from the first one of the region on.
#[derive(Default)]
pub(super) struct ToldGroups {
    first: u64,
    words: Vec<u64>,
}

impl ToldGroups {
    /// Bits of the word that `at` is in, from there to `end`, and the first group after them.
    fn mask(&self, at: u64, end: u64) -> (usize, u64, u64) {
        let (word, bit) = ((at - self.first) / 64, (at - self.first) % 64);
        let bits = (end - at).min(64 - bit);
        (word as usize, (u64::MAX >> (64 - bits)) << bit, at + bits)
    }

    fn set(&mut self, mut at: u64, end: u64, told: bool) {
        at = at.max(self.first);
        while at < end {
            let (word, mask, next) = self.mask(at, end);
            if word >= self.words.len() {
                if !told {
                    return;
                }
                self.words.resize(((end - self.first).div_ceil(64)) as usize, 0);
            }
            match told {
                true => self.words[word] |= mask,
                false => self.words[word] &= !mask,
            }
            at = next;
        }
    }

    /// The first group of `at..end` that was told, or was not. `end` if there is none.
    fn next(&self, mut at: u64, end: u64, told: bool) -> u64 {
        while at < end {
            let (word, mask, next) = self.mask(at, end);
            let bits = self.words.get(word).copied().unwrap_or(0);
            let found = mask & if told { bits } else { !bits };
            if found != 0 {
                return self.first + word as u64 * 64 + u64::from(found.trailing_zeros());
            }
            at = next;
        }
        end
    }
}

/// Of one region.
#[derive(Default)]
pub(super) struct Told {
    groups: ToldGroups,
    /// Blocks that were freed since the region was last looked through. `None`: it was not.
    freed: Option<u64>,
}

/// Blocks to groups.
#[derive(Clone, Copy)]
struct Grouping {
    blocks: u64,
    phase: u64,
}

impl Grouping {
    fn of(geometry: Option<(u32, u32)>) -> Option<Self> {
        let (stripe, phase) = geometry?;
        Some(Self {
            blocks: GROUP_BLOCKS.next_multiple_of(u64::from(stripe)),
            phase: u64::from(phase),
        })
    }

    /// Those that `extent` has a block of.
    fn touched(self, extent: Extent) -> (u64, u64) {
        let end = extent.end_pba().0 + self.phase;
        ((extent.start.0 + self.phase) / self.blocks, end.div_ceil(self.blocks))
    }

    /// Those that `extent` has all blocks of. Empty if the first is not below the last.
    fn whole(self, extent: Extent) -> (u64, u64) {
        let start = extent.start.0 + self.phase;
        (start.div_ceil(self.blocks), (extent.end_pba().0 + self.phase) / self.blocks)
    }

    /// The first group can begin before the device does, and is in no free run then.
    fn start(self, group: u64) -> Pba {
        Pba(group * self.blocks - self.phase)
    }

    fn extent(self, first: u64, end: u64) -> Extent {
        Extent::new(self.start(first), ((end - first) * self.blocks) as u32)
    }
}

impl FreePools {
    /// `extent` was in use.
    pub(super) fn note_freed(&mut self, extent: Extent) {
        let Some(grouping) = Grouping::of(self.geometry()) else {
            return;
        };
        if let Some(freed) = &mut self.told.freed {
            *freed += u64::from(extent.count);
            let (first, end) = grouping.touched(extent);
            self.told.groups.set(first, end, false);
        }
    }

    /// Take runs of at least `least` groups that were not told out of the stripe reserve,
    /// from `at` on, until `out` holds `runs` extents. Returns where to go on, `None` at the
    /// end of the region.
    fn take_untold(
        &mut self,
        grouping: Grouping,
        at: Pba,
        least: u64,
        runs: usize,
        max_blocks: u64,
        out: &mut Vec<Extent>,
    ) -> Option<Pba> {
        // What was put back since can have grown together with what is next.
        let across = self.stripe_reserve.reaching(at);
        let across = across.filter(|run| run.start < at && run.end_pba() > at);
        let runs_from_there = across.into_iter().chain(self.stripe_reserve.runs_from(at));
        let from = at;
        let mut at = Some(at);
        let mut cuts: Vec<(Extent, Vec<Extent>)> = Vec::new();
        let mut found = out.len();
        let mut seen = 0;
        let mut is_full = found == runs;
        for run in runs_from_there {
            if seen == RUNS_PER_HOLD || is_full {
                break;
            }
            seen += 1;
            at = Some(run.end_pba());
            let start = run.start.max(from);
            let left = Extent::new(start, (run.end_pba().0 - start.0) as u32);
            let (mut group, end) = grouping.whole(left);
            let mut parts = Vec::new();
            while group < end {
                let first = self.told.groups.next(group, end, false);
                let part_end = self.told.groups.next(first, end, true);
                group = part_end;
                if part_end - first < least.max(1) {
                    continue;
                }
                let most = first + max_blocks / grouping.blocks;
                parts.push(grouping.extent(first, part_end.min(most)));
                found += 1;
                is_full = part_end > most || found == runs;
                if is_full {
                    at = Some(grouping.start(part_end.min(most)));
                    break;
                }
            }
            if !parts.is_empty() {
                cuts.push((run, parts));
            }
        }
        let is_end = seen < RUNS_PER_HOLD && !is_full;
        for (run, parts) in cuts {
            let Some(run) = self.stripe_reserve.take(&run) else {
                continue;
            };
            let mut rest = run.start;
            for part in parts {
                if rest < part.start {
                    let gap = (part.start.0 - rest.0) as u32;
                    self.stripe_reserve.insert(Extent::new(rest, gap));
                }
                rest = part.end_pba();
                self.telling.insert(part);
                out.push(part);
            }
            if rest < run.end_pba() {
                let tail = (run.end_pba().0 - rest.0) as u32;
                self.stripe_reserve.insert(Extent::new(rest, tail));
            }
        }
        at.filter(|_| !is_end)
    }
}

/// One walk over all of the free space, see [`SpaceAllocator::take_untold`].
#[derive(Debug)]
pub struct UntoldWalk {
    region: usize,
    /// `None`: at the start of the region.
    at: Option<Pba>,
    /// Shortest run to take, in blocks.
    least: u64,
    /// Pass over regions that not much was freed in since the last look.
    skip_quiet: bool,
    is_over: bool,
}

impl UntoldWalk {
    pub fn new(least: u64, skip_quiet: bool) -> Self {
        Self {
            region: 0,
            at: None,
            least,
            skip_quiet,
            is_over: false,
        }
    }

    pub fn is_over(&self) -> bool {
        self.is_over
    }
}

impl SpaceAllocator {
    /// Take up to `runs` runs of free whole stripes that the disks were not told of out of
    /// the pool, where `walk` has come to. Give them back with [`Self::give_back_told`]. Can
    /// be none before the walk is over. What is out counts as free, but nobody gets it.
    pub fn take_untold(&self, walk: &mut UntoldWalk, runs: usize) -> Vec<Extent> {
        let mut out = Vec::new();
        // Of the last free space, a writer gets all.
        let most_blocks = self.free_blocks.load(Ordering::Relaxed) / 16;
        for _ in 0..HOLDS_PER_CALL {
            let idx = walk.region;
            walk.is_over |= idx >= self.regions.count();
            if walk.is_over {
                break;
            }
            let mut guard = self.lock_region(FreeLockSite::Discard, idx);
            let layout = guard.layout;
            let grouping = Grouping::of(guard.geometry());
            let Some(grouping) = grouping.filter(|group| group.blocks <= most_blocks) else {
                walk.is_over = true;
                break;
            };
            let runs = runs.min((most_blocks / grouping.blocks) as usize);
            if out.len() >= runs {
                break;
            }
            let max_blocks = most_blocks / runs as u64;
            let max_blocks = max_blocks.min(MAX_BLOCKS).max(grouping.blocks);
            let begins = walk.at.is_none();
            let quiet = |freed| freed < layout.blocks / FREED_SHARE;
            if begins && walk.skip_quiet && guard.region(idx).told.freed.is_some_and(quiet) {
                walk.region += 1;
                continue;
            }
            let pools = guard.region_mut(idx);
            if begins {
                if pools.told.freed.is_none() {
                    let start = layout.start(idx) + grouping.phase;
                    pools.told.groups.first = start / grouping.blocks;
                }
                pools.told.freed = Some(0);
            }
            let at = walk.at.unwrap_or(Pba(layout.start(idx)));
            let least = walk.least / grouping.blocks;
            walk.at = pools.take_untold(grouping, at, least, runs, max_blocks, &mut out);
            if walk.at.is_none() {
                walk.region += 1;
            }
        }
        out
    }

    /// Put back what [`Self::take_untold`] took. `told`: the disks know now.
    pub fn give_back_told(&self, extents: &[Extent], told: bool) {
        for &extent in extents {
            let idx = self.regions.layout().of(extent.start.0);
            let mut guard = self.lock_region(FreeLockSite::Discard, idx);
            let pools = guard.region_mut(idx);
            pools.telling.remove(&extent);
            pools.put_back(extent);
            if let Some(grouping) = Grouping::of(pools.geometry()).filter(|_| told) {
                let (first, end) = grouping.whole(extent);
                pools.told.groups.set(first, end, true);
            }
        }
    }
}
