//! Keeps writes from after the moment of a snapshot in the log until the snapshot is made.
//!
//! A snapshot has to show the volume as of one moment. But the flusher hands writes to the
//! metadata out of order, and under load tens of seconds late. So the moment is a place in
//! the log ([`WriteBufferPool::hold_writes`]): the flusher finishes what is before it and
//! leaves the later writes of this volume alone, until the metadata, which then is exactly
//! as it was at that moment, has the snapshot. Writers do not notice: a write returns when
//! the log has it, and is read from there.
//!
//! An earlier write must reach the metadata also when a later one replaces it. Otherwise
//! the flusher drops such a write, as nobody would ever read it. `BufferShard::before_hold`
//! has the newest earlier write of every address with a later one.
//!
//! A discard does not go through the log. It waits here, and is done after the snapshot.
//! Reads may return the old data until then, as the block layer allows. The log gets no
//! space back while a write in it is held, and a trim of a whole volume takes minutes. So
//! the writes do not wait for the discards: what is written after a discard is taken out of
//! it, and only while a piece of it is under way, writes to that piece wait.
//! A write of a part of a block must not take the rest of it from the old data then: it would
//! be there for good ([`WriteBufferPool::awaits_discard`]).
//!
//! A crash meanwhile just means that there is no snapshot; the log has all writes. A discard
//! that was still waiting is lost, which costs space until the next one, but no data.
//!
//! [`WriteHold`]s begin under the write side of `frontier_gate`. An append has the read side
//! from when it gets its seq to when it is visible, so one from after the moment always
//! finds the hold.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use super::WriteBufferPool;
use crate::types::Lba;

#[derive(Default)]
pub(super) struct WriteHolds {
    /// Whether `list` has any, for the paths of every write.
    any: AtomicBool,
    list: RwLock<Vec<Hold>>,
}

struct Hold {
    vol_id: String,
    /// The first seq that has to wait. `None` when the snapshot is made.
    from_seq: Option<u64>,
    /// Without what was written later.
    discards: Ranges,
    /// The part of them that is being done.
    under_way: Option<(u64, u64)>,
    /// What has been written to that part since. The discard must leave it alone.
    newer: Ranges,
}

/// Disjoint `[start, end)`, by start.
#[derive(Default)]
struct Ranges(BTreeMap<u64, u64>);

impl Ranges {
    fn overlaps(&self, start: u64, end: u64) -> bool {
        self.0.range(..end).next_back().is_some_and(|(_, &last)| last > start)
    }

    fn add(&mut self, mut start: u64, mut end: u64) {
        while let Some((&from, &to)) = self.0.range(..=end).next_back().filter(|(_, &to)| to >= start) {
            self.0.remove(&from);
            (start, end) = (start.min(from), end.max(to));
        }
        self.0.insert(start, end);
    }

    fn remove(&mut self, start: u64, end: u64) {
        while let Some((&from, &to)) = self.0.range(..end).next_back().filter(|(_, &to)| to > start) {
            self.0.remove(&from);
            if to > end {
                self.0.insert(end, to);
            }
            if from < start {
                self.0.insert(from, start);
            }
        }
    }

    /// The first `most` of the first one.
    fn take(&mut self, most: u64) -> Option<(u64, u64)> {
        let (start, end) = self.0.pop_first()?;
        let cut = end.min(start + most);
        if cut < end {
            self.0.insert(cut, end);
        }
        Some((start, cut))
    }
}

impl WriteHolds {
    pub(super) fn any(&self) -> bool {
        self.any.load(Ordering::Acquire)
    }

    fn with<T>(&self, vol_id: &str, read: impl FnOnce(&Hold) -> T) -> Option<T> {
        if !self.any() {
            return None;
        }
        self.list.read().iter().find(|hold| hold.vol_id == vol_id).map(read)
    }

    fn change<T>(&self, vol_id: &str, change: impl FnOnce(&mut Hold) -> T) -> Option<T> {
        if !self.any() {
            return None;
        }
        self.list.write().iter_mut().find(|hold| hold.vol_id == vol_id).map(change)
    }

    /// A write to `[start, end)` is about to become visible. Returns the first seq of the
    /// volume that has to wait.
    pub(super) fn written(&self, vol_id: &str, start: u64, end: u64) -> Option<u64> {
        let (from_seq, discarded) = self.with(vol_id, |hold| {
            let under_way = hold.under_way.is_some_and(|(from, to)| start < to && from < end);
            (hold.from_seq, under_way || hold.discards.overlaps(start, end))
        })?;
        if discarded {
            self.change(vol_id, |hold| {
                hold.discards.remove(start, end);
                if hold.under_way.is_some() {
                    hold.newer.add(start, end);
                }
            });
        }
        from_seq
    }

    /// The first seq of the volume that has to wait.
    pub(super) fn from_seq(&self, vol_id: &str) -> Option<u64> {
        self.with(vol_id, |hold| hold.from_seq).flatten()
    }

    /// Whether this block was written after the discard of it that is under way had come.
    pub(super) fn is_newer(&self, vol_id: &str, lba: u64) -> bool {
        self.with(vol_id, |hold| hold.newer.overlaps(lba, lba + 1)) == Some(true)
    }

    /// The volume is gone, or gets other contents. The caller keeps discards of it away, so what
    /// was under way is done, and the next contents have nothing to do with it.
    pub(super) fn forget_discards(&self, vol_id: &str) {
        self.change(vol_id, |hold| {
            hold.discards = Ranges::default();
            hold.under_way = None;
            hold.newer = Ranges::default();
        });
    }
}

/// The later writes of one volume stay in the log until [`Self::release_writes`].
pub(crate) struct WriteHold {
    pool: Arc<WriteBufferPool>,
    vol_id: String,
    from_seq: u64,
}

impl WriteBufferPool {
    /// From now on, keep new writes to `vol_id` in the log. There is one hold per volume.
    pub(crate) fn hold_writes(self: &Arc<Self>, vol_id: &str) -> WriteHold {
        let _no_append_under_way = self.frontier_gate.write();
        let from_seq = self.next_sequence();
        let mut list = self.write_holds.list.write();
        debug_assert!(list.iter().all(|hold| hold.vol_id != vol_id));
        list.push(Hold {
            vol_id: vol_id.to_string(),
            from_seq: Some(from_seq),
            discards: Ranges::default(),
            under_way: None,
            newer: Ranges::default(),
        });
        self.write_holds.any.store(true, Ordering::Release);
        WriteHold { pool: self.clone(), vol_id: vol_id.to_string(), from_seq }
    }

    /// Whether the flusher has to leave this write in the log for now.
    pub(crate) fn is_held(&self, vol_id: &str, seq: u64, start: Lba, lbas: u32) -> bool {
        let (start, end) = (start.0, start.0 + lbas as u64);
        let held = self.write_holds.with(vol_id, |hold| {
            hold.from_seq.is_some_and(|from_seq| seq >= from_seq)
                || hold.under_way.is_some_and(|(from, to)| start < to && from < end)
        });
        held == Some(true)
    }

    pub(crate) fn holds_writes(&self) -> bool {
        self.write_holds.any()
    }

    /// Whether a discard of this block has returned and is not done yet. What is read of it
    /// is from before that.
    pub(crate) fn awaits_discard(&self, vol_id: &str, lba: Lba) -> bool {
        let (start, end) = (lba.0, lba.0 + 1);
        let awaits = self.write_holds.with(vol_id, |hold| {
            let under_way = hold.under_way.is_some_and(|(from, to)| start < to && from < end);
            hold.discards.overlaps(start, end) || under_way && !hold.newer.overlaps(start, end)
        });
        awaits == Some(true)
    }

    /// Take over a discard of a volume whose writes are held.
    pub(crate) fn defer_discard(&self, vol_id: &str, start: Lba, lbas: u64) -> bool {
        let deferred = self.write_holds.change(vol_id, |hold| {
            let held = hold.from_seq.is_some();
            if held {
                hold.discards.add(start.0, start.0 + lbas);
            }
            held
        });
        deferred == Some(true)
    }
}

impl WriteHold {
    /// The moment: everything below is from before.
    pub(crate) fn from_seq(&self) -> u64 {
        self.from_seq
    }

    /// The snapshot is made, or will not be. Discards are not deferred any more either.
    pub(crate) fn release_writes(&self) {
        self.pool.write_holds.change(&self.vol_id, |hold| hold.from_seq = None);
        for handle in &self.pool.shards {
            handle.shard.before_hold.retain(|key, _| *key.vol_id != *self.vol_id);
        }
    }

    /// The next of the discards that came meanwhile, as start and length. The one before is
    /// done, or given up: writes to it go on.
    pub(crate) fn next_discard(&self) -> Option<(Lba, u64)> {
        /// A checkpoint may be due for each, and as long do writes to it wait.
        const MOST: u64 = 1 << 18;
        let piece = self.pool.write_holds.change(&self.vol_id, |hold| {
            hold.under_way = hold.discards.take(MOST);
            hold.newer = Ranges::default();
            hold.under_way
        });
        piece.flatten().map(|(start, end)| (Lba(start), end - start))
    }
}

impl Drop for WriteHold {
    fn drop(&mut self) {
        self.release_writes();
        let holds = &self.pool.write_holds;
        let mut list = holds.list.write();
        list.retain(|hold| hold.vol_id != self.vol_id);
        holds.any.store(!list.is_empty(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_are_the_sum_of_what_was_added_and_removed() {
        let mut random = 1u64;
        let mut next = |below: u64| {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (random >> 33) % below
        };
        for _ in 0..200 {
            let (mut ranges, mut model) = (Ranges::default(), [false; 100]);
            for _ in 0..40 {
                let start = next(99);
                let end = start + 1 + next(100 - start).min(20);
                let add = next(2) == 0;
                assert_eq!(
                    ranges.overlaps(start, end),
                    model[start as usize..end as usize].contains(&true)
                );
                if add {
                    ranges.add(start, end);
                } else {
                    ranges.remove(start, end);
                }
                model[start as usize..end as usize].fill(add);
            }
            let mut left = [false; 100];
            let mut last_end = None;
            while let Some((start, end)) = ranges.take(7) {
                assert!(start < end && end - start <= 7 && last_end <= Some(start));
                last_end = Some(end);
                left[start as usize..end as usize].fill(true);
            }
            assert_eq!(left, model);
        }
    }
}
