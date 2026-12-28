//! Takes discarded blocks out of everything that is still on its way to the metadata.
//!
//! A discard deletes the mappings. But the flusher may not have handed an earlier write of
//! these blocks to the metadata yet. And the deduplication scanner and GC move blocks: they
//! read a mapping, and put another one in its place later. Both would bring the data back
//! after the discard has returned, and its space would stay in use until the next discard.
//!
//! The order of the steps in [`WriteBufferPool::discard`] matters. The mappings go first. A
//! pending write may only be forgotten when the metadata has no older version of the block any
//! more: the log can give up a forgotten write at any time, and after a crash the older version
//! would be back, although a later write had been acknowledged.
//!
//! Moves have to stay away from the blocks for so long. One that began after the commit of a
//! forgotten write could still find that mapping, and have it somewhere else by the time the
//! mappings are deleted once more.
//!
//! Nothing here waits for a write that waits for space in the log. The log may not have any
//! until this discard is over: a write that a snapshot has kept in it only leaves after that.
//!
//! A forgotten write stays in the log until the flusher gets to it, and finds that none of
//! its blocks are the latest. The commits that found out before are waited for, and what they
//! put into the metadata is deleted once more.

use std::collections::BTreeMap;
use std::ops::Range;
use parking_lot::{Condvar, Mutex};

use super::{BufferShard, LbaKey, WriteBufferPool, PENDING_LBA_BUCKET_BLOCKS};
use crate::error::OnyxResult;
use crate::types::Lba;

/// Those who have looked at something, and are going to change the metadata accordingly.
#[derive(Default)]
pub(crate) struct UnderWay {
    state: Mutex<Rounds>,
    ended: Condvar,
}

#[derive(Default)]
struct Rounds {
    /// Everyone who comes now belongs to this one.
    current: u64,
    /// How many of each round are still there.
    open: BTreeMap<u64, usize>,
}

pub(crate) struct Entered<'a> {
    of: &'a UnderWay,
    round: u64,
}

impl UnderWay {
    fn enter(&self) -> Entered<'_> {
        let mut state = self.state.lock();
        let round = state.current;
        *state.open.entry(round).or_default() += 1;
        Entered { of: self, round }
    }

    /// Wait for those who are here now, not for who comes later.
    fn wait(&self) {
        let mut state = self.state.lock();
        let round = state.current;
        if !state.open.is_empty() {
            state.current += 1;
        }
        while state.open.first_key_value().is_some_and(|(&oldest, _)| oldest <= round) {
            self.ended.wait(&mut state);
        }
    }
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        let mut state = self.of.state.lock();
        let here = state.open.get_mut(&self.round).expect("it entered");
        *here -= 1;
        if *here == 0 {
            state.open.remove(&self.round);
            self.of.ended.notify_all();
        }
    }
}

/// What is being discarded, by volume. Nobody moves these blocks meanwhile.
pub(crate) type Discarding = Mutex<Vec<(String, Range<u64>)>>;

struct KeptAway<'a> {
    from: &'a Discarding,
    vol_id: &'a str,
    range: Range<u64>,
}

impl Drop for KeptAway<'_> {
    fn drop(&mut self) {
        let mut all = self.from.lock();
        let this = |(vol_id, range): &(String, Range<u64>)| vol_id == self.vol_id && *range == self.range;
        let at = all.iter().position(this).expect("it was put there");
        all.swap_remove(at);
    }
}

/// The part of a range that has something in it, with some of what lies between.
#[derive(Clone, Copy, Default)]
struct Span(Option<(u64, u64)>);

impl Span {
    fn add(&mut self, start: u64, end: u64) {
        let (from, to) = self.0.unwrap_or((start, end));
        self.0 = Some((from.min(start), to.max(end)));
    }
}

impl WriteBufferPool {
    /// From before a flusher asks which blocks of a write are the latest, to when the metadata
    /// has them.
    pub(crate) fn enter_commit(&self) -> Entered<'_> {
        self.commits.enter()
    }

    /// From before the mappings of these blocks are read, to when the metadata, or the log, has
    /// what is to replace them. `None` when they are being discarded: they stay where they are.
    pub(crate) fn enter_move(&self, vol_id: &str, start: Lba, lbas: u32) -> Option<Entered<'_>> {
        let (start, end) = (start.0, start.0 + u64::from(lbas));
        // First this, then the look: a discard does it the other way round.
        let entered = self.moves.enter();
        let discarding = self.discarding.lock();
        let hit = |(vol, range): &(String, Range<u64>)| vol == vol_id && start < range.end && range.start < end;
        (!discarding.iter().any(hit)).then_some(entered)
    }

    /// Until the end of what is returned nobody begins to move these blocks, and nobody is
    /// still at it.
    fn keep_moves_away<'a>(&'a self, vol_id: &'a str, range: &Range<u64>) -> KeptAway<'a> {
        self.discarding.lock().push((vol_id.to_string(), range.clone()));
        let kept_away = KeptAway { from: &self.discarding, vol_id, range: range.clone() };
        self.moves.wait();
        kept_away
    }

    /// Discard the blocks: neither the metadata nor the log have anything for them afterwards.
    /// `delete` deletes the mappings from its first argument up to the second. Writes that are
    /// under way at the same time may get lost, or not. But with `spare_newer`, this is one of
    /// the discards of [`super::WriteHold::next_discard`], and newer writes stay.
    pub(crate) fn discard(
        &self,
        vol_id: &str,
        start: Lba,
        lbas: u32,
        spare_newer: bool,
        mut delete: impl FnMut(Lba, Lba) -> OnyxResult<()>,
    ) -> OnyxResult<()> {
        let range = start.0..start.0 + u64::from(lbas);
        // GC moves blocks through the log. Now everything of that kind is visible there.
        let _kept_away = self.keep_moves_away(vol_id, &range);
        // One that the flusher is through with while the mappings are deleted is not found
        // below.
        let mut pending = Span::default();
        self.for_each_pending_part(vol_id, &range, |_, part| pending.add(part.start, part.end));
        delete(Lba(range.start), Lba(range.end))?;

        self.for_each_pending_part(vol_id, &range, |shard, part| {
            let vid = shard.intern_vol_id(vol_id);
            let keys = part.map(|lba| LbaKey { vol_id: vid.clone(), lba: Lba(lba) });
            let found: Vec<LbaKey> = keys.filter(|key| shard.has_pending(key)).collect();
            if found.is_empty() {
                return;
            }
            // Not halfway through an append, which enters a block in one map after the other. It
            // has this lock from when it has its space in the log.
            let _no_append_under_way = self.frontier_gate.write();
            for key in found {
                let lba = key.lba.0;
                let is_newer = spare_newer && self.write_holds.is_newer(vol_id, lba);
                if !is_newer && shard.forget(&key) {
                    pending.add(lba, lba + 1);
                }
            }
        });
        let Some((from, to)) = pending.0 else {
            return Ok(());
        };
        self.commits.wait();
        delete(Lba(from), Lba(to))
    }

    /// The parts of the range that may have pending writes.
    fn for_each_pending_part(
        &self,
        vol_id: &str,
        range: &Range<u64>,
        mut found: impl FnMut(&BufferShard, Range<u64>),
    ) {
        for handle in &self.shards {
            let shard = &handle.shard;
            if shard.pending_count() == 0 {
                continue;
            }
            let vid = shard.intern_vol_id(vol_id);
            let mut start = range.start;
            while start < range.end {
                let end = range.end.min((start / PENDING_LBA_BUCKET_BLOCKS + 1) * PENDING_LBA_BUCKET_BLOCKS);
                if shard.pending_range_maybe_contains_interned(&vid, Lba(start), (end - start) as u32) {
                    found(shard, start..end);
                }
                start = end;
            }
        }
    }

}

impl BufferShard {
    fn has_pending(&self, key: &LbaKey) -> bool {
        self.latest_lba_seq.contains_key(key) || self.lba_index.contains_key(key)
    }

    /// Like [`Self::forget_lbas`], for whatever is the latest of this block. Its entry stays
    /// pending.
    fn forget(&self, key: &LbaKey) -> bool {
        let read = self.lba_index.remove(key).is_some();
        let flushed = self.latest_lba_seq.remove(key).is_some();
        // A snapshot that is being made has the discard as well then.
        let held = self.write_holds.any() && self.before_hold.remove(key).is_some();
        read || flushed || held
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn waits_for_those_who_are_here_and_not_for_later_ones() {
        let under_way = Arc::new(UnderWay::default());
        under_way.wait();
        let (first, second) = (under_way.enter(), under_way.enter());
        let (tell, told) = std::sync::mpsc::channel();
        let waiter = {
            let under_way = under_way.clone();
            std::thread::spawn(move || {
                under_way.wait();
                tell.send(()).unwrap();
            })
        };
        while under_way.state.lock().current == 0 {
            std::thread::yield_now();
        }
        let later = under_way.enter();
        drop(second);
        assert!(told.recv_timeout(Duration::from_millis(50)).is_err());
        drop(first);
        told.recv_timeout(Duration::from_secs(10)).expect("only a later one is here");
        waiter.join().unwrap();
        drop(later);
        under_way.wait();
    }
}
