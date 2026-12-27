//! Lets writes into a nearly full log at the speed at which space comes back.
//!
//! Space comes back in large portions, one per metadb checkpoint. Writers that are faster
//! than the flusher used to take a portion at full speed and then all stood still until the
//! next one: with a log of 64 GiB that was 3 to 5 seconds out of every 11. The flusher has
//! work left all the time, so the log gets no emptier by that. Here each write waits a little
//! instead, so that the space lasts until more is due.
//!
//! One per shard, under the lock of its ring.

use std::time::{Duration, Instant};

/// Before the first portion is measured.
const FIRST_TURN: Duration = Duration::from_secs(10);
const LONGEST_TURN: Duration = Duration::from_secs(60);
/// Too short to sleep; the next write waits for it as well.
const SHORTEST_WAIT: Duration = Duration::from_micros(100);
/// With room in the log, a write of this size takes twice as long as a very small one
/// (ten NVMe disks, 256 writes and reads at a time). See [`SpacePacing::turn_of`].
const TWICE_AS_LONG: f64 = 384.0 * 1024.0;

pub(super) struct SpacePacing {
    /// Since when the ring is nearly full, or since space last came back to one that stayed so.
    tight_since: Option<Instant>,
    /// How long space has to last.
    turn: Duration,
    /// When the space for the writes so far is used up at the current speed.
    next: Instant,
    /// Portions that came back. A write that waits goes on when there is another one.
    portions: u64,
    /// Average of [`Self::weight`] over the last writes.
    usual_weight: f64,
}

impl SpacePacing {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            tight_since: None,
            turn: FIRST_TURN,
            next: now,
            portions: 0,
            usual_weight: Self::weight(0),
        }
    }

    /// How long a write of `bytes` takes with room in the log, but for a constant factor.
    fn weight(bytes: u64) -> f64 {
        TWICE_AS_LONG + bytes as f64
    }

    pub(super) fn portions(&self) -> u64 {
        self.portions
    }

    fn is_tight(free: u64, capacity: u64) -> bool {
        free < capacity / 4
    }

    /// When a write of `bytes` may go on, if it has to wait. It counts as let in.
    ///
    /// All writes get slower by the same factor, so each volume keeps its share. If they
    /// all waited equally long, small ones would lose most of theirs: they are done
    /// sooner otherwise, and a client that has a few at a time gets that much less through.
    pub(super) fn turn_of(
        &mut self,
        now: Instant,
        bytes: u64,
        free: u64,
        capacity: u64,
    ) -> Option<Instant> {
        if !Self::is_tight(free, capacity) {
            self.tight_since = None;
            return None;
        }
        let since = *self.tight_since.get_or_insert(now);
        // Some is left over when it comes in time. When it comes late, ever smaller parts of
        // what is left go out, so writes get slower but do not stop.
        let due = since + self.turn + self.turn / 4;
        let left = due.saturating_duration_since(now).max(self.turn / 4);
        let weight = Self::weight(bytes);
        self.usual_weight += (weight - self.usual_weight) / 64.0;
        let ahead = self.next.saturating_duration_since(now);
        self.next = now + ahead + left.mul_f64((bytes as f64 / free.max(1) as f64).min(1.0));
        let wait = ahead.mul_f64(weight / self.usual_weight);
        (wait >= SHORTEST_WAIT).then(|| now + wait)
    }

    /// `released` came back, and `free` is free now.
    pub(super) fn space_came_back(&mut self, now: Instant, released: u64, free: u64, capacity: u64) {
        // Single entries also come back between the portions, and say nothing about them.
        if released < capacity / 64 {
            return;
        }
        if let Some(since) = self.tight_since {
            let took = now.saturating_duration_since(since).min(LONGEST_TURN);
            // One short turn says little about the next one.
            self.turn = took.max((self.turn + took) / 2);
        }
        self.tight_since = Self::is_tight(free, capacity).then_some(now);
        self.next = now;
        self.portions += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;
    const CAPACITY: u64 = 4096 * MIB;

    struct Outcome {
        /// Longest time without a write, after the first three turns.
        longest_gap: Duration,
        written: u64,
        released: u64,
    }

    /// `writers` that each write 64 KiB as soon as their last write is in, while `drain` bytes
    /// a second are flushed and come back at the end of each of `turns`.
    fn run(paced: bool, turns: &[Duration], drain: u64, writers: usize) -> Outcome {
        const WRITE: u64 = 64 * 1024;
        let start = Instant::now();
        let mut pacing = SpacePacing::new(start);
        let mut ready: Vec<Instant> = vec![start; writers];
        let (mut used, mut now) = (0u64, start);
        let mut out = Outcome { longest_gap: Duration::ZERO, written: 0, released: 0 };
        let mut last_write = start;
        for (nr, &turn) in turns.iter().enumerate() {
            let end = now + turn;
            loop {
                let (i, &at) = ready.iter().enumerate().min_by_key(|(_, at)| **at).unwrap();
                now = now.max(at);
                if now >= end || used + WRITE > CAPACITY {
                    break;
                }
                let free = CAPACITY - used;
                let wait = if paced { pacing.turn_of(now, WRITE, free, CAPACITY) } else { None };
                // Not in before its turn, and the write itself takes a millisecond.
                let done = wait.unwrap_or(now);
                if done >= end {
                    ready[i] = end;
                    continue;
                }
                if nr >= 3 {
                    out.longest_gap = out.longest_gap.max(done.saturating_duration_since(last_write));
                }
                last_write = last_write.max(done);
                ready[i] = done + Duration::from_millis(1);
                used += WRITE;
                out.written += WRITE;
            }
            now = end;
            let portion = ((drain as f64 * turn.as_secs_f64()) as u64).min(used);
            used -= portion;
            out.released += portion;
            pacing.space_came_back(now, portion, CAPACITY - used, CAPACITY);
            ready.iter_mut().for_each(|at| *at = (*at).max(now));
        }
        out
    }

    #[test]
    fn writes_never_stop_and_the_flusher_loses_nothing() {
        let turns: Vec<Duration> =
            [10, 11, 9, 10, 12, 8, 10, 11, 10, 9].map(Duration::from_secs).to_vec();
        let before = run(false, &turns, 80 * MIB, 32);
        let after = run(true, &turns, 80 * MIB, 32);
        assert!(before.longest_gap > Duration::from_secs(5), "{:?}", before.longest_gap);
        assert!(after.longest_gap < Duration::from_millis(20), "{:?}", after.longest_gap);
        assert_eq!(after.released, before.released);
    }

    /// Clients with 16 KiB, 256 KiB and 1 MiB writes, 8 of each at a time. Each write takes
    /// what it takes on an empty log, plus its turn.
    #[test]
    fn every_size_gets_slower_by_the_same_factor() {
        const SIZES: [u64; 3] = [16 << 10, 256 << 10, 1 << 20];
        let alone = |bytes| Duration::from_secs_f64(SpacePacing::weight(bytes) / 128e6);
        let start = Instant::now();
        let mut pacing = SpacePacing::new(start);
        // Ready at, size.
        let mut clients: Vec<(Instant, u64)> =
            (0..24).map(|i| (start, SIZES[i % SIZES.len()])).collect();
        let (mut free, turn) = (400 * MIB, Duration::from_secs(10));
        let mut took = [(Duration::ZERO, 0u32); 3];
        for nr in 1..=8 {
            let end = start + turn * nr;
            while let Some((at, bytes)) = clients.iter_mut().filter(|c| c.0 < end).min_by_key(|c| c.0) {
                let now = *at;
                let go = pacing.turn_of(now, *bytes, free, CAPACITY).unwrap_or(now);
                *at = go + alone(*bytes);
                if go < end {
                    free = free.checked_sub(*bytes).expect("nobody finds the log full");
                    let class = SIZES.iter().position(|size| size == bytes).unwrap();
                    if nr > 3 {
                        took[class] = (took[class].0 + (*at - now), took[class].1 + 1);
                    }
                }
            }
            let used = 400 * MIB - free;
            assert!(used > 280 * MIB, "only {} MiB of turn {nr} used", used / MIB);
            free = 400 * MIB;
            pacing.space_came_back(end, used, free, CAPACITY);
        }
        let slower: Vec<f64> = (0..SIZES.len())
            .map(|i| took[i].0.as_secs_f64() / f64::from(took[i].1) / alone(SIZES[i]).as_secs_f64())
            .collect();
        assert!(slower[0] > 2.0, "{slower:?}");
        for factor in &slower {
            assert!((factor / slower[0] - 1.0).abs() < 0.15, "{slower:?}");
        }
    }

    #[test]
    fn a_portion_that_comes_late_slows_writes_down_and_does_not_stop_them() {
        let turns: Vec<Duration> = [10, 10, 10, 10, 25, 10].map(Duration::from_secs).to_vec();
        let late = run(true, &turns, 80 * MIB, 32);
        assert!(late.longest_gap < Duration::from_secs(1), "{:?}", late.longest_gap);
    }

    #[test]
    fn writers_slower_than_the_flusher_never_wait() {
        let start = Instant::now();
        let mut pacing = SpacePacing::new(start);
        let mut now = start;
        // 85 % full, 40 MiB/s, and the rest would last at more than that.
        for _ in 0..1000 {
            now += Duration::from_millis(25);
            assert_eq!(pacing.turn_of(now, MIB, CAPACITY / 100 * 15, CAPACITY), None);
        }
    }

    #[test]
    fn time_without_pressure_does_not_count() {
        let start = Instant::now();
        let mut pacing = SpacePacing::new(start);
        for minutes in 1..5 {
            let now = start + Duration::from_secs(60 * minutes);
            assert_eq!(pacing.turn_of(now, MIB, CAPACITY / 2, CAPACITY), None);
            pacing.space_came_back(now, CAPACITY / 2, CAPACITY, CAPACITY);
        }
        assert_eq!(pacing.turn, FIRST_TURN);
    }
}
