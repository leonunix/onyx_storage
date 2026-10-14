use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{fence, AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::space::extent::Extent;
use crate::types::{FastHasher, Pba};

const HAZARD_SHARDS: usize = 256;
/// [`PbaHazards::pin_batch`] shards by 8-block group (`pba >> 3`) instead of by
/// block, so a run of contiguous PBAs takes one shard lock, not one per block.
const GROUP_SHIFT: u32 = 3;
const WAIT_LOG_INTERVAL: Duration = Duration::from_secs(1);

/// Hazard-table instrumentation. `wait_for_readers` sits inside the flush
/// writer's timed IO window, where measurement showed 750 s of "io" against
/// only 37 s of actual LV3 batch writes in a 180 s window — so the writer's
/// blocking needs to be attributable. Process-wide because the table is shared
/// and cloned; read via `PbaHazards::stats`.
static WAIT_CALLS: AtomicU64 = AtomicU64::new(0);
static WAIT_BLOCKS: AtomicU64 = AtomicU64::new(0);
static WAIT_NS: AtomicU64 = AtomicU64::new(0);
static WAIT_NS_MAX: AtomicU64 = AtomicU64::new(0);
static PIN_CALLS: AtomicU64 = AtomicU64::new(0);
static PIN_PBAS: AtomicU64 = AtomicU64::new(0);

/// Runtime arm switch for the foreground read's hazard pins (onyx IPC
/// `hazard-batch`). `true` is the shipped behaviour: ONE [`PbaHazards::pin_batch`]
/// guard per host read. `false` restores one [`PbaHazards::pin_many`] guard per
/// mapped LBA — its own `Vec`, `Arc` clone, two process-wide counter RMWs and a
/// shard lock per PBA. nvme-box 2026-10-09, QD256 randrw 70/30: 234k pins/s of
/// exactly one PBA each, 0.39 CPU of the ublk io workers.
///
/// Read per read rather than captured at open, so the A/B alternates inside ONE
/// process. Safe to flip at any moment: a guard remembers how it pinned, and
/// [`PbaHazards::wait_clear`] checks both shards a PBA can be pinned in.
///
/// Same-engine perf bracket: pin + unpin on the io workers 0.46 → 0.27 CPU.
/// End to end neutral over 6 interleaved pairs (2 runs, signs mixed).
/// ⚠ The two-shard wait is the price of the runtime flip; with the per-LBA arm
/// gone, `pin_many` can shard by group too and the waits check one shard.
static BATCH_ENABLED: AtomicBool = AtomicBool::new(true);

pub fn hazard_batch_enabled() -> bool {
    BATCH_ENABLED.load(Ordering::Relaxed)
}

pub fn set_hazard_batch_enabled(enabled: bool) {
    BATCH_ENABLED.store(enabled, Ordering::Relaxed);
}

/// Snapshot of hazard-table activity since process start.
#[derive(Clone, Copy, Debug, Default)]
pub struct HazardStats {
    /// `wait_clear` invocations (one per PBA, so `count` per extent).
    pub wait_calls: u64,
    /// Invocations that actually found a live pin and had to block.
    pub wait_blocks: u64,
    /// Cumulative time spent blocked.
    pub wait_ns: u64,
    /// Longest single block.
    pub wait_ns_max: u64,
    /// `pin_many` + `pin_batch` invocations and the total PBAs they pinned.
    pub pin_calls: u64,
    pub pin_pbas: u64,
    /// The `pin_batch` share of `pin_calls` / `pin_pbas` — the `hazard-batch`
    /// knob's self-proof (moves only under ON).
    pub batch_calls: u64,
    pub batch_pbas: u64,
    /// [`PbaHazards::read_generation`] summed over live tables: how many waits
    /// that may precede a free have started.
    pub generation: u64,
}

#[derive(Default)]
struct HazardState {
    counts: HashMap<Pba, u32, FastHasher>,
    /// Threads blocked in `wait_clear` on this shard. `unpin` only notifies
    /// when it is non-zero: std's futex `Condvar::notify_all` issues a
    /// `FUTEX_WAKE` syscall whether or not anyone waits, and every LV3 read
    /// unpins its PBAs. nvme-box 2026-10-02, QD256 randrw 70/30: 237k/s
    /// FUTEX_WAKE from ublk-io-worker that woke nobody, 70 % of them from
    /// here (memory `futex_wasted_wakes`).
    waiters: u32,
    /// `pin_batch` activity, counted under the shard lock it already holds:
    /// the process-wide `PIN_*` counters were 16 % of `pin_many` (one line
    /// written by every io worker for every LBA).
    batch_calls: u64,
    batch_pbas: u64,
}

struct HazardShard {
    state: Mutex<HazardState>,
    cv: Condvar,
}

impl Default for HazardShard {
    fn default() -> Self {
        Self {
            state: Mutex::new(HazardState::default()),
            cv: Condvar::new(),
        }
    }
}

struct HazardTable {
    shards: Box<[HazardShard]>,
    /// See [`PbaHazards::read_generation`].
    generation: AtomicU64,
}

/// In-memory physical block hazard table.
///
/// Metadata refcounts describe durable logical reachability. This table covers
/// transient readers that already copied a `BlockmapValue` out of metadb but
/// have not completed the corresponding LV3 read yet. Cleanup must wait for
/// these pins before returning a physical block to the allocator.
#[derive(Clone)]
pub struct PbaHazards {
    table: Arc<HazardTable>,
}

pub struct PbaHazardGuard {
    hazards: PbaHazards,
    pbas: Vec<Pba>,
    /// Pinned by `pin_batch` (group shards), else by `pin_many` (block shards).
    grouped: bool,
    /// `pbas` goes back to this thread's [`PIN_SCRATCH`] on drop (`read-scratch`).
    recycle: bool,
}

thread_local! {
    /// A host read's `pin_batch` list, reused across reads (`read-scratch`).
    static PIN_SCRATCH: Cell<Vec<Pba>> = const { Cell::new(Vec::new()) };
}

impl PbaHazards {
    pub fn new() -> Self {
        let shards: Vec<HazardShard> = (0..HAZARD_SHARDS).map(|_| HazardShard::default()).collect();
        let hazards = Self {
            table: Arc::new(HazardTable {
                shards: shards.into_boxed_slice(),
                generation: AtomicU64::new(0),
            }),
        };
        TABLES.lock().unwrap().push(Arc::downgrade(&hazards.table));
        hazards
    }

    pub fn pin_one(&self, pba: Pba) -> PbaHazardGuard {
        self.pin_many(std::iter::once(pba))
    }

    pub fn pin_many<I>(&self, pbas: I) -> PbaHazardGuard
    where
        I: IntoIterator<Item = Pba>,
    {
        let mut pbas: Vec<Pba> = pbas.into_iter().collect();
        pbas.sort_unstable();
        pbas.dedup();
        PIN_CALLS.fetch_add(1, Ordering::Relaxed);
        PIN_PBAS.fetch_add(pbas.len() as u64, Ordering::Relaxed);

        for &pba in &pbas {
            let shard = &self.table.shards[block_shard(pba)];
            let mut state = shard.state.lock().unwrap();
            let count = state.counts.entry(pba).or_insert(0);
            *count = count.saturating_add(1);
        }

        PbaHazardGuard {
            hazards: self.clone(),
            pbas,
            grouped: false,
            recycle: false,
        }
    }

    /// [`Self::pin_many`] for a whole host read: one guard, one `Vec`, and each
    /// group shard locked once per run of PBAs that lands on it. Same
    /// protection, so the read path may pin with either.
    pub fn pin_batch<I>(&self, pbas: I) -> PbaHazardGuard
    where
        I: IntoIterator<Item = Pba>,
    {
        let recycle = crate::mem::scratch::read_scratch_enabled();
        let mut pbas: Vec<Pba> = if recycle {
            let mut spare = PIN_SCRATCH.try_with(Cell::take).unwrap_or_default();
            spare.extend(pbas);
            spare
        } else {
            pbas.into_iter().collect()
        };
        pbas.sort_unstable();
        pbas.dedup();
        let mut first = true;
        for run in pbas.chunk_by(|a, b| group_shard(*a) == group_shard(*b)) {
            let mut state = self.table.shards[group_shard(run[0])].state.lock().unwrap();
            if first {
                state.batch_calls += 1;
                first = false;
            }
            state.batch_pbas += run.len() as u64;
            for &pba in run {
                let count = state.counts.entry(pba).or_insert(0);
                *count = count.saturating_add(1);
            }
        }
        PbaHazardGuard {
            hazards: self.clone(),
            pbas,
            grouped: true,
            recycle,
        }
    }

    /// Reader side of the free-generation protocol. The generation is bumped
    /// at the START of every wait that may precede returning a block to the
    /// allocator, before that wait looks at any pin.
    ///
    /// A reader that samples it before the metadata lookup and again after
    /// pinning the PBAs that lookup returned, and sees the same value, knows
    /// that every such wait either started before the first sample — so its
    /// GC proof (Gate 2, no live mapping) predates a lookup that therefore
    /// cannot have returned that block — or starts after the second sample and
    /// so finds the pin (the pin's shard lock orders it before the wait's).
    /// The fences make the second case hold in the memory model too.
    pub fn read_generation(&self) -> u64 {
        fence(Ordering::SeqCst);
        self.table.generation.load(Ordering::SeqCst)
    }

    fn begin_free_wait(&self) {
        self.table.generation.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }

    pub fn wait_clear(&self, pba: Pba) {
        self.begin_free_wait();
        self.wait_pba_clear(pba);
    }

    fn wait_pba_clear(&self, pba: Pba) {
        WAIT_CALLS.fetch_add(1, Ordering::Relaxed);
        // A pin lives in exactly one shard, chosen by how it was taken; the
        // knob can flip while pins are live, so check both. Sequential is
        // enough: only pins that predate this wait have to be waited for, and
        // those never move.
        let mut blocked_at = None;
        let by_block = block_shard(pba);
        let by_group = group_shard(pba);
        self.wait_shard_clear(by_block, pba, &mut blocked_at);
        if by_group != by_block {
            self.wait_shard_clear(by_group, pba, &mut blocked_at);
        }
        if let Some(blocked_at) = blocked_at {
            let elapsed = blocked_at.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            WAIT_NS.fetch_add(elapsed, Ordering::Relaxed);
            WAIT_NS_MAX.fetch_max(elapsed, Ordering::Relaxed);
        }
    }

    fn wait_shard_clear(&self, idx: usize, pba: Pba, blocked_at: &mut Option<Instant>) {
        let shard = &self.table.shards[idx];
        let mut state = shard.state.lock().unwrap();
        if !state.counts.contains_key(&pba) {
            // Uncontended fast path: the mutex acquisition is the whole cost.
            // Kept separate from the blocking path so the two can be told apart
            // in the metrics.
            return;
        }
        if blocked_at.is_none() {
            WAIT_BLOCKS.fetch_add(1, Ordering::Relaxed);
            *blocked_at = Some(Instant::now());
        }
        let mut last_log = Instant::now();
        while state.counts.contains_key(&pba) {
            state.waiters += 1;
            let (next_state, _) = shard.cv.wait_timeout(state, WAIT_LOG_INTERVAL).unwrap();
            state = next_state;
            state.waiters -= 1;
            if state.counts.contains_key(&pba) && last_log.elapsed() >= WAIT_LOG_INTERVAL {
                tracing::debug!(pba = pba.0, "waiting for in-flight PBA readers");
                last_log = Instant::now();
            }
        }
    }

    /// Cumulative hazard-table activity since process start.
    pub fn stats() -> HazardStats {
        let mut stats = HazardStats {
            wait_calls: WAIT_CALLS.load(Ordering::Relaxed),
            wait_blocks: WAIT_BLOCKS.load(Ordering::Relaxed),
            wait_ns: WAIT_NS.load(Ordering::Relaxed),
            wait_ns_max: WAIT_NS_MAX.load(Ordering::Relaxed),
            pin_calls: PIN_CALLS.load(Ordering::Relaxed),
            pin_pbas: PIN_PBAS.load(Ordering::Relaxed),
            ..HazardStats::default()
        };
        let mut tables = TABLES.lock().unwrap();
        tables.retain(|table| table.strong_count() > 0);
        for table in tables.iter().filter_map(|table| table.upgrade()) {
            for shard in table.shards.iter() {
                let state = shard.state.lock().unwrap();
                stats.batch_calls += state.batch_calls;
                stats.batch_pbas += state.batch_pbas;
            }
            stats.generation += table.generation.load(Ordering::Relaxed);
        }
        stats.pin_calls += stats.batch_calls;
        stats.pin_pbas += stats.batch_pbas;
        stats
    }

    pub fn wait_extent_clear(&self, start: Pba, count: u32) {
        self.begin_free_wait();
        for offset in 0..count {
            self.wait_pba_clear(Pba(start.0 + offset as u64));
        }
    }

    /// [`Self::wait_extent_clear`] WITHOUT the generation bump, for a wait that
    /// is not the last barrier before the blocks return to the allocator: a
    /// flush writer about to overwrite blocks it was just allocated, or GC's
    /// pre-Gate-2 drain (its own free waits again, with the bump). Those run at
    /// the write rate; bumping there would make every reader re-check.
    /// ⛔ Never use it on a path that frees blocks.
    pub fn wait_extent_clear_unfreed(&self, start: Pba, count: u32) {
        for offset in 0..count {
            self.wait_pba_clear(Pba(start.0 + offset as u64));
        }
    }

    /// [`Self::wait_extent_clear`] over a batch: ONE generation bump for the
    /// whole batch, so the reclaim chunk loop does not invalidate every
    /// in-flight reader's sample once per extent.
    pub fn wait_extents_clear(&self, extents: &[Extent]) {
        if extents.is_empty() {
            return;
        }
        self.begin_free_wait();
        for extent in extents {
            for offset in 0..extent.count {
                self.wait_pba_clear(Pba(extent.start.0 + offset as u64));
            }
        }
    }

    #[cfg(test)]
    pub fn is_pinned(&self, pba: Pba) -> bool {
        [block_shard(pba), group_shard(pba)].iter().any(|&idx| {
            self.table.shards[idx]
                .state
                .lock()
                .unwrap()
                .counts
                .contains_key(&pba)
        })
    }

    fn unpin_run(&self, idx: usize, pbas: &[Pba]) {
        let shard = &self.table.shards[idx];
        let mut state = shard.state.lock().unwrap();
        let mut cleared = false;
        for pba in pbas {
            if let Some(count) = state.counts.get_mut(pba) {
                *count -= 1;
                if *count == 0 {
                    state.counts.remove(pba);
                    cleared = true;
                }
            }
        }
        if cleared && state.waiters > 0 {
            shard.cv.notify_all();
        }
    }
}

/// Every live table, so `stats()` can sum the per-shard batch counters (the
/// engine has one, the allocator's).
static TABLES: Mutex<Vec<std::sync::Weak<HazardTable>>> = Mutex::new(Vec::new());

fn block_shard(pba: Pba) -> usize {
    pba.0 as usize % HAZARD_SHARDS
}

fn group_shard(pba: Pba) -> usize {
    (pba.0 >> GROUP_SHIFT) as usize % HAZARD_SHARDS
}

impl Default for PbaHazards {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for PbaHazardGuard {
    fn drop(&mut self) {
        if self.grouped {
            for run in self
                .pbas
                .chunk_by(|a, b| group_shard(*a) == group_shard(*b))
            {
                self.hazards.unpin_run(group_shard(run[0]), run);
            }
        } else {
            for &pba in &self.pbas {
                self.hazards
                    .unpin_run(block_shard(pba), std::slice::from_ref(&pba));
            }
        }
        if self.recycle {
            let mut pbas = std::mem::take(&mut self.pbas);
            pbas.clear();
            let _ = PIN_SCRATCH.try_with(|spare| spare.set(pbas));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn batch_and_block_pins_both_hold_and_release() {
        let h = PbaHazards::new();
        let a = h.pin_many([Pba(5), Pba(6)]);
        let b = h.pin_batch([Pba(6), Pba(7), Pba(8), Pba(6), Pba(1000)]);
        for p in [5, 6, 7, 8, 1000] {
            assert!(h.is_pinned(Pba(p)), "pba {p}");
        }
        drop(a);
        assert!(!h.is_pinned(Pba(5)));
        assert!(h.is_pinned(Pba(6)), "the batch guard still holds 6");
        drop(b);
        for p in [6, 7, 8, 1000] {
            assert!(!h.is_pinned(Pba(p)), "pba {p}");
        }
    }

    #[test]
    fn wait_clear_blocks_on_a_batch_pin_in_its_group_shard() {
        // 9 and 1 share a group shard, not a block shard: the wait must find
        // the batch pin through the group shard.
        let h = PbaHazards::new();
        assert_ne!(block_shard(Pba(9)), group_shard(Pba(9)));
        let guard = h.pin_batch([Pba(9)]);
        let (tx, rx) = mpsc::channel();
        let waiter = {
            let h = h.clone();
            std::thread::spawn(move || {
                h.wait_clear(Pba(9));
                tx.send(()).unwrap();
            })
        };
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "wait returned under a pin"
        );
        drop(guard);
        rx.recv_timeout(Duration::from_secs(5))
            .expect("wait never returned");
        waiter.join().unwrap();
    }

    #[test]
    fn every_free_wait_bumps_the_generation_once() {
        let h = PbaHazards::new();
        let g0 = h.read_generation();
        h.wait_clear(Pba(1));
        h.wait_extent_clear(Pba(10), 4);
        h.wait_extents_clear(&[Extent::new(Pba(20), 3), Extent::new(Pba(40), 2)]);
        h.wait_extents_clear(&[]);
        h.wait_extent_clear_unfreed(Pba(50), 2);
        assert_eq!(h.read_generation(), g0 + 3);
        // Pins never move it.
        let _g = h.pin_batch([Pba(1), Pba(2)]);
        let _m = h.pin_many([Pba(3)]);
        assert_eq!(h.read_generation(), g0 + 3);
    }

    /// With `read-scratch` on, `pin_batch`'s list is recycled through a
    /// thread-local: pin/drop/pin again, two live guards on one thread, and a
    /// guard dropped on another thread all pin and unpin exactly their PBAs.
    #[test]
    fn pin_batch_recycling_pins_and_unpins_correctly() {
        crate::mem::scratch::set_read_scratch_enabled(true);
        let h = PbaHazards::new();
        for _ in 0..3 {
            let g = h.pin_batch([Pba(3), Pba(1), Pba(3)]);
            assert!(h.is_pinned(Pba(1)) && h.is_pinned(Pba(3)));
            drop(g);
            assert!(!h.is_pinned(Pba(1)) && !h.is_pinned(Pba(3)));
        }
        // Two guards alive at once: the second must not share the first's Vec.
        let a = h.pin_batch([Pba(10), Pba(11)]);
        let b = h.pin_batch([Pba(20), Pba(21)]);
        for p in [10, 11, 20, 21] {
            assert!(h.is_pinned(Pba(p)), "pba {p}");
        }
        drop(a);
        assert!(!h.is_pinned(Pba(10)) && !h.is_pinned(Pba(11)));
        assert!(h.is_pinned(Pba(20)) && h.is_pinned(Pba(21)));
        let c = h.pin_batch([Pba(30)]);
        assert!(h.is_pinned(Pba(20)) && h.is_pinned(Pba(30)));
        drop(b);
        drop(c);
        for p in [20, 21, 30] {
            assert!(!h.is_pinned(Pba(p)), "pba {p}");
        }
        // Dropped on a different thread than it was created on.
        let g = h.pin_batch([Pba(40), Pba(41)]);
        std::thread::spawn(move || drop(g)).join().unwrap();
        assert!(!h.is_pinned(Pba(40)) && !h.is_pinned(Pba(41)));
        let g = h.pin_batch([Pba(42)]);
        assert!(h.is_pinned(Pba(42)) && !h.is_pinned(Pba(40)));
        drop(g);
        assert!(!h.is_pinned(Pba(42)));
        // Back to the shipped value.
        crate::mem::scratch::set_read_scratch_enabled(true);
    }
}
