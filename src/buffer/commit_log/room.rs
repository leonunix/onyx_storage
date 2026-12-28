//! Keeps the log from taking more writes than LV3 has room for.
//!
//! A write returns when the log has it. If LV3 had no room for it afterwards, the log could
//! neither store it nor drop it: it would fill up, every write would wait for good, and after
//! a crash the engine would not get through it. So a write only gets in while the free blocks
//! are enough for all of the log that still has to go to LV3, and for this write.
//!
//! What is deleted or overwritten is free only after a while: when a checkpoint of metadb has
//! it, and when nobody can still be reading it. So a write that finds no room waits, but not
//! for longer than [`Limit::wait`]. When nothing was given back for that long, writes fail with
//! `SpaceExhausted` at once, until there is room again. Reads, discards and deletions go on.
//! Those that wait get in in the order they came: else the small ones would take what a large
//! one is waiting for, again and again. A request of the host can be several writes, and can
//! have waited for a thread before: see [`Request`].
//!
//! Some blocks are kept from new data ([`Use::reserve`]). An overwrite gives back as much as it
//! takes, only later, so a volume that has all of its blocks can go on when others have used up
//! the space: the journal of a file system for example. And the garbage collector has to move
//! what is in use before it can free the rest.

use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::WriteBufferPool;
use crate::error::{OnyxError, OnyxResult};
use crate::space::allocator::SpaceAllocator;
use crate::types::{Lba, BLOCK_SIZE};

/// What a write takes blocks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Use {
    NewData,
    Overwrite,
    Relocation,
}

impl Use {
    /// Blocks out of `total` that have to stay free. The last ones are in short pieces, or
    /// spoken for by somebody who does not count here, so there is always something left.
    fn reserve(self, total: u64) -> u64 {
        const GIB: u64 = (1 << 30) / BLOCK_SIZE as u64;
        match self {
            Use::NewData => (total / 100).min(32 * GIB),
            Use::Overwrite => (total / 400).min(8 * GIB),
            Use::Relocation => (total / 800).min(4 * GIB),
        }
    }
}

type IsMapped = Box<dyn Fn(&str, Lba, u32) -> bool + Send + Sync>;

/// What the log has to go by, once the engine has said so.
struct Limit {
    allocator: Arc<SpaceAllocator>,
    /// Whether all of these addresses have blocks in LV3.
    is_mapped: IsMapped,
    /// How long a write waits at most.
    wait: Duration,
}

/// Since when there has been no room for one kind of writes.
struct Shortage {
    since: Instant,
    /// The most blocks that were free or about to be. More than that is a reason to wait on.
    most: u64,
    /// Whether a write has failed since.
    refused: bool,
}

thread_local! {
    static CAME_AT: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Until this is dropped, all writes of this thread are part of one request of the host. They
/// do not wait for room for longer than [`Limit::wait`] together, counted from when it came.
pub(crate) struct Request {
    outer: Option<Instant>,
}

impl Request {
    pub(crate) fn came_at(at: Instant) -> Self {
        Self { outer: CAME_AT.replace(Some(at)) }
    }

    /// One that comes now, if this thread is not at one already.
    pub(crate) fn begin() -> Self {
        let outer = CAME_AT.get();
        CAME_AT.set(outer.or_else(|| Some(Instant::now())));
        Self { outer }
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        CAME_AT.set(self.outer);
    }
}

struct Waiter {
    blocks: u64,
    /// Its blocks count as pending from then on.
    is_in: AtomicBool,
}

/// Writes of one kind that wait, the first one first.
#[derive(Default)]
struct Queue {
    waiters: Mutex<VecDeque<Arc<Waiter>>>,
    changed: Condvar,
}

#[derive(Default)]
pub(super) struct Lv3Room {
    limit: OnceLock<Limit>,
    /// Blocks of the writes in the log that are not in LV3 yet, and of those on their way into
    /// it. As they were written: how well they compress is not known yet.
    pending: AtomicU64,
    /// Whether one of `new_data` and `overwrites` is set.
    short: AtomicBool,
    new_data: Mutex<Option<Shortage>>,
    overwrites: Mutex<Option<Shortage>>,
    new_data_queue: Queue,
    overwrite_queue: Queue,
    /// In both queues.
    waiting: AtomicUsize,
    refused: AtomicU64,
    /// See [`WriteBufferPool::ignore_room_for_test`].
    ignored: AtomicBool,
}

/// Lets a write into the log. There is no claim if nothing limits the log.
pub(crate) struct Room<'a>(#[allow(dead_code)] Option<Claim<'a>>);

/// Room for a write on its way into the log. Its entry counts by itself from then on.
struct Claim<'a> {
    room: &'a Lv3Room,
    blocks: u64,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.room.is_in_lv3(self.blocks);
    }
}

/// What `status` says about the space in LV3, in blocks.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct RoomSnapshot {
    pub total: u64,
    pub free: u64,
    /// Not in use any more, and free again in a while.
    pub retired: u64,
    /// In the log, and not in LV3 yet.
    pub pending: u64,
    /// Kept from new data.
    pub reserve: u64,
    /// Writes that got `SpaceExhausted` since the engine started.
    pub refused: u64,
}

impl RoomSnapshot {
    /// What can still be written, when everything that is on its way is done.
    pub fn left(&self) -> u64 {
        (self.free + self.retired).saturating_sub(self.pending + self.reserve)
    }

    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write;
        let gib = |blocks: u64| blocks as f64 * f64::from(BLOCK_SIZE) / (1u64 << 30) as f64;
        let left = self.left();
        let share = left as f64 * 100.0 / self.total.max(1) as f64;
        let _ = writeln!(
            out,
            "lv3_space: total_gib={:.1} left_gib={:.1} free_gib={:.1} being_freed_gib={:.1} \
             in_log_gib={:.1} reserve_gib={:.1} refused_writes={}",
            gib(self.total),
            gib(left),
            gib(self.free),
            gib(self.retired),
            gib(self.pending),
            gib(self.reserve),
            self.refused
        );
        if left == 0 {
            let _ = writeln!(
                out,
                "LV3_SPACE_FULL: LV3 is full, and writes of new data fail. Delete volumes, \
                 snapshots or files (and trim), or extend LV3"
            );
        } else if share < LOW_PCT {
            let _ = writeln!(
                out,
                "LV3_SPACE_LOW: {share:.1}% of LV3 is left ({:.1} GiB); writes fail when that is \
                 used up",
                gib(left)
            );
        }
    }
}

/// Below this share of LV3 `status` says that space gets short.
const LOW_PCT: f64 = 10.0;

impl Lv3Room {
    /// `blocks` more have to go from the log to LV3.
    pub(super) fn is_pending(&self, blocks: u64) {
        self.pending.fetch_add(blocks, Ordering::Relaxed);
    }

    /// They are there, or need not go there any more.
    pub(super) fn is_in_lv3(&self, blocks: u64) {
        self.pending.fetch_sub(blocks, Ordering::Relaxed);
    }

    fn claim(&self, limit: &Limit, blocks: u64, what: Use) -> Option<Claim<'_>> {
        let pending = self.pending.fetch_add(blocks, Ordering::Relaxed) + blocks;
        let claim = Claim { room: self, blocks };
        let reserve = what.reserve(limit.allocator.total_block_count());
        (limit.allocator.free_block_count() >= pending + reserve).then_some(claim)
    }

    fn shortage(&self, what: Use) -> &Mutex<Option<Shortage>> {
        match what {
            Use::NewData => &self.new_data,
            _ => &self.overwrites,
        }
    }

    /// Whether a write that came at `arrived` is to wait on for blocks to come back.
    fn may_wait(&self, limit: &Limit, what: Use, arrived: Instant, now: Instant) -> bool {
        let retired = limit.allocator.retired_block_count();
        let coming = limit.allocator.free_block_count() + retired;
        let mut shortage = self.shortage(what).lock();
        let shortage = shortage.get_or_insert_with(|| {
            self.short.store(true, Ordering::Relaxed);
            Shortage { since: now, most: coming, refused: false }
        });
        if coming > shortage.most {
            shortage.since = now;
            shortage.most = coming;
        }
        let short_for = now.saturating_duration_since(shortage.since);
        // Even if nothing seems to be on its way: metadb takes a while to say what is not in
        // use any more.
        let waited = now.saturating_duration_since(arrived);
        if short_for.max(waited) < limit.wait {
            return true;
        }
        if !std::mem::replace(&mut shortage.refused, true) {
            let (free, pending) = (coming - retired, self.pending.load(Ordering::Relaxed));
            tracing::error!(
                ?what,
                free,
                retired,
                pending,
                short_for_ms = short_for.as_millis() as u64,
                "LV3 is full: writes fail until there is room again"
            );
        }
        false
    }

    /// Wait for room for a write, unless `reason` has one not to.
    fn wait_for(
        &self,
        limit: &Limit,
        what: Use,
        blocks: u64,
        reason: &dyn Fn() -> Option<OnyxError>,
    ) -> OnyxResult<Claim<'_>> {
        const LOOK_EVERY: Duration = Duration::from_millis(10);
        let queue = match what {
            Use::NewData => &self.new_data_queue,
            _ => &self.overwrite_queue,
        };
        let arrived = CAME_AT.get().unwrap_or_else(Instant::now);
        let this = Arc::new(Waiter { blocks, is_in: AtomicBool::new(false) });
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let mut waiters = queue.waiters.lock();
        waiters.push_back(this.clone());
        let result = loop {
            // Whoever looks lets in all that there is room for.
            let mut has_room = false;
            while let Some(first) = waiters.front() {
                let Some(claim) = self.claim(limit, first.blocks, what) else { break };
                std::mem::forget(claim);
                first.is_in.store(true, Ordering::Relaxed);
                waiters.pop_front();
                has_room = true;
            }
            if has_room {
                self.has_room(what);
                queue.changed.notify_all();
            }
            if this.is_in.load(Ordering::Relaxed) {
                break Ok(Claim { room: self, blocks });
            }
            if let Some(reason) = reason() {
                break Err(reason);
            }
            if !self.may_wait(limit, what, arrived, Instant::now()) {
                // Maybe there is only no room for those in front of this one.
                break self.claim(limit, blocks, what).ok_or_else(|| {
                    self.refused.fetch_add(1, Ordering::Relaxed);
                    OnyxError::SpaceExhausted
                });
            }
            queue.changed.wait_for(&mut waiters, LOOK_EVERY);
        };
        waiters.retain(|waiter| !Arc::ptr_eq(waiter, &this));
        drop(waiters);
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        result
    }

    fn has_room(&self, what: Use) {
        if !self.short.load(Ordering::Relaxed) {
            return;
        }
        let (mut new_data, mut overwrites) = (self.new_data.lock(), self.overwrites.lock());
        let mut over = vec![overwrites.take()];
        // Room for new data is room for everything.
        if what == Use::NewData {
            over.push(new_data.take());
        }
        self.short.store(new_data.is_some(), Ordering::Relaxed);
        if over.iter().flatten().any(|shortage| shortage.refused) {
            tracing::warn!(?what, "LV3 has room for writes again");
        }
    }
}

impl WriteBufferPool {
    /// From now on writes only get in while `allocator` has room for them.
    pub(crate) fn limit_to_room(
        &self,
        allocator: Arc<SpaceAllocator>,
        is_mapped: impl Fn(&str, Lba, u32) -> bool + Send + Sync + 'static,
        wait: Duration,
    ) {
        let _ = self.room.limit.set(Limit { allocator, is_mapped: Box::new(is_mapped), wait });
    }

    /// Room for a write of `blocks`, after waiting for it if need be, so no lock may be held
    /// that others need meanwhile. `volume`: its name and generation.
    pub(crate) fn claim_room(
        &self,
        volume: (&str, u64),
        start_lba: Lba,
        blocks: u32,
        relocation: bool,
    ) -> OnyxResult<Room<'_>> {
        let room = &*self.room;
        let limit = room.limit.get().filter(|_| !room.ignored.load(Ordering::Relaxed));
        let Some(limit) = limit else {
            return Ok(Room(None));
        };
        if relocation {
            // The garbage collector goes on with something else, and comes back.
            let claim = room.claim(limit, blocks.into(), Use::Relocation);
            return claim.map(|claim| Room(Some(claim))).ok_or(OnyxError::BufferPoolFull(0));
        }
        // Those that wait already come first.
        if room.waiting.load(Ordering::Relaxed) == 0 {
            if let Some(claim) = room.claim(limit, blocks.into(), Use::NewData) {
                room.has_room(Use::NewData);
                return Ok(Room(Some(claim)));
            }
        }
        self.wait_for_room(limit, volume, start_lba, blocks).map(|claim| Room(Some(claim)))
    }

    #[cold]
    fn wait_for_room(
        &self,
        limit: &Limit,
        (vol_id, vol_created_at): (&str, u64),
        start_lba: Lba,
        blocks: u32,
    ) -> OnyxResult<Claim<'_>> {
        let mapped = (limit.is_mapped)(vol_id, start_lba, blocks);
        let what = if mapped { Use::Overwrite } else { Use::NewData };
        let is_over = || {
            let fence = self.meta_fence.get();
            let gone = || self.frontier_gate.read().has(vol_id, vol_created_at);
            fence
                .map(|reason| OnyxError::MetaFenced(reason.clone()))
                .or_else(|| gone().then(|| OnyxError::VolumeDeleted(vol_id.to_string())))
        };
        self.room.wait_for(limit, what, blocks.into(), &is_over)
    }

    /// Whether the log has more for LV3 than there is room for. New writes do not lead to that.
    /// But a crash takes back what was deleted since the last checkpoint, and older versions
    /// let in every write.
    pub(crate) fn lacks_room(&self) -> bool {
        self.room.limit.get().is_some_and(|limit| {
            let reserve = Use::Relocation.reserve(limit.allocator.total_block_count());
            let pending = self.room.pending.load(Ordering::Relaxed);
            limit.allocator.free_block_count() < pending + reserve
        })
    }

    /// Lets in every write, as older versions did.
    #[doc(hidden)]
    pub fn ignore_room_for_test(&self, ignore: bool) {
        self.room.ignored.store(ignore, Ordering::Relaxed);
    }

    /// Whether writes wait for blocks that are not in use any more. Those are free when a
    /// checkpoint of metadb has that, and when they were retired long enough ago.
    pub(crate) fn waits_for_retired_blocks(&self) -> bool {
        self.room.waiting.load(Ordering::Relaxed) > 0
            && self.room.limit.get().is_some_and(|limit| limit.allocator.retired_block_count() > 0)
    }

    pub(crate) fn room_snapshot(&self) -> Option<RoomSnapshot> {
        let limit = self.room.limit.get()?;
        let total = limit.allocator.total_block_count();
        Some(RoomSnapshot {
            total,
            free: limit.allocator.free_block_count(),
            retired: limit.allocator.retired_block_count(),
            pending: self.room.pending.load(Ordering::Relaxed),
            reserve: Use::NewData.reserve(total),
            refused: self.room.refused.load(Ordering::Relaxed),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOTAL: u64 = 80_000;

    fn room(wait: Duration) -> (Lv3Room, Arc<SpaceAllocator>) {
        let allocator = Arc::new(SpaceAllocator::new(TOTAL * u64::from(BLOCK_SIZE), 1));
        let room = Lv3Room::default();
        let limit = Limit { allocator: allocator.clone(), is_mapped: Box::new(|_, _, _| false), wait };
        let _ = room.limit.set(limit);
        (room, allocator)
    }

    #[test]
    fn everything_in_the_log_has_its_place() {
        let (room, allocator) = room(Duration::ZERO);
        let limit = room.limit.get().unwrap();
        let free = allocator.free_block_count();
        room.is_pending(free - 1000);
        assert!(room.claim(limit, 200, Use::NewData).is_some());
        let claim = room.claim(limit, 200, Use::NewData).expect("the last one was dropped");
        assert!(room.claim(limit, 1, Use::NewData).is_none(), "{TOTAL} / 100 stay free");
        assert!(room.claim(limit, 600, Use::Overwrite).is_some());
        assert!(room.claim(limit, 601, Use::Overwrite).is_none());
        assert!(room.claim(limit, 700, Use::Relocation).is_some());
        assert!(room.claim(limit, 701, Use::Relocation).is_none());
        drop(claim);
        // What the flusher takes is in the log until it is done with it.
        allocator.allocate_extent(200).unwrap();
        assert!(room.claim(limit, 1, Use::NewData).is_none());
        room.is_in_lv3(200);
        assert!(room.claim(limit, 200, Use::NewData).is_some());
        assert_eq!(room.pending.load(Ordering::Relaxed), free - 1200);
    }

    #[test]
    fn writes_wait_while_something_is_given_back() {
        const WAIT: Duration = Duration::from_secs(60);
        let (room, allocator) = room(WAIT);
        let limit = room.limit.get().unwrap();
        let extent = allocator.allocate_extent(1000).unwrap();
        let start = Instant::now();
        let at = |secs: u64| start + Duration::from_secs(secs);
        // A write that has just come.
        let may_wait = |what: Use, secs: u64| room.may_wait(limit, what, at(secs), at(secs));
        assert!(may_wait(Use::NewData, 0));
        assert!(may_wait(Use::NewData, 59));
        assert!(!may_wait(Use::NewData, 60));
        assert!(!may_wait(Use::NewData, 100));
        assert!(may_wait(Use::Overwrite, 100), "it has not waited yet");
        // Something was deleted.
        allocator.retire_extent(extent).unwrap();
        assert!(may_wait(Use::NewData, 200));
        assert!(may_wait(Use::NewData, 259));
        assert!(!may_wait(Use::NewData, 260));
        room.has_room(Use::Overwrite);
        assert!(room.short.load(Ordering::Relaxed), "new data has none");
        assert!(!may_wait(Use::NewData, 300));
        room.has_room(Use::NewData);
        assert!(!room.short.load(Ordering::Relaxed));
        assert!(may_wait(Use::NewData, 300));
        // But not for ever, if it is always too little.
        assert!(room.may_wait(limit, Use::NewData, at(241), at(300)));
        assert!(!room.may_wait(limit, Use::NewData, at(240), at(300)));
    }

    /// A large write gets its turn although small ones would fit all the time.
    #[test]
    fn those_that_wait_get_in_as_they_came() {
        let (room, allocator) = room(Duration::from_secs(100));
        let limit = room.limit.get().unwrap();
        let reserve = Use::NewData.reserve(allocator.total_block_count());
        room.is_pending(allocator.free_block_count() - reserve - 100);
        let order = Mutex::new(Vec::new());
        let write = |name: usize, blocks: u64, what: Use| {
            let claim = room.wait_for(limit, what, blocks, &|| None).unwrap();
            order.lock().push(name);
            // It is in the log now.
            std::mem::forget(claim);
        };
        let wait_until = |n: usize| {
            while room.waiting.load(Ordering::Relaxed) != n {
                std::thread::yield_now();
            }
        };
        std::thread::scope(|scope| {
            for (i, blocks) in [300, 5, 10, 200].into_iter().enumerate() {
                scope.spawn(move || write(i, blocks, Use::NewData));
                wait_until(i + 1);
            }
            // The last blocks are for overwrites, and those do not queue behind the others.
            write(4, 50, Use::Overwrite);
            room.is_in_lv3(200);
            std::thread::sleep(Duration::from_millis(100));
            assert_eq!(*order.lock(), [4], "250 are not enough for the first one");
            room.is_in_lv3(70);
            while order.lock().len() < 4 {
                std::thread::yield_now();
            }
            let mut second = order.lock().split_off(1);
            second.sort();
            assert_eq!(second, [0, 1, 2]);
            room.is_in_lv3(1000);
        });
        assert_eq!(order.lock().last(), Some(&3));
        assert_eq!((room.waiting.load(Ordering::Relaxed), room.refused.load(Ordering::Relaxed)), (0, 0));
    }

    /// Something is given back all the time, but not for these.
    #[test]
    fn the_writes_of_a_request_wait_for_the_same_time() {
        const WAIT: Duration = Duration::from_millis(400);
        let (room, allocator) = room(WAIT);
        let limit = room.limit.get().unwrap();
        room.is_pending(allocator.free_block_count());
        let is_refused = || {
            // Not because there has been no room for a while.
            room.has_room(Use::NewData);
            let started = Instant::now();
            assert!(room.wait_for(limit, Use::NewData, 1, &|| None).is_err());
            started.elapsed()
        };
        let request = Request::came_at(Instant::now());
        assert!(is_refused() >= WAIT);
        {
            let _part_of_it = Request::begin();
            assert!(is_refused() < WAIT / 2);
        }
        assert!(is_refused() < WAIT / 2);
        drop(request);
        let _next = Request::begin();
        assert!(is_refused() >= WAIT);
    }

    #[test]
    fn one_that_gives_up_does_not_keep_the_others_waiting() {
        let (room, allocator) = room(Duration::from_millis(300));
        let limit = room.limit.get().unwrap();
        let reserve = Use::NewData.reserve(allocator.total_block_count());
        room.is_pending(allocator.free_block_count() - reserve - 10);
        std::thread::scope(|scope| {
            let large = scope.spawn(|| room.wait_for(limit, Use::NewData, 100, &|| None).is_err());
            std::thread::sleep(Duration::from_millis(200));
            let small = scope.spawn(|| room.wait_for(limit, Use::NewData, 10, &|| None).is_ok());
            assert!(large.join().unwrap() && small.join().unwrap());
        });
        let fenced = || Some(OnyxError::MetaFenced("test".into()));
        assert!(matches!(room.wait_for(limit, Use::NewData, 100, &fenced), Err(OnyxError::MetaFenced(_))));
        assert_eq!((room.waiting.load(Ordering::Relaxed), room.refused.load(Ordering::Relaxed)), (0, 1));
        assert!(room.new_data_queue.waiters.lock().is_empty());
    }
}
