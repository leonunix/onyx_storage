//! A work queue served by a pool of threads, with the number of receivers
//! parked on any ONE channel bounded.
//!
//! Every shared worker pool in the engine routes through this so the bound is
//! structural rather than a coincidence of whatever the pool's size knob
//! happens to default to.  See [`MAX_RECEIVERS_PER_CHANNEL`] for why the bound
//! exists and what it cost when it did not.

use std::sync::atomic::{fence, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::{Receiver, RecvError, SendError, Sender, TryRecvError, TrySendError};

/// Receivers allowed to park on ONE crossbeam channel.
///
/// ⛔ `crossbeam_channel`'s wake path is O(number of parked receivers)
/// **inside a single mutex**.  `waker::SyncWaker` is
/// `{ inner: Mutex<Waker>, is_empty: AtomicBool }` and `Waker` keeps its
/// registered receivers in a `Vec<Entry>`: a receiver that wakes runs
/// `unregister` (linear find plus a `Vec::remove` memmove) and every `send`
/// that finds any receiver parked runs `try_select` (linear scan, one
/// `Arc<Inner>` pointer-chase per entry) — both under that one mutex.  A pool
/// whose workers are mostly idle keeps `is_empty` false, so *every* request
/// pays it.
///
/// One channel served by a large pool therefore serializes admission, and it
/// fails as a CLIFF rather than a curve, because it is positive feedback: more
/// workers park more entries, which slows admission, which idles more workers,
/// which parks more entries.  Box-measured on the direct-IO submit pool at
/// QD1024 (memory `direct_io_intake_is_the_missing_10ms`):
///
/// | pool size | one channel | grouped at 8 |
/// |---|---|---|
/// | 64 | 546 MiB/s | 546 MiB/s |
/// | 128 | **349** | **557** |
/// | 256 | **355** | **544** |
///
/// At 128 and 256, 96-97% of every request's round trip was the request
/// sitting unread in a socket buffer because the thread that should have read
/// it was blocked on that mutex.  Grouping made throughput flat across a 4x
/// range of pool size — the flatness is the result, not the peak.
pub const MAX_RECEIVERS_PER_CHANNEL: usize = 8;

/// How `workers` split into groups of at most [`MAX_RECEIVERS_PER_CHANNEL`],
/// with the remainder spread evenly instead of piling into one short group.
///
/// Always returns at least one group, so a zero-sized pool cannot produce a
/// queue with nowhere to send.
pub fn group_sizes(workers: usize) -> Vec<usize> {
    let workers = workers.max(1);
    let groups = workers.div_ceil(MAX_RECEIVERS_PER_CHANNEL);
    (0..groups)
        .map(|group| workers / groups + usize::from(group < workers % groups))
        .collect()
}

/// Warns when a pool is still built as ONE channel with more receivers parked
/// on it than the bound.
///
/// Call this at any pool construction that has not been moved to
/// [`WorkerQueue`] yet. The flusher's compress / cleanup / dedup pools default
/// to 8 / 4 / 8 receivers, i.e. at or under the bound, so grouping them would
/// be a no-op today — but their sizes are config knobs
/// (`FlushConfig::compress_pool_workers`, `cleanup_pool_workers`,
/// `DedupConfig::pool_workers`), and raising one past 8 walks straight into the
/// cliff described on [`MAX_RECEIVERS_PER_CHANNEL`]. This makes that loud
/// instead of silent.
pub fn warn_if_over_receiver_bound(pool: &str, workers: usize) {
    if workers > MAX_RECEIVERS_PER_CHANNEL {
        tracing::warn!(
            pool,
            workers,
            bound = MAX_RECEIVERS_PER_CHANNEL,
            "shared pool parks more receivers on ONE channel than the bound: \
             crossbeam's wake path is O(receivers) under a single mutex, which \
             collapses admission (box-measured 36% throughput loss going 64 -> 128 \
             on the direct-IO submit pool). Route this pool through WorkerQueue."
        );
    }
}

/// A pool's intake: several channels, each parked on by at most
/// [`MAX_RECEIVERS_PER_CHANNEL`] workers, plus a rotor across them.
///
/// ⭐ Routing is **per item**, not per producer.  A producer pinned to one
/// group for life would rebuild exactly the static partition that shared pools
/// exist to remove (see `UblkConfig::shared_io_workers`), which is the reason
/// this is a rotor and not `producer_id % groups`.
pub struct WorkerQueue<T> {
    groups: Vec<Sender<T>>,
    rotor: AtomicUsize,
    /// Items sent to each group and not yet [`LoadTicket::done`] — queued plus
    /// in service. `Some` only for [`WorkerQueue::build_load_aware`].
    load: Option<Arc<[GroupCount]>>,
    /// Each group's workers parked by [`LoadTicket::recv_cascade`]; same
    /// lifetime as `load`.
    parkers: Option<Arc<[GroupParker]>>,
}

impl<T> Drop for WorkerQueue<T> {
    /// The senders are gone with `self`: wake every cascade-parked worker so
    /// it sees the disconnect now instead of at its park timeout.
    fn drop(&mut self) {
        if let Some(parkers) = self.parkers.as_ref() {
            for parker in parkers.iter() {
                let _guard = parker.state.lock();
                parker.cv.notify_all();
            }
        }
    }
}

/// How long a cascade-parked worker sleeps before re-checking its channel on
/// its own. A safety net only: every enqueue that finds a sleeper wakes one.
const CASCADE_PARK_TIMEOUT: Duration = Duration::from_millis(50);
/// `spin_loop` rounds (~3 µs) a cascade receiver polls an empty channel
/// before it parks — catches the next item of a burst without a wake.
const CASCADE_SPINS: u32 = 64;

/// Wakes issued by senders, wakes issued by workers, and parks, across every
/// cascade queue — the `io-cascade-wake` reply's counters.
static CASCADE_SENDER_WAKES: AtomicU64 = AtomicU64::new(0);
static CASCADE_WORKER_WAKES: AtomicU64 = AtomicU64::new(0);
static CASCADE_PARKS: AtomicU64 = AtomicU64::new(0);

/// `(sender_wakes, worker_wakes, parks)` since start.
pub fn cascade_stats() -> (u64, u64, u64) {
    (
        CASCADE_SENDER_WAKES.load(Ordering::Relaxed),
        CASCADE_WORKER_WAKES.load(Ordering::Relaxed),
        CASCADE_PARKS.load(Ordering::Relaxed),
    )
}

/// One group's sleeping workers for the cascade receive.
///
/// Why it exists: a crossbeam `send` that finds a parked receiver wakes it in
/// the SENDER's context — the futex wake plus the scheduler's search for an
/// idle CPU for the wakee. For the ublk io pool the sender is a queue thread,
/// a serial stage, and a pool with idle workers pays that once per request:
/// nvme-box 2026-10-15 measured ~20 % of the queue thread's cycles in it with
/// 64 workers (`select_idle_cpu` / `available_idle_cpu` 9 %, futex / ttwu 4 %,
/// task_work lock 6 %), enough to saturate the two busy queue threads and cut
/// IOPS 3-9 %. Here a sender wakes at most ONE worker per group while no wake
/// is in flight, and every worker that takes an item wakes as many more as
/// the backlog it leaves behind needs — the cost moves onto the pool.
#[repr(align(128))]
#[derive(Default)]
pub struct GroupParker {
    state: parking_lot::Mutex<ParkState>,
    cv: parking_lot::Condvar,
    /// Lock-free mirror of `state.sleepers` for the enqueue fast path.
    sleepers_hint: AtomicUsize,
}

#[derive(Default)]
struct ParkState {
    /// Workers waiting on `cv`.
    sleepers: usize,
    /// Workers notified that have not run yet.
    pending: usize,
}

impl GroupParker {
    /// Enqueue side, after the item is in the channel: wake one sleeper if
    /// there is one and no wake is already on its way.
    fn on_enqueue(&self) {
        // Pairs with the fence in `park`: either the sender sees the sleeper,
        // or the sleeper sees the item before it waits.
        fence(Ordering::SeqCst);
        if self.sleepers_hint.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut st = self.state.lock();
        if st.pending == 0 && st.sleepers > 0 && self.cv.notify_one() {
            st.pending += 1;
            CASCADE_SENDER_WAKES.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Dequeue side: `backlog` items are still queued; wake enough sleepers
    /// for them, net of wakes already on their way.
    fn on_dequeue(&self, backlog: usize) {
        if backlog == 0 || self.sleepers_hint.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut st = self.state.lock();
        let want = backlog
            .saturating_sub(st.pending)
            .min(st.sleepers.saturating_sub(st.pending));
        for _ in 0..want {
            if !self.cv.notify_one() {
                break;
            }
            st.pending += 1;
            CASCADE_WORKER_WAKES.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Sleep until woken, the timeout, or `rx` turning out non-empty after
    /// registering as a sleeper.
    fn park<T>(&self, rx: &Receiver<T>) {
        let mut st = self.state.lock();
        st.sleepers += 1;
        self.sleepers_hint.store(st.sleepers, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        if rx.is_empty() {
            CASCADE_PARKS.fetch_add(1, Ordering::Relaxed);
            let woken = !self.cv.wait_for(&mut st, CASCADE_PARK_TIMEOUT).timed_out();
            if woken {
                st.pending = st.pending.saturating_sub(1);
            }
        }
        st.sleepers -= 1;
        self.sleepers_hint.store(st.sleepers, Ordering::Relaxed);
    }
}

/// One group's outstanding-item count, on its own cache line: the producers
/// bump it on every send and the group's workers on every finished item.
#[repr(align(128))]
#[derive(Default)]
pub struct GroupCount(AtomicUsize);

/// A load-aware worker's handle on its group's count (see
/// [`WorkerQueue::build_load_aware`]): call [`LoadTicket::done`] once per
/// received item, when the worker is free for the next one.
#[derive(Clone)]
pub struct LoadTicket {
    load: Arc<[GroupCount]>,
    parkers: Arc<[GroupParker]>,
    group: usize,
}

impl LoadTicket {
    pub fn done(&self) {
        self.load[self.group].0.fetch_sub(1, Ordering::Relaxed);
    }

    /// Receive on this worker's group channel without parking INSIDE the
    /// channel: poll, spin briefly, then park on the group's [`GroupParker`].
    /// Taking an item wakes sleepers for whatever backlog is left. Use it for
    /// every receive of a worker, or mix freely with `rx.recv()` — an enqueue
    /// wakes both kinds of sleeper.
    pub fn recv_cascade<T>(&self, rx: &Receiver<T>) -> Result<T, RecvError> {
        let parker = &self.parkers[self.group];
        loop {
            match rx.try_recv() {
                Ok(item) => {
                    parker.on_dequeue(rx.len());
                    return Ok(item);
                }
                Err(TryRecvError::Disconnected) => return Err(RecvError),
                Err(TryRecvError::Empty) => {}
            }
            let mut spins = 0;
            while spins < CASCADE_SPINS && rx.is_empty() {
                std::hint::spin_loop();
                spins += 1;
            }
            if spins == CASCADE_SPINS {
                parker.park(rx);
            }
        }
    }
}

impl<T> WorkerQueue<T> {
    /// Builds a queue for `workers` threads and returns one receiver per
    /// worker, in order — hand `receivers[i]` to worker `i`.
    ///
    /// `total_capacity` is the capacity across ALL groups (`None` = unbounded),
    /// so converting an existing single-channel pool keeps its admission
    /// capacity and moves only the wake cost.
    pub fn build(workers: usize, total_capacity: Option<usize>) -> (Self, Vec<Receiver<T>>) {
        let sizes = group_sizes(workers);
        let per_group_capacity = total_capacity.map(|cap| cap.div_ceil(sizes.len()).max(1));
        let mut groups = Vec::with_capacity(sizes.len());
        let mut receivers = Vec::with_capacity(sizes.iter().sum());
        for size in sizes {
            let (tx, rx) = match per_group_capacity {
                Some(capacity) => crossbeam_channel::bounded(capacity),
                None => crossbeam_channel::unbounded(),
            };
            groups.push(tx);
            for _ in 0..size {
                receivers.push(rx.clone());
            }
        }
        (
            Self {
                groups,
                rotor: AtomicUsize::new(0),
                load: None,
                parkers: None,
            },
            receivers,
        )
    }

    /// [`Self::build`] plus per-group outstanding counts, so
    /// [`Self::send_routed`] can route to the least-loaded group. Each worker
    /// gets its receiver and a [`LoadTicket`] for its group.
    ///
    /// Why: with unbounded groups the rotor never skips a busy group, so an
    /// item can queue behind 8 busy workers while another group's workers sit
    /// parked. Four M/G/8 queues fed round-robin wait far longer than one
    /// M/G/32 at the same utilisation; joining the shortest queue gets back to
    /// the pooled wait without putting more receivers on one channel.
    pub fn build_load_aware(
        workers: usize,
        total_capacity: Option<usize>,
    ) -> (Self, Vec<(Receiver<T>, LoadTicket)>) {
        let (mut queue, receivers) = Self::build(workers, total_capacity);
        let load: Arc<[GroupCount]> = (0..queue.groups.len())
            .map(|_| GroupCount::default())
            .collect();
        let parkers: Arc<[GroupParker]> = (0..queue.groups.len())
            .map(|_| GroupParker::default())
            .collect();
        let sizes = group_sizes(workers);
        let tickets = sizes
            .iter()
            .enumerate()
            .flat_map(|(group, &size)| std::iter::repeat_n(group, size))
            .map(|group| LoadTicket {
                load: load.clone(),
                parkers: parkers.clone(),
                group,
            });
        let paired = receivers.into_iter().zip(tickets).collect();
        queue.load = Some(load);
        queue.parkers = Some(parkers);
        (queue, paired)
    }

    /// Routes one item: to the group with the fewest outstanding items when
    /// `least_loaded` and the queue is load-aware (ties go to the rotor's
    /// pick, so an idle pool still spreads), else exactly [`Self::send`].
    /// A load-aware queue counts every item either way, so the policy can be
    /// flipped at runtime without skewing the counts. Returns whether the
    /// least-loaded pick differed from the rotor's.
    pub fn send_routed(&self, item: T, least_loaded: bool) -> Result<bool, SendError<T>> {
        self.send_routed_in(item, least_loaded, self.groups.len())
            .map(|(_, redirected)| redirected)
    }

    /// [`Self::send_routed`] over the first `active` groups only (clamped to
    /// `1..=groups`), returning `(group, redirected)`. The groups past `active`
    /// get nothing, so their workers stay parked: a pool can be spawned wider
    /// than it serves and widened at runtime without touching a channel.
    pub fn send_routed_in(
        &self,
        item: T,
        least_loaded: bool,
        active: usize,
    ) -> Result<(usize, bool), SendError<T>> {
        let Some(load) = self.load.as_ref() else {
            return self.send(item).map(|()| (0, false));
        };
        let groups = active.clamp(1, self.groups.len());
        let start = self.rotor.fetch_add(1, Ordering::Relaxed) % groups;
        let mut pick = start;
        if least_loaded {
            let mut best = load[start].0.load(Ordering::Relaxed);
            for offset in 1..groups {
                let group = (start + offset) % groups;
                let n = load[group].0.load(Ordering::Relaxed);
                if n < best {
                    best = n;
                    pick = group;
                }
            }
        }
        let mut item = item;
        for offset in 0..groups {
            let group = (pick + offset) % groups;
            load[group].0.fetch_add(1, Ordering::Relaxed);
            match self.groups[group].try_send(item) {
                Ok(()) => {
                    self.wake_group(group);
                    return Ok((group, pick != start));
                }
                Err(TrySendError::Full(returned)) => item = returned,
                Err(TrySendError::Disconnected(returned)) => {
                    load[group].0.fetch_sub(1, Ordering::Relaxed);
                    return Err(SendError(returned));
                }
            }
            load[group].0.fetch_sub(1, Ordering::Relaxed);
        }
        load[pick].0.fetch_add(1, Ordering::Relaxed);
        self.groups[pick]
            .send(item)
            .map(|()| {
                self.wake_group(pick);
                (pick, pick != start)
            })
            .inspect_err(|_| {
                load[pick].0.fetch_sub(1, Ordering::Relaxed);
            })
    }

    /// A cascade-parked worker of `group` may be asleep on an item just sent.
    fn wake_group(&self, group: usize) {
        if let Some(parkers) = self.parkers.as_ref() {
            parkers[group].on_enqueue();
        }
    }

    /// Outstanding items per group (load-aware queues; empty otherwise).
    pub fn group_loads(&self) -> Vec<usize> {
        self.load
            .as_ref()
            .map(|load| load.iter().map(|c| c.0.load(Ordering::Relaxed)).collect())
            .unwrap_or_default()
    }

    /// Number of underlying channels. Worth logging next to the pool size so a
    /// perf arm can prove the grouping is actually active.
    pub fn groups(&self) -> usize {
        self.groups.len()
    }

    /// Routes one item.
    ///
    /// A full group is a group whose workers are all busy AND whose queue is
    /// backed up, so rotate past it rather than queue behind it; only when
    /// every group is full do we block, which is the backpressure a single
    /// shared channel also applied. Unbounded queues never report full, so
    /// there this is exactly the rotor.
    pub fn send(&self, item: T) -> Result<(), SendError<T>> {
        let groups = self.groups.len();
        let start = self.rotor.fetch_add(1, Ordering::Relaxed) % groups;
        let mut item = item;
        for offset in 0..groups {
            match self.groups[(start + offset) % groups].try_send(item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(returned)) => item = returned,
                Err(TrySendError::Disconnected(returned)) => return Err(SendError(returned)),
            }
        }
        self.groups[start].send(item)
    }

    /// Non-blocking route. Reports `Full` only when EVERY group is full.
    pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
        let groups = self.groups.len();
        let start = self.rotor.fetch_add(1, Ordering::Relaxed) % groups;
        let mut item = item;
        for offset in 0..groups {
            match self.groups[(start + offset) % groups].try_send(item) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(returned)) => item = returned,
                Err(TrySendError::Disconnected(returned)) => {
                    return Err(TrySendError::Disconnected(returned))
                }
            }
        }
        Err(TrySendError::Full(item))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bound is the whole point: no channel may ever have more than
    /// `MAX_RECEIVERS_PER_CHANNEL` receivers, because that count is what
    /// crossbeam's wake path is linear in. Every worker must still get a home,
    /// and the remainder must spread rather than leave one group nearly empty.
    #[test]
    fn groups_bound_receivers_and_lose_no_worker() {
        for workers in [1usize, 4, 7, 8, 9, 32, 64, 128, 256, 1000] {
            let sizes = group_sizes(workers);
            assert_eq!(
                sizes.iter().sum::<usize>(),
                workers,
                "every worker needs a home ({workers})"
            );
            assert!(
                sizes.iter().all(|size| *size <= MAX_RECEIVERS_PER_CHANNEL),
                "group over the receiver bound for {workers}: {sizes:?}"
            );
            assert!(sizes.iter().all(|size| *size >= 1), "empty group {sizes:?}");
            let spread = sizes.iter().max().unwrap() - sizes.iter().min().unwrap();
            assert!(
                spread <= 1,
                "remainder should spread, not pile up: {sizes:?}"
            );
        }
        assert_eq!(group_sizes(0), vec![1], "a zero-sized pool must not panic");
    }

    /// `build` must hand back exactly one receiver per worker, in group order,
    /// so `receivers[i]` is worker `i`'s and no worker is left without one.
    #[test]
    fn build_returns_one_receiver_per_worker() {
        for workers in [1usize, 8, 9, 20] {
            let (queue, receivers) = WorkerQueue::<u32>::build(workers, None);
            assert_eq!(receivers.len(), workers);
            assert_eq!(queue.groups(), group_sizes(workers).len());
        }
    }

    /// Routing is per ITEM, not per producer: one producer's traffic must
    /// spread over every group, or the shared pool degenerates into the static
    /// partition it exists to replace.
    #[test]
    fn one_producer_spreads_over_every_group() {
        let workers = 24; // 3 groups of 8
        let (queue, receivers) = WorkerQueue::<u32>::build(workers, None);
        assert_eq!(queue.groups(), 3);
        for item in 0..9u32 {
            queue.send(item).unwrap();
        }
        // receivers[0], [8], [16] are the three distinct groups.
        for (group, receiver_idx) in [0usize, 8, 16].into_iter().enumerate() {
            let got: Vec<u32> = receivers[receiver_idx].try_iter().collect();
            assert_eq!(
                got.len(),
                3,
                "group {group} should have taken every third item, got {got:?}"
            );
        }
    }

    /// Total capacity must survive the split, so converting a single-channel
    /// pool moves the wake cost without moving the backpressure point.
    #[test]
    fn total_capacity_survives_the_split() {
        let (queue, receivers) = WorkerQueue::<u32>::build(16, Some(32));
        assert_eq!(queue.groups(), 2);
        for item in 0..32u32 {
            queue.try_send(item).expect("32 slots were requested");
        }
        assert!(
            queue.try_send(999).is_err(),
            "past the requested total capacity it must report full"
        );
        drop(receivers);
    }

    /// Least-loaded routing skips a group whose workers have not finished,
    /// and every worker's ticket points at its own group.
    #[test]
    fn least_loaded_routes_around_a_busy_group() {
        let (queue, workers) = WorkerQueue::<u32>::build_load_aware(16, None);
        assert_eq!(queue.groups(), 2);
        assert!(workers[..8].iter().all(|(_, t)| t.group == 0));
        assert!(workers[8..].iter().all(|(_, t)| t.group == 1));
        // Group 0 takes 3 items nobody finishes; group 1 drains as it goes.
        for item in 0..6u32 {
            queue.send_routed(item, false).unwrap();
        }
        assert_eq!(queue.group_loads(), vec![3, 3]);
        for _ in workers[8].0.try_iter() {
            workers[8].1.done();
        }
        assert_eq!(queue.group_loads(), vec![3, 0]);
        // Every new item goes to the idle group, whatever the rotor says.
        for item in 0..4u32 {
            queue.send_routed(item, true).unwrap();
        }
        assert_eq!(queue.group_loads(), vec![3, 4]);
        assert_eq!(workers[8].0.try_iter().count(), 4);
        assert_eq!(workers[0].0.try_iter().count(), 3);
    }

    /// Routing within `active` groups never touches the rest, and widening
    /// `active` at runtime lets the next items reach them.
    #[test]
    fn active_groups_bound_the_routing_and_can_widen() {
        let (queue, workers) = WorkerQueue::<u32>::build_load_aware(32, None);
        assert_eq!(queue.groups(), 4);
        for item in 0..40u32 {
            let (group, _) = queue.send_routed_in(item, true, 2).unwrap();
            assert!(group < 2, "item {item} routed to inactive group {group}");
        }
        assert_eq!(queue.group_loads()[2..], [0, 0]);
        assert_eq!(workers[16].0.try_iter().count() + workers[24].0.try_iter().count(), 0);
        // Widened: least-loaded now prefers the idle groups 2 and 3.
        let (group, _) = queue.send_routed_in(99, true, 4).unwrap();
        assert!(group >= 2, "widening must open the idle groups, got {group}");
        // An `active` past the pool is clamped, never out of bounds.
        assert!(queue.send_routed_in(100, false, 99).unwrap().0 < 4);
        assert!(queue.send_routed_in(101, false, 0).unwrap().0 < 4);
    }

    fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !cond() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Cascade receivers park between bursts and still get every item, and
    /// leave once the queue (all its senders) is gone.
    #[test]
    fn cascade_delivers_every_item_and_exits_on_disconnect() {
        use std::sync::atomic::AtomicUsize;
        let (queue, workers) = WorkerQueue::<u32>::build_load_aware(16, None);
        let got = Arc::new(AtomicUsize::new(0));
        let handles: Vec<_> = workers
            .into_iter()
            .map(|(rx, ticket)| {
                let got = got.clone();
                std::thread::spawn(move || {
                    while ticket.recv_cascade(&rx).is_ok() {
                        got.fetch_add(1, Ordering::Relaxed);
                        ticket.done();
                    }
                })
            })
            .collect();
        let parkers = queue.parkers.clone().unwrap();
        for burst in 0..200u32 {
            for item in 0..100u32 {
                queue.send_routed(burst * 100 + item, true).unwrap();
            }
            if burst % 20 == 0 {
                // Let the whole pool fall asleep, so the next burst lands on
                // parked workers only.
                wait_until("the pool to park", || {
                    parkers.iter().map(|p| p.sleepers_hint.load(Ordering::Relaxed)).sum::<usize>()
                        == 16
                });
            }
        }
        wait_until("every item", || got.load(Ordering::Relaxed) == 20_000);
        drop(queue);
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(got.load(Ordering::Relaxed), 20_000);
    }

    /// A burst onto a fully parked group must fan out: 8 slow items start in
    /// parallel, not one after another behind the single worker the sender
    /// woke.
    #[test]
    fn cascade_fans_a_burst_out_over_parked_workers() {
        let (queue, workers) = WorkerQueue::<std::time::Instant>::build_load_aware(8, None);
        let (start_tx, start_rx) = crossbeam_channel::unbounded();
        let handles: Vec<_> = workers
            .into_iter()
            .map(|(rx, ticket)| {
                let start_tx = start_tx.clone();
                std::thread::spawn(move || {
                    while let Ok(sent) = ticket.recv_cascade(&rx) {
                        start_tx.send(sent.elapsed()).unwrap();
                        std::thread::sleep(std::time::Duration::from_millis(50));
                        ticket.done();
                    }
                })
            })
            .collect();
        drop(start_tx);
        let parker = &queue.parkers.as_ref().unwrap()[0];
        wait_until("all 8 to park", || parker.sleepers_hint.load(Ordering::Relaxed) == 8);
        for _ in 0..8 {
            queue.send_routed(std::time::Instant::now(), false).unwrap();
        }
        let started: Vec<_> = (0..8).map(|_| start_rx.recv().unwrap()).collect();
        let slowest = started.iter().max().unwrap();
        assert!(
            *slowest < std::time::Duration::from_millis(40),
            "the 8th item started {slowest:?} after it was sent — the burst was serialised"
        );
        drop(queue);
        for handle in handles {
            handle.join().unwrap();
        }
    }

    /// Workers blocked inside the channel and cascade-parked workers can share
    /// one group (the runtime switch flips per receive): nothing is lost.
    #[test]
    fn cascade_mixes_with_channel_receivers() {
        use std::sync::atomic::AtomicUsize;
        let (queue, workers) = WorkerQueue::<u32>::build_load_aware(8, None);
        let got = Arc::new(AtomicUsize::new(0));
        let handles: Vec<_> = workers
            .into_iter()
            .enumerate()
            .map(|(i, (rx, ticket))| {
                let got = got.clone();
                std::thread::spawn(move || loop {
                    let item = if i % 2 == 0 {
                        ticket.recv_cascade(&rx)
                    } else {
                        rx.recv()
                    };
                    if item.is_err() {
                        break;
                    }
                    got.fetch_add(1, Ordering::Relaxed);
                    ticket.done();
                })
            })
            .collect();
        for item in 0..5_000u32 {
            queue.send_routed(item, true).unwrap();
            if item % 500 == 0 {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        wait_until("every item", || got.load(Ordering::Relaxed) == 5_000);
        drop(queue);
        for handle in handles {
            handle.join().unwrap();
        }
    }

    /// Plain queues route exactly as before and report no loads.
    #[test]
    fn send_routed_on_a_plain_queue_is_the_rotor() {
        let (queue, receivers) = WorkerQueue::<u32>::build(16, None);
        for item in 0..4u32 {
            assert!(!queue.send_routed(item, true).unwrap());
        }
        assert!(queue.group_loads().is_empty());
        assert_eq!(receivers[0].try_iter().count(), 2);
        assert_eq!(receivers[8].try_iter().count(), 2);
    }

    /// A dead pool must hand the item back rather than swallow it — callers
    /// use it to fail the request with ESHUTDOWN.
    #[test]
    fn disconnected_queue_returns_the_item() {
        let (queue, receivers) = WorkerQueue::<u32>::build(4, None);
        drop(receivers);
        match queue.send(7) {
            Err(SendError(returned)) => assert_eq!(returned, 7),
            Ok(()) => panic!("a disconnected queue must not accept work"),
        }
    }
}
