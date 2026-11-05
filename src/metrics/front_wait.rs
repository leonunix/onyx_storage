//! Where a write waits on the front end, in the shape the pure-write wall
//! needed (2026-11-04: ~8.7 ms per write at QD256, nothing saturated):
//!
//! - **ring park clock**: wall time during which at least 1 / 8 / 16 / 32
//!   appenders were parked on a full LV2 ring at once. The io workers are the
//!   server pool (32 by default) and a parked one holds its request, so
//!   `>= 32` is the time the whole pool stood still — the stall share that the
//!   per-append `backpressure_wait` average hides.
//! - **io-worker queue wait split**: a write's ublk queue wait, by whether the
//!   worker that took it was already idle when the write was queued (so the
//!   wait is only its wake + run-queue latency) or still busy with an earlier
//!   one (FIFO behind work, including a park on the ring).
//! - **durable dispatch split** (diagnostic builds): `watermark_dispatch` cut
//!   at the moment the durability dispatcher woke: advance → wake, and wake →
//!   completion handed to the queue thread.
//!
//! The park clock updates under a mutex on park entry / exit only (a few per
//! second in steady state); the queue-wait split is two relaxed atomics per
//! write.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::Mutex;

const PARK_THRESHOLDS: [usize; 4] = [1, 8, 16, 32];

#[derive(Default)]
struct ParkClock {
    parked: usize,
    since: Option<Instant>,
    ge_ns: [u64; PARK_THRESHOLDS.len()],
    entries: u64,
}

impl ParkClock {
    fn settle(&mut self, now: Instant) {
        if let Some(since) = self.since {
            let ns = now.saturating_duration_since(since).as_nanos() as u64;
            for (i, threshold) in PARK_THRESHOLDS.iter().enumerate() {
                if self.parked >= *threshold {
                    self.ge_ns[i] = self.ge_ns[i].saturating_add(ns);
                }
            }
        }
        self.since = Some(now);
    }
}

#[derive(Default)]
pub struct FrontWaitStats {
    park: Mutex<ParkClock>,
    qwait_idle_n: AtomicU64,
    qwait_idle_ns: AtomicU64,
    qwait_busy_n: AtomicU64,
    qwait_busy_ns: AtomicU64,
    dispatch_n: AtomicU64,
    dispatch_wake_ns: AtomicU64,
    dispatch_service_ns: AtomicU64,
}

impl std::fmt::Debug for FrontWaitStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrontWaitStats").finish_non_exhaustive()
    }
}

impl FrontWaitStats {
    /// An appender starts waiting for ring space.
    pub fn park_enter(&self) {
        let mut clock = self.park.lock();
        clock.settle(Instant::now());
        clock.parked += 1;
        clock.entries += 1;
    }

    /// The matching appender stopped waiting (space found, timeout, cancel).
    pub fn park_exit(&self) {
        let mut clock = self.park.lock();
        clock.settle(Instant::now());
        clock.parked = clock.parked.saturating_sub(1);
    }

    pub fn record_write_queue_wait(&self, worker_was_idle: bool, ns: u64) {
        let (n, total) = if worker_was_idle {
            (&self.qwait_idle_n, &self.qwait_idle_ns)
        } else {
            (&self.qwait_busy_n, &self.qwait_busy_ns)
        };
        n.fetch_add(1, Ordering::Relaxed);
        total.fetch_add(ns, Ordering::Relaxed);
    }

    pub fn record_durable_dispatch(&self, wake_ns: u64, service_ns: u64) {
        self.dispatch_n.fetch_add(1, Ordering::Relaxed);
        self.dispatch_wake_ns.fetch_add(wake_ns, Ordering::Relaxed);
        self.dispatch_service_ns
            .fetch_add(service_ns, Ordering::Relaxed);
    }

    /// `[ge1_ns, ge8_ns, ge16_ns, ge32_ns, park_entries, parked_now,
    ///   qwait_idle_n, qwait_idle_ns, qwait_busy_n, qwait_busy_ns,
    ///   dispatch_n, dispatch_wake_ns, dispatch_service_ns]`. The open park
    /// interval is counted up to now, so two snapshots difference cleanly.
    pub fn snapshot(&self) -> Vec<u64> {
        let (ge, entries, parked) = {
            let mut clock = self.park.lock();
            clock.settle(Instant::now());
            (clock.ge_ns, clock.entries, clock.parked as u64)
        };
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut out = ge.to_vec();
        out.extend([
            entries,
            parked,
            load(&self.qwait_idle_n),
            load(&self.qwait_idle_ns),
            load(&self.qwait_busy_n),
            load(&self.qwait_busy_ns),
            load(&self.dispatch_n),
            load(&self.dispatch_wake_ns),
            load(&self.dispatch_service_ns),
        ]);
        out
    }

    pub fn render(v: &[u64]) -> String {
        if v.len() < 13 {
            return String::new();
        }
        format!(
            "ring_park_ge1_ns={} ring_park_ge8_ns={} ring_park_ge16_ns={} ring_park_ge32_ns={} \
             ring_park_entries={} ring_parked_now={} qwait_idle_n={} qwait_idle_ns={} \
             qwait_busy_n={} qwait_busy_ns={} dispatch_n={} dispatch_wake_ns={} \
             dispatch_service_ns={}",
            v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7], v[8], v[9], v[10], v[11], v[12]
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn park_clock_integrates_time_at_each_depth() {
        let stats = FrontWaitStats::default();
        stats.park_enter();
        stats.park_enter();
        std::thread::sleep(std::time::Duration::from_millis(20));
        stats.park_exit();
        stats.park_exit();
        let v = stats.snapshot();
        assert!(v[0] >= 20_000_000, "ge1 {}", v[0]);
        assert_eq!(v[1], 0, "never 8 parked");
        assert_eq!(v[4], 2);
        assert_eq!(v[5], 0);
        stats.record_write_queue_wait(true, 100);
        stats.record_write_queue_wait(false, 5_000);
        stats.record_durable_dispatch(30, 7);
        let v = stats.snapshot();
        assert_eq!(&v[6..13], &[1, 100, 1, 5_000, 1, 30, 7]);
        assert!(FrontWaitStats::render(&v).contains("qwait_busy_ns=5000"));
    }
}
