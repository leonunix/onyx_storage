//! Channel receives that park first instead of spinning.
//!
//! crossbeam's `Receiver::recv` / `recv_timeout` run a `Backoff` on an empty
//! channel before they register and park: 127 PAUSE (~6 µs) plus four
//! `sched_yield`, and the deadline is only checked after that, so even a short
//! timeout pays all of it. On a box with more runnable threads than cores a
//! yielding waiter takes CPU from runnable work; CPU ledger #2 (2026-10-01)
//! counted 1.17 M `sched_yield`/s, ~257k/s of it from the LV2 sync threads
//! alone (memory `cpu_ledger_2_channel_spin_yield`).
//!
//! crossbeam's select path (`run_select`) tries each operation once and then
//! registers and parks, with no backoff, so a one-operation `Select` is a
//! park-first receive. Senders are untouched: a send wakes a registered
//! selector the same way it wakes a registered `recv`.
//!
//! ⛔ It must be the `Select` builder, NOT the `select!` / `select_biased!`
//! macro: the macro rewrites a lone `recv(rx)` arm into `rx.recv()` and a lone
//! `recv(rx)` + `default(t)` into `rx.recv_timeout(t)` (crossbeam-channel
//! 0.5.15 `select_macro.rs:548/562`), i.e. straight back into the backoff. The
//! first box A/B of this module ran on the macro and its per-thread yield
//! self-proof showed the two arms were one arm.
//!
//! The trade is wake latency: a message that would have landed inside the spin
//! now costs a futex wake and a reschedule. Whether the CPU given back pays for
//! that is a measurement, so the switch is runtime-flippable (IPC
//! `lv2-park-first on|off`) and both arms alternate inside one process.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crossbeam_channel::{Receiver, RecvError, RecvTimeoutError, Select};

/// Park-first receives for the LV2 commit-log sync threads (prepare, write
/// lanes, durability coordinator). Off = crossbeam's own spin+yield receive.
///
/// Default on. nvme-box 2026-10-02, QD256 randrw 70/30, 6 interleaved 120 s
/// segments in one process: persistent-slot sched_yield 248-268k/s -> ~900/s
/// in every pair, mean write latency per pair 2683/2853, 2810/2797,
/// 2563/2616 us (on/off) — no wake-latency cost. Engine CPU 29.96 vs 29.95 and
/// MiB/s unchanged: the yields were cheap, so this is hygiene, not a speedup.
static LV2_PARK_FIRST: AtomicBool = AtomicBool::new(true);

pub fn lv2_park_first_enabled() -> bool {
    LV2_PARK_FIRST.load(Ordering::Relaxed)
}

pub fn set_lv2_park_first_enabled(enabled: bool) {
    LV2_PARK_FIRST.store(enabled, Ordering::Relaxed);
}

/// Park-first receives on the foreground IO path: a ublk io worker waiting
/// for its next request, and `ZoneManager` waiting for a read-pool reply.
/// ~255k sched_yield/s came from ublk-io-worker in CPU ledger #2.
///
/// Default OFF, measured. nvme-box 2026-10-02, QD256 randrw 70/30, 6
/// interleaved 120 s segments in one process: ublk-io-worker sched_yield
/// 251-281k/s -> 3-4k/s, but engine CPU 30.01 vs 29.95 and MiB/s -0.7 %, and
/// mean READ latency was higher with it on in all three pairs (2375/2359,
/// 2473/2257, 2086/2001 us on/off). Read replies often land inside the spin, so
/// parking at once adds a wake to the foreground path. Re-measure on direct-io
/// before flipping.
static IO_PARK_FIRST: AtomicBool = AtomicBool::new(false);

pub fn io_park_first_enabled() -> bool {
    IO_PARK_FIRST.load(Ordering::Relaxed)
}

pub fn set_io_park_first_enabled(enabled: bool) {
    IO_PARK_FIRST.store(enabled, Ordering::Relaxed);
}

/// Blocking receive with no spin or yield before parking.
pub fn recv_park<T>(rx: &Receiver<T>) -> Result<T, RecvError> {
    let mut sel = Select::new_biased();
    sel.recv(rx);
    sel.select().recv(rx)
}

/// Timed receive with no spin or yield before parking. A zero timeout is a
/// plain `try_recv`.
pub fn recv_timeout_park<T>(rx: &Receiver<T>, timeout: Duration) -> Result<T, RecvTimeoutError> {
    let mut sel = Select::new_biased();
    sel.recv(rx);
    match sel.select_timeout(timeout) {
        Ok(oper) => oper.recv(rx).map_err(|_| RecvTimeoutError::Disconnected),
        Err(_) => Err(RecvTimeoutError::Timeout),
    }
}

/// `recv` for an LV2 sync thread: park-first when the switch is on.
pub fn lv2_recv<T>(rx: &Receiver<T>) -> Result<T, RecvError> {
    if lv2_park_first_enabled() {
        recv_park(rx)
    } else {
        rx.recv()
    }
}

/// `recv_timeout` for an LV2 sync thread: park-first when the switch is on.
pub fn lv2_recv_timeout<T>(rx: &Receiver<T>, timeout: Duration) -> Result<T, RecvTimeoutError> {
    if lv2_park_first_enabled() {
        recv_timeout_park(rx, timeout)
    } else {
        rx.recv_timeout(timeout)
    }
}

/// `recv` on the foreground IO path: park-first when the switch is on.
pub fn io_recv<T>(rx: &Receiver<T>) -> Result<T, RecvError> {
    if io_park_first_enabled() {
        recv_park(rx)
    } else {
        rx.recv()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel::{bounded, unbounded};
    use std::thread;
    use std::time::Instant;

    #[test]
    fn park_recv_returns_queued_and_sent_messages() {
        let (tx, rx) = bounded(4);
        tx.send(1).unwrap();
        assert_eq!(recv_park(&rx), Ok(1));
        let sender = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            tx.send(2).unwrap();
        });
        assert_eq!(recv_park(&rx), Ok(2));
        sender.join().unwrap();
        assert_eq!(recv_park(&rx), Err(RecvError), "all senders dropped");
    }

    #[test]
    fn park_recv_timeout_times_out_receives_and_disconnects() {
        let (tx, rx) = unbounded::<u32>();
        let started = Instant::now();
        assert_eq!(
            recv_timeout_park(&rx, Duration::from_millis(20)),
            Err(RecvTimeoutError::Timeout)
        );
        assert!(started.elapsed() >= Duration::from_millis(20));
        assert_eq!(
            recv_timeout_park(&rx, Duration::ZERO),
            Err(RecvTimeoutError::Timeout)
        );
        tx.send(7).unwrap();
        assert_eq!(recv_timeout_park(&rx, Duration::ZERO), Ok(7));
        let sender = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            tx.send(8).unwrap();
        });
        assert_eq!(recv_timeout_park(&rx, Duration::from_secs(5)), Ok(8));
        sender.join().unwrap();
        assert_eq!(
            recv_timeout_park(&rx, Duration::from_secs(5)),
            Err(RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn lv2_wrappers_follow_the_switch() {
        let (tx, rx) = unbounded();
        for on in [true, false] {
            set_lv2_park_first_enabled(on);
            assert_eq!(lv2_park_first_enabled(), on);
            tx.send(on).unwrap();
            assert_eq!(lv2_recv(&rx), Ok(on));
            tx.send(on).unwrap();
            assert_eq!(lv2_recv_timeout(&rx, Duration::from_millis(1)), Ok(on));
        }
        set_lv2_park_first_enabled(true);
    }

    #[test]
    fn io_wrapper_follows_the_switch() {
        let (tx, rx) = bounded(1);
        for on in [true, false] {
            set_io_park_first_enabled(on);
            assert_eq!(io_park_first_enabled(), on);
            tx.send(on).unwrap();
            assert_eq!(io_recv(&rx), Ok(on));
        }
    }
}
