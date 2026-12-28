//! Background threads that work in cycles: between two of them they sleep, and a stop
//! does not have to wait for that.

use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Until `time` is over or [`stop`] is called.
pub(crate) fn sleep(running: &AtomicBool, time: Duration) {
    let start = Instant::now();
    while running.load(Ordering::Relaxed) {
        // Anything may unpark a thread.
        let left = time.saturating_sub(start.elapsed());
        if left.is_zero() {
            return;
        }
        thread::park_timeout(left);
    }
}

/// `threads` look at `running` between two pieces of their work.
pub(crate) fn stop(running: &AtomicBool, threads: impl IntoIterator<Item = JoinHandle<()>>) {
    running.store(false, Ordering::Relaxed);
    let threads: Vec<_> = threads.into_iter().collect();
    for thread in &threads {
        thread.thread().unpark();
    }
    for thread in threads {
        let _ = thread.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn stop_ends_the_sleep() {
        let running = Arc::new(AtomicBool::new(true));
        let threads = (0..3).map(|_| {
            let running = running.clone();
            thread::spawn(move || {
                while running.load(Ordering::Relaxed) {
                    sleep(&running, Duration::from_secs(3600));
                }
            })
        });
        let threads: Vec<_> = threads.collect();
        stop(&running, threads);
    }

    #[test]
    fn a_wakeup_by_others_does_not_end_the_sleep() {
        let running = AtomicBool::new(true);
        let time = Duration::from_millis(50);
        let start = Instant::now();
        thread::current().unpark();
        sleep(&running, time);
        assert!(start.elapsed() >= time);
    }
}
