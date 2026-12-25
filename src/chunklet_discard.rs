//! Tells the disks of a chunklet pool what is not in use.
//!
//! A flash disk that is not told moves everything around that was ever written to it, to
//! make room for what comes next. The ten disks of nvme-box, which had been full once, wrote
//! 2.1 times as much to flash as the engine wrote to them (2026-12-25). There are two kinds
//! of unused space:
//!
//! - Chunklets that no LD has (`Pool::discard_unused`): all of them after the start, and what
//!   a rebuild, a rebalance or a dropped LD frees later.
//! - Free space inside of LV3, which only the allocator knows. Whole stripes of it are taken
//!   out of the allocator while the disks are told, so nobody can write to them. As with a
//!   write to them, there must be no way back to what they were: the allocator has a block
//!   only after that ([`crate::space::pba_lifecycle`]).
//!
//! A disk gets through 9000 discards per second, whatever their length, and is as fast as ever
//! with everything else meanwhile. So long runs come first, and those below 96 KiB (16 KiB
//! per disk) are left alone.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use onyx_chunklet::Pool;

use crate::io::engine::IoEngine;
use crate::metrics::EngineMetrics;
use crate::space::allocator::{SpaceAllocator, UntoldWalk};

/// Between two looks for what was freed.
const INTERVAL: Duration = Duration::from_secs(10);
const STOP_CHECK_TICK: Duration = Duration::from_millis(500);
/// Free runs that are out of the allocator at the same time. It takes the disks 10 ms.
const RUNS_AT_ONCE: usize = 64;
/// Shortest runs of the first walks over the free space, in blocks.
const FIRST_WALKS: [u64; 3] = [384, 96, 1];

/// Free space inside of LV3.
pub struct FreeSpace {
    pub allocator: Arc<SpaceAllocator>,
    pub io: Arc<IoEngine>,
    pub metrics: Arc<EngineMetrics>,
}

pub struct ChunkletDiscard {
    running: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
}

impl ChunkletDiscard {
    pub fn start(pool: Arc<Pool>, free_space: Option<FreeSpace>) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let spawn = |name: &str, work: Box<dyn FnOnce(&AtomicBool) + Send>| {
            let running = running.clone();
            thread::Builder::new()
                .name(name.into())
                .spawn(move || work(&running))
                .expect("failed to spawn a discard thread")
        };
        let chunklets = Box::new(move |on: &AtomicBool| discard_chunklets(&pool, on));
        let mut handles = vec![spawn("ck-discard", chunklets)];
        if let Some(space) = free_space {
            handles.push(spawn("lv3-discard", Box::new(move |on| space.discard(on))));
        }
        Self { running, handles }
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for ChunkletDiscard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn wait(running: &AtomicBool) {
    let started = Instant::now();
    while running.load(Ordering::Relaxed) && started.elapsed() < INTERVAL {
        thread::sleep(STOP_CHECK_TICK);
    }
}

fn discard_chunklets(pool: &Pool, running: &AtomicBool) {
    let go_on = || running.load(Ordering::Relaxed);
    while go_on() {
        let gib = pool.discard_unused(go_on) >> 30;
        if gib > 0 {
            tracing::info!(gib, "told the disks of chunklets that are not in use");
        }
        wait(running);
    }
}

impl FreeSpace {
    fn discard(&self, running: &AtomicBool) {
        let mut first_walks = FIRST_WALKS.iter();
        let mut can = true;
        while running.load(Ordering::Relaxed) {
            let walk = match first_walks.next() {
                Some(least) => UntoldWalk::new(*least, false),
                None => UntoldWalk::new(FIRST_WALKS[2], true),
            };
            let started = Instant::now();
            let blocks = self.walk(walk, running);
            if blocks.is_none() && can {
                tracing::info!(
                    "the disks are not told of free space in LV3 for now: a rebuild runs, a disk \
                     is missing, or one does not read as zeros after a discard"
                );
            }
            can = blocks.is_some();
            if !can || first_walks.len() == 0 {
                wait(running);
            }
            match blocks {
                Some(0) => {}
                Some(blocks) => {
                    let (mib, secs) = (blocks / 256, started.elapsed().as_secs());
                    tracing::info!(mib, secs, "told the disks of free space in LV3");
                }
                // All of it again: a region that was looked at counts as told.
                None => first_walks = FIRST_WALKS.iter(),
            }
        }
    }

    /// Returns how many blocks the disks were told of, `None` if they cannot be now: a
    /// rebuild runs, a disk is missing, or it does not do this.
    fn walk(&self, mut walk: UntoldWalk, running: &AtomicBool) -> Option<u64> {
        let mut told = 0;
        while !walk.is_over() && running.load(Ordering::Relaxed) {
            let runs = self.allocator.take_untold(&mut walk, RUNS_AT_ONCE);
            if runs.is_empty() {
                continue;
            }
            let done = self.io.discard(&runs);
            self.allocator.give_back_told(&runs, matches!(done, Ok(true)));
            if let Err(e) = &done {
                tracing::warn!("the disks could not be told of free space in LV3: {e}");
            }
            if !matches!(done, Ok(true)) {
                return None;
            }
            let blocks = runs.iter().map(|run| u64::from(run.count)).sum::<u64>();
            told += blocks;
            self.metrics.free_space_discards.fetch_add(runs.len() as u64, Ordering::Relaxed);
            self.metrics.free_space_discarded_blocks.fetch_add(blocks, Ordering::Relaxed);
        }
        Some(told)
    }
}
