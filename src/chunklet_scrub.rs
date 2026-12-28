//! Scrubs: finding out that a disk does not give back what was written, while the rest of the
//! stripe is still there to repair it from. Also in data that nobody reads for years.
//!
//! chunklet compares the strips of each stripe (`onyx_chunklet::Pool::scrub_sets`). Where they do
//! not fit it cannot tell which one is to blame, and leaves them alone. For LV3 the mappings can,
//! they have a checksum of every unit. So everything that a volume or a snapshot has in these
//! stripes is read. A unit that is wrong is computed from the parity ([`crate::io::repair`]), and
//! when all of them are right the parity is made to fit.
//!
//! The same goes for the stripes in which a read found something damaged. It repairs what its
//! checksum is of and no more; what is left to repair must not have to wait for the next lap,
//! or for the next disk to fail.
//!
//! Metadata is not looked at like this. It knows itself which of its copies is right, see
//! [`MetaStore::check_meta_pages`].
//!
//! LV3 is gone through all the time, once in `chunklet.scrub_lap_days`. Which part is due says
//! the clock, so nothing has to be kept over a restart: a part that a stop or a crash cut short
//! is done again. The same goes for the metadata. An operator can have an LD scrubbed at once, as
//! fast as it goes.

use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use onyx_chunklet::pool::ScrubReport;
use onyx_chunklet::types::{CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};
use onyx_chunklet::{LdDescriptor, LdId, Pool, RaidLevel};
use serde::Serialize;

use crate::background;
use crate::chunklet_ops;
use crate::error::{OnyxError, OnyxResult};
use crate::io::engine::IoEngine;
use crate::io::repair::is_unit_good;
use crate::io::superblock::repair_superblock;
use crate::meta::schema::BlockmapValue;
use crate::meta::store::MetaStore;
use crate::metrics::EngineMetrics;
use crate::space::allocator::SpaceAllocator;
use crate::space::extent::Extent;
use crate::types::{Lba, Pba, BLOCK_SIZE, RESERVED_BLOCKS};

const BLOCK: u64 = BLOCK_SIZE as u64;
/// Of all disks together. Next to nothing for them, and a small pool does not take days for
/// each part.
const LEAST_BYTES_PER_SEC: f64 = (64u64 << 20) as f64;
/// How much faster it goes after it had to wait.
const CATCH_UP: f64 = 4.0;
/// Asking the metadata what is in a stripe is one scan of all mappings, however many stripes.
/// So there is a pause after it, and a longer one after a longer scan.
const SETTLE_EVERY: Duration = Duration::from_secs(60);
const SETTLE_PAUSE: u32 = 10;
const SETTLE_AT: usize = 1 << 16;
const SCAN_THREADS: usize = 4;
/// Between two tries at sets that cannot be scrubbed now.
const RETRY_EVERY: Duration = Duration::from_secs(60);
const OVERDUE_AFTER: Duration = Duration::from_secs(24 * 3600);
/// What is left as it is around a unit that is lost, in each chunklet.
const PIECE: u64 = 64 << 10;
/// Most that the device takes at once in `settle_copies`.
const MOST_AT_ONCE: u64 = 1 << 20;
/// Pages of metadata for each step of the check, and the longest time between two steps.
const META_STEP: usize = 4096;
const META_PAUSE: Duration = Duration::from_secs(600);
/// Of the mismatches of one set. There are many when a disk goes bad.
const LOG_AT_MOST: usize = 10;

/// LV3, and what is known about its content.
pub struct Lv3 {
    pub pool: Arc<Pool>,
    pub ld_id: LdId,
    pub meta: Arc<MetaStore>,
    pub allocator: Arc<SpaceAllocator>,
    pub io: Arc<IoEngine>,
    pub metrics: Arc<EngineMetrics>,
}

/// For each 4 KiB of this range of an LD: where it is on the disks, and the rest of its stripe.
pub fn find_on_disks(
    pool: &Pool,
    ld_id: LdId,
    offset: u64,
    len: u64,
) -> OnyxResult<Vec<serde_json::Value>> {
    let place = |place: onyx_chunklet::pool::DiskPlace| {
        serde_json::json!({
            "disk": place.path,
            "offset": place.offset,
            "is_it": place.is_it,
            "is_parity": place.is_parity,
        })
    };
    let block = |at: u64| {
        let places = pool.places_on_disk(ld_id, at)?;
        let places: Vec<_> = places.into_iter().map(place).collect();
        Ok(serde_json::json!({ "offset": at, "places": places }))
    };
    (offset..offset + len).step_by(BLOCK as usize).map(block).collect()
}

/// Stripes of a set that do not fit, as a range of its chunklets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Doubt {
    set: usize,
    at: u64,
    len: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Settled {
    /// Blocks of parity, or of copies, that did not fit data that is right.
    blocks: u64,
    /// Units that are damaged for good.
    lost_units: u64,
    /// Stripes with something that does not read or that a disk did not take, or on a disk that
    /// is gone by now. The next scrub finds them again.
    skipped: u64,
}

/// Places of units.
#[derive(Default)]
struct NotRepaired {
    lost: Vec<(u64, u64)>,
    /// Their data is known, but a disk did not take it.
    wrong_on_disk: Vec<(u64, u64)>,
}

impl NotRepaired {
    /// `failed`: how many blocks are still wrong. `None` if the data is lost.
    fn note(&mut self, place: (u64, u64), failed: Option<usize>) {
        match failed {
            Some(0) => {}
            Some(_) => self.wrong_on_disk.push(place),
            None => self.lost.push(place),
        }
    }
}

fn undecided(report: &ScrubReport) -> impl Iterator<Item = Doubt> + '_ {
    let open = report.mismatches.iter().filter(|m| !m.repaired);
    open.map(|m| Doubt { set: m.set_idx, at: m.batch_offset, len: m.len })
}

impl Lv3 {
    fn desc(&self) -> OnyxResult<LdDescriptor> {
        let desc = self.pool.find_ld(self.ld_id);
        desc.ok_or_else(|| OnyxError::Config(format!("chunklet LD {} not found", self.ld_id)))
    }

    fn sets(&self) -> OnyxResult<usize> {
        let desc = self.desc()?;
        Ok(desc.members.len() / (desc.set_size as usize).max(1))
    }

    /// The stripes that reads have repaired something in.
    fn take_repaired(&self) -> Vec<Doubt> {
        let damaged = self.pool.take_damaged_stripes(self.ld_id).unwrap_or_default();
        damaged.into_iter().map(|(set, at)| Doubt { set, at, len: BLOCK }).collect()
    }

    /// Find out what is wrong in these stripes, and repair it. Gives up when it is to stop.
    fn settle(&self, doubts: &[Doubt], is_running: &(dyn Fn() -> bool + Sync)) -> OnyxResult<Settled> {
        let desc = self.desc()?;
        let mut settled = Settled::default();
        let mut used: Vec<(Doubt, Vec<(u64, u64)>)> = Vec::new();
        for doubt in doubts {
            let parts = desc.data_in(doubt.set, doubt.at, doubt.len)?;
            if parts.iter().all(|part| self.is_free(*part)) {
                // Whatever gets written to it from now on is right.
                self.make_fit(&desc, &parts, &mut settled)?;
                continue;
            }
            for at in (doubt.at..doubt.at + doubt.len).step_by(PIECE as usize) {
                let len = PIECE.min(doubt.at + doubt.len - at);
                used.push((Doubt { at, len, ..*doubt }, desc.data_in(doubt.set, at, len)?));
            }
        }
        if used.is_empty() {
            return Ok(settled);
        }
        let parts = used.iter().flat_map(|(_, parts)| parts);
        let mut left = self.repair_units(&desc, parts, is_running)?;
        if used.iter().flat_map(|(_, parts)| parts).any(|(at, _)| *at == 0) {
            let failed = repair_superblock(&**self.io.device())?.map(|(_, failed)| failed);
            left.note((0, BLOCK), failed);
        }
        settled.lost_units = left.lost.len() as u64;
        // What had no mapping any more in the scan must stay without one after a crash: once the
        // parity fits, damage in there cannot be repaired any more.
        self.meta.sync_durable()?;
        let has = |parts: &[(u64, u64)], units: &[(u64, u64)]| {
            let is_in = |(at, len): &(u64, u64)| {
                units.iter().any(|(start, n)| at < &(start + n) && start < &(at + len))
            };
            parts.iter().any(is_in)
        };
        for (doubt, parts) in &used {
            if has(parts, &left.lost) {
                tracing::error!(?doubt, "data in these stripes of LV3 is lost, they stay as they are");
            } else if has(parts, &left.wrong_on_disk) {
                // Only the rest of the stripe knows what is right. So it must not be made to fit
                // what the disk says.
                tracing::error!(?doubt, "a disk did not take what was repaired in these stripes");
                settled.skipped += 1;
            } else {
                self.make_fit(&desc, parts, &mut settled)?;
            }
        }
        Ok(settled)
    }

    /// The data in `parts` is right, or nobody needs it.
    fn make_fit(
        &self,
        desc: &LdDescriptor,
        parts: &[(u64, u64)],
        settled: &mut Settled,
    ) -> OnyxResult<()> {
        for (at, len) in parts {
            if desc.raid_level != RaidLevel::Mirror {
                let fit = self.pool.make_parity_fit(self.ld_id, *at, *len)?;
                settled.blocks += fit.blocks as u64;
                settled.skipped += fit.skipped as u64;
                continue;
            }
            // Of the units all copies are right by now.
            let end = at + len;
            for at in (*at..end).step_by(MOST_AT_ONCE as usize) {
                let len = MOST_AT_ONCE.min(end - at) as usize;
                let same = self.io.device().settle_copies(at, len, &mut |_| Some(0))?;
                settled.blocks += same.map_or(0, |same| same.rewritten as u64);
            }
        }
        Ok(())
    }

    /// See [`ChunkletScrub::find_block`].
    fn find_block(&self, volume: &str, lba: u64) -> OnyxResult<serde_json::Value> {
        let unit = self.meta.get_mapping_str(volume, Lba(lba))?;
        let Some(unit) = unit.filter(|unit| !unit.is_zero()) else {
            return Ok(serde_json::json!({ "unit": null, "blocks": [] }));
        };
        let (at, len) = self.place_of(&unit);
        Ok(serde_json::json!({
            "unit": {
                "pba": unit.pba.0,
                "compression": unit.compression,
                "slot_offset": unit.slot_offset,
                "compressed_size": unit.unit_compressed_size,
                "lbas": unit.unit_lba_count,
                "first_lba": lba - u64::from(unit.offset_in_unit),
            },
            "blocks": find_on_disks(&self.pool, self.ld_id, at, len)?,
        }))
    }

    fn is_free(&self, (at, len): (u64, u64)) -> bool {
        // The first blocks of the device have no PBA, and the first PBAs are never handed out.
        let start = (at / BLOCK).checked_sub(RESERVED_BLOCKS);
        let count = u32::try_from(len / BLOCK).ok();
        let extent = start.zip(count).map(|(start, count)| Extent::new(Pba(start), count));
        extent.is_some_and(|extent| self.allocator.is_extent_free(extent))
    }

    fn place_of(&self, unit: &BlockmapValue) -> (u64, u64) {
        let blocks = u64::from(unit.physical_blocks(BLOCK_SIZE));
        ((unit.pba.0 + RESERVED_BLOCKS) * BLOCK, blocks * BLOCK)
    }

    /// Read every unit that has a block in `parts` of the device, and repair the damaged ones.
    fn repair_units<'a>(
        &self,
        desc: &LdDescriptor,
        parts: impl Iterator<Item = &'a (u64, u64)>,
        is_running: &(dyn Fn() -> bool + Sync),
    ) -> OnyxResult<NotRepaired> {
        let extent = |(at, len): &(u64, u64)| {
            let block = at / BLOCK;
            let start = block.max(RESERVED_BLOCKS);
            let count = (block + len / BLOCK).saturating_sub(start) as u32;
            (Pba(start - RESERVED_BLOCKS), count)
        };
        let extents: Vec<_> = parts.map(extent).collect();
        let mut units = self.meta.units_on(&extents, SCAN_THREADS, is_running)?;
        let mut pins = Vec::new();
        let mut left = NotRepaired::default();
        // Of a mirror this would say something about one copy only.
        let is_read_enough = desc.raid_level != RaidLevel::Mirror;
        loop {
            units.retain(|unit| !(is_read_enough && is_running() && self.reads_right(unit)));
            if !is_running() {
                return Err(OnyxError::Config("the engine stops".into()));
            }
            if units.is_empty() {
                return Ok(left);
            }
            // Damaged, or something else is there by now. Nothing can get there once it is
            // pinned, so look again.
            let blocks = |unit: &BlockmapValue| unit.physical_pbas(BLOCK_SIZE).collect::<Vec<_>>();
            pins.push(self.allocator.hazards_ref().pin_many(units.iter().flat_map(blocks)));
            let id = |unit: &BlockmapValue| {
                (unit.pba, unit.slot_offset, unit.unit_compressed_size, unit.crc32)
            };
            let pinned: HashSet<_> = units.iter().map(id).collect();
            let extents: Vec<_> =
                units.iter().map(|unit| (unit.pba, unit.physical_blocks(BLOCK_SIZE))).collect();
            let there = self.meta.units_on(&extents, SCAN_THREADS, is_running)?;
            let (damaged, others) = there.into_iter().partition(|unit| pinned.contains(&id(unit)));
            for unit in &damaged {
                let right = self.io.reread_unit(unit, &self.metrics);
                left.note(self.place_of(unit), right.map(|right| right.failed));
            }
            units = others;
        }
    }

    fn reads_right(&self, unit: &BlockmapValue) -> bool {
        let size = unit.compressed_read_size(BLOCK_SIZE as usize);
        let raw = self.io.read_blocks(unit.pba, size);
        raw.is_ok_and(|raw| is_unit_good(&raw, unit))
    }
}

/// The scrub that runs all the time.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ScrubSnapshot {
    /// 0 if it is off.
    pub lap_days: f64,
    pub sets: usize,
    /// Since the engine started, each counted once.
    pub sets_done: usize,
    /// For how long the set that comes next has been due.
    pub behind_secs: u64,
    /// Sets that could not be scrubbed because a member is lost, and for how long at most.
    pub sets_left_out: usize,
    pub left_out_secs: u64,
    /// Stripes, or parts of them, where it is not known yet what is wrong, and for how long.
    pub undecided: usize,
    pub undecided_secs: u64,
    /// By any scrub since the engine started: blocks that were written again.
    pub blocks_repaired: u64,
    /// By any scrub: units that nothing can repair.
    pub units_lost: u64,
    /// Since the engine started, some more than once.
    pub meta_pages_checked: u64,
    /// Also those that were found damaged when they were needed.
    pub meta_pages_repaired: u64,
    /// Without a good copy.
    pub meta_pages_bad: usize,
}

impl ScrubSnapshot {
    pub(crate) fn render(&self, out: &mut String) {
        let _ = writeln!(
            out,
            "chunklet_scrub: lap_days={} sets={} sets_done={} behind_min={} sets_left_out={} \
             undecided={} undecided_min={} blocks_repaired={} units_lost={} meta_pages_checked={} \
             meta_pages_repaired={} meta_pages_bad={}",
            self.lap_days,
            self.sets,
            self.sets_done,
            self.behind_secs / 60,
            self.sets_left_out,
            self.undecided,
            self.undecided_secs.div_ceil(60),
            self.blocks_repaired,
            self.units_lost,
            self.meta_pages_checked,
            self.meta_pages_repaired,
            self.meta_pages_bad,
        );
        if self.meta_pages_bad > 0 {
            let _ = writeln!(
                out,
                "META_DAMAGED: {} pages of metadata are damaged in every copy (see the log)",
                self.meta_pages_bad
            );
        }
        if self.meta_pages_repaired > 0 {
            let _ = writeln!(
                out,
                "META_COPY_DAMAGED: {} pages of metadata were damaged or out of date in one copy, \
                 and were repaired from another; one of the disks returns wrong data (see the log)",
                self.meta_pages_repaired
            );
        }
        let late = self.behind_secs.max(self.left_out_secs);
        if late > OVERDUE_AFTER.as_secs() {
            let _ = writeln!(
                out,
                "SCRUB_OVERDUE: parts of LV3 should have been checked {} hours ago (a disk that is \
                 missing, or a recovery that does not end, keeps the scrub from it)",
                late / 3600
            );
        }
    }
}

#[derive(Default)]
struct Progress {
    sets: usize,
    done: HashSet<usize>,
    /// When the next set is due, in seconds since 1970. `None` before the first.
    next_due: Option<f64>,
    left_out: BTreeMap<usize, Instant>,
    undecided: Vec<Doubt>,
    /// When the first of them was found.
    undecided_since: Option<Instant>,
    /// Those that are being looked at.
    settling: Option<(usize, Instant)>,
    blocks_repaired: u64,
    units_lost: u64,
    meta_pages_checked: u64,
}

impl Progress {
    fn doubt(&mut self, doubts: impl IntoIterator<Item = Doubt>, since: Instant) {
        self.undecided.extend(doubts);
        if !self.undecided.is_empty() {
            self.undecided_since = Some(self.undecided_since.map_or(since, |other| other.min(since)));
        }
    }
}

struct Shared {
    lv3: Lv3,
    /// The LD of the metadata, if it is on one.
    meta_ld: Option<LdId>,
    lap: Duration,
    running: AtomicBool,
    progress: Mutex<Progress>,
    /// One at a time.
    settle: Mutex<()>,
}

pub struct ChunkletScrub {
    shared: Arc<Shared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl ChunkletScrub {
    /// `lap` 0: only when an operator asks for it, and where reads have found damage.
    pub fn start(lv3: Lv3, meta_ld: Option<LdId>, lap: Duration) -> Self {
        let shared = Arc::new(Shared {
            lv3,
            meta_ld,
            lap,
            running: AtomicBool::new(true),
            progress: Mutex::default(),
            settle: Mutex::default(),
        });
        let scrub = Self { shared, threads: Mutex::default() };
        let spawn = |name: &str, run: fn(&Shared)| {
            let shared = scrub.shared.clone();
            let thread = thread::Builder::new()
                .name(name.into())
                .spawn(move || run(&shared))
                .expect("failed to spawn the scrub thread");
            scrub.threads.lock().unwrap().push(thread);
        };
        spawn("ck-scrub", Shared::go_around);
        if !lap.is_zero() && meta_ld.is_some() {
            spawn("ck-scrub-meta", Shared::go_around_meta);
        }
        scrub
    }

    pub fn stop(&self) {
        background::stop(&self.shared.running, self.threads.lock().unwrap().drain(..));
    }

    pub fn snapshot(&self) -> ScrubSnapshot {
        self.shared.hear_of_repairs();
        let progress = self.shared.progress.lock().unwrap();
        let left_out = progress.left_out.values().min().map(Instant::elapsed);
        let meta = &self.shared.lv3.meta;
        let settling = progress.settling;
        let since = progress.undecided_since.into_iter().chain(settling.map(|(_, since)| since)).min();
        ScrubSnapshot {
            lap_days: self.shared.lap.as_secs_f64() / 86400.0,
            sets: progress.sets,
            sets_done: progress.done.len(),
            behind_secs: progress.next_due.map_or(0.0, |due| (now() - due).max(0.0)) as u64,
            sets_left_out: progress.left_out.len(),
            left_out_secs: left_out.unwrap_or_default().as_secs(),
            undecided: progress.undecided.len() + settling.map_or(0, |(n, _)| n),
            undecided_secs: since.map_or(0, |since| since.elapsed().as_secs_f64().ceil() as u64),
            blocks_repaired: progress.blocks_repaired,
            units_lost: progress.units_lost,
            meta_pages_checked: progress.meta_pages_checked,
            meta_pages_repaired: meta.meta_pages_repaired(),
            meta_pages_bad: meta.meta_pages_bad(),
        }
    }

    /// Scrub all of LV3, or of the metadata, now, as an operator job. Returns its id, or `None` if
    /// it is another LD.
    pub fn scrub_now(&self, ld_id: LdId) -> OnyxResult<Option<u64>> {
        let run = match ld_id {
            id if id == self.shared.lv3.ld_id => Shared::scrub_all,
            id if Some(id) == self.shared.meta_ld => Shared::check_all_meta,
            _ => return Ok(None),
        };
        let shared = self.shared.clone();
        let (id, thread) =
            chunklet_ops::spawn_job("scrub", &ld_id.to_string(), move |id| run(&shared, id))?;
        let mut threads = self.threads.lock().unwrap();
        threads.retain(|thread| !thread.is_finished());
        threads.push(thread);
        Ok(Some(id))
    }

    pub fn pool(&self) -> &Pool {
        &self.shared.lv3.pool
    }

    /// Where on the disks a block of a volume is, as JSON: `unit`, or null without a mapping, and
    /// of each of its `blocks` the `places`, with `disk`, `offset`, `is_it` and `is_parity`.
    pub fn find_block(&self, volume: &str, lba: u64) -> OnyxResult<serde_json::Value> {
        self.shared.lv3.find_block(volume, lba)
    }

    /// Whether the scrub looks at this place, if it is a page of the metadata.
    pub fn is_meta_page_in_use(&self, ld_id: LdId, offset: u64) -> Option<bool> {
        let is_meta = Some(ld_id) == self.shared.meta_ld;
        is_meta.then(|| self.shared.lv3.meta.is_meta_page_in_use(offset)).flatten()
    }

}

impl Drop for ChunkletScrub {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Seconds since 1970.
fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64()
}

/// The parts of a lap, numbered since 1970: number `n` is set `n % sets`, and due at `n * slot`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Laps {
    sets: usize,
    /// Seconds for each set.
    slot: f64,
}

impl Laps {
    fn new(sets: usize, lap: Duration) -> Self {
        Self { sets, slot: lap.as_secs_f64() / sets.max(1) as f64 }
    }

    /// The number to go on with at the time `now`, when `next` would be the next.
    fn next(&self, next: Option<u64>, now: f64) -> u64 {
        let current = (now / self.slot) as u64;
        // More than a lap behind means that all of it is due, so any place is as good. And the
        // clock may have been set.
        let is_close = |n: &u64| (current.saturating_sub(self.sets as u64)..=current + 1).contains(n);
        next.filter(is_close).unwrap_or(current)
    }

    fn due(&self, number: u64) -> f64 {
        number as f64 * self.slot
    }

    fn set(&self, number: u64) -> usize {
        (number % self.sets as u64) as usize
    }

    fn bytes_per_sec(&self, set_bytes: u64, behind: f64) -> f64 {
        let rate = (set_bytes as f64 / self.slot).max(LEAST_BYTES_PER_SEC);
        if behind > self.slot { rate * CATCH_UP } else { rate }
    }
}

impl Shared {
    fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Members are being moved or rebuilt, or an operator does something with the pool.
    fn is_pool_busy(&self) -> bool {
        self.lv3.pool.recovery_status().work.is_some() || chunklet_ops::is_any_job_running(&[])
    }

    fn hear_of_repairs(&self) {
        let doubts = self.lv3.take_repaired();
        self.progress.lock().unwrap().doubt(doubts, Instant::now());
    }

    fn go_around(&self) {
        let mut next = None;
        let mut laps = Laps { sets: 0, slot: 0.0 };
        let mut settle_after = Instant::now();
        let mut retried = Instant::now();
        let started = now();
        while self.is_running() {
            let sets = self.lv3.sets().unwrap_or(0);
            if sets == 0 || self.is_pool_busy() {
                background::sleep(&self.running, Duration::from_secs(1));
                continue;
            }
            self.hear_of_repairs();
            let undecided = self.progress.lock().unwrap().undecided.len();
            if undecided >= SETTLE_AT || undecided > 0 && Instant::now() >= settle_after {
                let begun = Instant::now();
                self.settle();
                settle_after = Instant::now() + SETTLE_EVERY.max(begun.elapsed() * SETTLE_PAUSE);
            }
            if self.lap.is_zero() {
                background::sleep(&self.running, Duration::from_secs(1));
                continue;
            }
            if sets != laps.sets {
                laps = Laps::new(sets, self.lap);
                next = None;
            }
            let number = laps.next(next, now());
            next = Some(number);
            let mut progress = self.progress.lock().unwrap();
            progress.sets = sets;
            // Nobody has waited for the first one since it was due.
            progress.next_due = Some(laps.due(number).max(started));
            drop(progress);
            let behind = now() - laps.due(number);
            if behind >= 0.0 {
                if self.scrub_set(laps.set(number), &laps, behind) {
                    next = Some(number + 1);
                }
                continue;
            }
            if retried.elapsed() > RETRY_EVERY {
                let left_out = self.progress.lock().unwrap().left_out.keys().next().copied();
                if let Some(set) = left_out {
                    self.scrub_set(set, &laps, 0.0);
                }
                retried = Instant::now();
            }
            background::sleep(&self.running, Duration::from_secs_f64((-behind).clamp(0.01, 1.0)));
        }
    }

    /// Returns whether it is done with this set. If not, it gets another try.
    fn scrub_set(&self, set: usize, laps: &Laps, behind: f64) -> bool {
        let set_size = self.lv3.desc().map_or(1, |desc| u64::from(desc.set_size));
        let set_bytes = set_size * (CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES);
        let rate = laps.bytes_per_sec(set_bytes, behind);
        let (started, looked) = (Cell::new(Instant::now()), Cell::new(Instant::now()));
        let read = Cell::new(0);
        let go_on = |bytes: u64| {
            read.set(read.get() + bytes);
            loop {
                if looked.get().elapsed() > Duration::from_secs(1) {
                    let waiting = Instant::now();
                    while self.is_running() && self.is_pool_busy() {
                        background::sleep(&self.running, Duration::from_secs(1));
                    }
                    started.set(started.get() + waiting.elapsed());
                    looked.set(Instant::now());
                }
                let left = read.get() as f64 / rate - started.get().elapsed().as_secs_f64();
                if left <= 0.0 || !self.is_running() {
                    return self.is_running();
                }
                background::sleep(&self.running, Duration::from_secs_f64(left.min(1.0)));
            }
        };
        match self.lv3.pool.scrub_sets(self.lv3.ld_id, set..set + 1, &go_on) {
            Ok(report) => self.note(&report, set..set + 1),
            Err(e) => {
                tracing::warn!(set, "LV3 could not be scrubbed: {e}");
                background::sleep(&self.running, Duration::from_secs(10));
                false
            }
        }
    }

    /// Returns whether all of the sets were looked at.
    fn note(&self, report: &ScrubReport, sets: std::ops::Range<usize>) -> bool {
        for mismatch in report.mismatches.iter().take(LOG_AT_MOST) {
            tracing::warn!(?mismatch, "stripes of LV3 do not fit");
        }
        if report.mismatches.len() > LOG_AT_MOST {
            tracing::warn!(?sets, "{} more like these", report.mismatches.len() - LOG_AT_MOST);
        }
        let mut progress = self.progress.lock().unwrap();
        progress.doubt(undecided(report), Instant::now());
        progress.blocks_repaired += report.repaired;
        if report.sets_done < sets.len() {
            return false;
        }
        for set in sets {
            if report.sets_skipped_degraded > 0 {
                progress.left_out.entry(set).or_insert_with(Instant::now);
            } else {
                progress.left_out.remove(&set);
                progress.done.insert(set);
            }
        }
        true
    }

    /// Clear up what is not decided yet.
    fn settle(&self) -> Settled {
        let _one = self.settle.lock().unwrap();
        self.hear_of_repairs();
        let mut progress = self.progress.lock().unwrap();
        let mut doubts = std::mem::take(&mut progress.undecided);
        let Some(since) = progress.undecided_since.take() else {
            return Settled::default();
        };
        doubts.sort_unstable();
        doubts.dedup();
        progress.settling = Some((doubts.len(), since));
        drop(progress);
        let result = self.lv3.settle(&doubts, &|| self.is_running());
        // This has repaired something too, in stripes that are done now.
        let is_done = |other: &Doubt| {
            let before = doubts.partition_point(|doubt| (doubt.set, doubt.at) <= (other.set, other.at));
            let doubt = before.checked_sub(1).map(|i| doubts[i]);
            doubt.is_some_and(|d| d.set == other.set && other.at + other.len <= d.at + d.len)
        };
        let new: Vec<_> = self.lv3.take_repaired().into_iter().filter(|new| !is_done(new)).collect();
        let mut progress = self.progress.lock().unwrap();
        progress.settling = None;
        progress.doubt(new, Instant::now());
        match result {
            Ok(settled) => {
                tracing::warn!(stripes = doubts.len(), ?settled, "checked stripes of LV3 with damage");
                progress.blocks_repaired += settled.blocks;
                progress.units_lost += settled.lost_units;
                settled
            }
            Err(e) => {
                if self.is_running() {
                    tracing::error!("cannot find out what is wrong in stripes of LV3: {e}");
                }
                progress.doubt(doubts, since);
                Settled::default()
            }
        }
    }

    fn go_around_meta(&self) {
        let mut next = None;
        while self.is_running() {
            let started = Instant::now();
            let pages = self.lv3.meta.memory_stats().map_or(0, |stats| stats.high_water_pages);
            let due = (now() / self.lap.as_secs_f64()).fract() * pages as f64;
            let from = next.filter(|next| *next < pages).unwrap_or(due as u64);
            let mut is_done = false;
            if !self.is_pool_busy() {
                match self.check_meta(from) {
                    Ok(check) => {
                        next = Some(check.unwrap_or(0));
                        is_done = true;
                    }
                    Err(e) => tracing::warn!(from, "metadata could not be checked: {e}"),
                }
            }
            let share = META_STEP as f64 / pages.max(1) as f64;
            let pause = if is_done { self.lap.mul_f64(share.min(1.0)) } else { Duration::from_secs(10) };
            background::sleep(&self.running, pause.min(META_PAUSE).saturating_sub(started.elapsed()));
        }
    }

    /// One step. Returns where to go on.
    fn check_meta(&self, from: u64) -> OnyxResult<Option<u64>> {
        let check = self.lv3.meta.check_meta_pages(from, META_STEP)?;
        if check.repaired > 0 {
            tracing::warn!(from, repaired = check.repaired, "copies of metadata pages were damaged");
        }
        if !check.bad.is_empty() {
            let some = &check.bad[..check.bad.len().min(LOG_AT_MOST)];
            tracing::error!(count = check.bad.len(), ?some, "metadata is damaged in every copy");
        }
        self.progress.lock().unwrap().meta_pages_checked += check.checked;
        Ok(check.next)
    }

    fn check_all_meta(&self, job: u64) -> Result<String, String> {
        let checked = || self.progress.lock().unwrap().meta_pages_checked;
        let (checked_before, repaired_before) = (checked(), self.lv3.meta.meta_pages_repaired());
        let pages = self.lv3.meta.memory_stats().map_or(0, |stats| stats.high_water_pages);
        let mut next = Some(0);
        while let Some(from) = next {
            if !self.is_running() {
                return Err("the engine was stopped".into());
            }
            chunklet_ops::set_progress(job, format!("page {from} of {pages}"));
            next = self.check_meta(from).map_err(|e| e.to_string())?;
        }
        let bad = self.lv3.meta.meta_pages_bad();
        let detail = format!(
            "pages_checked={} pages_repaired={} pages_bad={bad}",
            checked() - checked_before,
            self.lv3.meta.meta_pages_repaired() - repaired_before,
        );
        if bad > 0 { Err(detail) } else { Ok(detail) }
    }

    /// Every set, by several threads. For an operator, who gets told how far it is.
    fn scrub_all(&self, job: u64) -> Result<String, String> {
        let sets = self.lv3.sets().map_err(|e| e.to_string())?;
        let (next, done, left_out) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0));
        let error = Mutex::new(None);
        let repaired_before = self.progress.lock().unwrap().blocks_repaired;
        let units = || self.lv3.metrics.lv3_units_repaired.load(Ordering::Relaxed);
        let units_before = units();
        let work = || {
            while self.is_running() && error.lock().unwrap().is_none() {
                let set = next.fetch_add(1, Ordering::Relaxed);
                if set >= sets {
                    return;
                }
                let pool = &self.lv3.pool;
                match pool.scrub_sets(self.lv3.ld_id, set..set + 1, &|_| self.is_running()) {
                    Ok(report) => {
                        self.note(&report, set..set + 1);
                        left_out.fetch_add(report.sets_skipped_degraded, Ordering::Relaxed);
                    }
                    Err(e) => *error.lock().unwrap() = Some(e.to_string()),
                }
                let done = done.fetch_add(1, Ordering::Relaxed) + 1;
                chunklet_ops::set_progress(job, format!("{done} of {sets} sets"));
            }
        };
        let threads = match self.lv3.pool.recovery_priority() {
            onyx_chunklet::pool::RecoveryPriority::Low => 1,
            onyx_chunklet::pool::RecoveryPriority::Medium => 4,
            onyx_chunklet::pool::RecoveryPriority::High => 8,
        };
        thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(work);
            }
        });
        let settled = self.settle();
        if let Some(e) = error.into_inner().unwrap() {
            return Err(e);
        }
        if !self.is_running() {
            return Err("the engine was stopped".into());
        }
        let progress = self.progress.lock().unwrap();
        let detail = format!(
            "sets_checked={} sets_skipped_degraded={} blocks_repaired={} units_repaired={} \
             units_lost={} undecided={} stripes_skipped={}",
            sets - left_out.load(Ordering::Relaxed),
            left_out.load(Ordering::Relaxed),
            progress.blocks_repaired - repaired_before,
            units() - units_before,
            settled.lost_units,
            progress.undecided.len(),
            settled.skipped,
        );
        let is_right = settled.lost_units + settled.skipped == 0 && progress.undecided.is_empty();
        if is_right { Ok(detail) } else { Err(detail) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lap_has_every_set_once() {
        let laps = Laps::new(10, Duration::from_secs(1000));
        assert_eq!(laps.slot, 100.0);
        // At the start with the one that is due now.
        let first = laps.next(None, 5_000_050.0);
        assert_eq!((first, laps.set(first), laps.due(first)), (50_000, 0, 5_000_000.0));
        let sets: Vec<usize> = (first..first + 10).map(|n| laps.set(n)).collect();
        assert_eq!(sets, (0..10).collect::<Vec<_>>());
        // Early, late, and too late: then all of them are due.
        assert_eq!(laps.next(Some(50_001), 5_000_050.0), 50_001);
        assert_eq!(laps.next(Some(49_995), 5_000_050.0), 49_995);
        assert_eq!(laps.next(Some(49_000), 5_000_050.0), 50_000);
        // The clock was set back.
        assert_eq!(laps.next(Some(60_000), 5_000_050.0), 50_000);
    }

    #[test]
    fn it_hurries_only_when_it_is_late() {
        let laps = Laps::new(10, Duration::from_secs(1000));
        let bytes = 100 * (100u64 << 20);
        let normal = (100u64 << 20) as f64;
        assert_eq!(laps.bytes_per_sec(bytes, 50.0), normal);
        assert_eq!(laps.bytes_per_sec(bytes, 150.0), normal * CATCH_UP);
        assert_eq!(laps.bytes_per_sec(1 << 20, 0.0), LEAST_BYTES_PER_SEC);
    }

    #[test]
    fn what_was_not_checked_for_a_day_is_an_alarm() {
        let mut scrub = ScrubSnapshot { lap_days: 7.0, behind_secs: 86_000, ..Default::default() };
        let text = |scrub: &ScrubSnapshot| {
            let mut out = String::new();
            scrub.render(&mut out);
            out
        };
        assert!(!text(&scrub).contains("SCRUB_OVERDUE"));
        scrub.left_out_secs = 90_000;
        assert!(text(&scrub).contains("SCRUB_OVERDUE: parts of LV3 should have been checked 25 h"));
        assert!(!text(&scrub).contains("META_"));
        (scrub.meta_pages_repaired, scrub.meta_pages_bad) = (3, 2);
        assert!(text(&scrub).contains("META_DAMAGED: 2 pages") && text(&scrub).contains("META_COPY_DAMAGED: 3 "));
    }
}
