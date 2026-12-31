//! A volume under load, whose every block is known.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context, Result};

use crate::config::{Load, Pattern, VolumeConfig};
use crate::content::Source;
use crate::ctl::{add, Ctl, SavedVolume, Why};
use crate::engine::{device, Failed};
use crate::model::{next, possible, reads_as, Model, BAD, IDLE, STATE, TRIMMED, TRIMMING, VERSION, WRITING};
use crate::util::{hash3, now, sleep_ms, Buf, Rng};

pub const MOST: usize = 4 << 20;
const PIECE_BYTES: u64 = 16 << 20;
/// Of each thread, to be looked at first after a crash.
const LAST_WRITES: usize = 4000;

/// An IO, for the check of a snapshot that is taken at the same time.
pub struct Rec {
    pub issued: u64,
    /// `u64::MAX` if it never returned, or with an error.
    pub acked: u64,
    pub at: u64,
    /// What the blocks read as after it.
    pub versions: Box<[u32]>,
}

enum Retry {
    Write(u64, Vec<u32>),
    Trim(u64, u32),
}

#[derive(Default)]
struct Gate {
    closed: AtomicUsize,
    inside: AtomicUsize,
}

impl Gate {
    fn enter(&self) -> bool {
        if self.closed.load(SeqCst) == 0 {
            self.inside.fetch_add(1, SeqCst);
            if self.closed.load(SeqCst) == 0 {
                return true;
            }
            self.inside.fetch_sub(1, SeqCst);
        }
        false
    }

    fn leave(&self) {
        self.inside.fetch_sub(1, SeqCst);
    }
}

/// Nobody writes to or reads from the volume while this lives.
pub struct Closed<'a>(&'a Vol);

impl Drop for Closed<'_> {
    fn drop(&mut self) {
        self.0.open_gate();
    }
}

/// What one thread needs for IO.
pub struct Hand {
    index: Option<usize>,
    pub rng: Rng,
    pub buf: Buf,
    files: Option<(u64, Arc<File>, Arc<File>)>,
    cursor: Option<(u64, u64)>,
}

impl Hand {
    pub fn new(seed: u64) -> Self {
        Self { index: None, rng: Rng::new(seed), buf: Buf::new(MOST), files: None, cursor: None }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum How {
    Plain,
    /// With FUA.
    Sync,
    /// With a flush after it.
    Flush,
}

pub struct Vol {
    pub name: String,
    pub uuid: String,
    pub block: u32,
    pub size: u64,
    pub source: Source,
    pub load: Load,
    pub compression: String,
    /// Begin of each piece that is used, in blocks, or nothing if all of it is.
    pieces: Vec<u64>,
    piece_blocks: u64,
    pub model: Model,
    pub base: AtomicU32,
    /// Of the block device.
    generation: AtomicU64,
    gate: Gate,
    ops: Vec<AtomicU64>,
    op_start: Vec<AtomicU64>,
    recording: AtomicBool,
    log: Mutex<Vec<Rec>>,
    trims: Mutex<VecDeque<(u64, u64, u32)>>,
    writes: Vec<Mutex<VecDeque<(u64, u32)>>>,
    retries: Mutex<VecDeque<Retry>>,
    no_space_until: AtomicU64,
    tokens: AtomicI64,
    pub ends: AtomicBool,
    pub sweeps: AtomicU64,
    pub is_set_up: AtomicBool,
    /// It is in the settings, and goes on after a restart of this program.
    pub is_kept: bool,
    /// One snapshot, restore or deletion at a time.
    pub admin: Mutex<()>,
    /// What was trimmed may still be there: always, or while a snapshot is made. The engine does
    /// the TRIMs of that time after it.
    pub lazy_trims: AtomicUsize,
    /// The recovery is somebody else's.
    pub is_restoring: AtomicBool,
    /// Start of the engine since which it is as the model says.
    seen_epoch: AtomicU64,
}

pub fn seed_of(seed: u64, name: &str) -> u64 {
    name.bytes().fold(seed, |s, b| hash3(s, u64::from(b), 1))
}

/// Where the used parts of a large volume are: at both ends, and anywhere between.
fn pieces(size: u64, used: u64, block: u64, seed: u64) -> Vec<u64> {
    let (n, places) = (used / PIECE_BYTES, size / PIECE_BYTES);
    let mut all: Vec<u64> = vec![0, places - 1];
    let mut rng = Rng::new(seed ^ 0x77);
    while (all.len() as u64) < n {
        let more = (n as usize - all.len()).max(1);
        all.extend((0..more).map(|_| rng.below(places)));
        all.sort_unstable();
        all.dedup();
    }
    all.truncate(n as usize);
    all.into_iter().map(|p| p * PIECE_BYTES / block).collect()
}

impl Vol {
    /// Of a volume that is there.
    pub fn new(ctl: &Ctl, config: &VolumeConfig, uuid: &str, seed: u64, saved: Option<&SavedVolume>) -> Result<Self> {
        let block = u64::from(config.block);
        let size = (config.size_gib * (1u64 << 30) as f64) as u64 / PIECE_BYTES * PIECE_BYTES;
        let used = config.used_gib.map(|gib| (gib * (1u64 << 30) as f64) as u64 / PIECE_BYTES * PIECE_BYTES);
        let pieces = used.map_or_else(Vec::new, |used| pieces(size, used, block, seed));
        let blocks = if pieces.is_empty() { size / block } else { pieces.len() as u64 * (PIECE_BYTES / block) };
        let path = ctl.config.model_dir.join(format!("{}.model", config.name));
        if saved.is_none() {
            let _ = std::fs::remove_file(&path);
        }
        let threads = config.load.threads;
        Ok(Self {
            name: config.name.clone(),
            uuid: uuid.into(),
            block: config.block,
            size,
            source: Source { seed, mix: config.mix },
            load: config.load.clone(),
            compression: config.compression.clone(),
            pieces,
            piece_blocks: PIECE_BYTES / block,
            model: Model::open(&path, blocks)?,
            base: AtomicU32::new(saved.map_or(1, |s| s.base)),
            generation: AtomicU64::new(1),
            gate: Gate::default(),
            ops: (0..threads).map(|_| AtomicU64::new(0)).collect(),
            op_start: (0..threads).map(|_| AtomicU64::new(0)).collect(),
            recording: AtomicBool::new(false),
            log: Mutex::default(),
            trims: Mutex::default(),
            writes: (0..threads).map(|_| Mutex::default()).collect(),
            retries: Mutex::default(),
            no_space_until: AtomicU64::new(0),
            tokens: AtomicI64::new(0),
            ends: AtomicBool::new(false),
            sweeps: AtomicU64::new(saved.map_or(0, |s| s.sweeps)),
            is_set_up: AtomicBool::new(saved.is_some_and(|s| s.is_set_up)),
            is_kept: false,
            admin: Mutex::default(),
            lazy_trims: AtomicUsize::new(usize::from(!ctl.config.limits.strict_trims)),
            is_restoring: AtomicBool::new(false),
            seen_epoch: AtomicU64::new(ctl.engine.epoch()),
        })
    }

    /// A clone of `of`.
    pub fn like(ctl: &Ctl, config: &VolumeConfig, uuid: &str, of: &Vol) -> Result<Self> {
        let used = (!of.pieces.is_empty()).then(|| of.pieces.len() as f64 * PIECE_BYTES as f64 / (1u64 << 30) as f64);
        let config = VolumeConfig { used_gib: used, ..config.clone() };
        let vol = Self::new(ctl, &config, uuid, of.source.seed, None)?;
        assert_eq!((vol.size, &vol.pieces, vol.model.len()), (of.size, &of.pieces, of.model.len()));
        Ok(vol)
    }

    pub fn saved(&self) -> SavedVolume {
        SavedVolume {
            name: self.name.clone(),
            uuid: self.uuid.clone(),
            base: self.base.load(Acquire),
            is_set_up: self.is_set_up.load(Acquire),
            sweeps: self.sweeps.load(Relaxed),
        }
    }

    pub fn model_path(&self, ctl: &Ctl) -> std::path::PathBuf {
        ctl.config.model_dir.join(format!("{}.model", self.name))
    }

    /// The block of the volume, and how many of the model follow each other from there.
    pub fn place(&self, at: u64) -> (u64, u64) {
        if self.pieces.is_empty() {
            return (at, self.model.len() - at);
        }
        let into = at % self.piece_blocks;
        (self.pieces[(at / self.piece_blocks) as usize] + into, self.piece_blocks - into)
    }

    fn offset(&self, at: u64) -> u64 {
        self.place(at).0 * u64::from(self.block)
    }

    pub fn has_trims(&self) -> bool {
        self.load.trim_pct > 0
    }

    // Devices and the gate.

    pub fn open(&self, more: i32) -> Result<File> {
        let path = device(&self.uuid);
        let mut options = OpenOptions::new();
        options.read(true).write(true).custom_flags(libc::O_DIRECT | more);
        options.open(&path).with_context(|| format!("{} {}", self.name, path.display()))
    }

    /// After the block device was made again.
    pub fn has_new_device(&self) {
        self.generation.fetch_add(1, AcqRel);
    }

    /// To write as usual, and with FUA.
    fn files(&self, hand: &mut Hand) -> std::io::Result<(Arc<File>, Arc<File>)> {
        let generation = self.generation.load(Acquire);
        if hand.files.as_ref().is_none_or(|(had, _, _)| *had != generation) {
            hand.files = None;
            let open = |more| self.open(more).map(Arc::new).map_err(|e| match e.downcast::<std::io::Error>() {
                Ok(e) => e,
                Err(e) => std::io::Error::other(e),
            });
            hand.files = Some((generation, open(0)?, open(libc::O_DSYNC)?));
        }
        let (_, plain, sync) = hand.files.as_ref().unwrap();
        Ok((plain.clone(), sync.clone()))
    }

    /// Keep all threads out. They leave when their IO returns.
    pub fn close(&self) -> Closed<'_> {
        self.gate.closed.fetch_add(1, SeqCst);
        Closed(self)
    }

    fn open_gate(&self) {
        self.gate.closed.fetch_sub(1, SeqCst);
    }

    pub fn wait_empty(&self, limit: Duration) -> bool {
        let until = now() + limit.as_nanos() as u64;
        while self.gate.inside.load(SeqCst) > 0 {
            if now() > until {
                return false;
            }
            sleep_ms(2);
        }
        true
    }

    /// Of the oldest IO that has not returned, in seconds.
    pub fn oldest_io(&self) -> u64 {
        let now = now();
        let age = |start: &AtomicU64| match start.load(Relaxed) {
            0 => 0,
            start => now.saturating_sub(start) / 1_000_000_000,
        };
        self.op_start.iter().map(age).max().unwrap_or(0)
    }

    pub fn feed(&self, bytes: i64, most: i64) {
        let now = self.tokens.fetch_add(bytes, Relaxed);
        if now > most {
            self.tokens.fetch_sub(bytes, Relaxed);
        }
    }

    // IO.

    fn begin(&self, hand: &Hand) -> u64 {
        let start = now();
        if let Some(i) = hand.index {
            self.op_start[i].store(start.max(1), Relaxed);
        }
        start
    }

    fn end(&self, hand: &Hand) {
        if let Some(i) = hand.index {
            self.op_start[i].store(0, Relaxed);
        }
    }

    fn note(&self, issued: u64, acked: u64, at: u64, versions: &[u32]) {
        if self.recording.load(SeqCst) {
            self.log.lock().unwrap().push(Rec { issued, acked, at, versions: versions.into() });
        }
    }

    /// False if somebody else has one of the blocks.
    pub fn write(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32, how: How) -> bool {
        let Some(had) = self.model.take(at, n, WRITING) else { return false };
        let base = self.base.load(Acquire);
        self.put(ctl, hand, at, had.iter().map(|word| next(*word, base)).collect(), how);
        true
    }

    fn put(&self, ctl: &Ctl, hand: &mut Hand, at: u64, versions: Vec<u32>, how: How) {
        let block = self.block as usize;
        let (lba, _) = self.place(at);
        let len = versions.len() * block;
        for (i, (out, version)) in hand.buf[..len].chunks_exact_mut(block).zip(&versions).enumerate() {
            self.source.fill(out, lba + i as u64, *version);
        }
        let issued = self.begin(hand);
        let result = self.files(hand).and_then(|(plain, sync)| {
            let file = if how == How::Sync { sync } else { plain };
            file.write_all_at(&hand.buf[..len], self.offset(at))?;
            if how == How::Flush { file.sync_data() } else { Ok(()) }
        });
        let acked = now();
        self.end(hand);
        match result {
            Ok(()) => {
                self.note(issued, acked, at, &versions);
                self.model.wrote(at, &versions);
                if let Some(i) = hand.index {
                    let mut last = self.writes[i].lock().unwrap();
                    last.push_back((at, versions.len() as u32));
                    if last.len() > LAST_WRITES {
                        last.pop_front();
                    }
                }
                add(&ctl.counts.writes, 1);
                add(&ctl.counts.written, len as u64);
                ctl.slowest(&ctl.counts.slowest_write_us, acked - issued);
            }
            Err(e) => {
                self.note(issued, u64::MAX, at, &versions);
                self.failed(ctl, "写", &e, Retry::Write(at, versions));
            }
        }
    }

    pub fn trim(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32) -> bool {
        if self.model.take(at, n, TRIMMING).is_none() {
            return false;
        }
        self.trim_taken(ctl, hand, at, n);
        true
    }

    fn trim_taken(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32) {
        let range = [self.offset(at), u64::from(n) * u64::from(self.block)];
        let issued = self.begin(hand);
        let result = self.files(hand).and_then(|(file, _)| {
            const BLKDISCARD: libc::c_ulong = 0x1277;
            let done = unsafe { libc::ioctl(file.as_raw_fd(), BLKDISCARD, range.as_ptr()) };
            if done == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
        });
        let acked = now();
        self.end(hand);
        match result {
            Ok(()) => {
                self.note(issued, acked, at, &vec![0; n as usize]);
                {
                    let mut trims = self.trims.lock().unwrap();
                    trims.push_back((acked, at, n));
                    let old = acked.saturating_sub(ctl.config.limits.trim_settles_secs * 1_000_000_000);
                    while trims.front().is_some_and(|(at, _, _)| *at < old) {
                        trims.pop_front();
                    }
                }
                self.model.trimmed(at, n);
                add(&ctl.counts.trims, 1);
                add(&ctl.counts.trimmed, range[1]);
            }
            Err(e) => {
                self.note(issued, u64::MAX, at, &vec![0; n as usize]);
                self.failed(ctl, "TRIM", &e, Retry::Trim(at, n));
            }
        }
    }

    fn failed(&self, ctl: &Ctl, what: &'static str, e: &std::io::Error, retry: Retry) {
        let errno = e.raw_os_error().unwrap_or(-1);
        self.no_space_until.store(now() + 2_000_000_000, Relaxed);
        if errno == libc::ENOSPC {
            add(&ctl.counts.no_space, 1);
            if ctl.may_be_full.load(Relaxed) == 0 {
                ctl.io_error(&self.name, what, errno);
            }
        } else {
            ctl.io_error(&self.name, what, errno);
        }
        self.retries.lock().unwrap().push_back(retry);
    }

    fn words(&self, at: u64, n: u32) -> Vec<u32> {
        self.model.range(at, n).iter().map(|word| word.load(Acquire)).collect()
    }

    /// Read `n` blocks and compare them. False if they could not be read.
    pub fn check(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32) -> bool {
        let len = n as usize * self.block as usize;
        let before = self.words(at, n);
        let issued = self.begin(hand);
        let files = self.files(hand);
        let result = files.and_then(|(file, _)| file.read_exact_at(&mut hand.buf[..len], self.offset(at)));
        let done = now();
        self.end(hand);
        let after = self.words(at, n);
        if let Err(e) = result {
            ctl.io_error(&self.name, "读", e.raw_os_error().unwrap_or(-1));
            return false;
        }
        add(&ctl.counts.reads, 1);
        add(&ctl.counts.read, len as u64);
        ctl.slowest(&ctl.counts.slowest_read_us, done - issued);
        let wrong = self.wrong(&hand.buf[..len], at, &before, &after);
        add(&ctl.counts.checked, u64::from(n));
        if !wrong.is_empty() {
            let had = hand.buf[..len].to_vec();
            self.report(ctl, hand, at, &had, &before, &after, &wrong);
        }
        true
    }

    /// Which of the blocks are not what they can be.
    fn wrong(&self, data: &[u8], at: u64, before: &[u32], after: &[u32]) -> Vec<usize> {
        let base = self.base.load(Acquire);
        let (lba, _) = self.place(at);
        let mut versions = Vec::new();
        let lazy = self.lazy_trims.load(SeqCst) > 0;
        let blocks = data.chunks_exact(self.block as usize).enumerate();
        let bad = |(i, block): (usize, &[u8])| {
            if before[i] & STATE == BAD || after[i] & STATE == BAD {
                return None;
            }
            possible(before[i], after[i], base, self.has_trims(), lazy, &mut versions);
            let lba = lba + i as u64;
            (!versions.iter().any(|version| self.source.is(block, lba, *version))).then_some(i)
        };
        blocks.filter_map(bad).collect()
    }

    fn report(&self, ctl: &Ctl, hand: &mut Hand, at: u64, had: &[u8], before: &[u32], after: &[u32], wrong: &[usize]) {
        let block = self.block as usize;
        let list = |word: &dyn Fn(u32) -> String| -> String {
            let line = |i: &usize| {
                let lba = self.place(at + *i as u64).0;
                format!("{lba}: {} -> {} : {}", word(before[*i]), word(after[*i]), self.source.explain(&had[i * block..][..block], lba))
            };
            wrong.iter().map(line).collect::<Vec<_>>().join("\n")
        };
        let mark = || {
            for i in wrong {
                let word = self.model.get(at + *i as u64);
                if word & STATE == IDLE {
                    let _ = self.model.words()[(at + *i as u64) as usize].compare_exchange(word, word | BAD, AcqRel, Acquire);
                }
            }
        };
        let word = |w: u32| {
            let state = match w & STATE {
                WRITING => ",正在写",
                TRIMMING => ",正在 TRIM",
                BAD => ",已知是坏的",
                _ => "",
            };
            let trimmed = if w & TRIMMED != 0 { "(已 TRIM)" } else { "" };
            format!("第 {} 版{trimmed}{state}", w & VERSION)
        };
        if ctl.is_aside(&self.name) {
            ctl.failure_in(&self.name, "数据不对", list(&word), &[]);
            return mark();
        }
        let first = at + wrong[0] as u64;
        // Is it still so?
        let mut again = Vec::new();
        for wait in [0, 50, 1000] {
            sleep_ms(wait);
            let (was, mut one) = (self.words(first, 1), Buf::new(block));
            let read = self.files(hand).and_then(|(f, _)| f.read_exact_at(&mut one[..block], self.offset(first)));
            let is = self.words(first, 1);
            again.push(match read {
                Err(e) => format!("读不出来({e})"),
                Ok(()) if self.wrong(&one[..block], first, &was, &is).is_empty() => "对了".into(),
                Ok(()) => format!("还是不对:{}", self.source.explain(&one[..block], self.place(first).0)),
            });
        }
        let lba = self.place(first).0;
        let i = wrong[0];
        let found = self.source.explain(&had[i * block..][..block], lba);
        let text = format!(
            "{} 块 {lba} 起 {} 块里有 {} 块不对。应该是{}(读完时{}),读到的是:{found}。再读三次:{}。引擎第 {} 次启动,本轮从 {} 版起",
            self.name, before.len(), wrong.len(), word(before[i]), word(after[i]), again.join(" / "),
            ctl.engine.epoch(), self.base.load(Acquire),
        );
        let place = ctl.engine.ask(&format!("chunklet-find-block {} {}", self.name, lba * block as u64 / 4096), Duration::from_secs(20));
        let place = place.map_or_else(|e| e.to_string(), |lines| lines.join("\n"));
        ctl.failure_in(&self.name, "数据不对", text, &[
            ("read.bin", had.to_vec()),
            ("blocks.txt", list(&word).into_bytes()),
            ("place.json", place.into_bytes()),
        ]);
        mark();
    }

    // The load.

    pub fn worker(self: Arc<Self>, ctl: Arc<Ctl>, index: usize) {
        let mut hand = Hand::new(hash3(ctl.config.seed, self.source.seed ^ now(), index as u64));
        hand.index = Some(index);
        while !ctl.is_stopping() && !self.ends.load(Acquire) {
            if self.tokens.load(Relaxed) <= 0 {
                sleep_ms(2);
                continue;
            }
            if ctl.is_aside(&self.name) || !self.gate.enter() {
                // Its files would keep the device from going away.
                hand.files = None;
                sleep_ms(5);
                continue;
            }
            self.ops[index].fetch_add(1, SeqCst);
            let bytes = self.step(&ctl, &mut hand);
            self.ops[index].fetch_add(1, SeqCst);
            self.gate.leave();
            self.tokens.fetch_sub(bytes as i64, Relaxed);
        }
    }

    fn step(&self, ctl: &Ctl, hand: &mut Hand) -> u64 {
        let has_space = self.no_space_until.load(Relaxed) < now();
        if has_space {
            let retry = self.retries.lock().unwrap().pop_front();
            match retry {
                Some(Retry::Write(at, versions)) => {
                    let bytes = versions.len() as u64 * u64::from(self.block);
                    self.put(ctl, hand, at, versions, How::Plain);
                    return bytes;
                }
                Some(Retry::Trim(at, n)) => {
                    self.trim_taken(ctl, hand, at, n);
                    return 4096;
                }
                None => {}
            }
        }
        let block = f64::from(self.block);
        let kib = *hand.rng.weighted(&self.load.sizes);
        let n = (kib * 1024.0 / block) as u32;
        let what = hand.rng.below(100) as u32;
        if what < self.load.trim_pct {
            // In pieces of 4 KiB, like the engine.
            let unit = u64::from(4096 / self.block);
            let most = *hand.rng.weighted(&[(60, 32u64), (30, 256), (9, 4096), (1, 32768)]);
            let at = hand.rng.below(self.model.len()) / unit * unit;
            let n = (hand.rng.between(1, most) * unit).min(self.place(at).1) as u32;
            self.trim(ctl, hand, at, n);
            return 16384;
        }
        let bytes = u64::from(n) * u64::from(self.block);
        let is_read = what < self.load.trim_pct + self.load.read_pct || !has_space;
        let (at, n) = self.choose(hand, n, is_read);
        if is_read {
            if !self.check(ctl, hand, at, n) {
                sleep_ms(100);
            }
            return bytes;
        }
        let how = match hand.rng.percent(self.load.sync_pct) {
            false => How::Plain,
            true if hand.rng.percent(50) => How::Sync,
            true => How::Flush,
        };
        if !self.write(ctl, hand, at, n, how) {
            return 4096;
        }
        match hand.rng.below(100) {
            // Is it there at once?
            0..5 => {
                self.check(ctl, hand, at, n);
                bytes * 2
            }
            // The same place again and again.
            5..7 => {
                let times = hand.rng.between(2, 8);
                for _ in 0..times {
                    self.write(ctl, hand, at, n, How::Plain);
                }
                self.check(ctl, hand, at, n);
                bytes * (times + 2)
            }
            _ => bytes,
        }
    }

    fn choose(&self, hand: &mut Hand, n: u32, is_read: bool) -> (u64, u32) {
        let len = self.model.len();
        let n64 = u64::from(n).min(len);
        let at = match self.load.pattern {
            Pattern::Even => hand.rng.below(len),
            Pattern::Hot if hand.rng.percent(85) => {
                // A twentieth of it, that is somewhere else after some hours.
                let part = (len / 20).max(n64);
                let from = now() / 1_000_000_000 * (len / 40_000).max(1);
                (from + hand.rng.below(part)) % len
            }
            Pattern::Hot => hand.rng.below(len),
            Pattern::Streams if is_read => hand.rng.below(len),
            Pattern::Streams => {
                let (at, left) = match hand.cursor {
                    Some((at, left)) if left >= n64 && at + n64 <= len => (at, left),
                    _ => (hand.rng.below(len) / 256 * 256, hand.rng.between(4 << 30, 64 << 30) / u64::from(self.block)),
                };
                hand.cursor = Some((at + n64, left - n64.min(left)));
                at
            }
        };
        // Mostly where a file system would put it.
        let at = if self.load.pattern == Pattern::Streams || hand.rng.percent(25) { at } else { at / n64 * n64 };
        let left = self.place(at).1;
        (at, n64.min(left) as u32)
    }

    /// Read all of it, over and over.
    pub fn sweeper(self: Arc<Self>, ctl: Arc<Ctl>) {
        let mut hand = Hand::new(1);
        let rate = ctl.config.limits.sweep_mib_s.max(1) << 20;
        let mut at = 0;
        let mut debt = 0.0;
        while !ctl.is_stopping() && !self.ends.load(Acquire) {
            if ctl.is_aside(&self.name) || !self.gate.enter() {
                hand.files = None;
                sleep_ms(20);
                continue;
            }
            let start = now();
            let n = u64::from((1u32 << 20) / self.block).min(self.place(at).1);
            let is_read = self.check(&ctl, &mut hand, at, n as u32);
            self.gate.leave();
            if !is_read {
                sleep_ms(200);
                continue;
            }
            at += n;
            if at >= self.model.len() {
                at = 0;
                add(&self.sweeps, 1);
                add(&ctl.counts.sweeps, 1);
            }
            debt += (n * u64::from(self.block)) as f64 / rate as f64 - (now() - start) as f64 / 1e9;
            if debt > 0.01 {
                sleep_ms((debt * 1000.0) as u64);
                debt = 0.0;
            }
            debt = debt.max(-1.0);
        }
    }

    /// Read all of it now, with that many threads, while the load goes on. False if it was not
    /// possible to the end.
    pub fn check_all(&self, ctl: &Ctl, threads: usize) -> bool {
        let step = u64::from((1u32 << 20) / self.block);
        let next = AtomicU64::new(0);
        let failed = AtomicBool::new(false);
        std::thread::scope(|s| {
            for i in 0..threads {
                let (next, failed) = (&next, &failed);
                s.spawn(move || {
                    let mut hand = Hand::new(i as u64);
                    loop {
                        let at = next.fetch_add(step, Relaxed);
                        if at >= self.model.len() || failed.load(Relaxed) {
                            return;
                        }
                        let n = step.min(self.model.len() - at) as u32;
                        if !self.check(ctl, &mut hand, at, n) {
                            failed.store(true, Relaxed);
                        }
                    }
                });
            }
        });
        !failed.load(Relaxed)
    }

    /// Between the pieces nothing was ever written.
    pub fn check_between(&self, ctl: &Ctl, samples: usize) -> bool {
        if self.pieces.is_empty() {
            return true;
        }
        let mut hand = Hand::new(now());
        let places = self.size / PIECE_BYTES;
        for _ in 0..samples {
            let place = hand.rng.below(places) * PIECE_BYTES;
            if self.pieces.binary_search(&(place / u64::from(self.block))).is_ok() {
                continue;
            }
            let at = place + hand.rng.below(PIECE_BYTES / 65536) * 65536;
            let mut buf = Buf::new(65536);
            let Ok(()) = self.files(&mut hand).and_then(|(file, _)| file.read_exact_at(&mut buf, at)) else {
                return false;
            };
            if buf.iter().any(|b| *b != 0) {
                ctl.failure_in(&self.name, "数据不对", format!("{} 偏移 {at} 从没写过,读出来不是零", self.name), &[("read.bin", buf.to_vec())]);
            }
        }
        true
    }

    // Snapshots.

    /// From here on every IO that returns is written down. All that returned before is in the model.
    pub fn record(&self) {
        self.log.lock().unwrap().clear();
        self.recording.store(true, SeqCst);
        self.wait_for_ops();
    }

    /// Until every IO that is under way now has returned.
    pub fn wait_for_ops(&self) {
        let seen: Vec<u64> = self.ops.iter().map(|op| op.load(SeqCst)).collect();
        for (op, seen) in self.ops.iter().zip(seen) {
            while seen % 2 == 1 && op.load(SeqCst) == seen {
                sleep_ms(1);
            }
        }
    }

    pub fn recorded(&self) -> Vec<Rec> {
        self.wait_for_ops();
        self.recording.store(false, SeqCst);
        self.wait_for_ops();
        std::mem::take(&mut *self.log.lock().unwrap())
    }

    // After the engine was gone.

    /// Find out which of the writes that did not return were done, and whether all that did are
    /// there. Nobody else is at the volume.
    pub fn recover(&self, ctl: &Ctl, why: Why, down: u64) -> Result<()> {
        // One that is up now, or the next one if it is not said to be yet.
        self.seen_epoch.store(ctl.engine.epoch() + u64::from(!ctl.engine.is_up()), Release);
        let volumes = ctl.engine.volumes_now();
        let volumes = volumes.map_err(|e| anyhow::anyhow!("list-volumes: {e}"))?;
        let there = volumes.iter().find(|v| v.name == self.name);
        let Some(there) = there else { bail!("{} 不见了", self.name) };
        if there.uuid != self.uuid || there.size != self.size {
            bail!("{} 变成了 {} 字节、{}(原来 {} 字节、{})", self.name, there.size, there.uuid, self.size, self.uuid);
        }
        self.has_new_device();
        let unsettled = self.model.unsettled(256);
        let trims: Vec<_> = std::mem::take(&mut *self.trims.lock().unwrap()).into();
        let settles = ctl.config.limits.trim_settles_secs * 1_000_000_000;
        let trims: Vec<(u64, u32)> = trims
            .into_iter()
            .filter(|(at, _, _)| at + settles > down)
            .flat_map(|(_, at, n)| (0..n).step_by(256).map(move |i| (at + u64::from(i), 256.min(n - i))))
            .collect();
        let last: Vec<(u64, u32)> = self.writes.iter().flat_map(|w| std::mem::take(&mut *w.lock().unwrap())).collect();
        self.retries.lock().unwrap().clear();
        let can_undo = why != Why::Stopped || !ctl.config.limits.strict_trims;
        self.for_each(&unsettled, |hand, at, n| self.settle(ctl, hand, at, n, can_undo));
        self.for_each(&trims, |hand, at, n| self.look_at_trims(ctl, hand, at, n, can_undo));
        self.for_each(&last, |hand, at, n| {
            // Ones that somebody else reports are no less wrong.
            if !self.check(ctl, hand, at, n) {
                self.unreadable(ctl, at, n);
            }
        });
        add(&ctl.counts.last_writes, last.len() as u64);
        self.base.store(ctl.new_base(), Release);
        Ok(())
    }

    /// Without a thread of its own any more, or not yet: read all of it and compare, however often
    /// the engine goes away meanwhile. False if the test ends before.
    pub fn check_whole(&self, ctl: &Ctl, threads: usize) -> Result<bool> {
        while !ctl.is_stopping() {
            if !ctl.engine.wait_up(Duration::from_secs(1)) {
                continue;
            }
            let epoch = ctl.engine.epoch();
            if self.seen_epoch.swap(epoch, AcqRel) != epoch {
                self.recover(ctl, Why::Killed, ctl.last_down.load(Acquire))?;
            }
            if self.check_all(ctl, threads) && ctl.engine.epoch() == epoch {
                return Ok(true);
            }
            sleep_ms(500);
        }
        Ok(false)
    }

    /// Put something else in the place of all that is known.
    pub fn becomes(&self, ctl: &Ctl, words: &[u32]) {
        for (word, new) in self.model.words().iter().zip(words) {
            word.store(*new, Release);
        }
        self.trims.lock().unwrap().clear();
        self.writes.iter().for_each(|w| w.lock().unwrap().clear());
        self.retries.lock().unwrap().clear();
        self.base.store(ctl.new_base(), Release);
        self.has_new_device();
        self.seen_epoch.store(ctl.engine.epoch(), Release);
    }

    fn unreadable(&self, ctl: &Ctl, at: u64, n: u32) {
        let place = self.place(at).0;
        ctl.failure_in(&self.name, "读不出来", format!("{} 块 {place} 起 {n} 块在引擎重启后读不出来", self.name), &[]);
    }

    fn for_each(&self, work: &[(u64, u32)], act: impl Fn(&mut Hand, u64, u32) + Sync) {
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for i in 0..16.min(work.len()) {
                let (next, act) = (&next, &act);
                s.spawn(move || {
                    let mut hand = Hand::new(i as u64);
                    while let Some((at, n)) = work.get(next.fetch_add(1, Relaxed)) {
                        // The pieces of the volume are not next to each other.
                        let (mut at, mut left) = (*at, *n);
                        while left > 0 {
                            let n = self.place(at).1.min(u64::from(left)) as u32;
                            act(&mut hand, at, n);
                            at += u64::from(n);
                            left -= n;
                        }
                    }
                });
            }
        });
    }

    fn read_now(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32) -> bool {
        let len = n as usize * self.block as usize;
        let mut result = Ok(());
        for _ in 0..20 {
            let files = self.files(hand);
            result = files.and_then(|(file, _)| file.read_exact_at(&mut hand.buf[..len], self.offset(at)));
            if result.is_ok() {
                break;
            }
            // The device may just have come.
            hand.files = None;
            sleep_ms(100);
        }
        if result.is_err() {
            self.unreadable(ctl, at, n);
        }
        result.is_ok()
    }

    /// Writes and TRIMs of which nobody knows whether they were done.
    fn settle(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32, can_undo: bool) {
        if !self.read_now(ctl, hand, at, n) {
            return;
        }
        let base = self.base.load(Acquire);
        let block = self.block as usize;
        for i in 0..u64::from(n) {
            let word = self.model.get(at + i);
            let (lba, _) = self.place(at + i);
            let data = &hand.buf[i as usize * block..][..block];
            let is = |version: u32| self.source.is(data, lba, version);
            let old = word & (VERSION | TRIMMED);
            let new = match word & STATE {
                WRITING => next(word, base),
                TRIMMING => word & VERSION | TRIMMED,
                _ => continue,
            };
            add(&ctl.counts.unsettled, 1);
            let settled = if is(reads_as(new)) {
                add(&ctl.counts.came_new, 1);
                new
            } else if is(reads_as(old)) {
                add(&ctl.counts.stayed_old, 1);
                old
            } else if can_undo && old & TRIMMED != 0 && is(old & VERSION) {
                add(&ctl.counts.trims_undone, 1);
                old & VERSION
            } else {
                let what = if word & STATE == WRITING { "写" } else { "TRIM" };
                let text = format!(
                    "{} 块 {lba}:引擎没了的时候正在{what},重启后既不是旧的(第 {} 版{})也不是新的(第 {} 版),是:{}",
                    self.name, old & VERSION, if old & TRIMMED != 0 { ",已 TRIM" } else { "" },
                    new & VERSION, self.source.explain(data, lba),
                );
                ctl.failure_in(&self.name, "数据不对", text, &[("read.bin", data.to_vec())]);
                old | BAD
            };
            self.model.set(at + i, settled);
        }
    }

    /// A TRIM is not in the log. A crash soon after it can bring the data back, but only that.
    fn look_at_trims(&self, ctl: &Ctl, hand: &mut Hand, at: u64, n: u32, can_undo: bool) {
        if !self.read_now(ctl, hand, at, n) {
            return;
        }
        let block = self.block as usize;
        for i in 0..u64::from(n) {
            let word = self.model.get(at + i);
            let data = &hand.buf[i as usize * block..][..block];
            if word & TRIMMED == 0 || word & STATE != IDLE || data.iter().all(|b| *b == 0) {
                continue;
            }
            let (lba, _) = self.place(at + i);
            if can_undo && self.source.is(data, lba, word & VERSION) {
                add(&ctl.counts.trims_undone, 1);
                self.model.set(at + i, word & VERSION);
                continue;
            }
            let text = format!(
                "{} 块 {lba} 已 TRIM(之前是第 {} 版),引擎重启后读到:{}",
                self.name, word & VERSION, self.source.explain(data, lba)
            );
            ctl.failure_in(&self.name, "数据不对", text, &[("read.bin", data.to_vec())]);
            self.model.set(at + i, word | BAD);
        }
    }
}

/// Make the volume and start nothing yet.
pub fn create(ctl: &Ctl, config: &VolumeConfig, seed: u64) -> std::result::Result<Vol, Failed> {
    let size = (config.size_gib * (1u64 << 30) as f64) as u64 / PIECE_BYTES * PIECE_BYTES;
    ctl.engine.command(&format!("create-volume {} {size} {}", config.name, config.compression))?;
    let there = ctl.engine.volumes()?.into_iter().find(|v| v.name == config.name);
    let there = there.ok_or_else(|| Failed::Refused(format!("{} 建好了,列表里却没有", config.name)))?;
    Vol::new(ctl, config, &there.uuid, seed, None).map_err(|e| Failed::Refused(format!("{e:#}")))
}

pub fn start(ctl: &Arc<Ctl>, vol: &Arc<Vol>, sweeps: bool) -> Vec<std::thread::JoinHandle<()>> {
    let named = |name: String| std::thread::Builder::new().name(name);
    let mut threads: Vec<_> = (0..vol.load.threads)
        .map(|i| {
            let (vol, ctl) = (vol.clone(), ctl.clone());
            named(format!("{}-{i}", vol.name)).spawn(move || vol.worker(ctl, i)).unwrap()
        })
        .collect();
    if sweeps {
        let (vol, ctl) = (vol.clone(), ctl.clone());
        threads.push(named(format!("{}-sweep", vol.name)).spawn(move || vol.sweeper(ctl)).unwrap());
    }
    threads
}
