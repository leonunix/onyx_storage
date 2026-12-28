//! What each block of a volume should have in it, in 32 bits of memory that outlives this process.
//!
//! A write takes the blocks it goes to for itself first. Until it returns they have either what
//! was there or what it writes, and nobody else writes to them. When the engine dies meanwhile,
//! or the write fails, they stay like that until someone looks which one it is.

use std::fs::OpenOptions;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering::*};

use anyhow::{Context, Result};

pub const VERSION: u32 = (1 << 29) - 1;
/// It reads as zeros; the version is what it had before.
pub const TRIMMED: u32 = 1 << 29;
pub const STATE: u32 = 3 << 30;
pub const IDLE: u32 = 0;
pub const WRITING: u32 = 1 << 30;
pub const TRIMMING: u32 = 2 << 30;
/// Known to be wrong and reported. Not looked at any more.
pub const BAD: u32 = 3 << 30;

/// Versions between two crashes. Those after a crash, a restore or a clone do not come up
/// anywhere before it, so that what comes back from an earlier life is not taken for new.
pub const PER_EPOCH: u32 = 4096;

pub fn next(word: u32, base: u32) -> u32 {
    ((word & VERSION) + 1).max(base)
}

/// What a block with this word reads as, if nothing is under way: a version, 0 for zeros.
pub fn reads_as(word: u32) -> u32 {
    if word & TRIMMED != 0 { 0 } else { word & VERSION }
}

pub struct Model {
    at: *mut AtomicU32,
    len: usize,
}

unsafe impl Send for Model {}
unsafe impl Sync for Model {}

impl Model {
    /// The file is made if there is none, of blocks that were never written.
    pub fn open(path: &Path, blocks: u64) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path);
        let file = file.with_context(|| format!("open {}", path.display()))?;
        file.set_len(blocks * 4)?;
        let len = blocks as usize;
        let at = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len * 4,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if at == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("mmap");
        }
        Ok(Self { at: at.cast(), len })
    }

    pub fn words(&self) -> &[AtomicU32] {
        unsafe { std::slice::from_raw_parts(self.at, self.len) }
    }

    pub fn len(&self) -> u64 {
        self.len as u64
    }

    pub fn get(&self, at: u64) -> u32 {
        self.words()[at as usize].load(Acquire)
    }

    pub fn set(&self, at: u64, word: u32) {
        self.words()[at as usize].store(word, Release);
    }

    pub fn range(&self, at: u64, n: u32) -> &[AtomicU32] {
        &self.words()[at as usize..][..n as usize]
    }

    /// Take these blocks. Returns what they were, or nothing if one of them is not free.
    pub fn take(&self, at: u64, n: u32, state: u32) -> Option<Vec<u32>> {
        let words = self.range(at, n);
        let mut had = Vec::with_capacity(words.len());
        for word in words {
            let now = word.load(Acquire);
            if now & STATE == IDLE && word.compare_exchange(now, now | state, AcqRel, Acquire).is_ok() {
                had.push(now);
                continue;
            }
            for (word, had) in words.iter().zip(had) {
                word.store(had, Release);
            }
            return None;
        }
        Some(had)
    }

    /// The write that took them has returned, and wrote `versions`.
    pub fn wrote(&self, at: u64, versions: &[u32]) {
        for (word, version) in self.range(at, versions.len() as u32).iter().zip(versions) {
            word.store(*version, Release);
        }
    }

    pub fn trimmed(&self, at: u64, n: u32) {
        for word in self.range(at, n) {
            word.store(word.load(Acquire) & VERSION | TRIMMED, Release);
        }
    }

    /// Runs of blocks that are not idle, no longer than `most`.
    pub fn unsettled(&self, most: u32) -> Vec<(u64, u32)> {
        let mut runs: Vec<(u64, u32)> = Vec::new();
        for (at, word) in self.words().iter().enumerate() {
            let state = word.load(Acquire) & STATE;
            if state != WRITING && state != TRIMMING {
                continue;
            }
            match runs.last_mut() {
                Some((start, n)) if *start + u64::from(*n) == at as u64 && *n < most => *n += 1,
                _ => runs.push((at as u64, 1)),
            }
        }
        runs
    }

    pub fn copy(&self) -> Vec<u32> {
        self.words().iter().map(|word| word.load(Acquire)).collect()
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.at.cast(), self.len * 4) };
    }
}

/// The versions that a block can have had while it was read, 0 for zeros. `before` and `after`
/// are what the model said at the begin and at the end of the read. `lazy`: what was trimmed may
/// still be there.
pub fn possible(before: u32, after: u32, base: u32, trims: bool, lazy: bool, out: &mut Vec<u32>) {
    out.clear();
    out.push(reads_as(before));
    if lazy && (before | after) & TRIMMED != 0 {
        out.extend([before & VERSION, after & VERSION]);
    }
    if before == after && before & STATE == IDLE {
        return;
    }
    let mut version = before & VERSION;
    let last = after & VERSION;
    while version != last && out.len() < 64 {
        version = next(version, base);
        out.push(version);
        if version > last {
            break;
        }
    }
    if (before | after) & STATE == WRITING || after & STATE == WRITING || before & STATE == WRITING {
        out.push(next(last, base));
    }
    if trims {
        out.push(0);
    }
    out.sort_unstable();
    out.dedup();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(blocks: u64) -> Model {
        let path = std::env::temp_dir().join(format!("lr-model-{}-{blocks}", std::process::id()));
        let model = Model::open(&path, blocks).unwrap();
        std::fs::remove_file(path).unwrap();
        model
    }

    #[test]
    fn blocks_are_taken_all_or_none() {
        let model = model(100);
        assert_eq!(model.take(10, 5, WRITING), Some(vec![0; 5]));
        assert_eq!(model.take(8, 3, WRITING), None);
        assert_eq!(model.take(14, 3, TRIMMING), None);
        assert_eq!(model.get(8), 0);
        assert_eq!(model.get(15), 0);
        assert_eq!(model.unsettled(100), vec![(10, 5)]);
        assert_eq!(model.unsettled(3), vec![(10, 3), (13, 2)]);
        model.wrote(10, &[1, 2, 3, 4, 5]);
        assert_eq!(model.take(12, 1, TRIMMING), Some(vec![3]));
        model.trimmed(12, 1);
        assert_eq!(model.get(12), 3 | TRIMMED);
        assert_eq!(reads_as(model.get(12)), 0);
        assert_eq!(next(model.get(12), 0), 4);
        assert_eq!(next(model.get(12), 4096), 4096);
        assert!(model.unsettled(9).is_empty());
    }

    #[test]
    fn reads_next_to_writes() {
        let mut out = Vec::new();
        let mut is = |before, after, base, trims| {
            possible(before, after, base, trims, false, &mut out);
            out.clone()
        };
        assert_eq!(is(5, 5, 0, true), [5]);
        assert_eq!(is(5 | TRIMMED, 5 | TRIMMED, 0, true), [0]);
        assert_eq!(is(5, 5 | WRITING, 0, false), [5, 6]);
        assert_eq!(is(5 | WRITING, 6, 0, false), [5, 6, 7]);
        assert_eq!(is(5, 8, 0, false), [5, 6, 7, 8]);
        assert_eq!(is(5, 101 | WRITING, 100, false), [5, 100, 101, 102]);
        assert_eq!(is(5, 5 | TRIMMING, 0, true), [0, 5]);
        assert_eq!(is(5 | TRIMMED | WRITING, 5 | TRIMMED | WRITING, 0, true), [0, 6]);
        possible(5 | TRIMMED, 5 | TRIMMED, 0, true, true, &mut out);
        assert_eq!(out, [0, 5, 5]);
    }
}
