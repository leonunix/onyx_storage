//! LV2 write payloads, recycled instead of round-tripping through jemalloc
//! (`payload-pool`).
//!
//! A host write's payload is allocated on a ublk io worker and freed on
//! whichever thread drops its last reference — almost always a flusher thread,
//! after `mark_flushed`. A 16-32 KiB payload plus the 16-byte `Arc` header lands
//! in jemalloc's LARGE classes (20-40 KiB; 32 KiB → 40 KiB is past `tcache_max`),
//! and because the frees happen elsewhere the io worker's tcache for those
//! classes is always empty: every write paid `pac_alloc_real`'s extent search.
//! nvme-box 2026-10-14 (ledger `as1`, LBR): 48 % of the io workers' remaining
//! allocator samples were that one allocation.
//!
//! [`Payload`] is an `Arc<[u8]>` whose last drop, when it holds the only
//! reference, hands the allocation to a bounded per-length free list instead of
//! the allocator; [`Payload::new_filled`] / [`Payload::copy_from`] take from it
//! first. Every producer overwrites all of the bytes, so a recycled buffer's
//! old content is never visible. Off = allocate and free as before.
//!
//! Concurrency: one `parking_lot::Mutex<VecDeque>` per length class, held for
//! a push or a pop only. It is a STACK: a take gets the most recently freed
//! buffer, the one most likely still in cache, and a full class drops its
//! OLDEST buffer to make room. The first version was a FIFO channel holding up
//! to 256 MiB, so every take returned the coldest buffer in the pool: nvme-box
//! 2026-10-14 (`ppb1` / `pp1` / `pp2`) — allocator CPU −0.36, but the kernel's
//! copy into the payload, the LV3 writer and CPU/GiB all got slower, and MiB/s
//! fell 3.5-7.9 % in 3 of 3 pairs. A recycled `Arc` is always unique (no clone,
//! no `Weak` — this module never makes one), so the taker writes through
//! `Arc::get_mut`.

use std::collections::VecDeque;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use crate::error::OnyxResult;
use crate::types::BLOCK_SIZE;

/// Lengths pooled: whole blocks, 1..=this many. 64 blocks = 256 KiB covers
/// every write of the 4-32 KiB mix several times over; a larger payload is
/// allocated and freed as before.
const MAX_POOLED_BLOCKS: usize = 64;
/// Bytes one length class may hold. Small on purpose: what is kept should
/// still be warm when it is taken (2 MiB = 64 x 32 KiB, 512 x 4 KiB).
const CLASS_BYTES: usize = 2 * 1024 * 1024;
/// Slots a class keeps even for the largest lengths.
const MIN_CLASS_SLOTS: usize = 4;

/// Default on. nvme-box 2026-10-14, QD256 randrw 70/30 4k-32k (read-scratch and
/// chunklet-scratch on in both arms): same-engine perf bracket (`ppb2`, B1 A1
/// B2 A2): engine allocator CPU 2.16 / 2.15 → 1.94 / 1.90 (io workers 0.20 →
/// 0.10, compress −0.07, coalesce −0.05), hits ~95 %, the io workers' kernel
/// copy per IO unchanged (8.9 / 9.3 vs 9.1 / 8.7 µs). Two one-process A/Bs
/// (`pp3`, `pp4`, 6 × 180 s each), each off segment against its neighbouring
/// on segments: MiB/s +0.6 / −2.4 / +3.0 and +0.6 / −0.6 / −2.0 % off (inside
/// spread); ublk write worker time lower on in 6 of 6, CPU/GiB in 5 of 6.
static PAYLOAD_POOL: AtomicBool = AtomicBool::new(true);

pub fn payload_pool_enabled() -> bool {
    PAYLOAD_POOL.load(Ordering::Relaxed)
}

/// Flip in a running engine (IPC `payload-pool`). Safe at any moment: a
/// payload's provenance does not matter to its drop, and buffers already in
/// the free lists stay there (bounded) until taken.
pub fn set_payload_pool_enabled(enabled: bool) {
    PAYLOAD_POOL.store(enabled, Ordering::Relaxed);
}

/// Since process start: takes served from a free list, takes that allocated,
/// payloads recycled on drop, and the oldest buffers dropped from a full class
/// to make room.
#[derive(Debug, Clone, Copy, Default)]
pub struct PayloadPoolStats {
    pub hits: u64,
    pub misses: u64,
    pub recycled: u64,
    pub evicted: u64,
    pub pooled_bytes: u64,
}

#[repr(align(64))]
#[derive(Default)]
struct Counter(AtomicU64);

static HITS: Counter = Counter(AtomicU64::new(0));
static MISSES: Counter = Counter(AtomicU64::new(0));
static RECYCLED: Counter = Counter(AtomicU64::new(0));
static EVICTED: Counter = Counter(AtomicU64::new(0));

pub fn payload_pool_stats() -> PayloadPoolStats {
    PayloadPoolStats {
        hits: HITS.0.load(Ordering::Relaxed),
        misses: MISSES.0.load(Ordering::Relaxed),
        recycled: RECYCLED.0.load(Ordering::Relaxed),
        evicted: EVICTED.0.load(Ordering::Relaxed),
        pooled_bytes: pool().bytes.load(Ordering::Relaxed) as u64,
    }
}

#[repr(align(64))]
struct Class {
    stack: Mutex<VecDeque<Arc<[u8]>>>,
    slots: usize,
}

struct Pool {
    classes: Box<[Class]>,
    bytes: AtomicUsize,
}

fn pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| Pool {
        classes: (1..=MAX_POOLED_BLOCKS)
            .map(|blocks| Class {
                stack: Mutex::new(VecDeque::new()),
                slots: (CLASS_BYTES / (blocks * BLOCK_SIZE as usize)).max(MIN_CLASS_SLOTS),
            })
            .collect(),
        bytes: AtomicUsize::new(0),
    })
}

fn class_of(len: usize) -> Option<usize> {
    let bs = BLOCK_SIZE as usize;
    (len != 0 && len.is_multiple_of(bs) && len / bs <= MAX_POOLED_BLOCKS).then(|| len / bs - 1)
}

/// The most recently freed unique `Arc` of `len` bytes, if the pool is on and
/// has one.
fn take(len: usize) -> Option<Arc<[u8]>> {
    if !payload_pool_enabled() {
        return None;
    }
    let class = class_of(len)?;
    let pool = pool();
    let taken = pool.classes[class].stack.lock().pop_back();
    match taken {
        Some(arc) => {
            pool.bytes.fetch_sub(len, Ordering::Relaxed);
            HITS.0.fetch_add(1, Ordering::Relaxed);
            Some(arc)
        }
        None => {
            MISSES.0.fetch_add(1, Ordering::Relaxed);
            None
        }
    }
}

/// Keep `arc` for a later take, or free it.
fn give(mut arc: Arc<[u8]>) {
    if !payload_pool_enabled() {
        return;
    }
    // Cheap test first: a clone still alive elsewhere means this is not the
    // last reference, and `get_mut` (a CAS on the weak count) is not needed.
    if Arc::strong_count(&arc) != 1 || Arc::get_mut(&mut arc).is_none() {
        return;
    }
    let len = arc.len();
    let Some(class) = class_of(len) else {
        return;
    };
    let pool = pool();
    let class = &pool.classes[class];
    // The evicted buffer is freed after the lock is released.
    let evicted = {
        let mut stack = class.stack.lock();
        let evicted = if stack.len() >= class.slots {
            stack.pop_front()
        } else {
            None
        };
        stack.push_back(arc);
        evicted
    };
    RECYCLED.0.fetch_add(1, Ordering::Relaxed);
    if evicted.is_some() {
        EVICTED.0.fetch_add(1, Ordering::Relaxed);
    } else {
        pool.bytes.fetch_add(len, Ordering::Relaxed);
    }
    drop(evicted);
}

/// An LV2 write payload: shared, immutable bytes whose last drop recycles the
/// allocation (see the module docs).
pub struct Payload(ManuallyDrop<Arc<[u8]>>);

impl Payload {
    /// `len` bytes written by `fill`, which must initialise all of them when it
    /// returns `Ok` (a recycled buffer's old bytes are exactly as visible as an
    /// uninitialised one's would be).
    pub fn new_filled(
        len: usize,
        fill: impl FnOnce(&mut [MaybeUninit<u8>]) -> OnyxResult<()>,
    ) -> OnyxResult<Self> {
        if let Some(mut arc) = take(len) {
            let bytes = Arc::get_mut(&mut arc).expect("a pooled payload has no other owner");
            // SAFETY: `[u8]` and `[MaybeUninit<u8>]` have one layout; `fill`
            // only writes initialised bytes, so the slice stays initialised.
            let dst = unsafe { &mut *(bytes as *mut [u8] as *mut [MaybeUninit<u8>]) };
            fill(dst)?;
            return Ok(Self::wrap(arc));
        }
        let mut uninit = Arc::<[u8]>::new_uninit_slice(len);
        let dst = Arc::get_mut(&mut uninit).expect("a fresh Arc has no other owner");
        fill(dst)?;
        // SAFETY: `fill` returned Ok, so it wrote all `len` bytes.
        Ok(Self::wrap(unsafe { uninit.assume_init() }))
    }

    /// A copy of `bytes`.
    pub fn copy_from(bytes: &[u8]) -> Self {
        if let Some(mut arc) = take(bytes.len()) {
            Arc::get_mut(&mut arc)
                .expect("a pooled payload has no other owner")
                .copy_from_slice(bytes);
            return Self::wrap(arc);
        }
        Self::wrap(Arc::from(bytes))
    }

    fn wrap(arc: Arc<[u8]>) -> Self {
        Self(ManuallyDrop::new(arc))
    }

    /// Live references to these bytes (diagnostics and tests).
    pub fn ref_count(this: &Self) -> usize {
        Arc::strong_count(&this.0)
    }

    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        Arc::ptr_eq(&a.0, &b.0)
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        // SAFETY: taken exactly once, here; `self.0` is never used again.
        let arc = unsafe { ManuallyDrop::take(&mut self.0) };
        give(arc);
    }
}

impl Clone for Payload {
    fn clone(&self) -> Self {
        Self::wrap(Arc::clone(&self.0))
    }
}

impl Deref for Payload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for Payload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Payload({} bytes)", self.0.len())
    }
}

impl From<Vec<u8>> for Payload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::wrap(Arc::from(bytes))
    }
}

impl From<&[u8]> for Payload {
    fn from(bytes: &[u8]) -> Self {
        Self::copy_from(bytes)
    }
}

impl From<Arc<[u8]>> for Payload {
    fn from(arc: Arc<[u8]>) -> Self {
        Self::wrap(arc)
    }
}

/// Serialises the in-crate tests that flip the process-wide switch.
#[cfg(test)]
pub(crate) static SWITCH_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;

    use super::SWITCH_TEST_LOCK as SWITCH;

    const BS: usize = BLOCK_SIZE as usize;

    #[test]
    fn last_drop_recycles_and_take_overwrites_everything() {
        let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        set_payload_pool_enabled(true);
        // A length no other test uses, so only this test touches its class.
        // (The global counters are shared with every test running while the
        // switch is on, so the checks below go by buffer identity.)
        let len = 37 * BS;
        let a = Payload::copy_from(&vec![0xAA; len]);
        let b = a.clone();
        let ptr = a.as_ptr();
        drop(a);
        assert_eq!(Payload::ref_count(&b), 1);
        let x = Payload::copy_from(&vec![0xBB; len]);
        assert_ne!(x.as_ptr(), ptr, "a clone is alive: not recycled yet");
        drop(x);
        drop(b);

        let hits = payload_pool_stats().hits;
        let c = Payload::new_filled(len, |dst| {
            for (i, byte) in dst.iter_mut().enumerate() {
                byte.write(i as u8);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(c.as_ptr(), ptr, "the most recently freed buffer comes back");
        assert!(c.iter().enumerate().all(|(i, &b)| b == i as u8));
        assert!(payload_pool_stats().hits > hits);

        let d = Payload::copy_from(&vec![0x5A; len]);
        assert!(d.iter().all(|&b| b == 0x5A));
        drop((c, d));
        set_payload_pool_enabled(true);
    }

    #[test]
    fn off_never_pools_and_odd_lengths_are_never_pooled() {
        let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        set_payload_pool_enabled(false);
        let before = payload_pool_stats();
        drop(Payload::copy_from(&[1u8; BS]));
        let p = Payload::copy_from(&[2u8; BS]);
        assert_eq!(&p[..4], &[2, 2, 2, 2]);
        assert_eq!(payload_pool_stats().recycled, before.recycled);
        assert_eq!(payload_pool_stats().hits, before.hits);

        // Lengths that are never pooled. Checked through `class_of`: with the
        // switch on, other tests in this process drop pooled payloads too, so
        // the global counters would not be ours to compare.
        assert_eq!(class_of(100), None);
        assert_eq!(class_of((MAX_POOLED_BLOCKS + 1) * BS), None);
        assert_eq!(class_of(0), None);
        assert_eq!(class_of(BS), Some(0));
        assert_eq!(
            class_of(MAX_POOLED_BLOCKS * BS),
            Some(MAX_POOLED_BLOCKS - 1)
        );
        set_payload_pool_enabled(true);
    }

    #[test]
    fn a_full_class_keeps_the_newest_and_hands_them_out_newest_first() {
        let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        set_payload_pool_enabled(true);
        // A length no other test uses; its class keeps max(4, 2 MiB / len) = 8.
        let len = 61 * BS;
        let slots = pool().classes[class_of(len).unwrap()].slots;
        assert_eq!(slots, 8);
        let live: Vec<Payload> = (0..slots + 2)
            .map(|i| Payload::copy_from(&vec![i as u8; len]))
            .collect();
        let ptrs: Vec<*const u8> = live.iter().map(|p| p.as_ptr()).collect();
        drop(live); // dropped in order: the first two are evicted
        let taken: Vec<Payload> = (0..slots)
            .map(|_| Payload::copy_from(&vec![0xEE; len]))
            .collect();
        let expected: Vec<*const u8> = ptrs[2..].iter().rev().copied().collect();
        let got: Vec<*const u8> = taken.iter().map(|p| p.as_ptr()).collect();
        assert_eq!(got, expected);
        assert!(taken.iter().all(|p| p.iter().all(|&b| b == 0xEE)));
        drop(taken);
        set_payload_pool_enabled(true);
    }

    #[test]
    fn failed_fill_does_not_publish_and_payloads_cross_threads() {
        let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
        set_payload_pool_enabled(true);
        let len = 41 * BS;
        drop(Payload::copy_from(&vec![9u8; len]));
        let err = Payload::new_filled(len, |_| Err(crate::error::OnyxError::Config("x".into())));
        assert!(err.is_err());
        // Allocated on this thread, last dropped on another, taken back here.
        let p = Payload::copy_from(&vec![7u8; len]);
        let ptr = p.as_ptr();
        let q = p.clone();
        std::thread::spawn(move || drop(q)).join().unwrap();
        std::thread::spawn(move || drop(p)).join().unwrap();
        let r = Payload::copy_from(&vec![8u8; len]);
        assert_eq!(r.as_ptr(), ptr, "freed on another thread, taken back here");
        assert!(r.iter().all(|&b| b == 8));
        set_payload_pool_enabled(true);
    }
}
