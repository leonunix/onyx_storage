//! Per-thread reusable `Vec`s for the host read path (`read-scratch`).
//!
//! A 4-32 KiB host read used to build ~40 short-lived `Vec`s between the LV2
//! buffer probe and the device submit, on the ublk io worker, inside the read's
//! latency. nvme-box 2026-10-14 (ledger `as0`, LBR): the onyx read path owned
//! ~44 % of the io workers' allocator samples, and 14.8 points of the zone
//! manager's 20.7 were `realloc` — `Vec::new()` + `push` growing 4 → 8.
//!
//! Each consumer keeps one [`ScratchSet`] per thread in a `thread_local!`
//! `Cell` and takes it for the length of one call ([`Scratch::take`]); the
//! guard clears it and puts it back on drop. Capacity is kept, contents never
//! are: a set at rest is always empty, so nothing (no hazard guard, no borrow)
//! outlives the call that pushed it. A nested take on the same thread finds the
//! cell holding an empty default set and runs on that — correct; whichever of
//! the two is returned last is the one the thread keeps.
//!
//! A `Vec` whose element borrows from one call (`&'a mut [u8]` pieces of the
//! host buffer) is stored as `Vec<X<'static>>` and retyped on the way in and
//! out with [`recycle_vec`]; it is empty whenever it is stored.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::LocalKey;

/// Off = every take is a fresh, empty set dropped at the end of its call: the
/// allocation pattern from before the scratch existed (the consumers keep the
/// old `with_capacity` hints and push growth for that arm).
///
/// Default on. nvme-box 2026-10-14, QD256 randrw 70/30 4k-32k: same-engine perf
/// bracket (`rsb1`, B1 A1 B2 A2): io-worker allocator CPU 0.93 / 0.86 → 0.48 /
/// 0.49 (−0.41 CPU, −46 %), 12.7 / 14.2 → 7.3 µs per IO; the read path's other
/// symbols, chunklet and metadb unchanged. One-process A/B (`rs1`, 6 × 180 s),
/// each off segment against its neighbouring on segments: MiB/s −0.8 / −0.3 /
/// +1.5 %, read latency +1.2 / −0.1 / −0.5 % (inside spread), ublk `rd worker`
/// µs/op +0.6 / +2.8 / +2.7 % off; engine CPU flat.
static READ_SCRATCH: AtomicBool = AtomicBool::new(true);

pub fn read_scratch_enabled() -> bool {
    READ_SCRATCH.load(Ordering::Relaxed)
}

pub fn set_read_scratch_enabled(enabled: bool) {
    READ_SCRATCH.store(enabled, Ordering::Relaxed);
}

/// Per-thread-slot `(pooled, fresh)` take counts — the knob's self-proof. Slots
/// so the count is not one more line every io worker writes on every read.
#[repr(align(64))]
struct TakeSlot {
    pooled: AtomicU64,
    fresh: AtomicU64,
}

const TAKE_SLOTS: usize = 64;
static TAKE_COUNTS: [TakeSlot; TAKE_SLOTS] = [const {
    TakeSlot {
        pooled: AtomicU64::new(0),
        fresh: AtomicU64::new(0),
    }
}; TAKE_SLOTS];

thread_local! {
    static TAKE_SLOT: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % TAKE_SLOTS
    };
}

fn note_take(pooled: bool) {
    let slot = &TAKE_COUNTS[TAKE_SLOT.with(|s| *s)];
    if pooled {
        slot.pooled.fetch_add(1, Ordering::Relaxed);
    } else {
        slot.fresh.fetch_add(1, Ordering::Relaxed);
    }
}

/// Since process start: `(pooled, fresh)` scratch takes. `pooled` moves only
/// under `on`; `fresh` under `off` (and for the rare nested call under `on`).
pub fn read_scratch_stats() -> (u64, u64) {
    TAKE_COUNTS.iter().fold((0, 0), |(p, f), slot| {
        (
            p + slot.pooled.load(Ordering::Relaxed),
            f + slot.fresh.load(Ordering::Relaxed),
        )
    })
}

/// A consumer's per-thread set of scratch `Vec`s.
pub trait ScratchSet: Default + 'static {
    /// Empty every `Vec`, keeping its capacity.
    fn clear(&mut self);
}

/// One call's use of a thread's [`ScratchSet`].
pub struct Scratch<S: ScratchSet> {
    home: Option<&'static LocalKey<Cell<S>>>,
    set: S,
}

impl<S: ScratchSet> Scratch<S> {
    /// This thread's set when `read-scratch` is on, else a fresh one.
    pub fn take(home: &'static LocalKey<Cell<S>>) -> Self {
        if read_scratch_enabled() {
            if let Ok(set) = home.try_with(Cell::take) {
                note_take(true);
                return Self {
                    home: Some(home),
                    set,
                };
            }
        }
        note_take(false);
        Self {
            home: None,
            set: S::default(),
        }
    }

    /// Whether this set goes back to the thread on drop. A consumer whose off
    /// arm must keep an older call shape branches on this.
    pub fn pooled(&self) -> bool {
        self.home.is_some()
    }
}

impl<S: ScratchSet> std::ops::Deref for Scratch<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.set
    }
}

impl<S: ScratchSet> std::ops::DerefMut for Scratch<S> {
    fn deref_mut(&mut self) -> &mut S {
        &mut self.set
    }
}

impl<S: ScratchSet> Drop for Scratch<S> {
    fn drop(&mut self) {
        if let Some(home) = self.home {
            self.set.clear();
            let set = std::mem::take(&mut self.set);
            let _ = home.try_with(|cell| cell.set(set));
        }
    }
}

/// `v`'s allocation as an empty `Vec<U>`, for element types that differ only in
/// a lifetime (see the module docs).
pub fn recycle_vec<T, U>(mut v: Vec<T>) -> Vec<U> {
    const {
        assert!(
            std::mem::size_of::<T>() == std::mem::size_of::<U>()
                && std::mem::align_of::<T>() == std::mem::align_of::<U>()
        )
    };
    v.clear();
    let mut v = std::mem::ManuallyDrop::new(v);
    // SAFETY: `v` is empty, so no `T` is ever read as a `U`, and `T` and `U`
    // share size and alignment, so the allocation's layout (`capacity * size`,
    // `align`) is the same under either type and `Vec<U>` frees it correctly.
    unsafe { Vec::from_raw_parts(v.as_mut_ptr().cast::<U>(), 0, v.capacity()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Set {
        nums: Vec<u64>,
        pieces: Vec<&'static mut [u8]>,
    }

    impl ScratchSet for Set {
        fn clear(&mut self) {
            self.nums.clear();
            self.pieces.clear();
        }
    }

    thread_local! {
        static SET: Cell<Set> = Cell::new(Set::default());
    }

    #[test]
    fn pooled_set_keeps_capacity_never_contents() {
        set_read_scratch_enabled(true);
        {
            let mut s = Scratch::take(&SET);
            assert!(s.pooled());
            s.nums.extend(0..100);
            // Nested take on the same thread: the cell's empty default set.
            let inner = Scratch::take(&SET);
            assert_eq!(inner.nums.capacity(), 0);
            drop(inner);
            // `s` is returned after `inner`, so its capacity is what stays.
        }
        let s = Scratch::take(&SET);
        assert!(s.pooled());
        assert!(s.nums.is_empty());
        assert!(s.nums.capacity() >= 100);
        drop(s);

        set_read_scratch_enabled(false);
        let s = Scratch::take(&SET);
        assert!(!s.pooled());
        assert_eq!(s.nums.capacity(), 0);
        drop(s);
        set_read_scratch_enabled(true);
        let (pooled, fresh) = read_scratch_stats();
        assert!(pooled >= 3 && fresh >= 1);
    }

    #[test]
    fn recycle_vec_retypes_borrowed_elements_and_keeps_capacity() {
        let mut stored: Vec<&'static mut [u8]> = Vec::new();
        let cap;
        {
            let mut buf = vec![0u8; 64];
            let mut pieces: Vec<&mut [u8]> = recycle_vec(std::mem::take(&mut stored));
            let (a, b) = buf.split_at_mut(32);
            pieces.push(a);
            pieces.push(b);
            pieces[1][0] = 7;
            cap = pieces.capacity();
            stored = recycle_vec(pieces);
            assert_eq!(buf[32], 7);
        }
        assert!(stored.is_empty());
        assert_eq!(stored.capacity(), cap);
    }
}
