//! Meta-LD device path: metadb's whole persistent surface on a chunklet meta
//! LogicalDisk (RAID10), so a single disk failure no longer bricks the metadata.
//!
//! # Layout (all offsets 4 KiB-aligned, self-described by the OMET superblock)
//!
//! ```text
//! block 0          OMET superblock (magic, instance UUID, region offsets)
//! [4 KiB, +4 MiB)  volume-catalog slot A   ┐ A/B generational slots replace the
//! [+4 MiB, +8 MiB) volume-catalog slot B   ┘ host-FS tmp+rename atomic_write
//! [+8 MiB, +J)     lifecycle-journal ring  (metadb RingJournal window)
//! [+J, capacity)   page window             (metadb BlockPageDevice window)
//! ```
//!
//! `onyx` owns the superblock + catalog slots; metadb only ever sees the two
//! windows (page window, journal ring), addressed from 0. All device IO on this
//! path is synchronous batched writes + `flush` — io_uring lives inside chunklet.
//!
//! # Copies
//!
//! The LD is a mirror, and which of its copies a read gets nobody knows: if one is
//! damaged, the other one is good. So whatever has a checksum looks at all of them
//! and makes them the same: metadb for its windows, this module for the superblock
//! and the catalog slots.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rayon::{ThreadPool, ThreadPoolBuilder};

use onyx_metadb::copies::Versions;
use onyx_metadb::{
    BlockPageDevice, ChooseCopy, Config as MetaDbConfig, Db, JournalDevice, MetaDbError,
    PageBlockIo, PageDevice, Settled, RING_BLOCK_SIZE,
};

use onyx_chunklet::ld::LogicalDisk;

use crate::error::{OnyxError, OnyxResult};
use crate::io::block_backend::{BackendSlice, BlockBackend, ChunkletBackend};

use super::catalog::VolumeCatalog;

// ─────────────────────────── layout constants ───────────────────────────

const OMET_MAGIC: u32 = 0x4F4D_4554; // "OMET"
const OMET_VERSION: u32 = 1;
const OMET_HEADER_SIZE: usize = 128;
const SB_BYTES: u64 = 4096;
const CATALOG_SLOT_BYTES: u64 = 4 * 1024 * 1024;
const CATALOG_A_OFF: u64 = SB_BYTES;
const CATALOG_B_OFF: u64 = CATALOG_A_OFF + CATALOG_SLOT_BYTES;
const JOURNAL_OFF: u64 = CATALOG_B_OFF + CATALOG_SLOT_BYTES; // 4 KiB + 8 MiB
const FLAG_METADB_INIT: u64 = 1 << 0;
const MIN_JOURNAL_BYTES: u64 = 1024 * 1024; // 256 ring blocks
const MAX_JOURNAL_BYTES: u64 = 1024 * 1024 * 1024; // plan D5 production size
/// Read batches stay large to amortise recovery/prewarm submissions.
const MAX_DEVICE_READ_BYTES: usize = 4 * 1024 * 1024;
/// Keep one page-write scheduling ticket to at most 256 4 KiB page operations.
/// Page IDs may be sparse, so chunklet remains responsible for block-granular
/// per-PD admission and completion refill after it expands the logical batch.
const MAX_DEVICE_WRITE_BYTES: usize = 1024 * 1024;
/// Aggregate page-write workers shared by every concurrent L2P/RC caller.
/// Chunklet's io_uring backend owns one ring per worker, so this also bounds
/// rings used by split page writes; small single-ticket writes retain their
/// latency-oriented caller fast path.
///
/// Overridable with `meta.page_write_workers`: see that knob for what more and
/// fewer of them do.
const MAX_PARALLEL_DEVICE_WRITES: usize = 8;
/// Upper bound on `meta.page_write_workers`. Each worker is an io_uring, so a
/// fat-fingered value costs kernel memory and file descriptors, not just
/// threads.
const MAX_CONFIGURED_PAGE_WRITE_WORKERS: usize = 256;

/// Resolve `meta.page_write_workers`: `0` = compiled default, anything else
/// clamped into `1..=MAX_CONFIGURED_PAGE_WRITE_WORKERS`.
fn page_write_workers(configured: usize) -> usize {
    match configured {
        0 => MAX_PARALLEL_DEVICE_WRITES,
        n => n.min(MAX_CONFIGURED_PAGE_WRITE_WORKERS),
    }
}

/// Volume-catalog A/B slot header: `generation(8) | payload_len(4) | crc32(4)`.
const CATALOG_SLOT_HEADER: usize = 16;

fn align_up(x: u64, a: u64) -> u64 {
    (x + a - 1) & !(a - 1)
}

fn meta_err(e: OnyxError) -> MetaDbError {
    MetaDbError::Io(std::io::Error::other(e.to_string()))
}

fn onyx_err(e: MetaDbError) -> OnyxError {
    OnyxError::MetaDb(e)
}

/// `BlockBackend::settle_copies` as metadb wants it.
fn settle_copies(
    device: &dyn BlockBackend,
    offset: u64,
    len: usize,
    choose: &mut ChooseCopy<'_>,
) -> Result<Option<Settled>, MetaDbError> {
    let settled = device.settle_copies(offset, len, &mut |copies| choose(copies));
    Ok(settled.map_err(meta_err)?.map(|settled| Settled {
        data: settled.data,
        rewritten: settled.rewritten,
    }))
}

/// What all copies have there, or what there is if there is only one.
fn read_versions(device: &dyn BlockBackend, offset: u64, len: usize) -> OnyxResult<Versions> {
    if device.copies() > 1 {
        let settle = |offset: u64, len: usize, choose: &mut ChooseCopy<'_>| {
            settle_copies(device, offset, len, choose)
        };
        if let Some(versions) = Versions::read(&settle, offset, len).map_err(onyx_err)? {
            return Ok(versions);
        }
    }
    let mut data = vec![0u8; len];
    device.read_at(&mut data, offset)?;
    Ok(Versions::single(data))
}

fn is_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|&byte| byte == 0)
}

/// Set to go on without metadata that is damaged in all copies, see
/// `Config::accept_metadata_loss` of metadb. Not in the configuration file, since it is
/// for one start.
const ACCEPT_LOSS: &str = "ONYX_ACCEPT_METADATA_LOSS";

fn accepts_loss() -> bool {
    std::env::var(ACCEPT_LOSS).is_ok_and(|value| value == "1")
}

/// Open metadb, and say how to go on if it refuses to lose something.
fn open_db(mut config: MetaDbConfig, parts: &MetaDeviceParts) -> OnyxResult<Arc<Db>> {
    config.accept_metadata_loss = accepts_loss();
    let (pages, journal) = (parts.page_device.clone(), parts.journal_device.clone());
    Db::open_on_device(config, pages, journal).map_err(|error| match error {
        MetaDbError::Corruption(text) => onyx_err(MetaDbError::Corruption(
            text.replace("Config::accept_metadata_loss", &format!("to start with {ACCEPT_LOSS}=1")),
        )),
        error => onyx_err(error),
    })
}

// ─────────────────────────── OMET superblock ───────────────────────────

/// Block-0 superblock: identifies the meta LD as metadb-initialised and records
/// every region offset (self-describing — boot never re-derives the layout from
/// config).
#[derive(Debug, Clone)]
struct MetaSuperblock {
    uuid: [u8; 16],
    flags: u64,
    catalog_a_off: u64,
    catalog_b_off: u64,
    catalog_slot_bytes: u64,
    journal_off: u64,
    journal_bytes: u64,
    pages_off: u64,
    pages_bytes: u64,
}

impl MetaSuperblock {
    /// Compute a fresh layout for a device of `capacity` bytes.
    fn new_fresh(capacity: u64) -> OnyxResult<Self> {
        let journal_bytes = align_up(
            (capacity / 16).clamp(MIN_JOURNAL_BYTES, MAX_JOURNAL_BYTES),
            RING_BLOCK_SIZE as u64,
        );
        let pages_off = JOURNAL_OFF + journal_bytes;
        if pages_off + SB_BYTES > capacity {
            return Err(OnyxError::Config(format!(
                "meta LD too small: {capacity} bytes cannot hold superblock + catalog \
                 (8 MiB) + journal ({journal_bytes} bytes) + a page window"
            )));
        }
        let pages_bytes = (capacity - pages_off) & !(SB_BYTES - 1);
        Ok(Self {
            uuid: generate_uuid(),
            flags: FLAG_METADB_INIT,
            catalog_a_off: CATALOG_A_OFF,
            catalog_b_off: CATALOG_B_OFF,
            catalog_slot_bytes: CATALOG_SLOT_BYTES,
            journal_off: JOURNAL_OFF,
            journal_bytes,
            pages_off,
            pages_bytes,
        })
    }

    fn to_block(&self) -> Vec<u8> {
        let mut buf = vec![0u8; SB_BYTES as usize];
        buf[0..4].copy_from_slice(&OMET_MAGIC.to_le_bytes());
        buf[4..8].copy_from_slice(&OMET_VERSION.to_le_bytes());
        buf[8..24].copy_from_slice(&self.uuid);
        buf[24..32].copy_from_slice(&self.flags.to_le_bytes());
        buf[32..40].copy_from_slice(&self.catalog_a_off.to_le_bytes());
        buf[40..48].copy_from_slice(&self.catalog_b_off.to_le_bytes());
        buf[48..56].copy_from_slice(&self.catalog_slot_bytes.to_le_bytes());
        buf[56..64].copy_from_slice(&self.journal_off.to_le_bytes());
        buf[64..72].copy_from_slice(&self.journal_bytes.to_le_bytes());
        buf[72..80].copy_from_slice(&self.pages_off.to_le_bytes());
        buf[80..88].copy_from_slice(&self.pages_bytes.to_le_bytes());
        // crc32 over the header with the crc slot (88..92) zeroed.
        let crc = crc32fast::hash(&buf[0..OMET_HEADER_SIZE]);
        buf[88..92].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn from_block(buf: &[u8]) -> Option<Self> {
        if buf.len() < OMET_HEADER_SIZE {
            return None;
        }
        if u32::from_le_bytes(buf[0..4].try_into().ok()?) != OMET_MAGIC {
            return None;
        }
        if u32::from_le_bytes(buf[4..8].try_into().ok()?) != OMET_VERSION {
            return None;
        }
        let stored_crc = u32::from_le_bytes(buf[88..92].try_into().ok()?);
        let mut crc_buf = [0u8; OMET_HEADER_SIZE];
        crc_buf.copy_from_slice(&buf[0..OMET_HEADER_SIZE]);
        crc_buf[88..92].fill(0);
        if crc32fast::hash(&crc_buf) != stored_crc {
            return None;
        }
        let mut uuid = [0u8; 16];
        uuid.copy_from_slice(&buf[8..24]);
        Some(Self {
            uuid,
            flags: u64::from_le_bytes(buf[24..32].try_into().ok()?),
            catalog_a_off: u64::from_le_bytes(buf[32..40].try_into().ok()?),
            catalog_b_off: u64::from_le_bytes(buf[40..48].try_into().ok()?),
            catalog_slot_bytes: u64::from_le_bytes(buf[48..56].try_into().ok()?),
            journal_off: u64::from_le_bytes(buf[56..64].try_into().ok()?),
            journal_bytes: u64::from_le_bytes(buf[64..72].try_into().ok()?),
            pages_off: u64::from_le_bytes(buf[72..80].try_into().ok()?),
            pages_bytes: u64::from_le_bytes(buf[80..88].try_into().ok()?),
        })
    }
}

/// Non-crypto UUID from the process/thread + a couple of stable stack addresses.
/// Metadb `Date::now`-free constraints do not apply here (onyx side); we just
/// need a stable-per-instance identifier for the superblock.
fn generate_uuid() -> [u8; 16] {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut out = [0u8; 16];
    out[0..8].copy_from_slice(&nanos.to_le_bytes());
    out[8..16].copy_from_slice(&(pid ^ nanos.rotate_left(17)).to_le_bytes());
    out
}

// ─────────────────────────── page / journal windows ───────────────────────────

/// `PageBlockIo` over the meta LD's page window. Byte offsets are window-relative
/// (`page_id * PAGE_SIZE`); the `BackendSlice` adds the window base. Large batches
/// are split into bounded read/write chunks so one `write_many_at` cannot pin the
/// LD's stripe locks across a whole checkpoint.
struct MetaWindow {
    slice: BackendSlice,
    write_pool: ThreadPool,
    write_tasks_active: AtomicUsize,
    write_tasks_max: AtomicUsize,
}

impl MetaWindow {
    /// `workers` is already resolved by [`page_write_workers`].
    fn new(slice: BackendSlice, workers: usize) -> OnyxResult<Self> {
        let write_pool = ThreadPoolBuilder::new()
            .num_threads(workers)
            .thread_name(|idx| format!("metaio-{idx}"))
            .start_handler(|idx| {
                crate::affinity::bind_current(crate::affinity::ThreadRole::MetadbCheckpoint, idx)
            })
            .build()
            .map_err(|error| {
                OnyxError::Io(std::io::Error::other(format!(
                    "build metadb page-write pool: {error}"
                )))
            })?;
        Ok(Self {
            slice,
            write_pool,
            write_tasks_active: AtomicUsize::new(0),
            write_tasks_max: AtomicUsize::new(0),
        })
    }
}

impl PageBlockIo for MetaWindow {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<(), MetaDbError> {
        self.slice.read_at(buf, offset).map_err(meta_err)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> Result<(), MetaDbError> {
        self.slice.write_at(buf, offset).map_err(meta_err)
    }

    fn read_many_at(&self, ops: &mut [(u64, &mut [u8])]) -> Result<(), MetaDbError> {
        let mut i = 0;
        while i < ops.len() {
            let mut j = i;
            let mut bytes = 0usize;
            while j < ops.len() && (j == i || bytes + ops[j].1.len() <= MAX_DEVICE_READ_BYTES) {
                bytes += ops[j].1.len();
                j += 1;
            }
            self.slice.read_many_at(&mut ops[i..j]).map_err(meta_err)?;
            i = j;
        }
        Ok(())
    }

    fn write_many_at(&self, ops: &[(u64, &[u8])]) -> Result<(), MetaDbError> {
        let batches = write_batch_ranges(ops);
        if batches.len() <= 1 {
            return self.slice.write_many_at(ops).map_err(meta_err);
        }

        let call_started = Instant::now();
        let queue_wait_sum_ns = AtomicU64::new(0);
        let queue_wait_max_ns = AtomicU64::new(0);
        let service_sum_ns = AtomicU64::new(0);
        let service_max_ns = AtomicU64::new(0);
        let failed = AtomicBool::new(false);
        let errors = Mutex::new(Vec::<(usize, MetaDbError)>::new());

        self.write_pool.scope(|scope| {
            for batch_idx in far_apart(batches.len(), self.write_pool.current_num_threads()) {
                let range = batches[batch_idx].clone();
                let errors = &errors;
                let queued_at = Instant::now();
                let queue_wait_sum_ns = &queue_wait_sum_ns;
                let queue_wait_max_ns = &queue_wait_max_ns;
                let service_sum_ns = &service_sum_ns;
                let service_max_ns = &service_max_ns;
                let failed = &failed;
                scope.spawn(move |_| {
                    if failed.load(Ordering::Acquire) {
                        return;
                    }
                    let queue_wait_ns = elapsed_ns(queued_at);
                    queue_wait_sum_ns.fetch_add(queue_wait_ns, Ordering::Relaxed);
                    queue_wait_max_ns.fetch_max(queue_wait_ns, Ordering::Relaxed);

                    let active = self.write_tasks_active.fetch_add(1, Ordering::AcqRel) + 1;
                    self.write_tasks_max.fetch_max(active, Ordering::Relaxed);
                    let service_started = Instant::now();
                    let result = self.slice.write_many_at(&ops[range]);
                    let service_ns = elapsed_ns(service_started);
                    self.write_tasks_active.fetch_sub(1, Ordering::AcqRel);
                    service_sum_ns.fetch_add(service_ns, Ordering::Relaxed);
                    service_max_ns.fetch_max(service_ns, Ordering::Relaxed);

                    if let Err(error) = result {
                        failed.store(true, Ordering::Release);
                        errors.lock().push((batch_idx, meta_err(error)));
                    }
                });
            }
        });

        let elapsed = call_started.elapsed();
        if elapsed >= Duration::from_secs(1) {
            tracing::warn!(
                bytes = ops.iter().map(|(_, data)| data.len()).sum::<usize>(),
                batches = batches.len(),
                elapsed_us = elapsed.as_micros() as u64,
                queue_wait_sum_us = queue_wait_sum_ns.load(Ordering::Relaxed) / 1_000,
                queue_wait_max_us = queue_wait_max_ns.load(Ordering::Relaxed) / 1_000,
                service_sum_us = service_sum_ns.load(Ordering::Relaxed) / 1_000,
                service_max_us = service_max_ns.load(Ordering::Relaxed) / 1_000,
                pool_tasks_max = self.write_tasks_max.load(Ordering::Relaxed),
                "slow metadb page-window write"
            );
        }

        let mut errors = errors.into_inner();
        errors.sort_unstable_by_key(|(batch_idx, _)| *batch_idx);
        errors
            .into_iter()
            .next()
            .map_or(Ok(()), |(_, error)| Err(error))
    }

    fn flush(&self) -> Result<(), MetaDbError> {
        self.slice.flush().map_err(meta_err)
    }

    fn capacity_bytes(&self) -> u64 {
        self.slice.size()
    }

    fn grow_capacity_bytes(&self, new_bytes: u64) -> Result<(), MetaDbError> {
        // The inner `ChunkletBackend` has already been swapped to the extended
        // LD, so the page-window slice can now widen up to the new device size.
        self.slice.grow_len(new_bytes).map_err(meta_err)
    }

    fn settle_copies(
        &self,
        offset: u64,
        len: usize,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>, MetaDbError> {
        settle_copies(&self.slice, offset, len, choose)
    }

    fn copies(&self) -> usize {
        self.slice.copies()
    }
}

fn write_batch_ranges(ops: &[(u64, &[u8])]) -> Vec<std::ops::Range<usize>> {
    let mut batches = Vec::new();
    let mut i = 0;
    while i < ops.len() {
        let mut j = i;
        let mut bytes = 0usize;
        while j < ops.len() && (j == i || bytes + ops[j].1.len() <= MAX_DEVICE_WRITE_BYTES) {
            bytes += ops[j].1.len();
            j += 1;
        }
        batches.push(i..j);
        i = j;
    }
    batches
}

/// The numbers below `count` in an order in which `at_once` in a row are far
/// from each other. The batches are sorted by address, and neighbouring
/// addresses are on the same disks.
fn far_apart(count: usize, at_once: usize) -> impl Iterator<Item = usize> {
    let step = count.div_ceil(at_once.max(1)).max(1);
    (0..step).flat_map(move |first| (first..count).step_by(step))
}

fn elapsed_ns(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// `JournalDevice` over the meta LD's lifecycle-journal ring window.
struct JournalWindow {
    slice: BackendSlice,
    block_count: u64,
}

impl JournalWindow {
    fn new(slice: BackendSlice) -> Self {
        let block_count = slice.size() / RING_BLOCK_SIZE as u64;
        Self { slice, block_count }
    }
}

impl JournalDevice for JournalWindow {
    fn block_count(&self) -> u64 {
        self.block_count
    }

    fn read_blocks(&self, idx: u64, buf: &mut [u8]) -> Result<(), MetaDbError> {
        self.slice
            .read_at(buf, idx * RING_BLOCK_SIZE as u64)
            .map_err(meta_err)
    }

    fn write_block(&self, idx: u64, buf: &[u8]) -> Result<(), MetaDbError> {
        self.slice
            .write_at(buf, idx * RING_BLOCK_SIZE as u64)
            .map_err(meta_err)
    }

    fn flush(&self) -> Result<(), MetaDbError> {
        self.slice.flush().map_err(meta_err)
    }

    fn settle_copies(
        &self,
        idx: u64,
        count: u64,
        choose: &mut ChooseCopy<'_>,
    ) -> Result<Option<Settled>, MetaDbError> {
        let block = RING_BLOCK_SIZE as u64;
        settle_copies(&self.slice, idx * block, (count * block) as usize, choose)
    }

    fn copies(&self) -> usize {
        self.slice.copies()
    }
}

// ─────────────────────────── volume-catalog A/B slots ───────────────────────────

/// The onyx volume catalog (volumes + snapshot registry) persisted to two
/// generational slots on the meta LD, replacing the host-FS tmp+rename write.
/// The higher-generation slot with a valid CRC wins on load; each persist writes
/// the *other* slot then flushes, so a torn write never loses the last-good
/// catalog.
pub(super) struct MetaLdCatalog {
    backend: Arc<dyn BlockBackend>,
    a_off: u64,
    b_off: u64,
    slot_bytes: u64,
    /// `(current_generation, next_write_targets_slot_a)`.
    state: Mutex<(u64, bool)>,
    /// Slots of which a copy was damaged when they were loaded.
    pub(super) repaired: u64,
}

/// What a catalog slot has.
#[derive(Debug, PartialEq, Eq)]
enum Slot {
    Empty,
    /// No copy has it whole. `generation`: which it was, `u64::MAX` if that is not to be
    /// read any more. `one_block`: it was not larger, so no crash leaves half of it.
    Damaged { generation: u64, one_block: bool },
    /// `differed`: not all copies had this. `damaged`: and that was no crash.
    Whole { generation: u64, payload: Vec<u8>, differed: bool, damaged: bool },
}

/// What follows the payload of a slot if there is room in its last block: that the header
/// is right, which the checksum in there does not cover. Older versions leave zeros.
fn header_check(header: &[u8]) -> [u8; 8] {
    let crc = crc32fast::hash(&header[..CATALOG_SLOT_HEADER]);
    (u64::from(crc) << 32 | u64::from(u32::from_le_bytes(*b"HEAD"))).to_le_bytes()
}

/// Generation and length of the payload.
fn slot_header(content: &[u8]) -> (u64, usize) {
    let generation = u64::from_le_bytes(content[0..8].try_into().unwrap());
    let len = u32::from_le_bytes(content[8..12].try_into().unwrap());
    (generation, len as usize)
}

fn slot_is_whole(content: &[u8]) -> bool {
    let end = CATALOG_SLOT_HEADER + slot_header(content).1;
    let crc = u32::from_le_bytes(content[12..16].try_into().unwrap());
    let payload = content.get(CATALOG_SLOT_HEADER..end);
    let check = content.get(end..end + 8);
    payload.is_some_and(|payload| crc32fast::hash(payload) == crc)
        && check.is_none_or(|check| is_zero(check) || check == header_check(content))
}

impl MetaLdCatalog {
    /// The newest that a copy has of the slot at `off`, which all of them have afterwards.
    fn read_slot(&self, off: u64) -> OnyxResult<Slot> {
        let device = self.backend.as_ref();
        // Read just enough to cover the header, then (if a payload is present)
        // the aligned span holding it. Fresh slots read back all-zero → gen 0.
        let head = read_versions(device, off, SB_BYTES as usize)?;
        let mut headers: Vec<_> = head.of_block(0).map(slot_header).collect();
        headers.sort_unstable_by(|a, b| b.cmp(a));
        headers.dedup();
        for &(generation, len) in &headers {
            if generation == 0 || CATALOG_SLOT_HEADER + len > self.slot_bytes as usize {
                continue;
            }
            let span = align_up((CATALOG_SLOT_HEADER + len) as u64, SB_BYTES) as usize;
            let versions = if span == SB_BYTES as usize {
                head.clone()
            } else {
                read_versions(device, off, span)?
            };
            let blocks = 0..versions.blocks();
            let found = versions.find(blocks.clone(), &mut |content: &[u8]| {
                slot_header(content) == (generation, len) && slot_is_whole(content)
            });
            let Some(content) = found else {
                continue; // torn, or damaged in all copies
            };
            let differed = !versions.same(blocks);
            // One block is written or not: a crash leaves this one, an older one or none.
            let by_crash = |copy: &[u8]| {
                copy == content || is_zero(copy) || slot_is_whole(copy) && slot_header(copy).0 < generation
            };
            let damaged = span == SB_BYTES as usize && !head.of_block(0).all(by_crash);
            if differed {
                let settle = |offset: u64, len: usize, choose: &mut ChooseCopy<'_>| {
                    settle_copies(device, offset, len, choose)
                };
                versions.settle(&settle, off, 0, &content).map_err(onyx_err)?;
                self.backend.flush()?;
                tracing::warn!(
                    offset = off,
                    generation,
                    damaged,
                    "the copies of a volume-catalog slot differed, all have the newest one now"
                );
            }
            return Ok(Slot::Whole {
                generation,
                payload: content[CATALOG_SLOT_HEADER..CATALOG_SLOT_HEADER + len].to_vec(),
                differed,
                damaged,
            });
        }
        let written = head.of_block(0).filter(|copy| !is_zero(copy)).map(|copy| {
            let (generation, len) = slot_header(copy);
            let is_header = generation > 0 && CATALOG_SLOT_HEADER + len <= self.slot_bytes as usize;
            (if is_header { generation } else { u64::MAX }, len)
        });
        Ok(match written.max() {
            None => Slot::Empty,
            Some((generation, len)) => Slot::Damaged {
                generation,
                one_block: CATALOG_SLOT_HEADER + len <= SB_BYTES as usize,
            },
        })
    }

    /// Load whichever slot won and return the catalog alongside the handle.
    fn load(
        backend: Arc<dyn BlockBackend>,
        sb: &MetaSuperblock,
    ) -> OnyxResult<(Self, VolumeCatalog)> {
        let mut this = Self {
            backend,
            a_off: sb.catalog_a_off,
            b_off: sb.catalog_b_off,
            slot_bytes: sb.catalog_slot_bytes,
            state: Mutex::new((0, true)),
            repaired: 0,
        };
        let mut newest = (0u64, None, false);
        let mut damaged = Vec::new();
        for (off, is_a) in [(this.a_off, true), (this.b_off, false)] {
            let slot = match this.read_slot(off) {
                Err(error) if accepts_loss() => {
                    tracing::error!(offset = off, %error, "cannot read a volume-catalog slot");
                    Slot::Damaged {
                        generation: u64::MAX,
                        one_block: true,
                    }
                }
                slot => slot?,
            };
            match slot {
                Slot::Empty => {}
                Slot::Damaged {
                    generation,
                    one_block,
                } => damaged.push((generation, one_block)),
                Slot::Whole {
                    generation,
                    payload,
                    damaged,
                    ..
                } => {
                    this.repaired += u64::from(damaged);
                    if generation > newest.0 {
                        newest = (generation, Some(payload), is_a);
                    }
                }
            }
        }
        let (gen, payload, winner_is_a) = newest;
        for &(generation, one_block) in &damaged {
            // The write that was going on when the engine stopped, or an older one.
            if generation < gen || generation == gen + 1 && !one_block {
                tracing::warn!(generation, "a volume-catalog slot is not whole, {gen} is used");
            } else if accepts_loss() {
                tracing::error!("a newer volume catalog than {gen} is damaged, {gen} is used");
            } else {
                return Err(OnyxError::Config(format!(
                    "the volume catalog is damaged in all copies. {ACCEPT_LOSS}=1 starts with \
                     what it was before the last change, if there is that"
                )));
            }
        }
        let catalog = match payload {
            Some(p) => VolumeCatalog::decode(&p)?,
            None => VolumeCatalog::default(),
        };
        // Next write targets the OTHER slot from the winner (fresh → slot A).
        *this.state.lock() = (gen, !winner_is_a);
        if !damaged.is_empty() {
            // Nobody has to wonder what was there the next time.
            this.persist(&catalog)?;
        }
        Ok((this, catalog))
    }

    /// Compare the copies of both slots and make them the same; `catalog` is what the newer
    /// one holds. A slot without a good copy is written again. Returns how many were not good.
    pub(super) fn check(&self, catalog: &VolumeCatalog) -> OnyxResult<u64> {
        let (gen, next_is_a) = *self.state.lock();
        let (newest, older) = match next_is_a {
            true => (self.b_off, self.a_off),
            false => (self.a_off, self.b_off),
        };
        let mut repaired = 0;
        for (off, writes) in [(newest, 2), (older, 1)] {
            match self.read_slot(off) {
                Ok(Slot::Empty) if gen == 0 || gen == 1 && off == older => {}
                Ok(Slot::Whole {
                    generation,
                    differed,
                    ..
                }) if generation == gen || off == older => repaired += u64::from(differed),
                // Or no disk can read it.
                _ => {
                    tracing::error!(offset = off, "a volume-catalog slot had no good copy, written again");
                    // It goes to the other slot first.
                    for _ in 0..writes {
                        self.persist(catalog)?;
                    }
                    return Ok(repaired + 1);
                }
            }
        }
        Ok(repaired)
    }

    /// Persist `catalog` to the non-current slot, flush, then flip.
    pub(super) fn persist(&self, catalog: &VolumeCatalog) -> OnyxResult<()> {
        let payload = catalog.encode()?;
        if CATALOG_SLOT_HEADER + payload.len() > self.slot_bytes as usize {
            return Err(OnyxError::Config(format!(
                "metadb volume catalog is {} bytes, exceeds meta-LD slot capacity {}",
                CATALOG_SLOT_HEADER + payload.len(),
                self.slot_bytes
            )));
        }
        let mut st = self.state.lock();
        let (gen, write_a) = *st;
        let new_gen = gen + 1;
        let off = if write_a { self.a_off } else { self.b_off };
        let total = align_up((CATALOG_SLOT_HEADER + payload.len()) as u64, SB_BYTES) as usize;
        let mut buf = vec![0u8; total];
        let end = CATALOG_SLOT_HEADER + payload.len();
        buf[0..8].copy_from_slice(&new_gen.to_le_bytes());
        buf[8..12].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        buf[12..16].copy_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        buf[CATALOG_SLOT_HEADER..end].copy_from_slice(&payload);
        let check = header_check(&buf);
        if let Some(behind) = buf.get_mut(end..end + check.len()) {
            behind.copy_from_slice(&check);
        }
        self.backend.write_at(&buf, off)?;
        self.backend.flush()?;
        *st = (new_gen, !write_a);
        Ok(())
    }
}

// ─────────────────────────── open / create ───────────────────────────

/// Online-grow handle for the meta LD: retains the concrete `ChunkletBackend`
/// (for the `swap_ld` after `extend_ld`) and a mutable copy of the OMET
/// superblock so the page-window size can be re-derived + rewritten in place.
pub(super) struct MetaLdGrower {
    backend: Arc<ChunkletBackend>,
    sb: Mutex<MetaSuperblock>,
}

impl MetaLdGrower {
    /// Have all copies of the superblock be what it is. Returns whether one was not.
    pub(super) fn check_superblock(&self) -> OnyxResult<bool> {
        check_superblock(self.backend.as_ref(), &self.sb.lock())
    }

    /// The metadb page at this offset of the LD.
    pub(super) fn page_at(&self, offset: u64) -> Option<u64> {
        let sb = self.sb.lock();
        let at = offset.checked_sub(sb.pages_off).filter(|at| *at < sb.pages_bytes)?;
        Some(at / onyx_metadb::PAGE_SIZE as u64)
    }

    pub(super) fn io_scheduler(
        &self,
    ) -> Option<Arc<crate::io::block_backend::ChunkletIoScheduler>> {
        self.backend.io_scheduler()
    }

    /// Propagate an online meta-LD extend: swap the extended LD into the shared
    /// `ChunkletBackend` (so all windows see the larger device), then rewrite the
    /// OMET superblock's page-window size and widen the metadb page device to
    /// match — lifting metadb's `CapacityExhausted` ceiling. Grow-only: a swap to
    /// an LD that does not enlarge the page window is a no-op past the swap.
    pub(super) fn grow(&self, db: &Db, new_ld: Arc<dyn LogicalDisk>) -> OnyxResult<()> {
        let new_cap = new_ld.capacity_bytes();
        // 1) Install the extended LD. In-flight meta IO finishes on the old
        //    handle; the page-window `BackendSlice` (same inner `ChunkletBackend`)
        //    can now address up to `new_cap`.
        self.backend.swap_ld(new_ld);
        // 2) Recompute + persist the page-window span. The catalog + journal live
        //    at fixed lower offsets and are untouched; only the tail page window
        //    grows.
        let mut sb = self.sb.lock();
        let new_pages_bytes = new_cap.saturating_sub(sb.pages_off) & !(SB_BYTES - 1);
        if new_pages_bytes <= sb.pages_bytes {
            return Ok(());
        }
        sb.pages_bytes = new_pages_bytes;
        self.backend.write_at(&sb.to_block(), 0)?;
        self.backend.flush()?;
        drop(sb);
        // 3) Widen the metadb page device (grows the page-window slice + the
        //    BlockPageDevice ceiling), so stalled commits resume.
        db.grow_device_capacity(new_pages_bytes).map_err(onyx_err)?;
        tracing::info!(
            new_ld_capacity = new_cap,
            new_pages_bytes,
            "meta LD online grow: page window widened"
        );
        Ok(())
    }
}

/// Everything the metadb backend needs once its store is on the meta LD.
pub(super) struct MetaLd {
    pub(super) db: Arc<Db>,
    pub(super) catalog_store: MetaLdCatalog,
    pub(super) catalog: VolumeCatalog,
    pub(super) grower: MetaLdGrower,
    /// How many of the superblock and the catalog slots had a damaged copy.
    pub(super) repaired: u64,
}

/// The superblock plus the two device-generic windows metadb ever sees,
/// shared by the live open path ([`open_or_create`]) and the offline audit
/// path ([`open_for_offline_audit`]).
struct MetaDeviceParts {
    sb: MetaSuperblock,
    fresh: bool,
    /// A copy of the superblock was damaged.
    repaired: bool,
    backend_dyn: Arc<dyn BlockBackend>,
    page_device: Arc<dyn PageDevice>,
    journal_device: Arc<dyn JournalDevice>,
}

/// Read (or, if `create_if_missing`, first-time initialise) the OMET
/// superblock on `backend` and frame the page + journal windows over it.
/// `create_if_missing = false` is the audit-tool contract: a meta LD that was
/// never initialised is reported as "nothing to audit", never silently
/// stamped with a fresh superblock.
fn open_device_parts(
    backend: Arc<dyn BlockBackend>,
    create_if_missing: bool,
    page_write_workers: usize,
) -> OnyxResult<MetaDeviceParts> {
    let capacity = backend.size();
    if capacity < JOURNAL_OFF + MIN_JOURNAL_BYTES + SB_BYTES {
        return Err(OnyxError::Config(format!(
            "meta LD is only {capacity} bytes — too small for the metadb layout"
        )));
    }

    let (sb, repaired) = read_superblock(backend.as_ref())?;
    let (sb, fresh) = match sb {
        Some(sb) if sb.flags & FLAG_METADB_INIT != 0 => (sb, false),
        _ if create_if_missing => {
            let sb = MetaSuperblock::new_fresh(capacity)?;
            backend.write_at(&sb.to_block(), 0)?;
            backend.flush()?;
            tracing::info!(
                capacity,
                journal_bytes = sb.journal_bytes,
                pages_off = sb.pages_off,
                pages_bytes = sb.pages_bytes,
                "initialised fresh metadb layout on meta LD"
            );
            (sb, true)
        }
        _ => {
            return Err(OnyxError::Config(
                "no metadb found on this meta LD — nothing to audit".into(),
            ));
        }
    };

    // The grower keeps the concrete `Arc<ChunkletBackend>` so an online extend
    // can `swap_ld` it.
    let backend_dyn = backend;
    let pages_slice = BackendSlice::new(backend_dyn.clone(), sb.pages_off, sb.pages_bytes)?;
    let journal_slice = BackendSlice::new(backend_dyn.clone(), sb.journal_off, sb.journal_bytes)?;
    let page_io: Arc<dyn PageBlockIo> = Arc::new(MetaWindow::new(pages_slice, page_write_workers)?);
    let page_device: Arc<dyn PageDevice> =
        Arc::new(BlockPageDevice::new(page_io).map_err(onyx_err)?);
    let journal_device: Arc<dyn JournalDevice> = Arc::new(JournalWindow::new(journal_slice));

    Ok(MetaDeviceParts {
        sb,
        fresh,
        repaired,
        backend_dyn,
        page_device,
        journal_device,
    })
}

/// The superblock, from any copy that has it, and whether one was damaged. `None`: there
/// never was one. All copies have the same afterwards.
fn read_superblock(device: &dyn BlockBackend) -> OnyxResult<(Option<MetaSuperblock>, bool)> {
    let versions = read_versions(device, 0, SB_BYTES as usize)?;
    let size = |copy: &[u8]| MetaSuperblock::from_block(copy).map(|sb| sb.pages_bytes);
    // Two that are whole: it was growing when the engine stopped, and the LD is as large.
    let newest = versions.of_block(0).max_by_key(|copy| size(copy)).expect("one at least");
    let Some(sb) = MetaSuperblock::from_block(newest) else {
        // Nothing but zeros is how a new LD starts. Else there is a database, or was, and a
        // new one would write over it.
        let is_used = |off: u64| -> OnyxResult<bool> {
            let head = read_versions(device, off, SB_BYTES as usize)?;
            let used = head.of_block(0).any(|copy| slot_header(copy).0 != 0 && slot_is_whole(copy));
            Ok(used)
        };
        if !versions.of_block(0).all(is_zero) || is_used(CATALOG_A_OFF)? || is_used(CATALOG_B_OFF)? {
            return Err(OnyxError::Config(
                "the superblock of the metadata is damaged in all copies. If there is nothing \
                 to keep, make the pool again (chunklet-init --force)"
                    .into(),
            ));
        }
        return Ok((None, false));
    };
    let damaged = versions.of_block(0).any(|copy| size(copy).is_none());
    if !versions.same(0..1) {
        put_block(device, 0, newest)?;
        tracing::warn!(damaged, "the copies of the metadata superblock differed, repaired");
    }
    Ok((Some(sb), damaged))
}

fn check_superblock(device: &dyn BlockBackend, sb: &MetaSuperblock) -> OnyxResult<bool> {
    let block = sb.to_block();
    match read_versions(device, 0, block.len()) {
        Ok(versions) if versions.of_block(0).all(|copy| copy == block) => return Ok(false),
        Ok(_) => put_block(device, 0, &block)?,
        // No disk can read it, but it may be possible to write it.
        Err(_) => {
            device.write_at(&block, 0)?;
            device.flush()?;
        }
    }
    tracing::warn!("a copy of the metadata superblock was damaged, written again");
    Ok(true)
}

/// Have all copies hold `block`, and nothing else be there after a crash.
fn put_block(device: &dyn BlockBackend, offset: u64, block: &[u8]) -> OnyxResult<()> {
    let settled = device.settle_copies(offset, block.len(), &mut |copies| {
        copies.iter().position(|copy| *copy == block)
    })?;
    if settled.is_none() {
        device.write_at(block, offset)?;
    }
    device.flush()
}

/// Open (or first-time create) metadb on the meta LD `backend` (the concrete
/// chunklet backend, so an online extend can `swap_ld` it later). Reads /
/// initialises the OMET superblock, frames the page + journal windows, and
/// routes to `Db::open_on_device` / `Db::create_on_device`.
pub(super) fn open_or_create(
    backend: Arc<ChunkletBackend>,
    db_config: MetaDbConfig,
    configured_page_write_workers: usize,
) -> OnyxResult<MetaLd> {
    let workers = page_write_workers(configured_page_write_workers);
    tracing::info!(
        page_write_workers = workers,
        configured = configured_page_write_workers,
        "metadb meta-LD page-write pool sized"
    );
    let parts = open_device_parts(backend.clone(), true, workers)?;

    let db = if parts.fresh {
        Db::create_on_device(db_config, parts.page_device.clone(), parts.journal_device.clone())
            .map_err(onyx_err)?
    } else {
        open_db(db_config, &parts)?
    };

    let (catalog_store, catalog) = MetaLdCatalog::load(parts.backend_dyn, &parts.sb)?;
    let repaired = catalog_store.repaired + u64::from(parts.repaired);
    let grower = MetaLdGrower {
        backend,
        sb: Mutex::new(parts.sb),
    };
    Ok(MetaLd {
        db,
        catalog_store,
        catalog,
        grower,
        repaired,
    })
}

/// Which pages an offline open takes for free.
#[derive(Clone, Copy)]
pub(super) enum FreePages {
    /// Those the last checkpoint listed.
    AsListed,
    /// All that nothing leads to, which means reading everything.
    Find,
}

/// Open metadb on the meta LD `backend` for an offline audit. This never stamps
/// a fresh superblock (an uninitialised LD is an error), skips the Onyx volume
/// catalog/grower machinery, and forcibly disables MetaDB's continuous
/// background mutators.
///
/// This is intentionally not called "read-only": `Db::open_on_device` can
/// replay lifecycle records and persist a recovery commit. The chunklet pool
/// was also opened before this function and may have reconciled its own state.
/// Those one-time recovery writes are required for a coherent audit view and
/// remain part of the offline-only contract.
pub(super) fn open_for_offline_audit(
    backend: Arc<ChunkletBackend>,
    mut db_config: MetaDbConfig,
    configured_page_write_workers: usize,
    free_pages: FreePages,
) -> OnyxResult<Arc<Db>> {
    // Defend this lowest audit-only entry point as well as its current callers:
    // a future tool cannot accidentally pass production background-worker
    // settings and mutate the store for the lifetime of a point query.
    super::sanitize_offline_audit_config(&mut db_config);
    let find = matches!(free_pages, FreePages::Find);
    db_config.device_free_list_scan_on_open = find;
    db_config.reclaim_orphans_on_open = find;
    let parts = open_device_parts(
        backend,
        false,
        page_write_workers(configured_page_write_workers),
    )?;
    debug_assert!(
        !parts.fresh,
        "open_device_parts(create_if_missing=false) never returns fresh"
    );
    open_db(db_config, &parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    struct RecordingBackend {
        size: u64,
        calls: AtomicUsize,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        fail_on_call: Option<usize>,
    }

    impl RecordingBackend {
        fn new(size: u64) -> Self {
            Self::with_failure(size, None)
        }

        fn failing(size: u64, fail_on_call: usize) -> Self {
            Self::with_failure(size, Some(fail_on_call))
        }

        fn with_failure(size: u64, fail_on_call: Option<usize>) -> Self {
            Self {
                size,
                calls: AtomicUsize::new(0),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                fail_on_call,
            }
        }

        fn record_write(&self, bytes: usize) -> OnyxResult<()> {
            assert!(bytes <= MAX_DEVICE_WRITE_BYTES);
            let call_idx = self.calls.fetch_add(1, Ordering::Relaxed);
            let current = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_in_flight.fetch_max(current, Ordering::Relaxed);
            // On a busy machine the next one may start late.
            let start = Instant::now();
            while self.max_in_flight.load(Ordering::Relaxed) < 2
                && start.elapsed() < Duration::from_secs(5)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(10));
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            if self.fail_on_call == Some(call_idx) {
                Err(OnyxError::Io(std::io::Error::other(
                    "injected page-write failure",
                )))
            } else {
                Ok(())
            }
        }
    }

    impl BlockBackend for RecordingBackend {
        fn read_at(&self, buf: &mut [u8], _offset: u64) -> OnyxResult<()> {
            buf.fill(0);
            Ok(())
        }

        fn write_at(&self, buf: &[u8], _offset: u64) -> OnyxResult<()> {
            self.record_write(buf.len())
        }

        fn write_many_at(&self, ops: &[(u64, &[u8])]) -> OnyxResult<()> {
            self.record_write(ops.iter().map(|(_, buf)| buf.len()).sum())
        }

        fn flush(&self) -> OnyxResult<()> {
            Ok(())
        }

        fn size(&self) -> u64 {
            self.size
        }
    }

    /// `meta.page_write_workers` is not a cosmetic thread count: it IS the
    /// checkpoint's device parallelism, so the knob has to show up as a bound
    /// on concurrent backend calls. A test that only counted threads would pass
    /// even if the pool size stopped reaching the IO path.
    #[test]
    fn configured_page_write_workers_bound_device_parallelism() {
        const PAGE_BYTES: usize = 4096;
        const WORKERS: usize = 4;
        // Enough batches that a pool of the default size would exceed 4.
        const BATCH_COUNT: usize = MAX_PARALLEL_DEVICE_WRITES + 2;

        let page_count = BATCH_COUNT * (MAX_DEVICE_WRITE_BYTES / PAGE_BYTES);
        let backend_size = (page_count * PAGE_BYTES) as u64;
        let backend = Arc::new(RecordingBackend::new(backend_size));
        let backend_dyn: Arc<dyn BlockBackend> = backend.clone();
        let window = MetaWindow::new(
            BackendSlice::new(backend_dyn, 0, backend.size).unwrap(),
            WORKERS,
        )
        .unwrap();
        let page = [0xC3; PAGE_BYTES];
        let ops: Vec<(u64, &[u8])> = (0..page_count)
            .map(|idx| ((idx * PAGE_BYTES) as u64, page.as_slice()))
            .collect();

        window.write_many_at(&ops).unwrap();

        assert_eq!(
            backend.calls.load(Ordering::Relaxed),
            BATCH_COUNT,
            "every batch must still execute exactly once"
        );
        let max_in_flight = backend.max_in_flight.load(Ordering::Relaxed);
        assert!(max_in_flight > 1, "a 4-worker pool must still overlap");
        assert!(
            max_in_flight <= WORKERS,
            "configured pool of {WORKERS} let {max_in_flight} writes overlap"
        );
    }

    #[test]
    fn batches_written_at_once_are_far_apart() {
        for (count, at_once) in [(0, 4), (1, 4), (5, 1), (7, 3), (100, 4), (3, 16)] {
            let order: Vec<_> = far_apart(count, at_once).collect();
            let mut sorted = order.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, (0..count).collect::<Vec<_>>(), "each one once");
        }
        assert_eq!(far_apart(100, 4).take(5).collect::<Vec<_>>(), [0, 25, 50, 75, 1]);
    }

    /// `0` means "compiled default", and an absurd value is clamped rather than
    /// turned into that many io_urings.
    #[test]
    fn page_write_worker_count_resolves_zero_and_clamps() {
        assert_eq!(page_write_workers(0), MAX_PARALLEL_DEVICE_WRITES);
        assert_eq!(page_write_workers(16), 16);
        assert_eq!(page_write_workers(1), 1);
        assert_eq!(
            page_write_workers(usize::MAX),
            MAX_CONFIGURED_PAGE_WRITE_WORKERS
        );
    }

    #[test]
    fn checkpoint_page_batches_are_written_with_bounded_parallelism() {
        const PAGE_BYTES: usize = 4096;
        const BATCH_COUNT: usize = MAX_PARALLEL_DEVICE_WRITES + 2;

        let page_count = BATCH_COUNT * (MAX_DEVICE_WRITE_BYTES / PAGE_BYTES);
        let backend_size = (page_count * PAGE_BYTES) as u64;
        let backend = Arc::new(RecordingBackend::new(backend_size));
        let backend_dyn: Arc<dyn BlockBackend> = backend.clone();
        let window = MetaWindow::new(
            BackendSlice::new(backend_dyn, 0, backend.size).unwrap(),
            MAX_PARALLEL_DEVICE_WRITES,
        )
        .unwrap();
        let page = [0xA5; PAGE_BYTES];
        let ops: Vec<(u64, &[u8])> = (0..page_count)
            .map(|idx| ((idx * PAGE_BYTES) as u64, page.as_slice()))
            .collect();

        window.write_many_at(&ops).unwrap();

        assert_eq!(backend.calls.load(Ordering::Relaxed), BATCH_COUNT);
        let max_in_flight = backend.max_in_flight.load(Ordering::Relaxed);
        assert!(max_in_flight > 1, "large checkpoint writes must overlap");
        assert!(
            max_in_flight <= MAX_PARALLEL_DEVICE_WRITES,
            "checkpoint write concurrency exceeded its bound: {max_in_flight}"
        );
    }

    #[test]
    fn checkpoint_page_write_pool_is_shared_across_callers() {
        const PAGE_BYTES: usize = 4096;
        const CALLERS: usize = 4;
        const BATCH_COUNT: usize = MAX_PARALLEL_DEVICE_WRITES + 2;

        let page_count = BATCH_COUNT * (MAX_DEVICE_WRITE_BYTES / PAGE_BYTES);
        let backend_size = (page_count * PAGE_BYTES) as u64;
        let backend = Arc::new(RecordingBackend::new(backend_size));
        let backend_dyn: Arc<dyn BlockBackend> = backend.clone();
        let window = Arc::new(
            MetaWindow::new(
                BackendSlice::new(backend_dyn, 0, backend.size).unwrap(),
                MAX_PARALLEL_DEVICE_WRITES,
            )
            .unwrap(),
        );
        let page = [0x5A; PAGE_BYTES];
        let ops: Vec<(u64, &[u8])> = (0..page_count)
            .map(|idx| ((idx * PAGE_BYTES) as u64, page.as_slice()))
            .collect();

        std::thread::scope(|scope| {
            for _ in 0..CALLERS {
                let window = &window;
                let ops = &ops;
                scope.spawn(move || window.write_many_at(ops).unwrap());
            }
        });

        assert_eq!(
            backend.calls.load(Ordering::Relaxed),
            CALLERS * BATCH_COUNT,
            "every caller batch must execute exactly once"
        );
        let max_in_flight = backend.max_in_flight.load(Ordering::Relaxed);
        assert!(max_in_flight > 1, "independent callers must overlap");
        assert!(
            max_in_flight <= MAX_PARALLEL_DEVICE_WRITES,
            "callers exceeded the shared write-pool bound: {max_in_flight}"
        );
    }

    #[test]
    fn checkpoint_page_write_failure_joins_all_batches() {
        const PAGE_BYTES: usize = 4096;
        const BATCH_COUNT: usize = 4;

        let page_count = BATCH_COUNT * (MAX_DEVICE_WRITE_BYTES / PAGE_BYTES);
        let backend_size = (page_count * PAGE_BYTES) as u64;
        let backend = Arc::new(RecordingBackend::failing(backend_size, 1));
        let backend_dyn: Arc<dyn BlockBackend> = backend.clone();
        let window = MetaWindow::new(
            BackendSlice::new(backend_dyn, 0, backend.size).unwrap(),
            MAX_PARALLEL_DEVICE_WRITES,
        )
        .unwrap();
        let page = [0xC3; PAGE_BYTES];
        let ops: Vec<(u64, &[u8])> = (0..page_count)
            .map(|idx| ((idx * PAGE_BYTES) as u64, page.as_slice()))
            .collect();

        let result = window.write_many_at(&ops);

        assert!(matches!(result, Err(MetaDbError::Io(_))));
        let calls = backend.calls.load(Ordering::Relaxed);
        assert!((1..=BATCH_COUNT).contains(&calls));
        assert_eq!(backend.in_flight.load(Ordering::Relaxed), 0);
    }

    /// The meta LD as a mirror in memory of which each copy can be damaged by itself.
    mod two_copies {
        use super::super::super::catalog::VolumeCatalogEntry;
        use super::super::super::metadb_config_from_onyx;
        use super::*;
        use crate::types::{CompressionAlgo, VolumeConfig, VolumeId};
        use onyx_metadb::testing::two_copies::{Damage, TwoCopies, Window};

        const BLOCK: usize = 4096;
        const BLOCKS: usize = (JOURNAL_OFF + MIN_JOURNAL_BYTES) as usize / BLOCK + 3000;
        const SLOTS: [u64; 2] = [CATALOG_A_OFF, CATALOG_B_OFF];
        const DAMAGES: [Damage; 4] = [
            Damage::Bit,
            Damage::Garbage,
            Damage::Zeros,
            // Of the page window.
            Damage::Other(BLOCKS - 1),
        ];

        struct Mirror(Arc<Window>);

        impl BlockBackend for Mirror {
            fn read_at(&self, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
                PageBlockIo::read_at(self.0.as_ref(), offset, buf).map_err(onyx_err)
            }

            fn write_at(&self, buf: &[u8], offset: u64) -> OnyxResult<()> {
                PageBlockIo::write_at(self.0.as_ref(), offset, buf).map_err(onyx_err)
            }

            fn flush(&self) -> OnyxResult<()> {
                PageBlockIo::flush(self.0.as_ref()).map_err(onyx_err)
            }

            fn size(&self) -> u64 {
                (BLOCKS * BLOCK) as u64
            }

            fn copies(&self) -> usize {
                2
            }

            fn settle_copies(
                &self,
                offset: u64,
                len: usize,
                choose: &mut dyn FnMut(&[&[u8]]) -> Option<usize>,
            ) -> OnyxResult<Option<crate::io::block_backend::Settled>> {
                let settled = PageBlockIo::settle_copies(self.0.as_ref(), offset, len, choose);
                let settled = settled.map_err(onyx_err)?;
                Ok(settled.map(|settled| crate::io::block_backend::Settled {
                    data: settled.data,
                    rewritten: settled.rewritten,
                }))
            }
        }

        fn backend(device: &Arc<TwoCopies>) -> Arc<dyn BlockBackend> {
            Arc::new(Mirror(device.window(0, BLOCKS)))
        }

        fn superblock() -> MetaSuperblock {
            MetaSuperblock::new_fresh((BLOCKS * BLOCK) as u64).unwrap()
        }

        fn load(device: &Arc<TwoCopies>) -> OnyxResult<(MetaLdCatalog, VolumeCatalog)> {
            MetaLdCatalog::load(backend(device), &superblock())
        }

        fn volume(name: String, ordinal: u16) -> (String, VolumeCatalogEntry) {
            let config = VolumeConfig {
                id: VolumeId(name.clone()),
                size_bytes: 1 << 30,
                block_size: 4096,
                compression: CompressionAlgo::Lz4,
                created_at: 1,
                zone_count: 1,
            };
            (name, VolumeCatalogEntry::new(ordinal, config))
        }

        fn catalog(volumes: usize) -> VolumeCatalog {
            VolumeCatalog {
                by_id: (0..volumes).map(|n| volume(format!("vol-{n}"), n as u16)).collect(),
                ..Default::default()
            }
        }

        fn count(device: &Arc<TwoCopies>) -> usize {
            load(device).unwrap().1.by_id.len()
        }

        fn slot_block(off: u64) -> usize {
            off as usize / BLOCK
        }

        /// Catalogs with that many volumes, one after the other.
        fn persisted(counts: &[usize]) -> Arc<TwoCopies> {
            let device = TwoCopies::new(BLOCKS, 1);
            for copy in 0..2 {
                device.put(copy, BLOCKS - 1, &[0x5C; BLOCK]);
            }
            let slots = load(&device).unwrap().0;
            counts.iter().for_each(|&count| slots.persist(&catalog(count)).unwrap());
            device
        }

        #[test]
        fn a_catalog_damaged_in_one_copy_is_taken_from_the_other() {
            // One block, and several.
            for newest in [5, 300] {
                let whole = persisted(&[3, 4, newest]);
                let blocks = catalog(newest).encode().unwrap().len().div_ceil(BLOCK);
                for damage in DAMAGES {
                    for (copy, block) in (0..blocks).flat_map(|block| [(0, block), (1, block)]) {
                        let device = whole.fork();
                        // The newest of three is in the first slot.
                        device.damage(copy, slot_block(CATALOG_A_OFF) + block, damage);
                        device.damage(1 - copy, slot_block(CATALOG_B_OFF), damage);
                        let (slots, found) = load(&device).unwrap();
                        assert_eq!(found.by_id.len(), newest, "{damage:?} {copy} {block}");
                        if blocks == 1 && damage != Damage::Zeros {
                            assert_eq!(slots.repaired, 2, "{damage:?}");
                        }
                        assert!((0..BLOCKS).all(|block| device.is_same(block)));
                        // It goes on behind that.
                        slots.persist(&catalog(7)).unwrap();
                        slots.persist(&catalog(8)).unwrap();
                        assert_eq!(count(&device), 8);
                    }
                }
                // Every block in another copy.
                let device = whole.fork();
                for block in 0..blocks {
                    device.damage(block % 2, slot_block(CATALOG_A_OFF) + block, Damage::Garbage);
                }
                assert_eq!(count(&device), newest);
            }
        }

        /// The checksum of the payload does not cover it, and a slot with a larger one wins.
        #[test]
        fn a_damaged_generation_is_noticed() {
            let whole = persisted(&[3, 4, 5]);
            for bit in 0..64 {
                for (off, copy) in SLOTS.into_iter().flat_map(|off| [(off, 0), (off, 1)]) {
                    let device = whole.fork();
                    let mut damaged = device.block(copy, slot_block(off));
                    damaged[bit / 8] ^= 1 << (bit % 8);
                    device.put(copy, slot_block(off), &damaged);
                    assert_eq!(count(&device), 5, "{off} {copy} {bit}");
                    assert!(device.is_same(slot_block(off)));
                }
            }
        }

        #[test]
        fn a_crash_leaves_the_last_catalog_or_the_one_before_and_that_stays() {
            for counts in [[0, 0, 3], [0, 3, 5], [2, 3, 5], [2, 300, 299], [0, 0, 300]] {
                for seed in 0..40 {
                    let counts: Vec<usize> = counts.into_iter().filter(|&n| n > 0).collect();
                    let (last, before) = counts.split_last().unwrap();
                    let device = persisted(before);
                    let slots = load(&device).unwrap().0;
                    device.crash_after(seed % 6);
                    slots.persist(&catalog(*last)).unwrap();
                    let device = device.crashed().unwrap_or_else(|| device.crash());
                    let found = count(&device);
                    let one_before = before.last().copied().unwrap_or(0);
                    assert!([*last, one_before].contains(&found), "{counts:?}: {found}");
                    let (slots, _) = load(&device).unwrap();
                    assert_eq!(slots.repaired, 0, "that is no damage");
                    for _ in 0..4 {
                        assert_eq!(count(&device.crash()), found);
                    }
                }
            }
        }

        #[test]
        fn a_catalog_without_a_good_copy_is_not_replaced_by_an_older_one() {
            for damage in [Damage::Bit, Damage::Garbage] {
                for counts in [&[3][..], &[3, 4], &[3, 4, 5]] {
                    let device = persisted(counts);
                    let newest = slot_block(SLOTS[(counts.len() - 1) % 2]);
                    let good = device.block(0, newest);
                    for copy in 0..2 {
                        // A bit where there is something.
                        let mut damaged = good.clone();
                        damaged[40] ^= 1;
                        device.put(copy, newest, &damaged);
                        if damage == Damage::Garbage {
                            device.damage(copy, newest, damage);
                        }
                    }
                    let error = load(&device).err().unwrap().to_string();
                    assert!(error.contains(ACCEPT_LOSS), "{error}");
                    // One that is older does not matter.
                    device.put(1, newest, &good);
                    let older = slot_block(SLOTS[counts.len() % 2]);
                    let mut damaged = device.block(0, older);
                    damaged[40] ^= 1;
                    if counts.len() > 1 {
                        (0..2).for_each(|copy| device.put(copy, older, &damaged));
                    }
                    assert_eq!(count(&device), counts[counts.len() - 1]);
                }
            }
        }

        #[test]
        fn a_check_repairs_the_catalog_even_without_a_good_copy() {
            let device = persisted(&[3, 4, 5]);
            let (slots, current) = load(&device).unwrap();
            let block = slot_block(CATALOG_A_OFF);
            assert_eq!(slots.check(&current).unwrap(), 0);
            // What a lost write leaves: whole, but old.
            let old = persisted(&[3]).block(0, block);
            for damaged in [&old[..], &[0xAA; BLOCK], &[0; BLOCK]] {
                device.put(1, block, damaged);
                assert_eq!(slots.check(&current).unwrap(), 1);
                assert!(device.is_same(block));
                assert_eq!(slots.check(&current).unwrap(), 0);
            }
            for (off, damage) in SLOTS.into_iter().flat_map(|off| {
                [Damage::Garbage, Damage::Zeros].map(|damage| (off, damage))
            }) {
                (0..2).for_each(|copy| device.damage(copy, slot_block(off), damage));
                assert_eq!(slots.check(&current).unwrap(), 1, "{off} {damage:?}");
                assert_eq!(slots.check(&current).unwrap(), 0);
                assert_eq!(count(&device), 5);
            }
            for off in SLOTS {
                (0..2).for_each(|copy| device.set_unreadable(copy, slot_block(off)));
                assert_eq!(slots.check(&current).unwrap(), 1);
                assert_eq!((device.unreadable(), count(&device)), (0, 5));
            }
        }

        /// Older versions wrote zeros behind the payload.
        #[test]
        fn a_catalog_of_an_older_version_is_read() {
            let device = persisted(&[3, 4]);
            for off in SLOTS {
                let mut old = device.block(0, slot_block(off));
                let end = CATALOG_SLOT_HEADER + slot_header(&old).1;
                assert!(!is_zero(&old[end..end + 8]) && is_zero(&old[end + 8..]));
                old[end..end + 8].fill(0);
                (0..2).for_each(|copy| device.put(copy, slot_block(off), &old));
            }
            assert_eq!(count(&device), 4);
        }

        #[test]
        fn the_superblock_is_found_in_either_copy_and_never_made_anew() {
            let whole = persisted(&[3]);
            let sb = superblock();
            let put = |device: &TwoCopies, copy, sb: &MetaSuperblock| {
                device.put(copy, 0, &sb.to_block());
            };
            (0..2).for_each(|copy| put(&whole, copy, &sb));
            let read = |device: &Arc<TwoCopies>| read_superblock(backend(device).as_ref());
            for damage in DAMAGES {
                for copy in 0..2 {
                    let device = whole.fork();
                    let mut damaged = device.block(copy, 0);
                    damaged[60] ^= 4;
                    device.put(copy, 0, &damaged);
                    if damage != Damage::Bit {
                        device.damage(copy, 0, damage);
                    }
                    let (found, damaged) = read(&device).unwrap();
                    assert_eq!(found.unwrap().uuid, sb.uuid);
                    assert!(damaged && device.is_same(0));
                    assert!(!read(&device).unwrap().1);
                    // Not even if there is none: that would be the end of everything.
                    let device = whole.fork();
                    for copy in 0..2 {
                        device.put(copy, 0, &damaged_block(&sb));
                        if damage != Damage::Bit {
                            device.damage(copy, 0, damage);
                        }
                    }
                    let before = device.fork();
                    assert!(open_device_parts(backend(&device), true, 1).is_err(), "{damage:?}");
                    let same = |block| device.block(0, block) == before.block(0, block);
                    assert!((0..BLOCKS).all(same));
                    // While the engine runs it is known.
                    assert!(check_superblock(backend(&device).as_ref(), &sb).unwrap());
                    (0..2).for_each(|copy| device.set_unreadable(copy, 0));
                    assert!(check_superblock(backend(&device).as_ref(), &sb).unwrap());
                    assert_eq!(read(&device).unwrap().0.unwrap().uuid, sb.uuid);
                }
            }
            // The LD was growing. It is as large as the newer one says.
            let mut larger = sb.clone();
            larger.pages_bytes += 1 << 20;
            for copy in 0..2 {
                let device = whole.fork();
                put(&device, copy, &larger);
                let (found, damaged) = read(&device).unwrap();
                assert_eq!(found.unwrap().pages_bytes, larger.pages_bytes);
                assert!(!damaged && device.is_same(0));
            }
        }

        fn damaged_block(sb: &MetaSuperblock) -> Vec<u8> {
            let mut block = sb.to_block();
            block[60] ^= 4;
            block
        }

        /// Everything through the windows: one copy of every block on the LD damaged.
        #[test]
        fn metadb_on_a_damaged_mirror() {
            let config = || {
                let mut config = crate::config::MetaConfig::default();
                config.dedup_cuckoo_buckets = 256;
                config.dedup_shards = 1;
                config.shards_per_partition = 1;
                metadb_config_from_onyx(std::path::Path::new("meta-ld"), &config)
            };
            let device = TwoCopies::new(BLOCKS, 1);
            let parts = open_device_parts(backend(&device), true, 1).unwrap();
            assert!(parts.fresh);
            let (pages, journal) = (parts.page_device.clone(), parts.journal_device.clone());
            let db = Db::create_on_device(config(), pages, journal).unwrap();
            let volumes: Vec<_> = (0..5).map(|_| db.create_volume().unwrap()).collect();
            db.flush().unwrap();
            let last = db.create_volume().unwrap();
            drop(db);
            for copies in [&[0][..], &[1], &[0, 1]] {
                let device = device.fork();
                for block in 0..BLOCKS {
                    device.damage(copies[block % copies.len()], block, Damage::Garbage);
                }
                let parts = open_device_parts(backend(&device), true, 1).unwrap();
                assert!(parts.repaired && !parts.fresh);
                let db = open_db(config(), &parts).unwrap();
                assert!(volumes.iter().chain([&last]).all(|v| db.volumes().contains(v)));
                let mut check = db.check_pages(0, 100).unwrap();
                while let Some(next) = check.next {
                    assert!(check.bad.is_empty(), "{check:?}");
                    check = db.check_pages(next, 100).unwrap();
                }
                assert!(db.meta_pages_repaired() > 0 && db.meta_pages_bad() == 0);
            }
            // The way out is said.
            let pages = parts.sb.pages_off as usize / BLOCK;
            for (copy, slot) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
                device.damage(copy, pages + slot, Damage::Garbage);
            }
            let parts = open_device_parts(backend(&device), true, 1).unwrap();
            assert!(open_db(config(), &parts).is_err());
        }
    }
}
