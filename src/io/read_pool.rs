//! `ReadPool` — dedicated worker threads that batch LV3 reads through io_uring,
//! decompress in parallel, and reply to callers via oneshot channels.
//!
//! ## Why a separate pool
//!
//! `IoEngine` has a single `IoUringSession` shared by every caller. With high
//! concurrent reads (e.g. ublk callbacks fanned across N queue threads) every
//! caller serialises through one ring mutex, and each call submits a single SQE
//! and immediately waits for its CQE — the io_uring SQ depth is wasted.
//!
//! `ReadPool` fixes both problems:
//!
//! * Each worker owns its own `IoUringSession` (zero mutex contention between
//!   workers).
//! * Workers drain a request channel, push N SQEs into one `submit_batch`
//!   (NVMe sees N concurrent IOs from one syscall), then CRC + decompress on
//!   the worker thread (decompression scales with worker count).
//!
//! Routing: foreground and background requests use separate bounded MPMC
//! queues. Half of the workers are reserved for foreground reads; the other
//! half service both queues but prefer foreground work at every batch boundary.
//! This prevents a DedupScanner or verify burst from filling the foreground
//! enqueue queue or occupying every reader. Faster workers within each class
//! still pull more work, avoiding per-PBA shard hotspots.
//!
//! Buffer hits and unmapped reads are *not* sent through the pool — those
//! paths are zero-IO and stay inline on the caller thread.
//!
//! ## Accounting
//!
//! Every timing counter is recorded twice: once into the legacy pool-wide
//! `read_pool_*` counters and once into `read_pool_class[class]`. The pool-wide
//! mean queue wait is not interpretable on its own — a DedupScanner read has no
//! latency SLO and may sit in its channel for milliseconds, which drags the
//! aggregate away from the only number the foreground path cares about.

use std::cell::{Cell, RefCell};
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, Receiver, Sender};

use crate::affinity::{self, ThreadRole};
use crate::error::{OnyxError, OnyxResult};
use crate::io::aligned::AlignedBuf;
use crate::io::block_backend::BlockBackend;
use crate::io::device::RawDevice;
use crate::io::repair;
use crate::io::uring::{IoUringSession, UringOp};
use crate::mem::scratch::{recycle_vec, Scratch, ScratchSet};
use crate::meta::schema::BlockmapValue;
use crate::metrics::{EngineMetrics, ReadPoolClass};
use crate::types::BLOCK_SIZE;
use crate::zone::read::{
    decode_unit_with_crc_accounting, decode_verified_unit_into,
    extract_lba_from_compressed_with_crc_accounting, verify_unit_crc,
};

/// Maximum requests folded into one `submit_batch` per worker iteration.
const BATCH_MAX: usize = 32;

/// Tiny coalescing window used after the first request wakes a worker.
///
/// 4 KB NVMe reads complete fast enough that "recv one, submit one, wait one"
/// leaves most of the device queue depth unused. Waiting a few microseconds
/// lets sibling ublk queues enqueue adjacent requests so one read-pool worker
/// can submit a real io_uring batch. The bound is intentionally small so light
/// read traffic does not pay a visible latency tax.
const BATCH_COALESCE_WINDOW: Duration = Duration::from_micros(8);

/// Per-worker request channel capacity. With BATCH_MAX=32 and bounded(128) the
/// channel can hold ~4 batches worth of in-flight requests, giving callers
/// some slack while preserving back-pressure under sustained overload.
const REQUEST_CHANNEL_CAP: usize = 128;

/// Keep enough readers completely outside background traffic to sustain a
/// foreground queue-depth burst even when every shared worker is blocked in a
/// slow RAID batch. A single-worker pool cannot reserve its only worker because
/// dedup reads would never make progress; it still gets strict queue priority.
fn reserved_foreground_workers(workers: usize) -> usize {
    if workers < 2 {
        0
    } else {
        workers / 2 + workers % 2
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPurpose {
    Foreground,
    DedupVerify,
    DedupVerifyIndex,
    DedupVerifyCandidate,
    DedupScanner,
}

impl ReadPurpose {
    fn is_foreground(self) -> bool {
        matches!(self, Self::Foreground)
    }

    /// Which queue (and therefore which metrics class) this purpose routes to.
    fn class(self) -> ReadPoolClass {
        if self.is_foreground() {
            ReadPoolClass::Foreground
        } else {
            ReadPoolClass::Background
        }
    }

    /// Index into `EngineMetrics::read_pool_purpose_requests`.
    fn metrics_index(self) -> usize {
        match self {
            Self::Foreground => 0,
            Self::DedupVerify => 1,
            Self::DedupVerifyIndex => 2,
            Self::DedupVerifyCandidate => 3,
            Self::DedupScanner => 4,
        }
    }
}

struct ReadRequest {
    mapping: BlockmapValue,
    /// `None` for a foreground read run inline on the caller's thread, whose
    /// result is returned instead of sent.
    reply: Option<Sender<OnyxResult<Vec<u8>>>>,
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    enqueued_at: Instant,
    purpose: ReadPurpose,
    /// `false` → worker returns one 4 KB LBA at `mapping.offset_in_unit`
    /// (legacy single-LBA path). `true` → worker returns the full decoded
    /// unit payload (`unit_original_size` bytes) so the caller can fan out
    /// multiple LBAs from one IO+decompress.
    return_unit: bool,
    raw_extent: Option<Vec<BlockmapValue>>,
}

impl ReadRequest {
    fn respond(&self, result: OnyxResult<Vec<u8>>) {
        if let Some(reply) = &self.reply {
            let _ = reply.send(result);
        }
    }

    fn start_pba(&self) -> crate::types::Pba {
        self.mapping.pba
    }

    /// What `raw` should have been, with a wrong checksum in it. See [`repair`].
    fn read_again(
        &self,
        device: &dyn BlockBackend,
        offset: u64,
        raw: &[u8],
        metrics: &EngineMetrics,
    ) -> Option<AlignedBuf> {
        match &self.raw_extent {
            Some(mappings) => repair::reread_raw_extent(device, offset, mappings, raw, metrics),
            None => repair::reread_unit(device, offset, &self.mapping, metrics)
                .map(|right| right.data),
        }
    }

    fn read_size(&self, block_size: usize) -> usize {
        if let Some(mappings) = &self.raw_extent {
            mappings.len() * block_size
        } else {
            self.mapping.compressed_read_size(block_size)
        }
    }
}

struct WorkerHandle {
    join: Option<JoinHandle<()>>,
}

struct RequestSenders {
    foreground: Sender<ReadRequest>,
    background: Sender<ReadRequest>,
}

pub struct ReadPool {
    senders: Option<RequestSenders>,
    workers: Vec<WorkerHandle>,
    /// Held on the submit side too, so enqueue can charge offered load and the
    /// live channel depth to the request's class.
    metrics: Arc<EngineMetrics>,
    /// What `read_foreground` needs to run a read on the caller's thread.
    /// Chunklet backend only: `read_many_at` is callable from any thread
    /// (chunklet keeps its io_uring per thread), whereas the single-fd path's
    /// rings belong to the workers.
    inline: Option<InlineReader>,
}

struct InlineReader {
    backend: Arc<dyn BlockBackend>,
    pba_offset: u64,
    block_size: u32,
    use_hugepages: bool,
}

/// Run foreground reads on the calling thread instead of handing them to a
/// `read-pool-fg` worker. Off = the pool.
///
/// The caller (a ublk io worker or a direct-io worker) blocks on the reply
/// anyway, so the pool hop buys no concurrency for it — it costs a wake to the
/// worker and a wake back per request, and a host read sends 2.5 requests on
/// average (one per raw extent / compressed unit). nvme-box 2026-10-02, QD256
/// randrw 70/30: io-worker <-> read-pool was 83k of 324k wakes/s, 26 % of the
/// engine's handoffs (memory `wake_edge_graph_2026_10_02`). Inline, one host
/// read is one `read_many_at` over all of its extents; the cost is the pool's
/// cross-request batching (4.7 requests per submit).
///
/// Default on. nvme-box 2026-10-02, QD256 randrw 70/30, 6 interleaved 120 s
/// segments in one process (`/root/waitab/r1`): mean read latency lower in
/// every pair, 1630/2223, 1435/2173, 1473/2794 us (on/off); MiB/s +3.9 /
/// +5.2 / +12.1 %; ctx-switches -16 %; engine CPU 28.00 vs 28.71 (inside
/// spread). read-pool-fg went idle (sched_yield 75k/s -> 0).
static READ_INLINE: AtomicBool = AtomicBool::new(true);
static INLINE_CALLS: AtomicU64 = AtomicU64::new(0);
static INLINE_READS: AtomicU64 = AtomicU64::new(0);

/// `worker` label on CRC logs from the inline path.
const INLINE_WORKER: usize = usize::MAX;

pub fn read_inline_enabled() -> bool {
    READ_INLINE.load(Ordering::Relaxed)
}

pub fn set_read_inline_enabled(enabled: bool) {
    READ_INLINE.store(enabled, Ordering::Relaxed);
}

/// `(calls, reads)` served inline since process start: the self-proof that the
/// switch took effect.
pub fn read_inline_stats() -> (u64, u64) {
    (
        INLINE_CALLS.load(Ordering::Relaxed),
        INLINE_READS.load(Ordering::Relaxed),
    )
}

/// One LV3 read of a foreground host IO.
pub enum ForegroundRead {
    /// Consecutive uncompressed 4 KiB blocks at consecutive PBAs, read as one
    /// span; returns the raw bytes.
    RawExtent(Vec<BlockmapValue>),
    /// One compression unit; returns the full decoded payload.
    Unit(BlockmapValue),
}

/// Where one [`ForegroundRead`]'s decoded bytes land in the host IO buffer
/// (`ReadPool::read_foreground_into`).
pub enum ForegroundDst<'a> {
    /// The read decodes to exactly this slice: a raw extent, or a unit the
    /// request wants every LBA of, at consecutive output blocks in order.
    Whole(&'a mut [u8]),
    /// Only some of a unit's LBAs are wanted: `(output block, offset_in_unit)`.
    Members(Vec<(&'a mut [u8], u16)>),
}

/// Decode foreground reads straight into the host IO buffer
/// (`ReadPool::read_foreground_into`) instead of returning a `Vec` per read
/// that the zone manager then copies in. Needs `read-inline` on. Off = the
/// `read_foreground` path.
///
/// A raw 4 KiB read used to be copied twice after the device DMA — scratch to
/// a fresh `Vec` (`decode_raw_extent`), `Vec` to the ublk buffer — on the io
/// worker, inside the read's latency (c1 ledger 2026-10-07: 0.74 CPU of
/// io-worker `memmove`). With this on, a raw extent DMAs into the ublk buffer
/// and is CRC-checked there: the kernel's copy into the bio is the only one.
static READ_DIRECT: AtomicBool = AtomicBool::new(true);
/// Reads the device wrote straight into the host buffer (no CPU copy).
static DIRECT_DMA_READS: AtomicU64 = AtomicU64::new(0);
/// Compressed units decoded straight into the host buffer.
static DIRECT_DECODES: AtomicU64 = AtomicU64::new(0);
/// Reads staged in scratch and copied out (partial units, unaligned buffers).
static STAGED_READS: AtomicU64 = AtomicU64::new(0);

/// chunklet's O_DIRECT rule (`is_direct_aligned`): pointer, offset and length
/// all on 4 KiB, or the read silently bounces through an allocation + copy.
const DIRECT_DMA_ALIGN: usize = 4096;

pub fn read_direct_enabled() -> bool {
    READ_DIRECT.load(Ordering::Relaxed)
}

pub fn set_read_direct_enabled(enabled: bool) {
    READ_DIRECT.store(enabled, Ordering::Relaxed);
}

/// `(direct_dma, direct_decode, staged)` reads since process start: the
/// self-proof that `read-direct` took effect.
pub fn read_direct_stats() -> (u64, u64, u64) {
    (
        DIRECT_DMA_READS.load(Ordering::Relaxed),
        DIRECT_DECODES.load(Ordering::Relaxed),
        STAGED_READS.load(Ordering::Relaxed),
    )
}

/// [`ReadPool::read_foreground_into`]'s per-call `Vec`s (`read-scratch`).
/// `ops` borrows the host buffer, so it rests empty as `'static`.
#[derive(Default)]
struct IntoScratch {
    requests: Vec<ReadRequest>,
    sizes: Vec<usize>,
    direct: Vec<bool>,
    ops: Vec<(u64, &'static mut [u8])>,
}

impl ScratchSet for IntoScratch {
    fn clear(&mut self) {
        self.requests.clear();
        self.sizes.clear();
        self.direct.clear();
        self.ops.clear();
    }
}

thread_local! {
    static INTO_SCRATCH: Cell<IntoScratch> = const {
        Cell::new(IntoScratch {
            requests: Vec::new(),
            sizes: Vec::new(),
            direct: Vec::new(),
            ops: Vec::new(),
        })
    };
    /// The inline path's read buffers, kept per caller thread like a pool
    /// worker's `BatchScratch`.
    static INLINE_BUFS: RefCell<Vec<AlignedBuf>> = const { RefCell::new(Vec::new()) };
    /// Decode target for a compressed unit the request wants only part of.
    static DECODE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

impl ReadPool {
    /// Spawn `workers` reader threads, each with its own io_uring session of
    /// `sq_entries` slots and its own `RawDevice` handle (so each worker has
    /// an independent fd — no shared file state between workers).
    ///
    /// `device` is used as a template: the pool reads its path + base offset,
    /// then each worker opens a fresh handle to the same underlying file.
    /// The input `device` may be dropped after `start` returns.
    pub fn start(
        workers: usize,
        sq_entries: u32,
        device: &RawDevice,
        pba_offset: u64,
        block_size: u32,
        use_hugepages: bool,
        metrics: Arc<EngineMetrics>,
    ) -> OnyxResult<Self> {
        if workers == 0 {
            return Err(OnyxError::Config(
                "ReadPool requires at least 1 worker (set read_pool_workers >= 1)".into(),
            ));
        }
        let device_path = device.path().to_path_buf();
        let base_offset = device.base_offset();
        let channel_cap = workers
            .saturating_mul(REQUEST_CHANNEL_CAP)
            .max(REQUEST_CHANNEL_CAP);
        let (foreground_tx, foreground_rx) = bounded::<ReadRequest>(channel_cap);
        let (background_tx, background_rx) = bounded::<ReadRequest>(channel_cap);
        let foreground_workers = reserved_foreground_workers(workers);

        let mut handles = Vec::with_capacity(workers);
        for worker_idx in 0..workers {
            let foreground_rx = foreground_rx.clone();
            let foreground_only = worker_idx < foreground_workers;
            let background_rx = (!foreground_only).then(|| background_rx.clone());
            let session = IoUringSession::new(sq_entries)?;
            let worker_device = RawDevice::open(&device_path)?;
            let metrics = metrics.clone();
            let device_path_clone = device_path.clone();
            let join = thread::Builder::new()
                .name(if foreground_only {
                    format!("read-pool-fg-{worker_idx}")
                } else {
                    format!("read-pool-{worker_idx}")
                })
                .spawn(move || {
                    affinity::bind_current(ThreadRole::ReadPool, worker_idx);
                    let fd = worker_device.as_raw_fd();
                    let ctx = WorkerCtx {
                        worker_idx,
                        io: WorkerIo::Uring {
                            ring: session,
                            fd,
                            base_offset,
                            _device: worker_device,
                        },
                        pba_offset,
                        block_size,
                        use_hugepages,
                        metrics,
                        device_path: device_path_clone,
                    };
                    worker_loop(ctx, foreground_rx, background_rx);
                })
                .map_err(|e| {
                    OnyxError::Config(format!(
                        "failed to spawn read-pool worker {}: {}",
                        worker_idx, e
                    ))
                })?;
            handles.push(WorkerHandle { join: Some(join) });
        }

        tracing::info!(
            workers,
            foreground_workers,
            shared_workers = workers - foreground_workers,
            sq_entries,
            foreground_channel_cap = channel_cap,
            background_channel_cap = channel_cap,
            "read pool started with foreground isolation"
        );
        metrics.set_read_pool_geometry(workers, foreground_workers);

        Ok(Self {
            senders: Some(RequestSenders {
                foreground: foreground_tx,
                background: background_tx,
            }),
            workers: handles,
            metrics,
            inline: None,
        })
    }

    /// Spawn `workers` reader threads sharing one chunklet `BlockBackend`. There
    /// is no per-worker fd or `io_uring` — chunklet owns the cross-PD io_uring,
    /// so each worker issues its coalesced batch via `read_many_at`. Workers
    /// still run in parallel for CRC + decompress and to keep multiple batches
    /// in flight to the LD.
    pub fn start_backend(
        workers: usize,
        backend: Arc<dyn BlockBackend>,
        pba_offset: u64,
        block_size: u32,
        use_hugepages: bool,
        metrics: Arc<EngineMetrics>,
    ) -> OnyxResult<Self> {
        if workers == 0 {
            return Err(OnyxError::Config(
                "ReadPool requires at least 1 worker (set read_pool_workers >= 1)".into(),
            ));
        }
        let channel_cap = workers
            .saturating_mul(REQUEST_CHANNEL_CAP)
            .max(REQUEST_CHANNEL_CAP);
        let (foreground_tx, foreground_rx) = bounded::<ReadRequest>(channel_cap);
        let (background_tx, background_rx) = bounded::<ReadRequest>(channel_cap);
        let foreground_workers = reserved_foreground_workers(workers);

        let mut handles = Vec::with_capacity(workers);
        for worker_idx in 0..workers {
            let foreground_rx = foreground_rx.clone();
            let foreground_only = worker_idx < foreground_workers;
            let background_rx = (!foreground_only).then(|| background_rx.clone());
            let metrics = metrics.clone();
            let backend = backend.clone();
            let join = thread::Builder::new()
                .name(if foreground_only {
                    format!("read-pool-fg-{worker_idx}")
                } else {
                    format!("read-pool-{worker_idx}")
                })
                .spawn(move || {
                    affinity::bind_current(ThreadRole::ReadPool, worker_idx);
                    let ctx = WorkerCtx {
                        worker_idx,
                        io: WorkerIo::Backend { backend },
                        pba_offset,
                        block_size,
                        use_hugepages,
                        metrics,
                        device_path: std::path::PathBuf::from("chunklet"),
                    };
                    worker_loop(ctx, foreground_rx, background_rx);
                })
                .map_err(|e| {
                    OnyxError::Config(format!(
                        "failed to spawn read-pool worker {}: {}",
                        worker_idx, e
                    ))
                })?;
            handles.push(WorkerHandle { join: Some(join) });
        }

        tracing::info!(
            workers,
            foreground_workers,
            shared_workers = workers - foreground_workers,
            foreground_channel_cap = channel_cap,
            background_channel_cap = channel_cap,
            "read pool started with foreground isolation (chunklet backend)"
        );
        metrics.set_read_pool_geometry(workers, foreground_workers);

        Ok(Self {
            senders: Some(RequestSenders {
                foreground: foreground_tx,
                background: background_tx,
            }),
            workers: handles,
            metrics,
            inline: Some(InlineReader {
                backend,
                pba_offset,
                block_size,
                use_hugepages,
            }),
        })
    }

    /// Submit a mapped LV3 read and block until the worker has read + CRC
    /// verified + decompressed the requested 4 KB LBA.
    pub fn submit_read(&self, mapping: BlockmapValue) -> OnyxResult<Vec<u8>> {
        let rx = self.enqueue(mapping, false, ReadPurpose::Foreground)?;
        rx.recv()
            .map_err(|_| OnyxError::Io(std::io::Error::other("read-pool reply dropped")))?
    }

    /// Non-blocking send of a single-LBA read. Returns the reply receiver so
    /// the caller can fan multiple requests out across workers before draining
    /// them, avoiding per-request round-trip serialization.
    pub fn submit_read_async(
        &self,
        mapping: BlockmapValue,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        self.enqueue(mapping, false, ReadPurpose::Foreground)
    }

    pub fn submit_read_async_for(
        &self,
        mapping: BlockmapValue,
        purpose: ReadPurpose,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        self.enqueue(mapping, false, purpose)
    }

    /// Submit a compression-unit read and block for the full decoded unit
    /// payload (`unit_original_size` bytes). Callers slice out multiple LBAs
    /// from the returned buffer via `offset_in_unit`.
    pub fn submit_unit_read(&self, mapping: BlockmapValue) -> OnyxResult<Vec<u8>> {
        let rx = self.enqueue(mapping, true, ReadPurpose::Foreground)?;
        rx.recv()
            .map_err(|_| OnyxError::Io(std::io::Error::other("read-pool reply dropped")))?
    }

    /// Non-blocking companion to `submit_unit_read`.
    pub fn submit_unit_read_async(
        &self,
        mapping: BlockmapValue,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        self.enqueue(mapping, true, ReadPurpose::Foreground)
    }

    /// Submit a contiguous raw extent read. Every mapping must be one
    /// uncompressed 4 KiB block and PBAs must be consecutive. The worker reads
    /// the whole span with one SQE, verifies each block's CRC, and returns the
    /// raw bytes.
    pub fn submit_raw_extent_read_async(
        &self,
        mappings: Vec<BlockmapValue>,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        let first = mappings.first().copied().ok_or_else(|| {
            OnyxError::Config("ReadPool raw extent requires at least one mapping".into())
        })?;
        validate_raw_extent(&mappings)?;
        self.enqueue_raw_extent(first, mappings)
    }

    /// Every LV3 read of one foreground host IO; results come back in `reads`
    /// order. With `read-inline` on (and a chunklet backend) they run on this
    /// thread as one `read_many_at`; otherwise they fan out to the pool and
    /// are collected. The result list stops at the first error.
    pub fn read_foreground(
        &self,
        reads: Vec<ForegroundRead>,
    ) -> OnyxResult<Vec<OnyxResult<Vec<u8>>>> {
        if let Some(inline) = self.inline.as_ref().filter(|_| read_inline_enabled()) {
            return Ok(self.read_inline(inline, reads));
        }
        let mut receivers = Vec::with_capacity(reads.len());
        for read in reads {
            receivers.push(match read {
                ForegroundRead::RawExtent(mappings) => {
                    self.submit_raw_extent_read_async(mappings)?
                }
                ForegroundRead::Unit(mapping) => self.submit_unit_read_async(mapping)?,
            });
        }
        let mut results = Vec::with_capacity(receivers.len());
        for rx in receivers {
            let result = crate::wait::io_recv(&rx)
                .map_err(|_| OnyxError::Io(std::io::Error::other("read-pool reply dropped")))
                .and_then(|r| r);
            let failed = result.is_err();
            results.push(result);
            if failed {
                break;
            }
        }
        Ok(results)
    }

    fn read_inline(
        &self,
        inline: &InlineReader,
        reads: Vec<ForegroundRead>,
    ) -> Vec<OnyxResult<Vec<u8>>> {
        let bs = inline.block_size as usize;
        let mut requests = Vec::with_capacity(reads.len());
        for read in reads {
            let (mapping, raw_extent) = match read {
                ForegroundRead::RawExtent(mappings) => {
                    if let Err(e) = validate_raw_extent(&mappings) {
                        return vec![Err(e)];
                    }
                    let Some(first) = mappings.first().copied() else {
                        return vec![Err(OnyxError::Config(
                            "ReadPool raw extent requires at least one mapping".into(),
                        ))];
                    };
                    (first, Some(mappings))
                }
                ForegroundRead::Unit(mapping) => (mapping, None),
            };
            requests.push(ReadRequest {
                mapping,
                reply: None,
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                enqueued_at: Instant::now(),
                purpose: ReadPurpose::Foreground,
                return_unit: true,
                raw_extent,
            });
        }
        INLINE_CALLS.fetch_add(1, Ordering::Relaxed);
        INLINE_READS.fetch_add(requests.len() as u64, Ordering::Relaxed);

        let mut sizes = Vec::with_capacity(requests.len());
        for req in &requests {
            let read_size = req.read_size(bs);
            if read_size == 0 {
                return vec![Err(OnyxError::Compress(
                    "ReadPool: zero-length compressed unit".into(),
                ))];
            }
            sizes.push(read_size);
        }

        INLINE_BUFS.with(|bufs| {
            let mut bufs = bufs.borrow_mut();
            for (i, &size) in sizes.iter().enumerate() {
                if i == bufs.len() {
                    match AlignedBuf::new(size, inline.use_hugepages) {
                        Ok(buf) => bufs.push(buf),
                        Err(e) => return vec![Err(e)],
                    }
                } else if bufs[i].len() < size {
                    match AlignedBuf::new(size, inline.use_hugepages) {
                        Ok(buf) => bufs[i] = buf,
                        Err(e) => return vec![Err(e)],
                    }
                }
            }
            let res = {
                let mut ops: Vec<(u64, &mut [u8])> = bufs
                    .iter_mut()
                    .zip(requests.iter().zip(&sizes))
                    .map(|(buf, (req, &size))| {
                        let offset = (req.start_pba().0 + inline.pba_offset) * bs as u64;
                        (offset, &mut buf.as_mut_slice()[..size])
                    })
                    .collect();
                inline.backend.read_many_at(&mut ops)
            };
            if let Err(e) = res {
                return vec![Err(OnyxError::Device {
                    path: std::path::PathBuf::from("chunklet"),
                    reason: format!("chunklet read_many_at failed: {e}"),
                })];
            }
            let mut results = Vec::with_capacity(requests.len());
            for (i, req) in requests.iter().enumerate() {
                let result = decode_request(
                    &self.metrics,
                    INLINE_WORKER,
                    req,
                    &bufs[i].as_slice()[..sizes[i]],
                    sizes[i] as u32,
                    ReadPoolClass::Foreground,
                    Some((&*inline.backend, (req.start_pba().0 + inline.pba_offset) * bs as u64)),
                );
                let failed = result.is_err();
                results.push(result);
                if failed {
                    break;
                }
            }
            results
        })
    }

    /// Whether [`Self::read_foreground_into`] serves foreground reads now.
    pub fn foreground_into_ready(&self) -> bool {
        self.inline.is_some() && read_inline_enabled() && read_direct_enabled()
    }

    /// Every LV3 read of one foreground host IO, decoded straight into the
    /// host's buffer: read `i`'s bytes belong at `reads[i].1`. Runs inline on
    /// this thread as one `read_many_at` (check [`Self::foreground_into_ready`]).
    ///
    /// A raw extent, or an uncompressed unit wanted whole, is read by the
    /// device straight into its destination when that is 4 KiB aligned and its
    /// CRC is checked in place: no CPU copy. A compressed unit wanted whole is
    /// read into scratch and decoded into its destination. Only a unit wanted
    /// in part (or an unaligned destination) still stages and copies out.
    /// Stops at the first error; a failed read's destination bytes are
    /// undefined, the host IO fails as a whole.
    ///
    /// `reads` is borrowed, not consumed: every raw extent's mapping `Vec` is
    /// back in its `ForegroundRead` on return, for the caller to reuse.
    pub fn read_foreground_into(
        &self,
        reads: &mut [(ForegroundRead, ForegroundDst<'_>)],
    ) -> OnyxResult<()> {
        let inline = self.inline.as_ref().ok_or_else(|| {
            OnyxError::Config("read_foreground_into needs the inline (chunklet) reader".into())
        })?;
        let mut scratch = Scratch::take(&INTO_SCRATCH);
        let s = &mut *scratch;
        let result = self.read_foreground_into_with(inline, reads, s);
        for (req, (read, _)) in s.requests.iter_mut().zip(reads.iter_mut()) {
            if let (ForegroundRead::RawExtent(mappings), Some(taken)) =
                (read, req.raw_extent.take())
            {
                *mappings = taken;
            }
        }
        result
    }

    fn read_foreground_into_with(
        &self,
        inline: &InlineReader,
        reads: &mut [(ForegroundRead, ForegroundDst<'_>)],
        s: &mut IntoScratch,
    ) -> OnyxResult<()> {
        let bs = inline.block_size as usize;
        s.requests.reserve(reads.len());
        s.sizes.reserve(reads.len());
        s.direct.reserve(reads.len());
        for (read, dst) in reads.iter_mut() {
            let (mapping, raw_len) = match &*read {
                ForegroundRead::RawExtent(mappings) => {
                    validate_raw_extent(mappings)?;
                    let first = mappings.first().copied().ok_or_else(|| {
                        OnyxError::Config(
                            "ReadPool raw extent requires at least one mapping".into(),
                        )
                    })?;
                    (first, Some(mappings.len()))
                }
                ForegroundRead::Unit(mapping) => (*mapping, None),
            };
            let read_size = match raw_len {
                Some(blocks) => blocks * bs,
                None => mapping.compressed_read_size(bs),
            };
            if read_size == 0 {
                return Err(OnyxError::Compress(
                    "ReadPool: zero-length compressed unit".into(),
                ));
            }
            let dma_into_dst = match &*dst {
                ForegroundDst::Whole(d) => {
                    let decoded_len = match raw_len {
                        Some(blocks) => blocks * bs,
                        None => mapping.unit_original_size as usize,
                    };
                    if d.len() != decoded_len {
                        return Err(OnyxError::Config(format!(
                            "foreground read destination is {} bytes, read decodes to {decoded_len}",
                            d.len()
                        )));
                    }
                    let raw_on_disk = raw_len.is_some()
                        || (mapping.is_uncompressed()
                            && mapping.slot_offset == 0
                            && mapping.unit_compressed_size == mapping.unit_original_size
                            && read_size == decoded_len);
                    raw_on_disk && (d.as_ptr() as usize).is_multiple_of(DIRECT_DMA_ALIGN)
                }
                ForegroundDst::Members(_) => {
                    if raw_len.is_some() {
                        return Err(OnyxError::Config(
                            "foreground raw extent needs a whole destination".into(),
                        ));
                    }
                    false
                }
            };
            let raw_extent = match read {
                ForegroundRead::RawExtent(mappings) => Some(std::mem::take(mappings)),
                ForegroundRead::Unit(_) => None,
            };
            s.requests.push(ReadRequest {
                mapping,
                reply: None,
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                enqueued_at: Instant::now(),
                purpose: ReadPurpose::Foreground,
                return_unit: true,
                raw_extent,
            });
            s.sizes.push(read_size);
            s.direct.push(dma_into_dst);
        }
        INLINE_CALLS.fetch_add(1, Ordering::Relaxed);
        INLINE_READS.fetch_add(s.requests.len() as u64, Ordering::Relaxed);

        INLINE_BUFS.with(|bufs| {
            let mut bufs = bufs.borrow_mut();
            let staged_sizes = s
                .sizes
                .iter()
                .zip(&s.direct)
                .filter(|(_, &d)| !d)
                .map(|(&size, _)| size);
            for (i, size) in staged_sizes.enumerate() {
                if i == bufs.len() {
                    bufs.push(AlignedBuf::new(size, inline.use_hugepages)?);
                } else if bufs[i].len() < size {
                    bufs[i] = AlignedBuf::new(size, inline.use_hugepages)?;
                }
            }
            let res = {
                let mut scratch = bufs.iter_mut();
                let mut ops: Vec<(u64, &mut [u8])> = recycle_vec(std::mem::take(&mut s.ops));
                ops.reserve(s.requests.len());
                for (i, (_, dst)) in reads.iter_mut().enumerate() {
                    let offset = (s.requests[i].start_pba().0 + inline.pba_offset) * bs as u64;
                    let buf: &mut [u8] = match (s.direct[i], dst) {
                        (true, ForegroundDst::Whole(d)) => d,
                        _ => match scratch.next() {
                            Some(b) => &mut b.as_mut_slice()[..s.sizes[i]],
                            None => {
                                return Err(OnyxError::Config(
                                    "read_foreground_into: scratch not sized".into(),
                                ))
                            }
                        },
                    };
                    ops.push((offset, buf));
                }
                let res = inline.backend.read_many_at(&mut ops);
                s.ops = recycle_vec(ops);
                res
            };
            if let Err(e) = res {
                return Err(OnyxError::Device {
                    path: std::path::PathBuf::from("chunklet"),
                    reason: format!("chunklet read_many_at failed: {e}"),
                });
            }
            let mut scratch = bufs.iter();
            for (i, (_, dst)) in reads.iter_mut().enumerate() {
                let req = &s.requests[i];
                let staged = if s.direct[i] {
                    None
                } else {
                    scratch.next().map(|b| &b.as_slice()[..s.sizes[i]])
                };
                self.metrics.lv3_read_ops.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .lv3_read_compressed_bytes
                    .fetch_add(s.sizes[i] as u64, Ordering::Relaxed);
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                let decode_start = Instant::now();
                let mut result = decode_into(&self.metrics, req, staged, dst, bs, false);
                if let Err(OnyxError::CrcMismatch { .. }) = &result {
                    let offset = (req.start_pba().0 + inline.pba_offset) * bs as u64;
                    let again = match (staged, &*dst) {
                        (Some(raw), _) => req.read_again(&*inline.backend, offset, raw, &self.metrics),
                        (None, ForegroundDst::Whole(d)) => {
                            req.read_again(&*inline.backend, offset, d, &self.metrics)
                        }
                        (None, ForegroundDst::Members(_)) => None,
                    };
                    let staged = again.as_ref().map(|buf| buf.as_slice()).or(staged);
                    result = decode_into(&self.metrics, req, staged, dst, bs, true);
                }
                crate::diagnostic_metrics! {
                    self.metrics.record_read_pool_decode_ns(
                        ReadPoolClass::Foreground,
                        elapsed_ns(decode_start),
                    );
                }
                if let Err(e) = result {
                    if let OnyxError::CrcMismatch { expected, actual } = &e {
                        note_crc_mismatch(&self.metrics, INLINE_WORKER, req, *expected, *actual);
                    }
                    return Err(e);
                }
            }
            Ok(())
        })
    }

    fn enqueue(
        &self,
        mapping: BlockmapValue,
        return_unit: bool,
        purpose: ReadPurpose,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        let (reply_tx, reply_rx) = bounded::<OnyxResult<Vec<u8>>>(1);
        let senders = self
            .senders
            .as_ref()
            .ok_or_else(|| OnyxError::Io(std::io::Error::other("read-pool already shut down")))?;
        let sender = if purpose.is_foreground() {
            &senders.foreground
        } else {
            &senders.background
        };
        self.metrics
            .record_read_pool_enqueued(purpose.class(), purpose.metrics_index());
        sender
            .send(ReadRequest {
                mapping,
                reply: Some(reply_tx),
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                enqueued_at: Instant::now(),
                purpose,
                return_unit,
                raw_extent: None,
            })
            .map_err(|_| OnyxError::Io(std::io::Error::other("read-pool worker channel closed")))?;
        Ok(reply_rx)
    }

    fn enqueue_raw_extent(
        &self,
        first: BlockmapValue,
        mappings: Vec<BlockmapValue>,
    ) -> OnyxResult<Receiver<OnyxResult<Vec<u8>>>> {
        let (reply_tx, reply_rx) = bounded::<OnyxResult<Vec<u8>>>(1);
        let sender = &self
            .senders
            .as_ref()
            .ok_or_else(|| OnyxError::Io(std::io::Error::other("read-pool already shut down")))?
            .foreground;
        self.metrics.record_read_pool_enqueued(
            ReadPurpose::Foreground.class(),
            ReadPurpose::Foreground.metrics_index(),
        );
        sender
            .send(ReadRequest {
                mapping: first,
                reply: Some(reply_tx),
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                enqueued_at: Instant::now(),
                purpose: ReadPurpose::Foreground,
                return_unit: true,
                raw_extent: Some(mappings),
            })
            .map_err(|_| OnyxError::Io(std::io::Error::other("read-pool worker channel closed")))?;
        Ok(reply_rx)
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    /// Drop every sender so worker threads observe a closed channel and exit,
    /// then join. Idempotent — safe to call from `Drop`.
    pub fn shutdown(&mut self) {
        self.senders.take();
        for w in &mut self.workers {
            if let Some(join) = w.join.take() {
                let _ = join.join();
            }
        }
    }
}

impl Drop for ReadPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// How a read-pool worker issues IO. `Uring` is the single-fd file/blockdev
/// path (per-worker `io_uring` + fd). `Backend` is a chunklet LD shared across
/// workers — chunklet owns the cross-PD io_uring, so the worker just calls the
/// synchronous batched `read_many_at`.
enum WorkerIo {
    Uring {
        ring: IoUringSession,
        fd: RawFd,
        base_offset: u64,
        /// Keeps the `RawDevice` alive as long as the worker runs; `fd` is only
        /// valid while this field exists.
        _device: RawDevice,
    },
    Backend {
        backend: Arc<dyn BlockBackend>,
    },
}

struct WorkerCtx {
    worker_idx: usize,
    io: WorkerIo,
    pba_offset: u64,
    block_size: u32,
    use_hugepages: bool,
    metrics: Arc<EngineMetrics>,
    /// Label for error messages (device path, or "chunklet" for a backend).
    device_path: std::path::PathBuf,
}

impl WorkerCtx {
    /// Device byte offset added before the PBA mapping. A chunklet LD owns the
    /// whole linear space from 0, so its base is 0.
    fn base_offset(&self) -> u64 {
        match &self.io {
            WorkerIo::Uring { base_offset, .. } => *base_offset,
            WorkerIo::Backend { .. } => 0,
        }
    }
}

/// Per-batch scratch state — kept on the worker stack across iterations and
/// `clear()`-ed at the top of each batch so we don't pay allocator traffic for
/// five fresh `Vec`s per loop turn.
#[derive(Default)]
struct BatchScratch {
    bufs: Vec<ReadBuffer>,
    ops: Vec<UringOp>,
    requests: Vec<ReadRequest>,
    expected: Vec<u32>,
    offsets: Vec<u64>,
}

impl BatchScratch {
    fn with_capacity(cap: usize) -> Self {
        Self {
            bufs: Vec::with_capacity(cap),
            ops: Vec::with_capacity(cap),
            requests: Vec::with_capacity(cap),
            expected: Vec::with_capacity(cap),
            offsets: Vec::with_capacity(cap),
        }
    }

    fn clear(&mut self) {
        self.ops.clear();
        self.requests.clear();
        self.expected.clear();
        self.offsets.clear();
    }

    fn prepare_buffer(
        &mut self,
        slot: usize,
        read_size: usize,
        use_hugepages: bool,
    ) -> OnyxResult<&mut AlignedBuf> {
        if slot == self.bufs.len() {
            self.bufs.push(ReadBuffer {
                buf: AlignedBuf::new(read_size, use_hugepages)?,
            });
        } else if self.bufs[slot].buf.len() < read_size {
            self.bufs[slot].buf = AlignedBuf::new(read_size, use_hugepages)?;
        }
        Ok(&mut self.bufs[slot].buf)
    }
}

struct ReadBuffer {
    buf: AlignedBuf,
}

fn worker_loop(
    ctx: WorkerCtx,
    foreground_rx: Receiver<ReadRequest>,
    background_rx: Option<Receiver<ReadRequest>>,
) {
    let mut scratch = BatchScratch::with_capacity(BATCH_MAX);
    let mut batch: Vec<ReadRequest> = Vec::with_capacity(BATCH_MAX);
    loop {
        let first = match receive_next(&foreground_rx, background_rx.as_ref()) {
            Ok(req) => {
                record_queue_wait(&ctx.metrics, ctx.worker_idx, &req);
                req
            }
            Err(_) => return,
        };
        let class = first.purpose.class();
        let batch_rx = if first.purpose.is_foreground() {
            &foreground_rx
        } else {
            background_rx
                .as_ref()
                .expect("foreground-only workers cannot receive background requests")
        };
        batch.clear();
        batch.push(first);
        // The worker is unavailable to any other batch from here until the last
        // reply goes out, coalescing included — that whole span is what
        // "mean busy workers" has to count.
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let busy_start = Instant::now();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let coalesce_start = Instant::now();
        let deadline = Instant::now() + BATCH_COALESCE_WINDOW;
        loop {
            while batch.len() < BATCH_MAX {
                match batch_rx.try_recv() {
                    Ok(req) => {
                        record_queue_wait(&ctx.metrics, ctx.worker_idx, &req);
                        batch.push(req);
                    }
                    Err(_) => break,
                }
            }
            if batch.len() >= BATCH_MAX {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            match batch_rx.recv_timeout(deadline.saturating_duration_since(now)) {
                Ok(req) => {
                    record_queue_wait(&ctx.metrics, ctx.worker_idx, &req);
                    batch.push(req);
                }
                Err(_) => break,
            }
        }
        crate::diagnostic_metrics! {
            let coalesce_ns = elapsed_ns(coalesce_start);
            ctx.metrics.read_pool_coalesce_wait_ns.fetch_add(coalesce_ns, Ordering::Relaxed);
            ctx.metrics.record_read_pool_class_coalesce_wait_ns(class, coalesce_ns);
        }
        process_batch(&ctx, &mut scratch, &mut batch, class);
        crate::diagnostic_metrics! {
            ctx.metrics.record_read_pool_worker_busy_ns(class, elapsed_ns(busy_start));
        }
    }
}

/// Select the first request for a new batch. Shared workers always inspect the
/// foreground queue first; `select_biased!` preserves that ordering when both
/// queues wake together. Once a batch starts it stays within one class so a
/// foreground completion never waits for unrelated background CQEs.
fn receive_next(
    foreground_rx: &Receiver<ReadRequest>,
    background_rx: Option<&Receiver<ReadRequest>>,
) -> Result<ReadRequest, ()> {
    let Some(background_rx) = background_rx else {
        return foreground_rx.recv().map_err(|_| ());
    };
    let mut foreground_open = true;
    let mut background_open = true;
    loop {
        if foreground_open {
            match foreground_rx.try_recv() {
                Ok(req) => return Ok(req),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                Err(crossbeam_channel::TryRecvError::Disconnected) => foreground_open = false,
            }
        }
        if background_open {
            match background_rx.try_recv() {
                Ok(req) => return Ok(req),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                Err(crossbeam_channel::TryRecvError::Disconnected) => background_open = false,
            }
        }

        match (foreground_open, background_open) {
            (false, false) => return Err(()),
            (true, false) => return foreground_rx.recv().map_err(|_| ()),
            (false, true) => return background_rx.recv().map_err(|_| ()),
            (true, true) => {
                crossbeam_channel::select_biased! {
                    recv(foreground_rx) -> req => match req {
                        Ok(req) => return Ok(req),
                        Err(_) => foreground_open = false,
                    },
                    recv(background_rx) -> req => match req {
                        Ok(req) => return Ok(req),
                        Err(_) => background_open = false,
                    },
                }
            }
        }
    }
}

fn process_batch(
    ctx: &WorkerCtx,
    scratch: &mut BatchScratch,
    batch: &mut Vec<ReadRequest>,
    class: ReadPoolClass,
) {
    let bs = ctx.block_size as usize;
    scratch.clear();
    let request_count = batch.len() as u64;
    ctx.metrics
        .read_pool_requests
        .fetch_add(request_count, Ordering::Relaxed);
    ctx.metrics
        .read_pool_batches
        .fetch_add(1, Ordering::Relaxed);
    ctx.metrics
        .read_pool_batch_ops
        .fetch_add(request_count, Ordering::Relaxed);
    ctx.metrics
        .record_read_pool_worker_batch(ctx.worker_idx, request_count);
    ctx.metrics.record_read_pool_class_batch(class);

    for req in batch.drain(..) {
        let read_size = req.read_size(bs);
        if read_size == 0 {
            req.respond(Err(OnyxError::Compress(
                "ReadPool: zero-length compressed unit".into(),
            )));
            continue;
        }
        let pba = req.start_pba();
        let offset = ctx.base_offset() + (pba.0 + ctx.pba_offset) * ctx.block_size as u64;

        let slot = scratch.requests.len();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let alloc_start = Instant::now();
        if let Err(e) = scratch.prepare_buffer(slot, read_size, ctx.use_hugepages) {
            req.respond(Err(e));
            continue;
        }
        crate::diagnostic_metrics! {
            ctx.metrics.read_pool_alloc_ns.fetch_add(elapsed_ns(alloc_start), Ordering::Relaxed);
        }
        scratch.expected.push(read_size as u32);
        scratch.offsets.push(offset);
        scratch.requests.push(req);
    }

    if scratch.requests.is_empty() {
        return;
    }

    // The SQE / read_many_at op is built per IO mode so no fd is baked in here.
    match &ctx.io {
        WorkerIo::Uring { ring, fd, .. } => process_uring_submit(ctx, scratch, ring, *fd, class),
        WorkerIo::Backend { backend } => process_backend_submit(ctx, scratch, backend, class),
    }
}

/// io_uring submission + harvest for the file/blockdev path: one SQE per
/// prepared buffer, a single `io_uring_enter` for the batch, then decode each
/// completed read.
fn process_uring_submit(
    ctx: &WorkerCtx,
    scratch: &mut BatchScratch,
    ring: &IoUringSession,
    fd: RawFd,
    class: ReadPoolClass,
) {
    scratch.ops.clear();
    for i in 0..scratch.requests.len() {
        let ptr = scratch.bufs[i].buf.as_mut_ptr();
        scratch.ops.push(UringOp::Read {
            fd,
            ptr,
            len: scratch.expected[i],
            offset: scratch.offsets[i],
        });
    }

    #[cfg(any(test, feature = "diagnostic-metrics"))]
    let submit_start = Instant::now();
    let cqes = match unsafe { ring.submit_batch(&scratch.ops) } {
        Ok(c) => c,
        Err(e) => {
            crate::diagnostic_metrics! {
                ctx.metrics.record_read_pool_submit_wait_ns(
                    ctx.worker_idx,
                    class,
                    elapsed_ns(submit_start),
                );
            }
            for req in &scratch.requests {
                req.respond(Err(OnyxError::Io(std::io::Error::other(format!(
                    "read-pool submit_batch failed: {e}"
                )))));
            }
            return;
        }
    };
    crate::diagnostic_metrics! {
        ctx.metrics.record_read_pool_submit_wait_ns(
            ctx.worker_idx,
            class,
            elapsed_ns(submit_start),
        );
    }

    for i in 0..scratch.requests.len() {
        let exp_bytes = scratch.expected[i];
        let offset = scratch.offsets[i];
        let cqe = &cqes[i];
        if let Some(errno) = cqe.errno() {
            scratch.requests[i].respond(Err(OnyxError::Device {
                path: ctx.device_path.clone(),
                reason: format!("io_uring read failed at offset={offset}: errno={errno}"),
            }));
            continue;
        }
        let bytes = cqe.bytes().unwrap_or(0);
        if bytes != exp_bytes {
            scratch.requests[i].respond(Err(OnyxError::Device {
                path: ctx.device_path.clone(),
                reason: format!(
                    "io_uring short read at offset={offset}: got {bytes} of {exp_bytes}"
                ),
            }));
            continue;
        }
        finish_request(
            ctx,
            &scratch.requests[i],
            scratch.bufs[i].buf.as_slice(),
            exp_bytes,
            class,
            None,
        );
    }
}

/// Synchronous batched read for the chunklet path: hand the whole coalesced
/// batch to `read_many_at` (chunklet fans it across PDs in one submit), then
/// decode each buffer. A batch-level error fails every request in the batch.
fn process_backend_submit(
    ctx: &WorkerCtx,
    scratch: &mut BatchScratch,
    backend: &Arc<dyn BlockBackend>,
    class: ReadPoolClass,
) {
    let n = scratch.requests.len();
    let offsets: Vec<u64> = scratch.offsets[..n].to_vec();
    let expected: Vec<u32> = scratch.expected[..n].to_vec();

    #[cfg(any(test, feature = "diagnostic-metrics"))]
    let submit_start = Instant::now();
    let res = {
        let mut ops: Vec<(u64, &mut [u8])> = scratch.bufs[..n]
            .iter_mut()
            .enumerate()
            .map(|(i, rb)| {
                (
                    offsets[i],
                    &mut rb.buf.as_mut_slice()[..expected[i] as usize],
                )
            })
            .collect();
        backend.read_many_at(&mut ops)
    };
    crate::diagnostic_metrics! {
        ctx.metrics.record_read_pool_submit_wait_ns(
            ctx.worker_idx,
            class,
            elapsed_ns(submit_start),
        );
    }

    if let Err(e) = res {
        for req in &scratch.requests {
            req.respond(Err(OnyxError::Device {
                path: ctx.device_path.clone(),
                reason: format!("chunklet read_many_at failed: {e}"),
            }));
        }
        return;
    }

    for i in 0..n {
        finish_request(
            ctx,
            &scratch.requests[i],
            scratch.bufs[i].buf.as_slice(),
            expected[i],
            class,
            Some((&**backend, offsets[i])),
        );
    }
}

/// Shared CRC + decompress + reply for one successfully-read buffer. Identical
/// for the io_uring and chunklet paths once the bytes are in `buf`.
fn finish_request(
    ctx: &WorkerCtx,
    req: &ReadRequest,
    buf: &[u8],
    exp_bytes: u32,
    class: ReadPoolClass,
    device: Option<(&dyn BlockBackend, u64)>,
) {
    req.respond(decode_request(
        &ctx.metrics,
        ctx.worker_idx,
        req,
        buf,
        exp_bytes,
        class,
        device,
    ));
}

/// CRC + decompress for one successfully-read buffer, shared by the pool
/// workers and the inline foreground path. `worker_idx` only labels logs
/// (`INLINE_WORKER` for the inline path). `device` and the offset of the read
/// there are for a unit that has a wrong checksum.
fn decode_request(
    metrics: &EngineMetrics,
    worker_idx: usize,
    req: &ReadRequest,
    buf: &[u8],
    exp_bytes: u32,
    _class: ReadPoolClass,
    device: Option<(&dyn BlockBackend, u64)>,
) -> OnyxResult<Vec<u8>> {
    metrics.lv3_read_ops.fetch_add(1, Ordering::Relaxed);
    metrics
        .lv3_read_compressed_bytes
        .fetch_add(exp_bytes as u64, Ordering::Relaxed);

    // Two output modes — both share the same CRC + decompress path:
    //   return_unit=false: slice out a single 4 KB LBA (legacy).
    //   return_unit=true:  hand back the full decoded unit so the caller can
    //                      fan out multiple LBAs from one IO.
    #[cfg(any(test, feature = "diagnostic-metrics"))]
    let decode_start = Instant::now();
    let decode = |buf: &[u8], count_crc_error: bool| {
        if let Some(mappings) = req.raw_extent.as_ref() {
            decode_raw_extent(buf, mappings, metrics, count_crc_error)
        } else if req.return_unit {
            decode_unit_with_crc_accounting(buf, &req.mapping, metrics, count_crc_error)
                .map(|payload| payload.into_owned())
        } else {
            let mapping = &req.mapping;
            extract_lba_from_compressed_with_crc_accounting(buf, mapping, metrics, count_crc_error)
        }
    };
    // The others look at blocks that may have been given to somebody else meanwhile.
    let device = device.filter(|_| req.purpose.is_foreground());
    let mut result = decode(buf, device.is_none() && counts_as_crc_error(req.purpose));
    if let (Some((device, offset)), Err(OnyxError::CrcMismatch { .. })) = (device, &result) {
        let again = req.read_again(device, offset, buf, metrics);
        result = decode(again.as_ref().map_or(buf, |buf| buf.as_slice()), true);
    }
    if let Err(OnyxError::CrcMismatch { expected, actual }) = &result {
        note_crc_mismatch(metrics, worker_idx, req, *expected, *actual);
    }
    crate::diagnostic_metrics! {
        metrics.record_read_pool_decode_ns(_class, elapsed_ns(decode_start));
    }
    result
}

/// CRC + decode of one inline foreground read into its host destination.
/// `staged` is the scratch the device read into; `None` when it read straight
/// into a whole `dst` (raw bytes, checked in place). Per-LBA hit metrics match
/// `decode_raw_extent` + `ZoneManager::fan_out_unit`. `count_crc_error` as in
/// [`verify_unit_crc`]: not while the unit may still be repaired.
fn decode_into(
    metrics: &EngineMetrics,
    req: &ReadRequest,
    staged: Option<&[u8]>,
    dst: &mut ForegroundDst<'_>,
    bs: usize,
    count_crc_error: bool,
) -> OnyxResult<()> {
    let record_lbas = |lbas: usize| {
        metrics
            .read_lv3_hits
            .fetch_add(lbas as u64, Ordering::Relaxed);
        metrics
            .lv3_read_decompressed_bytes
            .fetch_add((lbas * bs) as u64, Ordering::Relaxed);
    };
    match (staged, dst) {
        (None, ForegroundDst::Whole(d)) => {
            DIRECT_DMA_READS.fetch_add(1, Ordering::Relaxed);
            match &req.raw_extent {
                Some(mappings) => verify_raw_extent(d, mappings, metrics, count_crc_error),
                None => {
                    verify_unit_crc(d, &req.mapping, metrics, count_crc_error)?;
                    record_lbas(d.len() / bs);
                    Ok(())
                }
            }
        }
        (Some(raw), ForegroundDst::Whole(d)) => match &req.raw_extent {
            Some(mappings) => {
                verify_raw_extent(raw, mappings, metrics, count_crc_error)?;
                STAGED_READS.fetch_add(1, Ordering::Relaxed);
                d.copy_from_slice(&raw[..d.len()]);
                Ok(())
            }
            None => {
                let compressed = verify_unit_crc(raw, &req.mapping, metrics, count_crc_error)?;
                decode_verified_unit_into(compressed, &req.mapping, metrics, d)?;
                if req.mapping.is_uncompressed() {
                    STAGED_READS.fetch_add(1, Ordering::Relaxed);
                } else {
                    DIRECT_DECODES.fetch_add(1, Ordering::Relaxed);
                }
                record_lbas(d.len() / bs);
                Ok(())
            }
        },
        (Some(raw), ForegroundDst::Members(members)) => {
            STAGED_READS.fetch_add(1, Ordering::Relaxed);
            let compressed = verify_unit_crc(raw, &req.mapping, metrics, count_crc_error)?;
            let copy_members = |payload: &[u8], members: &mut Vec<(&mut [u8], u16)>| {
                for (block, offset_in_unit) in members.iter_mut() {
                    let off = *offset_in_unit as usize * bs;
                    let end = off + bs;
                    if end > payload.len() || block.len() != bs {
                        return Err(OnyxError::Compress(format!(
                            "unit payload too small for offset_in_unit={offset_in_unit}: \
                             need {off}..{end}, have {}",
                            payload.len()
                        )));
                    }
                    block.copy_from_slice(&payload[off..end]);
                    record_lbas(1);
                }
                Ok(())
            };
            let needed = req.mapping.unit_original_size as usize;
            if req.mapping.is_uncompressed() {
                if needed > compressed.len() {
                    return Err(OnyxError::Compress(format!(
                        "uncompressed unit too small: {} bytes, need {needed}",
                        compressed.len()
                    )));
                }
                copy_members(&compressed[..needed], members)
            } else {
                DECODE_SCRATCH.with(|scratch| {
                    let mut scratch = scratch.borrow_mut();
                    if scratch.len() < needed {
                        scratch.resize(needed, 0);
                    }
                    let payload = &mut scratch[..needed];
                    decode_verified_unit_into(compressed, &req.mapping, metrics, payload)?;
                    copy_members(payload, members)
                })
            }
        }
        (None, ForegroundDst::Members(_)) => Err(OnyxError::Config(
            "read_foreground_into: direct read without a whole destination".into(),
        )),
    }
}

/// Log + count a CRC mismatch on one decoded read: debug for dedup probes
/// (expected when content moved), warn + victim forensics otherwise.
fn note_crc_mismatch(
    metrics: &EngineMetrics,
    worker_idx: usize,
    req: &ReadRequest,
    expected: u32,
    actual: u32,
) {
    {
        record_purpose_mismatch(metrics, req.purpose);
        if matches!(
            req.purpose,
            ReadPurpose::DedupVerify
                | ReadPurpose::DedupVerifyIndex
                | ReadPurpose::DedupVerifyCandidate
        ) {
            tracing::debug!(
                worker = worker_idx,
                purpose = ?req.purpose,
                pba = req.mapping.pba.0,
                slot_offset = req.mapping.slot_offset,
                unit_compressed_size = req.mapping.unit_compressed_size,
                unit_original_size = req.mapping.unit_original_size,
                unit_lba_count = req.mapping.unit_lba_count,
                offset_in_unit = req.mapping.offset_in_unit,
                expected_crc = expected,
                actual_crc = actual,
                raw_extent_blocks = req.raw_extent.as_ref().map_or(0, Vec::len),
                "read-pool: dedup verify mismatch"
            );
        } else {
            tracing::warn!(
                worker = worker_idx,
                purpose = ?req.purpose,
                pba = req.mapping.pba.0,
                slot_offset = req.mapping.slot_offset,
                unit_compressed_size = req.mapping.unit_compressed_size,
                unit_original_size = req.mapping.unit_original_size,
                unit_lba_count = req.mapping.unit_lba_count,
                offset_in_unit = req.mapping.offset_in_unit,
                expected_crc = expected,
                actual_crc = actual,
                raw_extent_blocks = req.raw_extent.as_ref().map_or(0, Vec::len),
                "read-pool: CRC mismatch"
            );
            dump_crc_victim_forensics(&req.mapping, req.raw_extent.as_deref());
        }
    }
}

/// DIAGNOSTIC (replay CRC hunt): per-victim forensics — last LV3 write record
/// (`ONYX_TRACE_LV3_WRITES=1`) and per-PBA allocator lifecycle trail + rebuild
/// reserved-set membership (`ONYX_PBA_TRACE=1`) for every physical block the
/// failed mapping covers. Quiet unless the env gates are on.
fn dump_crc_victim_forensics(mapping: &BlockmapValue, raw_extent: Option<&[BlockmapValue]>) {
    let mut dump_one = |m: &BlockmapValue| {
        for covered in m.physical_pbas(crate::types::BLOCK_SIZE) {
            if let Some(rec) = crate::io::engine::lookup_lv3_write_record(covered) {
                tracing::warn!(
                    pba = covered.0,
                    mapping_start_pba = m.pba.0,
                    write_seq = rec.seq,
                    write_start_pba = rec.start_pba,
                    write_block_offset = rec.block_offset,
                    write_payload_len = rec.payload_len,
                    write_payload_crc = rec.payload_crc,
                    write_padded_crc = rec.padded_crc,
                    mapping_crc = m.crc32,
                    "read-pool: last LV3 write record for covered PBA"
                );
            }
            if let Some(trail) = crate::space::free_trace::describe_pba(covered) {
                tracing::warn!(
                    pba = covered.0,
                    mapping_start_pba = m.pba.0,
                    trail = %trail,
                    "read-pool: PBA lifecycle trail"
                );
            }
        }
    };
    match raw_extent {
        Some(mappings) => {
            for m in mappings {
                dump_one(m);
            }
        }
        None => dump_one(mapping),
    }
}

#[cfg(any(test, feature = "diagnostic-metrics"))]
fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos() as u64
}

fn record_queue_wait(metrics: &EngineMetrics, _worker_idx: usize, req: &ReadRequest) {
    crate::diagnostic_metrics! {
        metrics.record_read_pool_worker_queue_wait_ns(
            _worker_idx,
            req.purpose.class(),
            Instant::now()
                .saturating_duration_since(req.enqueued_at)
                .as_nanos() as u64,
        );
    }
    #[cfg(not(any(test, feature = "diagnostic-metrics")))]
    metrics.record_read_pool_worker_dequeued(req.purpose.class());
}

fn counts_as_crc_error(purpose: ReadPurpose) -> bool {
    !matches!(
        purpose,
        ReadPurpose::DedupVerify
            | ReadPurpose::DedupVerifyIndex
            | ReadPurpose::DedupVerifyCandidate
    )
}

fn record_purpose_mismatch(metrics: &EngineMetrics, purpose: ReadPurpose) {
    match purpose {
        ReadPurpose::Foreground => &metrics.read_crc_errors_foreground,
        ReadPurpose::DedupVerify
        | ReadPurpose::DedupVerifyIndex
        | ReadPurpose::DedupVerifyCandidate => &metrics.dedup_verify_mismatches,
        ReadPurpose::DedupScanner => &metrics.read_crc_errors_dedup_scanner,
    }
    .fetch_add(1, Ordering::Relaxed);
}

fn decode_raw_extent(
    raw: &[u8],
    mappings: &[BlockmapValue],
    metrics: &EngineMetrics,
    count_crc_error: bool,
) -> OnyxResult<Vec<u8>> {
    verify_raw_extent(raw, mappings, metrics, count_crc_error)?;
    Ok(raw[..mappings.len() * BLOCK_SIZE as usize].to_vec())
}

/// Per-block CRC check of a raw extent's bytes (`raw` may be longer); counts
/// the extent's LBAs as LV3 hits on success.
fn verify_raw_extent(
    raw: &[u8],
    mappings: &[BlockmapValue],
    metrics: &EngineMetrics,
    count_crc_error: bool,
) -> OnyxResult<()> {
    let bs = BLOCK_SIZE as usize;
    let expected = mappings.len() * bs;
    if raw.len() < expected {
        return Err(OnyxError::Compress(format!(
            "raw extent too short: {} bytes, need {expected}",
            raw.len()
        )));
    }

    for (idx, mapping) in mappings.iter().enumerate() {
        let off = idx * bs;
        let end = off + bs;
        let block = &raw[off..end];
        let actual_crc = crc32fast::hash(block);
        if actual_crc != mapping.crc32 {
            if count_crc_error {
                metrics.read_crc_errors.fetch_add(1, Ordering::Relaxed);
            }
            return Err(OnyxError::CrcMismatch {
                expected: mapping.crc32,
                actual: actual_crc,
            });
        }
    }

    metrics
        .read_lv3_hits
        .fetch_add(mappings.len() as u64, Ordering::Relaxed);
    metrics
        .lv3_read_decompressed_bytes
        .fetch_add(expected as u64, Ordering::Relaxed);
    Ok(())
}

fn validate_raw_extent(mappings: &[BlockmapValue]) -> OnyxResult<()> {
    for (idx, mapping) in mappings.iter().enumerate() {
        let is_raw_block = mapping.compression == 0
            && mapping.slot_offset == 0
            && mapping.unit_compressed_size == BLOCK_SIZE
            && mapping.unit_original_size == BLOCK_SIZE
            && mapping.unit_lba_count == 1
            && mapping.offset_in_unit == 0;
        if !is_raw_block {
            return Err(OnyxError::Config(format!(
                "ReadPool raw extent contains non-raw mapping at index {idx}: {mapping:?}"
            )));
        }
        if idx > 0 && mapping.pba.0 != mappings[idx - 1].pba.0 + 1 {
            return Err(OnyxError::Config(format!(
                "ReadPool raw extent PBAs are not contiguous at index {idx}: {} after {}",
                mapping.pba.0,
                mappings[idx - 1].pba.0
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
