// ublk frontend: exposes a Linux block device via the ublk kernel module.
// This module is only compiled on Linux (cfg(target_os = "linux")).

use std::cell::Cell;
use std::mem::MaybeUninit;
use std::os::fd::RawFd;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use libublk::ctrl::{UblkCtrl, UblkCtrlBuilder};
use libublk::io::{BufDescList, UblkDev, UblkIOCtx, UblkQueue};
use libublk::{sys, BufDesc, UblkError, UblkFlags, UblkIORes, UblkUringData};
use onyx_metadb::VolumeOrdinal;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use crossbeam_channel::{Receiver, Sender};
use io_uring::{opcode, types};

use crate::buffer::pool::{BufferAppendTicket, Request};
use crate::config::UblkConfig;
use crate::error::{OnyxError, OnyxResult};
use crate::frontend::devices::{Ready, LINKS};
use crate::frontend::{control, leftovers, links};
use crate::io::aligned::AlignedBuf;
use crate::metrics::VolumeMetrics;
use crate::types::{Lba, VolumeConfig, VolumeUuid, BLOCK_SIZE, SECTOR_SIZE};
use crate::worker_queue::{group_sizes, LoadTicket, WorkerQueue};
use crate::volume::OnyxVolume;
use crate::zone::manager::ZoneManager;

/// ublk target that routes IO through the ZoneManager
pub struct OnyxUblkTarget {
    config: UblkConfig,
    zone_manager: Arc<ZoneManager>,
    vol_id: String,
    vol_ord: VolumeOrdinal,
    device_size_bytes: u64,
    vol_created_at: u64,
    served: Arc<OnyxVolume>,
    uuid: VolumeUuid,
}

#[derive(Clone)]
struct IoWorkerContext {
    zone_manager: Arc<ZoneManager>,
    vol_id: String,
    vol_ord: VolumeOrdinal,
    vol_created_at: u64,
    served: Arc<OnyxVolume>,
    vol_metrics: Arc<VolumeMetrics>,
    block_size: u64,
    sector_size: u64,
}

/// One host request handed to an io worker. It carries no data: with
/// `UBLK_F_USER_COPY` the request's pages stay in the kernel until the worker
/// copies them with `pread` / `pwrite` on the queue's char device.
struct QueuedIo {
    tag: u16,
    op: u32,
    start_sector: u64,
    nr_sectors: u32,
    queued_at: Instant,
    /// Where this request's result goes. Carried per request (not per worker)
    /// so one shared worker pool can serve every queue: a worker never needs
    /// to know which queue it is currently working for.
    sinks: Arc<QueueSinks>,
}

/// Reply path of one ublk queue: completions land on `completion_tx`, writes
/// that still owe durability go to that queue's dispatcher, and `event_fd`
/// wakes the queue thread so it drains them.
struct QueueSinks {
    completion_tx: Sender<CompletedIo>,
    /// Routed through `DurabilityIntake` even when this queue owns its single
    /// private dispatcher, so both paths have one type and the receiver bound
    /// applies no matter which is configured.
    durability_tx: Arc<DurabilityIntake>,
    event_fd: RawFd,
    /// This queue's id and the device's `/dev/ublkcN`: together with a tag
    /// they name a request's pages for `pread` / `pwrite`
    /// (`UblkIOCtx::ublk_user_copy_pos`).
    qid: u16,
    cdev_fd: RawFd,
}

/// Route each request to the io worker group with the fewest outstanding
/// requests instead of round-robin. Off = the rotor.
///
/// The pool's 32 workers sit on 4 channels of 8 (crossbeam's waker is
/// O(parked receivers) under one mutex — `worker_queue::MAX_RECEIVERS_PER_CHANNEL`),
/// and an unbounded group never reports full, so the rotor sends a request to
/// a group whose 8 workers are all busy while another group's workers are
/// parked. nvme-box 2026-10-08 (QD256 randrw 70/30): a read waited 665 us for
/// a worker (51 % of its engine latency) while ~10 of 32 workers slept waiting
/// for work; a 4 x M/G/8 round-robin simulation at the measured service times
/// waits 5-7x longer than one M/G/32, and least-loaded routing recovers it.
///
/// Default on. Box A/B (6 interleaved 120 s segments, one process): read
/// queue wait 569/839, 682/807, 877/908 us and engine-side read latency
/// -19 / -7 / -3.5 %, write -18 / -5 / -6 % (on/off, every pair); MiB/s
/// +3.1 / -3.9 / -3.4 % (mean -1.4 %, inside the spread, ring% 15..86). At
/// fixed QD the host-visible MEAN latency therefore did not move: the wait left
/// the engine's window (futex +11 %, ctx-sw +7.6 % — a redirected request wakes
/// a parked worker that a busy group's finishing worker would not have needed).
static IO_WORKER_JSQ: AtomicBool = AtomicBool::new(true);
/// Requests the least-loaded pick sent somewhere other than the rotor's group.
static JSQ_REDIRECTS: AtomicU64 = AtomicU64::new(0);
/// Requests routed to the io worker pool.
static IO_ROUTED: AtomicU64 = AtomicU64::new(0);

pub fn io_worker_jsq_enabled() -> bool {
    IO_WORKER_JSQ.load(Ordering::Relaxed)
}

pub fn set_io_worker_jsq_enabled(enabled: bool) {
    IO_WORKER_JSQ.store(enabled, Ordering::Relaxed);
}

/// `(routed, redirected)` since start — the switch's self-proof: `redirected`
/// moves only under `on`.
pub fn io_worker_jsq_stats() -> (u64, u64) {
    (
        IO_ROUTED.load(Ordering::Relaxed),
        JSQ_REDIRECTS.load(Ordering::Relaxed),
    )
}

/// Runtime switch `io-write-pool`: every WRITE goes to a separate pool of
/// `ublk.write_io_workers` threads (`ublk-io-wr-<i>`) instead of the shared io
/// worker pool, so a host read never queues behind a write. DISCARDs, which
/// can take long too, have threads of their own (`ublk-io-trim-<i>`): when
/// LV3 is full the write pool is full of writes that wait for the space which
/// a discard gives back. Off = one pool for all, as before. The pools exist
/// either way (shared mode only), so the switch can flip on a live device.
///
/// Why: a WRITE runs on its io worker until its LV2 append is reserved, and a
/// full shard ring parks it there (`reserve_append`, ring-space wait) — while
/// reads queue FIFO behind it in the same groups. nvme-box 2026-10-15 (QD256
/// randrw 70/30): ring-space waits held 0.7-3.8 of the 32 workers on average,
/// 4.3-8.8 once the foreground ran SCHED_RR (`tools/fg_sched.py`) and the
/// drain got less CPU; write throttle and stage-window waits were 0. The
/// separate pool also bounds how many appenders can park on a full ring.
///
/// On by default since 2026-12-23: with the ring full, the longest read of a
/// read-only client went from 2.2 s to 0.05 s and its p99.9 from 830 to 25 ms.
static IO_WRITE_POOL: AtomicBool = AtomicBool::new(true);
/// Requests sent to the write pool or the one for DISCARDs.
static WRITE_POOL_ROUTED: AtomicU64 = AtomicU64::new(0);

/// Tells our devices from those of other programs (`leftovers.rs`).
pub(super) const DEVICE_NAME_PREFIX: &str = "onyx-";

const DEFAULT_WRITE_IO_WORKERS: usize = 8;
const DISCARD_IO_WORKERS: usize = 2;

pub fn io_write_pool_enabled() -> bool {
    IO_WRITE_POOL.load(Ordering::Relaxed)
}

pub fn set_io_write_pool_enabled(enabled: bool) {
    IO_WRITE_POOL.store(enabled, Ordering::Relaxed);
}

/// `(routed, write_pool)` since start — the switch's self-proof: `write_pool`
/// moves only under `on`.
pub fn io_write_pool_stats() -> (u64, u64) {
    (
        IO_ROUTED.load(Ordering::Relaxed),
        WRITE_POOL_ROUTED.load(Ordering::Relaxed),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IoPool {
    /// Requests that do not wait for others: READ, and FLUSH, which has nothing left to do.
    Shared,
    Write,
    Discard,
}

/// Where a request of `op` belongs. `separate`: `io-write-pool` is on.
fn pool_of(op: u32, separate: bool) -> IoPool {
    match op {
        sys::UBLK_IO_OP_READ | sys::UBLK_IO_OP_FLUSH => IoPool::Shared,
        _ if !separate => IoPool::Shared,
        sys::UBLK_IO_OP_WRITE => IoPool::Write,
        _ => IoPool::Discard,
    }
}

/// Runtime switch `io-workers-wide`: the shared io worker pool serves with all
/// `ublk.io_workers_wide` workers it was spawned with instead of the first
/// `io_workers` of them (rounded up to whole groups of
/// `worker_queue::MAX_RECEIVERS_PER_CHANNEL`). Off = `io_workers`, as before.
///
/// Why: the pool's 32 workers run ~90 % busy at QD256 and a read waits for one
/// longer than it is served (2026-10-15: rd qwait 1.1 ms, worker 0.46 ms at
/// j32d8). X stayed at ~77k IOPS whatever was freed outside the pool — client
/// threads, a third ublk queue thread, SCHED_RR for the foreground, or 8 fewer
/// engine CPUs — which is what a pool whose capacity is workers / service time
/// would do. `io_workers = 32` was set as a floor before read-inline and user
/// copy moved LV3 reads and data copies onto the worker.
static IO_WORKERS_WIDE: AtomicBool = AtomicBool::new(false);
/// Requests the shared pool routed past its `io_workers` groups (switch on).
static WIDE_ROUTED: AtomicU64 = AtomicU64::new(0);

pub fn io_workers_wide_enabled() -> bool {
    IO_WORKERS_WIDE.load(Ordering::Relaxed)
}

pub fn set_io_workers_wide_enabled(enabled: bool) {
    IO_WORKERS_WIDE.store(enabled, Ordering::Relaxed);
}

/// `(routed, wide)` since start — the switch's self-proof: `wide` moves only
/// under `on`, and only on a pool spawned wider than `io_workers`.
pub fn io_workers_wide_stats() -> (u64, u64) {
    (
        IO_ROUTED.load(Ordering::Relaxed),
        WIDE_ROUTED.load(Ordering::Relaxed),
    )
}

/// Runtime switch `io-cascade-wake`: an idle ublk io worker parks on its
/// group's `worker_queue::GroupParker` instead of inside the crossbeam
/// channel, so the queue thread's send stops paying a futex wake (and the
/// scheduler's idle-CPU search) per request. A queue thread wakes at most one
/// worker per group while no wake is in flight; a worker that takes an item
/// wakes as many more as the backlog behind it needs
/// (`LoadTicket::recv_cascade`). Off = crossbeam's own receive, as before.
///
/// Why: with `io-workers-wide` the pool has idle workers, and nvme-box
/// 2026-10-15 measured the two busy queue threads spending ~20 % of their
/// cycles waking them (perf, `/root/perfrun/qperf`), saturating at 0.79 CPU
/// each and cutting IOPS 3-9 % although a read's queue wait fell 50-88 %.
static IO_CASCADE_WAKE: AtomicBool = AtomicBool::new(false);

pub fn io_cascade_wake_enabled() -> bool {
    IO_CASCADE_WAKE.load(Ordering::Relaxed)
}

pub fn set_io_cascade_wake_enabled(enabled: bool) {
    IO_CASCADE_WAKE.store(enabled, Ordering::Relaxed);
}

/// The groups a pool routes over: `base` normally, `total` when widened.
fn active_groups(base: usize, total: usize, wide: bool) -> usize {
    if wide {
        total
    } else {
        base.min(total)
    }
}

/// Route `item` within the first `active` groups of `queue`; a pick at or past
/// `base` counts as a widened route.
fn route_io(
    queue: &WorkerQueue<QueuedIo>,
    item: QueuedIo,
    active: usize,
    base: usize,
) -> Result<(), crossbeam_channel::SendError<QueuedIo>> {
    let (group, redirected) = queue.send_routed_in(item, io_worker_jsq_enabled(), active)?;
    IO_ROUTED.fetch_add(1, Ordering::Relaxed);
    if redirected {
        JSQ_REDIRECTS.fetch_add(1, Ordering::Relaxed);
    }
    if group >= base {
        WIDE_ROUTED.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

struct CompletedIo {
    tag: u16,
    op: u32,
    res: i32,
    elapsed_ns: u64,
    queue_wait_ns: u64,
    worker_ns: u64,
    completed_at: Instant,
}

enum IoWorkerResult {
    Complete(i32),
    AwaitDurability {
        res: i32,
        tickets: Vec<BufferAppendTicket>,
    },
}

struct PendingDurableIo {
    tag: u16,
    op: u32,
    res: i32,
    queued_at: Instant,
    queue_wait_ns: u64,
    worker_ns: u64,
    tickets: Vec<BufferAppendTicket>,
    /// Carried per-item (like `QueuedIo::sinks`) so a durability dispatcher
    /// pool shared across queues can complete each item on the queue it
    /// actually belongs to, rather than the dispatcher needing to be that
    /// queue's own private thread.
    sinks: Arc<QueueSinks>,
}

const OPPORTUNISTIC_COMPLETION_DRAIN_MAX: usize = 8;

/// Copy `dst.len()` bytes of a request's data, from byte `offset` on, out of
/// the kernel into `dst` (`UBLK_F_USER_COPY`: `pread` on `/dev/ublkcN` reads a
/// WRITE's pages). Runs on the io worker, so the copy is spread over the pool
/// instead of serialised on the queue thread, and lands where the bytes are
/// going (the LV2 payload) rather than in a staging buffer.
fn copy_from_request(
    sinks: &QueueSinks,
    tag: u16,
    offset: usize,
    dst: &mut [MaybeUninit<u8>],
) -> OnyxResult<()> {
    let mut done = 0usize;
    while done < dst.len() {
        let pos = UblkIOCtx::ublk_user_copy_pos(sinks.qid, tag, (offset + done) as u32);
        // SAFETY: the pointer and length name the unfilled tail of `dst`.
        let n = unsafe {
            libc::pread(
                sinks.cdev_fd,
                dst[done..].as_mut_ptr().cast(),
                dst.len() - done,
                pos as libc::off_t,
            )
        };
        match n {
            n if n > 0 => done += n as usize,
            0 => {
                return Err(OnyxError::Ublk(format!(
                    "user copy: request {}:{tag} ended at byte {} of {}",
                    sinks.qid,
                    offset + done,
                    offset + dst.len()
                )))
            }
            _ => {
                let err = std::io::Error::last_os_error();
                if err.kind() != std::io::ErrorKind::Interrupted {
                    return Err(OnyxError::Ublk(format!(
                        "user copy: pread of request {}:{tag}: {err}",
                        sinks.qid
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Copy a READ's result into the request's pages in the kernel (`pwrite` on
/// `/dev/ublkcN`), on the io worker — see [`copy_from_request`].
fn copy_to_request(sinks: &QueueSinks, tag: u16, src: &[u8]) -> OnyxResult<()> {
    let mut done = 0usize;
    while done < src.len() {
        let pos = UblkIOCtx::ublk_user_copy_pos(sinks.qid, tag, done as u32);
        // SAFETY: the pointer and length name the unwritten tail of `src`.
        let n = unsafe {
            libc::pwrite(
                sinks.cdev_fd,
                src[done..].as_ptr().cast(),
                src.len() - done,
                pos as libc::off_t,
            )
        };
        match n {
            n if n > 0 => done += n as usize,
            0 => {
                return Err(OnyxError::Ublk(format!(
                    "user copy: request {}:{tag} took {done} of {} bytes",
                    sinks.qid,
                    src.len()
                )))
            }
            _ => {
                let err = std::io::Error::last_os_error();
                if err.kind() != std::io::ErrorKind::Interrupted {
                    return Err(OnyxError::Ublk(format!(
                        "user copy: pwrite of request {}:{tag}: {err}",
                        sinks.qid
                    )));
                }
            }
        }
    }
    Ok(())
}

/// An io worker's buffer for request data that does not go straight to its
/// destination: a READ's result (raw extents DMA into it, see
/// `ReadPool::read_foreground_into`, hence 4 KiB alignment) and an unaligned
/// WRITE's data. One per worker, reused: a worker serves one request at a
/// time and its bytes are back in the kernel before the next.
#[derive(Default)]
struct WorkerBuf(Option<AlignedBuf>);

impl WorkerBuf {
    /// Smallest allocation, so the 4k-32k mix never regrows it.
    const MIN: usize = 256 * 1024;

    fn get(&mut self, len: usize) -> OnyxResult<&mut [u8]> {
        if self.0.as_ref().is_none_or(|buf| buf.len() < len) {
            let size = len.max(Self::MIN).next_multiple_of(BLOCK_SIZE as usize);
            self.0 = Some(AlignedBuf::new(size, false)?);
        }
        let buf = self.0.as_mut().expect("allocated above");
        Ok(&mut buf.as_mut_slice()[..len])
    }
}

/// `&mut [u8]` as a destination for [`copy_from_request`].
fn as_uninit(buf: &mut [u8]) -> &mut [MaybeUninit<u8>] {
    // SAFETY: `MaybeUninit<u8>` has `u8`'s layout, and the callee only writes
    // initialised bytes.
    unsafe { &mut *(buf as *mut [u8] as *mut [MaybeUninit<u8>]) }
}

impl IoWorkerContext {
    /// Serve one request on this io worker, moving its data with user copy:
    /// an aligned WRITE is read from the kernel straight into its LV2 payload
    /// and owes durability; a READ is assembled in `buf` and written back to
    /// the kernel before it completes.
    fn handle_request(&self, req: &QueuedIo, buf: &mut WorkerBuf) -> IoWorkerResult {
        let offset_bytes = req.start_sector * self.sector_size;
        let io_bytes = req.nr_sectors as u64 * self.sector_size;
        let io_len = io_bytes as usize;
        let sinks = &req.sinks;
        match req.op {
            sys::UBLK_IO_OP_WRITE
                if offset_bytes.is_multiple_of(self.block_size)
                    && io_bytes.is_multiple_of(self.block_size) =>
            {
                let start_lba = Lba(offset_bytes / self.block_size);
                let lba_count = (io_bytes / self.block_size) as u32;
                match self.zone_manager.submit_write_deferred_filled(
                    &self.vol_id,
                    start_lba,
                    lba_count,
                    self.vol_created_at,
                    |dst, offset| copy_from_request(sinks, req.tag, offset, dst),
                ) {
                    Ok(tickets) => IoWorkerResult::AwaitDurability {
                        res: io_bytes as i32,
                        tickets,
                    },
                    Err(err) => {
                        let place = (start_lba.0 * self.block_size, io_bytes);
                        IoWorkerResult::Complete(write_failed(&err, place))
                    }
                }
            }
            sys::UBLK_IO_OP_WRITE | sys::UBLK_IO_OP_READ => {
                let data = match buf.get(io_len) {
                    Ok(data) => data,
                    Err(err) => {
                        tracing::error!(io_len, error = %err, "ublk worker buffer");
                        return IoWorkerResult::Complete(-libc::EIO);
                    }
                };
                if req.op == sys::UBLK_IO_OP_WRITE {
                    if let Err(err) = copy_from_request(sinks, req.tag, 0, as_uninit(data)) {
                        tracing::error!(error = %err, "ublk write data");
                        return IoWorkerResult::Complete(-libc::EIO);
                    }
                    return IoWorkerResult::Complete(self.handle_io(
                        req.op,
                        req.start_sector,
                        req.nr_sectors,
                        data,
                    ));
                }
                let res = self.handle_io(req.op, req.start_sector, req.nr_sectors, data);
                if res < 0 {
                    return IoWorkerResult::Complete(res);
                }
                match copy_to_request(sinks, req.tag, data) {
                    Ok(()) => IoWorkerResult::Complete(res),
                    Err(err) => {
                        tracing::error!(error = %err, "ublk read data");
                        IoWorkerResult::Complete(-libc::EIO)
                    }
                }
            }
            _ => IoWorkerResult::Complete(self.handle_io(
                req.op,
                req.start_sector,
                req.nr_sectors,
                &mut [],
            )),
        }
    }

    fn handle_io(&self, op: u32, start_sector: u64, nr_sectors: u32, io_slice: &mut [u8]) -> i32 {
        let offset_bytes = start_sector * self.sector_size;
        let io_bytes = nr_sectors as u64 * self.sector_size;
        let io_len = io_bytes as usize;

        if matches!(op, sys::UBLK_IO_OP_READ | sys::UBLK_IO_OP_WRITE) && io_len > io_slice.len() {
            tracing::error!(
                io_len,
                buf_len = io_slice.len(),
                "ublk request exceeds queue buffer size"
            );
            return -(libc::EIO as i32);
        }

        match op {
            sys::UBLK_IO_OP_READ => {
                self.handle_read(offset_bytes, io_bytes, &mut io_slice[..io_len])
            }
            sys::UBLK_IO_OP_WRITE => self.handle_write(offset_bytes, io_bytes, &io_slice[..io_len]),
            sys::UBLK_IO_OP_FLUSH => 0,
            sys::UBLK_IO_OP_DISCARD => self.handle_discard(offset_bytes, io_bytes),
            _ => -(libc::ENOTSUP as i32),
        }
    }

    fn handle_read(&self, offset_bytes: u64, io_bytes: u64, out: &mut [u8]) -> i32 {
        let (vol_id, generation) = (&self.vol_id, self.vol_created_at);
        match self.zone_manager.read_bytes(vol_id, self.vol_ord, offset_bytes, generation, out) {
            Ok(()) => io_bytes as i32,
            Err(error) => {
                tracing::error!(offset_bytes, io_bytes, %error, "read failed");
                -libc::EIO
            }
        }
    }

    fn handle_write(&self, offset_bytes: u64, io_bytes: u64, req: &[u8]) -> i32 {
        if offset_bytes % self.block_size == 0 && io_bytes % self.block_size == 0 {
            let start_lba = Lba(offset_bytes / self.block_size);
            let lba_count = (io_bytes / self.block_size) as u32;
            return if let Err(e) = self.zone_manager.submit_write(
                &self.vol_id,
                start_lba,
                lba_count,
                req,
                self.vol_created_at,
            ) {
                write_failed(&e, (offset_bytes, io_bytes))
            } else {
                io_bytes as i32
            };
        }

        // Sub-4K head/tail blocks: read-modify-write under the block lock.
        match self.zone_manager.submit_write_partial(
            &self.vol_id,
            offset_bytes,
            req,
            self.vol_created_at,
        ) {
            Ok(()) => io_bytes as i32,
            Err(e) => write_failed(&e, (offset_bytes, io_bytes)),
        }
    }

    fn handle_discard(&self, offset_bytes: u64, io_bytes: u64) -> i32 {
        // It goes by the name of the volume. The handle knows when that is another one's.
        match self.served.discard(offset_bytes, io_bytes) {
            Ok(()) => io_bytes as i32,
            Err(error) => {
                tracing::error!(offset_bytes, io_bytes, %error, "discard failed");
                -libc::EIO
            }
        }
    }
}

/// What the kernel gets for a write that failed. File systems tell a full device from a
/// broken one.
fn write_failed(error: &OnyxError, (offset, bytes): (u64, u64)) -> i32 {
    if matches!(error, OnyxError::SpaceExhausted) {
        // The log says when that begins and ends. There can be thousands of these a second.
        return -libc::ENOSPC;
    }
    tracing::error!(offset, bytes, %error, "write failed");
    -libc::EIO
}

fn eventfd_write(fd: RawFd) {
    let value = 1u64.to_ne_bytes();
    let rc = unsafe { libc::write(fd, value.as_ptr().cast(), value.len()) };
    if rc < 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EAGAIN) {
            tracing::warn!(error = %err, "failed to wake ublk queue eventfd");
        }
    }
}

fn drain_eventfd(fd: RawFd) {
    loop {
        let mut value = 0u64;
        let rc = unsafe {
            libc::read(
                fd,
                (&mut value as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        if rc == std::mem::size_of::<u64>() as isize {
            continue;
        }
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EAGAIN) {
                tracing::warn!(error = %err, "failed to drain ublk queue eventfd");
            }
        }
        break;
    }
}

fn submit_eventfd_poll(q: &UblkQueue, event_fd: RawFd, qid: u16) {
    let sqe = opcode::PollAdd::new(types::Fd(event_fd), libc::POLLIN as _)
        .build()
        .user_data(
            UblkUringData::Target as u64 | ((sys::UBLK_IO_OP_FLUSH as u64) << 16) | qid as u64,
        );
    if let Err(err) = q.ublk_submit_sqe_sync(sqe) {
        tracing::error!(error = ?err, "failed to submit ublk eventfd poll");
    }
}

fn record_completed_io_metrics(
    ctx: &IoWorkerContext,
    op: u32,
    res: i32,
    elapsed_ns: u64,
    queue_wait_ns: u64,
    worker_ns: u64,
    completion_wait_ns: u64,
) {
    let of_volume = &ctx.vol_metrics;
    let (ops, total, errors) = match op {
        sys::UBLK_IO_OP_READ => (&of_volume.read_ops, &of_volume.read_bytes, &of_volume.read_errors),
        sys::UBLK_IO_OP_WRITE => {
            (&of_volume.write_ops, &of_volume.write_bytes, &of_volume.write_errors)
        }
        _ => return,
    };
    if res < 0 {
        errors.fetch_add(1, Ordering::Relaxed);
    }
    if res <= 0 {
        return;
    }

    let bytes = res as u64;
    ops.fetch_add(1, Ordering::Relaxed);
    total.fetch_add(bytes, Ordering::Relaxed);
    let metrics = ctx.zone_manager.metrics();
    match op {
        sys::UBLK_IO_OP_READ => {
            metrics.volume_read_ops.fetch_add(1, Ordering::Relaxed);
            metrics
                .volume_read_bytes
                .fetch_add(bytes, Ordering::Relaxed);
            metrics
                .volume_read_total_ns
                .fetch_add(elapsed_ns, Ordering::Relaxed);
            metrics
                .ublk_read_queue_wait_ns
                .fetch_add(queue_wait_ns, Ordering::Relaxed);
            metrics
                .ublk_read_worker_ns
                .fetch_add(worker_ns, Ordering::Relaxed);
            metrics
                .ublk_read_completion_wait_ns
                .fetch_add(completion_wait_ns, Ordering::Relaxed);
        }
        sys::UBLK_IO_OP_WRITE => {
            metrics.record_ublk_write_stages(queue_wait_ns, worker_ns, completion_wait_ns);
            metrics.volume_write_ops.fetch_add(1, Ordering::Relaxed);
            metrics
                .volume_write_bytes
                .fetch_add(bytes, Ordering::Relaxed);
            metrics
                .volume_write_total_ns
                .fetch_add(elapsed_ns, Ordering::Relaxed);
            metrics
                .ublk_write_queue_wait_ns
                .fetch_add(queue_wait_ns, Ordering::Relaxed);
            metrics
                .ublk_write_worker_ns
                .fetch_add(worker_ns, Ordering::Relaxed);
            metrics
                .ublk_write_completion_wait_ns
                .fetch_add(completion_wait_ns, Ordering::Relaxed);
        }
        _ => {}
    }
}

/// Spawn IO worker threads that drain `request_rx`.
///
/// `name_prefix` / `affinity_base` differ between the two topologies:
/// * private pool — one call per queue, `ublk-q<qid>-worker-<i>`, affinity index
///   `qid * workers + i` (decodable back to qid for NUMA pod routing);
/// * shared pool — one call for the device, `ublk-io-worker-<i>`, affinity index
///   `i`, and every worker can serve every queue.
/// `receivers` comes from `WorkerQueue::build`: one entry per worker, so no
/// more than `worker_queue::MAX_RECEIVERS_PER_CHANNEL` of them share a channel.
/// Cloning ONE receiver per worker here is what made this pool's wake path
/// O(pool size) under a single mutex — see that constant.
fn spawn_io_workers(
    name_prefix: String,
    affinity_base: usize,
    ctx: IoWorkerContext,
    receivers: Vec<(Receiver<QueuedIo>, LoadTicket)>,
) -> Vec<JoinHandle<()>> {
    receivers
        .into_iter()
        .enumerate()
        .map(|(worker_idx, (rx, ticket))| {
            let ctx = ctx.clone();
            let name = format!("{name_prefix}{worker_idx}");
            thread::Builder::new()
                .name(name)
                .spawn(move || {
                    crate::affinity::bind_current(
                        crate::affinity::ThreadRole::Ublk,
                        affinity_base + worker_idx,
                    );
                    let mut buf = WorkerBuf::default();
                    let front_wait = &ctx.zone_manager.metrics().front_wait;
                    // When this worker last became free. A write queued after it
                    // waited only for this worker's wake; one queued before it
                    // waited behind this worker's previous request.
                    let mut idle_since = Instant::now();
                    while let Ok(req) = if io_cascade_wake_enabled() {
                        ticket.recv_cascade(&rx)
                    } else {
                        crate::wait::io_recv(&rx)
                    } {
                        let sinks = req.sinks.clone();
                        let tx = &sinks.completion_tx;
                        let durable_tx = &sinks.durability_tx;
                        let event_fd = sinks.event_fd;
                        let worker_start = Instant::now();
                        let queue_wait_ns = req.queued_at.elapsed().as_nanos() as u64;
                        if req.op == sys::UBLK_IO_OP_WRITE {
                            front_wait
                                .record_write_queue_wait(req.queued_at >= idle_since, queue_wait_ns);
                        }
                        let result = {
                            let _request = Request::came_at(req.queued_at);
                            ctx.handle_request(&req, &mut buf)
                        };
                        // Free for the next item: what is left (durability
                        // handoff, completion send) does not block.
                        ticket.done();
                        idle_since = Instant::now();
                        let worker_ns = worker_start.elapsed().as_nanos() as u64;
                        let res = match result {
                            IoWorkerResult::Complete(res) => res,
                            IoWorkerResult::AwaitDurability { res, tickets } => {
                                let item = PendingDurableIo {
                                    tag: req.tag,
                                    op: req.op,
                                    res,
                                    queued_at: req.queued_at,
                                    queue_wait_ns,
                                    worker_ns,
                                    tickets,
                                    sinks: sinks.clone(),
                                };
                                match durable_tx.submit(item) {
                                    Ok(None) => {}
                                    Ok(Some(item)) => {
                                        if !complete_durable_io(item) {
                                            break;
                                        }
                                    }
                                    Err(()) => break,
                                }
                                continue;
                            }
                        };
                        let completed = CompletedIo {
                            tag: req.tag,
                            op: req.op,
                            res,
                            elapsed_ns: req.queued_at.elapsed().as_nanos() as u64,
                            queue_wait_ns,
                            worker_ns,
                            completed_at: Instant::now(),
                        };
                        if tx.send(completed).is_err() {
                            break;
                        }
                        eventfd_write(event_fd);
                    }
                })
                .unwrap_or_else(|err| panic!("failed to spawn ublk worker: {err}"))
        })
        .collect()
}

/// Runtime switch `durable-self-arm`: the io worker parks a write that owes
/// durability on its dispatcher group itself and arms the tickets' wake there,
/// instead of sending it down the dispatcher channel. The send woke a parked
/// dispatcher for every write (24k/s on the box, ~1.1 per write — memory
/// `wake_edge_graph_2026_10_02`) only so the dispatcher could arm a wake it
/// then slept on; with the switch on a dispatcher wakes only when LV2
/// durability advances. `off` = the channel, which reaches the same
/// [`DurableGroup::park`] on the dispatcher's side.
///
/// Default on. nvme-box, QD256 randrw 70/30, 6 interleaved 120 s segments in
/// one process: the io-worker -> ublk-durable wake edge 22-31k/s -> 35-59/s,
/// futex -19 %, ctx-switches -8 % (both beyond either arm's spread); mean
/// write latency on/off 2117/2239, 2478/2451, 2408/2442 us (neutral), engine
/// CPU and MiB/s inside the spread.
static DURABLE_SELF_ARM: AtomicBool = AtomicBool::new(true);
/// Writes parked on a group by the io worker (switch on).
static SELF_ARM_PARKED: AtomicU64 = AtomicU64::new(0);
/// Writes the io worker found already durable at arm time and completed itself.
static SELF_ARM_RESOLVED: AtomicU64 = AtomicU64::new(0);
/// Writes sent down the dispatcher channel (switch off).
static DURABLE_ROUTED: AtomicU64 = AtomicU64::new(0);

pub fn durable_self_arm_enabled() -> bool {
    DURABLE_SELF_ARM.load(Ordering::Relaxed)
}

pub fn set_durable_self_arm_enabled(enabled: bool) {
    DURABLE_SELF_ARM.store(enabled, Ordering::Relaxed);
}

/// `(parked, resolved, routed)` since start — the switch's self-proof: the
/// first two move only under `on`, the third only under `off`.
pub fn durable_self_arm_stats() -> (u64, u64, u64) {
    (
        SELF_ARM_PARKED.load(Ordering::Relaxed),
        SELF_ARM_RESOLVED.load(Ordering::Relaxed),
        DURABLE_ROUTED.load(Ordering::Relaxed),
    )
}

/// The writes one dispatcher group is watching, and the edge-coalesced wake
/// their tickets are armed with. Shared by every dispatcher of the group (at
/// most `MAX_RECEIVERS_PER_CHANNEL`), so a write can be parked by whichever
/// thread holds it — the io worker or a dispatcher — and completed by
/// whichever dispatcher the next durability advance wakes.
struct DurableGroup {
    pending: parking_lot::Mutex<Vec<PendingDurableIo>>,
    wake_tx: Sender<()>,
}

impl DurableGroup {
    /// Park `item` until its tickets are durable. Returns it back when no
    /// ticket armed a wake (all already durable, or failed): nothing would
    /// ever wake for it, so the caller completes it with
    /// [`complete_durable_io`].
    fn park(&self, item: PendingDurableIo) -> Option<PendingDurableIo> {
        let mut pending = self.pending.lock();
        pending.push(item);
        // Arm AFTER the push and under the lock: a wake registered here can
        // only fire once the item is visible to a dispatcher's scan, so it
        // cannot be lost. Lock order is group -> LV2 shard state; the advance
        // that fires the wake releases the shard state before it sends.
        let item = pending.last().expect("just pushed");
        let mut armed = false;
        for ticket in &item.tickets {
            // `Err` = fenced: poll reports it as `Failed` either way.
            armed |= matches!(ticket.arm_wakeup(&self.wake_tx), Ok(false));
        }
        if armed {
            None
        } else {
            pending.pop()
        }
    }

    /// Move every parked write that is no longer pending into `ready`.
    fn take_ready(&self, ready: &mut Vec<(PendingDurableIo, UblkDurabilityAction)>) {
        let mut pending = self.pending.lock();
        let mut idx = 0;
        while idx < pending.len() {
            let action = ublk_durability_action(
                pending[idx]
                    .tickets
                    .iter()
                    .map(BufferAppendTicket::poll_durability),
            );
            if matches!(action, UblkDurabilityAction::Pending) {
                idx += 1;
            } else {
                ready.push((pending.swap_remove(idx), action));
            }
        }
    }
}

/// A durability dispatcher pool's intake: the `WorkerQueue` the `off` path
/// sends on, plus one [`DurableGroup`] per queue group.
///
/// ⚠ Shutdown relies on every `PendingDurableIo` holding its `sinks`, and so
/// this intake's senders: a dispatcher's channel disconnects only once no
/// write is parked anywhere, so a dispatcher may exit on disconnect without
/// draining its group.
struct DurabilityIntake {
    queue: WorkerQueue<PendingDurableIo>,
    groups: Vec<Arc<DurableGroup>>,
    rotor: AtomicUsize,
}

/// One dispatcher's share of a [`DurabilityIntake`].
struct DispatcherInput {
    rx: Receiver<PendingDurableIo>,
    group: Arc<DurableGroup>,
    wake_rx: Receiver<()>,
}

impl DurabilityIntake {
    fn build(dispatchers: usize) -> (Self, Vec<DispatcherInput>) {
        let (queue, receivers) = WorkerQueue::build(dispatchers, None);
        let mut receivers = receivers.into_iter();
        let mut groups = Vec::new();
        let mut inputs = Vec::new();
        // `WorkerQueue::build` hands receivers out in group order, sized by
        // `group_sizes`, so the same walk pairs each with its group.
        for size in group_sizes(dispatchers) {
            let (wake_tx, wake_rx) = crossbeam_channel::bounded::<()>(1);
            let group = Arc::new(DurableGroup {
                pending: parking_lot::Mutex::new(Vec::new()),
                wake_tx,
            });
            for rx in receivers.by_ref().take(size) {
                inputs.push(DispatcherInput {
                    rx,
                    group: group.clone(),
                    wake_rx: wake_rx.clone(),
                });
            }
            groups.push(group);
        }
        debug_assert_eq!(groups.len(), queue.groups());
        (
            Self {
                queue,
                groups,
                rotor: AtomicUsize::new(0),
            },
            inputs,
        )
    }

    fn groups(&self) -> usize {
        self.groups.len()
    }

    /// Hand a write that owes durability to the dispatchers. `Ok(Some)` = it
    /// was already durable (or failed) when armed; the caller completes it.
    /// `Err` = the dispatchers are gone.
    fn submit(&self, item: PendingDurableIo) -> Result<Option<PendingDurableIo>, ()> {
        self.submit_with(item, durable_self_arm_enabled())
    }

    fn submit_with(
        &self,
        item: PendingDurableIo,
        self_arm: bool,
    ) -> Result<Option<PendingDurableIo>, ()> {
        if !self_arm {
            DURABLE_ROUTED.fetch_add(1, Ordering::Relaxed);
            return self.queue.send(item).map(|()| None).map_err(|_| ());
        }
        let group = self.rotor.fetch_add(1, Ordering::Relaxed) % self.groups.len();
        let item = self.groups[group].park(item);
        if item.is_some() {
            SELF_ARM_RESOLVED.fetch_add(1, Ordering::Relaxed);
        } else {
            SELF_ARM_PARKED.fetch_add(1, Ordering::Relaxed);
        }
        Ok(item)
    }
}

/// Complete a write whose durability is decided. `false` = the queue's
/// completion channel is closed.
fn complete_durable_io(item: PendingDurableIo) -> bool {
    let action =
        ublk_durability_action(item.tickets.iter().map(BufferAppendTicket::poll_durability));
    complete_durable_io_with(item, action, None)
}

/// `woke_at`: when the durability dispatcher completing this item woke (None
/// on the io worker's immediate path).
fn complete_durable_io_with(
    item: PendingDurableIo,
    action: UblkDurabilityAction,
    woke_at: Option<Instant>,
) -> bool {
    let res = match action {
        UblkDurabilityAction::Ready => {
            let mut res = item.res;
            for ticket in item.tickets {
                let finished = match woke_at {
                    Some(woke_at) => ticket.finish_dispatched_woke(woke_at),
                    None => ticket.finish_dispatched(),
                };
                if let Err(error) = finished {
                    tracing::error!(
                        error = %error,
                        "ublk durability completion raced a stage fault"
                    );
                    res = -libc::EIO;
                }
            }
            res
        }
        UblkDurabilityAction::Failed { error, res } => {
            tracing::error!(error = %error, "ublk durable write failed");
            res
        }
        // Durability is monotone: a write no ticket could arm a wake for is
        // durable or fenced, never pending again.
        UblkDurabilityAction::Pending => unreachable!(),
    };
    let completed = CompletedIo {
        tag: item.tag,
        op: item.op,
        res,
        elapsed_ns: item.queued_at.elapsed().as_nanos() as u64,
        queue_wait_ns: item.queue_wait_ns,
        worker_ns: item.worker_ns,
        completed_at: Instant::now(),
    };
    let event_fd = item.sinks.event_fd;
    if item.sinks.completion_tx.send(completed).is_err() {
        return false;
    }
    eventfd_write(event_fd);
    true
}

/// Spawn one durability-dispatcher thread: it parks writes arriving on its
/// channel (switch `off`) on its group, and on every durability wake completes
/// whatever in the group is no longer pending.
///
/// `rx` is private (one queue's own channel) in private-pool mode, or shared
/// across every queue in shared-pool mode — the dispatcher doesn't need to
/// know which; each `PendingDurableIo` carries its own `sinks` (the queue it
/// actually belongs to), so completion always targets the right queue
/// regardless of how many dispatcher threads are pulling from `rx`.
fn spawn_durability_dispatcher(
    name: String,
    affinity_idx: usize,
    input: DispatcherInput,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name(name)
        .spawn(move || {
            crate::affinity::bind_current(crate::affinity::ThreadRole::Ublk, affinity_idx);
            let DispatcherInput { rx, group, wake_rx } = input;
            let mut ready = Vec::new();
            let arrived =
                |item: PendingDurableIo,
                 ready: &mut Vec<(PendingDurableIo, UblkDurabilityAction)>| {
                    if let Some(item) = group.park(item) {
                        let action = ublk_durability_action(
                            item.tickets.iter().map(BufferAppendTicket::poll_durability),
                        );
                        ready.push((item, action));
                    }
                };
            loop {
                crossbeam_channel::select! {
                    recv(rx) -> result => match result {
                        Ok(item) => arrived(item, &mut ready),
                        // See `DurabilityIntake`: nothing is parked anywhere.
                        Err(_) => return,
                    },
                    recv(wake_rx) -> _ => {},
                }
                let woke_at = Instant::now();
                while let Ok(item) = rx.try_recv() {
                    arrived(item, &mut ready);
                }
                // Wakes are edge-coalesced: this scan covers every one so far,
                // and one that lands during it stays queued for the next.
                while wake_rx.try_recv().is_ok() {}
                group.take_ready(&mut ready);
                for (item, action) in ready.drain(..) {
                    if !complete_durable_io_with(item, action, Some(woke_at)) {
                        return;
                    }
                }
            }
        })
        .unwrap_or_else(|err| panic!("failed to spawn ublk durability dispatcher: {err}"))
}

enum UblkDurabilityAction {
    Pending,
    Ready,
    Failed { error: OnyxError, res: i32 },
}

fn ublk_durability_action(
    polls: impl IntoIterator<Item = OnyxResult<bool>>,
) -> UblkDurabilityAction {
    let mut all_durable = true;
    for poll in polls {
        match poll {
            Ok(durable) => all_durable &= durable,
            Err(error) => {
                return UblkDurabilityAction::Failed {
                    error,
                    res: -libc::EIO,
                };
            }
        }
    }
    if all_durable {
        UblkDurabilityAction::Ready
    } else {
        UblkDurabilityAction::Pending
    }
}

/// `UblkCtrl::run_target`, but another process starts the device (see [`control`]).
fn run_target(
    ctrl: &UblkCtrl,
    init: impl FnOnce(&mut UblkDev) -> Result<(), UblkError>,
    serve_queue: impl FnOnce(u16, &UblkDev) + Clone + Send + 'static,
    is_ready: impl FnOnce(&UblkCtrl),
) -> OnyxResult<()> {
    let failed = |what: &str, error: UblkError| OnyxError::Ublk(format!("{what}: {error:?}"));
    let dev = UblkDev::new(ctrl.get_name(), init, ctrl).map_err(|e| failed("cannot open the device", e))?;
    let dev = Arc::new(dev);

    let (started, starts) = std::sync::mpsc::channel();
    let queues: Vec<_> = (0..dev.dev_info.nr_hw_queues)
        .map(|queue| {
            let (dev, serve_queue, started) = (dev.clone(), serve_queue.clone(), started.clone());
            thread::spawn(move || {
                let _ = started.send((queue, UblkCtrl::init_queue_thread()));
                drop(started);
                serve_queue(queue, &dev);
            })
        })
        .collect();
    drop((serve_queue, started));

    let id = ctrl.dev_info().dev_id;
    // The kernel waits for all of the queues before it starts the device.
    let is_hopeless = || queues.iter().any(|queue| queue.is_finished());
    let start = || {
        for (queue, tid) in starts {
            ctrl.set_thread_affinity(queue, tid);
            ctrl.configure_queue(&dev, queue, tid).map_err(|e| failed("cannot set up a queue", e))?;
        }
        ctrl.set_params(&dev.tgt.params).map_err(|e| failed("cannot set the parameters", e))?;
        control::start(id, &is_hopeless)
    };
    let result = start();
    if result.is_ok() {
        is_ready(ctrl);
    } else {
        // Ends the queues that wait for requests. One of them may only be about to.
        while !queues.iter().all(|queue| queue.is_finished()) {
            let _ = ctrl.stop_dev();
            thread::sleep(Duration::from_millis(10));
        }
    }

    for queue in queues {
        if queue.join().is_err() {
            tracing::error!(dev_id = id, "a queue thread of the ublk device panicked");
        }
    }
    // It may be gone already.
    let _ = ctrl.stop_dev();
    result
}

impl OnyxUblkTarget {
    pub fn new(
        config: &UblkConfig,
        zone_manager: Arc<ZoneManager>,
        vol: &VolumeConfig,
        served: Arc<OnyxVolume>,
        uuid: VolumeUuid,
    ) -> OnyxResult<Self> {
        let vol_ord = zone_manager.volume_ordinal(&vol.id.0)?;
        Ok(Self {
            config: config.clone(),
            zone_manager,
            vol_id: vol.id.0.clone(),
            vol_ord,
            device_size_bytes: vol.size_bytes,
            vol_created_at: vol.created_at,
            served,
            uuid,
        })
    }

    /// Kill a running ublk device by its kernel device ID.
    /// Safe to call from any thread.
    pub fn kill_device(dev_id: u32) -> OnyxResult<()> {
        control::stop(dev_id)
    }

    /// Start the ublk device. Blocks until the device is stopped.
    /// Reports the kernel-assigned device ID to `ready` before blocking.
    pub(crate) fn run(&self, ready: Ready) -> OnyxResult<()> {
        let nr_queues = self.config.nr_queues;
        let depth = self.config.queue_depth;
        let io_buf_bytes = self.config.io_buf_bytes;
        let dev_size = self.device_size_bytes;
        let dev_name = format!("{DEVICE_NAME_PREFIX}{}", self.vol_id);

        let sess = UblkCtrlBuilder::default()
            .name(&dev_name)
            .nr_queues(nr_queues)
            .depth(depth)
            .io_buf_bytes(io_buf_bytes)
            // User copy: the kernel never copies request data on the queue
            // thread; the io worker moves it with `pread` / `pwrite` on
            // `/dev/ublkcN` (`copy_from_request` / `copy_to_request`). Without
            // it the bio <-> tag-buffer memcpy ran inside the queue thread —
            // 37 % of that serial thread's CPU on nvme-box, with the two queues
            // fio's CPUs map to at 93-95 % busy.
            .ctrl_flags(sys::UBLK_F_USER_COPY as u64)
            .ctrl_target_flags(leftovers::mark())
            .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
            .build()
            .map_err(|e| OnyxError::Ublk(format!("failed to create ublk ctrl: {:?}", e)))?;

        let tgt_init = move |dev: &mut UblkDev| {
            let info = dev.dev_info;
            dev.tgt.dev_size = dev_size;
            dev.tgt.params = sys::ublk_params {
                types: sys::UBLK_PARAM_TYPE_BASIC | sys::UBLK_PARAM_TYPE_DISCARD,
                basic: sys::ublk_param_basic {
                    attrs: sys::UBLK_ATTR_VOLATILE_CACHE,
                    logical_bs_shift: 9,
                    physical_bs_shift: 12,
                    io_opt_shift: 12,
                    io_min_shift: 12,
                    max_sectors: info.max_io_buf_bytes >> 9,
                    dev_sectors: dev_size >> 9,
                    ..Default::default()
                },
                discard: sys::ublk_param_discard {
                    discard_alignment: BLOCK_SIZE as u32,
                    discard_granularity: BLOCK_SIZE as u32,
                    max_discard_sectors: (2 * 1024 * 1024 / SECTOR_SIZE) as u32, // 2MB
                    max_write_zeroes_sectors: 0,
                    max_discard_segments: 1,
                    reserved0: 0,
                },
                ..Default::default()
            };
            Ok::<(), UblkError>(())
        };

        let worker_ctx = IoWorkerContext {
            zone_manager: self.zone_manager.clone(),
            vol_id: self.vol_id.clone(),
            vol_ord: self.vol_ord,
            vol_created_at: self.vol_created_at,
            served: self.served.clone(),
            vol_metrics: self.zone_manager.metrics().get_volume_metrics(&self.vol_id),
            block_size: BLOCK_SIZE as u64,
            sector_size: SECTOR_SIZE as u64,
        };
        let queue_workers = self.config.queue_workers.max(1);
        // One pool for the whole device, or one private pool per queue. The
        // shared pool is sized to the same total thread count by default, so
        // the difference is purely *reachability*: see UblkConfig docs for the
        // measured skew that makes private pools bound concurrency at 3-4
        // queues' worth of threads.
        let shared_total = if self.config.io_workers > 0 {
            self.config.io_workers
        } else {
            queue_workers * nr_queues as usize
        };
        // Spawned width vs served width of the shared pool (`io-workers-wide`).
        let shared_spawned = self.config.io_workers_wide.max(shared_total);
        let shared_base_groups = group_sizes(shared_total).len();
        let shared_total_groups = group_sizes(shared_spawned).len();
        let shared_pool = if self.config.shared_io_workers {
            let total = shared_spawned;
            let (queue, receivers) = WorkerQueue::<QueuedIo>::build_load_aware(total, None);
            let groups = queue.groups();
            let handles = spawn_io_workers(
                "ublk-io-worker-".to_string(),
                0,
                worker_ctx.clone(),
                receivers,
            );
            tracing::info!(
                workers = total,
                serving = shared_total,
                groups,
                serving_groups = shared_base_groups,
                receivers_per_group = crate::worker_queue::MAX_RECEIVERS_PER_CHANNEL,
                nr_queues,
                "ublk shared io worker pool started (every queue served by every worker)"
            );
            Some((Arc::new(queue), handles))
        } else {
            None
        };
        let shared_tx = shared_pool.as_ref().map(|(queue, _)| queue.clone());

        // The pools for WRITEs and DISCARDs (shared mode only); `io-write-pool` decides per
        // request whether it goes there or to the shared pool above.
        let discard_pool = self.config.shared_io_workers.then(|| {
            let (queue, receivers) =
                WorkerQueue::<QueuedIo>::build_load_aware(DISCARD_IO_WORKERS, None);
            let name = "ublk-io-trim-".to_string();
            let handles = spawn_io_workers(name, shared_total, worker_ctx.clone(), receivers);
            (Arc::new(queue), handles)
        });
        let discard_tx = discard_pool.as_ref().map(|(queue, _)| queue.clone());
        let write_pool = if self.config.shared_io_workers {
            let total = if self.config.write_io_workers > 0 {
                self.config.write_io_workers
            } else {
                DEFAULT_WRITE_IO_WORKERS
            };
            let (queue, receivers) = WorkerQueue::<QueuedIo>::build_load_aware(total, None);
            let groups = queue.groups();
            let handles = spawn_io_workers(
                "ublk-io-wr-".to_string(),
                shared_total,
                worker_ctx.clone(),
                receivers,
            );
            tracing::info!(
                workers = total,
                groups,
                enabled = io_write_pool_enabled(),
                "ublk write pool started (WRITE requests when io-write-pool is on)"
            );
            Some((Arc::new(queue), handles))
        } else {
            None
        };
        let write_tx = write_pool.as_ref().map(|(queue, _)| queue.clone());

        // Same shared-vs-private split as the IO worker pool above, for the
        // durability dispatcher: see UblkConfig::durability_dispatchers.
        let shared_durability_pool = if self.config.shared_io_workers {
            let total = if self.config.durability_dispatchers > 0 {
                self.config.durability_dispatchers
            } else {
                8
            };
            let (queue, inputs) = DurabilityIntake::build(total);
            let groups = queue.groups();
            let handles = inputs
                .into_iter()
                .enumerate()
                .map(|(i, input)| {
                    spawn_durability_dispatcher(format!("ublk-durable-{i}"), i, input)
                })
                .collect::<Vec<_>>();
            tracing::info!(
                dispatchers = total,
                groups,
                receivers_per_group = crate::worker_queue::MAX_RECEIVERS_PER_CHANNEL,
                nr_queues,
                "ublk shared durability dispatcher pool started (every queue served by every dispatcher)"
            );
            Some((Arc::new(queue), handles))
        } else {
            None
        };
        let shared_durability_tx = shared_durability_pool
            .as_ref()
            .map(|(queue, _)| queue.clone());

        let q_handler = move |qid: u16, dev: &UblkDev| {
            crate::affinity::bind_current(
                crate::affinity::ThreadRole::Ublk,
                qid as usize * queue_workers,
            );
            let max_io_bytes = dev.dev_info.max_io_buf_bytes as usize;
            let cdev_fd = dev.tgt.fds[0];
            let queue_thread_bound = Rc::new(Cell::new(false));
            let (completion_tx, completion_rx) = crossbeam_channel::unbounded::<CompletedIo>();
            let event_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if event_fd < 0 {
                tracing::error!(
                    error = %std::io::Error::last_os_error(),
                    "failed to create ublk queue eventfd"
                );
                return;
            }
            // Shared pool: this queue's items ride the device-wide durability
            // channel, completed by whichever shared dispatcher picks them up
            // (via the item's own `sinks`, not this thread's identity).
            // Private pool: this queue owns its own single dispatcher, exactly
            // as before `durability_dispatchers` existed.
            let (durability_tx, private_durability_handle) = match shared_durability_tx.as_ref() {
                Some(tx) => (tx.clone(), None),
                None => {
                    let (queue, mut inputs) = DurabilityIntake::build(1);
                    let handle = spawn_durability_dispatcher(
                        format!("ublk-q{qid}-durable"),
                        qid as usize,
                        inputs.remove(0),
                    );
                    (Arc::new(queue), Some(handle))
                }
            };
            let sinks = Arc::new(QueueSinks {
                completion_tx,
                durability_tx,
                event_fd,
                qid,
                cdev_fd,
            });
            // Private pool: this queue owns `queue_workers` threads and the
            // sender that feeds them. Shared pool: no per-queue threads and no
            // per-queue sender — the request carries `sinks` so any worker in
            // the device-wide pool can reply to this queue.
            let (private_tx, worker_handles) = match shared_tx.as_ref() {
                Some(_) => (None, Vec::new()),
                None => {
                    let (queue, receivers) =
                        WorkerQueue::<QueuedIo>::build_load_aware(queue_workers, None);
                    let handles = spawn_io_workers(
                        format!("ublk-q{qid}-worker-"),
                        qid as usize * queue_workers,
                        worker_ctx.clone(),
                        receivers,
                    );
                    (Some(Arc::new(queue)), handles)
                }
            };
            let submit_tx = match (&private_tx, shared_tx.as_ref()) {
                (Some(queue), _) => queue.clone(),
                (None, Some(queue)) => queue.clone(),
                (None, None) => unreachable!("one of the two pools is always present"),
            };
            let write_submit_tx = write_tx.clone();
            let discard_submit_tx = discard_tx.clone();
            let serves_shared_pool = private_tx.is_none();
            let sinks_for_io = sinks.clone();
            let io_handler = move |q: &UblkQueue, tag: u16, _io: &UblkIOCtx| {
                if !queue_thread_bound.get() {
                    crate::affinity::bind_current(
                        crate::affinity::ThreadRole::Ublk,
                        qid as usize * queue_workers,
                    );
                    queue_thread_bound.set(true);
                }

                let complete_ready = |drain_wakeup: bool, max_completions: Option<usize>| {
                    if drain_wakeup {
                        drain_eventfd(event_fd);
                    }
                    let mut completed = 0usize;
                    let mut wait_sum_ns = 0u64;
                    while let Ok(done) = completion_rx.try_recv() {
                        let completion_wait_ns = done.completed_at.elapsed().as_nanos() as u64;
                        let elapsed_ns = done.elapsed_ns.saturating_add(completion_wait_ns);
                        record_completed_io_metrics(
                            &worker_ctx,
                            done.op,
                            done.res,
                            elapsed_ns,
                            done.queue_wait_ns,
                            done.worker_ns,
                            completion_wait_ns,
                        );
                        wait_sum_ns += completion_wait_ns;

                        if let Err(err) = q.complete_io_cmd_unified(
                            done.tag,
                            BufDesc::Slice(&[]),
                            Ok(UblkIORes::Result(done.res)),
                        ) {
                            tracing::error!(error = ?err, "ublk completion failed");
                        }
                        completed += 1;
                        if max_completions.is_some_and(|limit| completed >= limit) {
                            break;
                        }
                    }
                    worker_ctx
                        .zone_manager
                        .metrics()
                        .record_ublk_completion_drain(drain_wakeup, completed as u64, wait_sum_ns);
                };

                if tag == qid && _io.is_tgt_io() {
                    complete_ready(true, None);
                    submit_eventfd_poll(q, event_fd, qid);
                    return;
                }
                complete_ready(false, Some(OPPORTUNISTIC_COMPLETION_DRAIN_MAX));
                let iod = q.get_iod(tag);
                let queued_at = Instant::now();
                let op = iod.op_flags & 0xFF;
                let start_sector = iod.start_sector;
                let nr_sectors = iod.nr_sectors;
                let io_bytes = nr_sectors as u64 * SECTOR_SIZE as u64;
                let io_len = io_bytes as usize;
                if matches!(op, sys::UBLK_IO_OP_READ | sys::UBLK_IO_OP_WRITE)
                    && io_len > max_io_bytes
                {
                    tracing::error!(
                        tag,
                        io_len,
                        max_io_bytes,
                        "ublk request exceeds max IO size"
                    );
                    if let Err(err) = q.complete_io_cmd_unified(
                        tag,
                        BufDesc::Slice(&[]),
                        Ok(UblkIORes::Result(-libc::EIO)),
                    ) {
                        tracing::error!(error = ?err, "ublk completion failed");
                    }
                    return;
                }

                let queued = QueuedIo {
                    tag,
                    op,
                    start_sector,
                    nr_sectors,
                    queued_at,
                    sinks: sinks_for_io.clone(),
                };
                // (queue, groups to route over, groups at or past which a route
                // counts as widened). Only the shared pool is ever served
                // narrower than it was spawned.
                let own_pool = match pool_of(op, io_write_pool_enabled()) {
                    IoPool::Shared => None,
                    IoPool::Write => write_submit_tx.as_ref(),
                    IoPool::Discard => discard_submit_tx.as_ref(),
                };
                let (target, active, base) = match own_pool {
                    Some(queue) => {
                        WRITE_POOL_ROUTED.fetch_add(1, Ordering::Relaxed);
                        (queue, usize::MAX, usize::MAX)
                    }
                    _ if serves_shared_pool => (
                        &submit_tx,
                        active_groups(
                            shared_base_groups,
                            shared_total_groups,
                            io_workers_wide_enabled(),
                        ),
                        shared_base_groups,
                    ),
                    _ => (&submit_tx, usize::MAX, usize::MAX),
                };
                if route_io(target, queued, active, base).is_err() {
                    tracing::warn!(qid, tag, "ublk queue workers stopped");
                    if let Err(err) = q.complete_io_cmd_unified(
                        tag,
                        BufDesc::Slice(&[]),
                        Ok(UblkIORes::Result(-(libc::EIO as i32))),
                    ) {
                        tracing::error!(error = ?err, "ublk completion failed");
                    }
                }
            };

            // User copy: no buffers to register, every command carries addr 0.
            let queue = match UblkQueue::new(qid, dev)
                .unwrap()
                .submit_fetch_commands_unified(BufDescList::Slices(None))
            {
                Ok(q) => q,
                Err(e) => {
                    tracing::error!(error = ?e, "submit_fetch_commands_unified failed");
                    return;
                }
            };

            submit_eventfd_poll(&queue, event_fd, qid);
            queue.wait_and_handle_io(io_handler);
            // Private pool: dropping this queue's sender is what ends its
            // workers. Shared pool: `private_tx` is None and the device-wide
            // pool outlives every queue (joined by the caller).
            drop(private_tx);
            for handle in worker_handles {
                let _ = handle.join();
            }
            // Last `QueueSinks` reference: releases this queue's durability
            // sender. Private pool: that was the dispatcher's only sender, so
            // it can now finish. Shared pool: the device-wide pool outlives
            // every queue and is joined by the caller.
            drop(sinks);
            if let Some(handle) = private_durability_handle {
                let _ = handle.join();
            }
            unsafe {
                libc::close(event_fd);
            }
        };

        let uuid = self.uuid;
        let dev_handler = move |ctrl: &UblkCtrl| {
            let id = ctrl.dev_info().dev_id;
            let flags = ctrl.dev_info().flags;
            tracing::info!(
                dev_id = id,
                flags = format_args!("{flags:#x}"),
                user_copy = flags & sys::UBLK_F_USER_COPY as u64 != 0,
                "ublk device ready"
            );
            if let Err(error) = links::make(Path::new(LINKS), uuid, id) {
                tracing::warn!(dev_id = id, %uuid, %error, "the volume has no lasting path");
            }
            ready(id);
        };

        let run_result = run_target(&sess, tgt_init, q_handler, dev_handler);
        // `sess` still holds the number.
        let id = sess.dev_info().dev_id;
        if let Err(error) = links::remove(Path::new(LINKS), id) {
            tracing::warn!(dev_id = id, %error, "the lasting path of a stopped device stays");
        }

        // Every queue handler is finished, so the last request senders are gone
        // with the handler closure; draining the shared pools now is bounded.
        for pool in [shared_pool, write_pool, discard_pool].into_iter().flatten() {
            let (tx, handles) = pool;
            drop(tx);
            for handle in handles {
                let _ = handle.join();
            }
        }
        if let Some((tx, handles)) = shared_durability_pool {
            drop(tx);
            for handle in handles {
                let _ = handle.join();
            }
        }
        run_result?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::pool::WriteBufferPool;
    use crate::io::device::RawDevice;

    /// One queue's sinks wired to a fresh dispatcher pool of `dispatchers`.
    fn durability_rig(
        dispatchers: usize,
    ) -> (Arc<QueueSinks>, Receiver<CompletedIo>, Vec<JoinHandle<()>>) {
        let (intake, inputs) = DurabilityIntake::build(dispatchers);
        let handles = inputs
            .into_iter()
            .enumerate()
            .map(|(i, input)| spawn_durability_dispatcher(format!("test-durable-{i}"), i, input))
            .collect();
        let (completion_tx, completion_rx) = crossbeam_channel::unbounded();
        let event_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(event_fd >= 0);
        let sinks = Arc::new(QueueSinks {
            completion_tx,
            durability_tx: Arc::new(intake),
            event_fd,
            qid: 0,
            cdev_fd: -1,
        });
        (sinks, completion_rx, handles)
    }

    /// Only writes wait for space in LV3. Nothing else may have to wait for their threads, least
    /// of all a discard, which gives some back.
    #[test]
    fn only_writes_go_to_the_write_pool() {
        for (op, pool) in [
            (sys::UBLK_IO_OP_READ, IoPool::Shared),
            (sys::UBLK_IO_OP_FLUSH, IoPool::Shared),
            (sys::UBLK_IO_OP_WRITE, IoPool::Write),
            (sys::UBLK_IO_OP_DISCARD, IoPool::Discard),
        ] {
            assert_eq!(pool_of(op, true), pool, "op {op}");
            assert_eq!(pool_of(op, false), IoPool::Shared, "op {op} with the switch off");
        }
    }

    /// `io-workers-wide` serves the spawned width only when on, and never
    /// narrows a pool spawned no wider than `io_workers`.
    #[test]
    fn wide_switch_picks_the_served_groups() {
        assert_eq!(active_groups(4, 8, false), 4);
        assert_eq!(active_groups(4, 8, true), 8);
        assert_eq!(active_groups(4, 4, true), 4);
        assert_eq!(active_groups(4, 4, false), 4);
        assert_eq!(
            group_sizes(32).len(),
            4,
            "the default pool must stay 4 groups of 8"
        );
        assert_eq!(group_sizes(64)[..4], [8, 8, 8, 8], "widened pool keeps the base groups whole");
    }

    /// The user-copy helpers address `(qid, tag, offset)` the way
    /// `/dev/ublkcN` does and loop until the whole range is moved. A sparse
    /// file at the same positions stands in for the char device.
    #[test]
    fn user_copy_helpers_address_the_request() {
        use std::os::fd::AsRawFd;
        let file = tempfile::tempfile().unwrap();
        let (intake, _inputs) = DurabilityIntake::build(1);
        let (completion_tx, _completion_rx) = crossbeam_channel::unbounded();
        let sinks = QueueSinks {
            completion_tx,
            durability_tx: Arc::new(intake),
            event_fd: -1,
            qid: 1,
            cdev_fd: file.as_raw_fd(),
        };
        let src: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
        copy_to_request(&sinks, 3, &src).unwrap();

        let mut back = vec![MaybeUninit::<u8>::uninit(); 30_000];
        copy_from_request(&sinks, 3, 10_000, &mut back).unwrap();
        // SAFETY: copy_from_request returned Ok, so every byte was written.
        let back: Vec<u8> = back
            .into_iter()
            .map(|b| unsafe { b.assume_init() })
            .collect();
        assert_eq!(back, src[10_000..]);

        // Past the end of tag 3's data, and a tag never written, both fail
        // instead of returning short.
        let mut over = vec![MaybeUninit::<u8>::uninit(); 16];
        assert!(copy_from_request(&sinks, 3, 39_990, &mut over).is_err());
        assert!(copy_from_request(&sinks, 4, 0, &mut over).is_err());
    }

    fn pending_write(
        tag: u16,
        tickets: Vec<BufferAppendTicket>,
        sinks: &Arc<QueueSinks>,
    ) -> PendingDurableIo {
        PendingDurableIo {
            tag,
            op: sys::UBLK_IO_OP_WRITE,
            res: 4096,
            queued_at: Instant::now(),
            queue_wait_ns: 0,
            worker_ns: 0,
            tickets,
            sinks: sinks.clone(),
        }
    }

    fn append(pool: &WriteBufferPool, lba: u64) -> BufferAppendTicket {
        pool.append_deferred("vol", Lba(lba), 1, &[0x5a; BLOCK_SIZE as usize], 1)
            .unwrap()
    }

    /// Both intake paths complete every write once its LV2 durability lands,
    /// whether the io worker armed the wake (self-arm) or a dispatcher did
    /// (channel), across more dispatchers than one group holds.
    #[test]
    fn durability_dispatch_completes_writes_on_both_paths() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let size = 16 * 1024 * 1024;
        tmp.as_file().set_len(size).unwrap();
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        // A long group-commit wait keeps the tickets pending at submit time.
        let pool =
            WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(30)).unwrap();
        let (sinks, completion_rx, handles) = durability_rig(MAX_DISPATCHERS_FOR_TEST);
        assert!(sinks.durability_tx.groups() > 1);

        let mut parked = 0;
        for tag in 0..64u16 {
            let tickets = vec![
                append(&pool, tag as u64 * 2),
                append(&pool, tag as u64 * 2 + 1),
            ];
            let item = pending_write(tag, tickets, &sinks);
            match sinks.durability_tx.submit_with(item, tag % 2 == 0).unwrap() {
                None => parked += 1,
                Some(item) => assert!(complete_durable_io(item)),
            }
        }
        assert!(
            parked > 0,
            "the group-commit wait should leave writes pending"
        );
        let mut tags = (0..64)
            .map(|_| {
                let done = completion_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(done.res, 4096);
                done.tag
            })
            .collect::<Vec<_>>();
        tags.sort_unstable();
        assert_eq!(tags, (0..64).collect::<Vec<_>>());

        // Every parked write held a sink; once all are done, dropping the last
        // one disconnects the dispatchers' channel and they exit.
        let event_fd = sinks.event_fd;
        drop(sinks);
        for handle in handles {
            handle.join().unwrap();
        }
        unsafe { libc::close(event_fd) };
    }

    const MAX_DISPATCHERS_FOR_TEST: usize = crate::worker_queue::MAX_RECEIVERS_PER_CHANNEL + 3;

    /// A write already durable when the io worker arms it would never be
    /// woken for: `submit` hands it back for the caller to complete, and
    /// leaves nothing parked.
    #[test]
    fn self_arm_hands_back_an_already_durable_write() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let size = 16 * 1024 * 1024;
        tmp.as_file().set_len(size).unwrap();
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open_with_group_commit_wait(dev, Duration::ZERO).unwrap();
        let (sinks, completion_rx, handles) = durability_rig(1);

        let ticket = append(&pool, 7);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ticket.poll_durability().unwrap() {
            assert!(Instant::now() < deadline, "append never became durable");
            thread::sleep(Duration::from_millis(1));
        }
        let item = pending_write(9, vec![ticket], &sinks);
        let item = sinks
            .durability_tx
            .submit_with(item, true)
            .unwrap()
            .expect("an already-durable write must come back to the caller");
        assert!(sinks.durability_tx.groups[0].pending.lock().is_empty());
        assert!(complete_durable_io(item));
        let done = completion_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!((done.tag, done.res), (9, 4096));

        let event_fd = sinks.event_fd;
        drop(sinks);
        for handle in handles {
            handle.join().unwrap();
        }
        unsafe { libc::close(event_fd) };
    }

    #[test]
    fn terminal_durability_fault_becomes_failed_io_completion() {
        assert!(matches!(
            ublk_durability_action([Ok(true), Ok(false)]),
            UblkDurabilityAction::Pending
        ));
        assert!(matches!(
            ublk_durability_action([Ok(true), Ok(true)]),
            UblkDurabilityAction::Ready
        ));

        let action = ublk_durability_action([
            Ok(false),
            Err(OnyxError::MetaFenced("injected stage gap".into())),
        ]);
        assert!(matches!(
            action,
            UblkDurabilityAction::Failed {
                error: OnyxError::MetaFenced(_),
                res
            } if res == -libc::EIO
        ));
    }
}
