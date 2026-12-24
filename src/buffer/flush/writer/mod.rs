use super::*;

mod commit_worker;
mod packed;
mod passthrough;
mod post_commit;
mod recut;

pub(crate) use commit_worker::TARGET_OPS_PER_COMMIT;
pub use passthrough::{raw_split_enabled, set_raw_split_enabled};
pub(in crate::buffer::flush) use commit_worker::{
    commit_executor_queue_capacity, route_volume_to_worker, CommitBatch, CommitExecutorLoad,
    CommitJob, DedupHitCommitJob, DedupHitCommitResponse, PackedCommitJob, PassthroughCommitJob,
    UnitCommitData, COMMIT_WORKER_QUEUE_CAP, NUM_COMMIT_WORKERS,
};
pub(in crate::buffer::flush) use post_commit::{PostCommitJob, POST_COMMIT_QUEUE_CAP};

/// Whole RAID stripes one LV3 write op may cover — `flush.stripe_run_max_stripes`
/// (design D1). `1` = the shipped one-stripe-per-op shape.
///
/// Process-global and read once per batch rather than captured at open, for the
/// same reason as `crate::mem::arena_enabled`: on the perf box an arm-per-restart
/// A/B measures run-order drift, not the knob (two byte-identical baseline arms
/// once came out 2.13x apart), so the only trustworthy comparison alternates the
/// setting inside ONE process against ONE pool age. Flipping mid-run is safe — it
/// only changes how the NEXT batch groups its allocations; bundles already in
/// flight carry their own width.
static STRIPE_RUN_MAX_STRIPES: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(1);

/// Diagnostic override, same shape as `ONYX_ALLOCATOR_REGIONS` and chunklet's
/// `CHUNKLET_WRITEV_COALESCE`: it exists so the WHOLE suite can be re-run with
/// bundling on (`ONYX_STRIPE_RUN_MAX_STRIPES=8 cargo test --release`) instead of
/// only the dedicated bundling tests, which is the only way to find a mistake in a
/// caller nobody thought to bundle-test. Overrides config and IPC, so production
/// must not set it.
pub fn stripe_run_env_override() -> Option<u32> {
    static OVERRIDE: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    *OVERRIDE.get_or_init(|| {
        std::env::var("ONYX_STRIPE_RUN_MAX_STRIPES")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .map(|stripes| stripes.clamp(1, MAX_STRIPE_RUN_STRIPES))
    })
}

/// Whole stripes per LV3 write bundle in force right now (always >= 1).
pub fn stripe_run_max_stripes() -> u32 {
    stripe_run_env_override().unwrap_or_else(|| {
        STRIPE_RUN_MAX_STRIPES
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(1)
    })
}

/// Set the bundle width cap (`0` and `1` both mean "one stripe per op"). Clamped
/// to [`MAX_STRIPE_RUN_STRIPES`] — past chunklet's 256 KiB-per-drive merge window a
/// wider bundle just splits again, so accepting a bigger number would only make the
/// knob's reported value a lie.
pub fn set_stripe_run_max_stripes(stripes: u32) -> u32 {
    let clamped = stripes.clamp(1, MAX_STRIPE_RUN_STRIPES);
    STRIPE_RUN_MAX_STRIPES.store(clamped, std::sync::atomic::Ordering::Relaxed);
    clamped
}

/// Widest bundle worth asking for: chunklet merges at most
/// `MAX_COALESCED_WRITE_BYTES` (256 KiB) per drive, which is 64 × 4 KiB strips,
/// i.e. 64 consecutive stripes.
pub const MAX_STRIPE_RUN_STRIPES: u32 = 64;

/// How much a writer lane accumulates before it stops waiting, when foreground
/// reads are flowing. `0` = the compiled
/// [`BufferFlusher::WRITER_READ_ACTIVE_BATCH_TARGET_UNITS`].
static WRITER_READ_ACTIVE_TARGET_UNITS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
/// Read-active drain deadline in microseconds. `0` = the compiled
/// [`BufferFlusher::WRITER_READ_ACTIVE_BATCH_COALESCE`].
static WRITER_READ_ACTIVE_COALESCE_US: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// Additional BYTE floor a lane batch must clear before the unit target is
/// allowed to end the drain. `0` = off (unit target alone decides).
static WRITER_BATCH_TARGET_BYTES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Set the writer-lane batch accumulation targets. `0` restores the compiled
/// default for each. Returns the effective `(target_units, coalesce_us,
/// target_bytes)` so a caller — the IPC handler in particular — can prove the
/// value reached the writer instead of assuming it did.
///
/// Process-global and re-read every cycle rather than captured at start, for the
/// same reason as [`stripe_run_max_stripes`]: on the perf box an arm-per-restart
/// A/B measures run-order drift and pool age, not the knob, so the only
/// trustworthy comparison alternates inside ONE process at ONE pool age. Safe
/// mid-run — it only changes how the NEXT cycle sizes its drain.
pub fn set_writer_batch_tuning(
    target_units: usize,
    coalesce_us: u64,
    target_bytes: usize,
) -> (usize, u64, usize) {
    WRITER_READ_ACTIVE_TARGET_UNITS.store(target_units, std::sync::atomic::Ordering::Relaxed);
    WRITER_READ_ACTIVE_COALESCE_US.store(coalesce_us, std::sync::atomic::Ordering::Relaxed);
    WRITER_BATCH_TARGET_BYTES.store(target_bytes, std::sync::atomic::Ordering::Relaxed);
    writer_batch_tuning()
}

/// Effective `(read_active_target_units, read_active_coalesce_us, target_bytes)`.
pub fn writer_batch_tuning() -> (usize, u64, usize) {
    (
        writer_read_active_batch_target_units(),
        BufferFlusher::writer_read_active_batch_coalesce().as_micros() as u64,
        writer_batch_target_bytes(),
    )
}

/// Units a read-active writer cycle accumulates before it stops waiting.
pub fn writer_read_active_batch_target_units() -> usize {
    match WRITER_READ_ACTIVE_TARGET_UNITS.load(std::sync::atomic::Ordering::Relaxed) {
        0 => BufferFlusher::WRITER_READ_ACTIVE_BATCH_TARGET_UNITS,
        units => units,
    }
}

/// Byte floor a lane batch must clear before its unit target may end the drain.
/// `0` = off.
pub fn writer_batch_target_bytes() -> usize {
    WRITER_BATCH_TARGET_BYTES.load(std::sync::atomic::Ordering::Relaxed)
}

impl BufferFlusher {
    /// Maximum units a single writer cycle drains from `write_rx` and
    /// folds into one combined metadb commit (packed slots through
    /// `write_packed_slots_batch`, passthrough through `write_units_batch`).
    ///
    /// Bigger batch amortises the per-commit fixed cost — apply_gate
    /// dispatch FIFO + WAL fsync barrier + lane scheduling. Soak
    /// (2026-04-27) showed the bottleneck is **dispatch FIFO**: with
    /// 30 ms apply_wait per commit, throughput is gated by commits/sec
    /// not by per-op work, so 8x larger batches translate ~5x ops/sec.
    /// The NVMe mixed workload exposes metadb's per-commit tail more
    /// sharply than the old 4-lane soak: more buffer shards means more
    /// writer threads, so reducing commit count matters more than keeping
    /// each writer cycle tiny. With owned full-stripe buffers, 1024 keeps
    /// per-writer transient memory bounded while halving cycle boundaries that
    /// otherwise emit a padded final stripe and another LV3 batch request.
    ///
    /// Must stay paired with the bounded channel capacities in
    /// [`BufferFlusher::start_with_metrics`] — write_rx in particular
    /// caps at `WRITER_BATCH_SIZE`, so a smaller channel would silently
    /// starve the writer below this batch.
    pub(super) const WRITER_BATCH_SIZE: usize = 1024;
    /// Foreground reads are latency-sensitive, while flush writes are already
    /// decoupled by LV2. When reads are flowing, cap each writer drain so one
    /// background batch cannot monopolize LV3 IO and metadb apply for hundreds
    /// of milliseconds.
    ///
    /// The cap still has to be large enough to keep NVMe and metadb commits in
    /// their efficient batched regime. A 2026-05-09 mixed NVMe run showed 512
    /// starved background drain to ~2K LBA/s while 1024 lifted active drain
    /// into the 46-59K LBA/s range. Keep the read-active default at 1024.
    pub(crate) const WRITER_BATCH_SIZE_READ_ACTIVE: usize = 1024;
    /// The LV2 ring is the durable write window, so the LV3 writer should build
    /// enough queue depth to amortise one chunklet `write_many_at` call instead
    /// of chasing the compression workers one unit at a time. A direct chunklet
    /// benchmark reaches its efficient regime around 128 random operations.
    // A mature LV2 epoch already paid the write-window delay. Keep draining up
    // to 1024 units when they are queued, but stop waiting once 512 are ready.
    // The 16 MiB coalescer admission window yields ~900 random-write units per
    // shard on nvme-box; a 1024 target therefore hit the full one-second
    // coalesce timeout on every cycle and capped idle drain near 240 MiB/s.
    pub(super) const WRITER_BATCH_TARGET_UNITS: usize = 512;
    // A mature random-write stream reaches each of 16 shard writers at only
    // ~1/16 of the device-wide IOPS. At 20k aggregate IOPS the old 50 ms
    // deadline could collect only ~60 units per shard, fragmenting every
    // 1024-unit target into tiny LV3 + metadata transactions. These entries
    // already spent the configured residence window in durable LV2, so wait
    // up to one second for an efficient batch; reaching the target returns
    // immediately. The read-active path below keeps its 250 us deadline.
    pub(super) const WRITER_BATCH_COALESCE: Duration = Duration::from_secs(1);
    /// Small packed fragments must reach the packer frequently enough for its
    /// age bound to remain meaningful; the large passthrough path keeps the
    /// longer batch-coalescing window above.
    pub(super) const WRITER_PACKED_BATCH_COALESCE: Duration = Duration::from_millis(50);
    /// Foreground reads share LV3 with the flusher. Keep their background
    /// admission window shorter while still avoiding single-digit batches.
    ///
    /// ⚠⚠ `read_active` is derived from the GLOBAL `read_submit_calls` counter,
    /// which any read anywhere in the engine bumps, so under ANY mixed workload
    /// every writer lane is read-active on essentially every cycle — check
    /// `flush_writer_batch: read_active_cycles / cycles` before reasoning about
    /// this path as an exception. It is the steady state, not the exception.
    ///
    /// That makes this 32 the effective batch target at 70/30, a 16x drop from
    /// [`Self::WRITER_BATCH_TARGET_UNITS`], and it is visible downstream: the
    /// box measured `lv3_batch bytes_at_dispatch / requests` at 128-218 KiB,
    /// whose lower bound is exactly 32 units x 4 KiB. The aggregator then has to
    /// fold ~9 lanes to build one usable device call, which is what collapses
    /// device concurrency to ~0.9.
    ///
    /// Note the drain-size half of the protection this pair nominally provides is
    /// already a no-op: `WRITER_BATCH_SIZE_READ_ACTIVE` was raised to 1024 in
    /// 2026-05 and now equals [`Self::WRITER_BATCH_SIZE`], so the read-active
    /// path caps nothing. Foreground reads are separately protected by the
    /// coalescer's `flush_admission_qos` (`observe_foreground` promotes to
    /// `QOS_MODE_PROTECTED` on any foreground dispatch). Override both values
    /// with `flush.writer_read_active_batch_{target_units,coalesce_us}` or the
    /// `writer-batch` IPC/CLI command.
    pub(super) const WRITER_READ_ACTIVE_BATCH_TARGET_UNITS: usize = 32;
    pub(super) const WRITER_READ_ACTIVE_BATCH_COALESCE: Duration = Duration::from_micros(250);

    /// Read-active drain deadline in force right now.
    pub(super) fn writer_read_active_batch_coalesce() -> Duration {
        match WRITER_READ_ACTIVE_COALESCE_US.load(Ordering::Relaxed) {
            0 => Self::WRITER_READ_ACTIVE_BATCH_COALESCE,
            us => Duration::from_micros(us),
        }
    }
    pub(super) const RETRY_BACKOFF: Duration = Duration::from_secs(1);
    pub(super) const PACKED_SLOT_MAX_AGE: Duration = Duration::from_millis(200);
    /// How long units wait for others that fill up their stripe.
    pub(super) const PARTIAL_STRIPE_MAX_AGE: Duration = Duration::from_millis(200);
    pub(super) const PARTIAL_STRIPE_PRESSURE_PCT: u8 = 80;

    /// Fail-stop handoff for LV3 writes whose metadata job could not reach the
    /// commit aggregator. The payload was written but never published, so its
    /// reservation is still an uncommitted rollback. LV2 remains authoritative
    /// and the retry marker makes the entry eligible after restart; the fence
    /// prevents the broken commit pipeline from accepting more durable writes.
    fn fail_undispatched_passthrough_job(
        job: PassthroughCommitJob,
        pool: &WriteBufferPool,
        allocator: &SpaceAllocator,
        in_flight_tracker: &FlusherInFlightTracker,
        metrics: &EngineMetrics,
        done_tx: Option<&Sender<Vec<u64>>>,
        reason: &'static str,
    ) {
        pool.fence_meta(reason);
        metrics
            .flush_errors
            .fetch_add(job.units.len() as u64, Ordering::Relaxed);
        let rollbacks: Vec<Extent> = job
            .units
            .iter()
            .map(|unit| Extent::new(unit.pba, unit.alloc_blocks))
            .collect();
        crate::space::pba_lifecycle::rollback_uncommitted_batch(allocator, &rollbacks);

        for unit in job.units {
            match &unit.completion {
                None => in_flight_tracker.defer_retry(&unit.seqs, Self::RETRY_BACKOFF),
                Some(completion) => {
                    in_flight_tracker.defer_retry(completion.seqs(), Self::RETRY_BACKOFF)
                }
            }
            let Some(done_tx) = done_tx else {
                continue;
            };
            match unit.completion {
                None => {
                    let _ = done_tx.send(unit.seqs);
                }
                Some(completion) => {
                    if let Some(original_seqs) = completion.decrement() {
                        let _ = done_tx.send(original_seqs);
                    }
                }
            }
        }
        tracing::error!(
            reason,
            "writer: passthrough metadata handoff failed; persistence fenced"
        );
    }

    fn fail_undispatched_packed_job(
        mut job: PackedCommitJob,
        pool: &WriteBufferPool,
        allocator: &SpaceAllocator,
        in_flight_tracker: &FlusherInFlightTracker,
        metrics: &EngineMetrics,
        done_tx: Option<&Sender<Vec<u64>>>,
        reason: &'static str,
    ) {
        pool.fence_meta(reason);
        metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
        let _ = crate::space::pba_lifecycle::rollback_uncommitted_one(allocator, job.sealed.pba);
        if !job.buffered_seqs.is_empty() {
            in_flight_tracker.defer_retry(&job.buffered_seqs, Self::RETRY_BACKOFF);
        }
        for completion in &job.buffered_completions {
            in_flight_tracker.defer_retry(completion.seqs(), Self::RETRY_BACKOFF);
        }
        if let Some(done_tx) = done_tx {
            Self::flush_buffered_done(
                &mut job.buffered_seqs,
                &mut job.buffered_completions,
                done_tx,
            );
        }
        tracing::error!(
            reason,
            "writer: packed metadata handoff failed; persistence fenced"
        );
    }

    pub(super) fn writer_loop(
        shard_idx: usize,
        rx: &Receiver<CompressedUnit>,
        // Units the shared compress pool parked because `rx` was full
        // (`flush-compress-nonblocking`). Taken ahead of `rx`: they are older.
        inbox: Option<&LaneInbox>,
        pool: &WriteBufferPool,
        meta: &MetaStore,
        lifecycle: &VolumeLifecycleManager,
        allocator: &SpaceAllocator,
        io_engine: &IoEngine,
        write_session: Option<&Arc<crate::io::uring::IoUringSession>>,
        // This lane's slab arena for LV3 run / unit buffers. `None` when
        // `mem.arena_enabled` is off (the A/B baseline arm) — the writer then
        // allocates from the heap exactly as it did before.
        arena: Option<&Arc<crate::mem::SlabArena>>,
        done_tx: &Sender<Vec<u64>>,
        running: &AtomicBool,
        in_flight_tracker: &FlusherInFlightTracker,
        packer: &mut Packer,
        metrics: &EngineMetrics,
        cleanup_tx: &Sender<CleanupBatch>,
        candidate: &crate::dedup::CandidateCache,
        // Retained for backward compat with the old per-batch
        // metadata commit cap; commit workers now use
        // TARGET_OPS_PER_COMMIT instead (per-volume sub-batch).
        _packed_meta_batch_max_lbas: usize,
        commit_worker_txs: &[Sender<CommitJob>],
        commit_workers_per_volume: usize,
        writer_read_active_batch_size: usize,
    ) {
        let mut buffered_seqs: Vec<u64> = Vec::new();
        let mut buffered_completions: Vec<Arc<crate::buffer::pipeline::DedupCompletion>> =
            Vec::new();
        let mut packed_retries: VecDeque<PackedSlotRetry> = VecDeque::new();
        let mut pt_carry: Vec<CompressedUnit> = Vec::new();
        let mut pt_carry_seqs: Vec<Vec<u64>> = Vec::new();
        let mut pt_carry_completions: Vec<Option<Arc<crate::buffer::pipeline::DedupCompletion>>> =
            Vec::new();
        let mut pt_carry_since: Option<Instant> = None;
        let carry_is_old = |since: Option<Instant>| {
            since.is_some_and(|since| since.elapsed() >= Self::PARTIAL_STRIPE_MAX_AGE)
        };
        let mut last_read_submit_calls = metrics.read_submit_calls.load(Ordering::Relaxed);

        /// Helper: hand off accumulated Passthrough units to the
        /// per-volume commit workers. Per-unit done_tx / defer_retry
        /// are now driven by the commit worker for successful IO and
        /// by `write_units_batch` itself for IO failures. Ring tail
        /// advance is no longer the writer's responsibility — the
        /// durability watermark thread drives `pool.release_below`
        /// from confirmed metadb checkpoints.
        macro_rules! flush_pt_batch {
            ($batch:expr, $batch_seqs:expr, $batch_completions:expr) => {
                if !$batch.is_empty() {
                    let units = std::mem::take(&mut $batch);
                    let seqs = std::mem::take(&mut $batch_seqs);
                    let completions = std::mem::take(&mut $batch_completions);
                    Self::write_units_batch(
                        shard_idx,
                        units,
                        seqs,
                        completions,
                        pool,
                        allocator,
                        io_engine,
                        write_session,
                        arena,
                        metrics,
                        in_flight_tracker,
                        done_tx,
                        commit_worker_txs,
                        commit_workers_per_volume,
                    );
                }
            };
        }

        while running.load(Ordering::Relaxed) {
            let _ = Self::retry_one_packed_slot(
                shard_idx,
                &mut packed_retries,
                pool,
                allocator,
                io_engine,
                write_session,
                done_tx,
                metrics,
                in_flight_tracker,
                commit_worker_txs,
                commit_workers_per_volume,
            );

            let parked = inbox.and_then(LaneInbox::pop);
            let first = match parked.map(Ok).unwrap_or_else(|| rx.recv_timeout(Duration::from_millis(50))) {
                Ok(unit) => unit,
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    if let Some(sealed) = packer.flush_open_slot() {
                        let slot_buffers = (
                            std::mem::take(&mut buffered_seqs),
                            std::mem::take(&mut buffered_completions),
                        );
                        Self::write_packed_slots_batch(
                            shard_idx,
                            vec![sealed],
                            vec![slot_buffers],
                            pool,
                            allocator,
                            io_engine,
                            write_session,
                            metrics,
                            in_flight_tracker,
                            done_tx,
                            &mut packed_retries,
                            commit_worker_txs,
                            commit_workers_per_volume,
                        );
                    }
                    if carry_is_old(pt_carry_since)
                        || pool.physical_fill_percentage_for_shard(shard_idx)
                            >= Self::PARTIAL_STRIPE_PRESSURE_PCT
                    {
                        flush_pt_batch!(pt_carry, pt_carry_seqs, pt_carry_completions);
                        pt_carry_since = None;
                    }
                    continue;
                }
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
            };

            let first_is_packable = first.payload_len() < BLOCK_SIZE as usize;
            let read_submit_calls = metrics.read_submit_calls.load(Ordering::Relaxed);
            let read_active = read_submit_calls != last_read_submit_calls;
            last_read_submit_calls = read_submit_calls;
            let writer_batch_limit = if read_active {
                writer_read_active_batch_size
            } else {
                Self::WRITER_BATCH_SIZE
            };

            // Sample how much work is queued at cycle start. High values
            // mean compress/dedup is ahead of the writer — i.e. the
            // bottleneck is downstream (metadb commit / LV3 IO), not the
            // upstream pipeline.
            let rx_pending_at_start =
                rx.len() as u64 + inbox.map_or(0, LaneInbox::len) as u64 + 1; // +1 for `first`
            crate::metrics::record_counter_max(
                &metrics.flush_writer_rx_pending_max,
                rx_pending_at_start,
            );

            // Drain up to the current writer batch limit. Under a sparse stream
            // the target avoids paying the full coalesce timeout once a useful
            // chunklet batch has formed; under a mature LV2-window burst the
            // no-wait drain keeps going all the way to writer_batch_limit.
            let mut batch_bytes = first.payload_len();
            let mut incoming = vec![first];
            let batch_target = if read_active {
                writer_read_active_batch_target_units()
            } else {
                Self::WRITER_BATCH_TARGET_UNITS
            }
            .min(writer_batch_limit);
            let batch_coalesce = if read_active {
                Self::writer_read_active_batch_coalesce()
            } else if first_is_packable {
                Self::WRITER_PACKED_BATCH_COALESCE
            } else {
                Self::WRITER_BATCH_COALESCE
            };
            // Optional byte floor on top of the unit target. Units are not a
            // fixed size (4 KiB up to `coalesce_max_raw_bytes`, and compression
            // shrinks them), so a unit count alone lets the LV3 request size
            // drift with the compression ratio. Both targets must be satisfied
            // before the drain may end early; the deadline still bounds it.
            let batch_target_bytes = writer_batch_target_bytes();
            let drain_deadline = Instant::now() + batch_coalesce;
            while incoming.len() < writer_batch_limit {
                let next = match inbox.and_then(LaneInbox::pop) {
                    Some(unit) => Ok(unit),
                    None => rx.try_recv(),
                };
                match next {
                    Ok(unit) => {
                        batch_bytes += unit.payload_len();
                        incoming.push(unit);
                    }
                    Err(_) => {
                        if incoming.len() >= batch_target && batch_bytes >= batch_target_bytes {
                            break;
                        }
                        let now = Instant::now();
                        if now >= drain_deadline {
                            break;
                        }
                        match rx.recv_timeout(drain_deadline.saturating_duration_since(now)) {
                            Ok(unit) => {
                                batch_bytes += unit.payload_len();
                                incoming.push(unit);
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            let drained_units = incoming.len() as u64;
            for unit in &incoming {
                metrics
                    .flush_unit_age
                    .record_since(crate::metrics::FlushUnitStage::WriterIn, unit.coalesced_at);
            }
            metrics.flush_writer_cycles.fetch_add(1, Ordering::Relaxed);
            if incoming.len() == writer_batch_limit {
                metrics
                    .flush_writer_cycles_full
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                metrics
                    .flush_writer_cycles_partial
                    .fetch_add(1, Ordering::Relaxed);
            }
            if read_active {
                metrics
                    .flush_writer_read_active_cycles
                    .fetch_add(1, Ordering::Relaxed);
            }
            metrics
                .flush_writer_drained_units
                .fetch_add(drained_units, Ordering::Relaxed);
            crate::metrics::record_counter_max(
                &metrics.flush_writer_drained_units_max,
                drained_units,
            );

            // Run through packer, collect Passthrough AND SealedSlot
            // batches. Each SealedSlot's metadata commit was previously
            // issued inline (one metadb tx per slot — soak shows ~1 ms
            // fixed cost in WAL fsync + apply-lane scheduling). The
            // packed-slot batch (`packed_batch`) folds N sealed slots
            // into one combined commit via `write_packed_slots_batch`.
            // `packed_buffered_per_slot` captures the buffered_seqs /
            // completions that belong to each sealed slot at the moment
            // it sealed, so done_tx still fires per-slot after the batch
            // commits.
            let mut pt_batch: Vec<CompressedUnit> = Vec::new();
            let mut pt_seqs: Vec<Vec<u64>> = Vec::new();
            let mut pt_completions: Vec<Option<Arc<crate::buffer::pipeline::DedupCompletion>>> =
                Vec::new();
            let mut packed_batch: Vec<SealedSlot> = Vec::new();
            let mut packed_buffered_per_slot: Vec<(
                Vec<u64>,
                Vec<Arc<crate::buffer::pipeline::DedupCompletion>>,
            )> = Vec::new();

            if let Some(sealed) = packer.flush_open_slot_if_older_than(Self::PACKED_SLOT_MAX_AGE) {
                // Do not commit an aged open slot by itself at the top of
                // the loop. Under steady load the next write_rx drain is
                // available immediately; folding the aged slot into this
                // packed_batch preserves done_tx ordering while avoiding a
                // one-slot metadb commit.
                packed_buffered_per_slot.push((
                    std::mem::take(&mut buffered_seqs),
                    std::mem::take(&mut buffered_completions),
                ));
                packed_batch.push(sealed);
            }

            for unit in incoming {
                let seqs: Vec<u64> = unit.seq_lba_ranges.iter().map(|(s, _, _)| *s).collect();
                let completion = unit.dedup_completion.clone();

                match packer.pack_or_passthrough(unit) {
                    Ok(PackResult::Passthrough(unit)) => {
                        pt_batch.push(unit);
                        pt_seqs.push(seqs);
                        pt_completions.push(completion);
                    }
                    Ok(PackResult::Buffered) => match &completion {
                        None => buffered_seqs.extend(&seqs),
                        Some(dc) => buffered_completions.push(dc.clone()),
                    },
                    Ok(PackResult::SealedSlot(sealed)) => {
                        // Snapshot the buffered_seqs/completions that
                        // were destined for the now-sealed open slot;
                        // the current unit will accumulate into the
                        // freshly opened next slot below.
                        packed_buffered_per_slot.push((
                            std::mem::take(&mut buffered_seqs),
                            std::mem::take(&mut buffered_completions),
                        ));
                        packed_batch.push(sealed);
                        match &completion {
                            None => buffered_seqs.extend(&seqs),
                            Some(dc) => buffered_completions.push(dc.clone()),
                        }
                    }
                    Ok(PackResult::SealedSlotAndPassthrough(sealed, unit)) => {
                        packed_buffered_per_slot.push((
                            std::mem::take(&mut buffered_seqs),
                            std::mem::take(&mut buffered_completions),
                        ));
                        packed_batch.push(sealed);
                        pt_batch.push(unit);
                        pt_seqs.push(seqs);
                        pt_completions.push(completion);
                    }
                    Err(e) => {
                        metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
                        match &completion {
                            None => in_flight_tracker.defer_retry(&seqs, Self::RETRY_BACKOFF),
                            Some(dc) => {
                                in_flight_tracker.defer_retry(dc.seqs(), Self::RETRY_BACKOFF)
                            }
                        }
                        tracing::error!(error = %e, "writer: packer error");
                        match &completion {
                            None => {
                                let _ = done_tx.send(seqs);
                            }
                            Some(dc) => {
                                if let Some(original_seqs) = dc.decrement() {
                                    let _ = done_tx.send(original_seqs);
                                }
                            }
                        }
                    }
                }
            }

            // Hand the packed slots off to the per-volume commit
            // workers. IO write happens inside `write_packed_slots_batch`;
            // on IO success the slot is routed to commit worker
            // `route_volume_to_worker(primary_vol)`. IO failures are
            // queued for whole-slot retry inline (preserves the
            // historic packing optimisation across retries).
            if !packed_batch.is_empty() {
                Self::write_packed_slots_batch(
                    shard_idx,
                    packed_batch,
                    packed_buffered_per_slot,
                    pool,
                    allocator,
                    io_engine,
                    write_session,
                    metrics,
                    in_flight_tracker,
                    done_tx,
                    &mut packed_retries,
                    commit_worker_txs,
                    commit_workers_per_volume,
                );
            }

            if !pt_batch.is_empty() {
                if pt_carry.is_empty() {
                    pt_carry_since = Some(Instant::now());
                }
                pt_carry.append(&mut pt_batch);
                pt_carry_seqs.append(&mut pt_seqs);
                pt_carry_completions.append(&mut pt_completions);
            }

            let stripe = io_engine.stripe_blocks();
            if stripe <= 1 {
                flush_pt_batch!(pt_carry, pt_carry_seqs, pt_carry_completions);
                pt_carry_since = None;
            } else {
                let bs = BLOCK_SIZE as usize;
                let blocks: Vec<u32> = pt_carry
                    .iter()
                    .map(|unit| unit.payload_len().div_ceil(bs) as u32)
                    .collect();
                // Plan with the same policy the writer will actually use, or
                // this admission check would call a carry "ready" on a grouping
                // the writer never forms.
                let affinity_keys: Option<Vec<passthrough::StripeAffinityKey>> =
                    io_engine.stripe_lifetime_affinity().then(|| {
                        pt_carry
                            .iter()
                            .map(|unit| passthrough::StripeAffinityKey {
                                vol: unit.vol_id.as_str(),
                                lba: unit.start_lba.0,
                            })
                            .collect()
                    });
                let (groups, _) =
                    passthrough::plan_stripe_groups(&blocks, affinity_keys.as_deref(), stripe);
                let mut ready = vec![false; pt_carry.len()];
                for members in groups {
                    let used: u32 = members.iter().map(|member| blocks[*member]).sum();
                    if used == stripe {
                        for member in members {
                            ready[member] = true;
                        }
                    }
                }
                // Stripe-sized and larger units use the aligned passthrough path
                // and must not wait behind an unrelated partial stripe.
                for (idx, &count) in blocks.iter().enumerate() {
                    if count >= stripe {
                        ready[idx] = true;
                    }
                }
                if ready.iter().any(|is_ready| *is_ready) {
                    let mut ready_units = Vec::new();
                    let mut ready_seqs = Vec::new();
                    let mut ready_completions = Vec::new();
                    for idx in (0..pt_carry.len()).rev() {
                        if ready[idx] {
                            ready_units.push(pt_carry.swap_remove(idx));
                            ready_seqs.push(pt_carry_seqs.swap_remove(idx));
                            ready_completions.push(pt_carry_completions.swap_remove(idx));
                        }
                    }
                    ready_units.reverse();
                    ready_seqs.reverse();
                    ready_completions.reverse();
                    flush_pt_batch!(ready_units, ready_seqs, ready_completions);
                }
                // Here too, not only once the stream pauses: units that leave the
                // same odd rest in every stripe never find a partner, and each one
                // that waits keeps its data in memory and its LV2 entry in the ring.
                if carry_is_old(pt_carry_since) {
                    flush_pt_batch!(pt_carry, pt_carry_seqs, pt_carry_completions);
                }
                if pt_carry.is_empty() {
                    pt_carry_since = None;
                }
            }
        }

        // Shutdown is an explicit durability boundary: bounded padding is
        // preferable to leaving durable LV2 entries unapplied indefinitely.
        flush_pt_batch!(pt_carry, pt_carry_seqs, pt_carry_completions);
        // Drain remaining on shutdown (use per-unit path for simplicity). The
        // channel is disconnected here, so every compress worker has exited
        // and the inbox can no longer grow.
        while let Some(unit) = inbox
            .and_then(LaneInbox::pop)
            .or_else(|| rx.try_recv().ok())
        {
            Self::handle_compressed_unit(
                shard_idx,
                unit,
                pool,
                meta,
                lifecycle,
                allocator,
                io_engine,
                done_tx,
                packer,
                &mut buffered_seqs,
                &mut buffered_completions,
                &mut packed_retries,
                in_flight_tracker,
                metrics,
                cleanup_tx,
                candidate,
                commit_worker_txs,
                commit_workers_per_volume,
            );
        }

        while Self::retry_one_packed_slot(
            shard_idx,
            &mut packed_retries,
            pool,
            allocator,
            io_engine,
            write_session,
            done_tx,
            metrics,
            in_flight_tracker,
            commit_worker_txs,
            commit_workers_per_volume,
        ) {}

        if let Some(sealed) = packer.flush_open_slot() {
            let slot_buffers = (
                std::mem::take(&mut buffered_seqs),
                std::mem::take(&mut buffered_completions),
            );
            Self::write_packed_slots_batch(
                shard_idx,
                vec![sealed],
                vec![slot_buffers],
                pool,
                allocator,
                io_engine,
                write_session,
                metrics,
                in_flight_tracker,
                done_tx,
                &mut packed_retries,
                commit_worker_txs,
                commit_workers_per_volume,
            );
        }
    }

    /// Flush buffered done_tx for sealed packer slots.
    /// Handles both normal seqs and dedup completion counters.
    pub(super) fn flush_buffered_done(
        buffered_seqs: &mut Vec<u64>,
        buffered_completions: &mut Vec<Arc<crate::buffer::pipeline::DedupCompletion>>,
        done_tx: &Sender<Vec<u64>>,
    ) {
        // Normal (non-dedup) buffered seqs
        let normal_seqs: Vec<u64> = buffered_seqs.drain(..).collect();
        if !normal_seqs.is_empty() {
            let _ = done_tx.send(normal_seqs);
        }
        // Dedup completion counters
        for dc in buffered_completions.drain(..) {
            if let Some(original_seqs) = dc.decrement() {
                let _ = done_tx.send(original_seqs);
            }
        }
    }

    pub(super) fn queue_packed_slot_retry(
        retries: &mut VecDeque<PackedSlotRetry>,
        sealed: SealedSlot,
        buffered_seqs: &mut Vec<u64>,
        buffered_completions: &mut Vec<Arc<crate::buffer::pipeline::DedupCompletion>>,
    ) {
        retries.push_back(PackedSlotRetry {
            sealed,
            buffered_seqs: std::mem::take(buffered_seqs),
            buffered_completions: std::mem::take(buffered_completions),
            retry_at: Instant::now() + Self::RETRY_BACKOFF,
        });
    }

    pub(super) fn retry_one_packed_slot(
        shard_idx: usize,
        retries: &mut VecDeque<PackedSlotRetry>,
        pool: &WriteBufferPool,
        allocator: &SpaceAllocator,
        io_engine: &IoEngine,
        write_session: Option<&Arc<crate::io::uring::IoUringSession>>,
        done_tx: &Sender<Vec<u64>>,
        metrics: &EngineMetrics,
        in_flight_tracker: &FlusherInFlightTracker,
        commit_worker_txs: &[Sender<CommitJob>],
        commit_workers_per_volume: usize,
    ) -> bool {
        let Some(retry_at) = retries.front().map(|retry| retry.retry_at) else {
            return false;
        };
        if retry_at > Instant::now() {
            return false;
        }

        let mut retry = retries.pop_front().expect("front checked above");
        let new_pba = match allocator.allocate_one_for_lane(shard_idx) {
            Ok(pba) => pba,
            Err(e) => {
                metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
                retry.retry_at = Instant::now() + Self::RETRY_BACKOFF;
                retries.push_back(retry);
                tracing::warn!(
                    lane = shard_idx,
                    error = %e,
                    "writer: failed to allocate PBA for packed-slot retry"
                );
                return false;
            }
        };
        retry.sealed.pba = new_pba;

        let slot_buffers = (
            std::mem::take(&mut retry.buffered_seqs),
            std::mem::take(&mut retry.buffered_completions),
        );
        // Dispatch via the per-volume commit worker. IO failures inside
        // `write_packed_slots_batch` are re-queued on `retries` with the
        // buffered_seqs/completions preserved, matching the old loop's
        // semantics. IO success hands off to the commit worker which
        // publishes done_tx after the metadata commit completes.
        Self::write_packed_slots_batch(
            shard_idx,
            vec![retry.sealed],
            vec![slot_buffers],
            pool,
            allocator,
            io_engine,
            write_session,
            metrics,
            in_flight_tracker,
            done_tx,
            retries,
            commit_worker_txs,
            commit_workers_per_volume,
        );
        true
    }

    /// Handle a compressed unit in the writer thread. Only called from
    /// the shutdown drain; sealed slots get dispatched to commit workers.
    pub(super) fn handle_compressed_unit(
        shard_idx: usize,
        unit: CompressedUnit,
        pool: &WriteBufferPool,
        meta: &MetaStore,
        lifecycle: &VolumeLifecycleManager,
        allocator: &SpaceAllocator,
        io_engine: &IoEngine,
        done_tx: &Sender<Vec<u64>>,
        packer: &mut Packer,
        buffered_seqs: &mut Vec<u64>,
        buffered_completions: &mut Vec<Arc<crate::buffer::pipeline::DedupCompletion>>,
        packed_retries: &mut VecDeque<PackedSlotRetry>,
        in_flight_tracker: &FlusherInFlightTracker,
        metrics: &EngineMetrics,
        cleanup_tx: &Sender<CleanupBatch>,
        candidate: &crate::dedup::CandidateCache,
        commit_worker_txs: &[Sender<CommitJob>],
        commit_workers_per_volume: usize,
    ) {
        let seqs: Vec<u64> = unit.seq_lba_ranges.iter().map(|(s, _, _)| *s).collect();
        let completion = unit.dedup_completion.clone();

        /// Send done_tx for this unit's completion.
        /// - Normal path (no dedup_completion): send seqs directly.
        /// - Dedup split path: decrement the shared counter; only the last
        ///   sub-unit to finish sends done_tx with the ORIGINAL unit's full seqs.
        macro_rules! signal_done {
            ($own_seqs:expr) => {
                match &completion {
                    None => {
                        let _ = done_tx.send($own_seqs);
                    }
                    Some(dc) => {
                        if let Some(original_seqs) = dc.decrement() {
                            let _ = done_tx.send(original_seqs);
                        }
                    }
                }
            };
        }

        match packer.pack_or_passthrough(unit) {
            Ok(PackResult::Passthrough(unit)) => {
                if let Err(e) = Self::write_unit(
                    shard_idx, &unit, pool, meta, lifecycle, allocator, io_engine, metrics,
                    cleanup_tx, candidate,
                ) {
                    metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        vol = unit.vol_id,
                        start_lba = unit.start_lba.0,
                        lba_count = unit.lba_count,
                        error = %e,
                        "writer: failed to flush unit"
                    );
                }
                signal_done!(seqs);
            }
            Ok(PackResult::Buffered) => match &completion {
                None => buffered_seqs.extend(&seqs),
                Some(dc) => buffered_completions.push(dc.clone()),
            },
            Ok(PackResult::SealedSlot(sealed)) => {
                // Previously buffered seqs/completions belong to the
                // just-sealed slot; hand them to the commit worker as
                // per-slot buffers so done_tx fires after metadata commit.
                let slot_buffers = (
                    std::mem::take(buffered_seqs),
                    std::mem::take(buffered_completions),
                );
                Self::write_packed_slots_batch(
                    shard_idx,
                    vec![sealed],
                    vec![slot_buffers],
                    pool,
                    allocator,
                    io_engine,
                    // Shutdown-drain path: use the shared ring (per-shard rings
                    // are only wired through the steady-state writer loop).
                    None,
                    metrics,
                    in_flight_tracker,
                    done_tx,
                    packed_retries,
                    commit_worker_txs,
                    commit_workers_per_volume,
                );
                // Current unit goes into the new open slot
                match &completion {
                    None => buffered_seqs.extend(&seqs),
                    Some(dc) => buffered_completions.push(dc.clone()),
                }
            }
            Ok(PackResult::SealedSlotAndPassthrough(sealed, unit)) => {
                let slot_buffers = (
                    std::mem::take(buffered_seqs),
                    std::mem::take(buffered_completions),
                );
                Self::write_packed_slots_batch(
                    shard_idx,
                    vec![sealed],
                    vec![slot_buffers],
                    pool,
                    allocator,
                    io_engine,
                    // Shutdown-drain path: use the shared ring (per-shard rings
                    // are only wired through the steady-state writer loop).
                    None,
                    metrics,
                    in_flight_tracker,
                    done_tx,
                    packed_retries,
                    commit_worker_txs,
                    commit_workers_per_volume,
                );

                if let Err(e) = Self::write_unit(
                    shard_idx, &unit, pool, meta, lifecycle, allocator, io_engine, metrics,
                    cleanup_tx, candidate,
                ) {
                    metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        vol = unit.vol_id,
                        error = %e,
                        "writer: failed to flush unit (alloc fallback)"
                    );
                }
                signal_done!(seqs);
            }
            Err(e) => {
                metrics.flush_errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(error = %e, "writer: packer error");
                signal_done!(seqs);
            }
        }
    }
}
