use super::*;
use crate::io::block_backend::UnreadableRangeBackend;
use crate::mem::payload::Payload;
use std::sync::Arc;
use tempfile::NamedTempFile;

struct NoUringCountingBackend {
    inner: RawDevice,
    flushes: AtomicU64,
    fail_remaining: AtomicU64,
    packed_write_attempts: AtomicU64,
    fail_packed_writes: AtomicBool,
    checkpoint_writes: Mutex<Vec<(u64, usize)>>,
}

impl NoUringCountingBackend {
    fn open(path: &std::path::Path, size: u64, fail_remaining: u64) -> Self {
        Self {
            inner: RawDevice::open_or_create(path, size).unwrap(),
            flushes: AtomicU64::new(0),
            fail_remaining: AtomicU64::new(fail_remaining),
            packed_write_attempts: AtomicU64::new(0),
            fail_packed_writes: AtomicBool::new(false),
            checkpoint_writes: Mutex::new(Vec::new()),
        }
    }

    fn reset_io_counts(&self) {
        self.flushes.store(0, Ordering::Relaxed);
        self.packed_write_attempts.store(0, Ordering::Relaxed);
        self.checkpoint_writes.lock().unwrap().clear();
    }
}

impl BlockBackend for NoUringCountingBackend {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        self.inner.read_at(buf, offset)
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> OnyxResult<()> {
        // Tests below open four-shard pools, whose complete v3 checkpoint area
        // is [4 KiB, 20 KiB). Payload starts after it.
        if (COMMIT_LOG_SUPERBLOCK_SIZE..COMMIT_LOG_SUPERBLOCK_SIZE + 4 * SHARD_CHECKPOINT_SIZE)
            .contains(&offset)
        {
            self.checkpoint_writes
                .lock()
                .unwrap()
                .push((offset, buf.len()));
        }
        if let Ok(page) = <&[u8; SHARD_CHECKPOINT_SIZE as usize]>::try_from(buf) {
            if PackedCheckpointTable::has_magic(page) {
                self.packed_write_attempts.fetch_add(1, Ordering::Relaxed);
                if self.fail_packed_writes.load(Ordering::Acquire) {
                    return Err(OnyxError::Io(std::io::Error::other(
                        "injected packed checkpoint write failure",
                    )));
                }
            }
        }
        self.inner.write_at(buf, offset)
    }

    fn flush(&self) -> OnyxResult<()> {
        self.flushes.fetch_add(1, Ordering::Relaxed);
        if self
            .fail_remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                if n > 0 {
                    Some(n - 1)
                } else {
                    None
                }
            })
            .is_ok()
        {
            return Err(OnyxError::Io(std::io::Error::other(
                "injected root flush failure",
            )));
        }
        self.inner.sync()
    }

    fn size(&self) -> u64 {
        self.inner.size()
    }

    fn direct_io(&self) -> bool {
        self.inner.is_direct_io()
    }
}

fn packed_test_checkpoints(shards: usize, seq_base: u64) -> Vec<ShardCheckpoint> {
    (0..shards)
        .map(|idx| ShardCheckpoint {
            head_offset: idx as u64 * 4096,
            tail_offset: idx as u64 * 2048,
            max_seq: seq_base + idx as u64,
            used_bytes: idx as u64 * 8192,
            tail_seq: seq_base / 2 + idx as u64,
            head_seq: 0,
            acknowledged_seq: 0,
            linked: LinkedFrom::default(),
        })
        .collect()
}

#[test]
fn packed_checkpoint_roundtrip_crc_and_generation_slots() {
    let table = PackedCheckpointTable::new(41, packed_test_checkpoints(64, 1_000)).unwrap();
    let encoded = table.encode();
    assert_eq!(PackedCheckpointTable::decode(&encoded), Some(table.clone()));
    assert_eq!(PackedCheckpointTable::slot_for_generation(41), 0);
    assert_eq!(PackedCheckpointTable::slot_for_generation(42), 1);

    let mut corrupt = encoded;
    corrupt[PACKED_CHECKPOINT_HEADER_SIZE + 17] ^= 0x80;
    assert!(PackedCheckpointTable::has_magic(&corrupt));
    assert!(PackedCheckpointTable::decode(&corrupt).is_none());
}

#[test]
fn packed_checkpoint_selects_latest_valid_and_detects_double_corruption() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let older = PackedCheckpointTable::new(7, packed_test_checkpoints(4, 100)).unwrap();
    let newer = PackedCheckpointTable::new(8, packed_test_checkpoints(4, 200)).unwrap();
    WriteBufferPool::write_packed_checkpoint(&dev, &older).unwrap();
    WriteBufferPool::write_packed_checkpoint(&dev, &newer).unwrap();

    match WriteBufferPool::read_packed_checkpoint(&dev, 4).unwrap() {
        PackedCheckpointLoad::Packed(table) => assert_eq!(table, newer),
        _ => panic!("newest packed checkpoint was not selected"),
    }

    let mut newer_corrupt = newer.encode();
    newer_corrupt[128] ^= 0x55;
    dev.write_at(
        &newer_corrupt,
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE,
    )
    .unwrap();
    match WriteBufferPool::read_packed_checkpoint(&dev, 4).unwrap() {
        PackedCheckpointLoad::Packed(table) => assert_eq!(table, older),
        _ => panic!("older valid packed checkpoint was not used"),
    }

    let mut older_corrupt = older.encode();
    older_corrupt[256] ^= 0xAA;
    dev.write_at(&older_corrupt, COMMIT_LOG_SUPERBLOCK_SIZE)
        .unwrap();
    assert!(matches!(
        WriteBufferPool::read_packed_checkpoint(&dev, 4).unwrap(),
        PackedCheckpointLoad::Corrupt
    ));

    // Format detection must not depend solely on mutable packed magic bytes.
    // If both A/B pages lose their magic after migration, treating the device
    // as legacy would expose stale per-shard pages that were never updated
    // again. Neither page decodes as a valid SHCK, so recovery must full-scan.
    for slot in 0..PACKED_CHECKPOINT_SLOT_COUNT {
        let offset = COMMIT_LOG_SUPERBLOCK_SIZE + slot as u64 * SHARD_CHECKPOINT_SIZE;
        let mut page = [0u8; SHARD_CHECKPOINT_SIZE as usize];
        dev.read_at(&mut page, offset).unwrap();
        page[..4].fill(0);
        dev.write_at(&page, offset).unwrap();
    }
    assert!(matches!(
        WriteBufferPool::read_packed_checkpoint(&dev, 4).unwrap(),
        PackedCheckpointLoad::Corrupt
    ));
}

#[test]
fn global_sync_loop_coalesces_shards_and_recovers_acked_entries() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full_and_limits(
            backend.clone(),
            Duration::from_millis(10),
            4,
            1,
            Duration::from_secs(1),
            64 * 1024 * 1024,
            None,
            BufferRuntimeLimits::default(),
        )
        .unwrap(),
    );
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    backend.reset_io_counts();
    // The first epoch retries its flush a few times: time for batches of the
    // other shards to queue up behind it, also on a loaded machine.
    backend.fail_remaining.store(5, Ordering::Release);
    let start = Arc::new(std::sync::Barrier::new(65));
    let mut writers = Vec::new();
    for i in 0..64u64 {
        let pool = pool.clone();
        let start = start.clone();
        writers.push(std::thread::spawn(move || {
            start.wait();
            pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
                .unwrap();
        }));
    }
    start.wait();
    for writer in writers {
        writer.join().unwrap();
    }

    let batches = metrics.buffer_sync_batches.load(Ordering::Relaxed);
    let flushes = metrics.buffer_sync_flushes.load(Ordering::Relaxed);
    assert!(
        batches >= 4,
        "expected work from all four shards, got {batches}"
    );
    assert!(
        flushes < batches,
        "global epochs must cover multiple shard batches: flushes={flushes} batches={batches}"
    );
    let checkpoint_writes = backend.checkpoint_writes.lock().unwrap().clone();
    assert!(!checkpoint_writes.is_empty());
    assert!(checkpoint_writes.iter().all(|(offset, len)| {
        (*offset == COMMIT_LOG_SUPERBLOCK_SIZE
            || *offset == COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE)
            && *len == SHARD_CHECKPOINT_SIZE as usize
    }));
    assert_eq!(
        checkpoint_writes.len() as u64,
        backend.flushes.load(Ordering::Relaxed),
        "every global barrier attempt must have exactly one packed 4 KiB write"
    );
    let stage_metrics = metrics.snapshot();
    assert!(stage_metrics.buffer_append_order_wait_ns > 0);
    assert!(stage_metrics.buffer_append_order_hold_ns > 0);
    assert_eq!(stage_metrics.buffer_append_detail_samples, 1);
    assert!(stage_metrics.buffer_append_reserve_ns > 0);
    assert!(stage_metrics.buffer_append_supersede_scan_ns > 0);
    assert!(stage_metrics.buffer_append_index_publish_ns > 0);
    assert!(stage_metrics.buffer_append_ring_publish_ns > 0);
    assert!(stage_metrics.buffer_append_cache_publish_ns > 0);
    assert!(stage_metrics.buffer_append_stage_turn_wait_ns > 0);
    assert!(stage_metrics.buffer_append_stage_send_ns > 0);
    assert_eq!(
        stage_metrics
            .buffer_append_order_wait_latency_buckets
            .iter()
            .sum::<u64>(),
        64
    );
    assert_eq!(
        stage_metrics
            .buffer_append_order_hold_latency_buckets
            .iter()
            .sum::<u64>(),
        64
    );
    assert_eq!(
        stage_metrics
            .buffer_append_wait_durable_fine_latency_buckets
            .iter()
            .sum::<u64>(),
        64
    );
    assert_eq!(
        stage_metrics
            .buffer_lv2_staging_queue_latency_buckets
            .iter()
            .sum::<u64>(),
        64
    );
    for (name, samples) in [
        (
            "prepared_queue",
            stage_metrics
                .buffer_lv2_prepared_queue_latency_buckets
                .iter()
                .sum::<u64>(),
        ),
        (
            "group_collect",
            stage_metrics
                .buffer_lv2_group_collect_latency_buckets
                .iter()
                .sum::<u64>(),
        ),
        (
            "payload_write",
            stage_metrics
                .buffer_lv2_payload_write_latency_buckets
                .iter()
                .sum::<u64>(),
        ),
        (
            "checkpoint_write",
            stage_metrics
                .buffer_lv2_checkpoint_write_latency_buckets
                .iter()
                .sum::<u64>(),
        ),
        (
            "root_flush",
            stage_metrics
                .buffer_lv2_root_flush_latency_buckets
                .iter()
                .sum::<u64>(),
        ),
    ] {
        assert!(samples > 0, "missing global LV2 {name} samples");
    }
    drop(pool);

    let reopened = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(10),
        4,
        1,
        Duration::from_secs(1),
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    assert_eq!(reopened.pending_count(), 64);
    for i in 0..64u64 {
        assert_eq!(
            reopened
                .lookup("vol", Lba(i))
                .unwrap()
                .unwrap()
                .payload
                .unwrap()[0],
            i as u8
        );
    }
}

#[test]
fn global_sync_attributes_every_stage_of_the_durability_epoch() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full_and_limits(
            backend.clone(),
            Duration::from_millis(10),
            4,
            1,
            Duration::from_secs(1),
            64 * 1024 * 1024,
            None,
            BufferRuntimeLimits::default(),
        )
        .unwrap(),
    );
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    let baseline = metrics.snapshot();

    let start = Arc::new(std::sync::Barrier::new(33));
    let mut writers = Vec::new();
    for i in 0..32u64 {
        let pool = pool.clone();
        let start = start.clone();
        writers.push(std::thread::spawn(move || {
            start.wait();
            pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
                .unwrap();
        }));
    }
    start.wait();
    for writer in writers {
        writer.join().unwrap();
    }

    // On a loaded machine the prepare threads can find their first input
    // without ever having waited; they wait (and record it) right after.
    let deadline = Instant::now() + Duration::from_secs(5);
    while metrics.snapshot().buffer_lv2_prepare_idle_ns == baseline.buffer_lv2_prepare_idle_ns
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(5));
    }
    let stage = metrics.snapshot();
    // Topology gauges drive the duty-cycle divisor, so a delta must carry them
    // through instead of subtracting them to zero.
    assert_eq!(stage.buffer_lv2_prepare_threads, 4);
    assert_eq!(stage.buffer_lv2_lane_threads, 4);
    let delta = stage.saturating_sub(&baseline);
    assert_eq!(delta.buffer_lv2_prepare_threads, 4);
    assert_eq!(delta.buffer_lv2_lane_threads, 4);

    assert!(delta.buffer_lv2_prepare_batches >= 1);
    assert!(delta.buffer_lv2_lane_epochs >= 1);
    assert_eq!(delta.buffer_lv2_coord_epochs, delta.buffer_sync_flushes);
    for (name, ns) in [
        ("prepare_idle", delta.buffer_lv2_prepare_idle_ns),
        ("prepare_build", delta.buffer_lv2_prepare_build_ns),
        ("lane_idle", delta.buffer_lv2_lane_idle_ns),
        ("lane_collect", delta.buffer_lv2_lane_collect_ns),
        ("lane_write", delta.buffer_lv2_lane_write_ns),
        ("coord_idle", delta.buffer_lv2_coord_idle_ns),
        ("coord_ckpt_encode", delta.buffer_lv2_coord_ckpt_encode_ns),
        ("coord_ckpt_write", delta.buffer_lv2_coord_ckpt_write_ns),
        ("coord_flush", delta.buffer_lv2_coord_flush_ns),
        ("coord_publish", delta.buffer_lv2_coord_publish_ns),
    ] {
        assert!(ns > 0, "LV2 stage segment {name} was never attributed");
    }
    // The coordinator's per-epoch peak cannot exceed its own busy total.
    let coord_busy = delta.buffer_lv2_coord_ckpt_encode_ns
        + delta.buffer_lv2_coord_ckpt_write_ns
        + delta.buffer_lv2_coord_flush_ns
        + delta.buffer_lv2_coord_publish_ns;
    assert!(delta.buffer_lv2_coord_busy_max_ns <= coord_busy);
}

/// The pre-wait is a hint. `reserve_append` stays the authority on every
/// terminal condition, so a ring that can never fit the entry must still fail
/// with `BufferPoolFull` rather than block or succeed.
#[test]
fn prewait_ring_space_preserves_pool_full_semantics() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 2 * 8192 + 4096;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        1,
        1,
        Duration::from_millis(50),
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default().with_prewait_ring_space(true),
    )
    .unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());

    for _ in 0..2 {
        pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0).unwrap();
    }
    let result = pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0);
    assert!(
        matches!(result, Err(OnyxError::BufferPoolFull(_))),
        "pre-wait must not swallow the terminal capacity decision"
    );
    // The wait moved out of the append-order critical section, but it must
    // still be charged to the same bucket — an A/B on this knob compares
    // `order_wait` against a `backpressure_wait` that has not changed meaning.
    let snapshot = metrics.snapshot();
    assert!(
        snapshot.buffer_backpressure_wait_ns > 0,
        "pre-wait time must still land in buffer_backpressure_wait_ns"
    );
    assert!(snapshot.buffer_backpressure_events > 0);
}

/// Shutdown must be able to unpark a GC relocation append that is waiting on a
/// full ring, and must NOT touch foreground appends.
///
/// Production runs `backpressure_timeout = Duration::MAX`, so that wait has no
/// other escape: box 2026-08-10 measured the gc-runner at 10 ms of CPU per minute
/// with zero GC cycles for 10 minutes, and `stop` — whose `GcRunner::stop()` join
/// cannot interrupt the park, and whose ring-freeing drain runs after that join —
/// was still waiting 50 minutes later.
#[test]
fn cancel_unparks_relocation_appends_but_not_foreground() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 2 * 8192 + 4096;
    tmp.as_file().set_len(size).unwrap();
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full_and_limits(
            Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
            Duration::ZERO,
            1,
            1,
            // Wait-forever mode, exactly as production configures it.
            Duration::MAX,
            64 * 1024 * 1024,
            None,
            BufferRuntimeLimits::default(),
        )
        .unwrap(),
    );
    pool.attach_metrics(Arc::new(EngineMetrics::default()));

    // Fill the ring so the next append has to park.
    for _ in 0..2 {
        pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0).unwrap();
    }

    // Park a relocation append on the full ring.
    let parked = {
        let pool = pool.clone();
        std::thread::spawn(move || {
            pool.append_relocation_deferred_checked(
                "test-vol",
                Lba(64),
                1,
                &vec![0u8; 4096],
                0,
                crate::space::extent::Extent::new(crate::types::Pba(4096), 1),
                || Ok(true),
            )
            .map(|opt| opt.is_some())
        })
    };
    // Give it time to reach the wait. It must NOT complete on its own within this
    // window — kept well inside `RELOCATION_BACKPRESSURE_BUDGET` (1 s) so the
    // cancel, not the budget, is what ends the wait.
    std::thread::sleep(Duration::from_millis(100));
    assert!(!parked.is_finished(), "relocation append should be parked");

    pool.cancel_relocation_appends();
    let result = parked
        .join()
        .expect("parked relocation thread must not panic");
    assert!(
        matches!(result, Err(OnyxError::RelocationCancelled)),
        "cancel must unpark the relocation append, got {result:?}"
    );

    // Latched: a later relocation append fails fast instead of parking again.
    let after = pool.append_relocation_deferred_checked(
        "test-vol",
        Lba(65),
        1,
        &vec![0u8; 4096],
        0,
        crate::space::extent::Extent::new(crate::types::Pba(4097), 1),
        || Ok(true),
    );
    assert!(matches!(after, Err(OnyxError::RelocationCancelled)));
    assert!(pool.relocation_appends_cancelled());
}

/// A relocation append must give up on its own in wait-forever mode, WITHOUT any
/// shutdown involved — the cancel flag only covers shutdown, and the runtime case
/// is the one that stops reclaim.
///
/// Box 2026-08-10 caught this the hard way: with only the shutdown cancel in
/// place, `gc: cycles` still froze (156 -> 160 -> 160 -> 160 over 4 minutes)
/// while the writer failed 257,476 allocations, because during normal operation
/// the flag is false and the park is unchanged.
#[test]
fn relocation_append_gives_up_on_a_full_ring_without_shutdown() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 2 * 8192 + 4096;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        1,
        1,
        // Wait-forever, exactly as production configures it.
        Duration::MAX,
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    pool.attach_metrics(Arc::new(EngineMetrics::default()));
    for _ in 0..2 {
        pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0).unwrap();
    }

    let started = std::time::Instant::now();
    let result = pool.append_relocation_deferred_checked(
        "test-vol",
        Lba(64),
        1,
        &vec![0u8; 4096],
        0,
        crate::space::extent::Extent::new(crate::types::Pba(4096), 1),
        || Ok(true),
    );
    let waited = started.elapsed();
    assert!(
        matches!(result, Err(OnyxError::BufferPoolFull(_))),
        "relocation must abandon a full ring, got {:?}",
        result.as_ref().err()
    );
    assert!(
        !pool.relocation_appends_cancelled(),
        "no shutdown was involved"
    );
    // Bounded by RELOCATION_BACKPRESSURE_BUDGET, not by the configured MAX.
    assert!(
        waited < Duration::from_secs(5),
        "relocation waited {waited:?} — the budget did not bind"
    );
}

/// With space available the pre-wait is a lock acquire and a bounds check: it
/// must not park, and appends must behave exactly as with the knob off.
#[test]
fn prewait_ring_space_is_transparent_when_space_is_available() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default().with_prewait_ring_space(true),
    )
    .unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());

    for i in 0..64u64 {
        pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
            .unwrap();
    }
    for i in 0..64u64 {
        assert_eq!(
            pool.lookup("vol", Lba(i)).unwrap().unwrap().payload.unwrap()[0],
            i as u8
        );
    }
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.buffer_backpressure_events, 0,
        "an unfull ring must never register a backpressure event"
    );
    assert_eq!(snapshot.buffer_backpressure_wait_ns, 0);
}

#[test]
fn global_packed_checkpoint_failure_does_not_advance_durability() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        backend.clone(),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    backend.reset_io_counts();
    backend.fail_packed_writes.store(true, Ordering::Release);

    let ticket = pool
        .append_deferred("vol", Lba(0), 1, &[0x5A; BLOCK_SIZE as usize], 1)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while backend.packed_write_attempts.load(Ordering::Acquire) == 0 {
        assert!(
            Instant::now() < deadline,
            "packed write was never attempted"
        );
        thread::sleep(Duration::from_millis(1));
    }
    thread::sleep(Duration::from_millis(5));
    assert!(
        !ticket.poll_durability().unwrap(),
        "checkpoint write failure must not advance the LV2 watermark"
    );
    assert_eq!(
        backend.flushes.load(Ordering::Relaxed),
        0,
        "root barrier must not run until the packed table write succeeds"
    );

    backend.fail_packed_writes.store(false, Ordering::Release);
    assert_eq!(ticket.wait().unwrap(), 1 + LOST_SEQ_ROOM);
    assert!(backend.flushes.load(Ordering::Relaxed) >= 1);
}

fn corrupt_packed_slot(path: &std::path::Path, size: u64, slot: usize) {
    let dev = RawDevice::open_or_create(path, size).unwrap();
    let offset = COMMIT_LOG_SUPERBLOCK_SIZE + slot as u64 * SHARD_CHECKPOINT_SIZE;
    let mut page = [0u8; SHARD_CHECKPOINT_SIZE as usize];
    dev.read_at(&mut page, offset).unwrap();
    assert!(PackedCheckpointTable::has_magic(&page));
    page[PACKED_CHECKPOINT_HEADER_SIZE + 3] ^= 0x5A;
    dev.write_at(&page, offset).unwrap();
    dev.sync().unwrap();
}

#[test]
fn packed_reopen_falls_back_once_then_fails_closed_if_both_corrupt() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        backend.clone(),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    for i in 0..8u64 {
        pool.append("vol", Lba(i), 1, &[i as u8 + 1; BLOCK_SIZE as usize], 1)
            .unwrap();
    }
    pool.persist_checkpoints().unwrap();
    drop(pool);
    drop(backend);

    let (newest_generation, newest_slot, older_generation) = {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let mut tables = Vec::new();
        for slot in 0..PACKED_CHECKPOINT_SLOT_COUNT {
            let mut page = [0u8; SHARD_CHECKPOINT_SIZE as usize];
            dev.read_at(
                &mut page,
                COMMIT_LOG_SUPERBLOCK_SIZE + slot as u64 * SHARD_CHECKPOINT_SIZE,
            )
            .unwrap();
            tables.push((
                slot,
                PackedCheckpointTable::decode(&page).expect("both A/B slots must be valid"),
            ));
        }
        tables.sort_unstable_by_key(|(_, table)| table.generation);
        (tables[1].1.generation, tables[1].0, tables[0].1.generation)
    };
    assert!(newest_generation > older_generation);
    corrupt_packed_slot(tmp.path(), size, newest_slot);

    let reopened = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    assert_eq!(reopened.pending_count(), 8);
    assert_eq!(
        reopened
            .packed_checkpoint
            .as_ref()
            .unwrap()
            .lock()
            .generation,
        older_generation + 1,
        "the open goes on from the older page and repairs the damaged slot"
    );
    drop(reopened);

    for slot in 0..PACKED_CHECKPOINT_SLOT_COUNT {
        corrupt_packed_slot(tmp.path(), size, slot);
    }
    let result = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    );
    let error = match result {
        Ok(_) => panic!("double checkpoint corruption unexpectedly inferred a sequence floor"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("mutable ring history"),
        "unexpected double-corruption error: {error}"
    );
}

#[test]
fn packed_clean_checkpoint_reopens_empty_and_preserves_seq_floor() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    let seq = pool
        .append("vol", Lba(11), 1, &[0xC3; BLOCK_SIZE as usize], 1)
        .unwrap();
    pool.mark_applied(seq, Lba(11), 1).unwrap();
    pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);
    pool.persist_checkpoints().unwrap();
    drop(pool);

    let reopened = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    assert_eq!(reopened.pending_count(), 0);
    let next = reopened
        .append("vol", Lba(12), 1, &[0xD4; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert!(
        next > seq,
        "packed max_seq must preserve the restart seq floor"
    );
}

#[test]
fn fresh_lv2_uses_external_durable_manifest_seq_floor() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();

    assert!(pool.ensure_next_seq_above(u64::MAX).is_err());
    assert!(pool.ensure_next_seq_above(20_654_109).unwrap());
    assert_eq!(pool.applied_frontier(), 20_654_109);

    let seq = pool
        .append("vol", Lba(12), 1, &[0xD4; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert_eq!(seq, 20_654_110);
    assert!(!pool.ensure_next_seq_above(41).unwrap());

    pool.mark_applied(seq, Lba(12), 1).unwrap();
    pool.durable_seq_handle()
        .store(20_654_109, Ordering::Release);
    assert_eq!(pool.release_below(20_654_109).unwrap(), 0);
    assert!(!pool.physical_is_empty());

    pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);
    assert!(pool.physical_is_empty());
}

#[test]
fn invalid_superblock_with_existing_checkpoint_never_reinitializes_as_fresh() {
    let size = 32 * 1024 * 1024;
    let seq = 31_337;
    let checkpoint = ShardCheckpoint {
        head_offset: 0,
        tail_offset: 0,
        max_seq: seq,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    }
    .encode();

    for zeroed_primary in [false, true] {
        let tmp = NamedTempFile::new().unwrap();
        tmp.as_file().set_len(size).unwrap();
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        dev.write_at(&GlobalSuperblock::new(1).encode(), 0).unwrap();
        dev.write_at(&checkpoint, COMMIT_LOG_SUPERBLOCK_SIZE)
            .unwrap();
        let damaged = if zeroed_primary {
            [0u8; COMMIT_LOG_SUPERBLOCK_SIZE as usize]
        } else {
            [0xA5; COMMIT_LOG_SUPERBLOCK_SIZE as usize]
        };
        dev.write_at(&damaged, 0).unwrap();
        dev.sync().unwrap();
        drop(dev);

        let result = WriteBufferPool::open_with_options_full(
            RawDevice::open_or_create(tmp.path(), size).unwrap(),
            Duration::from_millis(1),
            1,
            256,
            Duration::from_secs(1),
            8 * 1024 * 1024,
            None,
        );
        let error = match result {
            Ok(_) => panic!("damaged superblock unexpectedly reinitialized as fresh"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("invalid on a non-empty device"),
            "unexpected invalid-superblock error: {error}"
        );

        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let mut preserved = [0u8; SHARD_CHECKPOINT_SIZE as usize];
        dev.read_at(&mut preserved, COMMIT_LOG_SUPERBLOCK_SIZE)
            .unwrap();
        assert_eq!(preserved, checkpoint, "fail-closed path rewrote checkpoint");
    }
}

#[test]
fn clean_v3_shard_migration_ignores_stale_headers_and_preserves_seq_floor() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    let seq = pool
        .append("vol", Lba(7), 1, &[0xA7; BLOCK_SIZE as usize], 1)
        .unwrap();
    pool.mark_applied(seq, Lba(7), 1).unwrap();
    pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);
    assert!(pool.physical_is_empty());
    pool.persist_checkpoints().unwrap();
    drop(pool);

    // The reclaimed record's header is deliberately still `flushed=false`.
    // Migration must trust the clean checkpoint instead of resurrecting that
    // stale history with a full-device scan.
    let migrated = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    assert_eq!(migrated.shard_count(), 2);
    assert_eq!(migrated.pending_count(), 0);
    assert!(migrated.physical_is_empty());
    assert_eq!(migrated.next_sequence(), seq + 1 + LOST_SEQ_ROOM);
}

#[test]
fn dirty_v3_shard_migration_still_refuses_reinitialization() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    let seq = pool
        .append("vol", Lba(11), 1, &[0xD1; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert_eq!(pool.pending_count(), 1);
    drop(pool);

    let result = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    );
    let error = match result {
        Ok(_) => panic!("dirty shard layout unexpectedly reinitialized"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("unflushed entries exist"),
        "unexpected migration error after seq {seq}: {error}"
    );
}

#[test]
fn nonempty_checkpoint_with_unreadable_record_refuses_auto_reinit() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    pool.append("vol", Lba(12), 1, &[0xE1; BLOCK_SIZE as usize], 1)
        .unwrap();
    pool.persist_checkpoints().unwrap();
    drop(pool);

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let data_start = WriteBufferPool::v3_data_area_start(1);
    let mut header = [0u8; BLOCK_SIZE as usize];
    dev.read_at(&mut header, data_start).unwrap();
    header[4..8].fill(0); // destroy BUFFER_ENTRY_MAGIC
    dev.write_at(&header, data_start).unwrap();
    dev.sync().unwrap();
    drop(dev);

    let result = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    );
    let error = match result {
        Ok(_) => panic!("corrupt non-empty layout unexpectedly reinitialized"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("unflushed entries exist"),
        "unexpected migration error: {error}"
    );
}

#[test]
fn drained_v2_layout_can_be_explicitly_reinitialized() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let old_superblock = GlobalSuperblock {
        shard_count: 1,
        version: COMMIT_LOG_VERSION_V2,
        checked: false,
    };
    dev.write_at(&old_superblock.encode(), 0).unwrap();
    let payload = [0xB2; BLOCK_SIZE as usize];
    let seq = 73;
    let encoded = BufferEntry::encode(
        seq,
        "vol",
        Lba(13),
        1,
        crc32fast::hash(&payload),
        false,
        1,
        &payload,
    )
    .unwrap();
    dev.write_at(&encoded, COMMIT_LOG_SUPERBLOCK_SIZE).unwrap();
    dev.sync().unwrap();
    drop(dev);

    let old_pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    assert_eq!(old_pool.disk_version, COMMIT_LOG_VERSION_V2);
    assert_eq!(old_pool.pending_count(), 1);
    old_pool.mark_applied(seq, Lba(13), 1).unwrap();
    old_pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(old_pool.release_below(seq).unwrap(), 1);
    assert!(old_pool.physical_is_empty());
    drop(old_pool);

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    WriteBufferPool::reinitialize_empty_layout(&dev, 2, seq).unwrap();
    drop(dev);

    let migrated = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    assert_eq!(migrated.shard_count(), 2);
    assert_eq!(migrated.pending_count(), 0);
    assert!(migrated.physical_is_empty());
    assert_eq!(migrated.next_sequence(), seq + 1 + LOST_SEQ_ROOM);
}

#[test]
fn interrupted_layout_migration_marker_preserves_sequence_floor() {
    let size = 32 * 1024 * 1024;
    let seq = 9_817;
    for state in ["backup", "primary", "checkpoints", "torn-final"] {
        let tmp = NamedTempFile::new().unwrap();
        tmp.as_file().set_len(size).unwrap();
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let old_superblock = GlobalSuperblock {
            shard_count: 1,
            version: COMMIT_LOG_VERSION_V2,
            checked: false,
        };
        dev.write_at(&old_superblock.encode(), 0).unwrap();
        let marker = LayoutMigrationMarker::new(2, seq);
        let backup = marker.encode_checkpoint();
        assert_eq!(
            ShardCheckpoint::decode(&backup),
            Some(ShardCheckpoint {
                head_offset: 0,
                tail_offset: 0,
                max_seq: seq,
                used_bytes: 0,
                tail_seq: 0,
                head_seq: 0,
                acknowledged_seq: 0,
                linked: LinkedFrom::default(),
            })
        );
        assert_eq!(
            LayoutMigrationMarker::decode_checkpoint(&backup),
            Some(marker)
        );
        dev.write_at(&backup, COMMIT_LOG_SUPERBLOCK_SIZE).unwrap();
        dev.sync().unwrap();
        if state != "backup" {
            dev.write_at(&marker.encode(), 0).unwrap();
            dev.sync().unwrap();
        }
        if matches!(state, "checkpoints" | "torn-final") {
            WriteBufferPool::init_checkpoint_blocks(&dev, 2, seq).unwrap();
            dev.write_at(&backup, COMMIT_LOG_SUPERBLOCK_SIZE).unwrap();
            dev.sync().unwrap();
        }
        if state == "torn-final" {
            let mut torn = GlobalSuperblock::new(2).encode();
            torn[0..2048].fill(0xA5);
            dev.write_at(&torn, 0).unwrap();
            dev.sync().unwrap();
        }
        drop(dev);

        let reopened = WriteBufferPool::open_with_options_full(
            RawDevice::open_or_create(tmp.path(), size).unwrap(),
            Duration::from_millis(1),
            2,
            256,
            Duration::from_secs(1),
            8 * 1024 * 1024,
            None,
        )
        .unwrap();
        assert_eq!(reopened.pending_count(), 0);
        assert!(reopened.physical_is_empty());
        assert_eq!(
            reopened.next_sequence(),
            seq + 1 + LOST_SEQ_ROOM,
            "sequence floor lost in migration state {state}"
        );
    }
}

#[test]
fn torn_first_migration_backup_fails_closed_without_sequence_evidence() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    let seq = 44_901;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    dev.write_at(&GlobalSuperblock::new(1).encode(), 0).unwrap();
    let old_checkpoint = ShardCheckpoint {
        head_offset: 0,
        tail_offset: 0,
        max_seq: seq,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };
    dev.write_at(&old_checkpoint.encode(), COMMIT_LOG_SUPERBLOCK_SIZE)
        .unwrap();

    // Simulate a torn first backup write over shard 0's checkpoint: neither a
    // checkpoint nor a migration marker can decode from this partial page. The
    // old superblock remains valid, but opening must fail rather than reuse seqs.
    let marker_page = LayoutMigrationMarker::new(2, seq).encode_checkpoint();
    let mut torn = [0u8; SHARD_CHECKPOINT_SIZE as usize];
    torn[..32].copy_from_slice(&marker_page[..32]);
    dev.write_at(&torn, COMMIT_LOG_SUPERBLOCK_SIZE).unwrap();
    dev.sync().unwrap();
    drop(dev);

    let result = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    );
    let error = match result {
        Ok(_) => panic!("torn checkpoint unexpectedly opened with a reusable seq range"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("authoritative on-disk sequence floor"),
        "unexpected fail-closed error: {error}"
    );
}

#[test]
fn open_replaces_the_migration_backup_with_a_checkpoint_above_its_floor() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    let seq = 76_031;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    dev.write_at(&GlobalSuperblock::new(2).encode(), 0).unwrap();
    let empty = ShardCheckpoint {
        head_offset: 0,
        tail_offset: 0,
        max_seq: seq,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };
    dev.write_at(
        &LayoutMigrationMarker::new(2, seq).encode_checkpoint(),
        COMMIT_LOG_SUPERBLOCK_SIZE,
    )
    .unwrap();
    dev.write_at(
        &empty.encode(),
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE,
    )
    .unwrap();
    dev.sync().unwrap();
    drop(dev);

    let reopened = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    assert_eq!(reopened.next_sequence(), seq + 1 + LOST_SEQ_ROOM);
    drop(reopened);

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    assert_eq!(
        WriteBufferPool::read_layout_migration_backup(&dev).unwrap(),
        None
    );
    let checkpoint = WriteBufferPool::read_shard_checkpoint(&dev, 0).unwrap().unwrap();
    let last_seq = seq + LOST_SEQ_ROOM;
    assert_eq!(checkpoint.linked.seq, last_seq + 1);
    assert_ne!(checkpoint.linked.key, 0);
    let linked = checkpoint.linked;
    assert_eq!(checkpoint, ShardCheckpoint { max_seq: last_seq, head_seq: last_seq, linked, ..empty });
}

#[test]
fn data_page_that_looks_like_migration_marker_is_never_control_metadata() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    let seq = 88_117;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    dev.write_at(&GlobalSuperblock::new(2).encode(), 0).unwrap();
    WriteBufferPool::init_checkpoint_blocks(&dev, 2, seq).unwrap();
    let forged = LayoutMigrationMarker::new(1, seq + 500).encode_checkpoint();
    let data_offset = WriteBufferPool::v3_data_area_start(2) + SHARD_CHECKPOINT_SIZE;
    dev.write_at(&forged, data_offset).unwrap();
    dev.sync().unwrap();
    drop(dev);

    let reopened = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), size).unwrap(),
        Duration::from_millis(1),
        2,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
    )
    .unwrap();
    assert_eq!(reopened.shard_count(), 2);
    assert_eq!(reopened.next_sequence(), seq + 1 + LOST_SEQ_ROOM);
    drop(reopened);

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let mut preserved = [0u8; SHARD_CHECKPOINT_SIZE as usize];
    dev.read_at(&mut preserved, data_offset).unwrap();
    assert_eq!(
        preserved, forged,
        "startup rewrote a user-controlled data page"
    );
}

#[test]
fn clean_packed_checkpoint_migration_preserves_seq_floor() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(1),
        4,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    let seq = pool
        .append("vol", Lba(19), 1, &[0xC4; BLOCK_SIZE as usize], 1)
        .unwrap();
    pool.mark_applied(seq, Lba(19), 1).unwrap();
    pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);
    pool.persist_checkpoints().unwrap();
    drop(pool);

    let migrated = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(1),
        8,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    assert_eq!(migrated.shard_count(), 8);
    assert_eq!(migrated.pending_count(), 0);
    assert!(migrated.physical_is_empty());
    assert_eq!(migrated.next_sequence(), seq + 1 + LOST_SEQ_ROOM);
}

#[test]
fn dirty_packed_checkpoint_migration_still_refuses_reinitialization() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(1),
        4,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    let seq = pool
        .append("vol", Lba(23), 1, &[0xD4; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert_eq!(pool.pending_count(), 1);
    drop(pool);

    let result = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(1),
        8,
        256,
        Duration::from_secs(1),
        8 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    );
    let error = match result {
        Ok(_) => panic!("dirty packed checkpoint layout unexpectedly reinitialized"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("unflushed entries exist"),
        "unexpected packed migration error after seq {seq}: {error}"
    );
}

#[test]
fn global_sync_records_watermark_to_dispatcher_latency() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        backend,
        Duration::from_millis(10),
        2,
        1,
        Duration::from_millis(1),
        16 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());

    let ticket = pool
        .append_deferred("vol", Lba(0), 1, &[0x5a; BLOCK_SIZE as usize], 1)
        .unwrap();
    let (wake_tx, wake_rx) = bounded(1);
    if !ticket.arm_wakeup(&wake_tx).unwrap() {
        wake_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    }
    assert!(ticket
        .completion_dispatch_delay_ns(Instant::now())
        .is_some());
    ticket.finish_dispatched().unwrap();

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .buffer_lv2_watermark_dispatch_latency_buckets
            .iter()
            .sum::<u64>(),
        1
    );
}

fn create_pool(size: u64, group_commit_wait: Duration) -> (WriteBufferPool, NamedTempFile) {
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    (
        WriteBufferPool::open_with_group_commit_wait(dev, group_commit_wait).unwrap(),
        tmp,
    )
}

#[derive(Debug, Clone, Copy)]
enum ReorderConsumerPath {
    Serial,
    Global,
    UringPipeline,
}

fn open_reorder_test_pool(
    path: ReorderConsumerPath,
    device_path: &std::path::Path,
    size: u64,
) -> OnyxResult<WriteBufferPool> {
    let backend: Arc<dyn BlockBackend> = match path {
        ReorderConsumerPath::Global => Arc::new(NoUringCountingBackend::open(device_path, size, 0)),
        ReorderConsumerPath::Serial | ReorderConsumerPath::UringPipeline => {
            Arc::new(RawDevice::open_or_create(device_path, size).unwrap())
        }
    };
    let shard_count = match path {
        ReorderConsumerPath::Global => 4,
        ReorderConsumerPath::Serial | ReorderConsumerPath::UringPipeline => 1,
    };
    let uring_sq_entries = match path {
        ReorderConsumerPath::UringPipeline => Some(64),
        ReorderConsumerPath::Serial | ReorderConsumerPath::Global => None,
    };
    let mut limits = BufferRuntimeLimits::default().with_stage_reorder(true);
    limits.staging_channel_capacity = 2;
    // Force the restored prefix to cross consumer batches. This catches an
    // implementation that sorts only one channel drain instead of retaining
    // per-shard reorder state between drains.
    limits.sync_batch_max_entries = 1;

    WriteBufferPool::open_with_options_full_and_limits(
        backend,
        Duration::from_millis(1),
        shard_count,
        1,
        Duration::from_secs(1),
        0,
        uring_sq_entries,
        limits,
    )
}

fn distinct_lbas_on_first_shard(pool: &WriteBufferPool, count: usize) -> Vec<Lba> {
    use std::hash::{Hash, Hasher};

    let mut volume_hasher = std::collections::hash_map::DefaultHasher::new();
    "stage-reorder".hash(&mut volume_hasher);
    let volume_hash = volume_hasher.finish();
    let mut lbas = Vec::with_capacity(count);
    let mut stripes = std::collections::HashSet::new();
    for raw_lba in 0..100_000u64 {
        let lba = Lba(raw_lba);
        if raw_lba % pool.shards.len() as u64 != 0 {
            continue;
        }
        let mut mixed = volume_hash ^ raw_lba.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        let stripe = (mixed as usize) & (APPEND_ORDER_STRIPES - 1);
        if stripes.insert(stripe) {
            lbas.push(lba);
            if lbas.len() == count {
                return lbas;
            }
        }
    }
    panic!("could not find {count} distinct append-order stripes on shard 0");
}

fn run_stage_reorder_inversion(path: ReorderConsumerPath) {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool = match open_reorder_test_pool(path, tmp.path(), size) {
        Ok(pool) => Arc::new(pool),
        Err(error)
            if matches!(path, ReorderConsumerPath::UringPipeline)
                && error.to_string().contains("io_uring setup failed")
                && (error.to_string().contains("Operation not permitted")
                    || error.to_string().contains("Permission denied")
                    || error.to_string().contains("Function not implemented")) =>
        {
            eprintln!("skipping io_uring reorder test: {error}");
            return;
        }
        Err(error) => panic!("failed to open {path:?} reorder test pool: {error}"),
    };
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    let lbas = distinct_lbas_on_first_shard(&pool, 2);
    let low_lba = lbas[0];
    let high_lba = lbas[1];

    let (_paused_order, hit_rx, release_tx) = pool.shards[0].shard.pause_next_stage_for_test();
    let low_pool = pool.clone();
    let low = std::thread::spawn(move || -> OnyxResult<u64> {
        low_pool
            .append_deferred("stage-reorder", low_lba, 1, &[0x11; BLOCK_SIZE as usize], 1)?
            .wait()
    });
    hit_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("low stage order did not reach the pause hook");

    // The later producer must complete publication while the predecessor is
    // paused. Under AppendStageTurn this receive times out; under consumer-side
    // reorder it returns a still-pending ticket.
    let (ticket_tx, ticket_rx) = bounded(1);
    let high_pool = pool.clone();
    let high_producer = std::thread::spawn(move || {
        let result = high_pool.append_deferred(
            "stage-reorder",
            high_lba,
            1,
            &[0x22; BLOCK_SIZE as usize],
            1,
        );
        ticket_tx.send(result).unwrap();
    });
    let high_ticket = ticket_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("later producer remained serialized behind the low stage order")
        .unwrap();
    high_producer.join().unwrap();
    let high_seq = high_ticket.seq();

    let deadline = Instant::now() + Duration::from_secs(2);
    while metrics.buffer_stage_reorder_current.load(Ordering::Acquire) == 0 {
        assert!(
            Instant::now() < deadline,
            "{path:?} consumer never buffered the future stage order"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(high_ticket.poll_durability().unwrap(), false);
    assert!(matches!(
        pool.recv_ready_timeout(Duration::from_millis(50)),
        Err(RecvTimeoutError::Timeout)
    ));
    assert!(
        pool.shards[0]
            .shard
            .lv2_durability
            .synced_seq
            .load(Ordering::Acquire)
            < high_seq,
        "{path:?} advanced durability across a missing stage order"
    );

    release_tx.send(()).unwrap();
    let low_seq = low.join().unwrap().unwrap();
    assert_eq!(high_ticket.wait().unwrap(), high_seq);
    assert!(low_seq < high_seq);
    assert_eq!(
        metrics.buffer_stage_reorder_current.load(Ordering::Acquire),
        0
    );

    drop(pool);
    let reopened = open_reorder_test_pool(path, tmp.path(), size).unwrap();
    assert_eq!(reopened.pending_count(), 2);
    assert_eq!(
        reopened
            .lookup("stage-reorder", low_lba)
            .unwrap()
            .unwrap()
            .payload
            .unwrap()[0],
        0x11
    );
    assert_eq!(
        reopened
            .lookup("stage-reorder", high_lba)
            .unwrap()
            .unwrap()
            .payload
            .unwrap()[0],
        0x22
    );
}

#[test]
fn serial_consumer_reorders_a_forced_producer_inversion() {
    run_stage_reorder_inversion(ReorderConsumerPath::Serial);
}

#[test]
fn global_consumer_reorders_a_forced_producer_inversion() {
    run_stage_reorder_inversion(ReorderConsumerPath::Global);
}

#[test]
fn uring_pipeline_consumer_reorders_a_forced_producer_inversion() {
    run_stage_reorder_inversion(ReorderConsumerPath::UringPipeline);
}

#[test]
fn stage_gap_poison_fails_successor_and_shutdown_reopens_at_durable_prefix() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let pool =
        Arc::new(open_reorder_test_pool(ReorderConsumerPath::Serial, tmp.path(), size).unwrap());
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    let lbas = distinct_lbas_on_first_shard(&pool, 2);
    let failed_lba = lbas[0];
    let successor_lba = lbas[1];

    let durable_seq = pool
        .append(
            "stage-reorder",
            failed_lba,
            1,
            &[0x31; BLOCK_SIZE as usize],
            1,
        )
        .unwrap();
    while pool.try_recv_ready().is_ok() {}

    let (_paused_order, hit_rx, release_tx) = pool.shards[0].shard.pause_next_stage_for_test();
    let failed_pool = pool.clone();
    let failed = std::thread::spawn(move || {
        failed_pool.append_deferred(
            "stage-reorder",
            failed_lba,
            1,
            &[0x41; BLOCK_SIZE as usize],
            1,
        )
    });
    hit_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("failed predecessor did not reach the pause hook");

    let (ticket_tx, ticket_rx) = bounded(1);
    let successor_pool = pool.clone();
    let successor_producer = std::thread::spawn(move || {
        ticket_tx
            .send(successor_pool.append_deferred(
                "stage-reorder",
                successor_lba,
                1,
                &[0x51; BLOCK_SIZE as usize],
                1,
            ))
            .unwrap();
    });
    let successor_ticket = ticket_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("successor did not stage ahead of the paused predecessor")
        .unwrap();
    successor_producer.join().unwrap();
    assert_eq!(successor_ticket.poll_durability().unwrap(), false);

    let deadline = Instant::now() + Duration::from_secs(2);
    while metrics.buffer_stage_reorder_current.load(Ordering::Acquire) == 0 {
        assert!(Instant::now() < deadline, "successor never entered reorder");
        std::thread::sleep(Duration::from_millis(1));
    }

    let (wait_started_tx, wait_started_rx) = bounded(1);
    let successor_wait = std::thread::spawn(move || {
        wait_started_tx.send(()).unwrap();
        successor_ticket.wait()
    });
    wait_started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(20));

    pool.shards[0].shard.fail_next_staging_send_for_test();
    release_tx.send(()).unwrap();
    assert!(matches!(
        failed.join().unwrap(),
        Err(OnyxError::MetaFenced(_))
    ));
    assert!(matches!(
        successor_wait.join().unwrap(),
        Err(OnyxError::MetaFenced(_))
    ));
    assert_eq!(
        pool.shards[0]
            .shard
            .lv2_durability
            .synced_seq
            .load(Ordering::Acquire),
        durable_seq,
        "stage fault must freeze the watermark at the durable prefix"
    );
    assert!(pool.is_meta_fenced());
    assert!(matches!(
        pool.append(
            "stage-reorder",
            Lba(99_999),
            1,
            &[0x61; BLOCK_SIZE as usize],
            1,
        ),
        Err(OnyxError::MetaFenced(_))
    ));

    let (dropped_tx, dropped_rx) = bounded(1);
    let dropper = std::thread::spawn(move || {
        drop(pool);
        dropped_tx.send(()).unwrap();
    });
    dropped_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("stage-gap shutdown did not terminate its sync consumer");
    dropper.join().unwrap();

    let reopened = open_reorder_test_pool(ReorderConsumerPath::Serial, tmp.path(), size).unwrap();
    assert_eq!(
        reopened
            .lookup("stage-reorder", failed_lba)
            .unwrap()
            .unwrap()
            .payload
            .unwrap()[0],
        0x31
    );
    assert!(reopened
        .lookup("stage-reorder", successor_lba)
        .unwrap()
        .is_none());
    assert_eq!(reopened.pending_count(), 1);
}

#[test]
fn dropped_deferred_ticket_is_published_by_sync() {
    let (pool, _tmp) = create_pool(16 * 1024 * 1024, Duration::from_millis(5));
    let ticket = pool
        .append_deferred("test-vol", Lba(9), 1, &[0x5a; BLOCK_SIZE as usize], 0)
        .unwrap();
    let seq = ticket.seq();
    drop(ticket);

    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    assert_eq!(
        pool.lookup("test-vol", Lba(9))
            .unwrap()
            .unwrap()
            .payload
            .unwrap()[0],
        0x5a
    );
}

#[test]
fn relocation_source_is_live_only_and_cleared_on_recovery() {
    let size = 16 * 1024 * 1024;
    let (pool, tmp) = create_pool(size, Duration::from_millis(1));
    let source = crate::space::extent::Extent::new(crate::types::Pba(900), 2);
    let ticket = pool
        .append_relocation_deferred_checked(
            "test-vol",
            Lba(40),
            2,
            &[0xC3; 2 * BLOCK_SIZE as usize],
            5,
            source,
            || Ok(true),
        )
        .unwrap()
        .unwrap();
    let seq = ticket.wait().unwrap();

    assert_eq!(
        pool.pending_entry_arc(seq).unwrap().relocation_source,
        Some(source)
    );
    drop(pool);

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let reopened =
        WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(1)).unwrap();
    let recovered = reopened.pending_entry_arc(seq).unwrap();
    assert_eq!(recovered.relocation_source, None);
    assert_eq!(recovered.start_lba, Lba(40));
    assert_eq!(recovered.lba_count, 2);
}

#[test]
fn foreground_append_cannot_be_overtaken_after_relocation_validation() {
    let (pool, _tmp) = create_pool(32 * 1024 * 1024, Duration::from_millis(1));
    let pool = Arc::new(pool);
    let source = crate::space::extent::Extent::single(crate::types::Pba(900));
    let (validated_tx, validated_rx) = bounded(1);
    let (release_tx, release_rx) = bounded(1);

    let gc_pool = pool.clone();
    let gc = std::thread::spawn(move || {
        let ticket = gc_pool
            .append_relocation_deferred_checked(
                "test-vol",
                Lba(77),
                1,
                &[0x11; BLOCK_SIZE as usize],
                5,
                source,
                || {
                    validated_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(true)
                },
            )
            .unwrap()
            .unwrap();
        ticket.wait()
    });

    validated_rx.recv().unwrap();
    let foreground_pool = pool.clone();
    let (foreground_started_tx, foreground_started_rx) = bounded(1);
    let foreground = std::thread::spawn(move || {
        foreground_started_tx.send(()).unwrap();
        foreground_pool
            .append("test-vol", Lba(77), 1, &[0xEE; BLOCK_SIZE as usize], 5)
            .unwrap()
    });
    foreground_started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert!(
        !foreground.is_finished(),
        "foreground must queue behind relocation's validate+append critical section"
    );

    release_tx.send(()).unwrap();
    let gc_seq = gc.join().unwrap().unwrap();
    let foreground_seq = foreground.join().unwrap();
    assert!(foreground_seq > gc_seq);
    let latest = pool.lookup("test-vol", Lba(77)).unwrap().unwrap();
    assert_eq!(latest.seq, foreground_seq);
    assert_eq!(latest.payload.unwrap()[0], 0xEE);
}

#[test]
fn concurrent_foreground_writes_to_one_lba_leave_highest_seq_visible() {
    let (pool, _tmp) = create_pool(32 * 1024 * 1024, Duration::from_millis(1));
    let pool = Arc::new(pool);
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    let start = Arc::new(std::sync::Barrier::new(17));
    let mut writers = Vec::new();
    for byte in 1u8..=16 {
        let pool = pool.clone();
        let start = start.clone();
        writers.push(std::thread::spawn(move || {
            start.wait();
            let seq = pool
                .append("test-vol", Lba(91), 1, &[byte; BLOCK_SIZE as usize], 5)
                .unwrap();
            (seq, byte)
        }));
    }
    start.wait();
    let outcomes: Vec<(u64, u8)> = writers
        .into_iter()
        .map(|writer| writer.join().unwrap())
        .collect();
    let &(latest_seq, latest_byte) = outcomes.iter().max_by_key(|(seq, _)| seq).unwrap();

    let latest = pool.lookup("test-vol", Lba(91)).unwrap().unwrap();
    assert_eq!(latest.seq, latest_seq);
    assert_eq!(latest.payload.unwrap()[0], latest_byte);
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .buffer_append_order_wait_latency_buckets
            .iter()
            .sum::<u64>(),
        16
    );
    assert_eq!(
        snapshot
            .buffer_append_order_hold_latency_buckets
            .iter()
            .sum::<u64>(),
        16
    );
}

#[test]
fn failed_stage_turn_advances_waiting_successor() {
    let turn = Arc::new(AppendStageTurn::default());
    let (waiting_tx, waiting_rx) = bounded(1);
    let (ran_tx, ran_rx) = bounded(1);
    let later_turn = turn.clone();
    let later = std::thread::spawn(move || {
        waiting_tx.send(()).unwrap();
        later_turn.run(1, || ran_tx.send("second"))
    });

    waiting_rx.recv().unwrap();
    assert!(matches!(
        ran_rx.recv_timeout(Duration::from_millis(20)),
        Err(crossbeam_channel::RecvTimeoutError::Timeout)
    ));
    let first: Result<(), &str> = turn.run(0, || Err("staging channel closed"));
    assert_eq!(first, Err("staging channel closed"));
    assert_eq!(
        ran_rx.recv_timeout(Duration::from_secs(1)).unwrap(),
        "second"
    );
    later.join().unwrap().unwrap();
}

#[test]
fn staging_failure_restores_previous_mapping_fences_and_reopens() {
    let size = 16 * 1024 * 1024;
    let (pool, tmp) = create_pool(size, Duration::from_millis(1));
    let lba = Lba(93);
    let old_seq = pool
        .append("test-vol", lba, 1, &[0x3c; BLOCK_SIZE as usize], 7)
        .unwrap();
    pool.shards[0].shard.fail_next_staging_send_for_test();

    let error = pool
        .append("test-vol", lba, 1, &[0xa7; BLOCK_SIZE as usize], 7)
        .unwrap_err();
    assert!(matches!(error, OnyxError::MetaFenced(_)));
    assert!(pool.is_meta_fenced());
    let visible = pool.lookup("test-vol", lba).unwrap().unwrap();
    assert_eq!(visible.seq, old_seq);
    assert_eq!(visible.payload.unwrap()[0], 0x3c);
    assert!(matches!(
        pool.append("test-vol", Lba(94), 1, &[0x55; BLOCK_SIZE as usize], 7,),
        Err(OnyxError::MetaFenced(_))
    ));

    drop(pool);
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let reopened =
        WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(1)).unwrap();
    let recovered = reopened.lookup("test-vol", lba).unwrap().unwrap();
    assert_eq!(recovered.seq, old_seq);
    assert_eq!(recovered.payload.unwrap()[0], 0x3c);
}

#[test]
fn foreground_lease_spans_split_tickets_and_gc_stays_untracked() {
    let (pool, _tmp) = create_pool(16 * 1024 * 1024, Duration::from_millis(1));
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(Arc::clone(&metrics));

    let lease = metrics.begin_foreground_io();
    let mut first = pool
        .append_deferred("test-vol", Lba(100), 1, &[0x11; BLOCK_SIZE as usize], 7)
        .unwrap();
    first.attach_foreground_io_lease(Arc::clone(&lease));
    let mut second = pool
        .append_deferred("test-vol", Lba(101), 1, &[0x22; BLOCK_SIZE as usize], 7)
        .unwrap();
    second.attach_foreground_io_lease(Arc::clone(&lease));
    drop(lease);

    assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 1);
    first.wait().unwrap();
    assert_eq!(
        metrics.foreground_io_outstanding.load(Ordering::Relaxed),
        1,
        "one logical request remains outstanding until its final split ticket"
    );
    second.wait().unwrap();
    assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 0);

    let foreground_samples = metrics
        .buffer_append_wait_durable_foreground_fine_snapshot()
        .into_iter()
        .sum::<u64>();
    assert_eq!(foreground_samples, 2);

    // GC and other internal users append directly to the pool and never attach
    // a foreground lease. They stay in aggregate durability telemetry only.
    pool.append_deferred("test-vol", Lba(102), 1, &[0x33; BLOCK_SIZE as usize], 7)
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(metrics.foreground_io_outstanding.load(Ordering::Relaxed), 0);
    assert_eq!(
        metrics
            .buffer_append_wait_durable_foreground_fine_snapshot()
            .into_iter()
            .sum::<u64>(),
        foreground_samples
    );
    assert_eq!(
        metrics
            .buffer_append_wait_durable_fine_snapshot()
            .into_iter()
            .sum::<u64>(),
        3
    );
}

#[test]
fn foreground_lease_releases_when_a_later_split_append_fails() {
    let (pool, _tmp) = create_pool(16 * 1024 * 1024, Duration::from_millis(1));
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(Arc::clone(&metrics));

    let submit_like_zone_manager = || -> OnyxResult<Vec<BufferAppendTicket>> {
        let lease = metrics.begin_foreground_io();
        let mut tickets = Vec::new();
        let mut first =
            pool.append_deferred("test-vol", Lba(103), 1, &[0x44; BLOCK_SIZE as usize], 7)?;
        first.attach_foreground_io_lease(Arc::clone(&lease));
        tickets.push(first);

        pool.shards[0].shard.fail_next_staging_send_for_test();
        let mut second =
            pool.append_deferred("test-vol", Lba(104), 1, &[0x55; BLOCK_SIZE as usize], 7)?;
        second.attach_foreground_io_lease(lease);
        tickets.push(second);
        Ok(tickets)
    };

    assert!(matches!(
        submit_like_zone_manager(),
        Err(OnyxError::MetaFenced(_))
    ));
    assert_eq!(
        metrics.foreground_io_outstanding.load(Ordering::Relaxed),
        0,
        "the local lease and earlier split tickets must unwind on a later append failure"
    );
}

#[test]
fn stale_relocation_validation_consumes_no_seq_or_ring_entry() {
    let (pool, _tmp) = create_pool(16 * 1024 * 1024, Duration::from_millis(1));
    let source = crate::space::extent::Extent::single(crate::types::Pba(901));
    let first_seq = pool
        .append("test-vol", Lba(88), 1, &[0xAB; BLOCK_SIZE as usize], 5)
        .unwrap();

    let relocation = pool
        .append_relocation_deferred_checked(
            "test-vol",
            Lba(88),
            1,
            &[0x11; BLOCK_SIZE as usize],
            5,
            source,
            || Ok(pool.lookup("test-vol", Lba(88))?.is_none()),
        )
        .unwrap();
    assert!(relocation.is_none());

    let second_seq = pool
        .append("test-vol", Lba(89), 1, &[0xCD; BLOCK_SIZE as usize], 5)
        .unwrap();
    assert_eq!(second_seq, first_seq + 1, "rejected relocation used a seq");
    assert_eq!(pool.pending_count(), 2);
}

#[test]
fn uring_sync_batch_chunks_over_sq_depth() {
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let data_start = COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE;
    let size = data_start + 128 * slot;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        dev,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        None,
    )
    .unwrap();
    let shard = &pool.shards[0].shard;
    let shard_device =
        slice_backend(pool.root_device.clone(), data_start, size - data_start).unwrap();
    let ring = Arc::new(IoUringSession::new(4).unwrap());
    let metrics = Arc::new(OnceLock::new());

    let mut entries = Vec::new();
    for i in 0..10u64 {
        let payload: Payload = vec![0x80u8 + i as u8; BLOCK_SIZE as usize].into();
        let payload_crc = crc32fast::hash(payload.as_ref());
        let encoded = BufferEntry::encode(
            i + 1,
            "test-vol",
            Lba(i),
            1,
            payload_crc,
            false,
            7,
            payload.as_ref(),
        )
        .unwrap();
        let disk_len = encoded.len() as u32;
        let pending = Arc::new(PendingEntry {
            seq: i + 1,
            vol_id: "test-vol".to_string(),
            start_lba: Lba(i),
            lba_count: 1,
            payload_crc32: payload_crc,
            vol_created_at: 7,
            relocation_source: None,
            payload: Some(payload.clone()),
            disk_offset: i * (disk_len as u64 + slot),
            disk_len,
            enqueued_at: Instant::now(),
            durability_advanced_at_ns: AtomicU64::new(0),
            superseded_ranges: Vec::new(),
        });
        entries.push(StagedEntry {
            pending,
            payload,
            stored: None,
            previous: 0,
            staged_at: Instant::now(),
        });
    }

    WriteBufferPool::write_batch_and_sync_uring(
        shard_device.as_ref(),
        shard,
        &ring,
        &shard.io_lock,
        &entries,
        10,
        &metrics,
    )
    .unwrap();

    for entry in &entries {
        let mut buf = vec![0u8; entry.pending.disk_len as usize];
        shard_device
            .read_at(&mut buf, entry.pending.disk_offset)
            .unwrap();
        let decoded = BufferEntry::from_bytes(&buf).unwrap();
        assert_eq!(decoded.seq, entry.pending.seq);
        assert_eq!(decoded.payload.as_ref(), entry.payload.as_ref());
    }
}

#[test]
fn uring_pipeline_concurrent_appends_durable_and_visible() {
    // Open a uring-backed pool (default lv2_sync_pipeline_depth = 2 via
    // BufferRuntimeLimits::default), drive concurrent appends so multiple fsync
    // chains are in flight, and assert: every ack'd append is read-after-write
    // visible, the watermark advanced for all of them (append blocks until
    // durable), and the pipelined on-disk format replays on reopen.
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let data_start = COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE;
    let size = data_start + 4096 * slot;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full(
            dev,
            Duration::from_millis(1),
            1,   // shards
            256, // zone size blocks
            Duration::ZERO,
            0,
            Some(64), // uring_sq_entries → pipelined sync path active
        )
        .unwrap(),
    );

    let threads = 4usize;
    let per = 16u64;
    let mut handles = Vec::new();
    for t in 0..threads {
        let pool = pool.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..per {
                let lba = Lba(t as u64 * 1000 + i);
                let byte = (t as u8).wrapping_add(i as u8).wrapping_add(1);
                let data = vec![byte; BLOCK_SIZE as usize];
                let seq = pool.append("vol", lba, 1, &data, 0).unwrap();
                assert!(seq >= 1);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let total = threads as u64 * per;
    assert_eq!(
        pool.pending_count(),
        total,
        "all appends still pending (no flusher)"
    );
    for t in 0..threads {
        for i in 0..per {
            let lba = Lba(t as u64 * 1000 + i);
            let byte = (t as u8).wrapping_add(i as u8).wrapping_add(1);
            let found = pool.lookup("vol", lba).unwrap().unwrap();
            assert_eq!(
                &**found.payload.as_ref().unwrap(),
                &vec![byte; BLOCK_SIZE as usize][..],
                "read-after-write mismatch at t={t} i={i}"
            );
        }
    }
    drop(pool);

    // Reopen: pipelined writes use the identical on-disk entry format, so every
    // durable entry replays.
    let dev2 = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool2 = WriteBufferPool::open_with_options_full(
        dev2,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        Some(64),
    )
    .unwrap();
    assert_eq!(
        pool2.recover().unwrap().len() as u64,
        total,
        "all durable entries replay on reopen"
    );
}

#[test]
fn uring_sync_fast_path_single_linked_chain() {
    // Contiguous disk offsets coalesce into ONE span, and the ring is large
    // enough that data-write + fsync (+ checkpoint) fit in a single submit —
    // exercising the IO_LINK fast path in `write_batch_and_sync_uring`.
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let data_start = COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE;
    let size = data_start + 128 * slot;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        dev,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        None,
    )
    .unwrap();
    let shard = &pool.shards[0].shard;
    let shard_device =
        slice_backend(pool.root_device.clone(), data_start, size - data_start).unwrap();
    // Big ring → fast path (single linked submit), unlike the sq=4 chunk test.
    let ring = Arc::new(IoUringSession::new(64).unwrap());
    let metrics = Arc::new(OnceLock::new());

    // Build entries at CONTIGUOUS disk offsets so they coalesce to one span.
    let mut entries = Vec::new();
    let mut next_off = 0u64;
    for i in 0..8u64 {
        let payload: Payload = vec![0x40u8 + i as u8; BLOCK_SIZE as usize].into();
        let payload_crc = crc32fast::hash(payload.as_ref());
        let encoded = BufferEntry::encode(
            i + 1,
            "fast-vol",
            Lba(i),
            1,
            payload_crc,
            false,
            9,
            payload.as_ref(),
        )
        .unwrap();
        let disk_len = encoded.len() as u32;
        let pending = Arc::new(PendingEntry {
            seq: i + 1,
            vol_id: "fast-vol".to_string(),
            start_lba: Lba(i),
            lba_count: 1,
            payload_crc32: payload_crc,
            vol_created_at: 9,
            relocation_source: None,
            payload: Some(payload.clone()),
            disk_offset: next_off,
            disk_len,
            enqueued_at: Instant::now(),
            durability_advanced_at_ns: AtomicU64::new(0),
            superseded_ranges: Vec::new(),
        });
        next_off += disk_len as u64;
        entries.push(StagedEntry {
            pending,
            payload,
            stored: None,
            previous: 0,
            staged_at: Instant::now(),
        });
    }

    WriteBufferPool::write_batch_and_sync_uring(
        shard_device.as_ref(),
        shard,
        &ring,
        &shard.io_lock,
        &entries,
        8,
        &metrics,
    )
    .unwrap();

    for entry in &entries {
        let mut buf = vec![0u8; entry.pending.disk_len as usize];
        shard_device
            .read_at(&mut buf, entry.pending.disk_offset)
            .unwrap();
        let decoded = BufferEntry::from_bytes(&buf).unwrap();
        assert_eq!(decoded.seq, entry.pending.seq);
        assert_eq!(decoded.payload.as_ref(), entry.payload.as_ref());
    }
}

#[test]
fn meta_fence_rejects_new_appends_but_not_reads() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));

    // A write before the fence trips succeeds and is visible.
    let seq = pool
        .append("test-vol", Lba(3), 1, &vec![0x11; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    assert!(pool.lookup("test-vol", Lba(3)).unwrap().is_some());
    assert!(!pool.is_meta_fenced());

    // Trip the fence (as the durability thread would on fatal checkpoint loss).
    pool.fence_meta("meta device capacity exhausted: need 10 pages, capacity 8");
    assert!(pool.is_meta_fenced());
    assert_eq!(
        pool.meta_fence_reason(),
        Some("meta device capacity exhausted: need 10 pages, capacity 8")
    );

    // New appends fail fast with MetaFenced instead of silently acking.
    let err = pool
        .append("test-vol", Lba(4), 1, &vec![0x22; BLOCK_SIZE as usize], 0)
        .unwrap_err();
    assert!(
        matches!(err, OnyxError::MetaFenced(_)),
        "expected MetaFenced, got {err:?}"
    );

    // Reads are never fenced — the earlier entry is still visible.
    assert!(pool.lookup("test-vol", Lba(3)).unwrap().is_some());

    // Fencing is idempotent: a second reason does not overwrite the first.
    pool.fence_meta("some later reason");
    assert_eq!(
        pool.meta_fence_reason(),
        Some("meta device capacity exhausted: need 10 pages, capacity 8")
    );
}

#[test]
fn flushed_entry_cannot_be_reinstalled_by_stale_eviction_state() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq = pool
        .append("test-vol", Lba(7), 1, &vec![0xA5; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    let pending = shard.pending_entry_arc_hydrated(seq).unwrap();
    assert!(pending.payload.is_some());

    shard.mark_flushed(seq, Lba(7), 1).unwrap();
    assert_eq!(pool.payload_memory_bytes(), 0);

    let evicted = BufferShard::evicted_pending_entry(pending.as_ref());
    assert!(
        !shard.replace_pending_entry_if_current(&pending, evicted),
        "stale payload eviction state must not resurrect a flushed seq"
    );
    assert!(shard.pending_entry_arc(seq).is_none());
    assert!(pool.lookup("test-vol", Lba(7)).unwrap().is_none());
    assert_eq!(pool.payload_memory_bytes(), 0);
}

/// The per-LBA maps hold the pending entries only. Writing (and flushing) ever
/// new addresses must not make them grow, whichever way an entry ends.
#[test]
fn per_lba_maps_do_not_grow_with_the_addresses_written() {
    let (pool, _tmp) = create_pool(16 << 20, Duration::from_millis(1));
    let block = vec![0x11; 8 * BLOCK_SIZE as usize];
    for round in 0..64u64 {
        let lba = Lba(round * 1_000_000);
        let old = pool.append("test-vol", lba, 8, &block, 0).unwrap();
        // The second write takes over the last four blocks of the first.
        let new = pool
            .append("test-vol", Lba(lba.0 + 4), 8, &block, 0)
            .unwrap();
        let shard = &pool.shards[0].shard;
        match round % 3 {
            0 => {
                shard.mark_applied(new, Lba(lba.0 + 4), 8).unwrap();
                assert!(shard.is_latest_lba_seq("test-vol", lba, old, 0));
                // The older write stays stale where the newer one is done.
                assert!(!shard.is_latest_lba_seq("test-vol", Lba(lba.0 + 4), old, 0));
                assert!(!shard.is_entry_fully_superseded("test-vol", lba, 8, old, 0));
                assert!(shard.is_entry_fully_superseded("test-vol", Lba(lba.0 + 4), 4, old, 0));
                shard.mark_applied(old, lba, 8).unwrap();
            }
            1 => {
                shard.mark_flushed(old, lba, 8).unwrap();
                for i in 4..12 {
                    let at = Lba(lba.0 + i);
                    assert!(shard.is_latest_lba_seq("test-vol", at, new, 0));
                }
                shard.mark_flushed(new, Lba(lba.0 + 4), 8).unwrap();
            }
            _ => {
                assert!(shard.discard_pending_seq_durable(old).unwrap());
                assert!(shard.discard_pending_seq_durable(new).unwrap());
            }
        }
        let single = pool
            .append("test-vol", lba, 1, &block[..BLOCK_SIZE as usize], 0)
            .unwrap();
        shard.mark_applied(single, lba, 1).unwrap();
    }
    for shard in &pool.shards {
        assert_eq!(shard.shard.lba_index.len(), 0);
        assert_eq!(shard.shard.latest_lba_seq.len(), 0);
        assert_eq!(shard.shard.pending_lba_buckets.len(), 0);
        assert_eq!(shard.shard.pending_entries.len(), 0);
    }
}

/// Payloads that were dropped from memory come back from the ring in a few
/// batched reads: more than one round of them, with entries missing in between
/// and one slot that no longer holds its entry.
#[test]
fn payloads_are_read_back_in_rounds() {
    let (pool, _tmp) = create_pool(64 << 20, Duration::from_millis(1));
    let mut entries = Vec::new();
    for i in 0..60u64 {
        let lba_count = [1u32, 128, 7, 64, 128][i as usize % 5];
        let payload: Vec<u8> = (0..lba_count as usize * BLOCK_SIZE as usize)
            .map(|at| (at as u64 / 512 * 31 + i * 7) as u8)
            .collect();
        let lba = Lba(i * 1024);
        let seq = pool.append("test-vol", lba, lba_count, &payload, 0).unwrap();
        entries.push((seq, lba, lba_count, payload));
    }
    let total: usize = entries.iter().map(|entry| entry.3.len()).sum();
    assert!(total > HYDRATE_ROUND_MAX_BYTES, "needs more than one round");
    let shard_count = pool.shards.len();
    assert_eq!(shard_count, 1);
    let shard = &pool.shards[0].shard;
    let seqs: Vec<u64> = entries.iter().map(|entry| entry.0).collect();
    shard.evict_hydrated_payloads(&seqs);
    assert_eq!(pool.payload_memory_bytes(), 0);

    // Every ninth entry is done already.
    let mut wanted = Vec::new();
    for (i, entry) in entries.iter().enumerate() {
        if i % 9 == 4 {
            shard.mark_applied(entry.0, entry.1, entry.2).unwrap();
        } else {
            wanted.push(entry);
        }
    }
    let damaged = wanted[17];
    let slot = shard.pending_entry_arc(damaged.0).unwrap();
    shard
        .device
        .write_at(&vec![0xEE; BLOCK_SIZE as usize], slot.disk_offset)
        .unwrap();

    let arcs: Vec<_> = wanted
        .iter()
        .rev()
        .map(|entry| shard.pending_entry_arc(entry.0).unwrap())
        .collect();
    assert!(arcs.iter().all(|entry| entry.payload.is_none()));
    let (got, unreadable) = pool.hydrate_pending_entries_for_shard(0, arcs);
    assert_eq!(unreadable, [damaged.0]);
    assert_eq!(got.len(), wanted.len() - 1);
    let expected = wanted.iter().rev().filter(|entry| entry.0 != damaged.0);
    for (entry, expected) in got.iter().zip(expected) {
        assert_eq!(entry.seq, expected.0);
        assert!(entry.payload.as_deref() == Some(expected.3.as_slice()));
    }
    // The damaged one is not given up: LV3 has no newer data than it had.
    assert!(shard.pending_entry_arc(damaged.0).is_some());
    pool.lookup("test-vol", damaged.1).unwrap_err();
}

/// The first entry of the only shard, with its payload dropped from memory.
fn unreadable_test_pool(
    size: u64,
    backpressure_timeout: Duration,
) -> (WriteBufferPool, Arc<UnreadableRangeBackend>, NamedTempFile, std::ops::Range<u64>) {
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(size).unwrap();
    let device = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let backend = Arc::new(UnreadableRangeBackend::new(device));
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        backend.clone(),
        Duration::from_millis(1),
        1,
        256,
        backpressure_timeout,
        64 << 20,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    let block = vec![0xA7; 4 * BLOCK_SIZE as usize];
    let seq = pool.append("test-vol", Lba(8), 4, &block, 0).unwrap();
    let shard = &pool.shards[0].shard;
    shard.evict_hydrated_payloads(&[seq]);
    let entry = shard.pending_entry_arc(seq).unwrap();
    let start = WriteBufferPool::v3_data_area_start(1) + entry.disk_offset;
    (pool, backend, tmp, start..start + u64::from(entry.disk_len))
}

/// When LV2 cannot return an acknowledged write, its blocks are errors, never
/// "not in the buffer": that would bring back what LV3 has from before.
#[test]
fn an_unreadable_entry_is_an_error_and_stays_pending() {
    let (pool, backend, _tmp, slot) = unreadable_test_pool(16 << 20, Duration::MAX);
    let shard = &pool.shards[0].shard;
    let seq = shard.pending_entries_arc_snapshot()[0].seq;
    let unreadable = || pool.shard_snapshots()[0].unreadable_entries;
    let hydrate = || {
        let entry = shard.pending_entry_arc(seq).unwrap();
        let (got, failed) = pool.hydrate_pending_entries_for_shard(0, vec![entry]);
        (got.len(), failed)
    };

    backend.set_unreadable(slot);
    pool.lookup("test-vol", Lba(9)).unwrap_err();
    pool.lookup_primary("test-vol", Lba(9)).unwrap_err();
    pool.lookup_primary_range("test-vol", Lba(0), 16).unwrap_err();
    assert_eq!(hydrate(), (0, vec![seq]));
    assert_eq!((pool.pending_count(), unreadable()), (1, 1));
    // Blocks next to it are not affected.
    assert!(pool.lookup("test-vol", Lba(12)).unwrap().is_none());

    // The disk comes back.
    backend.set_unreadable(0..0);
    let read = pool.lookup("test-vol", Lba(9)).unwrap().unwrap();
    assert_eq!(read.payload.unwrap()[0], 0xA7);
    assert_eq!((hydrate(), unreadable()), ((1, vec![]), 0));
}

/// Overwriting an unreadable write, or deleting its volume, ends the matter.
#[test]
fn overwriting_or_deleting_gets_rid_of_an_unreadable_entry() {
    for overwrite in [true, false] {
        let (pool, backend, _tmp, slot) = unreadable_test_pool(16 << 20, Duration::MAX);
        backend.set_unreadable(slot);
        pool.lookup("test-vol", Lba(9)).unwrap_err();
        if overwrite {
            let block = vec![0xB8; 4 * BLOCK_SIZE as usize];
            pool.append("test-vol", Lba(8), 4, &block, 0).unwrap();
            let read = pool.lookup("test-vol", Lba(9)).unwrap().unwrap();
            assert_eq!(read.payload.unwrap()[0], 0xB8);
        } else {
            pool.purge_volume("test-vol").unwrap();
            assert!(pool.lookup("test-vol", Lba(9)).unwrap().is_none());
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while pool.pending_count() > u64::from(overwrite) {
            assert!(Instant::now() < deadline, "still pending");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.shard_snapshots()[0].unreadable_entries, 0);
    }
}

/// An unreadable entry at the end of a full ring keeps it full. Writers get an
/// error then; they would wait for ever otherwise.
#[test]
fn a_ring_that_is_full_behind_an_unreadable_entry_fails_appends() {
    let (pool, backend, _tmp, slot) = unreadable_test_pool(1 << 20, Duration::MAX);
    let pool = Arc::new(pool);
    backend.set_unreadable(slot);
    pool.lookup("test-vol", Lba(8)).unwrap_err();
    let (tx, rx) = bounded(1);
    let writer = std::thread::spawn({
        let pool = pool.clone();
        move || {
            let block = vec![1; 16 * BLOCK_SIZE as usize];
            let failed = (1..1000u64)
                .find_map(|i| pool.append("test-vol", Lba(i * 256), 16, &block, 0).err());
            tx.send(failed.map(|error| error.to_string())).unwrap();
        }
    });
    let error = rx.recv_timeout(Duration::from_secs(20)).expect("the writer hangs");
    writer.join().unwrap();
    let error = error.expect("the ring took 64 MiB");
    assert!(error.contains("unreadable"), "{error}");
}

/// The payload budget is shared by all shards, so it can be exceeded when a
/// shard has nothing but an entry that is still on its way to LV2. Without its
/// payload in memory nobody could read that one.
#[test]
fn a_payload_stays_in_memory_until_it_is_on_lv2() {
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(16 << 20).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), 16 << 20).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        1, // byte of payload budget
        None,
    )
    .unwrap();
    let shard = &pool.shards[0].shard;
    let block = vec![0x5D; BLOCK_SIZE as usize];
    let first = pool.append("test-vol", Lba(1), 1, &block, 0).unwrap();
    shard.evict_payload_cache_to_budget();
    let in_memory = |seq| shard.pending_entry_arc(seq).unwrap().payload.is_some();
    assert!(!in_memory(first));

    let (_, staged, release) = shard.pause_next_stage_for_test();
    std::thread::scope(|s| {
        let append = s.spawn(|| pool.append("test-vol", Lba(2), 1, &block, 0).unwrap());
        staged.recv_timeout(Duration::from_secs(5)).unwrap();
        shard.evict_payload_cache_to_budget();
        assert!(in_memory(first + 1));
        release.send(()).unwrap();
        assert_eq!(append.join().unwrap(), first + 1);
    });
    shard.evict_payload_cache_to_budget();
    assert!(!in_memory(first + 1));
}

/// What the flusher takes next stays in memory; what came last has to be read back.
#[test]
fn a_full_memory_keeps_the_oldest_payloads() {
    let block = BLOCK_SIZE as usize;
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(16 << 20).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        RawDevice::open_or_create(tmp.path(), 16 << 20).unwrap(),
        Duration::from_millis(1),
        1,
        256,
        Duration::from_secs(1),
        4 * block as u64,
        None,
    )
    .unwrap();
    let shard = &pool.shards[0].shard;
    let append = |lba: u64| pool.append("test-vol", Lba(lba), 1, &vec![lba as u8; block], 0).unwrap();
    let in_memory = |seqs: &[u64]| -> Vec<bool> {
        seqs.iter().map(|&seq| shard.pending_entry_arc(seq).unwrap().payload.is_some()).collect()
    };
    // An append cannot drop its own payload, which is not on LV2 yet, but the one before.
    let seqs: Vec<u64> = (0..8).map(append).collect();
    assert_eq!(in_memory(&seqs), [true, true, true, false, false, false, false, true]);

    // Room again: the next ones stay.
    pool.mark_flushed(seqs[0], Lba(0), 1).unwrap();
    pool.mark_flushed(seqs[1], Lba(1), 1).unwrap();
    let later: Vec<u64> = (8..12).map(append).collect();
    assert_eq!(in_memory(&seqs[2..]), [true, false, false, false, false, true]);
    assert_eq!(in_memory(&later), [true, false, false, true]);
    for lba in 2..12 {
        let read = pool.lookup("test-vol", Lba(lba)).unwrap().unwrap();
        assert!(read.payload.unwrap().iter().all(|&byte| byte == lba as u8), "lba {lba}");
    }
}

#[test]
fn hydrated_payload_is_not_reinstalled_after_flush_race() {
    // Under the ack-after-LV2-fdatasync design, append stores payload eagerly
    // into PendingEntry.payload, so the "hydrate then flush" race window the
    // pre-volatile design had no longer exists. This test pins the invariant
    // anyway: once mark_flushed retires a seq, no later
    // replace_pending_entry_if_current call can resurrect it (Arc::ptr_eq
    // guard ensures only the original Arc would match, and the original is
    // gone from pending_entries).
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq = pool
        .append("test-vol", Lba(11), 1, &vec![0x5C; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    let pending = shard.pending_entry_arc(seq).unwrap();
    assert!(
        pending.payload.is_some(),
        "appended entry should carry payload immediately"
    );
    shard.mark_flushed(seq, Lba(11), 1).unwrap();
    assert_eq!(pool.payload_memory_bytes(), 0);

    let replacement = {
        let mut clone = pending.as_ref().clone();
        clone.payload = Some(Payload::from(vec![0xFF; BLOCK_SIZE as usize]));
        Arc::new(clone)
    };
    assert!(
        !shard.replace_pending_entry_if_current(&pending, replacement),
        "post-flush replacement must not resurrect a flushed seq"
    );
    assert!(shard.pending_entry_arc(seq).is_none());
    assert_eq!(pool.payload_memory_bytes(), 0);
}

// Two legacy tests removed: `inflight_missing_volatile_payload_is_not_hydrated_from_disk`
// and `lookup_hydrates_from_disk_without_volatile_payload`. Both asserted
// behavior of the pre-ack-after-LV2 design (volatile cache + lifecycle.inflight
// gate). Under the current design, `pool.append()` blocks until the seq's
// payload is fdatasync'd on LV2, so neither the volatile cache nor the inflight
// set exists.

#[test]
fn lookup_primary_range_batches_contiguous_hydration() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 32 * 8192, Duration::from_millis(1));
    let metrics = Arc::new(EngineMetrics::default());

    let mut expected = Vec::new();
    for i in 0..8u64 {
        let payload = vec![0x30 + i as u8; BLOCK_SIZE as usize];
        expected.push(payload.clone());
        let seq = pool.append("test-vol", Lba(i), 1, &payload, 0).unwrap();
        assert_eq!(
            pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
            seq
        );
    }

    pool.attach_metrics(metrics.clone());
    let hits = pool.lookup_primary_range("test-vol", Lba(0), 8).unwrap();
    assert_eq!(hits.len(), 8);
    for (idx, hit) in hits.into_iter().enumerate() {
        let pending = hit.unwrap();
        assert_eq!(pending.start_lba, Lba(idx as u64));
        assert_eq!(pending.payload.as_deref(), Some(expected[idx].as_slice()));
    }

    assert_eq!(
        metrics
            .buffer_lookup_hydrate_ops
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "freshly-appended entries already have payload cached; no LV2 hydration needed"
    );
}

#[test]
fn flusher_hydration_uses_cached_payload_after_append() {
    // In the ack-after-LV2-fdatasync design, append populates
    // PendingEntry.payload eagerly, so flusher hydration never re-reads from
    // disk for a freshly-appended seq. (Crash-recovered entries hydrate
    // lazily; that path is covered elsewhere.)
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;
    let payload = vec![0x71; BLOCK_SIZE as usize];

    let seq = pool.append("test-vol", Lba(31), 1, &payload, 0).unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    let before = shard.pending_entry_arc(seq).unwrap();
    assert_eq!(
        before.payload.as_deref(),
        Some(payload.as_slice()),
        "appended entries carry payload from append time onward"
    );

    let hydrated = shard.pending_entry_arc_hydrated(seq).unwrap();
    assert_eq!(hydrated.payload.as_deref(), Some(payload.as_slice()));
}

#[test]
fn guided_recovery_treats_zero_used_checkpoint_as_empty_even_if_offsets_differ() {
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let capacity = 8 * slot;
    tmp.as_file().set_len(capacity).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), capacity).unwrap();
    let payload = vec![0x42; BLOCK_SIZE as usize];
    let encoded = BufferEntry::encode(
        42,
        "test-vol",
        Lba(7),
        1,
        crc32fast::hash(&payload),
        false,
        1,
        &payload,
    )
    .unwrap();
    dev.write_at(&encoded, 0).unwrap();
    dev.sync().unwrap();

    let lba_index = fast_dashmap(DASHMAP_SHARDS);
    let latest_lba_seq = fast_dashmap(DASHMAP_SHARDS);
    let pending_lba_buckets = fast_dashmap(DASHMAP_SHARDS);
    let pending_entries = fast_dashmap(DASHMAP_SHARDS);
    let pending_count = AtomicU64::new(0);
    let checkpoint = ShardCheckpoint {
        head_offset: 2 * slot,
        tail_offset: 0,
        max_seq: 42,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };

    let scan = BufferShard::rebuild_indices_guided(
        &dev,
        capacity,
        &checkpoint,
        &lba_index,
        &latest_lba_seq,
        &pending_lba_buckets,
        &pending_entries,
        &pending_count,
    )
    .unwrap();

    assert_eq!(scan.used_bytes, 0);
    assert_eq!(scan.head_offset, checkpoint.head_offset);
    assert_eq!(scan.tail_offset, checkpoint.head_offset);
    assert!(scan.log_order.is_empty());
    assert!(pending_entries.is_empty());
    assert!(lba_index.is_empty());
}

#[test]
fn guided_recovery_crosses_one_wrap_gap_from_previous_packed_generation() {
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let capacity = 7 * slot;
    tmp.as_file().set_len(capacity).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), capacity).unwrap();
    let payload = vec![0x7B; BLOCK_SIZE as usize];
    let encoded = BufferEntry::encode(
        4,
        "wrap-vol",
        Lba(9),
        1,
        crc32fast::hash(&payload),
        false,
        1,
        &payload,
    )
    .unwrap();
    dev.write_at(&encoded, 0).unwrap();
    dev.sync().unwrap();

    let lba_index = fast_dashmap(DASHMAP_SHARDS);
    let latest_lba_seq = fast_dashmap(DASHMAP_SHARDS);
    let pending_lba_buckets = fast_dashmap(DASHMAP_SHARDS);
    let pending_entries = fast_dashmap(DASHMAP_SHARDS);
    let pending_count = AtomicU64::new(0);
    let checkpoint = ShardCheckpoint {
        // The next 8 KiB entry did not fit in the final 4 KiB, so allocation
        // left [6*slot, capacity) as a gap and resumed at offset zero.
        head_offset: 6 * slot,
        tail_offset: 6 * slot,
        max_seq: 3,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };

    let scan = BufferShard::rebuild_indices_guided(
        &dev,
        capacity,
        &checkpoint,
        &lba_index,
        &latest_lba_seq,
        &pending_lba_buckets,
        &pending_entries,
        &pending_count,
    )
    .unwrap();
    assert!(pending_entries.contains_key(&4));
    assert_eq!(pending_count.load(Ordering::Relaxed), 1);
    assert_eq!(scan.tail_offset, 0);
    assert_eq!(scan.head_offset, encoded.len() as u64);
}

#[test]
fn empty_ring_checkpoint_normalizes_tail_to_head() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;
    let slot = BufferShard::slot_size();
    {
        let mut ring = shard.ring.lock();
        ring.used_bytes = 0;
        ring.head_offset = 3 * slot;
        ring.tail_offset = slot;
    }

    let checkpoint = shard.snapshot_checkpoint();

    assert_eq!(checkpoint.used_bytes, 0);
    assert_eq!(checkpoint.head_offset, 3 * slot);
    assert_eq!(checkpoint.tail_offset, checkpoint.head_offset);
}

#[test]
fn shard_snapshot_reports_head_remaining_lbas_and_age() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));

    let seq = pool
        .append(
            "test-vol",
            Lba(32),
            3,
            &vec![0xAB; 3 * BLOCK_SIZE as usize],
            0,
        )
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    thread::sleep(Duration::from_millis(2));

    let snap = &pool.shard_snapshots()[0];
    assert_eq!(snap.head_seq, Some(seq));
    assert_eq!(snap.head_block_reason, "unapplied");
    assert_eq!(snap.head_remaining_lbas, Some(3));
    assert!(snap.head_age_ms.is_some());
    assert!(snap.head_residency_ms.is_some());
    assert_eq!(snap.oldest_pending_seq, Some(seq));
    assert!(snap.oldest_pending_age_ms.is_some());

    pool.mark_flushed(seq, Lba(32), 1).unwrap();
    let snap = &pool.shard_snapshots()[0];
    assert_eq!(snap.head_seq, Some(seq));
    assert_eq!(snap.head_remaining_lbas, Some(2));
}

#[test]
fn shard_snapshot_distinguishes_manifest_wait_and_records_release() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let seq = pool
        .append("test-vol", Lba(32), 1, &vec![0xAB; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    pool.mark_applied(seq, Lba(32), 1).unwrap();
    let snap = &pool.shard_snapshots()[0];
    assert_eq!(snap.head_seq, Some(seq));
    assert_eq!(snap.head_block_reason, "awaiting_manifest");
    assert_eq!(snap.oldest_pending_seq, None);
    assert_eq!(snap.release_calls, 0);

    pool.durable_seq_handle().store(seq, Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);
    let snap = &pool.shard_snapshots()[0];
    assert_eq!(snap.head_seq, None);
    assert_eq!(snap.head_block_reason, "empty");
    assert_eq!(snap.release_calls, 1);
    assert_eq!(snap.released_entries, 1);
    assert!(snap.released_bytes > 0);
    assert_eq!(snap.last_release_cap, seq);
}

#[test]
fn release_observation_excludes_prior_inline_reclaim() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let seq = pool
        .append("test-vol", Lba(32), 1, &vec![0xAB; BLOCK_SIZE as usize], 1)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    pool.durable_seq_handle().store(seq, Ordering::Release);
    #[allow(deprecated)]
    pool.mark_flushed(seq, Lba(32), 1).unwrap();
    assert!(pool.physical_is_empty());

    assert_eq!(pool.release_below(seq).unwrap(), 0);
    let snap = &pool.shard_snapshots()[0];
    assert_eq!(snap.release_calls, 1);
    assert_eq!(snap.released_entries, 0);
    assert_eq!(snap.released_bytes, 0);
    assert_eq!(snap.last_release_cap, seq);
}

#[test]
fn flushed_offsets_tracks_partial_progress() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));

    let seq = pool
        .append(
            "test-vol",
            Lba(100),
            4,
            &vec![0xCD; 4 * BLOCK_SIZE as usize],
            0,
        )
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    // No flush progress yet.
    assert!(pool.flushed_offsets_for_shard(0, seq).is_none());

    // Partial flush: LBA 100 and 102 (offsets 0 and 2).
    pool.mark_flushed(seq, Lba(100), 1).unwrap();
    pool.mark_flushed(seq, Lba(102), 1).unwrap();

    let offsets = pool.flushed_offsets_for_shard(0, seq).unwrap();
    assert!(offsets.contains(&0));
    assert!(!offsets.contains(&1));
    assert!(offsets.contains(&2));
    assert!(!offsets.contains(&3));
    assert_eq!(offsets.len(), 2);

    // Entry still exists (not fully flushed).
    assert!(pool.pending_entry_arc(seq).is_some());

    // Flush remaining LBAs 101 and 103.
    pool.mark_flushed(seq, Lba(101), 1).unwrap();
    pool.mark_flushed(seq, Lba(103), 1).unwrap();

    // Entry removed; flush_progress cleaned up.
    assert!(pool.flushed_offsets_for_shard(0, seq).is_none());
    assert!(pool.pending_entry_arc(seq).is_none());
}

// ── Unit tests for ring allocator gap accounting ─────────────────

fn make_ring(capacity_slots: u32) -> RingState {
    RingState {
        used_bytes: 0,
        capacity_bytes: BufferShard::slot_bytes(capacity_slots),
        reclaim_ready: 0,
        head_offset: 0,
        tail_offset: 0,
        linked_from: 0,
        log_order: VecDeque::new(),
        flushed_seqs: HashSet::new(),
        pending_seqs: BTreeSet::new(),
        head_became_at: None,
        head_seq: 0,
        newest_entry: 0,
        pacing: SpacePacing::new(Instant::now()),
    }
}

#[test]
fn ring_wrap_gap_prevents_overlap() {
    // Reproduce the scenario that caused overlapping offsets:
    // 1. Fill [tail, head) with entries
    // 2. Wrap an entry to offset 0, creating a gap at [head, capacity)
    // 3. Fill remaining free space [entry_end, tail)
    // 4. At this point head == tail; the ring MUST reject further allocations.
    let slot = BufferShard::slot_size();
    let mut ring = make_ring(10); // 10 slots = 40KB

    // Fill slots [0, 7) — 7 slots used.
    let o = BufferShard::reserve_log_space(&mut ring, 1, 7);
    assert_eq!(o, Some(0));
    assert_eq!(ring.head_offset, 7 * slot);
    assert_eq!(ring.used_bytes, 7 * slot);

    // Reclaim entry 1 so that tail advances.
    ring.flushed_seqs.insert(1);
    BufferShard::reclaim_log_prefix(&mut ring, u64::MAX);
    assert_eq!(ring.used_bytes, 0);
    // head=7*slot, tail=7*slot (ring empty).

    // Fill slots [7, 9) — 2 slots.
    let o = BufferShard::reserve_log_space(&mut ring, 2, 2);
    assert_eq!(o, Some(7 * slot));
    assert_eq!(ring.head_offset, 9 * slot);
    assert_eq!(ring.used_bytes, 2 * slot);

    // Wrap: allocate 3 slots starting at offset 0 (doesn't fit at end).
    // Creates a 1-slot gap at [9*slot, 10*slot).
    let o = BufferShard::reserve_log_space(&mut ring, 3, 3);
    assert_eq!(o, Some(0));
    assert_eq!(ring.head_offset, 3 * slot);
    // used_bytes includes the gap: 2 (entry 2) + 1 (gap) + 3 (entry 3) = 6 slots.
    assert_eq!(ring.used_bytes, 6 * slot);

    // Fill remaining free space [3*slot, 7*slot) — 4 slots.
    let o = BufferShard::reserve_log_space(&mut ring, 4, 4);
    assert_eq!(o, Some(3 * slot));
    assert_eq!(ring.head_offset, 7 * slot); // head == tail

    // Ring is now full: entries [7,9) + gap [9,10) + entries [0,3) + entries [3,7).
    // used_bytes = 2 + 1 + 3 + 4 = 10 slots = capacity.
    assert_eq!(ring.used_bytes, 10 * slot);

    // Any further allocation MUST fail — the ring is full.
    assert!(BufferShard::reserve_log_space(&mut ring, 5, 1).is_none());
}

#[test]
fn ring_gap_freed_on_reclaim_past_wrap() {
    let slot = BufferShard::slot_size();
    let mut ring = make_ring(10);

    // Entry 1 at [0, 8*slot).
    BufferShard::reserve_log_space(&mut ring, 1, 8);
    // Entry 2 wraps to offset 0, gap at [8*slot, 10*slot).
    // (need to move head first)
    // Actually entry 1 is at [0, 8*slot), head=8*slot, tail=0.
    // Entry 2 at [8*slot, 10*slot) — fits at end.
    BufferShard::reserve_log_space(&mut ring, 2, 2);
    // head=0, tail=0, used=10*slot. Ring full, no gap.

    // Reset — use a scenario where gap is created.
    let mut ring = make_ring(10);

    // Entry 1: 7 slots at [0, 7*slot).
    BufferShard::reserve_log_space(&mut ring, 1, 7);
    // Reclaim entry 1.
    ring.flushed_seqs.insert(1);
    BufferShard::reclaim_log_prefix(&mut ring, u64::MAX);
    // head=7*slot, tail=7*slot, used=0.

    // Entry 2: 2 slots at [7*slot, 9*slot).
    BufferShard::reserve_log_space(&mut ring, 2, 2);
    // Entry 3: 3 slots — wraps to [0, 3*slot). Gap at [9*slot, 10*slot).
    BufferShard::reserve_log_space(&mut ring, 3, 3);
    assert_eq!(ring.used_bytes, 6 * slot); // 2 + 1(gap) + 3 = 6

    // Reclaim entry 2 — should also free the gap.
    ring.flushed_seqs.insert(2);
    BufferShard::reclaim_log_prefix(&mut ring, u64::MAX);
    // Entry 2 was 2 slots, gap was 1 slot. Total freed = 3 slots.
    assert_eq!(ring.used_bytes, 3 * slot); // only entry 3 remains
    assert_eq!(ring.tail_offset, 0); // tail advanced past gap to entry 3

    // Reclaim entry 3.
    ring.flushed_seqs.insert(3);
    BufferShard::reclaim_log_prefix(&mut ring, u64::MAX);
    assert_eq!(ring.used_bytes, 0);
}

#[test]
fn ring_empty_wrap_tracks_gap() {
    let slot = BufferShard::slot_size();
    let mut ring = make_ring(10);

    // Simulate head at 9*slot (from prior usage).
    ring.head_offset = 9 * slot;
    ring.tail_offset = 9 * slot;

    // Allocate 3 slots: doesn't fit at end (only 1 slot left), wraps to 0.
    let o = BufferShard::reserve_log_space(&mut ring, 1, 3);
    assert_eq!(o, Some(0));
    // Gap = 1 slot at [9*slot, 10*slot).
    assert_eq!(ring.used_bytes, 4 * slot); // 3 (entry) + 1 (gap)

    // Reclaim — gap should be freed along with the entry.
    ring.flushed_seqs.insert(1);
    BufferShard::reclaim_log_prefix(&mut ring, u64::MAX);
    assert_eq!(ring.used_bytes, 0);
}

#[test]
fn ring_head_eq_tail_used_zero_still_allocates() {
    let slot = BufferShard::slot_size();
    let mut ring = make_ring(10);
    ring.head_offset = 5 * slot;
    ring.tail_offset = 5 * slot;
    // Ring is empty. Should allocate normally.
    let o = BufferShard::reserve_log_space(&mut ring, 1, 3);
    assert_eq!(o, Some(5 * slot));
    assert_eq!(ring.used_bytes, 3 * slot);
}

#[test]
fn throttle_resolved_disabled_when_either_knob_zero() {
    let off = ThrottleSettings::default();
    assert!(off.resolved().is_none());
    let only_min = ThrottleSettings {
        min_pct: 60,
        ..Default::default()
    };
    assert!(only_min.resolved().is_none());
    let only_scale = ThrottleSettings {
        scale_us: 1_000,
        ..Default::default()
    };
    assert!(only_scale.resolved().is_none());
}

#[test]
fn throttle_resolved_fills_defaults() {
    let raw = ThrottleSettings {
        min_pct: 60,
        max_pct: 0,
        scale_us: 1_000,
        cap_us: 0,
    };
    let r = raw.resolved().unwrap();
    assert_eq!(r.min_pct, 60);
    assert_eq!(r.max_pct, 100);
    assert_eq!(r.scale_us, 1_000);
    assert_eq!(r.cap_us, 100_000);
}

#[test]
fn throttle_resolved_rejects_inverted_window() {
    let bad = ThrottleSettings {
        min_pct: 90,
        max_pct: 80,
        scale_us: 1_000,
        cap_us: 0,
    };
    assert!(bad.resolved().is_none());
    let equal = ThrottleSettings {
        min_pct: 80,
        max_pct: 80,
        scale_us: 1_000,
        cap_us: 0,
    };
    assert!(equal.resolved().is_none());
}

#[test]
fn throttle_curve_zero_below_floor() {
    let r = ThrottleSettings {
        min_pct: 60,
        max_pct: 100,
        scale_us: 1_000,
        cap_us: 100_000,
    };
    assert_eq!(r.delay_us_for_fill(0), 0);
    assert_eq!(r.delay_us_for_fill(59), 0);
    assert_eq!(r.delay_us_for_fill(60), 0);
}

#[test]
fn throttle_curve_caps_at_max_pct_and_above() {
    let r = ThrottleSettings {
        min_pct: 60,
        max_pct: 100,
        scale_us: 1_000,
        cap_us: 100_000,
    };
    assert_eq!(r.delay_us_for_fill(100), 100_000);
    assert_eq!(r.delay_us_for_fill(105), 100_000);
}

#[test]
fn throttle_curve_is_monotonic_and_below_cap() {
    let r = ThrottleSettings {
        min_pct: 60,
        max_pct: 100,
        scale_us: 333,
        cap_us: 100_000,
    };
    // delay(90) = 333 * 30 / 10 = 999 us ≈ 1 ms
    assert_eq!(r.delay_us_for_fill(90), 999);
    // Strict monotonic non-decrease across the interior.
    let mut prev = 0u64;
    for fill in 61..=99 {
        let d = r.delay_us_for_fill(fill);
        assert!(d >= prev, "non-monotonic at fill={}", fill);
        assert!(d <= r.cap_us, "delay {} exceeded cap at fill={}", d, fill);
        prev = d;
    }
}

#[test]
fn throttle_curve_keeps_basis_point_precision_in_narrow_window() {
    let r = ThrottleSettings {
        min_pct: 5,
        max_pct: 10,
        scale_us: 10,
        cap_us: 2_000,
    };
    assert_eq!(r.delay_us_for_fill_basis_points(500), 0);
    assert_eq!(r.delay_us_for_fill_basis_points(900), 40);
    assert_eq!(r.delay_us_for_fill_basis_points(985), 323);
    assert_eq!(r.delay_us_for_fill_basis_points(1_000), 2_000);

    let mut previous = 0;
    for fill in 501..1_000 {
        let delay = r.delay_us_for_fill_basis_points(fill);
        assert!(delay >= previous, "non-monotonic at {fill}bp");
        previous = delay;
    }
}

#[test]
fn throttle_maps_commit_executor_debt_across_the_curve() {
    let r = ThrottleSettings {
        min_pct: 20,
        max_pct: 30,
        scale_us: 10,
        cap_us: 2_000,
    };
    assert_eq!(r.executor_debt_basis_points(8, 7, 17), 0);
    assert_eq!(r.executor_debt_basis_points(8, 8, 8), 0);
    assert_eq!(r.executor_debt_basis_points(8, 8, 9), 2_111);
    assert_eq!(r.executor_debt_basis_points(8, 8, 13), 2_555);
    assert_eq!(r.executor_debt_basis_points(8, 8, 17), 3_000);
    assert_eq!(r.executor_debt_basis_points(8, 8, 100), 3_000);
}

#[test]
fn backend_throttle_hysteresis_rejects_spikes_and_requires_quiet_release() {
    let throttle = ThrottleSettings {
        min_pct: 20,
        max_pct: 30,
        scale_us: 10,
        cap_us: 2_000,
    };
    let state = BackendThrottleControl::default();

    assert_eq!(state.pressure_basis_points(throttle, 8, 8, 13, 1), 0);
    assert_eq!(
        state.pressure_basis_points(throttle, 8, 8, 13, BACKEND_THROTTLE_ARM_NS),
        0
    );
    assert_eq!(
        state.pressure_basis_points(throttle, 8, 8, 13, BACKEND_THROTTLE_ARM_NS + 1),
        2_555
    );

    assert_eq!(
        state.pressure_basis_points(throttle, 8, 8, 4, BACKEND_THROTTLE_ARM_NS + 2),
        0
    );
    assert!(state.armed.load(Ordering::Relaxed));
    assert_eq!(
        state.pressure_basis_points(
            throttle,
            8,
            8,
            4,
            BACKEND_THROTTLE_ARM_NS + BACKEND_THROTTLE_RELEASE_NS + 2,
        ),
        0
    );
    assert!(!state.armed.load(Ordering::Relaxed));
}

#[test]
fn physical_fill_tracks_checkpoint_retained_entries_after_pending_drains() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;
    assert!(pool.physical_is_empty());

    let seq = pool
        .append("test-vol", Lba(7), 1, &vec![0xA5; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    let expected_physical_fill = {
        let ring = shard.ring.lock();
        ((ring.used_bytes * 100) / ring.capacity_bytes) as u8
    };
    assert!(expected_physical_fill > 0);
    assert!(pool.fill_percentage() > 0);

    pool.mark_applied(seq, Lba(7), 1).unwrap();

    assert_eq!(
        pool.fill_percentage(),
        0,
        "pending pressure must be drained"
    );
    assert_eq!(
        pool.physical_fill_percentage(),
        expected_physical_fill,
        "checkpoint-retained bytes must remain visible to the write throttle"
    );
    assert!(!pool.physical_is_empty());
}

#[test]
fn write_throttle_paces_only_the_target_ring_shard() {
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let data_start = COMMIT_LOG_SUPERBLOCK_SIZE + 2 * SHARD_CHECKPOINT_SIZE;
    let size = data_start + 20 * slot;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let runtime_limits = BufferRuntimeLimits::default().with_throttle(ThrottleSettings {
        min_pct: 60,
        max_pct: 100,
        scale_us: 100,
        cap_us: 1_000,
    });
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(dev),
        Duration::from_millis(1),
        2,
        256,
        Duration::ZERO,
        0,
        None,
        runtime_limits,
    )
    .unwrap();

    {
        let mut ring = pool.shards[0].shard.ring.lock();
        assert_eq!(BufferShard::reserve_log_space(&mut ring, 1, 8), Some(0));
    }
    assert_eq!(pool.physical_fill_percentage_for_shard(0), 80);
    assert_eq!(pool.physical_fill_basis_points_for_shard(0), 8_000);
    assert_eq!(pool.physical_fill_percentage_for_shard(1), 0);
    assert_eq!(pool.physical_fill_basis_points_for_shard(1), 0);

    pool.throttle_states[1]
        .cached_fill_basis_points
        .store(8_000, Ordering::Relaxed);
    pool.throttle_states[1]
        .sample_counter
        .store(1, Ordering::Relaxed);
    pool.throttle_states[1]
        .last_wakeup_ns
        .store(1_000_000, Ordering::Relaxed);
    pool.apply_write_throttle(1, true);
    assert_eq!(
        pool.throttle_states[1]
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        0
    );

    pool.apply_write_throttle(0, true);
    assert!(
        pool.throttle_states[0]
            .last_wakeup_ns
            .load(Ordering::Relaxed)
            > 0
    );
    assert_eq!(
        pool.backend_throttle_control
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        pool.throttle_states[1]
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        0
    );
}

#[test]
fn backend_debt_throttles_foreground_without_pacing_relocation() {
    let tmp = NamedTempFile::new().unwrap();
    let slot = BufferShard::slot_size();
    let data_start = COMMIT_LOG_SUPERBLOCK_SIZE + 2 * SHARD_CHECKPOINT_SIZE;
    let size = data_start + 20 * slot;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let runtime_limits = BufferRuntimeLimits::default()
        .with_throttle(ThrottleSettings {
            min_pct: 20,
            max_pct: 30,
            scale_us: 10,
            cap_us: 100,
        })
        .with_backend_debt_throttle(true);
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(dev),
        Duration::from_millis(1),
        2,
        256,
        Duration::ZERO,
        0,
        None,
        runtime_limits,
    )
    .unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    metrics
        .flush_commit_executors_limit
        .store(8, Ordering::Relaxed);
    metrics
        .flush_commit_executors_active
        .store(8, Ordering::Relaxed);
    metrics
        .flush_commit_executors_active_max
        .store(8, Ordering::Relaxed);
    metrics
        .flush_commit_executor_queue_depth
        .store(17, Ordering::Relaxed);
    pool.backend_throttle_control
        .armed
        .store(true, Ordering::Relaxed);

    pool.apply_write_throttle(0, true);
    assert_eq!(
        metrics
            .buffer_backend_debt_throttle_count
            .load(Ordering::Relaxed),
        1
    );
    assert!(
        pool.backend_throttle_control
            .last_wakeup_ns
            .load(Ordering::Relaxed)
            > 0
    );
    assert_eq!(
        pool.throttle_states[0]
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        0
    );
    let global_wakeup = pool
        .backend_throttle_control
        .last_wakeup_ns
        .load(Ordering::Relaxed);

    pool.apply_write_throttle(1, false);
    assert_eq!(
        metrics
            .buffer_backend_debt_throttle_count
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        pool.throttle_states[1]
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        pool.backend_throttle_control
            .last_wakeup_ns
            .load(Ordering::Relaxed),
        global_wakeup,
        "GC relocation must not reset the foreground backend-debt clock"
    );

    pool.apply_write_throttle(1, true);
    assert_eq!(
        metrics
            .buffer_backend_debt_throttle_count
            .load(Ordering::Relaxed),
        2
    );
    assert!(
        pool.backend_throttle_control
            .last_wakeup_ns
            .load(Ordering::Relaxed)
            > global_wakeup,
        "all foreground shards must claim the same pool-wide pacing clock"
    );
}

/// A write into a nearly full log waits for its turn, which is seconds away here, and goes on
/// at once when space comes back.
#[test]
fn a_paced_write_goes_on_when_space_comes_back() {
    paced_write_goes_on(|pool, first| {
        pool.mark_applied(first, Lba(0), 1).unwrap();
        pool.durable_seq_handle().store(first, Ordering::Release);
        assert_eq!(pool.release_below(first).unwrap(), 1);
    });
}

/// After a checkpoint, whoever is first gives the space back, and that can be an overwrite.
#[test]
fn a_paced_write_goes_on_when_an_overwrite_gives_space_back() {
    paced_write_goes_on(|pool, first| {
        pool.durable_seq_handle().store(first, Ordering::Release);
        #[allow(deprecated)]
        pool.mark_flushed(first, Lba(0), 1).unwrap();
    });
}

fn paced_write_goes_on(give_space_back: impl FnOnce(&WriteBufferPool, u64)) {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 16 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full_and_limits(
            Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
            Duration::ZERO,
            1,
            1,
            Duration::from_secs(30),
            64 * 1024 * 1024,
            None,
            BufferRuntimeLimits::default().with_pace_log_space(true),
        )
        .unwrap(),
    );
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    let write = |lba: u64| pool.append("test-vol", Lba(lba), 1, &vec![7; 4096], 0).unwrap();

    let started = Instant::now();
    let first = write(0);
    // The last of these is the first one with less than a quarter free. It does not wait, but
    // the next one waits until its part of the time is over.
    let shard = &pool.shards[0].shard;
    let mut lba = 1;
    while shard.capacity() - shard.used_bytes() >= shard.capacity() / 4 {
        write(lba);
        lba += 1;
    }
    write(lba);
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(metrics.snapshot().buffer_throttle_count, 0);

    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| write(lba + 1));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!waiting.is_finished(), "a nearly full log let the write in at once");
        let released = Instant::now();
        give_space_back(&pool, first);
        waiting.join().unwrap();
        assert!(released.elapsed() < Duration::from_secs(1));
    });
    assert_eq!(metrics.snapshot().buffer_throttle_count, 1);

    pool.set_pace_log_space(false);
    let started = Instant::now();
    write(lba + 2);
    assert!(started.elapsed() < Duration::from_secs(1));
}

// ── Phase A.2: mark_applied + release_below split ────────────────────
//
// The buffer-as-sole-journal plan needs to "apply" a buffer entry into
// in-memory metadb state before the metadb checkpoint covers it, then
// release the ring space later. Today's `mark_flushed` does both in one
// shot. These tests pin the new split behaviour: `mark_applied` clears
// the read path and accounts the entry as ring-reclaim-eligible without
// advancing the head, and `release_below(seq_cap)` runs the reclaim pass
// bounded by `min(durable_seq, seq_cap)`.

#[test]
fn mark_applied_clears_read_path_but_does_not_release_ring() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq = pool
        .append("test-vol", Lba(7), 1, &vec![0xA5; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );

    // Pre-state: entry is in pending + lba_index, ring slot held.
    assert!(shard.pending_entry_arc(seq).is_some());
    assert!(pool.lookup("test-vol", Lba(7)).unwrap().is_some());
    let used_before = shard.ring.lock().used_bytes;
    assert!(used_before > 0);

    pool.mark_applied(seq, Lba(7), 1).unwrap();

    // Read path no longer sees the entry — metadb is now authoritative
    // for the mapping.
    assert!(shard.pending_entry_arc(seq).is_none());
    assert!(pool.lookup("test-vol", Lba(7)).unwrap().is_none());
    assert_eq!(pool.payload_memory_bytes(), 0);

    // Ring head HAS NOT advanced — seq is in flushed_seqs awaiting the
    // checkpoint release.
    let ring = shard.ring.lock();
    assert_eq!(
        ring.used_bytes, used_before,
        "mark_applied must not advance the ring head"
    );
    assert!(ring.flushed_seqs.contains(&seq));
}

#[test]
fn applied_frontier_does_not_jump_over_older_pending_seq() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 16 * 8192, Duration::from_millis(1));
    let seq1 = pool
        .append("test-vol", Lba(1), 1, &vec![0x11; BLOCK_SIZE as usize], 0)
        .unwrap();
    let seq2 = pool
        .append("test-vol", Lba(2), 1, &vec![0x22; BLOCK_SIZE as usize], 0)
        .unwrap();

    pool.mark_applied(seq2, Lba(2), 1).unwrap();
    assert_eq!(
        pool.applied_frontier(),
        seq1.saturating_sub(1),
        "a completed high seq must not hide an older pending entry"
    );

    pool.mark_applied(seq1, Lba(1), 1).unwrap();
    assert_eq!(pool.applied_frontier(), seq2);
}

#[test]
fn release_below_advances_ring_only_when_checkpoint_covers_seq() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq = pool
        .append("test-vol", Lba(11), 1, &vec![0x5C; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    pool.mark_applied(seq, Lba(11), 1).unwrap();

    // Production wires the engine's watermark thread to advance
    // durable_seq once the entry's payload is fsync-durable. The unit
    // test stands in for that thread.
    pool.durable_seq_handle()
        .store(seq, std::sync::atomic::Ordering::Release);

    let used_before = shard.ring.lock().used_bytes;
    assert!(used_before > 0);

    // Checkpoint hasn't covered this seq yet — ring stays put.
    let advanced = pool.release_below(seq - 1).unwrap();
    assert_eq!(advanced, 0);
    assert_eq!(shard.ring.lock().used_bytes, used_before);

    // Checkpoint covers the seq — ring advances on the next pass.
    let advanced = pool.release_below(seq).unwrap();
    assert_eq!(advanced, 1);
    assert_eq!(shard.ring.lock().used_bytes, 0);
}

#[test]
fn explicit_checkpoint_persists_released_ring_state() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let seq = pool
        .append("test-vol", Lba(11), 1, &vec![0x5C; BLOCK_SIZE as usize], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    pool.mark_applied(seq, Lba(11), 1).unwrap();
    pool.durable_seq_handle()
        .store(seq, std::sync::atomic::Ordering::Release);
    assert_eq!(pool.release_below(seq).unwrap(), 1);

    pool.persist_checkpoints().unwrap();

    let mut encoded = [0u8; SHARD_CHECKPOINT_SIZE as usize];
    pool.root_device
        .read_at(&mut encoded, COMMIT_LOG_SUPERBLOCK_SIZE)
        .unwrap();
    let checkpoint = ShardCheckpoint::decode(&encoded).unwrap();
    assert_eq!(checkpoint.used_bytes, 0);
    assert_eq!(checkpoint.head_offset, checkpoint.tail_offset);
    assert!(checkpoint.max_seq >= seq);
}

// ── Regression: pending_seqs index must drop on every removal path ────
//
// cfec549 added a per-shard BTreeSet<u64> `pending_seqs` to short-circuit
// the coalescer's bounded "oldest pending" lookup, but only wired the
// drop into `note_applied` (mark_applied path). The non-mark_applied
// removal paths — `free_seq_allocation` (mark_flushed / supersede
// retire), `free_seq_allocation_durable` (purge / discard), and
// `evict_pending_entry` (staging-send shutdown) — kept removing
// pending_entries without touching pending_seqs, so stale-front seqs
// accumulated and wedged the lookup the way 643548f originally fixed.

#[test]
fn mark_flushed_drops_seq_from_pending_seqs_index() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq1 = pool
        .append("test-vol", Lba(0), 1, &vec![0x11; BLOCK_SIZE as usize], 0)
        .unwrap();
    let seq2 = pool
        .append("test-vol", Lba(1), 1, &vec![0x22; BLOCK_SIZE as usize], 0)
        .unwrap();
    pool.recv_ready_timeout(Duration::from_secs(2)).unwrap();
    pool.recv_ready_timeout(Duration::from_secs(2)).unwrap();

    assert_eq!(
        shard
            .ring
            .lock()
            .pending_seqs
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        vec![seq1, seq2],
        "both appends must land in pending_seqs"
    );

    // mark_flushed routes through free_seq_allocation — the path that
    // the bug left without a pending_seqs.remove.
    pool.mark_flushed(seq1, Lba(0), 1).unwrap();

    let leftover: Vec<u64> = shard.ring.lock().pending_seqs.iter().copied().collect();
    assert_eq!(
        leftover,
        vec![seq2],
        "free_seq_allocation must drop seq from pending_seqs to mirror pending_entries"
    );
    assert!(shard.pending_entry_arc(seq1).is_none());
}

#[test]
fn head_pending_stuck_skips_stale_pending_seqs_entries() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 8 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;

    let seq_live = pool
        .append("test-vol", Lba(0), 1, &vec![0xAB; BLOCK_SIZE as usize], 0)
        .unwrap();
    pool.recv_ready_timeout(Duration::from_secs(2)).unwrap();

    // Simulate the pre-fix bug: a stale seq at the front of pending_seqs
    // whose pending_entries slot has already been removed. Pre-fix this
    // permanently blocked head_pending_seq_if_stuck for *every* call.
    {
        let mut ring = shard.ring.lock();
        ring.pending_seqs.insert(seq_live.saturating_sub(1).max(0));
    }

    pool.durable_seq_handle()
        .store(seq_live, std::sync::atomic::Ordering::Release);
    shard
        .lv2_durability
        .synced_seq
        .store(seq_live, std::sync::atomic::Ordering::Release);

    // min_age=0 so the age gate doesn't mask the test; the stale-front
    // walk must still surface the live seq.
    let head = shard.head_pending_seq_if_stuck(Duration::ZERO);
    assert_eq!(
        head,
        Some(seq_live),
        "stale-front seq must not hide the genuine pending head"
    );

    // oldest_pending_arcs must also see past the stale entry.
    let oldest = shard.oldest_pending_arcs(4);
    assert_eq!(oldest.len(), 1);
    assert_eq!(oldest[0].seq, seq_live);
}

#[test]
fn oldest_pending_arcs_walks_and_prunes_stale_prefix_beyond_scan_window() {
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 256 * slot,
        Duration::from_millis(1),
    );
    let shard = &pool.shards[0].shard;
    let mut seqs = Vec::new();

    for lba in 0..97 {
        seqs.push(
            pool.append("test-vol", Lba(lba), 1, &[0xCD; BLOCK_SIZE as usize], 0)
                .unwrap(),
        );
    }

    // Model a stale index prefix longer than the cursor's minimum 64-entry
    // scan window. The final seq remains live and must still be returned.
    for seq in &seqs[..96] {
        shard.pending_entries.remove(seq);
    }
    let live_seq = *seqs.last().unwrap();
    shard
        .lv2_durability
        .synced_seq
        .store(live_seq, std::sync::atomic::Ordering::Release);

    let oldest = shard.oldest_pending_arcs(1);
    assert_eq!(oldest.len(), 1);
    assert_eq!(oldest[0].seq, live_seq);

    let indexed: Vec<u64> = shard.ring.lock().pending_seqs.iter().copied().collect();
    assert_eq!(indexed, vec![live_seq], "stale prefix must be pruned");
}

#[test]
fn oldest_pending_arcs_byte_budget_stops_after_covering_window() {
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 64 * slot,
        Duration::from_millis(1),
    );
    let shard = &pool.shards[0].shard;
    let payload = vec![0x5A; 4 * BLOCK_SIZE as usize];
    let mut seqs = Vec::new();
    for i in 0..3 {
        seqs.push(pool.append("test-vol", Lba(i * 4), 4, &payload, 0).unwrap());
    }

    let snapshot = shard.oldest_pending_arcs_with_budget(100, 5 * BLOCK_SIZE as usize, None);
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].seq, seqs[0]);
    assert_eq!(snapshot[1].seq, seqs[1]);
}

#[test]
fn oldest_pending_arcs_after_seq_skips_the_walked_prefix() {
    // The admission cursor's contract. Without an exclusive lower bound the
    // coalescer re-walked its whole in-flight prefix every cycle: box
    // 2026-08-24 measured 526.7 M Arc clones to admit 4.37 M entries (120.6x)
    // because every one of them came back as `SkipReason::InFlight`.
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 64 * slot,
        Duration::from_millis(1),
    );
    let shard = &pool.shards[0].shard;
    let payload = vec![0x5A; BLOCK_SIZE as usize];
    let mut seqs = Vec::new();
    for i in 0..4 {
        seqs.push(pool.append("test-vol", Lba(i), 1, &payload, 0).unwrap());
    }

    let all = shard.oldest_pending_arcs_with_budget(100, usize::MAX, None);
    assert_eq!(
        all.iter().map(|e| e.seq).collect::<Vec<_>>(),
        seqs,
        "no bound must still start at the oldest pending seq"
    );

    // Exclusive: the bound itself is not returned.
    let after_first = shard.oldest_pending_arcs_with_budget(100, usize::MAX, Some(seqs[0]));
    assert_eq!(
        after_first.iter().map(|e| e.seq).collect::<Vec<_>>(),
        seqs[1..].to_vec()
    );

    let after_last = shard.oldest_pending_arcs_with_budget(100, usize::MAX, Some(seqs[3]));
    assert!(
        after_last.is_empty(),
        "a cursor past the newest pending seq must walk nothing at all"
    );

    // The byte budget still applies on top of the bound.
    let bounded =
        shard.oldest_pending_arcs_with_budget(100, 2 * BLOCK_SIZE as usize, Some(seqs[0]));
    assert_eq!(bounded.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![seqs[1], seqs[2]]);
}

#[test]
fn admission_walk_stop_reason_separates_durability_pacing_from_budget() {
    // The discriminator for the open LV3 drain question: `RangeExhausted` means
    // the coalescer consumed every LV2-durable entry and is paced by durability;
    // a budget stop means admissible work was left behind and the constraint is
    // downstream. `walk_arcs` alone cannot tell these apart, which is why
    // "nothing is saturated and the ring still backs up" stayed open after the
    // admission cursor freed 3.4 coalesce cores for no throughput.
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 64 * slot,
        Duration::from_millis(1),
    );
    let shard = &pool.shards[0].shard;
    let payload = vec![0x5A; BLOCK_SIZE as usize];
    let mut seqs = Vec::new();
    for i in 0..4 {
        seqs.push(pool.append("test-vol", Lba(i), 1, &payload, 0).unwrap());
    }

    // Everything fits: the walk ran out of durable pending work.
    let walk = shard.admission_walk(100, usize::MAX, None);
    assert_eq!(walk.entries.len(), 4);
    assert_eq!(walk.stop, AdmissionWalkStop::RangeExhausted);
    assert_eq!(
        walk.undurable_debt, 0,
        "every append acked, so nothing is pending beyond the watermark"
    );

    // Byte budget cuts it short: admissible work remains.
    let walk = shard.admission_walk(100, 2 * BLOCK_SIZE as usize, None);
    assert_eq!(walk.entries.len(), 2);
    assert_eq!(walk.stop, AdmissionWalkStop::ByteLimit);

    // Entry cap cuts it short.
    let walk = shard.admission_walk(3, usize::MAX, None);
    assert_eq!(walk.entries.len(), 3);
    assert_eq!(walk.stop, AdmissionWalkStop::EntryLimit);

    // A cursor past the newest pending seq: exhausted, nothing walked.
    let walk = shard.admission_walk(100, usize::MAX, Some(seqs[3]));
    assert!(walk.entries.is_empty());
    assert_eq!(walk.stop, AdmissionWalkStop::RangeExhausted);
}

#[test]
fn admission_walk_reports_undurable_debt_beyond_the_lv2_watermark() {
    // Appends that are in the ring but not yet LV2-durable are not admissible at
    // any budget. Sizing that gap is what says whether the drain is starved by
    // LV2 durability rather than by anything downstream.
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 64 * slot,
        Duration::from_millis(1),
    );
    let shard = &pool.shards[0].shard;
    let payload = vec![0x5A; BLOCK_SIZE as usize];
    for i in 0..4 {
        pool.append("test-vol", Lba(i), 1, &payload, 0).unwrap();
    }

    // Rewind the durable watermark to simulate LV2 lagging behind the ring.
    let synced = shard.lv2_durability.synced_seq.load(Ordering::Acquire);
    shard
        .lv2_durability
        .synced_seq
        .store(synced - 2, Ordering::Release);

    let walk = shard.admission_walk(100, usize::MAX, None);
    assert_eq!(
        walk.entries.len(),
        2,
        "only entries at or below the watermark are admissible"
    );
    assert_eq!(walk.stop, AdmissionWalkStop::RangeExhausted);
    assert_eq!(
        walk.undurable_debt, 2,
        "two appends sit in the ring beyond the LV2 watermark"
    );
}

#[test]
fn shard_ready_channel_coalesces_wakes_without_hiding_pending_entries() {
    let slot = BufferShard::slot_size();
    let (pool, _tmp) = create_pool(
        COMMIT_LOG_SUPERBLOCK_SIZE + SHARD_CHECKPOINT_SIZE + 64 * slot,
        Duration::from_millis(1),
    );
    for i in 0..8 {
        pool.append("test-vol", Lba(i), 1, &[0xA5; BLOCK_SIZE as usize], 0)
            .unwrap();
    }

    assert_eq!(pool.shard_ready_rxs[0].len(), 1);
    assert_eq!(pool.oldest_ready_pending_arcs_for_shard(0, 16).len(), 8);
}

#[test]
fn ring_reservation_does_not_publish_pending_seq_before_entry_exists() {
    let mut ring = make_ring(128);
    assert_eq!(BufferShard::reserve_log_space(&mut ring, 42, 1), Some(0));
    assert!(
        !ring.pending_seqs.contains(&42),
        "reservation must not expose a seq before pending_entries insertion"
    );
}

// ── Lv2DurabilityWaiter targeted-wakeup tests ────────────────────────────
// The waiter wakes only the appenders whose seq is now durable; later-seq
// waiters stay parked. These guard the durability/lost-wakeup invariants the
// targeted unpark relies on (replacing the old shared-condvar notify_all).

#[test]
fn durability_waiter_fast_path_when_already_synced() {
    let w = Lv2DurabilityWaiter::new(0);
    w.advance(10);
    // seq <= synced returns immediately with zero registration.
    assert_eq!(w.wait_for(5).unwrap(), Duration::ZERO);
    assert_eq!(w.wait_for(10).unwrap(), Duration::ZERO);
}

#[test]
fn durability_waiter_channel_fast_path_when_already_synced() {
    let w = Lv2DurabilityWaiter::new(0);
    let (tx, rx) = bounded(1);
    w.advance(10);

    assert!(w.arm_channel(10, &tx).unwrap());
    assert!(
        rx.try_recv().is_err(),
        "fast path must not queue a stale wake"
    );
}

#[test]
fn durability_waiter_channel_wakes_dispatcher() {
    let w = Lv2DurabilityWaiter::new(0);
    let (tx, rx) = bounded(1);

    assert!(!w.arm_channel(7, &tx).unwrap());
    w.advance(7);

    rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(w.synced_seq.load(Ordering::Acquire) >= 7);
}

#[test]
fn durability_waiter_wakes_parked_appender() {
    let w = Arc::new(Lv2DurabilityWaiter::new(0));
    let w2 = w.clone();
    let h = std::thread::spawn(move || {
        w2.wait_for(5).unwrap();
    });
    // Give the waiter time to park, then advance past it.
    std::thread::sleep(Duration::from_millis(20));
    w.advance(5);
    h.join().unwrap();
    assert!(w.synced_seq.load(Ordering::Acquire) >= 5);
}

#[test]
fn durability_waiter_selective_wake_leaves_later_seq_parked() {
    let w = Arc::new(Lv2DurabilityWaiter::new(0));
    let early_done = Arc::new(AtomicBool::new(false));
    let late_done = Arc::new(AtomicBool::new(false));

    let (we, ee) = (w.clone(), early_done.clone());
    let early = std::thread::spawn(move || {
        we.wait_for(5).unwrap();
        ee.store(true, Ordering::Release);
    });
    let (wl, el) = (w.clone(), late_done.clone());
    let late = std::thread::spawn(move || {
        wl.wait_for(10).unwrap();
        el.store(true, Ordering::Release);
    });

    std::thread::sleep(Duration::from_millis(20));
    // Advance to 7: only the seq-5 waiter is durable.
    w.advance(7);
    early.join().unwrap();
    assert!(
        early_done.load(Ordering::Acquire),
        "seq-5 appender must wake"
    );
    // The seq-10 waiter must still be parked (advance(7) < 10).
    std::thread::sleep(Duration::from_millis(20));
    assert!(
        !late_done.load(Ordering::Acquire),
        "seq-10 appender must stay parked until advance covers it"
    );
    // Now cover it.
    w.advance(12);
    late.join().unwrap();
    assert!(late_done.load(Ordering::Acquire));
}

#[test]
fn durability_waiter_advance_over_gap_wakes_lower_seqs() {
    // A batch's max_seq need not equal any waiter's seq (cancelled/coalesced
    // gaps). advance(max) must still wake every waiter with seq <= max.
    let w = Arc::new(Lv2DurabilityWaiter::new(0));
    let mut handles = Vec::new();
    for seq in [3u64, 6, 9] {
        let wc = w.clone();
        handles.push(std::thread::spawn(move || wc.wait_for(seq)));
    }
    std::thread::sleep(Duration::from_millis(20));
    // max_seq=11 matches no waiter exactly but covers all three.
    w.advance(11);
    for h in handles {
        h.join().unwrap().unwrap();
    }
}

#[test]
fn durability_waiter_no_lost_wakeup_under_race() {
    // Hammer the register-vs-advance race: each appender's seq is advanced
    // concurrently from another thread. If the lock re-check / unpark ordering
    // were wrong, some join would hang (the harness would time out).
    for _ in 0..200 {
        let w = Arc::new(Lv2DurabilityWaiter::new(0));
        let seq = 1u64;
        let wc = w.clone();
        let waiter = std::thread::spawn(move || wc.wait_for(seq));
        let wa = w.clone();
        let advancer = std::thread::spawn(move || wa.advance(seq));
        waiter.join().unwrap().unwrap();
        advancer.join().unwrap();
        assert!(w.synced_seq.load(Ordering::Acquire) >= seq);
    }
}

#[test]
fn durability_waiter_channel_has_no_lost_wakeup_under_race() {
    for _ in 0..200 {
        let w = Arc::new(Lv2DurabilityWaiter::new(0));
        let (tx, rx) = bounded(1);
        let wc = w.clone();
        let register = std::thread::spawn(move || wc.arm_channel(1, &tx));
        let wa = w.clone();
        let advance = std::thread::spawn(move || wa.advance(1));

        let already_durable = register.join().unwrap().unwrap();
        advance.join().unwrap();
        if !already_durable {
            rx.recv_timeout(Duration::from_secs(1)).unwrap();
        }
        assert!(w.synced_seq.load(Ordering::Acquire) >= 1);
    }
}

#[test]
fn durability_waiter_many_appenders_all_wake() {
    // Convoy analog: many appenders park, one advance covers them all.
    let w = Arc::new(Lv2DurabilityWaiter::new(0));
    let woke = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for seq in 1..=64u64 {
        let wc = w.clone();
        let woke = woke.clone();
        handles.push(std::thread::spawn(move || {
            wc.wait_for(seq).unwrap();
            woke.fetch_add(1, Ordering::Relaxed);
        }));
    }
    std::thread::sleep(Duration::from_millis(30));
    w.advance(64);
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(woke.load(Ordering::Relaxed), 64);
}

#[test]
fn durability_waiter_poison_wakes_thread_and_channel_waiters() {
    let waiter = Arc::new(Lv2DurabilityWaiter::new(0));
    let (wake_tx, wake_rx) = bounded(1);
    assert!(!waiter.arm_channel(7, &wake_tx).unwrap());

    let thread_waiter = waiter.clone();
    let (started_tx, started_rx) = bounded(1);
    let parked = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        thread_waiter.wait_for(8)
    });
    started_rx.recv().unwrap();
    std::thread::sleep(Duration::from_millis(20));

    waiter.poison("injected stage gap");

    wake_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(matches!(
        parked.join().unwrap(),
        Err(OnyxError::MetaFenced(reason)) if reason.contains("injected stage gap")
    ));
    assert!(matches!(
        waiter.wait_for(9),
        Err(OnyxError::MetaFenced(reason)) if reason.contains("injected stage gap")
    ));
    assert!(matches!(
        waiter.arm_channel(9, &wake_tx),
        Err(OnyxError::MetaFenced(reason)) if reason.contains("injected stage gap")
    ));
}

#[test]
fn durability_waiter_poison_freezes_watermark_but_preserves_prior_durability() {
    let waiter = Lv2DurabilityWaiter::new(0);
    assert!(waiter.advance(5));
    waiter.poison("stage stream aborted");

    assert_eq!(waiter.poll(5).unwrap(), true);
    assert_eq!(waiter.wait_for(5).unwrap(), Duration::ZERO);
    assert!(!waiter.advance(10));
    assert_eq!(waiter.synced_seq.load(Ordering::Acquire), 5);
    assert!(matches!(waiter.poll(6), Err(OnyxError::MetaFenced(_))));
}

#[test]
fn global_prepared_queue_depth_preserves_auto_default_and_explicit_override() {
    assert_eq!(
        WriteBufferPool::resolve_global_prepared_queue_depth(0, 16),
        16
    );
    assert_eq!(
        WriteBufferPool::resolve_global_prepared_queue_depth(4, 16),
        4
    );
    assert_eq!(
        WriteBufferPool::resolve_global_prepared_queue_depth(0, 0),
        1
    );
}

#[test]
fn stage_reorder_runtime_default_is_enabled_and_can_be_disabled() {
    assert!(BufferRuntimeLimits::default().stage_reorder_enabled);
    assert!(!BufferRuntimeLimits::default()
        .with_stage_reorder(false)
        .stage_reorder_enabled);
}

#[test]
fn global_write_lanes_scale_with_members_up_to_eight() {
    // Default is ONE LANE PER SHARD. The old `min(8)` cap paired two of 16
    // shards onto a lane; box 2026-08-25 measured that cap costing 39% of the
    // append latency and 68% of its p99.
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(0, 0), 1);
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(0, 4), 4);
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(0, 8), 8);
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(0, 16), 16);
    // An explicit count overrides the min(8) cap in both directions, and never
    // resolves to zero lanes.
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(16, 16), 16);
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(2, 16), 2);
    assert_eq!(WriteBufferPool::resolve_global_write_lane_count(32, 16), 32);
}

/// `fold_pending` must accumulate across epochs AND survive a commit. The
/// amortised page write (`lv2_checkpoint_epoch_interval > 1`) folds several
/// epochs into one page, so `begin_next`'s reset cannot be used — and
/// `commit_pending`'s swap leaves `pending` holding the PREVIOUS committed table,
/// which would silently roll a later fold back onto a stale base.
#[test]
fn packed_checkpoint_fold_accumulates_across_epochs_and_survives_commit() {
    let mut state = PackedCheckpointState::new(1, packed_test_checkpoints(4, 100)).unwrap();

    let bump = |seq: u64| ShardCheckpoint {
        head_offset: seq,
        tail_offset: seq,
        max_seq: seq,
        used_bytes: seq,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };
    // Two epochs fold before a single write.
    state.fold_pending(0, bump(200));
    state.fold_pending(1, bump(300));
    let generation = state.next_generation().unwrap();
    assert_eq!(generation, 2);
    state.encode_pending(generation).unwrap();
    let encoded = PackedCheckpointTable::decode(state.scratch.as_slice().try_into().unwrap()).unwrap();
    assert_eq!(encoded.generation, 2);
    assert_eq!(encoded.checkpoints[0].max_seq, 200);
    assert_eq!(encoded.checkpoints[1].max_seq, 300);
    assert_eq!(encoded.checkpoints[2].max_seq, 102, "untouched shard kept");
    state.commit_pending(generation);

    // A later epoch's fold must land on top of what was just committed, not on
    // the pre-swap table.
    state.fold_pending(2, bump(400));
    let generation = state.next_generation().unwrap();
    assert_eq!(generation, 3);
    state.encode_pending(generation).unwrap();
    let encoded = PackedCheckpointTable::decode(state.scratch.as_slice().try_into().unwrap()).unwrap();
    assert_eq!(encoded.checkpoints[0].max_seq, 200, "earlier fold retained");
    assert_eq!(encoded.checkpoints[1].max_seq, 300, "earlier fold retained");
    assert_eq!(encoded.checkpoints[2].max_seq, 400);

    // Older positions never move a slot backwards.
    state.fold_pending(2, bump(1));
    state.encode_pending(state.next_generation().unwrap()).unwrap();
    let encoded = PackedCheckpointTable::decode(state.scratch.as_slice().try_into().unwrap()).unwrap();
    assert_eq!(encoded.checkpoints[2].max_seq, 400);
}

/// With the page write amortised, FEWER pages than barriers are written and every
/// acked entry must still come back after a checkpoint-less teardown (`Drop`
/// deliberately does not persist), because the page is only a replay start point.
#[test]
fn amortised_checkpoint_writes_fewer_pages_and_still_recovers_every_entry() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let limits = BufferRuntimeLimits::default().with_checkpoint_epoch_interval(4);
    let pool = Arc::new(
        WriteBufferPool::open_with_options_full_and_limits(
            backend.clone(),
            Duration::from_millis(10),
            4,
            1,
            Duration::from_secs(1),
            64 * 1024 * 1024,
            None,
            limits,
        )
        .unwrap(),
    );
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    backend.reset_io_counts();

    for i in 0..64u64 {
        pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
            .unwrap();
    }

    let flushes = backend.flushes.load(Ordering::Relaxed);
    let checkpoint_writes = backend.checkpoint_writes.lock().unwrap().len() as u64;
    let skipped = metrics
        .buffer_lv2_checkpoint_skipped_epochs
        .load(Ordering::Relaxed);
    assert!(flushes > 0, "every epoch still fdatasyncs");
    assert!(
        checkpoint_writes < flushes,
        "page writes must be amortised: writes={checkpoint_writes} flushes={flushes}"
    );
    assert!(skipped > 0, "skipped epochs must be attributed");
    drop(pool);

    // No `persist_checkpoints`: recovery starts from a LAGGING generation and
    // scans forward. Every acked append must still be there.
    let reopened = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0)),
        Duration::from_millis(10),
        4,
        1,
        Duration::from_secs(1),
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    )
    .unwrap();
    assert_eq!(reopened.pending_count(), 64);
    for i in 0..64u64 {
        assert_eq!(
            reopened
                .lookup("vol", Lba(i))
                .unwrap()
                .unwrap()
                .payload
                .unwrap()[0],
            i as u8
        );
    }
}

/// The order queue's bound holds with a recount only when the queue outgrows
/// the bound of the previous count (not one `DashMap::len` per append), and a
/// compaction keeps every live entry's seq in eviction order.
#[test]
fn payload_order_compaction_bounds_queue_and_keeps_live_seqs() {
    let (pool, _tmp) = create_pool(4096 + 4096 + 16 * 8192, Duration::from_millis(1));
    let shard = &pool.shards[0].shard;
    let mut live = Vec::new();
    for lba in 0..4u64 {
        let seq = pool
            .append("test-vol", Lba(lba), 1, &vec![0x5A; BLOCK_SIZE as usize], 0)
            .unwrap();
        assert_eq!(
            pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
            seq
        );
        live.push(seq);
    }
    let order_of = |shard: &BufferShard| shard.cached_payload_order.lock().clone();
    assert_eq!(order_of(shard).iter().copied().collect::<Vec<_>>(), live);

    // Seqs of entries that already left the buffer, as flushed appends leave them.
    let mut stale = 1u64 << 40;
    for _ in 0..3 * PAYLOAD_ORDER_MIN_LEN {
        shard.cached_payload_order.lock().push_back(stale);
        stale += 1;
        shard.compact_payload_cache_order_if_needed();
        let len = shard.cached_payload_order.lock().len();
        assert!(len <= PAYLOAD_ORDER_MIN_LEN, "order queue grew to {len}");
    }
    // Under the bound, no recount: the threshold is still the floor.
    assert_eq!(
        shard.payload_order_recount_at.load(Ordering::Relaxed),
        PAYLOAD_ORDER_MIN_LEN
    );
    let order = order_of(shard);
    let kept: Vec<u64> = order.iter().copied().filter(|s| live.contains(s)).collect();
    assert_eq!(kept, live, "live seqs must survive compaction in order");
}

// ---- packed checkpoint: fresh shards, recovery ---------------------------

fn open_packed_pool(
    backend: Arc<NoUringCountingBackend>,
    capacity: u64,
    limits: BufferRuntimeLimits,
) -> WriteBufferPool {
    WriteBufferPool::open_with_options_full_and_limits(
        backend,
        Duration::ZERO,
        4,
        1,
        Duration::from_secs(1),
        capacity,
        None,
        limits,
    )
    .unwrap()
}

fn assert_recovers(path: &std::path::Path, size: u64, capacity: u64, lbas: impl Iterator<Item = u64>) {
    let reopened = open_packed_pool(
        Arc::new(NoUringCountingBackend::open(path, size, 0)),
        capacity,
        BufferRuntimeLimits::default(),
    );
    let mut expected = 0u64;
    for i in lbas {
        expected += 1;
        assert_eq!(
            reopened
                .lookup("vol", Lba(i))
                .unwrap()
                .unwrap_or_else(|| panic!("acked lba {i} lost across reopen"))
                .payload
                .unwrap()[0],
            i as u8
        );
    }
    assert_eq!(reopened.pending_count(), expected);
}

/// A fresh v3 shard checkpoint is authoritative for an empty shard (open does
/// not scan it), so the amortised packed page write must not leave the first
/// epochs after creation acknowledged with only the fresh page on disk.
#[test]
fn amortised_packed_page_covers_a_fresh_pools_first_acked_epochs() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = open_packed_pool(
        backend,
        8 * 1024 * 1024,
        BufferRuntimeLimits::default().with_checkpoint_epoch_interval(8),
    );
    let ticket = pool
        .append_deferred("vol", Lba(3), 1, &[3u8; BLOCK_SIZE as usize], 1)
        .unwrap();
    ticket.wait().unwrap();
    drop(pool);
    assert_recovers(tmp.path(), size, 8 * 1024 * 1024, 3..4);
}

// ---- LV2 lane-publish ---------------------------------------------------

fn open_lane_publish_pool(
    backend: Arc<NoUringCountingBackend>,
    capacity: u64,
    lane_publish: bool,
    checkpoint_interval: usize,
) -> WriteBufferPool {
    open_packed_pool(
        backend,
        capacity,
        BufferRuntimeLimits::default()
            .with_lane_publish(lane_publish)
            .with_checkpoint_epoch_interval(checkpoint_interval),
    )
}

#[test]
fn lane_publish_acks_after_its_own_flush_and_recovers_every_acked_entry() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = Arc::new(open_lane_publish_pool(backend.clone(), 64 * 1024 * 1024, true, 2));
    let metrics = Arc::new(EngineMetrics::default());
    pool.attach_metrics(metrics.clone());
    backend.reset_io_counts();
    let before = lv2_lane_publish_stats();
    let start = Arc::new(std::sync::Barrier::new(65));
    let writers: Vec<_> = (0..64u64)
        .map(|i| {
            let pool = pool.clone();
            let start = start.clone();
            std::thread::spawn(move || {
                start.wait();
                pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
                    .unwrap();
            })
        })
        .collect();
    start.wait();
    for writer in writers {
        writer.join().unwrap();
    }
    let after = lv2_lane_publish_stats();
    assert!(after.lane_epochs > before.lane_epochs, "lanes never published");
    assert!(backend.flushes.load(Ordering::Relaxed) >= 1);
    assert!(metrics.buffer_sync_batches.load(Ordering::Relaxed) >= 4);
    // The page is written off the ack path; give the nudged thread a moment.
    let deadline = Instant::now() + Duration::from_secs(2);
    while lv2_lane_publish_stats().ckpt_pages == before.ckpt_pages {
        assert!(Instant::now() < deadline, "checkpoint thread never wrote a page");
        thread::sleep(Duration::from_millis(1));
    }
    drop(pool);
    assert_recovers(tmp.path(), size, 64 * 1024 * 1024, 0..64);
}

/// Normally the page trails off the ack path: once every shard has a real
/// position on disk, failing page writes do not hold acks back, and a reopen
/// from the stale page (no clean shutdown) still finds every acknowledged
/// entry by scanning forward from it.
#[test]
fn lane_publish_acks_do_not_wait_for_a_trailing_checkpoint_page() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = open_lane_publish_pool(backend.clone(), 8 * 1024 * 1024, true, 1);
    for i in 0..64u64 {
        pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
            .unwrap();
    }
    let warm = lv2_lane_publish_stats();
    backend.fail_packed_writes.store(true, Ordering::Release);
    for i in 64..68u64 {
        let ticket = pool
            .append_deferred("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
            .unwrap();
        ticket.wait().unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while lv2_lane_publish_stats().ckpt_failures == warm.ckpt_failures {
        assert!(Instant::now() < deadline, "the failing page write was never attempted");
        thread::sleep(Duration::from_millis(1));
    }
    drop(pool);
    assert_recovers(tmp.path(), size, 8 * 1024 * 1024, 0..68);
}

/// The page may trail only so far (open's forward scan crosses one ring
/// wrap): with page writes failing, acks stop once the checkpoint thread is
/// `max_uncovered` epochs behind, and resume when a page lands.
#[test]
fn lane_publish_fails_closed_when_the_page_writer_falls_too_far_behind() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 64 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = Arc::new(open_lane_publish_pool(backend.clone(), 8 * 1024 * 1024, true, 1));
    for i in 0..64u64 {
        pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
            .unwrap();
    }
    backend.fail_packed_writes.store(true, Ordering::Release);
    let done = Arc::new(AtomicU64::new(0));
    let writer = {
        let pool = pool.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            for i in 64..96u64 {
                pool.append("vol", Lba(i), 1, &[i as u8; BLOCK_SIZE as usize], 1)
                    .unwrap();
                done.fetch_add(1, Ordering::Release);
            }
        })
    };
    thread::sleep(Duration::from_millis(300));
    let stalled_at = done.load(Ordering::Acquire);
    assert!(stalled_at < 32, "acks kept flowing with the page {stalled_at} epochs stale");
    backend.fail_packed_writes.store(false, Ordering::Release);
    writer.join().unwrap();
    drop(pool);
    assert_recovers(tmp.path(), size, 8 * 1024 * 1024, 0..96);
}

/// Flipping lane-publish on a running loop never loses or reorders an ack:
/// a shard rides one lane, so its batches keep their order whichever thread
/// publishes them.
#[test]
fn lane_publish_flipped_mid_run_keeps_every_acked_entry() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 128 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let backend = Arc::new(NoUringCountingBackend::open(tmp.path(), size, 0));
    let pool = Arc::new(open_lane_publish_pool(backend.clone(), 64 * 1024 * 1024, false, 2));
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..8u64)
        .map(|w| {
            let pool = pool.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut written = Vec::new();
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) && i < 200 {
                    let lba = w * 1000 + i;
                    pool.append("vol", Lba(lba), 1, &[lba as u8; BLOCK_SIZE as usize], 1)
                        .unwrap();
                    written.push(lba);
                    i += 1;
                }
                written
            })
        })
        .collect();
    for round in 0..20 {
        pool.set_lane_publish_for_test(round % 2 == 0);
        thread::sleep(Duration::from_millis(3));
    }
    stop.store(true, Ordering::Relaxed);
    let mut acked = Vec::new();
    for writer in writers {
        acked.extend(writer.join().unwrap());
    }
    drop(pool);
    acked.sort_unstable();
    assert_recovers(tmp.path(), size, 64 * 1024 * 1024, acked.into_iter());
}

#[test]
fn packed_generation_reservation_never_hands_out_a_number_twice() {
    let checkpoint = ShardCheckpoint {
        head_offset: 0,
        tail_offset: 0,
        max_seq: 1,
        used_bytes: 0,
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };
    let mut state = PackedCheckpointState::new(5, vec![checkpoint; 4]).unwrap();
    // Lane-publish thread reserves 6 and writes it outside the mutex...
    let (reserved, snapshot) = state.reserve_pending().unwrap();
    assert_eq!(reserved, 6);
    // ...meanwhile the coordinator (or clean shutdown) takes the mutex.
    let next = state.next_generation().unwrap();
    assert_eq!(next, 7, "a second writer must skip the reserved number");
    state.fold_pending(0, ShardCheckpoint { max_seq: 9, ..checkpoint });
    state.encode_pending(next).unwrap();
    state.commit_pending(next);
    assert_eq!(state.generation, 7);
    // The older page landing late must not roll the committed table back.
    state.commit_written(reserved, snapshot);
    assert_eq!(state.generation, 7);
    assert_eq!(state.checkpoints[0].max_seq, 9);
    // A newer reserved page does install, and pending keeps moving forward.
    state.fold_pending(1, ShardCheckpoint { max_seq: 12, ..checkpoint });
    let (g, snap) = state.reserve_pending().unwrap();
    assert_eq!(g, 8);
    state.commit_written(g, snap);
    assert_eq!(state.generation, 8);
    assert_eq!(state.checkpoints[1].max_seq, 12);
    assert_eq!(state.pending_checkpoints[0].max_seq, 9);
}


/// Compressed and raw entries next to each other: read back while running,
/// after a deleted volume was marked in the log, and after a crash.
#[test]
fn compressed_entries_survive_eviction_deletion_and_a_crash() {
    for path in [
        ReorderConsumerPath::Serial,
        ReorderConsumerPath::Global,
        ReorderConsumerPath::UringPipeline,
    ] {
        let size = 64 << 20;
        let tmp = NamedTempFile::new().unwrap();
        tmp.as_file().set_len(size).unwrap();
        let pool = open_reorder_test_pool(path, tmp.path(), size).unwrap();
        let mut expected = Vec::new();
        for i in 0..240u64 {
            pool.set_compress_log(i % 5 != 4);
            let lba_count = [1u32, 4, 7, 32][i as usize % 4];
            let mut noise = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            // A third each: incompressible, a quarter zeros, one repeated byte.
            let payload: Vec<u8> = (0..lba_count as usize * BLOCK_SIZE as usize)
                .map(|at| {
                    noise = noise.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    match i % 3 {
                        0 => (noise >> 56) as u8,
                        1 if at % 4096 >= 1024 => (noise >> 56) as u8,
                        1 => 0,
                        _ => i as u8,
                    }
                })
                .collect();
            let vol = if i % 7 == 3 { "deleted" } else { "kept" };
            let seq = pool.append(vol, Lba(i * 64), lba_count, &payload, 5).unwrap();
            expected.push((seq, vol, Lba(i * 64), lba_count, payload));
        }
        let log_blocks = |pool: &WriteBufferPool| -> u64 {
            let pending = pool.shards.iter().flat_map(|s| s.shard.pending_entries_arc_snapshot());
            pending.map(|entry| u64::from(entry.disk_len / BLOCK_SIZE)).sum()
        };
        let data_blocks: u64 = expected.iter().map(|entry| u64::from(entry.3)).sum();
        assert!(log_blocks(&pool) < data_blocks, "{path:?}: {}", log_blocks(&pool));

        let check = |pool: &WriteBufferPool, deleted: bool| {
            for (_, vol, lba, lba_count, payload) in &expected {
                let got = pool.lookup(vol, *lba).unwrap();
                if deleted && *vol == "deleted" {
                    assert!(got.is_none(), "{path:?}: {lba:?} came back");
                    continue;
                }
                let got = got.unwrap_or_else(|| panic!("{path:?}: {lba:?} is lost"));
                assert_eq!(got.lba_count, *lba_count);
                assert!(got.payload.unwrap()[..] == payload[..], "{path:?}: {lba:?}");
            }
        };
        let evict = |pool: &WriteBufferPool| {
            let seqs: Vec<u64> = expected.iter().map(|entry| entry.0).collect();
            pool.shards.iter().for_each(|s| s.shard.evict_hydrated_payloads(&seqs));
            assert_eq!(pool.payload_memory_bytes(), 0);
        };
        evict(&pool);
        check(&pool, false);
        pool.purge_volume("deleted").unwrap();
        evict(&pool);
        check(&pool, true);

        let image = NamedTempFile::new().unwrap();
        std::fs::copy(tmp.path(), image.path()).unwrap();
        let crashed = open_reorder_test_pool(path, image.path(), size).unwrap();
        check(&crashed, true);
        assert_eq!(crashed.pending_count(), pool.pending_count());
    }
}

// ---- recovery of a ring that wraps ---------------------------------------

/// Writes `entries` (first slot, seq, blocks of data) into a ring of `slots` slots, later
/// ones over earlier ones, and recovers it. An entry takes one slot more than it has blocks.
/// Checkpoint: (tail slot, head slot, used slots, max seq, (tail seq, head seq)); those of
/// older versions have zeros there.
fn recover_ring(
    slots: u64,
    entries: &[(u64, u64, u32)],
    (tail, head, used, max_seq, (tail_seq, head_seq)): (u64, u64, u64, u64, (u64, u64)),
) -> (Vec<u64>, ScanResult) {
    let slot = BufferShard::slot_size();
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(slots * slot).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), slots * slot).unwrap();
    for (at, seq, blocks) in entries {
        let payload = vec![*seq as u8; (blocks * BLOCK_SIZE) as usize];
        let crc = crc32fast::hash(&payload);
        let encoded =
            BufferEntry::encode(*seq, "ring", Lba(*seq), *blocks, crc, false, 1, &payload).unwrap();
        assert_eq!(encoded.len() as u64, (u64::from(*blocks) + 1) * slot);
        dev.write_at(&encoded, at * slot).unwrap();
    }
    let pending_entries = fast_dashmap(DASHMAP_SHARDS);
    let scan = BufferShard::rebuild_indices_guided(
        &dev,
        slots * slot,
        &ShardCheckpoint {
            head_offset: head * slot,
            tail_offset: tail * slot,
            max_seq,
            used_bytes: used * slot,
            tail_seq,
            head_seq,
            acknowledged_seq: 0,
            linked: LinkedFrom::default(),
        },
        &fast_dashmap(DASHMAP_SHARDS),
        &fast_dashmap(DASHMAP_SHARDS),
        &fast_dashmap(DASHMAP_SHARDS),
        &pending_entries,
        &AtomicU64::new(0),
    )
    .unwrap();
    let mut seqs: Vec<u64> = pending_entries.iter().map(|entry| *entry.key()).collect();
    seqs.sort_unstable();
    (seqs, scan)
}

fn ring_slots(scan: &ScanResult) -> (u64, u64, u64) {
    let slot = BufferShard::slot_size();
    (scan.tail_offset / slot, scan.head_offset / slot, scan.used_bytes / slot)
}

#[test]
fn recovery_reads_a_ring_that_is_exactly_full() {
    let entries = [(4, 5, 1), (6, 6, 1), (0, 7, 1), (2, 8, 1)];
    for seqs in [(5, 8), (0, 0)] {
        let (seqs, scan) = recover_ring(8, &entries, (4, 4, 8, 8, seqs));
        assert_eq!(seqs, [5, 6, 7, 8]);
        assert_eq!(ring_slots(&scan), (4, 4, 8));
    }
}

#[test]
fn recovery_steps_over_an_old_entry_where_the_ring_ends() {
    // Entry 7 did not fit into slots 8..10, where entry 2 of the lap before still is. The
    // checkpoint is from before entry 7.
    let entries = [(8, 2, 1), (4, 5, 1), (6, 6, 1), (0, 7, 2)];
    for seqs in [(5, 6), (0, 0)] {
        let (seqs, scan) = recover_ring(10, &entries, (4, 8, 4, 6, seqs));
        assert_eq!(seqs, [5, 6, 7]);
        assert_eq!(ring_slots(&scan), (4, 3, 9), "the gap is in use too");
    }
}

#[test]
fn recovery_does_not_bring_back_an_old_entry_from_the_gap() {
    let entries = [(8, 2, 1), (4, 5, 1), (6, 6, 1), (0, 7, 2)];
    for seqs in [(5, 7), (0, 0)] {
        let (seqs, scan) = recover_ring(10, &entries, (4, 3, 9, 7, seqs));
        assert_eq!(seqs, [5, 6, 7]);
        assert_eq!(ring_slots(&scan), (4, 3, 9));
    }
    // The same with nothing left in front of the gap: the tail is past it by now, and entry 8
    // took the place of 5 and 6.
    let entries = [(8, 2, 1), (0, 7, 2), (3, 8, 4)];
    let (seqs, scan) = recover_ring(10, &entries, (4, 3, 9, 7, (5, 7)));
    assert_eq!(seqs, [7, 8]);
    assert_eq!(ring_slots(&scan), (0, 8, 8));
}

#[test]
fn recovery_keeps_older_entries_behind_newer_ones() {
    // Since the checkpoint, entry 5 at the tail was reclaimed and entry 10 took its place.
    let entries = [(0, 5, 1), (2, 6, 1), (4, 7, 1), (6, 8, 1), (8, 9, 1), (0, 10, 1)];
    for seqs in [(5, 8), (0, 0)] {
        let (seqs, scan) = recover_ring(10, &entries, (0, 8, 8, 8, seqs));
        assert_eq!(seqs, [6, 7, 8, 9, 10]);
        assert_eq!(ring_slots(&scan), (2, 2, 10));
    }
}

#[test]
fn recovery_drops_an_entry_the_ring_has_skipped_since_the_checkpoint() {
    // Slot 8 held the tail, entry 5, and slot 0 entry 6. Both were reclaimed; entry 9 did not
    // fit into the last two slots and overwrote 6.
    let entries = [(8, 5, 1), (0, 6, 1), (3, 7, 1), (5, 8, 2), (0, 9, 2)];
    let (seqs, scan) = recover_ring(10, &entries, (8, 5, 7, 7, (5, 7)));
    assert_eq!(seqs, [7, 8, 9]);
    assert_eq!(ring_slots(&scan), (3, 3, 10));
}

#[test]
fn recovery_ignores_old_entries_in_reserved_space() {
    // Space was reserved for entries 20 (slots 2..4) and 21, neither reached the disk.
    let old = [(2, 3, 1), (4, 4, 1), (6, 5, 1)];
    let (seqs, scan) = recover_ring(10, &old, (2, 6, 4, 20, (20, 21)));
    assert!(seqs.is_empty(), "{seqs:?}");
    assert_eq!(scan.used_bytes, 0);
    // Entry 20 did.
    let entries = [(2, 3, 1), (4, 4, 1), (6, 5, 1), (2, 20, 1)];
    let (seqs, scan) = recover_ring(10, &entries, (2, 6, 4, 20, (20, 21)));
    assert_eq!(seqs, [20]);
    assert_eq!(ring_slots(&scan), (2, 4, 2));
}

#[test]
fn recovery_knows_the_entry_at_zero_that_the_checkpoint_counts() {
    // Entry 6 had its space, and was written after the checkpoint.
    let entries = [(8, 5, 1), (0, 6, 5)];
    let (seqs, scan) = recover_ring(10, &entries, (8, 6, 8, 5, (5, 6)));
    assert_eq!(seqs, [5, 6]);
    assert_eq!(ring_slots(&scan), (8, 6, 8));
}

/// Entries 5 and 6 at the tail were reclaimed, and 10 to 14 on their way, when the first run
/// crashed. Only 11 and 14, in the place of 6, reached the disk. A log of an older version
/// has nothing that tells them from user data, so they are left out. Then they must neither
/// appear at a later recovery nor hide what is behind them.
#[test]
fn recovery_erases_what_it_leaves_out() {
    let entries = [(2, 5, 1), (4, 6, 1), (6, 7, 1), (8, 8, 1), (12, 11, 1), (4, 14, 1)];
    let (first, scan) = recover_ring(14, &entries, (2, 10, 8, 8, (5, 8)));
    assert_eq!(first, [5, 7, 8]);
    let slot = BufferShard::slot_size();
    assert_eq!(scan.erase, [4 * slot, 12 * slot]);

    let tmp = NamedTempFile::new().unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), 14 * slot).unwrap();
    dev.write_at(&vec![0xAB; 14 * slot as usize], 0).unwrap();
    BufferShard::settle_device(&dev, LinkedFrom::default(), &scan).unwrap();
    let mut ring = vec![0u8; 14 * slot as usize];
    dev.read_at(&mut ring, 0).unwrap();
    for (at, block) in ring.chunks(slot as usize).enumerate() {
        let expected = if at == 4 || at == 12 { 0 } else { 0xAB };
        assert!(block.iter().all(|byte| *byte == expected), "block {at}");
    }

    // The next run has written nothing.
    let entries = [(2, 5, 1), (6, 7, 1), (8, 8, 1)];
    let (tail, head, used) = ring_slots(&scan);
    let max_seq = scan.max_seq + LOST_SEQ_ROOM;
    let (second, scan) = recover_ring(14, &entries, (tail, head, used, max_seq, (5, max_seq)));
    assert_eq!(first, second);
    assert!(scan.erase.is_empty());
}

/// In a log of an older version nothing tells whether entry 6 was damaged or never complete.
/// It is left out for good: the next recovery must not find it and take it for damaged.
#[test]
fn recovery_erases_an_incomplete_entry_of_an_old_log() {
    let entries = [(2, 5, 1), (4, 6, 2), (7, 7, 1), (5, 0, 1)];
    let (seqs, scan) = recover_ring(14, &entries, (2, 9, 7, 7, (5, 7)));
    assert_eq!(seqs, [5, 7]);
    assert_eq!(scan.erase, [4 * BufferShard::slot_size()]);
    assert_eq!(scan.damage, LogDamage::default());
}

/// A block of user data that is an entry itself, at the start of the region that the
/// checkpoint counts, inside of an entry written since.
#[test]
fn recovery_does_not_erase_data_that_looks_like_an_entry() {
    let slot = BufferShard::slot_size() as usize;
    let block = [7u8; BLOCK_SIZE as usize];
    let crc = crc32fast::hash(&block);
    let inner = BufferEntry::encode(99, "ring", Lba(9), 1, crc, false, 1, &block).unwrap();
    assert!(BufferEntry::from_bytes(&inner).is_some());
    let mut payload = vec![0u8; 3 * slot];
    // The header and the name of the outer one take 52 bytes: this is slot 2 of the ring.
    payload[2 * slot - 52..].copy_from_slice(&inner[..slot + 52]);
    let tmp = NamedTempFile::new().unwrap();
    let size = 12 * slot as u64;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let put = |at: u64, seq: u64, payload: &[u8]| {
        let blocks = (payload.len() / slot) as u32;
        let crc = crc32fast::hash(payload);
        let entry =
            BufferEntry::encode(seq, "ring", Lba(seq * 8), blocks, crc, false, 1, payload).unwrap();
        dev.write_at(&entry, at * slot as u64).unwrap();
    };
    put(4, 6, &[1; BLOCK_SIZE as usize]);
    put(6, 7, &[2; BLOCK_SIZE as usize]);
    put(8, 8, &vec![3; 3 * slot]);
    put(0, 9, &payload);
    let pending_entries = fast_dashmap(DASHMAP_SHARDS);
    // Tail at slot 2, the inside of entry 9 by now, where entry 5 was.
    let checkpoint = ShardCheckpoint {
        head_offset: 8 * slot as u64,
        tail_offset: 2 * slot as u64,
        max_seq: 7,
        used_bytes: 6 * slot as u64,
        tail_seq: 5,
        head_seq: 7,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
    };
    let scan = BufferShard::rebuild_indices_guided(
        &dev,
        size,
        &checkpoint,
        &fast_dashmap(DASHMAP_SHARDS),
        &fast_dashmap(DASHMAP_SHARDS),
        &fast_dashmap(DASHMAP_SHARDS),
        &pending_entries,
        &AtomicU64::new(0),
    )
    .unwrap();
    let mut seqs: Vec<u64> = pending_entries.iter().map(|entry| *entry.key()).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, [6, 7, 8, 9]);
    assert!(scan.erase.is_empty(), "{:?}", scan.erase);
}

/// A write is lost in a crash although a later one, never acknowledged either, reached the
/// disk. That one is there from then on, until the next run writes the same block, and
/// crashes too.
#[test]
fn a_write_that_was_never_acknowledged_does_not_hide_a_newer_one() {
    for (shards, used_before) in [(1, true), (4, true), (1, false), (4, false)] {
        let size = (1 + shards + 100 * shards) * u64::from(BLOCK_SIZE);
        let open = |file: &NamedTempFile| {
            WriteBufferPool::open_with_options_full_and_limits(
                Arc::new(NoUringCountingBackend::open(file.path(), size, 0)),
                Duration::ZERO,
                shards as usize,
                16,
                Duration::from_secs(1),
                0,
                None,
                BufferRuntimeLimits::default().with_checkpoint_epoch_interval(8),
            )
            .unwrap()
        };
        let copy = |file: &NamedTempFile| {
            let image = NamedTempFile::new().unwrap();
            std::fs::copy(file.path(), image.path()).unwrap();
            image
        };
        let block = |content: u8| [content; BLOCK_SIZE as usize];
        let file = NamedTempFile::new().unwrap();
        file.as_file().set_len(size).unwrap();
        if used_before {
            open(&file).append("vol", Lba(64), 1, &block(1), 1).unwrap();
        }

        let pool = open(&file);
        let crashed = copy(&file);
        let never_there = pool.append("vol", Lba(128), 1, &block(2), 1).unwrap();
        let written = pool.append("vol", Lba(0), 1, &block(3), 1).unwrap();
        let entry = pool.pending_entry_arc(written).unwrap();
        let at = (1 + shards) * u64::from(BLOCK_SIZE) + entry.disk_offset;
        let mut bytes = vec![0u8; entry.disk_len as usize];
        pool.root_device.read_at(&mut bytes, at).unwrap();
        // As if both had been on their way at once.
        let key = pool.shards[pool.shard_for_lba(Lba(0))].shard.link_key;
        EntryLink { previous: never_there, acknowledged: 0 }
            .write(key, written, entry.disk_offset, &mut bytes);
        RawDevice::open_or_create(crashed.path(), size).unwrap().write_at(&bytes, at).unwrap();

        let content = |pool: &WriteBufferPool| {
            pool.lookup("vol", Lba(0)).unwrap().unwrap().payload.unwrap()[0]
        };
        for _ in 0..2 {
            let pool = open(&crashed);
            assert_eq!(content(&pool), 3);
            assert_eq!(pool.shard_snapshots().iter().map(|shard| shard.lost_entries).sum::<usize>(), 0);
        }
        open(&crashed).append("vol", Lba(0), 1, &block(4), 1).unwrap();
        let pool = open(&copy(&crashed));
        assert_eq!(content(&pool), 4, "{shards} shards, used before: {used_before}");
        assert_eq!(pool.shard_snapshots().iter().map(|shard| shard.lost_entries).sum::<usize>(), 0);
    }
}

/// What metadb has applied but not made durable is only in the log.
#[test]
fn deleting_a_volume_keeps_the_applied_writes_of_the_others() {
    for path in [ReorderConsumerPath::Serial, ReorderConsumerPath::Global] {
        let size = 4 << 20;
        let file = NamedTempFile::new().unwrap();
        file.as_file().set_len(size).unwrap();
        let pool = open_reorder_test_pool(path, file.path(), size).unwrap();
        let block = [7u8; BLOCK_SIZE as usize];
        let seq = pool.append("kept", Lba(0), 1, &block, 1).unwrap();
        pool.mark_applied(seq, Lba(0), 1).unwrap();
        for lba in 0..64 {
            pool.append("deleted", Lba(lba), 1, &block, 1).unwrap();
        }
        pool.purge_volume("deleted").unwrap();
        pool.persist_checkpoints().unwrap();
        let image = NamedTempFile::new().unwrap();
        std::fs::copy(file.path(), image.path()).unwrap();
        let crashed = open_reorder_test_pool(path, image.path(), size).unwrap();
        assert!(crashed.lookup("kept", Lba(0)).unwrap().is_some(), "{path:?}");
        assert!(crashed.lookup("deleted", Lba(0)).unwrap().is_none());
        // Once metadb has it, the space is free again.
        pool.durable_seq_handle().store(pool.applied_frontier(), Ordering::Release);
        pool.release_below(pool.applied_frontier()).unwrap();
        assert!(pool.physical_is_empty(), "{path:?}");
    }
}

/// Entries that were written but never acknowledged stay on the disk behind the first hole. A
/// later run must not number its own entries such that they look like the continuation.
#[test]
fn sequence_numbers_leave_room_for_entries_a_crash_lost() {
    let (pool, tmp) = create_pool(1 << 20, Duration::ZERO);
    let block = [7u8; BLOCK_SIZE as usize];
    let seq = pool.append("vol", Lba(0), 1, &block, 1).unwrap();
    drop(pool);
    let dev = RawDevice::open_or_create(tmp.path(), 1 << 20).unwrap();
    let pool = WriteBufferPool::open_with_group_commit_wait(dev, Duration::ZERO).unwrap();
    assert!(pool.append("vol", Lba(1), 1, &block, 1).unwrap() > seq + 100_000);
}

/// Small rings that wrap and fill up all the time, crashed over and over. After each crash an
/// address reads as its last acknowledged write, or, if that one had been flushed, as nothing.
#[test]
fn acknowledged_writes_survive_crashes_of_a_wrapping_ring() {
    for (path, lane_publish, seed) in [
        (ReorderConsumerPath::Serial, false, 1u64),
        (ReorderConsumerPath::Global, false, 2),
        (ReorderConsumerPath::Global, true, 3),
        (ReorderConsumerPath::UringPipeline, false, 4),
    ] {
        // For more than a run in passing.
        let seed = seed + std::env::var("CRASH_SEED").map_or(0, |n| n.parse::<u64>().unwrap() * 100);
        let mut random = seed;
        let mut next = move |below: u64| {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (random >> 33) % below
        };
        let shards = if matches!(path, ReorderConsumerPath::Global) { 4 } else { 1 };
        // Superblock and checkpoints in front, 97 blocks per shard: more than the eight
        // entries that may be written until the next checkpoint page.
        let size = (1 + shards + 97 * shards) * u64::from(BLOCK_SIZE);
        let open = |file: &std::path::Path| {
            let backend: Arc<dyn BlockBackend> = if shards == 4 {
                Arc::new(NoUringCountingBackend::open(file, size, 0))
            } else {
                Arc::new(RawDevice::open_or_create(file, size).unwrap())
            };
            let uring = matches!(path, ReorderConsumerPath::UringPipeline).then_some(64);
            let limits = BufferRuntimeLimits::default()
                .with_checkpoint_epoch_interval(8)
                .with_lane_publish(lane_publish);
            WriteBufferPool::open_with_options_full_and_limits(
                backend,
                Duration::ZERO,
                shards as usize,
                1,
                Duration::from_millis(1),
                1 << 20,
                uring,
                limits,
            )
            .unwrap()
        };
        let mut file = NamedTempFile::new().unwrap();
        file.as_file().set_len(size).unwrap();
        let mut pool = open(file.path());
        // Per address: the last acknowledged seq and its content.
        let mut newest: HashMap<u64, (u64, u8)> = HashMap::new();
        let mut unflushed: std::collections::BTreeMap<u64, u64> = Default::default();
        let mut full = 0;
        for step in 0..1000u64 {
            let lba = next(48);
            pool.set_compress_log(next(2) == 0);
            let blocks = 1 + next(6) as u32;
            // Constant content compresses into one block, noise not at all.
            let content = next(256) as u8;
            let mut payload = vec![content; (blocks * BLOCK_SIZE) as usize];
            if next(2) == 0 {
                payload.iter_mut().skip(1).for_each(|byte| *byte = next(256) as u8);
            }
            let mut tries = 0;
            let seq = loop {
                tries += 1;
                assert!(tries < 200, "{path:?} step {step}: no space with {unflushed:?}");
                match pool.append("ring", Lba(lba * 16), blocks, &payload, 1) {
                    Ok(seq) => break seq,
                    Err(OnyxError::BufferPoolFull(_)) => full += 1,
                    Err(error) => panic!("{path:?}: {error}"),
                }
                for _ in 0..1 + next(3) {
                    let Some((seq, lba)) = unflushed.pop_first() else { break };
                    if let Some(entry) = pool.pending_entry_arc(seq) {
                        pool.mark_applied(seq, Lba(lba * 16), entry.lba_count).unwrap();
                    }
                }
                let flushed = unflushed.first_key_value().map_or(u64::MAX, |(seq, _)| seq - 1);
                pool.durable_seq_handle().store(flushed, Ordering::Release);
                pool.release_below(flushed).unwrap();
                if next(4) == 0 {
                    pool.try_persist_checkpoints().unwrap();
                }
            };
            newest.insert(lba, (seq, content));
            unflushed.insert(seq, lba);
            if next(20) != 0 {
                continue;
            }
            let image = NamedTempFile::new().unwrap();
            std::fs::copy(file.path(), image.path()).unwrap();
            let crashed = open(image.path());
            for (lba, (seq, content)) in &newest {
                match crashed.lookup("ring", Lba(lba * 16)).unwrap() {
                    Some(got) => {
                        assert_eq!(got.seq, *seq, "{path:?} step {step}: old data at {lba}");
                        assert_eq!(got.payload.unwrap()[0], *content);
                    }
                    None => assert!(
                        !unflushed.contains_key(seq),
                        "{path:?} step {step}: lost seq {seq} at {lba}"
                    ),
                }
            }
            // Go on from the crashed state, where flushed entries are to be flushed again.
            drop(std::mem::replace(&mut pool, crashed));
            file = image;
            unflushed.clear();
            for entry in pool.shards.iter().flat_map(|s| s.shard.pending_entries_arc_snapshot()) {
                unflushed.insert(entry.seq, entry.start_lba.0 / 16);
            }
        }
        // That it comes to that at all. With any other seed it may be less.
        let usual = std::env::var_os("CRASH_SEED").is_none();
        assert!(!usual || full > 100, "{path:?}: the ring was full {full} times");
    }
}

/// A discard that had to wait for a snapshot is for what was written before it. What comes in
/// while it is done stays.
#[test]
fn a_discard_forgets_pending_writes_but_not_newer_ones() {
    let (pool, _file) = create_pool(4096 * 512, Duration::ZERO);
    let pool = Arc::new(pool);
    let write = |lba: u64| pool.append("v", Lba(lba), 1, &[7; 4096], 1).unwrap();
    let latest = |lba: u64, seq: u64| {
        let found = pool.lookup("v", Lba(lba)).unwrap().is_some_and(|entry| entry.seq == seq);
        assert_eq!(found, pool.is_latest_lba_seq("v", Lba(lba), seq, 1));
        found
    };
    let hold = pool.hold_writes("v");
    let old: Vec<u64> = (0..6).map(write).collect();
    assert!(pool.defer_discard("v", Lba(1), 4));
    // Takes this block out of it.
    let after = write(2);
    hold.release_writes();
    let mut newer = 0;
    let mut deleted = Vec::new();
    while let Some((start, lbas)) = hold.next_discard() {
        let delete = |from: Lba, to: Lba| {
            if from.0 == 3 && newer == 0 {
                newer = write(4);
            }
            deleted.push(from.0..to.0);
            Ok(())
        };
        pool.discard("v", start, lbas as u32, true, delete).unwrap();
    }
    assert_eq!(deleted, [1..2, 1..2, 3..5, 3..5]);
    let there: Vec<bool> = (0..6).map(|lba| latest(lba, old[lba as usize])).collect();
    assert_eq!(there, [true, false, false, false, false, true]);
    assert!(latest(2, after) && latest(4, newer));

    // One that does not have to wait takes everything, and looks no further without pending
    // writes.
    drop(hold);
    let mut deleted = Vec::new();
    pool.discard("v", Lba(0), 5, false, |from, to| Ok(deleted.push(from.0..to.0))).unwrap();
    pool.discard("v", Lba(1000), 5, false, |from, to| Ok(deleted.push(from.0..to.0))).unwrap();
    assert_eq!(deleted, [0..5, 0..5, 1000..1005]);
    assert!(!latest(0, old[0]) && !latest(2, after) && !latest(4, newer) && latest(5, old[5]));
}

fn move_block(pool: &WriteBufferPool, lba: u64) -> OnyxResult<bool> {
    let source = crate::space::extent::Extent::new(crate::types::Pba(4096), 1);
    let moved =
        pool.append_relocation_deferred_checked("v", Lba(lba), 1, &[9; 4096], 1, source, || Ok(true));
    moved.map(|ticket| ticket.is_some())
}

/// Appends wait for space as long as it takes, and hold their blocks meanwhile. A discard must
/// not wait for them: the log may have no space until it is done.
#[test]
fn a_discard_does_not_wait_for_an_append_that_waits_for_space() {
    // For two entries.
    let file = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 2 * 8192 + 4096;
    file.as_file().set_len(size).unwrap();
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        Arc::new(NoUringCountingBackend::open(file.path(), size, 0)),
        Duration::ZERO,
        1,
        1,
        Duration::MAX,
        64 * 1024 * 1024,
        None,
        BufferRuntimeLimits::default(),
    );
    let pool = Arc::new(pool.unwrap());
    let write = |vol: &str, lba: u64| pool.append(vol, Lba(lba), 1, &[7; 4096], 1).unwrap();
    // The log cannot give up the first one until the discard is done.
    let hold = pool.hold_writes("v");
    let seq = write("v", 5);
    write("w", 0);
    assert!(pool.defer_discard("v", Lba(5), 1));
    hold.release_writes();
    let (start, lbas) = hold.next_discard().unwrap();
    assert!(pool.is_held("v", seq, start, 1));
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| pool.append("v", Lba(5), 1, &[8; 4096], 1));
        while pool.try_lock_append_order("v", Lba(5), 1, Duration::ZERO).is_some() {
            std::thread::sleep(Duration::from_millis(1));
        }
        let discard =
            scope.spawn(|| pool.discard("v", start, lbas as u32, true, |_, _| Ok(())).unwrap());
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while !discard.is_finished() && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
        let in_time = discard.is_finished() && !waiting.is_finished();
        pool.fence_meta("the test is over");
        waiting.join().unwrap().unwrap_err();
        assert!(in_time);
    });
    assert!(!pool.is_latest_lba_seq("v", Lba(5), seq, 1));
    assert!(hold.next_discard().is_none());
}

/// What GC moves is no newer write, whenever it comes.
#[test]
fn a_discard_takes_what_was_moved_as_well() {
    let (pool, _file) = create_pool(4096 * 512, Duration::ZERO);
    let pool = Arc::new(pool);
    let there = |lba: u64| pool.lookup("v", Lba(lba)).unwrap().is_some();
    let hold = pool.hold_writes("v");
    assert!(pool.defer_discard("v", Lba(0), 4));
    assert!(move_block(&pool, 1).unwrap() && there(1));
    hold.release_writes();
    let (start, lbas) = hold.next_discard().unwrap();
    assert_eq!((start, lbas), (Lba(0), 4));
    assert!(move_block(&pool, 2).unwrap() && there(2));
    let mut deleted = Vec::new();
    let delete = |from: Lba, to: Lba| {
        // Too late to be found by the discard. So it is not moved at all.
        assert!(!move_block(&pool, 3).unwrap() && move_block(&pool, 4).unwrap());
        assert!(pool.enter_move("v", Lba(0), 1).is_none() && pool.enter_move("w", Lba(0), 1).is_some());
        deleted.push(from.0..to.0);
        Ok(())
    };
    pool.discard("v", start, lbas as u32, true, delete).unwrap();
    assert_eq!(deleted, [0..4, 0..4]);
    assert_eq!((0..5).map(there).collect::<Vec<_>>(), [false, false, false, false, true]);
    assert!(move_block(&pool, 3).unwrap());
}

/// One that is under way has seen the mapping, and comes first.
#[test]
fn a_discard_waits_for_moves_that_have_begun() {
    let (pool, _file) = create_pool(4096 * 512, Duration::ZERO);
    let moving = pool.enter_move("v", Lba(7), 1).unwrap();
    std::thread::scope(|scope| {
        let discard = scope.spawn(|| pool.discard("v", Lba(0), 10, false, |_, _| Ok(())).unwrap());
        while pool.enter_move("v", Lba(9), 1).is_some() {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(!discard.is_finished());
        drop(moving);
    });
    assert!(pool.enter_move("v", Lba(9), 1).is_some());
}
