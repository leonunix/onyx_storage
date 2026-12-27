use super::*;
use crate::mem::payload::Payload;

#[test]
fn stalled_lease_requires_both_old_seq_and_idle_writer() {
    assert!(!BufferFlusher::stalled_lease_ready(
        Duration::from_secs(29),
        Duration::from_secs(60)
    ));
    assert!(!BufferFlusher::stalled_lease_ready(
        Duration::from_secs(60),
        Duration::from_secs(4)
    ));
    assert!(BufferFlusher::stalled_lease_ready(
        Duration::from_secs(30),
        Duration::from_secs(5)
    ));
}

#[test]
fn compress_loop_keeps_none_payload_scattered_until_writer() {
    let metrics = EngineMetrics::default();
    let running = AtomicBool::new(true);
    let (tx, rx) = bounded::<CoalesceUnit>(1);
    let (out_tx, out_rx) = bounded::<CompressedUnit>(1);

    let raw: Vec<u8> = (0..4 * BLOCK_SIZE as usize)
        .map(|idx| (idx as u8).wrapping_mul(31))
        .collect();
    let raw_arc = Payload::from(raw.clone());
    let raw_blocks = (0..4)
        .map(|i| crate::buffer::pipeline::RawBlockRef {
            payload: raw_arc.clone(),
            offset: i * BLOCK_SIZE as usize,
            relocation_source: None,
        })
        .collect();
    tx.send(CoalesceUnit {
        shard_idx: 0,
        vol_id: "flush-race".into(),
        start_lba: Lba(20_000),
        lba_count: 4,
        raw_blocks,
        compression: CompressionAlgo::None,
        vol_created_at: 1,
        seq_lba_ranges: vec![(1, Lba(20_000), 4)],
        dedup_skipped: false,
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    })
    .unwrap();
    drop(tx);

    let route = CompressRoute::Fixed(out_tx.clone());
    BufferFlusher::compress_loop(&rx, &route, &running, &metrics, 12, &no_fill());
    drop(out_tx);

    let unit = out_rx.try_recv().expect("raw unit should be emitted");
    assert!(unit.payload_contiguous().is_none());
    assert_eq!(unit.payload_len(), raw.len());
    assert_eq!(unit.crc32, crc32fast::hash(&raw));
    assert_eq!(unit.materialize_payload(), raw);
}

#[test]
fn compress_loop_bypasses_low_savings_units() {
    let metrics = EngineMetrics::default();
    let running = AtomicBool::new(true);
    let (tx, rx) = bounded::<CoalesceUnit>(1);
    let (out_tx, out_rx) = bounded::<CompressedUnit>(1);

    let mut raw = Vec::with_capacity(8 * BLOCK_SIZE as usize);
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for _ in 0..8 * BLOCK_SIZE as usize {
        state ^= state << 7;
        state ^= state >> 9;
        state ^= state << 8;
        raw.push((state & 0xff) as u8);
    }
    let raw_arc = Payload::from(raw.clone());
    let raw_blocks = (0..8)
        .map(|i| crate::buffer::pipeline::RawBlockRef {
            payload: raw_arc.clone(),
            offset: i * BLOCK_SIZE as usize,
            relocation_source: None,
        })
        .collect();

    tx.send(CoalesceUnit {
        shard_idx: 0,
        vol_id: "flush-race".into(),
        start_lba: Lba(10_000),
        lba_count: 8,
        raw_blocks,
        compression: CompressionAlgo::Lz4,
        vol_created_at: 1,
        seq_lba_ranges: vec![(1, Lba(10_000), 8)],
        dedup_skipped: false,
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    })
    .unwrap();
    drop(tx);

    let route = CompressRoute::Fixed(out_tx.clone());
    BufferFlusher::compress_loop(&rx, &route, &running, &metrics, 12, &no_fill());
    drop(out_tx);

    let unit = out_rx
        .try_recv()
        .expect("compressed unit should be emitted");
    assert_eq!(unit.compression, CompressionAlgo::None.to_u8());
    let payload = unit.materialize_payload();
    assert_eq!(payload, raw);
    assert_eq!(unit.original_size, (8 * BLOCK_SIZE) as u32);
    assert_eq!(unit.lba_count, 8);
    assert_eq!(unit.crc32, crc32fast::hash(&payload));
    assert_eq!(
        metrics.compress_bypass_units.load(Ordering::Relaxed),
        1,
        "low-savings compression attempts should be accounted"
    );
    assert_eq!(
        metrics.compress_bypass_bytes.load(Ordering::Relaxed),
        (8 * BLOCK_SIZE) as u64
    );
}

#[test]
fn coalesce_enqueue_caps_ready_window_bytes() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 96 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    let payload = vec![0x5A; 256 * BLOCK_SIZE as usize];
    let mut seqs = Vec::new();
    for i in 0..20u64 {
        seqs.push(
            pool.append("window-vol", Lba(i * 256), 256, &payload, 0)
                .unwrap(),
        );
    }

    let tracker = FlusherInFlightTracker::default();
    let in_flight = SeqMap::default();
    let mut seen = SeqSet::default();
    let mut queued_bytes = 0usize;
    let mut new_entries = Vec::new();
    let mut window_full = false;
    let test_metrics = EngineMetrics::default();

    for seq in seqs {
        if matches!(
            BufferFlusher::try_enqueue_pending_seq(
                seq,
                0,
                &pool,
                &in_flight,
                &tracker,
                &mut seen,
                &mut queued_bytes,
                &mut new_entries,
                &test_metrics,
                BufferFlusher::COALESCE_READY_WINDOW_BYTES,
                true,
                Duration::ZERO,
                None,
                false,
            ),
            EnqueuePendingSeq::WindowFull
        ) {
            window_full = true;
            break;
        }
    }

    assert!(
        window_full,
        "coalescer should stop once the ready window is full"
    );
    assert_eq!(queued_bytes, BufferFlusher::COALESCE_READY_WINDOW_BYTES);
    assert_eq!(new_entries.len(), 16);
}

/// When a pending entry's LBAs have all been superseded by a later seq in
/// the ring, `try_enqueue_pending_seq` should drop it up-front and bump
/// the `coalesce_superseded_*` counters instead of pushing it into the
/// pipeline. This is the optimization that skips dedup hashing, compression,
/// and dedup_index churn for soon-dead data.
///
/// NOTE: Under the ack-after-LV2-fdatasync design, the sync thread's
/// `retire_superseded_by_durable_entries` already retires the old seq
/// before the new append returns, so this coalesce-level fast path mostly
/// fires for entries superseded between sync batches in different shards.
/// This test bypasses the sync thread by pre-publishing only the OLD seq
/// before any later writes can drive it through fdatasync-time retirement.
#[test]
#[ignore = "superseded path is now driven by sync-time retire; coalesce-level fast path needs a different harness"]
fn fully_superseded_entry_skipped_at_coalesce() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    let payload = vec![0xCC; 4 * BLOCK_SIZE as usize];
    // seq 100, seq 200 → same 4-LBA range. In real flow the append of seq
    // 200 would update `latest_lba_seq` to (200, 0) for every LBA covered
    // by the entry. Simulate that with the test hook so we can exercise
    // the supersession check in isolation.
    let seq_old = pool
        .append("vol-sup", Lba(0), 4, &payload, 0)
        .expect("append old");
    let seq_new = pool
        .append("vol-sup", Lba(0), 4, &payload, 0)
        .expect("append new");
    for off in 0..4 {
        pool.note_latest_lba_seq_for_test("vol-sup", Lba(off), seq_new, 0);
    }

    let tracker = FlusherInFlightTracker::default();
    let in_flight = SeqMap::default();
    let mut seen = SeqSet::default();
    let mut queued_bytes = 0usize;
    let mut new_entries = Vec::new();
    let test_metrics = EngineMetrics::default();

    // Old seq must be dropped and counters bumped.
    let out = BufferFlusher::try_enqueue_pending_seq(
        seq_old,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut new_entries,
        &test_metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        true,
        Duration::ZERO,
        None,
        false,
    );
    assert_eq!(out, EnqueuePendingSeq::Skipped(SkipReason::Superseded));
    assert!(new_entries.is_empty(), "superseded entry must not enqueue");
    let snap = test_metrics.snapshot();
    assert_eq!(snap.coalesce_superseded_entries, 1);
    assert_eq!(snap.coalesce_superseded_lbas, 4);

    // New seq is the head of the line — must still enqueue normally.
    let out = BufferFlusher::try_enqueue_pending_seq(
        seq_new,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut new_entries,
        &test_metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        true,
        Duration::ZERO,
        None,
        false,
    );
    assert_eq!(out, EnqueuePendingSeq::Queued);
    assert_eq!(new_entries.len(), 1);
    assert_eq!(new_entries[0].seq, seq_new);

    // With the flag off, the old seq would have gone into the pipeline —
    // verify by feeding a fresh pair.
    let seq_old2 = pool
        .append("vol-sup", Lba(8), 4, &payload, 0)
        .expect("append old2");
    let seq_new2 = pool
        .append("vol-sup", Lba(8), 4, &payload, 0)
        .expect("append new2");
    for off in 8..12 {
        pool.note_latest_lba_seq_for_test("vol-sup", Lba(off), seq_new2, 0);
    }
    let out = BufferFlusher::try_enqueue_pending_seq(
        seq_old2,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut new_entries,
        &test_metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        false, // disabled
        Duration::ZERO,
        None,
        false,
    );
    assert_eq!(out, EnqueuePendingSeq::Queued);
    // Counter didn't advance beyond the first drop.
    let snap = test_metrics.snapshot();
    assert_eq!(snap.coalesce_superseded_entries, 1);
}

#[test]
fn coalesce_write_window_releases_mature_entries_or_pressure_bypass() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 32 * 1024 * 1024;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();
    let payload = vec![0xA5; BLOCK_SIZE as usize];
    let seq = pool.append("window-vol", Lba(7), 1, &payload, 0).unwrap();
    let tracker = FlusherInFlightTracker::default();
    let in_flight = SeqMap::default();
    let metrics = EngineMetrics::default();

    let mut seen = SeqSet::default();
    let mut queued_bytes = 0;
    let mut entries = Vec::new();
    let deferred = BufferFlusher::try_enqueue_pending_seq(
        seq,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut entries,
        &metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        true,
        Duration::from_secs(60),
        Instant::now().checked_sub(Duration::from_secs(60)),
        false,
    );
    assert_eq!(
        deferred,
        EnqueuePendingSeq::Skipped(SkipReason::WriteWindow)
    );
    assert!(entries.is_empty());

    seen.clear();
    std::thread::sleep(Duration::from_millis(2));
    let mature_cutoff = Instant::now().checked_sub(Duration::from_millis(1));
    let admitted_when_mature = BufferFlusher::try_enqueue_pending_seq(
        seq,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut entries,
        &metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        true,
        Duration::from_millis(1),
        mature_cutoff,
        false,
    );
    assert_eq!(admitted_when_mature, EnqueuePendingSeq::Queued);
    assert_eq!(entries.len(), 1);

    entries.clear();
    queued_bytes = 0;
    seen.clear();
    let admitted_under_pressure = BufferFlusher::try_enqueue_pending_seq(
        seq,
        0,
        &pool,
        &in_flight,
        &tracker,
        &mut seen,
        &mut queued_bytes,
        &mut entries,
        &metrics,
        BufferFlusher::COALESCE_READY_WINDOW_BYTES,
        true,
        Duration::from_secs(60),
        None,
        true,
    );
    assert_eq!(admitted_under_pressure, EnqueuePendingSeq::Queued);
    assert_eq!(entries.len(), 1);
}

#[test]
fn coalesce_write_window_bypasses_after_foreground_idle_grace() {
    assert!(!BufferFlusher::write_window_bypass_ready(
        10,
        50,
        20,
        80,
        Duration::from_secs(4),
    ));
    assert!(BufferFlusher::write_window_bypass_ready(
        50,
        50,
        20,
        80,
        Duration::ZERO,
    ));
    assert!(BufferFlusher::write_window_bypass_ready(
        10,
        50,
        20,
        80,
        Duration::from_secs(5),
    ));
}

#[test]
fn coalesce_write_window_bypasses_at_payload_pressure_threshold() {
    // Payload pressure admits old work at its own high watermark; it no longer
    // inherits a deliberately low physical-ring emergency threshold.
    assert!(BufferFlusher::write_window_bypass_ready(
        1,
        20,
        80,
        80,
        Duration::ZERO,
    ));
    assert!(!BufferFlusher::write_window_bypass_ready(
        1,
        20,
        20,
        80,
        Duration::ZERO,
    ));
    assert!(BufferFlusher::write_window_bypass_ready(
        20,
        20,
        20,
        80,
        Duration::ZERO,
    ));
}

fn compressed_unit_for_lane(shard_idx: usize, lba: u64) -> CompressedUnit {
    let payload = vec![lba as u8; BLOCK_SIZE as usize];
    CompressedUnit {
        shard_idx,
        vol_id: "flush-race".into(),
        start_lba: Lba(lba),
        lba_count: 1,
        original_size: BLOCK_SIZE,
        crc32: crc32fast::hash(&payload),
        payload: CompressedPayload::Contiguous(payload),
        compression: 0,
        vol_created_at: 1,
        seq_lba_ranges: vec![(lba + 1, Lba(lba), 1)],
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_skipped: false,
        compression_bypassed: false,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    }
}

#[test]
#[serial_test::serial(compress_nonblocking)]
fn shared_compress_route_parks_units_for_a_full_lane_when_nonblocking() {
    let (tx0, rx0) = bounded::<CompressedUnit>(1);
    let (tx1, rx1) = bounded::<CompressedUnit>(1);
    let inboxes: Arc<[LaneInbox]> = (0..2).map(|_| LaneInbox::default()).collect();
    let route = CompressRoute::Shared(Arc::from(vec![tx0, tx1]), inboxes.clone());

    set_compress_nonblocking_enabled(true);
    let (pushes_before, _) = compress_nonblocking_stats();
    for lba in 0..3 {
        route.send(compressed_unit_for_lane(0, lba)).unwrap();
    }
    // Lane 1 still has room: the full lane 0 must not hold it up.
    route.send(compressed_unit_for_lane(1, 9)).unwrap();
    set_compress_nonblocking_enabled(false);

    assert_eq!(rx0.len(), 1, "lane 0 channel holds its one slot");
    assert_eq!(inboxes[0].len(), 2, "the overflow is parked, not dropped");
    assert_eq!(rx1.len(), 1);
    assert_eq!(inboxes[1].len(), 0);
    let (pushes_after, len_max) = compress_nonblocking_stats();
    assert!(pushes_after - pushes_before >= 2);
    assert!(len_max >= 2);

    // Parked units come back oldest first.
    assert_eq!(inboxes[0].pop().unwrap().start_lba, Lba(1));
    assert_eq!(inboxes[0].pop().unwrap().start_lba, Lba(2));
    assert!(inboxes[0].pop().is_none());
    assert_eq!(rx0.try_recv().unwrap().start_lba, Lba(0));
}

#[test]
#[serial_test::serial(compress_nonblocking)]
fn shared_compress_route_disconnected_lane_still_errors_when_nonblocking() {
    let (tx0, rx0) = bounded::<CompressedUnit>(1);
    drop(rx0);
    let inboxes: Arc<[LaneInbox]> = (0..1).map(|_| LaneInbox::default()).collect();
    let route = CompressRoute::Shared(Arc::from(vec![tx0]), inboxes.clone());
    set_compress_nonblocking_enabled(true);
    let result = route.send(compressed_unit_for_lane(0, 4));
    set_compress_nonblocking_enabled(false);
    assert!(result.is_err(), "a closed lane must surface, not park forever");
    assert_eq!(inboxes[0].len(), 0);
}

/// End to end through a real flusher: a one-slot writer channel and the shared
/// compress pool force units into the lane inboxes, and every entry must still
/// be flushed and mapped exactly as with the blocking hand-off.
#[test]
#[serial_test::serial(compress_nonblocking)]
fn shared_compress_pool_with_nonblocking_handoff_flushes_every_entry() {
    let (meta, pool, lifecycle, allocator, io_engine, metrics, _meta_dir, _buf, _data) =
        setup_flush_test_env();
    super::super::runtime::TEST_WRITE_CHANNEL_CAP.store(1, Ordering::Relaxed);
    set_compress_nonblocking_enabled(true);
    let (pushes_before, _) = compress_nonblocking_stats();

    let entries = 200u64;
    for lba in 0..entries {
        let payload: Vec<u8> = (0..BLOCK_SIZE as usize)
            .map(|i| (lba as u8).wrapping_add(i as u8))
            .collect();
        // Every other LBA, so that no two entries coalesce into one unit.
        pool.append("flush-race", Lba(30_000 + lba * 2), 1, &payload, 1).unwrap();
    }
    // Hold up the lane's commits until units have been parked. Whether the pool
    // outruns the writer on its own depends on the machine's load.
    let commit_lock = lifecycle.get_lock("flush-race");
    let commits_held = commit_lock.write();
    let config = FlushConfig {
        shared_compress_pool: true,
        ..FlushConfig::default()
    };
    let mut flusher = BufferFlusher::start_with_metrics(
        pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        io_engine,
        None,
        &config,
        &crate::dedup::config::DedupConfig::default(),
        metrics,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while compress_nonblocking_stats().0 == pushes_before && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    drop(commits_held);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while pool.pending_count() > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    flusher.stop();
    let (pushes_after, _) = compress_nonblocking_stats();
    set_compress_nonblocking_enabled(false);
    super::super::runtime::TEST_WRITE_CHANNEL_CAP.store(0, Ordering::Relaxed);

    assert_eq!(pool.pending_count(), 0, "every entry flushed");
    let vol = VolumeId("flush-race".into());
    for lba in 0..entries {
        assert!(
            meta.get_mapping(&vol, Lba(30_000 + lba * 2)).unwrap().is_some(),
            "lba {} mapped",
            30_000 + lba * 2
        );
    }
    assert!(
        pushes_after > pushes_before,
        "a one-slot channel under the shared pool must have parked units"
    );
}

/// The hit completer wired into a real flusher (shared dedup pool): duplicate
/// writes are committed through it, every entry is flushed and mapped, and
/// `stop()` joins the completer between dedup and compress without hanging.
#[test]
#[serial_test::serial(dedup_async_hit)]
fn async_dedup_hits_flush_through_a_real_flusher_and_stop_cleanly() {
    let (meta, pool, lifecycle, allocator, io_engine, metrics, _meta_dir, _buf, _data) =
        setup_flush_test_env();
    let dedup = crate::dedup::config::DedupConfig {
        enabled: true,
        shared_pool: true,
        ..Default::default()
    };
    let config = FlushConfig::default();
    let start = |pool: &Arc<WriteBufferPool>| {
        BufferFlusher::start_with_metrics(
            pool.clone(),
            meta.clone(),
            lifecycle.clone(),
            allocator.clone(),
            io_engine.clone(),
            None,
            &config,
            &dedup,
            metrics.clone(),
        )
    };
    let wait_drained = |pool: &WriteBufferPool| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while pool.pending_count() > 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        pool.pending_count()
    };
    crate::buffer::flush::set_dedup_async_hit_enabled(true);
    crate::buffer::flush::set_dedup_hit_batch(512, 5_000);
    let (handed_before, _, txs_before, _) = crate::buffer::flush::dedup_async_hit_stats();

    let source = vec![0x3Cu8; BLOCK_SIZE as usize];
    let mut flusher = start(&pool);
    // First copy: a fresh miss that seeds the candidate cache once committed.
    pool.append("flush-race", Lba(50_000), 1, &source, 1).unwrap();
    assert_eq!(wait_drained(&pool), 0);
    for lba in 1..=64u64 {
        pool.append("flush-race", Lba(50_000 + 2 * lba), 1, &source, 1).unwrap();
    }
    let left = wait_drained(&pool);
    flusher.stop();
    let (handed_after, _, txs_after, _) = crate::buffer::flush::dedup_async_hit_stats();
    crate::buffer::flush::set_dedup_hit_batch(0, 0);
    crate::buffer::flush::set_dedup_async_hit_enabled(
        crate::buffer::flush::stages::hit_completer::ASYNC_HIT_DEFAULT,
    );

    assert_eq!(left, 0, "every entry flushed");
    let vol = VolumeId("flush-race".into());
    let seed = meta.get_mapping(&vol, Lba(50_000)).unwrap().expect("seed mapped");
    let mut shared = 0;
    for lba in 1..=64u64 {
        let mapping = meta
            .get_mapping(&vol, Lba(50_000 + 2 * lba))
            .unwrap()
            .expect("duplicate mapped");
        if mapping.pba == seed.pba {
            shared += 1;
        }
    }
    assert!(shared > 0, "duplicates resolved to the seed block through dedup");
    assert!(handed_after > handed_before, "hits went through the completer");
    assert!(txs_after > txs_before);
}

/// Two units of 4 blocks do not fit into a stripe of 6, so in a stream of them
/// no stripe ever fills up. They are written all the same, while it lasts.
#[test]
fn units_that_fill_no_stripe_are_written_during_a_steady_stream() {
    let (meta, _, lifecycle, allocator, _, metrics, _meta_dir, _buf, data) =
        setup_flush_test_env();
    // Room for the whole stream: a full ring would interrupt it.
    let ring = NamedTempFile::new().unwrap();
    ring.as_file().set_len(64 << 20).unwrap();
    let pool = Arc::new(WriteBufferPool::open(RawDevice::open(ring.path()).unwrap()).unwrap());
    let mut flusher = BufferFlusher::start_with_metrics(
        pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        stripe_io_engine(data.path(), 6, metrics.clone()),
        None,
        &FlushConfig::default(),
        &crate::dedup::config::DedupConfig::default(),
        metrics,
    );
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(1);
    let vol = VolumeId("flush-race".into());
    let mut payload = vec![0u8; 4 * BLOCK_SIZE as usize];
    let started = Instant::now();
    let mut lba = 0;
    // The stream never pauses for the 50 ms after which the writer calls it idle.
    while meta.get_mapping(&vol, Lba(0)).unwrap().is_none() {
        assert!(started.elapsed() < Duration::from_secs(8), "{} entries wait", pool.pending_count());
        rand::RngCore::fill_bytes(&mut rng, &mut payload);
        pool.append("flush-race", Lba(lba), 4, &payload, 1).unwrap();
        lba += 5;
        std::thread::sleep(Duration::from_millis(10));
    }
    flusher.stop();
}

/// The flusher neither writes nor forgets an entry that LV2 does not return, and
/// what was written around it goes on to LV3. Once LV2 returns it, it follows.
#[test]
fn an_unreadable_entry_waits_in_the_ring_until_it_can_be_read() {
    let (meta, _, lifecycle, allocator, _, metrics, _meta_dir, _buf, data) =
        setup_flush_test_env();
    let ring = NamedTempFile::new().unwrap();
    ring.as_file().set_len(16 << 20).unwrap();
    let block = |tag: u64| vec![tag as u8 + 1; BLOCK_SIZE as usize];
    let slot = {
        let pool = WriteBufferPool::open(RawDevice::open(ring.path()).unwrap()).unwrap();
        for lba in 0..8 {
            pool.append("flush-race", Lba(lba * 8), 1, &block(lba), 1).unwrap();
        }
        let entry = pool.lookup("flush-race", Lba(3 * 8)).unwrap().unwrap();
        // The ring is scanned from byte 0 of the file up.
        let file = std::fs::read(ring.path()).unwrap();
        let payload = block(3);
        let at = file.windows(payload.len()).position(|bytes| bytes == payload).unwrap() as u64;
        at..at + u64::from(entry.disk_len) - u64::from(BLOCK_SIZE)
    };
    // After a restart no payload is in memory.
    let device = Arc::new(crate::io::block_backend::UnreadableRangeBackend::new(
        RawDevice::open(ring.path()).unwrap(),
    ));
    let pool = WriteBufferPool::open_with_options_full_and_limits(
        device.clone(),
        Duration::from_millis(1),
        1,
        256,
        Duration::MAX,
        64 << 20,
        None,
        Default::default(),
    );
    let pool = Arc::new(pool.unwrap());
    device.set_unreadable(slot);
    let mut flusher = BufferFlusher::start_with_metrics(
        pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        stripe_io_engine(data.path(), 6, metrics.clone()),
        None,
        &FlushConfig::default(),
        &crate::dedup::config::DedupConfig::default(),
        metrics,
    );
    let vol = VolumeId("flush-race".into());
    let wait_pending = |left: u64| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while pool.pending_count() > left {
            assert!(Instant::now() < deadline, "{} pending", pool.pending_count());
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait_pending(1);
    // Several retries later.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(pool.pending_count(), 1);
    for lba in 0..8 {
        let mapped = meta.get_mapping(&vol, Lba(lba * 8)).unwrap().is_some();
        assert_eq!(mapped, lba != 3, "lba {lba}");
    }
    pool.lookup("flush-race", Lba(3 * 8)).unwrap_err();

    device.set_unreadable(0..0);
    wait_pending(0);
    assert!(meta.get_mapping(&vol, Lba(3 * 8)).unwrap().is_some());
    flusher.stop();
}

fn no_fill() -> StripeFill {
    StripeFill::new(false, 32, 1)
}

/// A block that LZ4 shrinks by about a quarter, different for every `tag`.
fn compressible_block(tag: u64) -> Vec<u8> {
    let mut block = vec![0u8; BLOCK_SIZE as usize];
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(tag);
    rand::RngCore::fill_bytes(&mut rng, &mut block[1000..]);
    block
}

fn random_block(tag: u64) -> Vec<u8> {
    let mut block = vec![0u8; BLOCK_SIZE as usize];
    let mut rng = <rand::rngs::StdRng as rand::SeedableRng>::seed_from_u64(tag);
    rand::RngCore::fill_bytes(&mut rng, &mut block);
    block
}

/// The compress stage cuts a run into units of a whole stripe each, which hold
/// all of the run, and reports its seqs once, after the last of them.
#[test]
fn compress_loop_cuts_a_run_into_units_that_fill_a_stripe() {
    for algo in [CompressionAlgo::Lz4, CompressionAlgo::Zstd { level: 3 }] {
        let metrics = EngineMetrics::default();
        let (tx, rx) = bounded::<CoalesceUnit>(1);
        let (out_tx, out_rx) = unbounded::<CompressedUnit>();
        let blocks: Vec<Vec<u8>> = (0..24).map(compressible_block).collect();
        let raw_blocks = blocks.iter().map(|block| crate::buffer::pipeline::RawBlockRef {
            payload: Payload::from(block.clone()),
            offset: 0,
            relocation_source: None,
        });
        tx.send(CoalesceUnit {
            shard_idx: 3,
            vol_id: "flush-race".into(),
            start_lba: Lba(100),
            lba_count: 24,
            raw_blocks: raw_blocks.collect(),
            compression: algo,
            vol_created_at: 1,
            seq_lba_ranges: vec![(1, Lba(100), 10), (2, Lba(110), 14)],
            dedup_skipped: true,
            block_hashes: None,
            dedup_stale_repairs: None,
            dedup_completion: None,
            coalesced_at: Instant::now(),
        })
        .unwrap();
        drop(tx);
        let route = CompressRoute::Fixed(out_tx);
        let running = AtomicBool::new(true);
        let fill = StripeFill::new(true, 6, 6);
        BufferFlusher::compress_loop(&rx, &route, &running, &metrics, 12, &fill);
        drop(route);

        let units: Vec<CompressedUnit> = out_rx.iter().collect();
        let mut at = 0;
        let mut done = Vec::new();
        for unit in &units {
            assert_eq!((unit.shard_idx, unit.start_lba), (3, Lba(100 + at as u64)));
            assert!(unit.dedup_skipped);
            let data = unit.materialize_payload();
            assert_eq!(unit.crc32, crc32fast::hash(&data));
            let mut raw = vec![0u8; unit.original_size as usize];
            crate::compress::codec::create_compressor(algo)
                .decompress(&data, &mut raw, unit.original_size as usize)
                .unwrap();
            let end = at + unit.lba_count as usize;
            assert_eq!(raw, blocks[at..end].concat());
            if end < blocks.len() {
                assert_eq!(data.len().div_ceil(BLOCK_SIZE as usize), 6, "{algo:?} at {at}");
            }
            let in_ranges: u32 = unit.seq_lba_ranges.iter().map(|(_, _, count)| count).sum();
            assert_eq!(in_ranges, unit.lba_count);
            at = end;
            done.push(unit.dedup_completion.as_ref().unwrap().decrement());
        }
        assert_eq!(at, blocks.len());
        assert!(units.len() <= 4, "{} units", units.len());
        assert_eq!(done.pop().unwrap(), Some(vec![1, 2]));
        assert!(done.iter().all(Option::is_none));
        assert_eq!(metrics.compress_run_lbas.load(Ordering::Relaxed), 24);
        assert_eq!(metrics.compress_run_units.load(Ordering::Relaxed), units.len() as u64);
    }
}

/// What the volume's mapping leads to on LV3.
fn read_mapped(meta: &MetaStore, io: &IoEngine, vol: &VolumeId, lba: u64) -> Vec<u8> {
    let map = meta.get_mapping(vol, Lba(lba)).unwrap().expect("mapped");
    let size = map.unit_compressed_size as usize;
    let slot = io.read_blocks(map.pba, map.slot_offset as usize + size).unwrap();
    let data = &slot[map.slot_offset as usize..][..size];
    assert_eq!(crc32fast::hash(data), map.crc32, "lba {lba}");
    let mut raw = vec![0u8; map.unit_original_size as usize];
    crate::compress::codec::create_compressor(CompressionAlgo::from_u8(map.compression).unwrap())
        .decompress(data, &mut raw, map.unit_original_size as usize)
        .unwrap();
    raw[map.offset_in_unit as usize * BLOCK_SIZE as usize..][..BLOCK_SIZE as usize].to_vec()
}

/// Written with `flush.compress_fill_stripe`, a volume that compresses by a
/// quarter takes less space, reads back right before and after overwrites, and
/// data that does not compress is stored as before.
#[test]
fn compressed_units_that_fill_a_stripe_save_space_and_read_back() {
    for dedup in [false, true] {
        let mut used = Vec::new();
        for fill in [false, true] {
            let (meta, _, lifecycle, allocator, _, metrics, _meta_dir, _buf, data) =
                setup_flush_test_env();
            let ring = NamedTempFile::new().unwrap();
            ring.as_file().set_len(64 << 20).unwrap();
            let pool = WriteBufferPool::open(RawDevice::open(ring.path()).unwrap()).unwrap();
            let pool = Arc::new(pool);
            let vol = VolumeId("squeezed".into());
            meta.put_volume(&VolumeConfig {
                id: vol.clone(),
                size_bytes: 1 << 30,
                block_size: BLOCK_SIZE,
                compression: CompressionAlgo::Lz4,
                created_at: 1,
                zone_count: 1,
            })
            .unwrap();
            let io = stripe_io_engine(data.path(), 6, metrics.clone());
            allocator.set_stripe_geometry(io.stripe_blocks(), io.stripe_phase());
            let config = FlushConfig {
                coalesce_max_lbas: 6,
                coalesce_max_raw_bytes: 6 * BLOCK_SIZE as usize,
                // Long enough for whole entries to be admitted together.
                buffer_write_window_ms: 20,
                compress_fill_stripe: fill,
                ..FlushConfig::default()
            };
            let mut flusher = BufferFlusher::start_with_metrics(
                pool.clone(),
                meta.clone(),
                lifecycle,
                allocator.clone(),
                io.clone(),
                None,
                &config,
                &crate::dedup::config::DedupConfig {
                    enabled: dedup,
                    ..Default::default()
                },
                metrics.clone(),
            );
            assert_eq!(flusher.compress_fill_stripe(), fill);
            let drain = || {
                let deadline = Instant::now() + Duration::from_secs(20);
                while pool.pending_count() > 0 {
                    assert!(Instant::now() < deadline, "{} pending", pool.pending_count());
                    std::thread::sleep(Duration::from_millis(5));
                }
            };
            let mut expect: Vec<Vec<u8>> = (0..24 * 32).map(compressible_block).collect();
            for (at, blocks) in expect.chunks(24).enumerate() {
                pool.append("squeezed", Lba(at as u64 * 24), 24, &blocks.concat(), 1).unwrap();
            }
            drain();
            let maps: Vec<BlockmapValue> = (0..expect.len() as u64)
                .map(|lba| meta.get_mapping(&vol, Lba(lba)).unwrap().unwrap())
                .collect();
            let units: std::collections::HashMap<Pba, u32> = maps
                .iter()
                .map(|map| (map.pba, map.unit_compressed_size.div_ceil(BLOCK_SIZE)))
                .collect();
            let stripe = |pba: Pba| (pba.0 + u64::from(io.stripe_phase())) / 6;
            for (pba, &blocks) in &units {
                let last = Pba(pba.0 + u64::from(blocks) - 1);
                assert_eq!(stripe(*pba), stripe(last), "{pba:?} of {blocks} blocks");
            }
            let whole = units.values().filter(|&&blocks| blocks == 6).count();
            assert_eq!(whole, if fill { 3 * 32 } else { 0 });
            let mut stripes: Vec<u64> = units.keys().copied().map(stripe).collect();
            stripes.sort_unstable();
            stripes.dedup();
            used.push(stripes.len());

            // Overwrites at odd places, and data that does not compress.
            for n in 0..60u64 {
                let (at, count) = (n * 97 % 740, n % 24 + 1);
                let blocks: Vec<Vec<u8>> = (0..count)
                    .map(|i| match n % 3 {
                        0 => random_block(10_000 + n * 24 + i),
                        _ => compressible_block(20_000 + n * 24 + i),
                    })
                    .collect();
                pool.append("squeezed", Lba(at), count as u32, &blocks.concat(), 1).unwrap();
                expect.splice(at as usize..(at + count) as usize, blocks);
                if n == 40 {
                    // Runs already on their way are finished either way.
                    flusher.set_compress_fill_stripe(!fill);
                }
            }
            drain();
            for (lba, block) in expect.iter().enumerate() {
                assert_eq!(&read_mapped(&meta, &io, &vol, lba as u64), block, "lba {lba}");
            }
            let longest = (0..expect.len() as u64)
                .map(|lba| meta.get_mapping(&vol, Lba(lba)).unwrap().unwrap())
                .filter(|map| map.compression == 0)
                .map(|map| map.unit_lba_count)
                .max();
            assert!(longest <= Some(6), "raw unit of {longest:?} LBAs");
            assert_eq!(metrics.flush_errors.load(Ordering::Relaxed), 0);
            flusher.stop();
        }
        // 24 LBAs take 4 stripes, or 3 and half of one.
        assert_eq!(used[0], 4 * 32, "dedup {dedup}");
        assert!(used[1] <= 4 * 32 * 9 / 10, "dedup {dedup}: {used:?}");
    }
}
