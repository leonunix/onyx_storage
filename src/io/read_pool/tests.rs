use super::*;
use crate::io::engine::IoEngine;
use crate::types::{Pba, BLOCK_SIZE};
use std::sync::Arc;
use std::sync::Barrier;
use std::time::{Duration, Instant};
use tempfile::NamedTempFile;

fn fresh_device() -> (RawDevice, NamedTempFile) {
    let tmp = NamedTempFile::new().unwrap();
    tmp.as_file().set_len(4 * 1024 * 1024).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    (dev, tmp)
}

fn write_uncompressed(engine: &IoEngine, pba: Pba, payload: &[u8]) {
    engine.write_blocks(pba, payload).unwrap();
}

fn make_mapping(pba: Pba, payload_len: u32, crc: u32) -> BlockmapValue {
    BlockmapValue {
        pba,
        compression: 0,
        unit_compressed_size: payload_len,
        unit_original_size: payload_len,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: crc,
        slot_offset: 0,
        flags: 0,
    }
}

fn queued_request(purpose: ReadPurpose, pba: Pba) -> ReadRequest {
    let (reply, _rx) = bounded(1);
    ReadRequest {
        mapping: make_mapping(pba, BLOCK_SIZE, 0),
        reply: Some(reply),
        enqueued_at: Instant::now(),
        purpose,
        return_unit: false,
        raw_extent: None,
    }
}

#[test]
fn reserves_half_of_multi_worker_pool_for_foreground() {
    assert_eq!(reserved_foreground_workers(1), 0);
    assert_eq!(reserved_foreground_workers(2), 1);
    assert_eq!(reserved_foreground_workers(3), 2);
    assert_eq!(reserved_foreground_workers(4), 2);
    assert_eq!(reserved_foreground_workers(32), 16);
}

#[test]
fn shared_worker_selects_foreground_at_batch_boundary() {
    let (foreground_tx, foreground_rx) = bounded(2);
    let (background_tx, background_rx) = bounded(2);
    background_tx
        .send(queued_request(ReadPurpose::DedupScanner, Pba(1)))
        .unwrap();
    foreground_tx
        .send(queued_request(ReadPurpose::Foreground, Pba(2)))
        .unwrap();

    let first = receive_next(&foreground_rx, Some(&background_rx)).unwrap();
    assert_eq!(first.purpose, ReadPurpose::Foreground);
    let second = receive_next(&foreground_rx, Some(&background_rx)).unwrap();
    assert_eq!(second.purpose, ReadPurpose::DedupScanner);
}

#[test]
fn full_background_queue_cannot_block_reserved_foreground_worker() {
    let (foreground_tx, foreground_rx) = bounded(1);
    let (background_tx, background_rx) = bounded(1);
    let worker = std::thread::spawn(move || {
        let request = receive_next(&foreground_rx, None).unwrap();
        assert_eq!(request.purpose, ReadPurpose::Foreground);
        request
            .reply
            .as_ref()
            .unwrap()
            .send(Ok(vec![0xA5]))
            .unwrap();
    });
    let mut pool = ReadPool {
        senders: Some(RequestSenders {
            foreground: foreground_tx,
            background: background_tx,
        }),
        workers: vec![WorkerHandle { join: Some(worker) }],
        metrics: Arc::new(EngineMetrics::default()),
        inline: None,
    };

    let _background_reply = pool
        .submit_read_async_for(
            make_mapping(Pba(1), BLOCK_SIZE, 0),
            ReadPurpose::DedupScanner,
        )
        .unwrap();
    assert_eq!(background_rx.len(), 1);
    let foreground_reply = pool
        .submit_read_async(make_mapping(Pba(2), BLOCK_SIZE, 0))
        .unwrap();

    assert_eq!(
        foreground_reply
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap(),
        vec![0xA5]
    );
    assert_eq!(background_rx.len(), 1);
    pool.shutdown();
}

#[test]
fn shutdown_drains_both_priority_queues_without_hanging() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);
    let payload = vec![0x5Au8; BLOCK_SIZE as usize];
    write_uncompressed(&engine, Pba(0), &payload);
    let mapping = make_mapping(Pba(0), BLOCK_SIZE, crc32fast::hash(&payload));

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let mut pool = ReadPool::start(2, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics).unwrap();

    let mut replies = Vec::new();
    for _ in 0..8 {
        replies.push(pool.submit_read_async(mapping).unwrap());
        replies.push(
            pool.submit_read_async_for(mapping, ReadPurpose::DedupScanner)
                .unwrap(),
        );
    }
    let (done_tx, done_rx) = bounded(1);
    let shutdown = std::thread::spawn(move || {
        pool.shutdown();
        done_tx.send(()).unwrap();
    });
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("ReadPool shutdown hung with both queues populated");
    shutdown.join().unwrap();

    for reply in replies {
        assert_eq!(
            reply.recv_timeout(Duration::from_secs(1)).unwrap().unwrap(),
            payload
        );
    }
}

/// Foreground and background work must land in separate metrics classes: the
/// aggregate mean queue wait is unusable while a DedupScanner read (no latency
/// SLO) can drag it, which is the whole reason this split exists.
#[test]
fn class_metrics_separate_foreground_from_background() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);
    let payload = vec![0x3Cu8; BLOCK_SIZE as usize];
    write_uncompressed(&engine, Pba(0), &payload);
    let mapping = make_mapping(Pba(0), BLOCK_SIZE, crc32fast::hash(&payload));

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let mut pool =
        ReadPool::start(2, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();
    assert_eq!(metrics.read_pool_worker_count.load(Ordering::Relaxed), 2);
    assert_eq!(
        metrics
            .read_pool_foreground_worker_count
            .load(Ordering::Relaxed),
        1
    );

    let mut replies = Vec::new();
    for _ in 0..4 {
        replies.push(pool.submit_read_async(mapping).unwrap());
    }
    for _ in 0..3 {
        replies.push(
            pool.submit_read_async_for(mapping, ReadPurpose::DedupScanner)
                .unwrap(),
        );
    }
    for reply in replies {
        assert_eq!(
            reply.recv_timeout(Duration::from_secs(5)).unwrap().unwrap(),
            payload
        );
    }
    pool.shutdown();

    let fg = metrics.read_pool_class(ReadPoolClass::Foreground);
    let bg = metrics.read_pool_class(ReadPoolClass::Background);
    assert_eq!(fg.requests.load(Ordering::Relaxed), 4);
    assert_eq!(bg.requests.load(Ordering::Relaxed), 3);
    assert_eq!(
        metrics.read_pool_purpose_requests[ReadPurpose::Foreground.metrics_index()]
            .load(Ordering::Relaxed),
        4
    );
    assert_eq!(
        metrics.read_pool_purpose_requests[ReadPurpose::DedupScanner.metrics_index()]
            .load(Ordering::Relaxed),
        3
    );
    // Every request was dequeued by a worker, so the depth gauge must be back
    // at zero — a leak here would make the live reading useless on the box.
    assert_eq!(fg.queued.load(Ordering::Relaxed), 0);
    assert_eq!(bg.queued.load(Ordering::Relaxed), 0);
    assert!(fg.queued_peak.load(Ordering::Relaxed) >= 1);
    assert!(fg.batches.load(Ordering::Relaxed) >= 1);
    assert!(bg.batches.load(Ordering::Relaxed) >= 1);
    assert!(fg.worker_busy_ns.load(Ordering::Relaxed) > 0);
    assert!(bg.worker_busy_ns.load(Ordering::Relaxed) > 0);
    assert!(fg.submit_batches.load(Ordering::Relaxed) >= 1);

    // The snapshot / metrics-json path carries both classes.
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.read_pool_class.len(), 2);
    assert_eq!(snapshot.read_pool_class[0].requests, 4);
    assert_eq!(snapshot.read_pool_class[1].requests, 3);
    assert_eq!(snapshot.read_pool_worker_count, 2);
}

#[test]
fn read_pool_round_trip_uncompressed() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let payload = vec![0xC3u8; BLOCK_SIZE as usize];
    write_uncompressed(&engine, Pba(0), &payload);
    let crc = crc32fast::hash(&payload);

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(2, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics).unwrap();

    let got = pool
        .submit_read(make_mapping(Pba(0), BLOCK_SIZE, crc))
        .unwrap();
    assert_eq!(got, payload);
}

#[test]
fn read_pool_concurrent_reads_match_writes() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let payloads: Vec<Vec<u8>> = (0..32)
        .map(|i| vec![(i & 0xFF) as u8; BLOCK_SIZE as usize])
        .collect();
    for (i, p) in payloads.iter().enumerate() {
        write_uncompressed(&engine, Pba(i as u64), p);
    }
    let crcs: Vec<u32> = payloads.iter().map(|p| crc32fast::hash(p)).collect();

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = Arc::new(ReadPool::start(4, 64, &pool_dev, 0, BLOCK_SIZE, false, metrics).unwrap());

    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for t in 0..8 {
        let pool = pool.clone();
        let payloads = payloads.clone();
        let crcs = crcs.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for round in 0..5 {
                for i in 0..32usize {
                    let mapping = make_mapping(Pba(i as u64), BLOCK_SIZE, crcs[i]);
                    let got = pool.submit_read(mapping).unwrap();
                    assert_eq!(
                        got, payloads[i],
                        "thread {} round {} pba {} mismatch",
                        t, round, i
                    );
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

/// `submit_unit_read` must return the full decoded unit payload so that
/// callers can fan out multiple LBAs from one io_uring read + decompress.
#[test]
fn submit_unit_read_returns_full_payload() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    // A 4-LBA uncompressed "unit" — all four 4 KB slots laid out
    // contiguously, each filled with a distinct byte pattern.
    let unit_bytes = 4 * BLOCK_SIZE as usize;
    let mut unit = vec![0u8; unit_bytes];
    for (i, chunk) in unit.chunks_mut(BLOCK_SIZE as usize).enumerate() {
        chunk.fill((i as u8) + 0x30);
    }
    engine.write_blocks(Pba(0), &unit).unwrap();
    let crc = crc32fast::hash(&unit);

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(1, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();

    let mut mapping = make_mapping(Pba(0), unit_bytes as u32, crc);
    mapping.unit_original_size = unit_bytes as u32;
    mapping.unit_lba_count = 4;

    let got = pool.submit_unit_read(mapping).unwrap();
    assert_eq!(got.len(), unit_bytes);
    for (i, chunk) in got.chunks(BLOCK_SIZE as usize).enumerate() {
        assert_eq!(chunk, &[(i as u8) + 0x30; BLOCK_SIZE as usize]);
    }
    // One io_uring op served the whole unit — the bedrock of coalescing.
    assert_eq!(metrics.lv3_read_ops.load(Ordering::Relaxed), 1);
    // `submit_unit_read` does NOT bump per-LBA hits; callers do that in
    // their fan-out loop.
    assert_eq!(metrics.read_lv3_hits.load(Ordering::Relaxed), 0);
}

#[test]
fn submit_raw_extent_read_async_reads_one_contiguous_span() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let mut mappings = Vec::new();
    let mut expected = Vec::new();
    for i in 0..4u64 {
        let payload = vec![0x40 + i as u8; BLOCK_SIZE as usize];
        write_uncompressed(&engine, Pba(i), &payload);
        expected.extend_from_slice(&payload);
        mappings.push(make_mapping(Pba(i), BLOCK_SIZE, crc32fast::hash(&payload)));
    }

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(1, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();

    let rx = pool.submit_raw_extent_read_async(mappings).unwrap();
    let got = rx.recv().unwrap().unwrap();
    assert_eq!(got, expected);
    assert_eq!(metrics.lv3_read_ops.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.read_lv3_hits.load(Ordering::Relaxed), 4);
}

/// `submit_read_async` lets callers fire N requests before draining any
/// reply — the worker batches them into one `submit_batch` io_uring enter.
#[test]
fn submit_read_async_fans_out_before_draining() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let payloads: Vec<Vec<u8>> = (0..8)
        .map(|i| vec![(i & 0xFF) as u8; BLOCK_SIZE as usize])
        .collect();
    for (i, p) in payloads.iter().enumerate() {
        write_uncompressed(&engine, Pba(i as u64), p);
    }
    let crcs: Vec<u32> = payloads.iter().map(|p| crc32fast::hash(p)).collect();

    // Single worker forces all requests to share one channel — this is
    // the scenario where pre-draining vs serial round-trip matters.
    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(1, 16, &pool_dev, 0, BLOCK_SIZE, false, metrics).unwrap();

    let mut rxs = Vec::new();
    for i in 0..8 {
        let rx = pool
            .submit_read_async(make_mapping(Pba(i as u64), BLOCK_SIZE, crcs[i]))
            .unwrap();
        rxs.push(rx);
    }
    for (i, rx) in rxs.into_iter().enumerate() {
        let got = rx.recv().unwrap().unwrap();
        assert_eq!(got, payloads[i]);
    }
}

#[test]
fn read_pool_crc_mismatch_returns_error() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let payload = vec![0x77u8; BLOCK_SIZE as usize];
    write_uncompressed(&engine, Pba(0), &payload);
    let bad_crc = crc32fast::hash(&payload).wrapping_add(1);

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(1, 8, &pool_dev, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();

    let err = pool
        .submit_read(make_mapping(Pba(0), BLOCK_SIZE, bad_crc))
        .unwrap_err();
    match err {
        OnyxError::CrcMismatch { .. } => {}
        other => panic!("expected CrcMismatch, got {other:?}"),
    }
    assert_eq!(metrics.read_crc_errors.load(Ordering::Relaxed), 1);
}

#[test]
fn dedup_verify_mismatch_is_not_counted_as_crc_error() {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);

    let payload = vec![0x91u8; BLOCK_SIZE as usize];
    write_uncompressed(&engine, Pba(0), &payload);
    let bad_crc = crc32fast::hash(&payload).wrapping_add(1);

    let pool_dev = RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap();
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start(1, 8, &pool_dev, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();

    let rx = pool
        .submit_read_async_for(
            make_mapping(Pba(0), BLOCK_SIZE, bad_crc),
            ReadPurpose::DedupVerifyIndex,
        )
        .unwrap();
    let err = rx.recv().unwrap().unwrap_err();
    assert!(matches!(err, OnyxError::CrcMismatch { .. }));
    assert_eq!(metrics.read_crc_errors.load(Ordering::Relaxed), 0);
    assert_eq!(
        metrics.read_crc_errors_foreground.load(Ordering::Relaxed),
        0
    );
    assert_eq!(metrics.dedup_verify_mismatches.load(Ordering::Relaxed), 1);
}

/// `start_backend` round-trips an uncompressed block through a real chunklet
/// RAID6 LV3 LD — the worker reads via `read_many_at` (no per-worker fd/uring),
/// then the shared decode path validates CRC and returns the LBA.
#[test]
fn read_pool_backend_round_trip_raid6() {
    use crate::chunklet_pool::{self, LdRoleSel};
    use crate::config::{ChunkletConfig, ChunkletIoBackend};
    use crate::io::block_backend::BlockBackend;

    let dir = tempfile::tempdir().unwrap();
    let devices: Vec<_> = (0..8).map(|i| dir.path().join(format!("pd{i}"))).collect();
    for p in &devices {
        onyx_chunklet::io::RawDevice::open_or_create(p, 4 << 30).unwrap();
    }
    let mut cfg = ChunkletConfig {
        enabled: true,
        devices,
        io_backend: ChunkletIoBackend::Sync,
        spare_pct: 0,
        ..Default::default()
    };
    let (pool, lv3, _lv2, _meta) = chunklet_pool::init_pool(&cfg).unwrap();
    drop(pool);
    cfg.lv3_ld_id = Some(lv3.to_string());
    let (_pool2, backend) = chunklet_pool::open_role_backend(&cfg, LdRoleSel::Lv3).unwrap();

    // Write an uncompressed 4 KiB block at PBA 0 (pba_offset = 0).
    let payload = vec![0xC3u8; BLOCK_SIZE as usize];
    backend.write_at(&payload, 0).unwrap();
    backend.flush().unwrap();
    let crc = crc32fast::hash(&payload);

    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start_backend(2, backend, 0, BLOCK_SIZE, false, metrics).unwrap();
    let got = pool
        .submit_read(make_mapping(Pba(0), BLOCK_SIZE, crc))
        .unwrap();
    assert_eq!(got, payload);
}

/// Serialises the tests that flip the process-wide `read-inline` switch.
static READ_INLINE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// One raw 2-block extent at PBA 0..2 plus a 2-LBA uncompressed unit at
/// PBA 4..6, behind a `start_backend` pool (a `RawDevice` is a `BlockBackend`).
fn foreground_fixture() -> (
    ReadPool,
    Arc<EngineMetrics>,
    Vec<BlockmapValue>,
    BlockmapValue,
    Vec<u8>,
    Vec<u8>,
    NamedTempFile,
) {
    let (dev, tmp) = fresh_device();
    let engine = IoEngine::new_raw(dev, false);
    let mut raw = Vec::new();
    let mut raw_bytes = Vec::new();
    for i in 0..2u64 {
        let payload = vec![0x50 + i as u8; BLOCK_SIZE as usize];
        write_uncompressed(&engine, Pba(i), &payload);
        raw_bytes.extend_from_slice(&payload);
        raw.push(make_mapping(Pba(i), BLOCK_SIZE, crc32fast::hash(&payload)));
    }
    let unit_bytes = 2 * BLOCK_SIZE as usize;
    let mut unit = vec![0u8; unit_bytes];
    for (i, chunk) in unit.chunks_mut(BLOCK_SIZE as usize).enumerate() {
        chunk.fill(0x60 + i as u8);
    }
    engine.write_blocks(Pba(4), &unit).unwrap();
    let mut unit_mapping = make_mapping(Pba(4), unit_bytes as u32, crc32fast::hash(&unit));
    unit_mapping.unit_original_size = unit_bytes as u32;
    unit_mapping.unit_lba_count = 2;

    let backend: Arc<dyn BlockBackend> =
        Arc::new(RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap());
    let metrics = Arc::new(EngineMetrics::default());
    let pool = ReadPool::start_backend(1, backend, 0, BLOCK_SIZE, false, metrics.clone()).unwrap();
    (pool, metrics, raw, unit_mapping, raw_bytes, unit, tmp)
}

#[test]
fn read_foreground_inline_matches_pool() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, metrics, raw, unit_mapping, raw_bytes, unit, _tmp) = foreground_fixture();
    let reads = || {
        vec![
            ForegroundRead::RawExtent(raw.clone()),
            ForegroundRead::Unit(unit_mapping),
        ]
    };

    set_read_inline_enabled(false);
    let via_pool: Vec<Vec<u8>> = pool
        .read_foreground(reads())
        .unwrap()
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(metrics.read_pool_requests.load(Ordering::Relaxed), 2);

    set_read_inline_enabled(true);
    let (calls_before, reads_before) = read_inline_stats();
    let inline: Vec<Vec<u8>> = pool
        .read_foreground(reads())
        .unwrap()
        .into_iter()
        .map(Result::unwrap)
        .collect();
    let (calls_after, reads_after) = read_inline_stats();
    set_read_inline_enabled(true);

    assert_eq!(via_pool, vec![raw_bytes, unit]);
    assert_eq!(inline, via_pool);
    // Inline never touched the pool, and both reads went through one call.
    assert_eq!(metrics.read_pool_requests.load(Ordering::Relaxed), 2);
    assert!(calls_after > calls_before);
    assert!(reads_after >= reads_before + 2);
    assert_eq!(metrics.lv3_read_ops.load(Ordering::Relaxed), 4);
}

#[test]
fn read_foreground_inline_reports_crc_mismatch() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, metrics, raw, mut unit_mapping, _, _, _tmp) = foreground_fixture();
    unit_mapping.crc32 = unit_mapping.crc32.wrapping_add(1);

    set_read_inline_enabled(true);
    let results = pool
        .read_foreground(vec![
            ForegroundRead::RawExtent(raw),
            ForegroundRead::Unit(unit_mapping),
        ])
        .unwrap();
    set_read_inline_enabled(true);

    assert_eq!(results.len(), 2);
    assert!(results[0].is_ok());
    assert!(matches!(results[1], Err(OnyxError::CrcMismatch { .. })));
    assert_eq!(metrics.read_crc_errors.load(Ordering::Relaxed), 1);
}

/// An LZ4 unit of two compressible 4 KiB blocks at PBA 8, on the fixture's
/// device. Returns the mapping and the decoded bytes.
fn write_lz4_unit(tmp: &NamedTempFile) -> (BlockmapValue, Vec<u8>) {
    let engine = IoEngine::new_raw(
        RawDevice::open_or_create(tmp.path(), 4 * 1024 * 1024).unwrap(),
        false,
    );
    let mut decoded = vec![0u8; 2 * BLOCK_SIZE as usize];
    for (i, chunk) in decoded.chunks_mut(BLOCK_SIZE as usize).enumerate() {
        for (j, b) in chunk.iter_mut().enumerate() {
            *b = (0x30 + i as u8).wrapping_add((j % 7) as u8);
        }
    }
    let compressed = lz4_flex::block::compress(&decoded);
    assert!(compressed.len() < BLOCK_SIZE as usize);
    let mut on_disk = vec![0u8; BLOCK_SIZE as usize];
    on_disk[..compressed.len()].copy_from_slice(&compressed);
    engine.write_blocks(Pba(8), &on_disk).unwrap();
    let mapping = BlockmapValue {
        pba: Pba(8),
        compression: crate::types::CompressionAlgo::Lz4.to_u8(),
        unit_compressed_size: compressed.len() as u32,
        unit_original_size: decoded.len() as u32,
        unit_lba_count: 2,
        offset_in_unit: 0,
        crc32: crc32fast::hash(&compressed),
        slot_offset: 0,
        flags: 0,
    };
    (mapping, decoded)
}

/// `read_foreground_into` lands every shape at its destination: the raw
/// extent and the whole uncompressed unit DMA straight into an aligned host
/// buffer, the LZ4 unit decodes into it, and LBA hit accounting matches the
/// copying path (one hit per delivered LBA).
#[test]
fn read_foreground_into_writes_every_shape_in_place() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, metrics, raw, unit_mapping, raw_bytes, unit, tmp) = foreground_fixture();
    let (lz4_mapping, lz4_bytes) = write_lz4_unit(&tmp);
    let bs = BLOCK_SIZE as usize;

    set_read_direct_enabled(true);
    assert!(pool.foreground_into_ready());
    let mut host = AlignedBuf::new_zeroed(6 * bs, false).unwrap();
    let (dma_before, decode_before, _) = read_direct_stats();
    {
        let (raw_dst, rest) = host.as_mut_slice().split_at_mut(2 * bs);
        let (unit_dst, lz4_dst) = rest.split_at_mut(2 * bs);
        pool.read_foreground_into(&mut vec![
            (
                ForegroundRead::RawExtent(raw),
                ForegroundDst::Whole(raw_dst),
            ),
            (
                ForegroundRead::Unit(unit_mapping),
                ForegroundDst::Whole(unit_dst),
            ),
            (
                ForegroundRead::Unit(lz4_mapping),
                ForegroundDst::Whole(lz4_dst),
            ),
        ])
        .unwrap();
    }
    let (dma_after, decode_after, _) = read_direct_stats();
    let mut expected = raw_bytes;
    expected.extend_from_slice(&unit);
    expected.extend_from_slice(&lz4_bytes);
    assert_eq!(host.as_slice(), &expected[..]);
    assert!(
        dma_after >= dma_before + 2,
        "raw extent + uncompressed unit DMA in place"
    );
    assert!(decode_after > decode_before, "LZ4 unit decodes in place");
    assert_eq!(metrics.read_lv3_hits.load(Ordering::Relaxed), 6);
    assert_eq!(metrics.lv3_read_ops.load(Ordering::Relaxed), 3);
    assert_eq!(metrics.read_crc_errors.load(Ordering::Relaxed), 0);
}

/// Part of a unit: only the wanted LBAs are copied, for both the uncompressed
/// and the LZ4 unit, and an unaligned whole destination still gets its bytes
/// (staged in scratch instead of a bounced DMA).
#[test]
fn read_foreground_into_partial_units_and_unaligned_destination() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, metrics, raw, unit_mapping, raw_bytes, unit, tmp) = foreground_fixture();
    let (lz4_mapping, lz4_bytes) = write_lz4_unit(&tmp);
    let bs = BLOCK_SIZE as usize;

    let mut host = AlignedBuf::new_zeroed(2 * bs + 512 + 2 * bs, false).unwrap();
    let staged_before = read_direct_stats().2;
    {
        let (head, tail) = host.as_mut_slice().split_at_mut(2 * bs);
        let (unit_block, lz4_block) = head.split_at_mut(bs);
        let raw_dst = &mut tail[512..512 + 2 * bs];
        pool.read_foreground_into(&mut vec![
            (
                ForegroundRead::Unit(unit_mapping),
                ForegroundDst::Members(vec![(unit_block, 1)]),
            ),
            (
                ForegroundRead::Unit(lz4_mapping),
                ForegroundDst::Members(vec![(lz4_block, 0)]),
            ),
            (
                ForegroundRead::RawExtent(raw),
                ForegroundDst::Whole(raw_dst),
            ),
        ])
        .unwrap();
    }
    let staged_after = read_direct_stats().2;
    let got = host.as_slice();
    assert_eq!(&got[..bs], &unit[bs..2 * bs]);
    assert_eq!(&got[bs..2 * bs], &lz4_bytes[..bs]);
    assert_eq!(&got[2 * bs + 512..2 * bs + 512 + 2 * bs], &raw_bytes[..]);
    assert!(staged_after >= staged_before + 3);
    assert_eq!(metrics.read_lv3_hits.load(Ordering::Relaxed), 4);
}

/// A CRC mismatch fails the whole call and is counted once; a raw extent
/// cannot take a partial destination; a wrong-sized destination is refused.
#[test]
fn read_foreground_into_rejects_bad_crc_and_shapes() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, metrics, raw, mut unit_mapping, _, _, _tmp) = foreground_fixture();
    let bs = BLOCK_SIZE as usize;
    let mut host = AlignedBuf::new_zeroed(4 * bs, false).unwrap();

    unit_mapping.crc32 = unit_mapping.crc32.wrapping_add(1);
    {
        let (raw_dst, unit_dst) = host.as_mut_slice().split_at_mut(2 * bs);
        let err = pool
            .read_foreground_into(&mut vec![
                (
                    ForegroundRead::RawExtent(raw.clone()),
                    ForegroundDst::Whole(raw_dst),
                ),
                (
                    ForegroundRead::Unit(unit_mapping),
                    ForegroundDst::Whole(unit_dst),
                ),
            ])
            .unwrap_err();
        assert!(matches!(err, OnyxError::CrcMismatch { .. }), "{err:?}");
    }
    assert_eq!(metrics.read_crc_errors.load(Ordering::Relaxed), 1);

    let (a, rest) = host.as_mut_slice().split_at_mut(bs);
    let err = pool
        .read_foreground_into(&mut vec![(
            ForegroundRead::RawExtent(raw.clone()),
            ForegroundDst::Members(vec![(a, 0)]),
        )])
        .unwrap_err();
    assert!(matches!(err, OnyxError::Config(_)), "{err:?}");
    let err = pool
        .read_foreground_into(&mut vec![(
            ForegroundRead::RawExtent(raw),
            ForegroundDst::Whole(&mut rest[..bs]),
        )])
        .unwrap_err();
    assert!(matches!(err, OnyxError::Config(_)), "{err:?}");
}

/// `read-direct` gates readiness only through the switch and `read-inline`.
#[test]
fn foreground_into_ready_follows_both_switches() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, _metrics, _, _, _, _, _tmp) = foreground_fixture();
    set_read_direct_enabled(false);
    assert!(!pool.foreground_into_ready());
    set_read_direct_enabled(true);
    set_read_inline_enabled(false);
    assert!(!pool.foreground_into_ready());
    set_read_inline_enabled(true);
    assert!(pool.foreground_into_ready());
}

/// `read_foreground_into` borrows its `reads`: every raw extent's mapping
/// `Vec` is handed back into its `ForegroundRead::RawExtent` on return, on
/// success and when a later unit in the same call fails its CRC, so the
/// caller can reuse the `Vec` (`read-scratch`).
#[test]
fn read_foreground_into_hands_raw_extent_mappings_back() {
    let _guard = READ_INLINE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (pool, _metrics, raw, unit_mapping, raw_bytes, unit, _tmp) = foreground_fixture();
    let bs = BLOCK_SIZE as usize;
    let mut raw_out = vec![0u8; 2 * bs];
    let mut unit_out = vec![0u8; 2 * bs];
    let mut reads = vec![
        (
            ForegroundRead::RawExtent(raw.clone()),
            ForegroundDst::Whole(&mut raw_out[..]),
        ),
        (
            ForegroundRead::Unit(unit_mapping),
            ForegroundDst::Whole(&mut unit_out[..]),
        ),
    ];
    let check = |reads: &[(ForegroundRead, ForegroundDst<'_>)]| match &reads[0].0 {
        ForegroundRead::RawExtent(m) => assert_eq!(m, &raw, "mappings not handed back"),
        ForegroundRead::Unit(_) => panic!("variant changed"),
    };
    for scratch_on in [false, true, true] {
        crate::mem::scratch::set_read_scratch_enabled(scratch_on);
        pool.read_foreground_into(&mut reads).unwrap();
        check(&reads);
        pool.read_foreground_into(&mut reads).unwrap();
        check(&reads);
    }
    // Error on the later unit; the earlier extent's mappings still come back.
    let mut bad = unit_mapping;
    bad.crc32 = bad.crc32.wrapping_add(1);
    reads[1].0 = ForegroundRead::Unit(bad);
    for scratch_on in [false, true, true] {
        crate::mem::scratch::set_read_scratch_enabled(scratch_on);
        let err = pool.read_foreground_into(&mut reads).unwrap_err();
        assert!(matches!(err, OnyxError::CrcMismatch { .. }), "{err:?}");
        check(&reads);
    }
    // And a good call afterwards still works on the same Vec.
    reads[1].0 = ForegroundRead::Unit(unit_mapping);
    crate::mem::scratch::set_read_scratch_enabled(true);
    pool.read_foreground_into(&mut reads).unwrap();
    drop(reads);
    assert_eq!(raw_out, raw_bytes);
    assert_eq!(unit_out, unit);
}
