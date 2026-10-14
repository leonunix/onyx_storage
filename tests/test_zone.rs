use std::sync::Arc;

use onyx_storage::buffer::pool::WriteBufferPool;
use onyx_storage::config::MetaConfig;
use onyx_storage::io::device::RawDevice;
use onyx_storage::io::engine::IoEngine;
use onyx_storage::meta::store::MetaStore;
use onyx_storage::types::*;
use onyx_storage::zone::manager::ZoneManager;
use onyx_storage::zone::worker::ZoneWorker;
use tempfile::{tempdir, NamedTempFile};

// --- helpers ---

fn setup_worker() -> (ZoneWorker, Arc<MetaStore>) {
    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 100 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    data_tmp.as_file().set_len(4096 * 1000).unwrap();
    let data_dev = RawDevice::open(data_tmp.path()).unwrap();
    let io_engine = Arc::new(IoEngine::new(data_dev, false));

    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let worker = ZoneWorker::new(ZoneId(0), meta.clone(), buffer_pool, io_engine);
    (worker, meta)
}

fn setup_zone_manager(zone_count: u32) -> ZoneManager {
    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 1000 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    data_tmp.as_file().set_len(4096 * 10000).unwrap();
    let data_dev = RawDevice::open(data_tmp.path()).unwrap();
    let io_engine = Arc::new(IoEngine::new(data_dev, false));

    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    ZoneManager::new(zone_count, 256, meta, buffer_pool, io_engine).unwrap()
}

// --- worker tests ---

#[test]
fn write_appends_to_buffer() {
    let (worker, _meta) = setup_worker();
    let data = vec![0u8; 4096];
    worker
        .handle_write("test-vol", Lba(0), 1, &data, 0)
        .unwrap();
    assert_eq!(worker.buffer_pool.pending_count(), 1);
}

// --- manager tests ---

#[test]
fn zone_routing() {
    let zm = setup_zone_manager(4);
    assert_eq!(zm.zone_for_lba(Lba(0)), ZoneId(0));
    assert_eq!(zm.zone_for_lba(Lba(255)), ZoneId(0));
    assert_eq!(zm.zone_for_lba(Lba(256)), ZoneId(1));
    assert_eq!(zm.zone_for_lba(Lba(512)), ZoneId(2));
    assert_eq!(zm.zone_for_lba(Lba(768)), ZoneId(3));
    assert_eq!(zm.zone_for_lba(Lba(1024)), ZoneId(0));
}

#[test]
fn concurrent_writes() {
    let mut zm = setup_zone_manager(4);

    let data = vec![0u8; 4096];
    for i in 0..20u64 {
        zm.submit_write("test-vol", Lba(i * 256), 1, &data, 0)
            .unwrap();
    }

    zm.shutdown().unwrap();
}

#[test]
fn write_to_different_zones() {
    let mut zm = setup_zone_manager(4);

    for zone in 0..4u64 {
        let lba = Lba(zone * 256);
        let data = vec![zone as u8; 4096];
        zm.submit_write("test-vol", lba, 1, &data, 0).unwrap();
    }

    zm.shutdown().unwrap();
}

// --- regression tests for bug fixes ---

/// Fix #1: read-after-write must return the data just written,
/// even before the buffer flusher has moved it to LV3.
#[test]
fn read_after_write_before_flush() {
    let (worker, _meta) = setup_worker();

    let data = vec![0xAB; 4096];
    worker
        .handle_write("test-vol", Lba(0), 1, &data, 0)
        .unwrap();

    // Read immediately -- should see the data from the buffer, not from LV3
    let read_data = worker.handle_read("test-vol", Lba(0)).unwrap().unwrap();
    assert_eq!(read_data, data);
}

/// Reading an unmapped block returns Ok(None), not zeros.
/// Zero-fill is the ublk frontend's job, not the engine's.
#[test]
fn read_unmapped_returns_none() {
    let (worker, _meta) = setup_worker();

    let result = worker.handle_read("test-vol", Lba(999)).unwrap();
    assert!(result.is_none());
}

/// Overwrite same LBA -- read must return the latest write.
#[test]
fn read_after_overwrite() {
    let (worker, _meta) = setup_worker();

    let data1 = vec![0x11; 4096];
    let data2 = vec![0x22; 4096];
    worker
        .handle_write("test-vol", Lba(5), 1, &data1, 0)
        .unwrap();
    worker
        .handle_write("test-vol", Lba(5), 1, &data2, 0)
        .unwrap();

    let read_data = worker.handle_read("test-vol", Lba(5)).unwrap().unwrap();
    assert_eq!(read_data, data2);
}

/// Worker read with ZSTD compression roundtrips correctly.
#[test]
fn read_after_write_zstd() {
    let (worker, _meta) = setup_worker();

    let data = vec![0x42; 4096]; // compressible
    worker
        .handle_write("test-vol", Lba(10), 1, &data, 0)
        .unwrap();

    let read_data = worker.handle_read("test-vol", Lba(10)).unwrap().unwrap();
    assert_eq!(read_data, data);
}

/// Worker read with no compression roundtrips correctly.
#[test]
fn read_after_write_no_compression() {
    let (worker, _meta) = setup_worker();

    let data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
    worker
        .handle_write("test-vol", Lba(20), 1, &data, 0)
        .unwrap();

    let read_data = worker.handle_read("test-vol", Lba(20)).unwrap().unwrap();
    assert_eq!(read_data, data);
}

/// Multiple LBAs written and read back correctly.
#[test]
fn multi_lba_write_read() {
    let (worker, _meta) = setup_worker();

    for i in 0..10u64 {
        let data = vec![i as u8; 4096];
        worker
            .handle_write("test-vol", Lba(i), 1, &data, 0)
            .unwrap();
    }

    for i in 0..10u64 {
        let read_data = worker.handle_read("test-vol", Lba(i)).unwrap().unwrap();
        assert_eq!(read_data, vec![i as u8; 4096]);
    }
}

/// ZoneManager read-after-write through dispatch.
#[test]
fn zone_manager_read_after_write() {
    let mut zm = setup_zone_manager(4);

    let data = vec![0xDE; 4096];
    zm.submit_write("test-vol", Lba(0), 1, &data, 0).unwrap();

    let read_data = zm.submit_read("test-vol", Lba(0)).unwrap().unwrap();
    assert_eq!(read_data, data);

    zm.shutdown().unwrap();
}

#[test]
fn zone_manager_submit_reads_sees_buffered_writes_before_flush() {
    let mut zm = setup_zone_manager(4);

    let mut write = Vec::with_capacity(4 * 4096);
    for block in 0..4u8 {
        write.extend(std::iter::repeat_n(0xA0 | block, 4096));
    }
    zm.submit_write("test-vol", Lba(32), 4, &write, 0).unwrap();

    let mut read = vec![0u8; write.len()];
    zm.submit_reads("test-vol", Lba(32), 4, 0, &mut read)
        .unwrap();
    assert_eq!(read, write);

    zm.shutdown().unwrap();
}

/// ZoneManager read of unmapped block returns None.
#[test]
fn zone_manager_read_unmapped() {
    let mut zm = setup_zone_manager(2);

    let result = zm.submit_read("test-vol", Lba(500)).unwrap();
    assert!(result.is_none());

    zm.shutdown().unwrap();
}

#[test]
fn zone_manager_concurrent_reads_inline_no_serialization() {
    use onyx_storage::io::uring::IoUringSession;
    use std::thread;
    use std::time::Duration;

    // Build a zone manager that uses the io_uring backend so the inline
    // read path also exercises the new code in this configuration.
    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 4096 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    data_tmp.as_file().set_len(4096 * 10000).unwrap();
    let data_dev = RawDevice::open(data_tmp.path()).unwrap();
    let session = Arc::new(IoUringSession::new(64).unwrap());
    let io_engine = Arc::new(IoEngine::new_uring(data_dev, false, session));

    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    // Use zone_count=1 deliberately — under the old code every LBA mapped
    // to zone 0, so all reads were serialised through one worker. With the
    // inline read design, parallel readers must complete in parallel.
    let zm = Arc::new(ZoneManager::new(1, 256, meta, buffer_pool, io_engine).unwrap());

    let vol = "concurrent-readers";
    for i in 0..32u64 {
        let mut data = vec![0u8; 4096];
        data[0] = i as u8;
        zm.submit_write(vol, Lba(i), 1, &data, 0).unwrap();
    }

    // Spin up 8 reader threads, each reading the full LBA range twice.
    // Without zone-level serialisation, all reads should succeed without
    // any deadlock or starvation.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let zm = zm.clone();
        let vol = vol.to_string();
        handles.push(thread::spawn(move || {
            for _ in 0..2 {
                for i in 0..32u64 {
                    let data = zm
                        .submit_read(&vol, Lba(i))
                        .expect("read must succeed under concurrent inline path")
                        .expect("each LBA must map");
                    assert_eq!(data[0], i as u8, "wrong payload for lba {}", i);
                }
            }
        }));
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    for h in handles {
        let remaining = deadline.checked_duration_since(std::time::Instant::now());
        assert!(
            remaining.is_some(),
            "reader thread deadlocked — inline read path should not stall"
        );
        h.join().unwrap();
    }
}

#[test]
fn zone_manager_read_pool_decompresses_concurrently() {
    use onyx_storage::buffer::flush::BufferFlusher;
    use onyx_storage::config::FlushConfig;
    use onyx_storage::io::read_pool::ReadPool;
    use onyx_storage::io::uring::IoUringSession;
    use onyx_storage::lifecycle::VolumeLifecycleManager;
    use onyx_storage::space::allocator::SpaceAllocator;
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    // Stand up the full read path: WriteBufferPool → MetaStore → IoEngine
    // (uring backend) → ReadPool. Then write LZ4-compressible data through
    // the flusher and read it back concurrently from many threads to verify
    // batched io_uring + parallel decompression works end-to-end.
    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 1024 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    let data_size = 4096 * 10000;
    data_tmp.as_file().set_len(data_size as u64).unwrap();
    let data_dev = RawDevice::open(data_tmp.path()).unwrap();
    let session = Arc::new(IoUringSession::new(64).unwrap());
    let io_engine = Arc::new(IoEngine::new_uring(data_dev, false, session));

    let lifecycle = Arc::new(VolumeLifecycleManager::default());
    let allocator = Arc::new(SpaceAllocator::new(data_size as u64, 0));
    let metrics = Arc::new(onyx_storage::metrics::EngineMetrics::default());

    // Build the ReadPool against the same data device.
    let pool_dev = RawDevice::open(data_tmp.path()).unwrap();
    let read_pool = Arc::new(
        ReadPool::start(
            4,
            64,
            &pool_dev,
            onyx_storage::types::RESERVED_BLOCKS,
            BLOCK_SIZE,
            false,
            metrics.clone(),
        )
        .unwrap(),
    );
    drop(pool_dev);

    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let zm = Arc::new(
        ZoneManager::new_full(
            1,
            256,
            meta.clone(),
            buffer_pool.clone(),
            io_engine.clone(),
            metrics.clone(),
            Some(allocator.clone()),
            // This read-pool soak test never issues discard, so the discard
            // cleanup lifecycle is unused here.
            None,
            Some(read_pool.clone()),
        )
        .unwrap(),
    );

    // Register a volume that uses LZ4 so reads exercise the decompression
    // path on the ReadPool worker.
    let vol = "rp-soak";
    meta.put_volume(&onyx_storage::types::VolumeConfig {
        id: VolumeId(vol.to_string()),
        size_bytes: data_size as u64,
        block_size: 4096,
        compression: CompressionAlgo::Lz4,
        created_at: 0,
        zone_count: 1,
    })
    .unwrap();

    // Compressible payload (repeating pattern → high LZ4 ratio).
    let payloads: Vec<Vec<u8>> = (0..32u64)
        .map(|i| {
            let mut v = Vec::with_capacity(4096);
            for j in 0..4096u32 {
                v.push(((j as u64 ^ i).wrapping_mul(0x100000001b3)) as u8);
            }
            v
        })
        .collect();

    for (i, p) in payloads.iter().enumerate() {
        zm.submit_write(vol, Lba(i as u64), 1, p, 0).unwrap();
    }

    // Flush to push everything through to LV3 so reads must go through the
    // ReadPool (buffer index will be empty after flush).
    let mut flusher = BufferFlusher::start(
        buffer_pool.clone(),
        meta.clone(),
        lifecycle.clone(),
        allocator.clone(),
        io_engine.clone(),
        &FlushConfig::default(),
        &onyx_storage::dedup::config::DedupConfig::default(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while buffer_pool.pending_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "flush did not drain in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    flusher.stop();

    // Fire 8 reader threads, each reading the full LBA range twice. With
    // ReadPool active these reads dispatch to 4 worker threads, get batched
    // into io_uring submits, then decompressed in parallel.
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for t in 0..8 {
        let zm = zm.clone();
        let payloads = payloads.clone();
        let barrier = barrier.clone();
        let vol = vol.to_string();
        handles.push(thread::spawn(move || {
            barrier.wait();
            for round in 0..2 {
                for i in 0..32u64 {
                    let got = zm
                        .submit_read(&vol, Lba(i))
                        .expect("read must succeed via ReadPool")
                        .expect("LBA must map after flush");
                    assert_eq!(
                        got, payloads[i as usize],
                        "thread {} round {} lba {} mismatch",
                        t, round, i
                    );
                }
            }
        }));
    }
    let timeout = std::time::Instant::now() + Duration::from_secs(10);
    for h in handles {
        assert!(
            std::time::Instant::now() < timeout,
            "ReadPool reader thread deadlocked"
        );
        h.join().unwrap();
    }

    // Sanity: at least one CRC-clean LV3 hit went through the pool.
    let lv3_hits = metrics
        .read_lv3_hits
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        lv3_hits >= 32 * 16,
        "expected many lv3 hits, got {lv3_hits}"
    );
    assert_eq!(
        metrics
            .read_crc_errors
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "no CRC errors expected on cold reads"
    );
}

/// Host reads through the inline chunklet-style reader (`start_backend`) give
/// the same bytes with `read-direct` on (decoded straight into the host
/// buffer) and off (a `Vec` per LV3 read, copied in): LZ4 units, uncompressed
/// data, whole and partial units, holes, and ranges that mix them.
#[test]
fn zone_manager_direct_reads_match_copying_path() {
    use onyx_storage::buffer::flush::BufferFlusher;
    use onyx_storage::config::FlushConfig;
    use onyx_storage::io::aligned::AlignedBuf;
    use onyx_storage::io::block_backend::BlockBackend;
    use onyx_storage::io::read_pool::{read_direct_stats, set_read_direct_enabled, ReadPool};
    use onyx_storage::lifecycle::VolumeLifecycleManager;
    use onyx_storage::space::allocator::SpaceAllocator;
    use std::time::Duration;

    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 1024 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    let data_size = 4096 * 10000;
    data_tmp.as_file().set_len(data_size as u64).unwrap();
    let io_engine = Arc::new(IoEngine::new(
        RawDevice::open(data_tmp.path()).unwrap(),
        false,
    ));
    let lifecycle = Arc::new(VolumeLifecycleManager::default());
    let allocator = Arc::new(SpaceAllocator::new(data_size as u64, 0));
    let metrics = Arc::new(onyx_storage::metrics::EngineMetrics::default());
    let backend: Arc<dyn BlockBackend> = Arc::new(RawDevice::open(data_tmp.path()).unwrap());
    let read_pool = Arc::new(
        ReadPool::start_backend(
            2,
            backend,
            onyx_storage::types::RESERVED_BLOCKS,
            BLOCK_SIZE,
            false,
            metrics.clone(),
        )
        .unwrap(),
    );
    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let zm = ZoneManager::new_full(
        1,
        256,
        meta.clone(),
        buffer_pool.clone(),
        io_engine.clone(),
        metrics.clone(),
        Some(allocator.clone()),
        None,
        Some(read_pool),
    )
    .unwrap();
    let vol = "direct-read";
    meta.put_volume(&onyx_storage::types::VolumeConfig {
        id: VolumeId(vol.to_string()),
        size_bytes: data_size as u64,
        block_size: 4096,
        compression: CompressionAlgo::Lz4,
        created_at: 0,
        zone_count: 1,
    })
    .unwrap();

    let bs = BLOCK_SIZE as usize;
    let mut model: Vec<Option<Vec<u8>>> = vec![None; 48];
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut noise = |len: usize| {
        (0..len)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect::<Vec<u8>>()
    };
    let compressible = |lba: u64| {
        (0..bs)
            .map(|j| (lba as u8).wrapping_mul(3).wrapping_add((j % 11) as u8))
            .collect::<Vec<u8>>()
    };
    // 0..8: one compressible write (LZ4 unit). 16..24: one incompressible
    // write (uncompressed). 32..36: single-block incompressible writes.
    let mut write = |start: u64, blocks: Vec<Vec<u8>>| {
        let payload: Vec<u8> = blocks.concat();
        zm.submit_write(vol, Lba(start), blocks.len() as u32, &payload, 0)
            .unwrap();
        for (i, block) in blocks.into_iter().enumerate() {
            model[start as usize + i] = Some(block);
        }
    };
    write(0, (0..8).map(compressible).collect());
    write(16, (0..8).map(|_| noise(bs)).collect());
    for lba in 32..36 {
        write(lba, vec![noise(bs)]);
    }

    let mut flusher = BufferFlusher::start(
        buffer_pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        io_engine,
        &FlushConfig::default(),
        &onyx_storage::dedup::config::DedupConfig::default(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while buffer_pool.pending_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "flush did not drain in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    flusher.stop();

    let ranges = [
        (0u64, 8u32),
        (2, 3),
        (7, 1),
        (16, 8),
        (18, 2),
        (30, 8),
        (5, 14),
        (0, 40),
    ];
    let read_all = |label: &str| {
        for &(start, count) in &ranges {
            let mut out = AlignedBuf::new_zeroed(count as usize * bs, false).unwrap();
            out.as_mut_slice().fill(0xEE);
            zm.submit_reads(vol, Lba(start), count, 0, out.as_mut_slice())
                .unwrap();
            for i in 0..count as usize {
                let lba = start as usize + i;
                let got = &out.as_slice()[i * bs..(i + 1) * bs];
                match &model[lba] {
                    Some(block) => assert_eq!(got, &block[..], "{label}: lba {lba}"),
                    None => assert!(got.iter().all(|&b| b == 0), "{label}: hole lba {lba}"),
                }
            }
        }
    };

    set_read_direct_enabled(true);
    let before = read_direct_stats();
    read_all("direct");
    let after = read_direct_stats();
    assert!(
        after.0 + after.1 + after.2 > before.0 + before.1 + before.2,
        "direct path never ran: {before:?} -> {after:?}"
    );

    set_read_direct_enabled(false);
    let before = read_direct_stats();
    read_all("copying");
    assert_eq!(
        read_direct_stats(),
        before,
        "copying path must not touch the direct counters"
    );
    set_read_direct_enabled(true);
    assert_eq!(
        metrics
            .read_crc_errors
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// `read-scratch` (per-thread reusable `Vec`s on the host read path) changes
/// no byte: the same single-block, partial-unit, whole-unit, multi-raw-extent,
/// hole, range-scan (32+ LBAs) and LV2-buffer-hit reads match the model with
/// the knob off, on, on again (warm scratch), and from several threads at
/// once; `pooled` only grows while it is on.
#[test]
fn zone_manager_read_scratch_matches_plain_path() {
    use onyx_storage::buffer::flush::BufferFlusher;
    use onyx_storage::config::FlushConfig;
    use onyx_storage::io::aligned::AlignedBuf;
    use onyx_storage::io::block_backend::BlockBackend;
    use onyx_storage::io::read_pool::{set_read_direct_enabled, set_read_inline_enabled, ReadPool};
    use onyx_storage::lifecycle::VolumeLifecycleManager;
    use onyx_storage::mem::scratch::{read_scratch_stats, set_read_scratch_enabled};
    use onyx_storage::space::allocator::SpaceAllocator;
    use std::time::Duration;

    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 1024 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    let data_size = 4096 * 10000;
    data_tmp.as_file().set_len(data_size as u64).unwrap();
    let io_engine = Arc::new(IoEngine::new(
        RawDevice::open(data_tmp.path()).unwrap(),
        false,
    ));
    let lifecycle = Arc::new(VolumeLifecycleManager::default());
    let allocator = Arc::new(SpaceAllocator::new(data_size as u64, 0));
    let metrics = Arc::new(onyx_storage::metrics::EngineMetrics::default());
    let backend: Arc<dyn BlockBackend> = Arc::new(RawDevice::open(data_tmp.path()).unwrap());
    let read_pool = Arc::new(
        ReadPool::start_backend(
            2,
            backend,
            onyx_storage::types::RESERVED_BLOCKS,
            BLOCK_SIZE,
            false,
            metrics.clone(),
        )
        .unwrap(),
    );
    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let zm = ZoneManager::new_full(
        1,
        256,
        meta.clone(),
        buffer_pool.clone(),
        io_engine.clone(),
        metrics.clone(),
        Some(allocator.clone()),
        None,
        Some(read_pool),
    )
    .unwrap();
    let vol = "read-scratch";
    meta.put_volume(&onyx_storage::types::VolumeConfig {
        id: VolumeId(vol.to_string()),
        size_bytes: data_size as u64,
        block_size: 4096,
        compression: CompressionAlgo::Lz4,
        created_at: 0,
        zone_count: 1,
    })
    .unwrap();

    let bs = BLOCK_SIZE as usize;
    let mut model: Vec<Option<Vec<u8>>> = vec![None; 64];
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut noise = |len: usize| {
        (0..len)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect::<Vec<u8>>()
    };
    let compressible = |lba: u64| {
        (0..bs)
            .map(|j| (lba as u8).wrapping_mul(3).wrapping_add((j % 11) as u8))
            .collect::<Vec<u8>>()
    };
    // 0..8: one compressible write (LZ4 unit). 16..24: one incompressible
    // write (uncompressed). 32..36: single-block incompressible writes.
    let mut write = |start: u64, blocks: Vec<Vec<u8>>| {
        let payload: Vec<u8> = blocks.concat();
        zm.submit_write(vol, Lba(start), blocks.len() as u32, &payload, 0)
            .unwrap();
        for (i, block) in blocks.into_iter().enumerate() {
            model[start as usize + i] = Some(block);
        }
    };
    write(0, (0..8).map(compressible).collect());
    write(16, (0..8).map(|_| noise(bs)).collect());
    for lba in 32..36 {
        write(lba, vec![noise(bs)]);
    }

    let mut flusher = BufferFlusher::start(
        buffer_pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        io_engine,
        &FlushConfig::default(),
        &onyx_storage::dedup::config::DedupConfig::default(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while buffer_pool.pending_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "flush did not drain in time"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    flusher.stop();

    // Still in the LV2 buffer (the flusher is stopped): buffer hits, one of
    // them an overwrite of a flushed block.
    write(44, (0..3).map(|_| noise(bs)).collect());
    write(33, vec![noise(bs)]);
    write(5, vec![noise(bs)]);

    let ranges = [
        (0u64, 8u32),
        (2, 3),
        (7, 1),
        (16, 8),
        (18, 2),
        (30, 8),
        (5, 14),
        (33, 1),
        (44, 3),
        (42, 8),
        (0, 40),
        (0, 48),
        (10, 40),
    ];
    let zm = Arc::new(zm);
    let model = Arc::new(model);
    let vol_s = vol.to_string();
    let read_all = {
        let zm = zm.clone();
        let model = model.clone();
        move |label: &str| {
            for &(start, count) in &ranges {
                let mut out = AlignedBuf::new_zeroed(count as usize * bs, false).unwrap();
                out.as_mut_slice().fill(0xEE);
                zm.submit_reads(&vol_s, Lba(start), count, 0, out.as_mut_slice())
                    .unwrap();
                for i in 0..count as usize {
                    let lba = start as usize + i;
                    let got = &out.as_slice()[i * bs..(i + 1) * bs];
                    match &model[lba] {
                        Some(block) => assert_eq!(got, &block[..], "{label}: lba {lba}"),
                        None => assert!(got.iter().all(|&b| b == 0), "{label}: hole lba {lba}"),
                    }
                }
            }
        }
    };

    set_read_inline_enabled(true);
    set_read_direct_enabled(true);
    set_read_scratch_enabled(false);
    let off0 = read_scratch_stats();
    read_all("scratch off");
    assert_eq!(
        read_scratch_stats().0,
        off0.0,
        "pooled takes moved with the knob off"
    );

    set_read_scratch_enabled(true);
    let on0 = read_scratch_stats();
    read_all("scratch on");
    let on1 = read_scratch_stats();
    assert!(on1.0 > on0.0, "scratch never pooled: {on0:?} -> {on1:?}");
    read_all("scratch on, warm");
    assert!(read_scratch_stats().0 > on1.0);

    let handles: Vec<_> = (0..4)
        .map(|t| {
            let read_all = read_all.clone();
            std::thread::spawn(move || {
                for round in 0..4 {
                    read_all(&format!("scratch on, thread {t} round {round}"));
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    set_read_scratch_enabled(false);
    read_all("scratch off again");
    // Back to the shipped values.
    set_read_scratch_enabled(true);
    set_read_direct_enabled(true);
    assert_eq!(
        metrics
            .read_crc_errors
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// A host read of 32+ LBAs looks its mappings up with metadb's range scan. A
/// write the flusher has applied is gone from the LV2 index but — with the L2P
/// buffer on — lives only in metadb's buffer until its BFG folds (the roll
/// timer is 30 s), so the range scan has to see it there. Before metadb laid
/// its buffer over range scans, such a read returned zeros for a first write
/// and spun on `Retry` (re-check against the buffer-aware multi_get) for an
/// overwrite.
#[test]
fn zone_manager_range_reads_see_applied_but_unfolded_writes() {
    use onyx_storage::buffer::flush::BufferFlusher;
    use onyx_storage::config::FlushConfig;
    use onyx_storage::io::aligned::AlignedBuf;
    use onyx_storage::io::block_backend::BlockBackend;
    use onyx_storage::io::read_pool::ReadPool;
    use onyx_storage::lifecycle::VolumeLifecycleManager;
    use onyx_storage::space::allocator::SpaceAllocator;
    use std::time::Duration;

    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 600_000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        l2p_buffer_enabled: true,
        l2p_buffer_max_interval_ms: 600_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 1024 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    let data_size = 4096 * 10000;
    data_tmp.as_file().set_len(data_size as u64).unwrap();
    let io_engine = Arc::new(IoEngine::new(
        RawDevice::open(data_tmp.path()).unwrap(),
        false,
    ));
    let lifecycle = Arc::new(VolumeLifecycleManager::default());
    let allocator = Arc::new(SpaceAllocator::new(data_size as u64, 0));
    let metrics = Arc::new(onyx_storage::metrics::EngineMetrics::default());
    let backend: Arc<dyn BlockBackend> = Arc::new(RawDevice::open(data_tmp.path()).unwrap());
    let read_pool = Arc::new(
        ReadPool::start_backend(
            2,
            backend,
            onyx_storage::types::RESERVED_BLOCKS,
            BLOCK_SIZE,
            false,
            metrics.clone(),
        )
        .unwrap(),
    );
    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let zm = Arc::new(
        ZoneManager::new_full(
            1,
            256,
            meta.clone(),
            buffer_pool.clone(),
            io_engine.clone(),
            metrics.clone(),
            Some(allocator.clone()),
            None,
            Some(read_pool),
        )
        .unwrap(),
    );
    let vol = "range-unfolded";
    meta.put_volume(&onyx_storage::types::VolumeConfig {
        id: VolumeId(vol.to_string()),
        size_bytes: data_size as u64,
        block_size: 4096,
        compression: CompressionAlgo::None,
        created_at: 0,
        zone_count: 1,
    })
    .unwrap();

    let mut flusher = BufferFlusher::start(
        buffer_pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        io_engine,
        &FlushConfig::default(),
        &onyx_storage::dedup::config::DedupConfig::default(),
    );

    let bs = BLOCK_SIZE as usize;
    const LBAS: u64 = 64;
    let block = |generation: u8, lba: u64| -> Vec<u8> {
        (0..bs)
            .map(|j| (j as u8) ^ (lba as u8).wrapping_mul(7) ^ generation.wrapping_mul(0x5b))
            .collect()
    };
    let write_generation = |generation: u8| {
        for start in (0..LBAS).step_by(8) {
            let payload: Vec<u8> = (start..start + 8)
                .flat_map(|lba| block(generation, lba))
                .collect();
            zm.submit_write(vol, Lba(start), 8, &payload, 0).unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while buffer_pool.pending_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "flush did not drain in time"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    // Off-thread with a deadline: the pre-fix overwrite case never returns.
    let read_all = |generation: u8, label: &str| {
        let (tx, rx) = std::sync::mpsc::channel();
        let zm = zm.clone();
        std::thread::spawn(move || {
            let mut out = AlignedBuf::new_zeroed(LBAS as usize * bs, false).unwrap();
            let result = zm.submit_reads(vol, Lba(0), LBAS as u32, 0, out.as_mut_slice());
            let _ = tx.send(result.map(|()| out.as_slice().to_vec()));
        });
        let out = rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| panic!("{label}: the range read never returned"))
            .unwrap();
        for lba in 0..LBAS {
            let got = &out[lba as usize * bs..(lba as usize + 1) * bs];
            assert!(
                got == block(generation, lba).as_slice(),
                "{label}: lba {lba}"
            );
        }
    };

    // First write, applied, never folded: was read back as zeros.
    write_generation(1);
    read_all(1, "first write");
    // Fold it, then overwrite: the folded view holds generation 1, the buffer
    // generation 2. Was a `Retry` spin until the BFG folded.
    meta.sync_durable().unwrap();
    read_all(1, "first write, folded");
    write_generation(2);
    read_all(2, "overwrite");
    flusher.stop();
}

/// `submit_write_deferred_filled` asks for each zone chunk's bytes by offset
/// into the write (here: a write across the 256-block zone boundary, so two
/// chunks), takes the filled allocations as the payloads, and a failing fill
/// fails the write.
#[test]
fn zone_manager_filled_write_reads_back_across_a_zone_split() {
    let mut zm = setup_zone_manager(4);
    let lba_count = 8u32;
    let data: Vec<u8> = (0..lba_count as usize * 4096)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[0])
        .collect();
    let mut asked = Vec::new();
    let tickets = zm
        .submit_write_deferred_filled("test-vol", Lba(252), lba_count, 0, |dst, offset| {
            let len = dst.len();
            asked.push((offset, len));
            for (d, s) in dst.iter_mut().zip(&data[offset..offset + len]) {
                d.write(*s);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(asked, vec![(0, 4 * 4096), (4 * 4096, 4 * 4096)]);
    for ticket in tickets {
        ticket.wait().unwrap();
    }
    let mut read = vec![0u8; data.len()];
    zm.submit_reads("test-vol", Lba(252), lba_count, 0, &mut read)
        .unwrap();
    assert_eq!(read, data);

    let failed = zm.submit_write_deferred_filled("test-vol", Lba(600), 1, 0, |_, _| {
        Err(onyx_storage::error::OnyxError::Ublk("injected".into()))
    });
    match failed {
        Err(err) => assert!(err.to_string().contains("injected"), "{err}"),
        Ok(_) => panic!("a failing fill must fail the write"),
    }

    zm.shutdown().unwrap();
}

/// Sub-4K writes into one 4 KiB block from many threads at once: every
/// sector must end with its own writer's last bytes. Before the block lock a
/// read-modify-write could read the block, lose the race to another writer's
/// append, then append the stale copy over it (fio crc32c verify on the box
/// lost sectors exactly this way).
#[test]
fn concurrent_partial_writes_into_one_block_keep_every_sector() {
    let zm = Arc::new(setup_zone_manager(4));
    let lba = 40u64;
    let rounds = 30u8;
    let handles: Vec<_> = (0..8u8)
        .map(|sector| {
            let zm = zm.clone();
            std::thread::spawn(move || {
                for round in 0..rounds {
                    let byte = (sector << 4) | (round & 0x0f);
                    zm.submit_write_partial(
                        "test-vol",
                        lba * 4096 + sector as u64 * 512,
                        &[byte; 512],
                        0,
                    )
                    .unwrap();
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    let block = zm.submit_read("test-vol", Lba(lba)).unwrap().unwrap();
    for sector in 0..8u8 {
        let want = (sector << 4) | ((rounds - 1) & 0x0f);
        let got = &block[sector as usize * 512..(sector as usize + 1) * 512];
        assert!(
            got.iter().all(|&b| b == want),
            "sector {sector}: want {want:#04x}, got {:#04x}",
            got[0]
        );
    }
}

/// Partial writes into one block racing whole-block writes of it, under both
/// stripe modes for whole-block appends (exclusive, and shared — whole-block
/// appends then exclude only partial RMWs, not each other). The whole-block
/// writer fills the block with version `v` and publishes `v` once its write
/// returns; partial writers only touch sectors 0..4, so sectors 4..8 always
/// hold whole-block bytes, and no read may see one older than a version
/// published before it. An RMW that read the block before a whole-block write
/// and appended after it puts exactly such an older version back.
#[test]
fn partial_writes_racing_whole_block_writes_never_resurrect_old_data() {
    use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
    use onyx_storage::zone::manager::{block_write_lock_shared, set_block_write_lock_shared};

    let shipped = block_write_lock_shared();
    for shared in [false, true] {
        set_block_write_lock_shared(shared);
        let zm = Arc::new(setup_zone_manager(4));
        let lba = 40u64;
        let completed = Arc::new(AtomicU8::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let whole = {
            let (zm, completed) = (zm.clone(), completed.clone());
            std::thread::spawn(move || {
                for version in 1..=60u8 {
                    zm.submit_write("test-vol", Lba(lba), 1, &[0x80 | version; 4096], 0)
                        .unwrap();
                    completed.store(version, Ordering::Release);
                }
            })
        };
        let partials: Vec<_> = (0..4u8)
            .map(|sector| {
                let zm = zm.clone();
                std::thread::spawn(move || {
                    for round in 0..40u8 {
                        let byte = (sector << 4) | (round & 0x0f);
                        zm.submit_write_partial(
                            "test-vol",
                            lba * 4096 + sector as u64 * 512,
                            &[byte; 512],
                            0,
                        )
                        .unwrap();
                    }
                })
            })
            .collect();
        let reader = {
            let (zm, completed, stop) = (zm.clone(), completed.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let floor = completed.load(Ordering::Acquire);
                    let Some(block) = zm.submit_read("test-vol", Lba(lba)).unwrap() else {
                        continue;
                    };
                    for sector in 4..8 {
                        let got = block[sector * 512] & 0x7f;
                        assert!(
                            got >= floor,
                            "shared={shared}: sector {sector} holds version {got} after \
                             version {floor} was written"
                        );
                    }
                }
            })
        };
        whole.join().unwrap();
        for handle in partials {
            handle.join().unwrap();
        }
        stop.store(true, Ordering::Release);
        reader.join().unwrap();
        let block = zm.submit_read("test-vol", Lba(lba)).unwrap().unwrap();
        for sector in 4..8 {
            assert_eq!(block[sector * 512], 0x80 | 60, "shared={shared}: sector {sector}");
        }
    }
    set_block_write_lock_shared(shipped);
}

/// `payload-pool` recycles LV2 write payloads: with it on, writes through both
/// `submit_write` (copy-in) and `submit_write_deferred_filled` (the ublk
/// path), reads that hit the LV2 buffer, a live flusher releasing (and so
/// recycling) payloads, overwrites of part of the range while the rest stays
/// live, and reads from LV3 all match the model byte for byte; no recycled
/// buffer's old bytes ever leak into a later write.
#[test]
fn zone_manager_payload_pool_recycling_matches_model() {
    use onyx_storage::buffer::flush::BufferFlusher;
    use onyx_storage::config::FlushConfig;
    use onyx_storage::lifecycle::VolumeLifecycleManager;
    use onyx_storage::mem::payload::{
        payload_pool_stats, set_payload_pool_enabled,
    };
    use onyx_storage::space::allocator::SpaceAllocator;
    use std::time::Duration;

    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            // Back to the shipped value.
            set_payload_pool_enabled(true);
        }
    }

    let meta_dir = tempdir().unwrap();
    let meta_config = MetaConfig {
        path: Some(meta_dir.path().to_path_buf()),
        block_cache_mb: 8,
        memtable_budget_mb: 0,
        index_pin_mb: 0,
        lsm_bloom_bits_per_entry: 10,
        checkpoint_interval_ms: 5000,
        group_commit_timeout_us: 1,
        wal_dir: None,
        dedup_shards: 8,
        dedup_cuckoo_buckets: 1_000_000,
        dedup_l1_cache_entries: 256_000,
        ..MetaConfig::default()
    };
    let meta = Arc::new(MetaStore::open(&meta_config).unwrap());

    let buf_tmp = NamedTempFile::new().unwrap();
    let buf_size = 4096 + 4096 + 1024 * 8192;
    buf_tmp.as_file().set_len(buf_size).unwrap();
    let buf_dev = RawDevice::open_or_create(buf_tmp.path(), buf_size).unwrap();
    let buffer_pool = Arc::new(WriteBufferPool::open(buf_dev).unwrap());

    let data_tmp = NamedTempFile::new().unwrap();
    let data_size = 4096 * 10000;
    data_tmp.as_file().set_len(data_size as u64).unwrap();
    let io_engine = Arc::new(IoEngine::new(
        RawDevice::open(data_tmp.path()).unwrap(),
        false,
    ));
    let lifecycle = Arc::new(VolumeLifecycleManager::default());
    let allocator = Arc::new(SpaceAllocator::new(data_size as u64, 0));
    let metrics = Arc::new(onyx_storage::metrics::EngineMetrics::default());
    std::mem::forget(meta_dir);
    std::mem::forget(buf_tmp);
    std::mem::forget(data_tmp);

    let zm = ZoneManager::new_full(
        1,
        256,
        meta.clone(),
        buffer_pool.clone(),
        io_engine.clone(),
        metrics.clone(),
        Some(allocator.clone()),
        None,
        None,
    )
    .unwrap();
    let vol = "payload-pool";
    meta.put_volume(&onyx_storage::types::VolumeConfig {
        id: VolumeId(vol.to_string()),
        size_bytes: data_size as u64,
        block_size: 4096,
        compression: CompressionAlgo::Lz4,
        created_at: 0,
        zone_count: 1,
    })
    .unwrap();

    let _restore = Restore;
    set_payload_pool_enabled(true);
    let bs = BLOCK_SIZE as usize;
    const LBAS: usize = 64;
    let mut model: Vec<Option<Vec<u8>>> = vec![None; LBAS];
    // Distinct, partly compressible bytes per (round, lba).
    let block = |round: u8, lba: usize| -> Vec<u8> {
        (0..bs)
            .map(|j| {
                round
                    .wrapping_mul(61)
                    .wrapping_add((lba as u8).wrapping_mul(7))
                    .wrapping_add((j / 64) as u8)
            })
            .collect()
    };

    let write = |model: &mut Vec<Option<Vec<u8>>>, round: u8, start: usize, blocks: usize, filled: bool| {
        let data: Vec<u8> = (start..start + blocks).flat_map(|l| block(round, l)).collect();
        if filled {
            let tickets = zm
                .submit_write_deferred_filled(vol, Lba(start as u64), blocks as u32, 0, |dst, off| {
                    for (i, d) in dst.iter_mut().enumerate() {
                        d.write(data[off + i]);
                    }
                    Ok(())
                })
                .unwrap();
            for t in tickets {
                t.wait().unwrap();
            }
        } else {
            zm.submit_write(vol, Lba(start as u64), blocks as u32, &data, 0)
                .unwrap();
        }
        for l in start..start + blocks {
            model[l] = Some(block(round, l));
        }
    };
    let read_all = |model: &Vec<Option<Vec<u8>>>, label: &str| {
        for start in [0usize, 5, 13, 40] {
            let count = (LBAS - start).min(24);
            let mut out = vec![0xEEu8; count * bs];
            zm.submit_reads(vol, Lba(start as u64), count as u32, 0, &mut out)
                .unwrap();
            for i in 0..count {
                let got = &out[i * bs..(i + 1) * bs];
                match &model[start + i] {
                    Some(b) => assert_eq!(got, &b[..], "{label}: lba {}", start + i),
                    None => assert!(got.iter().all(|&x| x == 0), "{label}: hole {}", start + i),
                }
            }
        }
        for lba in 0..LBAS {
            let got = zm.submit_read(vol, Lba(lba as u64)).unwrap();
            match (&model[lba], got) {
                (Some(b), Some(g)) => assert_eq!(&g[..], &b[..], "{label}: single lba {lba}"),
                (None, None) => {}
                (None, Some(g)) => {
                    assert!(g.iter().all(|&x| x == 0), "{label}: hole {lba}")
                }
                (Some(_), None) => panic!("{label}: lba {lba} unmapped"),
            }
        }
    };

    // Round 1: mixed shapes, read back from the LV2 buffer (no flusher yet).
    write(&mut model, 1, 0, 8, false);
    write(&mut model, 1, 8, 8, true);
    write(&mut model, 1, 16, 1, true);
    write(&mut model, 1, 17, 3, false);
    write(&mut model, 1, 20, 4, true);
    write(&mut model, 1, 24, 1, false);
    for l in 25..40 {
        write(&mut model, 1, l, 1, l % 2 == 0);
    }
    read_all(&model, "round1 lv2");

    let mut flusher = BufferFlusher::start(
        buffer_pool.clone(),
        meta.clone(),
        lifecycle,
        allocator,
        io_engine,
        &FlushConfig::default(),
        &onyx_storage::dedup::config::DedupConfig::default(),
    );
    let drain = |what: &str| {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while buffer_pool.pending_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "{what}: flush did not drain in time"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    drain("round1");
    read_all(&model, "round1 lv3");

    // Round 2: overwrite part of the range with new bytes while the flusher
    // is live (recycled payloads feed these writes); the rest stays in LV3.
    let hits_before = payload_pool_stats().hits;
    write(&mut model, 2, 4, 12, true);
    write(&mut model, 2, 20, 8, false);
    for l in 30..36 {
        write(&mut model, 2, l, 1, l % 2 == 1);
    }
    write(&mut model, 2, 48, 16, true);
    read_all(&model, "round2 mixed");
    drain("round2");
    read_all(&model, "round2 lv3");

    // Round 3: after more payloads were released.
    write(&mut model, 3, 0, 8, true);
    write(&mut model, 3, 8, 8, false);
    write(&mut model, 3, 44, 4, true);
    read_all(&model, "round3 mixed");
    drain("round3");
    flusher.stop();
    read_all(&model, "round3 lv3");

    assert!(
        payload_pool_stats().hits > hits_before,
        "recycled payloads were never reused: {:?}",
        payload_pool_stats()
    );
    assert_eq!(
        metrics
            .read_crc_errors
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}
