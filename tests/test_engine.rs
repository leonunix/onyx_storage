use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::sync::Arc;
use std::time::{Duration, Instant};

use onyx_storage::buffer::flush::{clear_test_failpoint, install_test_failpoint, FlushFailStage};
use onyx_storage::buffer::pool::WriteBufferPool;
use onyx_storage::buffer::pool::{clear_purge_volume_failpoint, install_purge_volume_failpoint};
use onyx_storage::config::*;
use onyx_storage::engine::OnyxEngine;
use onyx_storage::error::OnyxError;
use onyx_storage::io::device::RawDevice;
use onyx_storage::types::{CompressionAlgo, Lba, VolumeId};
use serial_test::serial;
use tempfile::{tempdir, NamedTempFile};

fn wait_for_flush(pool: &WriteBufferPool, timeout_ms: u64) -> bool {
    for _ in 0..(timeout_ms / 10) {
        if pool.pending_count() == 0 {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    pool.pending_count() == 0
}

fn make_config() -> (OnyxConfig, tempfile::TempDir, NamedTempFile, NamedTempFile) {
    let meta_dir = tempdir().unwrap();
    let buf_tmp = NamedTempFile::new().unwrap();
    let data_tmp = NamedTempFile::new().unwrap();

    // Buffer: superblock (4096) + room for entries
    let buf_size = 4096 + 256 * 4096;
    buf_tmp.as_file().set_len(buf_size as u64).unwrap();

    // Data device: 1000 blocks
    data_tmp.as_file().set_len(4096 * 1000).unwrap();

    let config = OnyxConfig {
        meta: MetaConfig {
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
        },
        storage: StorageConfig {
            data_device: Some(data_tmp.path().to_path_buf()),
            block_size: 4096,
            use_hugepages: false,
            default_compression: CompressionAlgo::None,
            io_backend: Default::default(),
            uring_sq_entries: 128,
            read_pool_workers: 4,
            lv3_per_shard_write_rings: true,
            raid_full_stripe_writes: false,
            lv3_batch_coalesce_us: 0,
            lv3_batch_target_bytes: 0,
            lv3_batch_executors: 0,
            lv3_batch_idle_dispatch: false,
            lv3_batch_min_dispatch_bytes: 0,
            stripe_group_lifetime_affinity: false,
            allocator_regions: 0,
            stripe_refill_run_stripes: 0,
            stripe_refill_width_bias: false,
            lane_affine_regions: false,
        },
        buffer: BufferConfig {
            device: Some(buf_tmp.path().to_path_buf()),
            capacity_mb: 1,
            flush_watermark_pct: 80,
            group_commit_wait_us: 250,
            shards: 1,
            max_memory_mb: 0,
            ..BufferConfig::default()
        },
        ublk: UblkConfig::default(),
        flush: FlushConfig::default(),
        engine: EngineConfig {
            zone_count: 2,
            zone_size_blocks: 128,
            ..EngineConfig::default()
        },
        gc: onyx_storage::gc::config::GcConfig {
            enabled: false,
            ..Default::default()
        },
        dedup: onyx_storage::dedup::config::DedupConfig::default(),
        ..OnyxConfig::default()
    };

    (config, meta_dir, buf_tmp, data_tmp)
}

fn make_config_with_buffer_shards(
    shards: usize,
) -> (OnyxConfig, tempfile::TempDir, NamedTempFile, NamedTempFile) {
    let (mut config, meta_dir, buf_tmp, data_tmp) = make_config();
    config.buffer.shards = shards;
    (config, meta_dir, buf_tmp, data_tmp)
}

fn wait_for_buffer_drain(engine: &OnyxEngine, timeout_ms: u64) -> bool {
    let Some(pool) = engine.buffer_pool() else {
        return true;
    };
    let steps = timeout_ms / 10;
    for _ in 0..steps {
        if pool.pending_count() == 0 {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    false
}

// --- Meta-only mode ---

// TODO: delete_volume in meta-only mode leaves stale volume entry.
// Re-enable once Engine::delete_volume properly removes from list_volumes.

#[test]
#[ignore]
fn meta_only_create_list_delete() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open_meta_only(&config).unwrap();

    // No volumes initially
    assert!(engine.list_volumes().unwrap().is_empty());

    // Create
    engine
        .create_volume("vol-a", 1024 * 1024, CompressionAlgo::Lz4)
        .unwrap();
    let vols = engine.list_volumes().unwrap();
    assert_eq!(vols.len(), 1);
    assert_eq!(vols[0].id.0, "vol-a");
    assert_eq!(vols[0].size_bytes, 1024 * 1024);

    // Create second
    engine
        .create_volume("vol-b", 2 * 1024 * 1024, CompressionAlgo::None)
        .unwrap();
    assert_eq!(engine.list_volumes().unwrap().len(), 2);

    // Delete
    engine.delete_volume("vol-a").unwrap();
    let vols = engine.list_volumes().unwrap();
    assert_eq!(vols.len(), 1);
    assert_eq!(vols[0].id.0, "vol-b");
}

#[test]
fn meta_only_snapshot_lifecycle() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open_meta_only(&config).unwrap();

    engine
        .create_volume("vol-a", 1024 * 1024, CompressionAlgo::Lz4)
        .unwrap();

    // Create a named snapshot.
    let info = engine.create_snapshot("vol-a", "snap1").unwrap();
    assert_eq!(info.volume, "vol-a");
    assert_eq!(info.name, "snap1");
    assert_eq!(info.size_bytes, 1024 * 1024);

    // It shows up in the per-volume and global listings.
    assert_eq!(engine.list_snapshots(Some("vol-a")).unwrap().len(), 1);
    assert_eq!(engine.list_snapshots(None).unwrap().len(), 1);

    // Duplicate (volume, name) is rejected.
    assert!(engine.create_snapshot("vol-a", "snap1").is_err());

    // Clone the snapshot into a new writable volume.
    let cloned = engine
        .clone_snapshot("vol-a", "snap1", "vol-clone")
        .unwrap();
    assert_eq!(cloned.id.0, "vol-clone");
    assert_eq!(cloned.size_bytes, 1024 * 1024);
    let vols: Vec<String> = engine
        .list_volumes()
        .unwrap()
        .into_iter()
        .map(|v| v.id.0)
        .collect();
    assert!(vols.contains(&"vol-a".to_string()));
    assert!(vols.contains(&"vol-clone".to_string()));

    // Cloning onto an existing volume name fails.
    assert!(engine
        .clone_snapshot("vol-a", "snap1", "vol-clone")
        .is_err());

    // Restore of an unchanged volume to its snapshot is a successful no-op.
    engine.restore_snapshot("vol-a", "snap1").unwrap();

    // Drop the snapshot; the live clone is unaffected.
    engine.delete_snapshot("vol-a", "snap1").unwrap();
    assert!(engine.list_snapshots(Some("vol-a")).unwrap().is_empty());
    assert!(engine
        .list_volumes()
        .unwrap()
        .iter()
        .any(|v| v.id.0 == "vol-clone"));

    // Deleting a snapshot that does not exist is a no-op.
    engine.delete_snapshot("vol-a", "missing").unwrap();

    // Tear down: drop the clone (leaf) before the parent.
    engine.delete_volume("vol-clone").unwrap();
    engine.delete_volume("vol-a").unwrap();
}

#[test]
fn meta_only_volume_usage_empty() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open_meta_only(&config).unwrap();
    engine
        .create_volume("vol-a", 4096 * 100, CompressionAlgo::Lz4)
        .unwrap();
    let usage = engine.volume_usage("vol-a").unwrap();
    assert_eq!(usage.volume, "vol-a");
    assert_eq!(usage.logical_size_bytes, 4096 * 100);
    // Nothing written yet: no mapped blocks, ratios default to 0.
    assert_eq!(usage.mapped_lbas, 0);
    assert_eq!(usage.mapped_bytes, 0);
    assert_eq!(usage.physical_bytes, 0);
    assert_eq!(usage.unique_blocks, 0);
    assert_eq!(usage.dedup_ratio, 0.0);
    assert!(usage.computed_at > 0, "usage carries an as-of stamp");
    // Second call within the TTL is served from the cold cache (same stamp).
    let again = engine.volume_usage("vol-a").unwrap();
    assert_eq!(again.computed_at, usage.computed_at);
    // Unknown volume errors.
    assert!(engine.volume_usage("nope").is_err());
}

#[test]
fn meta_only_snapshots_survive_reopen() {
    let (config, _md, _bf, _df) = make_config();
    {
        let engine = OnyxEngine::open_meta_only(&config).unwrap();
        engine
            .create_volume("vol-a", 1024 * 1024, CompressionAlgo::None)
            .unwrap();
        engine.create_snapshot("vol-a", "snap1").unwrap();
        engine.create_snapshot("vol-a", "snap2").unwrap();
        engine.shutdown().unwrap();
    }
    // Reopen: the snapshot catalog (v2) must persist across restart.
    let engine = OnyxEngine::open_meta_only(&config).unwrap();
    let snaps = engine.list_snapshots(Some("vol-a")).unwrap();
    assert_eq!(snaps.len(), 2);
    let names: Vec<String> = snaps.into_iter().map(|s| s.name).collect();
    assert!(names.contains(&"snap1".to_string()));
    assert!(names.contains(&"snap2".to_string()));
}

#[test]
fn meta_only_open_volume_fails() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open_meta_only(&config).unwrap();
    engine
        .create_volume("vol-a", 1024 * 1024, CompressionAlgo::None)
        .unwrap();
    // Cannot open volume in meta-only mode
    assert!(engine.open_volume("vol-a").is_err());
}

// --- Full engine mode ---

#[test]
fn full_engine_open_shutdown() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine.shutdown().unwrap();
    // Double shutdown is safe
    engine.shutdown().unwrap();
}

#[test]
#[serial]
fn shutdown_drains_pending_flush_retries_before_exit() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;

    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-shutdown-drain", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-shutdown-drain").unwrap();
    let data = vec![0xA5; 4096];

    install_test_failpoint(
        "vol-shutdown-drain",
        Lba(0),
        FlushFailStage::BeforeMetaWrite,
        None,
    );
    vol.write(0, &data).unwrap();
    drop(vol);

    let pool = engine.buffer_pool().unwrap();
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if pool.pending_count() > 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        pool.pending_count() > 0,
        "metadata failpoint should leave at least one pending buffer entry"
    );

    clear_test_failpoint(
        "vol-shutdown-drain",
        Lba(0),
        FlushFailStage::BeforeMetaWrite,
    );
    engine.shutdown().unwrap();
    drop(engine);

    let reopened = OnyxEngine::open(&config).unwrap();
    assert_eq!(
        reopened.buffer_pool().unwrap().pending_count(),
        0,
        "graceful shutdown must drain pending buffer entries before exit"
    );
    let reopened_vol = reopened.open_volume("vol-shutdown-drain").unwrap();
    assert_eq!(reopened_vol.read(0, 4096).unwrap(), data);
}

/// The P0 this pins: a shutdown that cannot drain the ring used to log a WARN,
/// discard the drain result, stamp the LV3 superblock CLEAN and report success —
/// which handed the whole backlog to the startup replay, the half that
/// hard-fails. A stuck drain must now fail the stop AND leave the marker dirty.
#[test]
#[serial]
fn shutdown_that_cannot_drain_fails_and_leaves_the_superblock_dirty() {
    let (mut config, _md, _bf, df) = make_config();
    config.dedup.enabled = false;
    // Give up on the stall quickly so the test does not sit through the 60 s
    // production detector.
    config.engine.shutdown_drain_stall_timeout_ms = 500;

    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-shutdown-stuck", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-shutdown-stuck").unwrap();
    let data = vec![0x5A; 4096];

    // Unlimited hits: this entry can never reach metadb, so the drain can never
    // reach quiescence.
    install_test_failpoint(
        "vol-shutdown-stuck",
        Lba(0),
        FlushFailStage::BeforeMetaWrite,
        None,
    );
    vol.write(0, &data).unwrap();

    // Behind it no entry's space is given back: a write waits for room, as long as
    // the engine runs.
    let pool = engine.buffer_pool().unwrap();
    let (next, written) = (data.clone(), Arc::new(AtomicUsize::new(0)));
    let writer = thread::spawn({
        let written = written.clone();
        move || loop {
            if let Err(error) = vol.write(4096, &next) {
                return error;
            }
            written.fetch_add(1, Ordering::Relaxed);
        }
    });
    let mut before = usize::MAX;
    while written.load(Ordering::Relaxed) != before {
        before = written.load(Ordering::Relaxed);
        thread::sleep(Duration::from_millis(500));
    }
    assert!(pool.pending_count() > 0);
    assert!(!writer.is_finished());
    drop(pool);

    let err = engine
        .shutdown()
        .expect_err("shutdown must not report success over an undrained ring");
    assert!(
        matches!(err, OnyxError::ShutdownIncomplete(_)),
        "expected ShutdownIncomplete, got {err:?}"
    );
    // Idempotent re-call must report the same failure, not launder it into Ok.
    assert!(matches!(
        engine.shutdown(),
        Err(OnyxError::ShutdownIncomplete(_))
    ));
    assert!(matches!(writer.join().unwrap(), OnyxError::MetaFenced(_)));
    drop(engine);

    let device = RawDevice::open(df.path()).unwrap();
    let sb = onyx_storage::io::superblock::read_superblock(&device)
        .unwrap()
        .expect("LV3 superblock must still be readable");
    assert!(
        !sb.is_clean_shutdown(),
        "an undrained shutdown must leave the dirty marker so the next open replays the ring"
    );
    drop(device);

    // With the failpoint gone the entry replays on reopen: the write was never
    // lost, it was only unapplied.
    clear_test_failpoint(
        "vol-shutdown-stuck",
        Lba(0),
        FlushFailStage::BeforeMetaWrite,
    );
    let reopened = OnyxEngine::open(&config).unwrap();
    assert_eq!(
        reopened.buffer_pool().unwrap().pending_count(),
        0,
        "engine-open replay must drain the tail the failed shutdown left behind"
    );
    let reopened_vol = reopened.open_volume("vol-shutdown-stuck").unwrap();
    assert_eq!(reopened_vol.read(0, 4096).unwrap(), data);
    drop(reopened_vol);
    reopened.shutdown().unwrap();
}

/// The clean half of the same contract: a drain that finishes stamps the marker
/// and returns Ok.
#[test]
#[serial]
fn clean_shutdown_still_marks_the_superblock_clean() {
    let (mut config, _md, _bf, df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-shutdown-clean", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    {
        let vol = engine.open_volume("vol-shutdown-clean").unwrap();
        vol.write(0, &vec![0x11; 4096]).unwrap();
    }
    engine.shutdown().unwrap();
    drop(engine);

    let device = RawDevice::open(df.path()).unwrap();
    let sb = onyx_storage::io::superblock::read_superblock(&device)
        .unwrap()
        .expect("LV3 superblock must be readable");
    assert!(
        sb.is_clean_shutdown(),
        "a drained shutdown must still mark the superblock clean"
    );
}

#[test]
fn full_engine_restore_snapshot_rolls_back() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-restore", 64 * 4096, CompressionAlgo::None)
        .unwrap();

    // Snapshot-era content: LBAs 0..8 = pattern A.
    let pat_a = |i: u64| vec![0x10 + i as u8; 4096];
    {
        let vol = engine.open_volume("vol-restore").unwrap();
        for i in 0u64..8 {
            vol.write(i * 4096, &pat_a(i)).unwrap();
        }
    }
    assert!(
        wait_for_flush(&engine.buffer_pool().unwrap(), 5000),
        "flush before snapshot"
    );
    engine.create_snapshot("vol-restore", "s1").unwrap();

    // Diverge: overwrite 0..4, add new LBAs 8..12.
    {
        let vol = engine.open_volume("vol-restore").unwrap();
        for i in 0u64..4 {
            vol.write(i * 4096, &vec![0xF0 + i as u8; 4096]).unwrap();
        }
        for i in 8u64..12 {
            vol.write(i * 4096, &vec![0xC0 + i as u8; 4096]).unwrap();
        }
    }
    assert!(
        wait_for_flush(&engine.buffer_pool().unwrap(), 5000),
        "flush before restore"
    );

    // Volume handle dropped above => not active; restore in place.
    engine.restore_snapshot("vol-restore", "s1").unwrap();

    // Restoring while the volume is open/served must be refused.
    {
        let _open = engine.open_volume("vol-restore").unwrap();
        assert!(engine.restore_snapshot("vol-restore", "s1").is_err());
    }

    // Reopen the engine so the read comes straight from durable metadb/LV3,
    // with no in-memory buffer state in play.
    engine.shutdown().unwrap();
    drop(engine);
    let engine = OnyxEngine::open(&config).unwrap();
    let vol = engine.open_volume("vol-restore").unwrap();
    // Overwrites reverted + untouched snapshot LBAs intact.
    for i in 0u64..8 {
        assert_eq!(
            vol.read(i * 4096, 4096).unwrap(),
            pat_a(i),
            "lba {i} restored"
        );
    }
    // Post-snapshot adds are gone (unmapped => zero-filled).
    for i in 8u64..12 {
        assert_eq!(
            vol.read(i * 4096, 4096).unwrap(),
            vec![0u8; 4096],
            "post-snapshot lba {i} removed"
        );
    }
}

/// Blocks only a snapshot still maps must not be handed out after a restart,
/// which rebuilds the free space from the metadata.
#[test]
fn snapshot_blocks_stay_allocated_across_a_restart() {
    for rc_authoritative_reclaim in [false, true] {
        let (mut config, _md, _bf, _df) = make_config();
        config.dedup.enabled = false;
        config.meta.rc_authoritative_reclaim = rc_authoritative_reclaim;
        let fill = |vol: &onyx_storage::volume::OnyxVolume, tag: u8| {
            for i in 0u8..32 {
                let block = vec![tag.wrapping_add(i); 4096];
                vol.write(u64::from(i) * 4096, &block).unwrap();
            }
        };
        let engine = OnyxEngine::open(&config).unwrap();
        engine
            .create_volume("v", 32 * 4096, CompressionAlgo::None)
            .unwrap();
        fill(&engine.open_volume("v").unwrap(), 0x10);
        assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 5000));
        engine.create_snapshot("v", "s").unwrap();
        fill(&engine.open_volume("v").unwrap(), 0x40);
        assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 5000));
        engine.shutdown().unwrap();
        drop(engine);

        let engine = OnyxEngine::open(&config).unwrap();
        for round in 0..4 {
            fill(&engine.open_volume("v").unwrap(), 0x70 + round);
            assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 5000));
        }
        engine.restore_snapshot("v", "s").unwrap();
        let vol = engine.open_volume("v").unwrap();
        for i in 0u8..32 {
            assert_eq!(
                vol.read(u64::from(i) * 4096, 4096).unwrap(),
                vec![0x10 + i; 4096],
                "lba {i}, rc_authoritative_reclaim={rc_authoritative_reclaim}"
            );
        }
    }
}

/// Every block a volume, its snapshots and its clones took comes back once the
/// last of them is gone, and none before that.
#[test]
fn deleting_snapshots_clones_and_volumes_returns_every_block() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.rc_authoritative_reclaim = true;
    config.gc.reclaim_grace_secs = 0;
    config.gc.scan_interval_ms = 50;
    let engine = OnyxEngine::open(&config).unwrap();
    let free = || engine.allocator().unwrap().free_block_count();
    let empty = free();
    const WRITE: usize = 32 * 1024;
    const WRITES: u64 = 16;
    let data = |tag: u64, i: u64| {
        // Does not compress, so that a unit takes several blocks.
        let mut x = (tag << 32 | i) + 1;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        };
        (0..WRITE).map(|_| next()).collect::<Vec<u8>>()
    };
    let fill = |name: &str, tag: u64, writes: std::ops::Range<u64>| {
        let vol = engine.open_volume(name).unwrap();
        for i in writes {
            vol.write(i * WRITE as u64, &data(tag, i)).unwrap();
        }
        assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 5000));
    };
    let check = |name: &str, tag: u64, writes: std::ops::Range<u64>| {
        let vol = engine.open_volume(name).unwrap();
        for i in writes {
            let read = vol.read(i * WRITE as u64, WRITE).unwrap();
            assert!(read == data(tag, i), "{name} write {i}");
        }
    };
    let bytes = WRITES * WRITE as u64;
    engine
        .create_volume("v", bytes, CompressionAlgo::Lz4)
        .unwrap();
    fill("v", 1, 0..WRITES);
    engine.create_snapshot("v", "s").unwrap();
    engine.clone_snapshot("v", "s", "c").unwrap();
    fill("v", 2, 0..WRITES);
    fill("c", 3, 0..WRITES / 2);

    for refused in [
        engine.delete_snapshot("v", "s").unwrap_err(),
        engine.delete_volume("v").unwrap_err(),
    ] {
        assert!(refused.to_string().contains("'c'"), "{refused}");
    }
    // Enough new data to land on anything that was given away too early.
    engine
        .create_volume("other", bytes, CompressionAlgo::Lz4)
        .unwrap();
    for tag in 10..14 {
        fill("other", tag, 0..WRITES);
    }
    check("v", 2, 0..WRITES);
    check("c", 3, 0..WRITES / 2);
    check("c", 1, WRITES / 2..WRITES);

    engine.delete_volume("c").unwrap();
    engine.restore_snapshot("v", "s").unwrap();
    check("v", 1, 0..WRITES);
    fill("v", 4, 0..WRITES / 2);
    engine.delete_snapshot("v", "s").unwrap();
    engine.delete_volume("other").unwrap();
    check("v", 4, 0..WRITES / 2);
    check("v", 1, WRITES / 2..WRITES);
    let deadline = Instant::now() + Duration::from_secs(30);
    let blocks = bytes / 4096;
    while free() + blocks < empty && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let taken = empty - free();
    assert!((blocks..blocks + WRITES).contains(&taken), "{taken} blocks taken by {blocks}");
    engine.delete_volume("v").unwrap();
    while free() < empty && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(free(), empty);
}

/// Opens the files of a running engine in the state a crash would leave them in.
fn crashed_copy(config: &OnyxConfig) -> (OnyxEngine, tempfile::TempDir) {
    let (copy, dir) = files_after_a_crash(config);
    (OnyxEngine::open(&copy).unwrap(), dir)
}

fn files_after_a_crash(config: &OnyxConfig) -> (OnyxConfig, tempfile::TempDir) {
    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let (from, to) = (entry.as_ref().unwrap().path(), to.join(entry.unwrap().file_name()));
            if from.is_dir() {
                copy_dir(&from, &to);
            } else {
                std::fs::copy(from, to).unwrap();
            }
        }
    }
    let dir = tempdir().unwrap();
    let mut copy = config.clone();
    copy.meta.path = Some(dir.path().join("meta"));
    copy_dir(config.meta.path.as_ref().unwrap(), &dir.path().join("meta"));
    copy.buffer.device = Some(dir.path().join("buffer"));
    std::fs::copy(config.buffer.device.as_ref().unwrap(), dir.path().join("buffer")).unwrap();
    copy.storage.data_device = Some(dir.path().join("data"));
    std::fs::copy(config.storage.data_device.as_ref().unwrap(), dir.path().join("data")).unwrap();
    (copy, dir)
}

fn fill_blocks(engine: &OnyxEngine, volume: &str, blocks: u64, content: u8) {
    let vol = engine.open_volume(volume).unwrap();
    for i in 0..blocks {
        vol.write(i * 4096, &[content; 4096]).unwrap();
    }
    assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 5000));
}

fn first_bytes(engine: &OnyxEngine, volume: &str, blocks: u64) -> Vec<u8> {
    let vol = engine.open_volume(volume).unwrap();
    (0..blocks).map(|i| vol.read(i * 4096, 4096).unwrap()[0]).collect()
}

/// Only a checkpoint releases log space, and with these settings nothing but a full log
/// asks for one.
#[test]
fn a_full_log_does_not_wait_for_the_checkpoint_interval() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.checkpoint_interval_ms = 600_000;
    config.meta.flush_dirty_pages_threshold = 0;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 64 * 4096, CompressionAlgo::None).unwrap();
    let vol = engine.open_volume("v").unwrap();
    let started = Instant::now();
    // 256 blocks of log, two for each of these: six times the log.
    let mut random = 1u32;
    let mut block = [0u8; 4096];
    for i in 0..12 * 64 {
        for byte in &mut block {
            random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = (random >> 24) as u8;
        }
        vol.write(i % 64 * 4096, &block).unwrap();
    }
    let took = started.elapsed();
    assert!(took < Duration::from_secs(60), "{took:?}");
    assert_eq!(vol.read(63 * 4096, 4096).unwrap(), block);
}

/// The write log still has what was written since the snapshot.
#[test]
fn a_crash_does_not_undo_a_restore() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.checkpoint_interval_ms = 600_000;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 64 * 4096, CompressionAlgo::None).unwrap();
    fill_blocks(&engine, "v", 8, 0xAA);
    engine.create_snapshot("v", "s").unwrap();
    for content in 0..20 {
        engine.open_volume("v").unwrap().write(0, &[content; 4096]).unwrap();
        assert!(engine.restore_snapshot("v", "no such snapshot").is_err());
        assert_eq!(first_bytes(&engine, "v", 1), [content], "the failed restore cost a write");
    }
    fill_blocks(&engine, "v", 12, 0xBB);
    engine.restore_snapshot("v", "s").unwrap();
    let restored = first_bytes(&engine, "v", 12);
    assert_eq!(restored, [[0xAA; 8].as_slice(), &[0; 4]].concat());

    // What has returned is durable.
    let (crashed, _dir) = crashed_copy(&config);
    assert_eq!(first_bytes(&crashed, "v", 12), restored);
    fill_blocks(&crashed, "v", 2, 0xCC);
    assert_eq!(first_bytes(&crashed, "v", 3), [0xCC, 0xCC, 0xAA]);
}

/// However far a restore has got when the engine is killed, the volume is as it was, with every
/// write that has returned, or as in the snapshot. Never in between, and no other volume minds.
#[test]
#[serial]
fn a_crash_during_a_restore_loses_nothing() {
    use onyx_storage::engine::{set_test_restore_hook, OnyxEngine, RestoreStep};
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    // What is written is in the log alone, however long ago it was flushed.
    config.meta.checkpoint_interval_ms = 600_000;
    let engine = OnyxEngine::open(&config).unwrap();
    for volume in ["restored", "other"] {
        engine.create_volume(volume, 64 * 4096, CompressionAlgo::None).unwrap();
        fill_blocks(&engine, volume, 8, 0xAA);
    }
    engine.create_snapshot("restored", "s").unwrap();
    for volume in ["restored", "other"] {
        fill_blocks(&engine, volume, 12, 0xBB);
    }
    let (sender, crashes) = std::sync::mpsc::channel();
    let hook = {
        let config = config.clone();
        move |engine: &OnyxEngine, step: RestoreStep| {
            sender.send((step, false, files_after_a_crash(&config))).unwrap();
            if step == RestoreStep::Purged {
                // Metadata gets there in parts, and any of them may be durable alone.
                let meta = engine.meta();
                let volume = VolumeId("restored".into());
                let then = meta.get_mapping(&volume, Lba(3)).unwrap().unwrap();
                [0, 1, 9].map(|lba| meta.delete_mapping(&volume, Lba(lba)).unwrap());
                meta.put_mapping(&volume, Lba(20), &then).unwrap();
                meta.sync_durable().unwrap();
                sender.send((step, true, files_after_a_crash(&config))).unwrap();
            }
        }
    };
    set_test_restore_hook(Some(("restored".into(), Box::new(hook))));
    engine.restore_snapshot("restored", "s").unwrap();
    set_test_restore_hook(None);

    let before = [[0xBB; 12].as_slice(), &[0; 9]].concat();
    let after = [[0xAA; 8].as_slice(), &[0; 13]].concat();
    assert_eq!(first_bytes(&engine, "restored", 21), after);
    let crashes: Vec<_> = crashes.iter().collect();
    let steps: Vec<_> = crashes.iter().map(|(step, half, _)| (*step, *half)).collect();
    use RestoreStep::*;
    let all = [(Checked, false), (Begun, false), (Purged, false), (Purged, true), (Restored, false)];
    assert_eq!(steps, all);
    for (step, half, (config, _dir)) in crashes {
        let expected = if step == Checked { &before } else { &after };
        let crashed = OnyxEngine::open(&config).unwrap();
        assert_eq!(&first_bytes(&crashed, "restored", 21), expected, "{step:?} {half}");
        assert_eq!(first_bytes(&crashed, "other", 21), before, "{step:?} {half}");
        // The next crash is no danger to what is written now.
        fill_blocks(&crashed, "restored", 2, 0xCC);
        let (again, _dir) = crashed_copy(&config);
        let expected = [&[0xCC; 2], &expected[2..]].concat();
        assert_eq!(first_bytes(&again, "restored", 21), expected, "{step:?} {half}");
        assert!(crashed.list_snapshots(Some("restored")).unwrap().len() == 1);
    }
}

/// A restore ends the volume's generation. A handle that still has it must not come out of
/// opening the volume meanwhile: its writes would be thrown away.
#[test]
fn a_volume_opened_during_a_restore_keeps_its_writes() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 64 * 4096, CompressionAlgo::None).unwrap();
    fill_blocks(&engine, "v", 8, 0xAA);
    engine.create_snapshot("v", "s").unwrap();
    let pool = engine.buffer_pool().unwrap();
    let (mut opened_first, mut refused) = (0, 0);
    for round in 0..300u32 {
        let content = round as u8 | 1;
        let start = std::sync::Barrier::new(2);
        let (opened, restored) = thread::scope(|scope| {
            let opened = scope.spawn(|| {
                start.wait();
                for _ in 0..round * 20 {
                    std::hint::spin_loop();
                }
                let volume = engine.open_volume("v")?;
                volume.write(0, &[content; 4096]).map(|()| volume)
            });
            start.wait();
            let restored = engine.restore_snapshot("v", "s");
            (opened.join().unwrap(), restored)
        });
        let Ok(volume) = opened else {
            restored.unwrap();
            refused += 1;
            continue;
        };
        opened_first += u32::from(restored.is_err());
        let deadline = Instant::now() + Duration::from_secs(10);
        while pool.pending_count() > 0 {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        let first = volume.read(0, 4096).unwrap()[0];
        assert_eq!(first, content, "round {round}, {restored:?}");
    }
    println!("opened before the restore: {opened_first}, refused during it: {refused}");
    // Nothing is left behind that keeps the volume closed.
    engine.restore_snapshot("v", "s").unwrap();
    assert_eq!(first_bytes(&engine, "v", 1), [0xAA]);
}

/// Nothing is written after the writes have left the log, neither data nor, without it, a
/// checkpoint of the log.
#[test]
fn a_crash_does_not_bring_back_discarded_blocks() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.checkpoint_interval_ms = 200;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 64 * 4096, CompressionAlgo::None).unwrap();
    engine.create_volume("other", 64 * 4096, CompressionAlgo::None).unwrap();
    fill_blocks(&engine, "v", 8, 0xAA);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !engine.buffer_pool().unwrap().physical_is_empty() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    engine.open_volume("v").unwrap().discard(0, 8 * 4096).unwrap();
    // Makes metadb's checkpoint with the discard, and cannot go into the log's.
    engine.create_snapshot("other", "s").unwrap();
    thread::sleep(Duration::from_secs(1));
    let (crashed, _dir) = crashed_copy(&config);
    assert_eq!(first_bytes(&crashed, "v", 8), [0; 8]);
}

/// Deleting a volume with writes in the log makes room there. What metadb has not made
/// durable yet must stay, also if it belongs to other volumes.
#[test]
fn a_crash_after_a_deletion_has_begun_costs_no_other_volume_a_write() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.checkpoint_interval_ms = 600_000;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("kept", 64 * 4096, CompressionAlgo::None).unwrap();
    engine.create_volume("deleted", 64 * 4096, CompressionAlgo::None).unwrap();
    fill_blocks(&engine, "kept", 8, 0x11);
    let pool = engine.buffer_pool().unwrap();
    let deleted = engine.open_volume("deleted").unwrap();
    let purged = (0..200).any(|i| {
        deleted.write(i % 64 * 4096, &[0x22; 4096]).unwrap();
        pool.purge_volume("deleted").unwrap() > 0
    });
    assert!(purged, "every write was flushed before the purge");
    engine.open_volume("kept").unwrap().write(20 * 4096, &[0x33; 4096]).unwrap();
    let (crashed, _dir) = crashed_copy(&config);
    assert_eq!(first_bytes(&crashed, "kept", 8), [0x11; 8]);
    assert_eq!(first_bytes(&crashed, "kept", 21)[20], 0x33);
}

/// A write that has returned is in every snapshot taken afterwards, also if it is
/// still in the write buffer.
#[test]
fn a_snapshot_has_every_write_that_returned() {
    let (mut config, _md, buffer, data) = make_config();
    // Enough at once for the flusher to be behind, and all of it fits the buffer.
    const WRITE: usize = 1 << 20;
    const WRITES: u64 = 8;
    buffer.as_file().set_len(64 << 20).unwrap();
    data.as_file().set_len(256 << 20).unwrap();
    config.buffer.capacity_mb = 64;
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("v", WRITES * WRITE as u64, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("v").unwrap();
    let write = |i: u64, round: u8| vol.write(i * WRITE as u64, &vec![round; WRITE]).unwrap();
    for round in 1..=3u8 {
        std::thread::scope(|s| {
            for i in 0..WRITES {
                s.spawn(move || write(i, round));
            }
        });
        let name = format!("s{round}");
        engine.create_snapshot("v", &name).unwrap();
        engine.clone_snapshot("v", &name, &name).unwrap();
        let clone = engine.open_volume(&name).unwrap();
        for i in 0..WRITES {
            let read = clone.read(i * WRITE as u64, WRITE).unwrap();
            let stale = read.iter().filter(|&&byte| byte != round).count();
            assert_eq!(stale, 0, "round {round} write {i}");
        }
    }
}

/// Write one block the way the block device does.
fn device_write(engine: &OnyxEngine, vol: &str, lba: u64, byte: u8) {
    let volumes = engine.list_volumes().unwrap();
    let created_at = volumes.iter().find(|v| v.id.0 == vol).unwrap().created_at;
    let zones = engine.zone_manager().unwrap();
    zones.submit_write(vol, Lba(lba), 1, &[byte; 4096], created_at).unwrap();
}

/// The first byte of each of `lbas`.
fn blocks(engine: &OnyxEngine, vol: &str, lbas: &[u64]) -> Vec<u8> {
    let vol = engine.open_volume(vol).unwrap();
    lbas.iter().map(|lba| vol.read(lba * 4096, 4096).unwrap()[0]).collect()
}

/// The flusher has a write in hand when its block is discarded. It must not bring it back.
#[test]
#[serial]
fn a_discard_takes_back_what_the_flusher_has_in_hand() {
    use onyx_storage::buffer::flush::*;
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("hand", 64 * 4096, CompressionAlgo::Lz4).unwrap();
    [0, 20].iter().for_each(|&lba| device_write(&engine, "hand", lba, 1));
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));

    // Not flushed at all yet.
    let stage = FlushFailStage::BeforeIoWrite;
    install_test_failpoint("hand", Lba(20), stage, None);
    device_write(&engine, "hand", 20, 2);
    thread::sleep(Duration::from_millis(100));
    engine.zone_manager().unwrap().submit_discard("hand", Lba(20), 1).unwrap();
    clear_test_failpoint("hand", Lba(20), stage);
    assert_eq!(blocks(&engine, "hand", &[0, 20]), [1, 0]);
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    assert_eq!(blocks(&engine, "hand", &[0, 20]), [1, 0]);

    // The flusher has seen that it is the latest, and is about to commit it.
    let paused = install_test_packed_pause_hook("hand");
    device_write(&engine, "hand", 0, 2);
    assert!(wait_for_test_packed_pause_hit(&paused, Duration::from_secs(10)));
    thread::scope(|scope| {
        let zones = engine.zone_manager().unwrap();
        let discard = scope.spawn(|| zones.submit_discard("hand", Lba(0), 1).unwrap());
        thread::sleep(Duration::from_millis(200));
        assert!(!discard.is_finished(), "the commit is still under way");
        release_test_packed_pause_hook(&paused);
    });
    clear_test_packed_pause_hook();
    assert_eq!(blocks(&engine, "hand", &[0]), [0]);
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    assert_eq!(blocks(&engine, "hand", &[0, 20]), [0, 0]);
}

/// Writes and discards in quick succession, of contents that repeat, with snapshots now and
/// then. A block reads as its last write or discard at any time. Some writes are of a part of
/// a block that is not looked at.
#[test]
fn what_was_discarded_stays_away() {
    const THREADS: u64 = 6;
    const BLOCKS: u64 = 40;
    let (mut config, _md, _bf, _df) = make_config_with_buffer_shards(2);
    config.dedup.rescan_interval_ms = 5;
    config.dedup.cold_tail_max_per_cycle = 4096;
    config.storage.read_pool_workers = 2;
    config.gc.scan_interval_ms = 20;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", THREADS * BLOCKS * 4096, CompressionAlgo::Lz4).unwrap();
    let created_at = engine.list_volumes().unwrap()[0].created_at;
    let snapshots = std::sync::atomic::AtomicBool::new(false);
    let until = Instant::now() + Duration::from_secs(6);
    let models: Vec<Vec<u8>> = thread::scope(|scope| {
        let (engine, snapshots) = (&engine, &snapshots);
        let writers: Vec<_> = (0..THREADS)
            .map(|nr| {
                scope.spawn(move || {
                    let zones = engine.zone_manager().unwrap();
                    let vol = engine.open_volume("v").unwrap();
                    let mut random = 0x9E37_79B9 * (nr + 1);
                    let mut next = |below: u64| {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        random % below
                    };
                    let mut model = vec![0u8; BLOCKS as usize];
                    // Discards that had to wait for a snapshot: old data may still be there.
                    let mut vague = vec![false; BLOCKS as usize];
                    while Instant::now() < until {
                        let from = next(BLOCKS);
                        let lbas = (1 + next(8)).min(BLOCKS - from);
                        let at = Lba(nr * BLOCKS + from);
                        let range = from as usize..(from + lbas) as usize;
                        if next(3) == 0 {
                            let before = snapshots.load(Ordering::SeqCst);
                            zones.submit_discard("v", at, lbas).unwrap();
                            let waits = before || snapshots.load(Ordering::SeqCst);
                            model[range.clone()].fill(0);
                            vague[range.clone()].fill(waits);
                        } else if next(3) == 0 {
                            // What it leaves alone is what the block had, or nothing.
                            let part = at.0 * 4096 + 2048;
                            zones.submit_write_partial("v", part, &[9; 512], created_at).unwrap();
                            vague[range.start] = false;
                        } else {
                            let byte = 1 + next(5) as u8;
                            let data = vec![byte; lbas as usize * 4096];
                            zones.submit_write("v", at, lbas as u32, &data, created_at).unwrap();
                            model[range.clone()].fill(byte);
                            vague[range.clone()].fill(false);
                        }
                        let from = next(BLOCKS);
                        let seen = vol.read((nr * BLOCKS + from) * 4096, 4096).unwrap()[0];
                        let from = from as usize;
                        assert!(seen == model[from] || vague[from], "{nr}/{from}: {seen}, not {}", model[from]);
                        if next(50) == 0 {
                            thread::sleep(Duration::from_millis(next(20)));
                        }
                    }
                    model
                })
            })
            .collect();
        for nr in 0.. {
            thread::sleep(Duration::from_millis(500));
            if Instant::now() >= until {
                break;
            }
            snapshots.store(true, Ordering::SeqCst);
            engine.create_snapshot("v", &format!("s{nr}")).unwrap();
            snapshots.store(false, Ordering::SeqCst);
        }
        writers.into_iter().map(|writer| writer.join().unwrap()).collect()
    });
    let expected = models.concat();
    let all: Vec<u64> = (0..THREADS * BLOCKS).collect();
    assert_eq!(blocks(&engine, "v", &all), expected);
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    assert_eq!(blocks(&engine, "v", &all), expected);
    thread::sleep(Duration::from_millis(200));
    assert_eq!(blocks(&engine, "v", &all), expected);
}

/// A snapshot waits for the write buffer, and writes go on meanwhile. None of those may be
/// in it: the flusher does not keep their order, so some would be without earlier ones.
#[test]
fn a_snapshot_has_nothing_from_after_it_began() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("held", 64 * 4096, CompressionAlgo::None).unwrap();
    let at = [0, 20, 40, 44, 45];
    at.iter().for_each(|&lba| device_write(&engine, "held", lba, 1));
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));

    let stage = FlushFailStage::BeforeIoWrite;
    install_test_failpoint("held", Lba(0), stage, None);
    install_test_failpoint("held", Lba(20), stage, None);
    device_write(&engine, "held", 0, 2);
    let (crashed, _dir) = thread::scope(|scope| {
        let snapshot = scope.spawn(|| engine.create_snapshot("held", "s").unwrap());
        thread::sleep(Duration::from_millis(300));
        device_write(&engine, "held", 20, 2);
        device_write(&engine, "held", 40, 2);
        device_write(&engine, "held", 0, 3);
        assert_eq!(blocks(&engine, "held", &at), [3, 2, 2, 1, 1]);
        engine.open_volume("held").unwrap().discard(40 * 4096, 8 * 4096).unwrap();
        device_write(&engine, "held", 45, 3);
        // Time to flush the last ones, if nothing keeps them.
        thread::sleep(Duration::from_secs(1));
        assert!(!snapshot.is_finished(), "a write from before is not flushed yet");
        let crashed = files_after_a_crash(&config);
        clear_test_failpoint("held", Lba(0), stage);
        snapshot.join().unwrap();
        crashed
    });
    clear_test_failpoint("held", Lba(20), stage);
    engine.clone_snapshot("held", "s", "clone").unwrap();
    assert_eq!(blocks(&engine, "clone", &at), [2, 1, 1, 1, 1]);
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    assert_eq!(blocks(&engine, "held", &[0, 20, 44, 45]), [3, 2, 0, 3]);

    let crashed = OnyxEngine::open(&crashed).unwrap();
    assert_eq!(blocks(&crashed, "held", &at), [3, 2, 2, 1, 3]);
    assert!(crashed.list_snapshots(Some("held")).unwrap().is_empty());
}

/// Nothing of the volume may stay in the write buffer, also not what only the snapshot needed.
#[test]
fn a_volume_can_be_deleted_while_a_snapshot_of_it_waits() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("gone", 64 * 4096, CompressionAlgo::None).unwrap();
    install_test_failpoint("gone", Lba(0), FlushFailStage::BeforeIoWrite, None);
    device_write(&engine, "gone", 0, 1);
    thread::scope(|scope| {
        let snapshot = scope.spawn(|| engine.create_snapshot("gone", "s"));
        thread::sleep(Duration::from_millis(300));
        device_write(&engine, "gone", 0, 2);
        device_write(&engine, "gone", 20, 2);
        engine.delete_volume("gone").unwrap();
        assert!(snapshot.join().unwrap().is_err());
    });
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    clear_test_failpoint("gone", Lba(0), FlushFailStage::BeforeIoWrite);
    engine.create_volume("gone", 64 * 4096, CompressionAlgo::None).unwrap();
    assert_eq!(blocks(&engine, "gone", &[0, 20]), [0, 0]);
}

/// What came in for the old contents, like a discard that had to wait for the snapshot, must
/// not get into the restored ones.
#[test]
fn a_restore_waits_for_a_snapshot_of_the_volume() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 64 * 4096, CompressionAlgo::None).unwrap();
    [0, 20].iter().for_each(|&lba| device_write(&engine, "v", lba, 1));
    engine.create_snapshot("v", "old").unwrap();
    install_test_failpoint("v", Lba(0), FlushFailStage::BeforeIoWrite, None);
    device_write(&engine, "v", 0, 2);
    thread::scope(|scope| {
        let refused = std::time::Instant::now();
        assert!(engine.create_snapshot("v", "old").is_err(), "the name is taken");
        assert!(engine.create_snapshot("no such volume", "s").is_err());
        assert!(refused.elapsed() < Duration::from_secs(1), "known before the wait");

        let snapshot = scope.spawn(|| engine.create_snapshot("v", "new").unwrap());
        thread::sleep(Duration::from_millis(200));
        let zones = engine.zone_manager().unwrap();
        zones.submit_discard("v", Lba(20), 1).unwrap();
        let restore = scope.spawn(|| engine.restore_snapshot("v", "old").unwrap());
        thread::sleep(Duration::from_millis(300));
        assert!(!snapshot.is_finished() && !restore.is_finished());
        clear_test_failpoint("v", Lba(0), FlushFailStage::BeforeIoWrite);
        snapshot.join().unwrap();
        restore.join().unwrap();
    });
    assert_eq!(blocks(&engine, "v", &[0, 20]), [1, 1]);
    engine.clone_snapshot("v", "new", "clone").unwrap();
    assert_eq!(blocks(&engine, "clone", &[0, 20]), [2, 1]);
}

/// Writers of any kind may wait for log space that is there only after the snapshot. None of
/// them may keep it from being made.
#[test]
fn a_snapshot_is_made_although_the_log_is_full_of_later_writes() {
    let (mut config, _md, _bf, _df) = make_config_with_buffer_shards(2);
    config.engine.zone_size_blocks = 4;
    config.dedup.enabled = false;
    config.buffer.pace_log_space = false;
    config.buffer.compress_log = false;
    let engine = Arc::new(OnyxEngine::open(&config).unwrap());
    engine.create_volume("full", 512 * 4096, CompressionAlgo::None).unwrap();
    device_write(&engine, "full", 0, 1);
    assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    install_test_failpoint("full", Lba(0), FlushFailStage::BeforeIoWrite, None);
    device_write(&engine, "full", 0, 2);

    // Not scoped threads: with a deadlock they would keep the test from failing.
    let (done, snapshot) = std::sync::mpsc::channel();
    let maker = engine.clone();
    thread::spawn(move || done.send(maker.create_snapshot("full", "s").map(|_| ())));
    thread::sleep(Duration::from_millis(200));
    let writers: Vec<_> = (0..4u64)
        .map(|nr| {
            let engine = engine.clone();
            thread::spawn(move || {
                let vol = engine.open_volume("full").unwrap();
                // All in the other shard, twice what fits, and never whole blocks.
                (0..32).for_each(|i| vol.write((8 * i + 4 + nr) * 4096 + 512, &[3; 1024]).unwrap());
            })
        })
        .collect();
    thread::sleep(Duration::from_secs(1));
    assert!(writers.iter().all(|writer| !writer.is_finished()), "the log never got full");
    assert!(snapshot.try_recv().is_err());
    clear_test_failpoint("full", Lba(0), FlushFailStage::BeforeIoWrite);
    let made = snapshot.recv_timeout(Duration::from_secs(20));
    made.expect("the snapshot waits for a writer that waits for it").unwrap();
    writers.into_iter().for_each(|writer| writer.join().unwrap());
    engine.clone_snapshot("full", "s", "clone").unwrap();
    assert_eq!(blocks(&engine, "clone", &[0, 4]), [2, 0]);
}

/// One writer goes over the blocks again and again. In a snapshot no block may be newer than
/// the one written before it.
#[test]
fn snapshots_of_a_busy_volume_show_one_moment_each() {
    const BLOCKS: u64 = 48;
    const SNAPSHOTS: usize = 12;
    let (mut config, _md, buffer, data) = make_config();
    buffer.as_file().set_len(64 << 20).unwrap();
    data.as_file().set_len(256 << 20).unwrap();
    config.buffer.capacity_mb = 64;
    config.buffer.shards = 4;
    config.engine.zone_size_blocks = 4;
    config.dedup.enabled = false;
    // Or the data device gets full, and the flusher waits for that.
    config.gc.reclaim_grace_secs = 0;
    config.gc.scan_interval_ms = 50;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("busy", BLOCKS * 4096, CompressionAlgo::None).unwrap();
    engine.create_volume("other", 64 << 20, CompressionAlgo::None).unwrap();
    let all: Vec<u64> = (0..BLOCKS).collect();
    all.iter().for_each(|&lba| device_write(&engine, "busy", lba, 1));
    let done = std::sync::atomic::AtomicBool::new(false);
    let running = || !done.load(std::sync::atomic::Ordering::Relaxed);
    let last = thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut round = 1u8;
            while running() && round < 250 {
                round += 1;
                all.iter().for_each(|&lba| device_write(&engine, "busy", lba, round));
            }
            round
        });
        // Puts the flusher behind.
        scope.spawn(|| {
            let other = engine.open_volume("other").unwrap();
            for i in (0..64).cycle().take_while(|_| running()) {
                other.write(i << 20, &vec![i as u8; 1 << 20]).unwrap();
            }
        });
        for i in 0..SNAPSHOTS {
            engine.create_snapshot("busy", &format!("s{i}")).unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap()
    });
    assert!(last > 2, "the writer never got through while snapshots were made");
    for i in 0..SNAPSHOTS {
        let clone = format!("c{i}");
        engine.clone_snapshot("busy", &format!("s{i}"), &clone).unwrap();
        let seen = blocks(&engine, &clone, &all);
        let ordered = seen.windows(2).all(|pair| pair[0] >= pair[1]);
        assert!(ordered && seen[0] - seen[seen.len() - 1] <= 1, "snapshot {i}: {seen:?}");
    }
    assert_eq!(blocks(&engine, "busy", &all), vec![last; BLOCKS as usize]);
}

/// Deleting takes as long as the volume is large: it must serve meanwhile, and a
/// shutdown must not wait for the end.
#[test]
fn a_volume_works_while_its_snapshot_is_deleted_and_a_shutdown_interrupts_that() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.rc_authoritative_reclaim = true;
    config.gc.reclaim_grace_secs = 0;
    config.gc.scan_interval_ms = 50;
    let engine = Arc::new(OnyxEngine::open(&config).unwrap());
    let empty = engine.allocator().unwrap().free_block_count();
    // Far enough apart for each to take a step of the deletion.
    const STRIDE: u64 = 1 << 30;
    const WRITES: u64 = 400;
    engine
        .create_volume("v", WRITES * STRIDE, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("v").unwrap();
    let fill = |tag: u8| {
        for i in 0..WRITES {
            vol.write(i * STRIDE, &[tag; 4096]).unwrap();
        }
        assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 20_000));
    };
    fill(1);
    engine.create_snapshot("v", "s").unwrap();
    fill(2);

    let deleting = std::thread::spawn({
        let engine = engine.clone();
        move || engine.delete_snapshot("v", "s")
    });
    while !engine.list_snapshots(Some("v")).unwrap().is_empty() {
        std::thread::sleep(Duration::from_millis(1));
    }
    vol.write(0, &[3; 4096]).unwrap();
    assert_eq!(vol.read(STRIDE, 4096).unwrap(), [2; 4096]);
    assert!(!deleting.is_finished(), "over before the volume was used");
    engine.shutdown().unwrap();
    let stopped = deleting.join().unwrap().unwrap_err().to_string();
    assert!(stopped.contains("next start"), "{stopped}");
    drop(vol);
    drop(engine);

    let engine = OnyxEngine::open(&config).unwrap();
    let free = || engine.allocator().unwrap().free_block_count();
    let deadline = Instant::now() + Duration::from_secs(30);
    while free() + WRITES < empty && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(free() + WRITES, empty);
    let vol = engine.open_volume("v").unwrap();
    assert_eq!(vol.read(0, 4096).unwrap(), [3; 4096]);
    assert_eq!(vol.read(STRIDE, 4096).unwrap(), [2; 4096]);
}

/// The user does not see a clone any more that is being deleted, so it must not get in the
/// way of deleting what it comes from, also after a restart.
#[test]
fn deleting_waits_for_clones_that_are_being_deleted() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = false;
    config.meta.rc_authoritative_reclaim = true;
    const STRIDE: u64 = 1 << 30;
    const WRITES: u64 = 100;
    let mut engine = Arc::new(OnyxEngine::open(&config).unwrap());
    engine.create_volume("v", WRITES * STRIDE, CompressionAlgo::None).unwrap();
    for (snapshot, clone) in [("s1", "c1"), ("s2", "c2"), ("s3", "c3")] {
        engine.create_snapshot("v", snapshot).unwrap();
        engine.clone_snapshot("v", snapshot, clone).unwrap();
        let vol = engine.open_volume(clone).unwrap();
        for i in 0..WRITES {
            vol.write(i * STRIDE, &[1; 4096]).unwrap();
        }
    }
    assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 20_000));
    let begin = |engine: &Arc<OnyxEngine>, clone: &'static str| {
        let deleting = std::thread::spawn({
            let engine = engine.clone();
            move || engine.delete_volume(clone)
        });
        while engine.list_volumes().unwrap().iter().any(|v| v.id.0 == clone) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!deleting.is_finished(), "over before the snapshot's turn");
        deleting
    };

    let deleting = begin(&engine, "c1");
    engine.delete_snapshot("v", "s1").unwrap();
    deleting.join().unwrap().unwrap();

    let deleting = begin(&engine, "c2");
    engine.shutdown().unwrap();
    assert!(deleting.join().unwrap().is_err());
    drop(engine);
    engine = Arc::new(OnyxEngine::open(&config).unwrap());
    engine.delete_snapshot("v", "s2").unwrap();

    // One that stays is another matter.
    let why = engine.delete_snapshot("v", "s3").unwrap_err().to_string();
    assert!(why.contains("'c3'"), "{why}");
    let deleting = begin(&engine, "c3");
    engine.delete_volume("v").unwrap();
    deleting.join().unwrap().unwrap();
    assert!(engine.list_volumes().unwrap().is_empty());
}

/// It would replace the generation of a volume that is in use, and what is written with the
/// old one is dropped.
#[test]
fn a_volume_is_not_created_twice() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 256 * 4096, CompressionAlgo::None).unwrap();
    let vol = engine.open_volume("v").unwrap();
    let again = engine.create_volume("v", 128 * 4096, CompressionAlgo::None);
    assert!(again.unwrap_err().to_string().contains("already exists"));
    vol.write(200 * 4096, &[7; 4096]).unwrap();
    assert!(wait_for_flush(&engine.buffer_pool().unwrap(), 20_000));
    assert_eq!(vol.read(200 * 4096, 4096).unwrap(), [7; 4096]);
    drop(vol);

    engine.delete_volume("v").unwrap();
    engine.create_volume("v", 128 * 4096, CompressionAlgo::None).unwrap();
}

#[test]
fn full_engine_create_and_open_volume() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-test", 256 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-test").unwrap();
    assert_eq!(vol.name(), "vol-test");
    assert_eq!(vol.size_bytes(), 256 * 4096);
}

#[test]
fn cross_zone_overwrite_must_not_return_stale_buffer_data() {
    let (config, _md, _bf, _df) = make_config_with_buffer_shards(2);
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-cross-zone-stale", 512 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-cross-zone-stale").unwrap();

    let old = vec![0x11; 4096];
    let new_prev = vec![0x22; 4096];
    let new_target = vec![0x33; 4096];

    // Old single-block write at LBA 128 lands on shard for zone 1.
    vol.write(128 * 4096, &old).unwrap();

    // Newer two-block write starts at LBA 127 and crosses the zone boundary.
    // Correct behavior requires splitting so LBA 128 is routed with its own zone.
    let mut cross = Vec::with_capacity(8192);
    cross.extend_from_slice(&new_prev);
    cross.extend_from_slice(&new_target);
    vol.write(127 * 4096, &cross).unwrap();

    // Immediate read should see the newest value for LBA 128.
    let actual = vol.read(128 * 4096, 4096).unwrap();
    assert_eq!(
        actual, new_target,
        "LBA 128 must return the latest overwrite, not the stale older shard copy"
    );
}

/// A crash right after a metadb checkpoint, before the page of the log that says that its
/// space is free. Everything in the log is done then, and the number of shards may change.
#[test]
fn the_shard_count_can_change_when_all_of_the_log_was_applied_before_a_crash() {
    let (mut config, _md, buf, _df) = make_config_with_buffer_shards(2);
    config.meta.checkpoint_interval_ms = 600_000;
    config.dedup.enabled = false;
    let block = |lba: u64| vec![lba as u8 + 1; 4096];
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 512 * 4096, CompressionAlgo::None).unwrap();
    let vol = engine.open_volume("v").unwrap();
    for lba in 0..20 {
        vol.write(lba * 16 * 4096, &block(lba)).unwrap();
    }
    assert!(wait_for_buffer_drain(&engine, 5000));
    let log = std::fs::read(buf.path()).unwrap();
    drop(vol);
    engine.shutdown().unwrap();
    drop(engine);
    std::fs::write(buf.path(), log).unwrap();

    for shards in [4, 2] {
        config.buffer.shards = shards;
        let engine = OnyxEngine::open(&config).unwrap();
        let vol = engine.open_volume("v").unwrap();
        for lba in 0..20 {
            assert_eq!(vol.read(lba * 16 * 4096, 4096).unwrap(), block(lba));
        }
        drop(vol);
        engine.shutdown().unwrap();
    }
}

#[test]
fn all_zero_write_flushes_as_zero_mapping() {
    let (mut config, _md, _bf, _df) = make_config();
    config.dedup.enabled = true;
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-zero", 16 * 4096, CompressionAlgo::Lz4)
        .unwrap();
    let vol = engine.open_volume("vol-zero").unwrap();

    vol.write(0, &[0x5A; 4096]).unwrap();
    assert!(wait_for_buffer_drain(&engine, 3000));
    assert_eq!(vol.read(0, 4096).unwrap(), vec![0x5A; 4096]);

    vol.write(0, &[0; 4096]).unwrap();
    assert!(wait_for_buffer_drain(&engine, 3000));

    let mapping = engine
        .meta()
        .get_mapping(&VolumeId("vol-zero".to_string()), Lba(0))
        .unwrap()
        .unwrap();
    assert!(mapping.is_zero());
    assert_eq!(
        engine
            .meta()
            .get_refcount(onyx_storage::types::Pba(0))
            .unwrap(),
        0
    );
    assert_eq!(vol.read(0, 4096).unwrap(), vec![0; 4096]);
}

#[test]
fn open_nonexistent_volume_fails() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    assert!(engine.open_volume("no-such-vol").is_err());
}

#[test]
fn recreate_same_name_gets_new_generation() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    let vol_id = VolumeId("vol-gen-id".to_string());

    engine
        .create_volume("vol-gen-id", 16 * 4096, CompressionAlgo::None)
        .unwrap();
    let gen1 = engine
        .meta()
        .get_volume(&vol_id)
        .unwrap()
        .unwrap()
        .created_at;

    engine.delete_volume("vol-gen-id").unwrap();
    engine
        .create_volume("vol-gen-id", 16 * 4096, CompressionAlgo::None)
        .unwrap();
    let gen2 = engine
        .meta()
        .get_volume(&vol_id)
        .unwrap()
        .unwrap()
        .created_at;

    assert_ne!(gen1, gen2, "recreated volume must get a fresh generation");
    assert!(gen2 > gen1, "generation should increase monotonically");
}

#[test]
fn engine_metrics_snapshot_tracks_reads_writes_and_dedup() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-metrics", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-metrics").unwrap();
    let payload = vec![0x5A; 4096];

    vol.write(0, &payload).unwrap();
    assert_eq!(vol.read(0, 4096).unwrap(), payload);
    assert!(wait_for_buffer_drain(&engine, 5000), "first flush timeout");
    assert_eq!(vol.read(0, 4096).unwrap(), payload);

    vol.write(4096, &payload).unwrap();
    assert!(wait_for_buffer_drain(&engine, 5000), "second flush timeout");

    let snapshot = engine.metrics_snapshot();
    assert_eq!(snapshot.volume_create_ops, 1);
    assert_eq!(snapshot.volume_open_ops, 1);
    assert_eq!(snapshot.volume_write_ops, 2);
    assert_eq!(snapshot.volume_read_ops, 2);
    assert!(snapshot.volume_write_bytes >= 8192);
    assert!(snapshot.volume_read_bytes >= 8192);
    assert!(snapshot.buffer_appends >= 2);
    assert!(snapshot.buffer_write_ops >= 2);
    assert!(snapshot.buffer_write_bytes >= 8192);
    assert!(
        snapshot.read_buffer_hits + snapshot.read_lv3_hits >= 2,
        "expected the two reads to be served by buffer and/or LV3"
    );
    assert!(snapshot.buffer_read_ops >= 1);
    assert!(snapshot.buffer_read_bytes >= 4096);
    assert!(snapshot.read_lv3_hits >= 1);
    assert!(snapshot.lv3_read_ops >= 1);
    assert!(snapshot.lv3_read_compressed_bytes >= 4096);
    assert!(snapshot.lv3_write_ops >= 1);
    assert!(snapshot.lv3_write_compressed_bytes >= 4096);
    assert!(snapshot.lv3_read_decompressed_bytes >= 4096);
    if cfg!(feature = "diagnostic-metrics") {
        assert!(snapshot.volume_read_total_ns > 0);
        assert!(snapshot.volume_write_total_ns > 0);
    } else {
        assert_eq!(snapshot.volume_read_total_ns, 0);
        assert_eq!(snapshot.volume_write_total_ns, 0);
    }
    assert!(snapshot.flush_units_written >= 1 || snapshot.flush_packed_slots_written >= 1);
    assert!(
        snapshot.dedup_hits >= 1,
        "expected second identical block to dedup"
    );
}

#[test]
fn buffer_write_window_collapses_overwrites_before_lv3() {
    let (mut config, _md, _bf, _df) = make_config();
    // Eight durable writes plus the sleep below must fit in one window even on
    // a loaded machine; 300 ms did not.
    config.flush.buffer_write_window_ms = 3_000;
    config.flush.buffer_write_window_pressure_pct = 95;
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-window", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-window").unwrap();

    for generation in 1..=8u8 {
        vol.write(0, &vec![generation; 4096]).unwrap();
    }

    thread::sleep(Duration::from_millis(100));
    assert_eq!(vol.read(0, 4096).unwrap(), vec![8; 4096]);
    assert_eq!(
        engine.metrics_snapshot().lv3_write_ops,
        0,
        "the live write window must not materialise intermediate versions"
    );
    assert_eq!(
        engine.buffer_pool().unwrap().pending_count(),
        1,
        "durable supersession should retain only the newest logical version"
    );

    assert!(
        wait_for_buffer_drain(&engine, 20_000),
        "windowed flush timeout"
    );
    let snapshot = engine.metrics_snapshot();
    assert_eq!(
        snapshot.lv3_write_ops, 1,
        "eight overwrites in one window should become one LV3 write"
    );
    assert_eq!(vol.read(0, 4096).unwrap(), vec![8; 4096]);
}

#[test]
fn engine_status_report_includes_metrics_sections() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-status", 16 * 4096, CompressionAlgo::None)
        .unwrap();

    let report = engine.status_report().unwrap();

    assert!(report.contains("mode: active"));
    assert!(report.contains("volumes: 1"));
    assert!(report.contains("buffer_pending_entries:"));
    assert!(report.contains("metadb_block_cache_bytes:"));
    assert!(report.contains("metadb_meta_bytes:"));
    assert!(report.contains("metadb_state:"));
    assert!(report.contains("metadb_cache:"));
    assert!(report.contains("metadb_commit:"));
    assert!(report.contains("metadb_wal:"));
    assert!(report.contains("metadb_range_delete:"));
    assert!(report.contains("metadb_cleanup:"));
    assert!(report.contains("volume_ops:"));
    assert!(report.contains("read_path:"));
    assert!(report.contains("lv3_io:"));
    assert!(report.contains("flush:"));
    assert!(report.contains("dedup:"));
    assert!(report.contains("gc:"));
}

// --- Volume IO ---

#[test]
fn volume_aligned_write_read() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-io", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-io").unwrap();

    // Write 2 blocks at offset 0
    let data = vec![0xAA; 8192];
    vol.write(0, &data).unwrap();

    // Read back
    let result = vol.read(0, 8192).unwrap();
    assert_eq!(result, data);
}

#[test]
fn volume_deferred_aligned_write_waits_for_durability() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-deferred", 256 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-deferred").unwrap();
    let before = engine.metrics_snapshot();
    let data = vec![0x5A; 8192];

    let ticket = vol.write_aligned_deferred(0, &data).unwrap();
    ticket.wait().unwrap();

    let finish_data = vec![0xA5; 4096];
    let finish_ticket = vol.write_aligned_deferred(8192, &finish_data).unwrap();
    let (wake_tx, wake_rx) = crossbeam_channel::bounded(1);
    if !finish_ticket.arm_wakeup(&wake_tx).unwrap() {
        wake_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
    }
    assert!(finish_ticket.poll_durability().unwrap());
    finish_ticket.finish().unwrap();

    // One logical write crossing the configured LBA-128 zone boundary must
    // wait both underlying shard tickets but count once at the volume layer.
    let split_data = vec![0xC3; 8192];
    vol.write_aligned_deferred(127 * 4096, &split_data)
        .unwrap()
        .wait()
        .unwrap();

    let delta = engine.metrics_snapshot().saturating_sub(&before);
    assert_eq!(delta.volume_write_ops, 3);
    assert_eq!(
        delta.volume_write_bytes,
        (data.len() + finish_data.len() + split_data.len()) as u64
    );
    if cfg!(feature = "diagnostic-metrics") {
        assert!(delta.volume_write_total_ns > 0);
        assert!(delta.zone_submit_write_ns > 0);
    } else {
        assert_eq!(delta.volume_write_total_ns, 0);
        assert_eq!(delta.zone_submit_write_ns, 0);
    }
    assert_eq!(delta.zone_write_dispatches, 4);
    assert_eq!(delta.zone_write_split_ops, 1);
    let durable_wait_samples = delta
        .buffer_append_wait_durable_fine_latency_buckets
        .iter()
        .sum::<u64>();
    if cfg!(feature = "diagnostic-metrics") {
        assert_eq!(durable_wait_samples, 4);
    } else {
        assert_eq!(durable_wait_samples, 0);
    }
    let (_, per_volume) = engine
        .volume_metrics_snapshot()
        .into_iter()
        .find(|(name, _)| name == "vol-deferred")
        .unwrap();
    assert_eq!(per_volume.write_ops, 3);
    assert_eq!(
        per_volume.write_bytes,
        (data.len() + finish_data.len() + split_data.len()) as u64
    );
    assert_eq!(vol.read(0, data.len()).unwrap(), data);
    assert_eq!(vol.read(8192, finish_data.len()).unwrap(), finish_data);
    assert_eq!(vol.read(127 * 4096, split_data.len()).unwrap(), split_data);
    assert!(vol.write_aligned_deferred(1, &[0u8; 4096]).is_err());
    assert!(vol.write_aligned_deferred(0, &[0u8; 4095]).is_err());

    let appends_before_delete = engine.metrics_snapshot().buffer_appends;
    engine.delete_volume("vol-deferred").unwrap();
    assert!(matches!(
        vol.write_aligned_deferred(0, &[0u8; 4096]),
        Err(OnyxError::VolumeDeleted(_))
    ));
    assert_eq!(
        engine.metrics_snapshot().buffer_appends,
        appends_before_delete
    );
}

#[test]
fn volume_sparse_read_zeros() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-sparse", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-sparse").unwrap();

    // Read without writing — should be zeros
    let result = vol.read(0, 4096).unwrap();
    assert_eq!(result, vec![0u8; 4096]);
}

#[test]
fn volume_unaligned_write_read() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-unalign", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-unalign").unwrap();

    // Write 100 bytes at offset 100 (non-aligned)
    let data = vec![0xBB; 100];
    vol.write(100, &data).unwrap();

    // Read back at same offset
    let result = vol.read(100, 100).unwrap();
    assert_eq!(result, data);

    // Surrounding bytes should be zero
    let before = vol.read(0, 100).unwrap();
    assert_eq!(before, vec![0u8; 100]);
    let after = vol.read(200, 100).unwrap();
    assert_eq!(after, vec![0u8; 100]);
}

#[test]
fn volume_cross_block_write() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-cross", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-cross").unwrap();

    // Write spanning block boundary: last 100 bytes of block 0 + first 100 of block 1
    let offset = 4096 - 100;
    let data = vec![0xCC; 200];
    vol.write(offset as u64, &data).unwrap();

    let result = vol.read(offset as u64, 200).unwrap();
    assert_eq!(result, data);
}

#[test]
fn volume_out_of_bounds() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    let size = 16 * 4096;
    engine
        .create_volume("vol-bounds", size, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-bounds").unwrap();

    // Write past end
    assert!(vol.write(size - 10, &[0u8; 20]).is_err());
    // Read past end
    assert!(vol.read(size - 10, 20).is_err());
    // Exact end is ok (zero-length)
    vol.write(size, &[]).unwrap();
    let r = vol.read(size, 0).unwrap();
    assert!(r.is_empty());
}

#[test]
fn volume_multi_block_aligned_write() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-multi", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-multi").unwrap();

    // Write 32KB (8 blocks) at once
    let mut data = vec![0u8; 32768];
    for i in 0..data.len() {
        data[i] = (i % 256) as u8;
    }
    vol.write(0, &data).unwrap();

    // Read each block individually
    for block in 0..8 {
        let offset = block * 4096;
        let result = vol.read(offset as u64, 4096).unwrap();
        assert_eq!(result, data[offset..offset + 4096]);
    }
}

#[test]
fn volume_concurrent_writes() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-conc", 128 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = std::sync::Arc::new(engine.open_volume("vol-conc").unwrap());

    let mut handles = Vec::new();
    for i in 0..4u8 {
        let v = vol.clone();
        let h = std::thread::spawn(move || {
            let offset = i as u64 * 4096;
            let data = vec![i + 1; 4096];
            v.write(offset, &data).unwrap();
        });
        handles.push(h);
    }
    for h in handles {
        h.join().unwrap();
    }

    // Verify each thread's data
    for i in 0..4u8 {
        let offset = i as u64 * 4096;
        let result = vol.read(offset, 4096).unwrap();
        assert_eq!(result, vec![i + 1; 4096]);
    }
}

// ===========================================================================
// Handle identity tests: delete → recreate → delete cycles
// ===========================================================================

/// Prove that an old handle stays dead across delete→recreate→delete cycles.
///
/// Scenario:
///   1. Create vol-X (gen 1), open handle H1
///   2. Delete vol-X → H1 must report VolumeDeleted
///   3. Recreate vol-X (gen 2), open handle H2
///   4. H1 must STILL report VolumeDeleted (not revived by recreate)
///   5. H2 works normally
///   6. Delete vol-X again → H2 must report VolumeDeleted
///   7. H1 must still be dead
///   8. Recreate vol-X (gen 3), open handle H3
///   9. H1 dead, H2 dead, H3 alive
#[test]
fn stale_handle_stays_dead_across_delete_recreate_delete() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    let vol_size = 16 * 4096u64;

    // Gen 1: create, open handle, write data
    engine
        .create_volume("vol-lifecycle", vol_size, CompressionAlgo::None)
        .unwrap();
    let h1 = engine.open_volume("vol-lifecycle").unwrap();
    h1.write(0, &[0x11; 4096]).unwrap();
    assert_eq!(h1.read(0, 4096).unwrap(), vec![0x11; 4096]);

    // Delete gen 1 → H1 dead
    engine.delete_volume("vol-lifecycle").unwrap();
    let err = h1.write(0, &[0x22; 4096]).unwrap_err();
    assert!(
        matches!(err, OnyxError::VolumeDeleted(_)),
        "H1 write after delete should be VolumeDeleted, got: {err}"
    );
    let err = h1.read(0, 4096).unwrap_err();
    assert!(
        matches!(err, OnyxError::VolumeDeleted(_)),
        "H1 read after delete should be VolumeDeleted, got: {err}"
    );

    // Gen 2: recreate same name, open new handle
    engine
        .create_volume("vol-lifecycle", vol_size, CompressionAlgo::None)
        .unwrap();
    let h2 = engine.open_volume("vol-lifecycle").unwrap();

    // H1 must still be dead — must NOT be revived by the recreate
    assert!(
        h1.write(0, &[0x33; 4096]).is_err(),
        "H1 must remain dead after recreate"
    );

    // H2 works
    h2.write(0, &[0x44; 4096]).unwrap();
    assert_eq!(h2.read(0, 4096).unwrap(), vec![0x44; 4096]);

    // Delete gen 2 → H2 dead
    engine.delete_volume("vol-lifecycle").unwrap();
    assert!(
        h2.write(0, &[0x55; 4096]).is_err(),
        "H2 must be dead after second delete"
    );

    // H1 still dead
    assert!(
        h1.read(0, 4096).is_err(),
        "H1 must remain dead after second delete"
    );

    // Gen 3: recreate once more
    engine
        .create_volume("vol-lifecycle", vol_size, CompressionAlgo::None)
        .unwrap();
    let h3 = engine.open_volume("vol-lifecycle").unwrap();

    // H1 dead, H2 dead, H3 alive
    assert!(h1.write(0, &[0x66; 4096]).is_err(), "H1 must stay dead");
    assert!(h2.write(0, &[0x77; 4096]).is_err(), "H2 must stay dead");
    h3.write(0, &[0x88; 4096]).unwrap();
    assert_eq!(h3.read(0, 4096).unwrap(), vec![0x88; 4096], "H3 must work");
}

/// Once a volume is deleted, the log need not be told: what it has of it belongs to nobody.
#[test]
fn a_volume_is_deleted_also_if_the_log_cannot_drop_its_writes() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    let create = || engine.create_volume("purge-fails", 16 * 4096, CompressionAlgo::None).unwrap();
    create();
    let old = engine.open_volume("purge-fails").unwrap();
    old.write(0, &[0x5A; 8192]).unwrap();
    install_purge_volume_failpoint("purge-fails");
    engine.delete_volume("purge-fails").unwrap();
    clear_purge_volume_failpoint("purge-fails");
    assert!(old.read(0, 4096).is_err());

    create();
    let new = engine.open_volume("purge-fails").unwrap();
    new.write(4096, &[0xA5; 4096]).unwrap();
    for _ in 0..2 {
        assert_eq!(blocks(&engine, "purge-fails", &[0, 1]), [0, 0xA5]);
        assert!(wait_for_flush(engine.buffer_pool().unwrap(), 10_000));
    }
}

/// A deletion that is refused costs nothing, also not what is only in the log.
#[test]
fn a_refused_deletion_leaves_the_volume_as_it_is() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", 16 * 4096, CompressionAlgo::None).unwrap();
    let handle = engine.open_volume("v").unwrap();
    engine.create_snapshot("v", "s").unwrap();
    engine.clone_snapshot("v", "s", "clone").unwrap();
    for content in 1..20 {
        handle.write(0, &[content; 4096]).unwrap();
        assert!(engine.delete_volume("v").is_err());
        assert_eq!(handle.read(0, 4096).unwrap(), [content; 4096]);
    }
}

/// Prove that old-generation buffer entries are NOT flushed into a recreated
/// same-name volume.
///
/// Scenario:
///   1. Create vol-X (gen 1), write distinctive data, let flusher run
///   2. Write MORE data (gen 1 pattern), DON'T wait for flush
///   3. Delete vol-X (purges what it can, but flusher may have in-flight units)
///   4. Recreate vol-X (gen 2) immediately
///   5. Write gen-2 pattern, wait for flush
///   6. Read back — must see gen-2 data, NOT gen-1 data
///   7. Inspect blockmap: no LBAs should have gen-1's data
#[test]
fn old_generation_buffer_entry_not_flushed_into_new_volume() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    let vol_size = 32 * 4096u64;
    let meta = engine.meta().clone();
    let pool = engine.buffer_pool().unwrap().clone();

    // Gen 1: create, write, flush
    engine
        .create_volume("vol-gen", vol_size, CompressionAlgo::None)
        .unwrap();
    let h1 = engine.open_volume("vol-gen").unwrap();
    let gen1_data = vec![0xAA; 4096];
    for lba in 0..8u64 {
        h1.write(lba * 4096, &gen1_data).unwrap();
    }
    // Wait for gen-1 data to flush completely
    let start = std::time::Instant::now();
    loop {
        if pool.pending_count() == 0 {
            break;
        }
        if start.elapsed() > Duration::from_secs(5) {
            panic!("gen-1 flush timeout");
        }
        thread::sleep(Duration::from_millis(20));
    }
    // Small extra wait for writer to finish committing
    thread::sleep(Duration::from_millis(100));

    // Verify gen-1 data is in blockmap
    let vol_id = VolumeId("vol-gen".to_string());
    let gen1_mapping = meta.get_mapping(&vol_id, Lba(0)).unwrap();
    assert!(
        gen1_mapping.is_some(),
        "gen-1 data should be in blockmap before delete"
    );

    // Write more gen-1 data (these may still be in buffer when we delete)
    for lba in 8..16u64 {
        h1.write(lba * 4096, &gen1_data).unwrap();
    }

    // Delete gen 1
    drop(h1);
    engine.delete_volume("vol-gen").unwrap();

    // Verify blockmap is clean
    for lba in 0..16u64 {
        assert!(
            meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_none(),
            "LBA {} blockmap should be empty after delete",
            lba
        );
    }

    // Gen 2: recreate immediately, write different pattern
    engine
        .create_volume("vol-gen", vol_size, CompressionAlgo::None)
        .unwrap();
    let h2 = engine.open_volume("vol-gen").unwrap();
    let gen2_data = vec![0xBB; 4096];
    for lba in 0..8u64 {
        h2.write(lba * 4096, &gen2_data).unwrap();
    }

    // Wait for gen-2 data to flush
    let start = std::time::Instant::now();
    loop {
        if pool.pending_count() == 0 {
            break;
        }
        if start.elapsed() > Duration::from_secs(5) {
            panic!("gen-2 flush timeout");
        }
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_millis(100));

    // EVIDENCE 1: Read back through volume handle — must be gen-2 data
    for lba in 0..8u64 {
        let result = h2.read(lba * 4096, 4096).unwrap();
        assert_eq!(
            result, gen2_data,
            "LBA {} should have gen-2 data (0xBB), not gen-1 (0xAA)",
            lba
        );
    }

    // EVIDENCE 2: Blockmap entries should exist and point to gen-2 data
    for lba in 0..8u64 {
        let mapping = meta.get_mapping(&vol_id, Lba(lba)).unwrap();
        assert!(
            mapping.is_some(),
            "LBA {} should have a blockmap entry from gen-2",
            lba
        );
    }

    // EVIDENCE 3: LBAs 8..16 (written by gen-1 only, not gen-2) must NOT
    // have blockmap entries — old gen-1 entries must have been discarded
    for lba in 8..16u64 {
        let mapping = meta.get_mapping(&vol_id, Lba(lba)).unwrap();
        assert!(
            mapping.is_none(),
            "LBA {} should NOT have a blockmap entry (gen-1 stale data must be discarded)",
            lba
        );
    }

    // EVIDENCE 4: Read LBAs 8..15 through handle — should be zeros (unmapped)
    for lba in 8..16u64 {
        let result = h2.read(lba * 4096, 4096).unwrap();
        assert_eq!(
            result,
            vec![0u8; 4096],
            "LBA {} should read as zeros (unmapped in gen-2)",
            lba
        );
    }
}

/// Prove that stale buffer entries recovered after a restart are discarded
/// when the same volume name was deleted and recreated with a new generation.
///
/// This models the path seen in soak:
///   1. Gen-1 volume exists
///   2. Pending buffer entries for gen-1 survive on the buffer device
///   3. Volume is deleted and recreated with the same name (gen-2)
///   4. A fresh engine process opens and recovers those pending entries
///   5. The flusher must discard them, not flush them into gen-2
#[test]
fn recovered_old_generation_entries_not_flushed_into_recreated_volume_after_restart() {
    let (config, _md, _bf, _df) = make_config();
    let vol_size = 32 * 4096u64;
    let vol_name = "vol-restart-gen";
    let vol_id = VolumeId(vol_name.to_string());

    let meta_only = OnyxEngine::open_meta_only(&config).unwrap();
    meta_only
        .create_volume(vol_name, vol_size, CompressionAlgo::None)
        .unwrap();
    let gen1 = meta_only
        .meta()
        .get_volume(&vol_id)
        .unwrap()
        .unwrap()
        .created_at;

    let buffer_dev = RawDevice::open(config.buffer.device.as_ref().unwrap()).unwrap();
    let pool = WriteBufferPool::open(buffer_dev).unwrap();
    let stale = vec![0xAA; 4096];
    for lba in 0..4u64 {
        pool.append(vol_name, Lba(lba), 1, &stale, gen1).unwrap();
    }
    assert_eq!(
        pool.pending_count(),
        4,
        "fixture must persist stale entries"
    );
    drop(pool);

    meta_only.delete_volume(vol_name).unwrap();
    meta_only
        .create_volume(vol_name, vol_size, CompressionAlgo::None)
        .unwrap();
    let gen2 = meta_only
        .meta()
        .get_volume(&vol_id)
        .unwrap()
        .unwrap()
        .created_at;
    assert_ne!(gen1, gen2, "recreated volume must get a fresh generation");
    drop(meta_only);

    let engine = OnyxEngine::open(&config).unwrap();
    assert!(
        wait_for_buffer_drain(&engine, 5000),
        "recovered stale buffer entries should be drained or discarded quickly"
    );

    let vol = engine.open_volume(vol_name).unwrap();
    for lba in 0..4u64 {
        assert_eq!(
            vol.read(lba * 4096, 4096).unwrap(),
            vec![0u8; 4096],
            "recovered gen-1 entry for LBA {} must not appear in gen-2",
            lba
        );
        assert!(
            engine
                .meta()
                .get_mapping(&vol_id, Lba(lba))
                .unwrap()
                .is_none(),
            "recovered stale entry for LBA {} must not create a blockmap mapping",
            lba
        );
    }

    let snapshot = engine.metrics_snapshot();
    assert!(
        snapshot.flush_stale_discards >= 1,
        "expected at least one recovered stale unit to be discarded, got {}",
        snapshot.flush_stale_discards
    );
}

/// Recovered buffer entries with vol_created_at=0 are especially dangerous:
/// zero is treated as a wildcard generation in the read/flush path. If such
/// entries survive on disk across delete+recreate of the same volume name,
/// they must still NOT be flushed into the new generation.
#[test]
fn recovered_zero_generation_entries_not_flushed_into_recreated_volume_after_restart() {
    let (config, _md, _bf, _df) = make_config();
    let vol_size = 32 * 4096u64;
    let vol_name = "vol-restart-zero-gen";
    let vol_id = VolumeId(vol_name.to_string());

    let meta_only = OnyxEngine::open_meta_only(&config).unwrap();
    meta_only
        .create_volume(vol_name, vol_size, CompressionAlgo::None)
        .unwrap();

    let buffer_dev = RawDevice::open(config.buffer.device.as_ref().unwrap()).unwrap();
    let pool = WriteBufferPool::open(buffer_dev).unwrap();
    let stale = vec![0xCC; 4096];
    for lba in 0..4u64 {
        pool.append(vol_name, Lba(lba), 1, &stale, 0).unwrap();
    }
    assert_eq!(
        pool.pending_count(),
        4,
        "fixture must persist zero-generation stale entries"
    );
    drop(pool);

    meta_only.delete_volume(vol_name).unwrap();
    meta_only
        .create_volume(vol_name, vol_size, CompressionAlgo::None)
        .unwrap();
    drop(meta_only);

    let engine = OnyxEngine::open(&config).unwrap();
    assert!(
        wait_for_buffer_drain(&engine, 5000),
        "recovered zero-generation entries should be drained quickly"
    );

    let vol = engine.open_volume(vol_name).unwrap();
    for lba in 0..4u64 {
        assert_eq!(
            vol.read(lba * 4096, 4096).unwrap(),
            vec![0u8; 4096],
            "zero-generation recovered entry for LBA {} must not appear after recreate",
            lba
        );
        assert!(
            engine
                .meta()
                .get_mapping(&vol_id, Lba(lba))
                .unwrap()
                .is_none(),
            "zero-generation recovered entry for LBA {} must not create a blockmap mapping",
            lba
        );
    }
}

// --- DISCARD/TRIM tests ---

#[test]
fn discard_basic_unmap() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-discard", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-discard").unwrap();

    // Write 4 blocks (LBA 0..3)
    let payload = vec![0xAA; 4 * 4096];
    vol.write(0, &payload).unwrap();

    // Verify written
    let read = vol.read(0, 4 * 4096).unwrap();
    assert_eq!(read, payload, "data should be readable before discard");

    // Discard LBA 1..2 (offset 4096, len 8192)
    vol.discard(4096, 8192).unwrap();

    // LBA 0 still readable (not discarded)
    let lba0 = vol.read(0, 4096).unwrap();
    assert_eq!(lba0, vec![0xAA; 4096], "LBA 0 should still be mapped");

    // LBA 1 and 2 should read as zeros (unmapped)
    let lba1 = vol.read(4096, 4096).unwrap();
    assert_eq!(lba1, vec![0u8; 4096], "LBA 1 should be zeros after discard");
    let lba2 = vol.read(8192, 4096).unwrap();
    assert_eq!(lba2, vec![0u8; 4096], "LBA 2 should be zeros after discard");

    // LBA 3 still readable
    let lba3 = vol.read(12288, 4096).unwrap();
    assert_eq!(lba3, vec![0xAA; 4096], "LBA 3 should still be mapped");

    // Metrics should reflect discard
    let snap = engine.metrics_snapshot();
    assert!(snap.volume_discard_ops >= 1);
    assert!(snap.volume_discard_lbas >= 2);
}

#[test]
fn discard_with_flush_frees_space() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-discard-space", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-discard-space").unwrap();

    // Write and flush to LV3
    let payload = vec![0xBB; 8 * 4096];
    vol.write(0, &payload).unwrap();
    assert!(wait_for_buffer_drain(&engine, 5000), "flush timeout");

    // Record reclaim state before discard. Dead PBAs are retired first and
    // returned to the free list only after GC re-validates metadata.
    let (free_before, retired_before) = engine
        .allocator()
        .map(|a| (a.free_block_count(), a.retired_block_count()))
        .unwrap_or((0, 0));

    // Discard all 8 blocks
    vol.discard(0, 8 * 4096).unwrap();

    // Space should become reclaimable immediately, even if it has not been
    // returned to the allocator free list yet.
    let (free_after, retired_after) = engine
        .allocator()
        .map(|a| (a.free_block_count(), a.retired_block_count()))
        .unwrap_or((0, 0));
    assert!(
        free_after + retired_after > free_before + retired_before,
        "reclaimable blocks should increase after discard: before_free={}, before_retired={}, after_free={}, after_retired={}",
        free_before,
        retired_before,
        free_after,
        retired_after
    );

    // All blocks should read as zeros
    for lba in 0..8u64 {
        let data = vol.read(lba * 4096, 4096).unwrap();
        assert_eq!(
            data,
            vec![0u8; 4096],
            "LBA {} should be zeros after discard",
            lba
        );
    }

    // Blockmap should be empty for these LBAs
    let vol_id = VolumeId("vol-discard-space".to_string());
    let mappings = engine
        .meta()
        .get_mappings_range(&vol_id, Lba(0), Lba(8))
        .unwrap();
    assert!(
        mappings.is_empty(),
        "blockmap should have no entries after discard"
    );
}

#[test]
fn discard_empty_range_is_noop() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-discard-noop", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-discard-noop").unwrap();

    // Zero-length discard
    vol.discard(0, 0).unwrap();

    // Sub-block discard (doesn't cover any full block)
    vol.discard(100, 200).unwrap();

    // Out-of-bounds discard should fail
    let result = vol.discard(0, 65 * 4096);
    assert!(result.is_err(), "discard beyond volume size should fail");
}

#[test]
fn discard_partial_block_alignment() {
    let (config, _md, _bf, _df) = make_config();
    let engine = OnyxEngine::open(&config).unwrap();
    engine
        .create_volume("vol-discard-align", 64 * 4096, CompressionAlgo::None)
        .unwrap();
    let vol = engine.open_volume("vol-discard-align").unwrap();

    // Write 4 blocks
    let payload = vec![0xCC; 4 * 4096];
    vol.write(0, &payload).unwrap();

    // Discard with unaligned start: offset=100, len=3*4096
    // This should only discard LBA 1 and 2 (start rounds up, end rounds down)
    vol.discard(100, 3 * 4096).unwrap();

    // LBA 0 should still be readable (start rounded up past it)
    let lba0 = vol.read(0, 4096).unwrap();
    assert_eq!(
        lba0,
        vec![0xCC; 4096],
        "LBA 0 should survive partial discard"
    );

    // LBA 1 and 2 should be discarded
    let lba1 = vol.read(4096, 4096).unwrap();
    assert_eq!(lba1, vec![0u8; 4096], "LBA 1 should be zeros");
    let lba2 = vol.read(8192, 4096).unwrap();
    assert_eq!(lba2, vec![0u8; 4096], "LBA 2 should be zeros");

    // LBA 3 should still be readable (end rounded down before it)
    let lba3 = vol.read(12288, 4096).unwrap();
    assert_eq!(
        lba3,
        vec![0xCC; 4096],
        "LBA 3 should survive partial discard"
    );
}
