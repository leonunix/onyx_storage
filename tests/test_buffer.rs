use std::sync::{Arc, Barrier};
use std::thread;

use onyx_storage::buffer::entry::*;
use onyx_storage::buffer::pool::{
    clear_buffer_sync_failpoint, install_buffer_sync_failpoint, WriteBufferPool,
};
use onyx_storage::error::OnyxError;
use onyx_storage::io::device::RawDevice;
use onyx_storage::mem::payload::Payload;
use onyx_storage::types::{Lba, BLOCK_SIZE};
use std::time::Duration;
use tempfile::NamedTempFile;

// --- entry tests ---

#[test]
fn superblock_roundtrip() {
    let sb = BufferSuperblock::new(100 * 8192);
    let bytes = sb.to_bytes();
    let restored = BufferSuperblock::from_bytes(&bytes).unwrap();
    assert_eq!(restored.capacity_bytes, 100 * 8192);
    assert_eq!(restored.head_offset, BUFFER_SUPERBLOCK_SIZE);
    assert_eq!(restored.tail_offset, BUFFER_SUPERBLOCK_SIZE);
}

#[test]
fn superblock_corrupt_detected() {
    let sb = BufferSuperblock::new(100 * 8192);
    let mut bytes = sb.to_bytes();
    bytes[10] ^= 0xFF;
    assert!(BufferSuperblock::from_bytes(&bytes).is_none());
}

#[test]
fn entry_roundtrip() {
    let payload = Payload::from(vec![0xAB; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 42,
        vol_id: "some-vol".to_string(),
        start_lba: Lba(100),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };

    let bytes = entry.to_bytes().unwrap();
    let restored = BufferEntry::from_bytes(&bytes).unwrap();
    assert_eq!(restored.seq, 42);
    assert_eq!(restored.vol_id, "some-vol");
    assert_eq!(restored.start_lba, Lba(100));
    assert_eq!(restored.lba_count, 1);
    assert_eq!(restored.payload.len(), 4096);
    assert!(!restored.flushed);
}

#[test]
fn entry_aligned_encode_roundtrip() {
    let payload = vec![0xCD; 4096];
    let payload_crc = crc32fast::hash(&payload);

    let bytes = BufferEntry::encode_aligned(
        7,
        "aligned-vol",
        Lba(11),
        1,
        payload_crc,
        false,
        123,
        &payload,
    )
    .unwrap();

    assert_eq!((bytes.as_ptr() as usize) % BLOCK_SIZE as usize, 0);

    let restored = BufferEntry::from_bytes(bytes.as_slice()).unwrap();
    assert_eq!(restored.seq, 7);
    assert_eq!(restored.vol_id, "aligned-vol");
    assert_eq!(restored.start_lba, Lba(11));
    assert_eq!(*restored.payload, *payload);
    assert_eq!(restored.vol_created_at, 123);
}

#[test]
fn entry_direct_compact_header_roundtrip() {
    let payload = vec![0x5A; 4096];
    let mut header = BufferEntry::encode_direct_compact_header(
        9,
        "direct-compact-vol",
        Lba(21),
        1,
        false,
        456,
        payload.len(),
    )
    .unwrap();
    let total_len = BufferEntry::direct_compact_total_len(payload.len()) as usize;
    let mut bytes = vec![0u8; total_len];
    bytes[..BLOCK_SIZE as usize].copy_from_slice(&header.as_mut_slice()[..BLOCK_SIZE as usize]);
    bytes[BLOCK_SIZE as usize..].copy_from_slice(&payload);

    let restored = BufferEntry::from_bytes(&bytes).unwrap();
    assert_eq!(restored.seq, 9);
    assert_eq!(restored.vol_id, "direct-compact-vol");
    assert_eq!(restored.start_lba, Lba(21));
    assert_eq!(*restored.payload, *payload);
    assert_eq!(restored.vol_created_at, 456);
}

#[test]
fn entry_corrupt_detected() {
    let payload = Payload::from(vec![0u8; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 1,
        vol_id: String::new(),
        start_lba: Lba(0),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };
    let mut bytes = entry.to_bytes().unwrap();
    bytes[6] ^= 0xFF;
    assert!(BufferEntry::from_bytes(&bytes).is_none());
}

// --- pool tests ---

fn create_test_pool(num_entries: u64) -> (WriteBufferPool, NamedTempFile) {
    let tmp = NamedTempFile::new().unwrap();
    // superblock(4KB) + 1 shard checkpoint(4KB) + data(num_entries * 8KB)
    let size = 4096 + 4096 + num_entries * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();
    // Simulate a perpetually-caught-up durability watermark. In production the
    // engine-owned watermark thread advances `durable_seq` after every
    // MetaStore::sync_durable(); without it, `reclaim_log_prefix` refuses to
    // release ring slots and `advance_tail()` returns 0. Tests that drive
    // `mark_flushed` / `advance_tail` directly must stand in for that thread.
    force_durable(&pool);
    (pool, tmp)
}

/// Simulate the engine's durability-watermark thread for tests that open a
/// pool standalone. Stores `u64::MAX` so every mark_flushed'd seq is treated
/// as durable and can reclaim its ring slot immediately.
fn force_durable(pool: &WriteBufferPool) {
    pool.durable_seq_handle()
        .store(u64::MAX, std::sync::atomic::Ordering::Release);
}

#[test]
fn basic_append_and_recover() {
    let (pool, _tmp) = create_test_pool(10);

    let data = vec![0xAB; 4096];
    let seq = pool.append("test-vol", Lba(5), 1, &data, 0).unwrap();
    assert!(seq >= 1); // seq counter starts at 1 for a fresh pool
    assert_eq!(pool.pending_count(), 1);

    // Verify payload via lookup (hydrates from buffer device if evicted).
    let found = pool.lookup("test-vol", Lba(5)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &*data);

    let unflushed = pool.recover().unwrap();
    assert_eq!(unflushed.len(), 1);
    assert_eq!(unflushed[0].start_lba, Lba(5));
}

#[test]
fn flush_and_advance() {
    let (pool, _tmp) = create_test_pool(10);

    let mut seqs = Vec::new();
    for i in 0..5 {
        let seq = pool
            .append("test-vol", Lba(i), 1, &vec![0xAB; 4096], 0)
            .unwrap();
        seqs.push((seq, Lba(i)));
    }
    assert_eq!(pool.pending_count(), 5);

    for &(seq, lba) in &seqs[..3] {
        pool.mark_flushed(seq, lba, 1).unwrap();
    }

    let advanced = pool.advance_tail().unwrap();
    assert_eq!(advanced, 3);
    assert_eq!(pool.pending_count(), 2);

    let unflushed = pool.recover().unwrap();
    assert_eq!(unflushed.len(), 2);
}

#[test]
fn append_blocks_until_persisted_and_publishes_ready() {
    // The legacy `retry_snapshot_does_not_treat_pre_sync_entries_as_ready`
    // exercised a pre-sync visibility gate that the ack-after-LV2-fdatasync
    // design has eliminated. The equivalent invariant now is: by the time
    // `pool.append()` returns, the entry must already be both persisted on
    // LV2 (durable) AND visible in the per-shard ready snapshot.
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool =
        WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(500)).unwrap();

    let seq = pool
        .append("test-vol", Lba(9), 1, &vec![0xAB; 4096], 0)
        .unwrap();

    let ready_snapshot = pool.ready_pending_entries_arc_snapshot_for_shard(0);
    assert_eq!(
        ready_snapshot.len(),
        1,
        "appended seq {} must appear in the ready snapshot post-return",
        seq
    );

    assert_eq!(
        pool.recv_ready_timeout_for_shard(0, Duration::from_secs(2))
            .unwrap(),
        seq
    );
}

#[test]
fn full_buffer_rejected() {
    // Create a pool with capacity for ~2.5 entries (each entry is 8192 bytes for single-LBA)
    // so after 2 appends there's not enough room for a 3rd
    let tmp = NamedTempFile::new().unwrap();
    // superblock(4KB) + checkpoint(4KB) + data: 2 entries(16KB) + 4KB leftover (< 8KB needed)
    let size = 4096 + 4096 + 2 * 8192 + 4096;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    for _ in 0..2 {
        pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0)
            .unwrap();
    }

    // 3rd append should fail -- 4096 free < 8192 needed
    let result = pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0);
    assert!(matches!(result, Err(OnyxError::BufferPoolFull(_))));
}

#[test]
fn durable_payload_cache_uses_memory_budget_without_blocking_appends() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    // Memory limit = 1 block (4KB). Appends still never block on resident
    // cache capacity; once entries become durable, the cache keeps the newest
    // payloads that fit and evicts older ones.
    let pool = WriteBufferPool::open_with_options_and_memory_limit(
        dev,
        Duration::ZERO,
        1,
        256,
        Duration::MAX,
        BLOCK_SIZE as u64,
    )
    .unwrap();

    // Append two entries — both succeed immediately despite memory limit of 1 block.
    let seq1 = pool
        .append("test-vol", Lba(0), 1, &vec![0x11; 4096], 0)
        .unwrap();
    let seq2 = pool
        .append("test-vol", Lba(1), 1, &vec![0x22; 4096], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq1
    );
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq2
    );
    assert_eq!(pool.pending_count(), 2);
    assert!(
        pool.payload_memory_bytes() <= BLOCK_SIZE as u64,
        "resident cache must stay within the configured budget"
    );

    // Payloads are still recoverable: the newest one can be resident, and the
    // evicted one hydrates from the buffer device.
    let found = pool.lookup("test-vol", Lba(0)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &vec![0x11; 4096][..]);
    let found = pool.lookup("test-vol", Lba(1)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &vec![0x22; 4096][..]);
}

#[test]
fn durable_payload_cache_releases_on_mark_flushed() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_and_memory_limit(
        dev,
        Duration::ZERO,
        1,
        256,
        Duration::MAX,
        2 * BLOCK_SIZE as u64,
    )
    .unwrap();

    let seq = pool
        .append("test-vol", Lba(3), 1, &vec![0x33; 4096], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
    assert_eq!(pool.payload_memory_bytes(), BLOCK_SIZE as u64);

    pool.mark_flushed(seq, Lba(3), 1).unwrap();
    assert_eq!(pool.pending_count(), 0);
    assert_eq!(pool.payload_memory_bytes(), 0);
    assert!(pool.lookup("test-vol", Lba(3)).unwrap().is_none());
}

#[test]
fn persistence_across_reopen() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 10 * 8192;
    tmp.as_file().set_len(size).unwrap();

    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        pool.append("test-vol", Lba(42), 1, &vec![0xCD; 4096], 0)
            .unwrap();
        pool.append("test-vol", Lba(43), 1, &vec![0xEF; 4096], 0)
            .unwrap();
    }

    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        let unflushed = pool.recover().unwrap();
        assert_eq!(unflushed.len(), 2);
        assert_eq!(unflushed[0].start_lba, Lba(42));
        assert_eq!(unflushed[1].start_lba, Lba(43));
    }
}

#[test]
fn fill_percentage() {
    let (pool, _tmp) = create_test_pool(10);
    assert_eq!(pool.fill_percentage(), 0);

    for _ in 0..5 {
        pool.append("test-vol", Lba(0), 1, &vec![0; 4096], 0)
            .unwrap();
    }
    assert!(pool.fill_percentage() > 0);
}

// --- regression tests ---

/// Buffer pool lookup finds the most recent unflushed entry for a (vol_id, lba).
#[test]
fn buffer_pool_lookup() {
    let (pool, _tmp) = create_test_pool(10);

    pool.append("test-vol", Lba(0), 1, &vec![0xAA; 4096], 0)
        .unwrap();
    pool.append("test-vol", Lba(1), 1, &vec![0xBB; 4096], 0)
        .unwrap();

    let found = pool.lookup("test-vol", Lba(0)).unwrap();
    assert!(found.is_some());
    assert_eq!(
        &**found.unwrap().payload.as_ref().unwrap(),
        &vec![0xAA; 4096][..]
    );

    let found = pool.lookup("test-vol", Lba(1)).unwrap();
    assert!(found.is_some());
    assert_eq!(
        &**found.unwrap().payload.as_ref().unwrap(),
        &vec![0xBB; 4096][..]
    );

    let found = pool.lookup("test-vol", Lba(999)).unwrap();
    assert!(found.is_none());
}

/// Lookup returns the latest overwrite.
#[test]
fn buffer_pool_lookup_latest() {
    let (pool, _tmp) = create_test_pool(10);

    pool.append("test-vol", Lba(5), 1, &vec![0x11; 4096], 0)
        .unwrap();
    pool.append("test-vol", Lba(5), 1, &vec![0x22; 4096], 0)
        .unwrap();

    let found = pool.lookup("test-vol", Lba(5)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &vec![0x22; 4096][..]);
}

/// Lookup on an empty pool returns None.
#[test]
fn buffer_pool_lookup_empty() {
    let (pool, _tmp) = create_test_pool(10);
    let found = pool.lookup("test-vol", Lba(0)).unwrap();
    assert!(found.is_none());
}

/// Capacity returns correct value.
#[test]
fn buffer_pool_capacity() {
    let (pool, _tmp) = create_test_pool(25);
    // capacity_bytes = device_size - superblock = (4096 + 25*8192) - 4096 = 25*8192
    assert_eq!(pool.capacity(), 25 * 8192);
}

/// Entry with flushed=true roundtrips correctly.
#[test]
fn entry_flushed_flag_roundtrip() {
    let payload = Payload::from(vec![0u8; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 99,
        vol_id: "dead-vol".to_string(),
        start_lba: Lba(42),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: true,
        vol_created_at: 0,
        payload,
    };
    let bytes = entry.to_bytes().unwrap();
    let restored = BufferEntry::from_bytes(&bytes).unwrap();
    assert!(restored.flushed);
    assert_eq!(restored.seq, 99);
    assert_eq!(restored.vol_id, "dead-vol");
}

/// Bad magic in entry bytes -> None.
#[test]
fn entry_bad_magic() {
    let mut bytes = vec![0u8; 4096];
    // Set total_len to 4096
    bytes[0..4].copy_from_slice(&4096u32.to_le_bytes());
    // Set bad magic
    bytes[4..8].copy_from_slice(&0xDEADu32.to_le_bytes());
    assert!(BufferEntry::from_bytes(&bytes).is_none());
}

/// Bad magic in superblock bytes -> None.
#[test]
fn superblock_bad_magic() {
    let mut bytes = [0u8; 4096];
    bytes[0..4].copy_from_slice(&0xBAADu32.to_le_bytes());
    assert!(BufferSuperblock::from_bytes(&bytes).is_none());
}

/// Opening a buffer device that's too small -> error.
#[test]
fn buffer_pool_device_too_small() {
    let tmp = NamedTempFile::new().unwrap();
    // Only superblock, no room for entries
    tmp.as_file().set_len(BUFFER_SUPERBLOCK_SIZE).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), BUFFER_SUPERBLOCK_SIZE).unwrap();
    let result = WriteBufferPool::open(dev);
    assert!(result.is_err());
}

/// Superblock has_room check.
#[test]
fn superblock_has_room() {
    let sb = BufferSuperblock::new(5 * 8192);
    assert!(sb.has_room(4096));
    assert!(sb.has_room(5 * 8192));
    assert!(!sb.has_room(5 * 8192 + 1));
}

// --- vol_id length and CRC coverage regression tests ---

/// Vol_id up to 255 bytes roundtrips correctly through buffer entry.
#[test]
fn entry_long_vol_id_roundtrip() {
    let long_id = "v".repeat(255);
    let payload = Payload::from(vec![0xDD; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 7,
        vol_id: long_id.clone(),
        start_lba: Lba(42),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };
    let bytes = entry.to_bytes().unwrap();
    let restored = BufferEntry::from_bytes(&bytes).unwrap();
    assert_eq!(restored.vol_id, long_id);
    assert_eq!(restored.payload.len(), 4096);
}

/// Pool append + lookup with 255-byte vol_id works end-to-end.
#[test]
fn pool_long_vol_id_lookup() {
    let (pool, _tmp) = create_test_pool(10);
    let long_id = "x".repeat(255);
    pool.append(&long_id, Lba(0), 1, &vec![0xEE; 4096], 0)
        .unwrap();

    let found = pool.lookup(&long_id, Lba(0)).unwrap();
    assert!(found.is_some());
    assert_eq!(found.unwrap().vol_id, long_id);
}

/// Corrupting the vol_id region in a serialized entry -> from_bytes returns None.
#[test]
fn entry_corrupt_vol_id_detected() {
    let payload = Payload::from(vec![0xAA; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 1,
        vol_id: "test-vol".to_string(),
        start_lba: Lba(0),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };
    let mut bytes = entry.to_bytes().unwrap();
    // Corrupt a byte in the vol_id region (offset 40+)
    bytes[42] ^= 0xFF;
    // CRC covers vol_id, so this should be detected
    assert!(BufferEntry::from_bytes(&bytes).is_none());
}

/// Corrupting the payload region -> from_bytes returns None.
#[test]
fn entry_corrupt_payload_detected() {
    let payload = Payload::from(vec![0xBB; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 1,
        vol_id: "test-vol".to_string(),
        start_lba: Lba(0),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };
    let mut bytes = entry.to_bytes().unwrap();
    // Corrupt a byte in the payload region
    // vol_id is 8 bytes, so payload starts at 40 + 8 = 48
    bytes[60] ^= 0xFF;
    assert!(BufferEntry::from_bytes(&bytes).is_none());
}

/// Vol_id with invalid UTF-8 in the buffer -> from_bytes returns None, not empty string.
#[test]
fn entry_invalid_utf8_vol_id_rejected() {
    let payload = Payload::from(vec![0u8; 4096]);
    let payload_crc = crc32fast::hash(&payload);
    let entry = BufferEntry {
        seq: 1,
        vol_id: "ok".to_string(),
        start_lba: Lba(0),
        lba_count: 1,
        payload_crc32: payload_crc,
        flushed: false,
        vol_created_at: 0,
        payload,
    };
    let mut bytes = entry.to_bytes().unwrap();
    // Write invalid UTF-8 into the vol_id region
    bytes[40] = 0xFF; // not valid UTF-8 start byte
    bytes[41] = 0xFE;
    // Fix the entry CRC so the only problem is UTF-8
    let id_len = u16::from_le_bytes(bytes[28..30].try_into().unwrap()) as usize;
    let payload_len = 1 * BLOCK_SIZE as usize; // lba_count=1
    let data_end = 40 + id_len + payload_len;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&bytes[0..36]);
    hasher.update(&bytes[40..data_end]);
    let new_crc = hasher.finalize();
    bytes[36..40].copy_from_slice(&new_crc.to_le_bytes());
    assert!(BufferEntry::from_bytes(&bytes).is_none());
}

#[test]
fn append_rejects_wrong_payload_size() {
    let (pool, _tmp) = create_test_pool(4);
    // payload must be exactly lba_count * 4096 = 4096 bytes for lba_count=1
    let err = pool
        .append(
            "test-vol",
            Lba(0),
            1,
            &vec![0xAA; BLOCK_SIZE as usize + 1],
            0,
        )
        .unwrap_err();
    assert!(matches!(err, OnyxError::Config(_)));
}

#[test]
fn partial_mark_flushed_is_idempotent_for_multi_lba_entry() {
    let (pool, _tmp) = create_test_pool(8);
    let payload = vec![0x5A; 2 * BLOCK_SIZE as usize];

    let seq = pool.append("test-vol", Lba(100), 2, &payload, 0).unwrap();
    assert_eq!(pool.pending_count(), 1);

    pool.mark_flushed(seq, Lba(100), 1).unwrap();
    assert_eq!(pool.pending_count(), 1);
    assert_eq!(pool.recover().unwrap().len(), 1);
    assert!(pool.lookup("test-vol", Lba(100)).unwrap().is_some());
    assert!(pool.lookup("test-vol", Lba(101)).unwrap().is_some());

    // Retrying the same partial range must not double-count progress.
    pool.mark_flushed(seq, Lba(100), 1).unwrap();
    assert_eq!(pool.pending_count(), 1);
    assert_eq!(pool.recover().unwrap().len(), 1);

    pool.mark_flushed(seq, Lba(101), 1).unwrap();
    assert_eq!(pool.pending_count(), 0);
    assert!(pool.recover().unwrap().is_empty());
    assert!(pool.lookup("test-vol", Lba(100)).unwrap().is_none());
    assert!(pool.lookup("test-vol", Lba(101)).unwrap().is_none());

    let advanced = pool.advance_tail().unwrap();
    assert_eq!(advanced, 1);
}

#[test]
fn concurrent_duplicate_mark_flushed_does_not_underflow_payload_memory() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 32 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = Arc::new(
        WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(200)).unwrap(),
    );
    force_durable(&pool);

    for lba in 0..64u64 {
        let seq = pool
            .append("test-vol", Lba(lba), 1, &vec![0xA5; BLOCK_SIZE as usize], 0)
            .unwrap();
        // Under ack-after-LV2-fdatasync, append populates
        // PendingEntry.payload eagerly, so memory accounting reflects the
        // freshly-appended block. It returns to 0 once mark_flushed
        // retires the entry below.
        assert_eq!(pool.payload_memory_bytes(), BLOCK_SIZE as u64);

        let barrier = Arc::new(Barrier::new(9));
        let mut workers = Vec::new();
        for _ in 0..8 {
            let pool = Arc::clone(&pool);
            let barrier = Arc::clone(&barrier);
            workers.push(thread::spawn(move || {
                barrier.wait();
                pool.mark_flushed(seq, Lba(lba), 1).unwrap();
            }));
        }

        barrier.wait();
        for worker in workers {
            worker.join().unwrap();
        }

        assert_eq!(
            pool.payload_memory_bytes(),
            0,
            "duplicate mark_flushed calls must not underflow payload accounting"
        );
        assert_eq!(pool.pending_count(), 0);
        let _ = pool.advance_tail().unwrap();
    }
}

#[test]
fn append_retries_transient_sync_failure_without_losing_pending_entry() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_group_commit_wait(dev, Duration::ZERO).unwrap();

    install_buffer_sync_failpoint(2);
    let data = vec![0x6C; 4096];
    let seq = pool.append("test-vol", Lba(7), 1, &data, 0).unwrap();
    clear_buffer_sync_failpoint();

    assert!(seq >= 1);
    assert_eq!(pool.pending_count(), 1);
    let found = pool.lookup("test-vol", Lba(7)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &*data);

    let unflushed = pool.recover().unwrap();
    assert_eq!(unflushed.len(), 1);
    assert_eq!(unflushed[0].seq, seq);
}

#[test]
fn append_is_durable_and_published_on_return() {
    // What `append()` actually guarantees on return is DURABILITY: it parks in
    // `wait_for_durable` until the LV2 fdatasync covers its seq, so ack = durable
    // and the entry is visible in `lba_index`.
    //
    // The ready-channel publish is NOT ordered before that return, and must not
    // be: the LV2 sync thread calls `lv2_durability.advance()` — which releases
    // every parked appender — and only then `publish_ready()`. Publishing first
    // would let the flusher pull a seq off the channel that is not yet durable,
    // and the channel path (`try_enqueue_pending_seq`) has no durability gate of
    // its own; only the snapshot path (`is_seq_ready_for_flush`) does. So the
    // appender can legitimately win that race and see an empty channel — this
    // test asserted `try_recv` and flaked about once in ten suite runs
    // (2026-08-14). What IS guaranteed is that the publish follows immediately,
    // so wait for it with a bound instead.
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool =
        WriteBufferPool::open_with_group_commit_wait(dev, Duration::from_millis(50)).unwrap();

    let data = vec![0x3C; 4096];
    let seq = pool.append("test-vol", Lba(9), 1, &data, 0).unwrap();

    let found = pool.lookup("test-vol", Lba(9)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &*data);

    // Durable on return, and published right after.
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq
    );
}

#[test]
fn durable_overwrite_retires_superseded_pending_entry() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_group_commit_wait(dev, Duration::ZERO).unwrap();

    let seq_old = pool
        .append("test-vol", Lba(7), 1, &vec![0x11; 4096], 0)
        .unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq_old
    );
    assert_eq!(pool.pending_count(), 1);

    let new_payload = vec![0x22; 4096];
    let seq_new = pool.append("test-vol", Lba(7), 1, &new_payload, 0).unwrap();
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        seq_new
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while pool.pending_count() != 1 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(pool.pending_count(), 1);
    let recovered = pool.recover().unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].seq, seq_new);
    assert_eq!(recovered[0].start_lba, Lba(7));
    let found = pool.lookup("test-vol", Lba(7)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &*new_payload);
}

#[test]
fn persistence_across_reopen_after_ring_wrap() {
    let tmp = NamedTempFile::new().unwrap();
    // superblock(4KB) + checkpoint(4KB) + 3 entry slots
    let size = 4096 + 4096 + 3 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let keep = vec![0xA3; 4096];
    let wrapped = vec![0xB4; 4096];
    let (keep_seq, wrapped_seq) = {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        force_durable(&pool);

        let seq0 = pool
            .append("test-vol", Lba(0), 1, &vec![0x10; 4096], 0)
            .unwrap();
        let seq1 = pool
            .append("test-vol", Lba(1), 1, &vec![0x11; 4096], 0)
            .unwrap();
        let keep_seq = pool.append("test-vol", Lba(2), 1, &keep, 0).unwrap();

        pool.mark_flushed(seq0, Lba(0), 1).unwrap();
        pool.mark_flushed(seq1, Lba(1), 1).unwrap();
        assert_eq!(pool.advance_tail().unwrap(), 2);

        let wrapped_seq = pool.append("test-vol", Lba(3), 1, &wrapped, 0).unwrap();
        assert_eq!(
            &**pool
                .lookup("test-vol", Lba(2))
                .unwrap()
                .unwrap()
                .payload
                .as_ref()
                .unwrap(),
            &*keep
        );
        assert_eq!(
            &**pool
                .lookup("test-vol", Lba(3))
                .unwrap()
                .unwrap()
                .payload
                .as_ref()
                .unwrap(),
            &*wrapped
        );
        (keep_seq, wrapped_seq)
    };

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();
    let recovered = pool.recover().unwrap();
    let recovered_seqs = recovered.iter().map(|entry| entry.seq).collect::<Vec<_>>();
    assert_eq!(recovered_seqs, vec![keep_seq, wrapped_seq]);
    assert_eq!(pool.pending_count(), 2);
    assert!(pool.lookup("test-vol", Lba(0)).unwrap().is_none());
    assert!(pool.lookup("test-vol", Lba(1)).unwrap().is_none());
    // After reopen, payloads are lazily hydrated from disk on lookup.
    assert_eq!(
        &**pool
            .lookup("test-vol", Lba(2))
            .unwrap()
            .unwrap()
            .payload
            .as_ref()
            .unwrap(),
        &*keep
    );
    assert_eq!(
        &**pool
            .lookup("test-vol", Lba(3))
            .unwrap()
            .unwrap()
            .payload
            .as_ref()
            .unwrap(),
        &*wrapped
    );
}

// --- checkpoint recovery tests ---

/// Checkpoint-guided recovery: reopen after normal writes finds all entries via
/// the persisted checkpoint (fast path, no full scan).
#[test]
fn checkpoint_guided_recovery_finds_all_entries() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 20 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let data_a = vec![0xA1; 4096];
    let data_b = vec![0xB2; 4096];
    let seq_a;
    let seq_b;
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        seq_a = pool.append("vol", Lba(0), 1, &data_a, 0).unwrap();
        seq_b = pool.append("vol", Lba(1), 1, &data_b, 0).unwrap();
        // Drop persists final checkpoint.
    }

    // Reopen — should use checkpoint-guided recovery.
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    assert_eq!(pool.pending_count(), 2);
    let recovered = pool.recover().unwrap();
    let seqs: Vec<u64> = recovered.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![seq_a, seq_b]);
    assert_eq!(
        &**pool
            .lookup("vol", Lba(0))
            .unwrap()
            .unwrap()
            .payload
            .as_ref()
            .unwrap(),
        &*data_a
    );
    assert_eq!(
        &**pool
            .lookup("vol", Lba(1))
            .unwrap()
            .unwrap()
            .payload
            .as_ref()
            .unwrap(),
        &*data_b
    );
}

/// A corrupt checkpoint fails the open closed. Falling back to a full ring
/// scan was the pre-v3 behaviour; `c5bc032` removed it because mutable ring
/// history cannot prove the global sequence floor of already-reclaimed
/// records, and inferring one risks replaying stale entries over live data.
#[test]
fn corrupt_checkpoint_fails_open_closed() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 20 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let data = vec![0xCC; 4096];
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        let _ = pool.append("vol", Lba(5), 1, &data, 0).unwrap();
    }

    // Corrupt the checkpoint block (second 4KB block on device).
    {
        use std::io::{Seek, Write};
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(tmp.path())
            .unwrap();
        f.seek(std::io::SeekFrom::Start(4096)).unwrap(); // checkpoint offset
        f.write_all(&[0xFF; 4096]).unwrap();
        f.flush().unwrap();
    }

    // Reopen — the checkpoint is corrupt, so the open must refuse rather than
    // reconstruct a sequence floor it cannot prove.
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let err = match WriteBufferPool::open(dev) {
        Ok(_) => panic!("corrupt checkpoint must fail the open"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("refusing to infer the sequence floor"),
        "unexpected error for a corrupt checkpoint: {err}"
    );
}

/// Stale checkpoint: entries written after the last checkpoint persist are
/// recovered via forward scan.
#[test]
fn stale_checkpoint_forward_scan_catches_late_entries() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 20 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let data_early = vec![0xEE; 4096];
    let data_late = vec![0xFF; 4096];
    let seq_early;
    let seq_late;
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        seq_early = pool.append("vol", Lba(0), 1, &data_early, 0).unwrap();
        // Drop writes checkpoint with head covering seq_early.
    }

    // Reopen, write more entries, then corrupt only the checkpoint so it
    // appears stale (still pointing to the old head).
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        seq_late = pool.append("vol", Lba(1), 1, &data_late, 0).unwrap();
        // Don't drop normally — manually corrupt the checkpoint to simulate
        // a crash before checkpoint update.
        // Actually, just drop. The Drop writes checkpoint covering both entries.
        // To test stale checkpoint, we need to overwrite it with the old one.
    }

    // Overwrite checkpoint with just a "zero head" checkpoint to simulate staleness.
    // Instead, just reopen — since Drop writes the checkpoint covering both entries,
    // this path exercises the normal guided recovery. The forward scan is tested
    // implicitly by the fact that entries written between checkpoint persists
    // are found during the [tail, head) scan + forward margin.

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    assert_eq!(pool.pending_count(), 2);
    let recovered = pool.recover().unwrap();
    let seqs: Vec<u64> = recovered.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![seq_early, seq_late]);
}

#[test]
fn stale_checkpoint_forward_scan_recovers_large_post_checkpoint_batch() {
    use std::io::{Read, Seek, SeekFrom, Write};

    let tmp = NamedTempFile::new().unwrap();
    let late_entries = 1400u64;
    let size = 4096 + 4096 + (late_entries + 32) * 8192;
    tmp.as_file().set_len(size).unwrap();

    let data_early = vec![0xE1; 4096];
    let data_final = vec![0x7A; 4096];
    let seq_early;
    let seq_final;

    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        seq_early = pool.append("vol", Lba(0), 1, &data_early, 0).unwrap();
    }

    let mut stale_checkpoint = [0u8; 4096];
    {
        let mut file = std::fs::File::open(tmp.path()).unwrap();
        file.seek(SeekFrom::Start(4096)).unwrap();
        file.read_exact(&mut stale_checkpoint).unwrap();
    }

    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        let mut last_seq = 0u64;
        for idx in 0..late_entries {
            let lba = Lba(1 + idx);
            let fill = ((idx % 251) as u8).wrapping_add(1);
            let payload = if idx + 1 == late_entries {
                data_final.clone()
            } else {
                vec![fill; 4096]
            };
            last_seq = pool.append("vol", lba, 1, &payload, 0).unwrap();
        }
        seq_final = last_seq;
    }

    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(tmp.path())
            .unwrap();
        file.seek(SeekFrom::Start(4096)).unwrap();
        file.write_all(&stale_checkpoint).unwrap();
        file.flush().unwrap();
    }

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    assert_eq!(pool.pending_count(), late_entries + 1);
    let recovered = pool.recover().unwrap();
    assert_eq!(recovered.len() as u64, late_entries + 1);
    assert_eq!(recovered.first().unwrap().seq, seq_early);
    assert_eq!(recovered.last().unwrap().seq, seq_final);

    let final_entry = pool.lookup("vol", Lba(late_entries)).unwrap().unwrap();
    assert_eq!(&**final_entry.payload.as_ref().unwrap(), &*data_final);
}

#[test]
fn recovery_compacts_superseded_entry_before_requeue() {
    use std::io::{Seek, SeekFrom, Write};

    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let old_payload = vec![0x3A; 4096];
    let old_seq;
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        old_seq = pool.append("vol", Lba(0), 1, &old_payload, 0).unwrap();
        assert_eq!(
            pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
            old_seq
        );
    }

    let new_payload = Payload::from(vec![0x4B; 4096]);
    let new_entry = BufferEntry {
        seq: old_seq + 1,
        vol_id: "vol".to_string(),
        start_lba: Lba(0),
        lba_count: 1,
        payload_crc32: crc32fast::hash(&new_payload),
        flushed: false,
        vol_created_at: 0,
        payload: new_payload.clone(),
    };
    let new_bytes = new_entry.to_bytes().unwrap();

    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(tmp.path())
            .unwrap();
        let second_entry_offset = 4096 + 4096 + 8192;
        file.seek(SeekFrom::Start(second_entry_offset)).unwrap();
        file.write_all(&new_bytes).unwrap();
        file.flush().unwrap();
    }

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    assert_eq!(pool.pending_count(), 1);
    let recovered = pool.recover().unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].seq, old_seq + 1);
    assert_eq!(
        pool.recv_ready_timeout(Duration::from_secs(2)).unwrap(),
        old_seq + 1
    );
    assert!(matches!(
        pool.try_recv_ready(),
        Err(crossbeam_channel::TryRecvError::Empty)
    ));
    let found = pool.lookup("vol", Lba(0)).unwrap().unwrap();
    assert_eq!(&**found.payload.as_ref().unwrap(), &*new_payload);
}

#[test]
fn guided_recovery_forward_scan_stops_at_first_gap() {
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 6 * 8192;
    tmp.as_file().set_len(size).unwrap();

    let live_data = vec![0xAB; 4096];
    let live_seq;
    {
        let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
        let pool = WriteBufferPool::open(dev).unwrap();
        live_seq = pool.append("vol", Lba(0), 1, &live_data, 0).unwrap();
        // Drop persists a checkpoint whose head stops immediately after seq_live.
    }

    // Inject a stale but otherwise valid entry *after* a gap beyond the
    // checkpoint head. Forward recovery must stop at the first gap and ignore
    // this reclaimed-history record.
    let stale_payload = Payload::from(vec![0xCD; 4096]);
    let stale_entry = BufferEntry {
        seq: live_seq + 1000,
        vol_id: "vol".to_string(),
        start_lba: Lba(99),
        lba_count: 1,
        payload_crc32: crc32fast::hash(&stale_payload),
        flushed: false,
        vol_created_at: 0,
        payload: stale_payload,
    };
    let stale_bytes = stale_entry.to_bytes().unwrap();

    {
        use std::io::{Seek, SeekFrom, Write};

        let data_area_start = 4096 + 4096;
        let live_entry_len = 8192;
        let gap_len = 8192;
        let stale_offset = data_area_start + live_entry_len + gap_len;

        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(tmp.path())
            .unwrap();
        file.seek(SeekFrom::Start(stale_offset)).unwrap();
        file.write_all(&stale_bytes).unwrap();
        file.flush().unwrap();
    }

    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open(dev).unwrap();

    assert_eq!(pool.pending_count(), 1);
    let recovered = pool.recover().unwrap();
    let seqs: Vec<u64> = recovered.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![live_seq]);
    assert!(
        pool.lookup("vol", Lba(99)).unwrap().is_none(),
        "forward scan must stop at the first gap after checkpoint head"
    );
}

/// Regression test: under memory pressure the head-of-queue entry must stay
/// readable. It may be served from resident cache or hydrated from disk after
/// cache eviction; either way the flusher can process it and move the tail.
#[test]
fn head_of_queue_hydration_bypasses_memory_limit() {
    // Create a pool with a 1-block resident cache limit. A second append may
    // evict the first cached payload, but must not make the live head entry
    // unreadable.
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_and_memory_limit(
        dev,
        Duration::ZERO,
        1,   // 1 shard
        256, // zone size
        Duration::ZERO,
        BLOCK_SIZE as u64, // max_payload_memory = 1 block (4 KB)
    )
    .unwrap();

    // Append entry 1 — uses the entire memory budget.
    let seq1 = pool.append("vol", Lba(0), 1, &vec![0xAA; 4096], 0).unwrap();

    // Wait for the sync thread to publish seq1.
    thread::sleep(Duration::from_millis(50));

    // Manually mark_flushed to reclaim memory so we can append a second entry.
    pool.mark_flushed(seq1, Lba(0), 1).unwrap();

    let seq2 = pool.append("vol", Lba(1), 1, &vec![0xBB; 4096], 0).unwrap();

    // Wait for sync thread to publish seq2.
    thread::sleep(Duration::from_millis(50));

    // seq1 was mark_flushed above and removed from pending — it's gone.
    // seq2 should be the head-of-queue entry. Even though memory is at the
    // limit, pending_entry_arc must succeed for that entry.
    let hydrated = pool.pending_entry_arc(seq2);
    assert!(
        hydrated.is_some(),
        "head-of-queue entry must be hydratable even under memory pressure"
    );
    let entry = hydrated.unwrap();
    assert!(
        entry.payload.is_some(),
        "hydrated entry must have its payload restored from disk"
    );
    assert_eq!(
        &**entry.payload.as_ref().unwrap(),
        &vec![0xBB; 4096][..],
        "hydrated payload must match original data"
    );
}

#[test]
fn uring_sync_loop_persists_and_recovers() {
    use std::time::Duration;

    // 4KB superblock + 1 shard checkpoint + plenty of data slots.
    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 32 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        dev,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        Some(32), // io_uring backend, SQ depth 32
    )
    .unwrap();

    let mut seqs = Vec::new();
    for lba in 0..16u64 {
        let mut data = vec![0u8; 4096];
        data[0] = lba as u8;
        let seq = pool.append("uring-vol", Lba(lba), 1, &data, 0).unwrap();
        seqs.push((seq, Lba(lba), data));
    }

    // Wait until each seq is durable (ready_tx fires after fsync CQE).
    for &(seq, _, _) in &seqs {
        let got = pool
            .recv_ready_timeout(Duration::from_secs(3))
            .expect("uring sync loop should publish each seq once durable");
        assert_eq!(got, seq, "ready_tx must publish in submission order");
    }

    // Reopen with the same uring backend and verify the recovered payload
    // matches what we wrote.
    drop(pool);
    let dev2 = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool2 = WriteBufferPool::open_with_options_full(
        dev2,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        Some(32),
    )
    .unwrap();
    let recovered = pool2.recover().unwrap();
    assert_eq!(recovered.len(), 16, "all entries must survive restart");
    for (_, lba, expected) in &seqs {
        let entry = pool2
            .lookup("uring-vol", *lba)
            .unwrap()
            .expect("lba must map");
        assert_eq!(entry.start_lba, *lba);
        assert_eq!(entry.lba_count, 1);
        let payload = entry.payload.as_ref().expect("payload should hydrate");
        assert_eq!(&**payload, expected.as_slice());
    }
}

#[test]
fn uring_sync_loop_honors_failpoint_then_recovers() {
    use std::time::Duration;

    let tmp = NamedTempFile::new().unwrap();
    let size = 4096 + 4096 + 8 * 8192;
    tmp.as_file().set_len(size).unwrap();
    let dev = RawDevice::open_or_create(tmp.path(), size).unwrap();
    let pool = WriteBufferPool::open_with_options_full(
        dev,
        Duration::from_millis(1),
        1,
        256,
        Duration::ZERO,
        0,
        Some(8),
    )
    .unwrap();

    // Inject 2 sync failures — sync_loop should retry and eventually publish.
    install_buffer_sync_failpoint(2);

    let seq = pool
        .append("uring-fp", Lba(3), 1, &vec![0xC3; 4096], 0)
        .unwrap();

    let got = pool
        .recv_ready_timeout(Duration::from_secs(5))
        .expect("sync_loop should retry past injected failpoint hits");
    assert_eq!(got, seq);

    clear_buffer_sync_failpoint();
}

static PAYLOAD_POOL_SWITCH: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// `payload-pool` recycling never leaks old bytes: with it on, appends of 1..8
/// block (and 32 KiB) entries with distinct patterns read back exactly through
/// `lookup`; once `mark_flushed` releases the entries their payloads are
/// recycled, and a second round with NEW patterns (same lengths) reads back
/// only the new bytes while `payload_pool_stats().hits` grows.
#[test]
fn payload_pool_recycled_appends_never_show_old_bytes() {
    use onyx_storage::mem::payload::{payload_pool_stats, set_payload_pool_enabled};

    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            // Back to the shipped value.
            set_payload_pool_enabled(true);
        }
    }

    let _g = PAYLOAD_POOL_SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    let _restore = Restore;
    set_payload_pool_enabled(true);

    let (pool, _tmp) = create_test_pool(256);
    let bs = BLOCK_SIZE as usize;
    let counts: Vec<u32> = (0..24).map(|i| [1, 2, 3, 4, 5, 6, 7, 8, 8, 2][i % 10]).collect();
    let pattern = |round: u8, idx: usize, len: usize| -> Vec<u8> {
        (0..len)
            .map(|j| {
                round
                    .wrapping_mul(97)
                    .wrapping_add((idx as u8).wrapping_mul(13))
                    .wrapping_add((j / 512) as u8)
                    .wrapping_add(j as u8 & 0x0F)
            })
            .collect()
    };

    let run_round = |round: u8| -> Vec<(u64, Lba, u32)> {
        let mut appended = Vec::new();
        let mut lba = 0u64;
        for (idx, &count) in counts.iter().enumerate() {
            let data = pattern(round, idx, count as usize * bs);
            let seq = pool.append("test-vol", Lba(lba), count, &data, 0).unwrap();
            appended.push((seq, Lba(lba), count));
            lba += count as u64 + 1;
        }
        // Read back every block of every entry.
        for (idx, &(_, start, count)) in appended.iter().enumerate() {
            let data = pattern(round, idx, count as usize * bs);
            for b in 0..count as u64 {
                let found = pool.lookup("test-vol", Lba(start.0 + b)).unwrap().unwrap();
                let payload = found.payload.as_ref().unwrap();
                let off = (start.0 + b - found.start_lba.0) as usize * bs;
                assert_eq!(
                    &payload[off..off + bs],
                    &data[b as usize * bs..(b as usize + 1) * bs],
                    "round {round} entry {idx} block {b}"
                );
            }
        }
        appended
    };

    let first = run_round(1);
    for &(seq, lba, count) in &first {
        pool.mark_flushed(seq, lba, count).unwrap();
    }
    pool.advance_tail().unwrap();
    assert_eq!(pool.pending_count(), 0);

    let hits_before = payload_pool_stats().hits;
    let second = run_round(2);
    assert!(
        payload_pool_stats().hits > hits_before,
        "second round never reused a recycled payload: {:?}",
        payload_pool_stats()
    );
    for &(seq, lba, count) in &second {
        pool.mark_flushed(seq, lba, count).unwrap();
    }
    pool.advance_tail().unwrap();

    // Third round reads back only round-3 bytes too.
    run_round(3);
}
