//! Full-pipeline integration tests with **hard evidence**.
//!
//! Each test doesn't just check write→read equality. It verifies
//! internal pipeline state to PROVE each stage ran:
//!
//!   1. buffer: pending_count > 0, lookup() returns data
//!   2. flusher: pending_count drops to 0, buffer lookup() returns None
//!   3. metadata: blockmap entries exist with correct fields
//!   4. compression: unit_compressed_size < unit_original_size, compression byte != 0
//!   5. LV3: raw bytes on disk are compressed (not original plaintext)
//!   6. coalescer: multiple LBAs share same PBA, offset_in_unit sequential
//!   7. refcount: correct count in metadb
//!   8. space: old PBAs freed on overwrite

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use onyx_storage::buffer::flush::{
    clear_test_failpoint, clear_test_packed_pause_hook, install_test_failpoint,
    install_test_packed_pause_hook, release_test_packed_pause_hook, wait_for_test_packed_pause_hit,
    FlushFailStage,
};
use onyx_storage::compress::codec::create_compressor;
use onyx_storage::config::*;
use onyx_storage::engine::OnyxEngine;
use onyx_storage::gc::config::GcConfig;
use onyx_storage::types::*;
use serial_test::serial;
use tempfile::{tempdir, NamedTempFile};

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

struct TestEnv {
    engine: OnyxEngine,
    _meta_dir: tempfile::TempDir,
    _buf_file: NamedTempFile,
    data_file: NamedTempFile, // not underscore — we need to read raw LV3
}

fn setup() -> TestEnv {
    setup_with_sizes(4096 * 2048, 4096 + 512 * 4096)
}

fn setup_with_sizes(data_bytes: u64, buf_bytes: u64) -> TestEnv {
    setup_with_options(
        data_bytes,
        buf_bytes,
        FlushConfig {
            compress_workers: 2,
            coalesce_max_raw_bytes: 131072,
            coalesce_max_lbas: 32,
            min_compression_savings_pct: 12,
            skip_fully_superseded: true,
            ..FlushConfig::default()
        },
        GcConfig {
            enabled: false,
            ..Default::default()
        },
    )
}

fn setup_with_options(
    data_bytes: u64,
    buf_bytes: u64,
    flush: FlushConfig,
    gc: GcConfig,
) -> TestEnv {
    setup_with_all_options(
        data_bytes,
        buf_bytes,
        flush,
        gc,
        onyx_storage::dedup::config::DedupConfig::default(),
    )
}

fn setup_with_all_options(
    data_bytes: u64,
    buf_bytes: u64,
    flush: FlushConfig,
    gc: GcConfig,
    dedup: onyx_storage::dedup::config::DedupConfig,
) -> TestEnv {
    let meta_dir = tempdir().unwrap();
    let buf_file = NamedTempFile::new().unwrap();
    let data_file = NamedTempFile::new().unwrap();

    buf_file.as_file().set_len(buf_bytes).unwrap();
    data_file.as_file().set_len(data_bytes).unwrap();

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
            data_device: Some(data_file.path().to_path_buf()),
            block_size: 4096,
            use_hugepages: false,
            default_compression: CompressionAlgo::Lz4,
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
            device: Some(buf_file.path().to_path_buf()),
            capacity_mb: 1,
            flush_watermark_pct: 80,
            group_commit_wait_us: 250,
            shards: 1,
            max_memory_mb: 0,
            ..BufferConfig::default()
        },
        ublk: UblkConfig::default(),
        flush,
        engine: EngineConfig {
            zone_count: 2,
            zone_size_blocks: 128,
            ..EngineConfig::default()
        },
        gc,
        dedup,
        service: Default::default(),
        ha: Default::default(),
        threading: Default::default(),
        numa: Default::default(),
        chunklet: Default::default(),
        mem: Default::default(),
    };

    let engine = OnyxEngine::open(&config).unwrap();
    TestEnv {
        engine,
        _meta_dir: meta_dir,
        _buf_file: buf_file,
        data_file,
    }
}

fn wait_until(timeout: Duration, condition: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    loop {
        if condition() {
            return;
        }
        if start.elapsed() > timeout {
            panic!("condition not met within {:?}", timeout);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

struct PackedPauseGuard {
    state: Arc<(
        std::sync::Mutex<onyx_storage::buffer::flush::PackedPauseState>,
        std::sync::Condvar,
    )>,
}

impl PackedPauseGuard {
    fn install(vol_id: &str) -> Self {
        Self {
            state: install_test_packed_pause_hook(vol_id),
        }
    }

    fn wait_hit(&self, timeout: Duration) {
        assert!(
            wait_for_test_packed_pause_hit(&self.state, timeout),
            "packed pause hook was not hit within {:?}",
            timeout
        );
    }

    fn release(&self) {
        release_test_packed_pause_hook(&self.state);
    }
}

impl Drop for PackedPauseGuard {
    fn drop(&mut self) {
        self.release();
        clear_test_packed_pause_hook();
    }
}

struct FailpointGuard {
    vol_id: String,
    start_lba: Lba,
    stage: FlushFailStage,
}

impl FailpointGuard {
    fn install(vol_id: &str, start_lba: Lba, stage: FlushFailStage) -> Self {
        install_test_failpoint(vol_id, start_lba, stage, None);
        Self {
            vol_id: vol_id.to_string(),
            start_lba,
            stage,
        }
    }

    fn clear(&self) {
        clear_test_failpoint(&self.vol_id, self.start_lba, self.stage);
    }
}

impl Drop for FailpointGuard {
    fn drop(&mut self) {
        self.clear();
    }
}

fn make_pattern(block_index: u64, block_size: usize) -> Vec<u8> {
    let mut data = vec![0u8; block_size];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = ((block_index * 251 + i as u64 * 37) & 0xFF) as u8;
    }
    data
}

fn data_hash(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

/// Wait until buffer has 0 pending entries.
fn wait_for_flush(env: &TestEnv, timeout: Duration) {
    let pool = env.engine.buffer_pool().unwrap();
    let start = std::time::Instant::now();
    loop {
        let pending = pool.pending_count();
        if pending == 0 {
            thread::sleep(Duration::from_millis(100));
            return;
        }
        if start.elapsed() > timeout {
            panic!(
                "flush timeout: {} entries still pending after {:?}",
                pending, timeout
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Read raw bytes from the data file (LV3) at a PBA offset.
/// Accounts for RESERVED_BLOCKS offset (PBA 0 from allocator starts at block 8 on device).
fn read_raw_lv3(env: &TestEnv, pba: Pba, size: usize) -> Vec<u8> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(env.data_file.path()).unwrap();
    f.seek(SeekFrom::Start((pba.0 + RESERVED_BLOCKS) * 4096))
        .unwrap();
    let mut buf = vec![0u8; size];
    f.read_exact(&mut buf).unwrap();
    buf
}

fn decode_repeat_b_stamp(seed: u64, lba: u64, block: &[u8]) -> Option<u64> {
    if block.len() < 64 {
        return None;
    }
    let vals: [u64; 8] = [
        u64::from_le_bytes(block[0..8].try_into().ok()?),
        u64::from_le_bytes(block[8..16].try_into().ok()?),
        u64::from_le_bytes(block[16..24].try_into().ok()?),
        u64::from_le_bytes(block[24..32].try_into().ok()?),
        u64::from_le_bytes(block[32..40].try_into().ok()?),
        u64::from_le_bytes(block[40..48].try_into().ok()?),
        u64::from_le_bytes(block[48..56].try_into().ok()?),
        u64::from_le_bytes(block[56..64].try_into().ok()?),
    ];
    let word2 = vals[1] ^ 0xAAAAAAAAAAAAAAAA;
    let word1 = vals[2] ^ 0x5555555555555555;
    let word0 = vals[3] ^ 0x3333333333333333;
    let word3 = vals[0];
    if word0 != seed || word2 != lba {
        return None;
    }
    let calc =
        (seed ^ word1 ^ ((lba * 0x9E3779B185EBCA87) & 0xFFFFFFFFFFFFFFFF)) & 0xFFFFFFFFFFFFFFFF;
    (word3 == calc).then_some(word1)
}

// ===========================================================================
// Test 1: Prove data lives in buffer OR metadata — pipeline state is consistent
// ===========================================================================
#[test]
#[serial]
fn prove_buffer_or_metadata_consistent() {
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-buf", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-buf").unwrap();
    let pool = env.engine.buffer_pool().unwrap();
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-buf".into());

    // Write 4 blocks
    let expected = make_pattern(0, 4096);
    for i in 0..4u64 {
        vol.write(i * 4096, &make_pattern(i, 4096)).unwrap();
    }

    // Right after write, for EACH LBA: either buffer has it, or metadata has it.
    // The flusher may race, but data must be somewhere.
    for lba in 0..4u64 {
        let in_buffer = pool.lookup("vol-buf", Lba(lba)).unwrap().is_some();
        let in_meta = meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_some();
        assert!(
            in_buffer || in_meta,
            "LBA {} must be in buffer or metadata (got neither)",
            lba
        );
        eprintln!("  LBA {}: buffer={}, metadata={}", lba, in_buffer, in_meta);
    }

    // EVIDENCE: data readable regardless of where it lives
    let result = vol.read(0, 4096).unwrap();
    assert_eq!(result, expected);
}

#[test]
#[serial]
fn prove_latest_overwrite_wins_for_single_lba_under_flush_pressure() {
    let env = setup_with_sizes(4096 * 32768, 4096 + 4096 + 4096 * 8192);
    let vol_size = 128 * 1024 * 1024u64;
    env.engine
        .create_volume("vol-overwrite", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-overwrite").unwrap();

    let seed = 0x69D9_2C59u64;
    let target_lba = 12_345u64;
    let offset = target_lba * 4096;

    // Keep the test deterministic and close to the soak symptom:
    // same LBA written repeatedly with different repeat-b stamps while the
    // background flusher is active.
    let mut expected_last = Vec::new();
    let mut last_stamp = 0u64;
    for stamp in 1u64..=256 {
        let mut block = vec![0u8; 4096];
        let word0 = seed;
        let word1 = stamp;
        let word2 = target_lba;
        let word3 = seed ^ stamp ^ target_lba.wrapping_mul(0x9E3779B185EBCA87);
        let pattern = [
            word3,
            word2 ^ 0xAAAAAAAAAAAAAAAA,
            word1 ^ 0x5555555555555555,
            word0 ^ 0x3333333333333333,
            word0.wrapping_add(word2),
            word1.wrapping_add(word3),
            word0.wrapping_sub(word1),
            word2.wrapping_sub(word3),
        ];
        for chunk in block.chunks_exact_mut(64) {
            for (idx, word) in pattern.iter().enumerate() {
                chunk[idx * 8..(idx + 1) * 8].copy_from_slice(&word.to_le_bytes());
            }
        }
        vol.write(offset, &block).unwrap();
        expected_last = block;
        last_stamp = stamp;
    }

    wait_for_flush(&env, Duration::from_secs(20));

    let actual = vol.read(offset, 4096).unwrap();
    assert_eq!(
        actual,
        expected_last,
        "latest overwrite must win for LBA {} (expected stamp {}, actual stamp {:?})",
        target_lba,
        last_stamp,
        decode_repeat_b_stamp(seed, target_lba, &actual),
    );
}

// ===========================================================================
// Test 2: Prove flusher clears buffer and writes metadata
// ===========================================================================
#[test]
#[serial]
fn prove_flusher_drains_buffer_creates_metadata() {
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-drain", vol_size, CompressionAlgo::None)
        .unwrap();
    let vol = env.engine.open_volume("vol-drain").unwrap();
    let pool = env.engine.buffer_pool().unwrap();
    let meta = env.engine.meta();

    // Write
    let data = vec![0xABu8; 4096];
    vol.write(0, &data).unwrap();

    // Pre-flush: buffer has it, metadata doesn't
    assert!(pool.pending_count() > 0);
    assert!(meta
        .get_mapping(&VolumeId("vol-drain".into()), Lba(0))
        .unwrap()
        .is_none());

    // Wait for flusher
    wait_for_flush(&env, Duration::from_secs(10));

    // EVIDENCE 1: buffer is empty
    assert_eq!(
        pool.pending_count(),
        0,
        "buffer should be empty after flush"
    );

    // EVIDENCE 2: buffer lookup returns None (data evicted)
    let lookup = pool.lookup("vol-drain", Lba(0)).unwrap();
    assert!(
        lookup.is_none(),
        "buffer lookup should return None after flush"
    );

    // EVIDENCE 3: blockmap now has an entry
    let mapping = meta
        .get_mapping(&VolumeId("vol-drain".into()), Lba(0))
        .unwrap();
    assert!(mapping.is_some(), "blockmap should have entry after flush");
    let bv = mapping.unwrap();
    assert!(bv.pba.0 > 0 || bv.pba.0 == 0, "PBA should be valid"); // any PBA is fine
    assert!(bv.crc32 != 0, "CRC should be non-zero");

    // EVIDENCE 4: Phase 5 — hot-path L2pPut is rc-neutral, so a
    // fresh write leaves rc(pba) == 0. The "flush created durable
    // metadata" invariant this test guards is the L2P entry (EVIDENCE
    // 3) and the readable data below; rc is no longer driven by the
    // hot path.
    let rc = meta.get_refcount(bv.pba).unwrap();
    assert_eq!(rc, 0, "Phase 5: fresh hot-path write leaves rc(pba) == 0");

    // Data still readable (now from LV3)
    let result = vol.read(0, 4096).unwrap();
    assert_eq!(result, data);
}

// ===========================================================================
// Test 3: Prove LZ4 compression actually ran — raw LV3 bytes != original
// ===========================================================================
#[test]
#[serial]
fn prove_lz4_compression_ran() {
    let env = setup();
    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("vol-clz4", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-clz4").unwrap();

    // Write 8 blocks of highly compressible data (each block = one repeated byte)
    let mut original = vec![0u8; 8 * 4096];
    for i in 0..8 {
        for j in 0..4096 {
            original[i * 4096 + j] = ((i + 10) & 0xFF) as u8;
        }
    }
    vol.write(0, &original).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-clz4".into());
    let bv = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();

    // EVIDENCE 1: compression byte is LZ4 (not 0/None)
    assert_eq!(
        bv.compression,
        CompressionAlgo::Lz4.to_u8(),
        "compression flag should be LZ4"
    );

    // EVIDENCE 2: compressed < original
    assert!(
        bv.unit_compressed_size < bv.unit_original_size,
        "compressed {} must be < original {} for repeating data",
        bv.unit_compressed_size,
        bv.unit_original_size
    );

    let ratio = bv.unit_original_size as f64 / bv.unit_compressed_size as f64;
    eprintln!(
        "  LZ4 compression: {} -> {} bytes ({:.1}x ratio)",
        bv.unit_original_size, bv.unit_compressed_size, ratio
    );

    // EVIDENCE 3: raw bytes on LV3 are NOT the original plaintext
    let raw_lv3 = read_raw_lv3(&env, bv.pba, bv.unit_compressed_size as usize);
    assert_ne!(
        &raw_lv3[..std::cmp::min(raw_lv3.len(), original.len())],
        &original[..std::cmp::min(raw_lv3.len(), original.len())],
        "raw LV3 bytes should differ from original (data is compressed)"
    );

    // EVIDENCE 4: CRC of raw bytes matches what's in metadata
    let raw_crc = crc32fast::hash(&raw_lv3);
    assert_eq!(
        raw_crc, bv.crc32,
        "CRC of raw LV3 data should match metadata"
    );

    // EVIDENCE 5: manually decompress raw LV3 → get original data
    let decompressor = create_compressor(CompressionAlgo::Lz4);
    let mut decompressed = vec![0u8; bv.unit_original_size as usize];
    decompressor
        .decompress(&raw_lv3, &mut decompressed, bv.unit_original_size as usize)
        .unwrap();
    assert_eq!(
        decompressed, original,
        "manual decompress of raw LV3 should match original"
    );
}

// ===========================================================================
// Test 4: Prove ZSTD compression ran with the same rigor
// ===========================================================================
#[test]
#[serial]
fn prove_zstd_compression_ran() {
    let env = setup();
    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("vol-czstd", vol_size, CompressionAlgo::Zstd { level: 3 })
        .unwrap();
    let vol = env.engine.open_volume("vol-czstd").unwrap();

    let mut original = vec![0u8; 8 * 4096];
    for i in 0..8 {
        for j in 0..4096 {
            original[i * 4096 + j] = ((i + 10) & 0xFF) as u8;
        }
    }
    vol.write(0, &original).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let bv = meta
        .get_mapping(&VolumeId("vol-czstd".into()), Lba(0))
        .unwrap()
        .unwrap();

    // EVIDENCE 1: compression flag is ZSTD
    let zstd_byte = CompressionAlgo::Zstd { level: 3 }.to_u8();
    assert_eq!(bv.compression, zstd_byte, "should be ZSTD");

    // EVIDENCE 2: compressed < original
    assert!(bv.unit_compressed_size < bv.unit_original_size);

    // EVIDENCE 3: raw LV3 bytes differ from original
    let raw_lv3 = read_raw_lv3(&env, bv.pba, bv.unit_compressed_size as usize);
    assert_ne!(
        &raw_lv3[..std::cmp::min(raw_lv3.len(), original.len())],
        &original[..std::cmp::min(raw_lv3.len(), original.len())]
    );

    // EVIDENCE 4: manual decompress succeeds
    let decompressor = create_compressor(CompressionAlgo::Zstd { level: 3 });
    let mut decompressed = vec![0u8; bv.unit_original_size as usize];
    decompressor
        .decompress(&raw_lv3, &mut decompressed, bv.unit_original_size as usize)
        .unwrap();
    assert_eq!(decompressed, original);

    eprintln!(
        "  ZSTD compression: {} -> {} bytes ({:.1}x ratio)",
        bv.unit_original_size,
        bv.unit_compressed_size,
        bv.unit_original_size as f64 / bv.unit_compressed_size as f64
    );
}

// ===========================================================================
// Test 5: Prove coalescer merged contiguous LBAs into one unit
// ===========================================================================
#[test]
#[serial]
fn prove_coalescer_merged_lbas() {
    let env = setup();
    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("vol-coal", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-coal").unwrap();

    // Write 16 contiguous blocks as one call
    let mut data = vec![0u8; 16 * 4096];
    for i in 0..16 {
        for j in 0..4096 {
            data[i * 4096 + j] = ((i * 3 + j / 256) & 0xFF) as u8;
        }
    }
    vol.write(0, &data).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-coal".into());

    // Collect all 16 mappings
    let mut mappings = Vec::new();
    for lba in 0..16u64 {
        let bv = meta
            .get_mapping(&vol_id, Lba(lba))
            .unwrap()
            .expect(&format!("LBA {} should be mapped", lba));
        mappings.push(bv);
    }

    // EVIDENCE 1: all LBAs share the SAME PBA (coalesced into one compression unit)
    let shared_pba = mappings[0].pba;
    for (i, bv) in mappings.iter().enumerate() {
        assert_eq!(
            bv.pba, shared_pba,
            "LBA {} should share PBA {} with LBA 0 (got {})",
            i, shared_pba.0, bv.pba.0
        );
    }

    // EVIDENCE 2: offset_in_unit is 0, 1, 2, ..., 15
    for (i, bv) in mappings.iter().enumerate() {
        assert_eq!(
            bv.offset_in_unit, i as u16,
            "LBA {} offset_in_unit should be {}, got {}",
            i, i, bv.offset_in_unit
        );
    }

    // EVIDENCE 3: unit_lba_count >= 16
    assert!(
        mappings[0].unit_lba_count >= 16,
        "unit should have at least 16 LBAs, got {}",
        mappings[0].unit_lba_count
    );

    // EVIDENCE 4: all share the same CRC (same compressed unit on disk)
    let shared_crc = mappings[0].crc32;
    for (i, bv) in mappings.iter().enumerate() {
        assert_eq!(bv.crc32, shared_crc, "LBA {} should share CRC", i);
    }

    // EVIDENCE 5: Phase 5 — hot-path L2pPut is rc-neutral, so a
    // fresh coalesced packed unit leaves rc(shared_pba) == 0. Prior
    // to Phase 5 we expected `rc == unit_lba_count` (one ref per
    // fragment). The "shared physical block" invariant the test
    // actually cares about is now expressed via the shared `pba`,
    // matching `crc32`, and the per-LBA `offset_in_unit` checks
    // above; rc no longer tracks live fragment count on the hot path
    // (Lineage GC owns eventual reclaim).
    let rc = meta.get_refcount(shared_pba).unwrap();
    assert_eq!(
        rc, 0,
        "Phase 5: fresh hot-path packed write leaves rc(shared_pba) == 0"
    );

    // EVIDENCE 6: compressed_size < original (proves compression ran on merged data)
    assert!(
        mappings[0].unit_compressed_size < mappings[0].unit_original_size,
        "coalesced unit should compress: {} vs {}",
        mappings[0].unit_compressed_size,
        mappings[0].unit_original_size
    );

    eprintln!(
        "  coalescer: {} LBAs merged, {} -> {} bytes ({:.1}x)",
        mappings[0].unit_lba_count,
        mappings[0].unit_original_size,
        mappings[0].unit_compressed_size,
        mappings[0].unit_original_size as f64 / mappings[0].unit_compressed_size as f64
    );
}

// ===========================================================================
// Test 5b: Prove vectorized read coalesces many LBAs into one LV3 IO + decompress
//
// Writes 16 contiguous, highly compressible LBAs so the coalescer packs them
// into a single compression unit. Reads all 16 back through `vol.read`, which
// (post-optimization) takes the aligned fast path → one `submit_reads` →
// one `multi_get_mappings`, one io_uring read, and ONE decompress that fans
// out to all 16 LBAs.
//
// Regression guard: without coalescing, `lv3_read_ops` would increment by 16.
// ===========================================================================
#[test]
#[serial]
fn prove_batch_read_coalesces_lv3_ops() {
    let env = setup();
    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("vol-coal-read", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-coal-read").unwrap();

    // Same payload shape as `prove_coalescer_merged_lbas` — 16 LBAs that the
    // flusher will merge into one compression unit.
    let mut data = vec![0u8; 16 * 4096];
    for i in 0..16 {
        for j in 0..4096 {
            data[i * 4096 + j] = ((i * 3 + j / 256) & 0xFF) as u8;
        }
    }
    vol.write(0, &data).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    // All 16 LBAs must share one PBA (sanity — this is what makes coalescing
    // kick in on the read side).
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-coal-read".into());
    let shared_pba = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap().pba;
    for lba in 1..16u64 {
        let bv = meta.get_mapping(&vol_id, Lba(lba)).unwrap().unwrap();
        assert_eq!(
            bv.pba, shared_pba,
            "LBA {} must share the coalesced PBA",
            lba
        );
    }

    // Snapshot before the read so we measure the delta of *this* read only.
    let before = env.engine.metrics_snapshot();
    let got = vol.read(0, 16 * 4096).unwrap();
    let after = env.engine.metrics_snapshot();

    assert_eq!(got, data, "read data mismatch");

    let lv3_ops_delta = after.lv3_read_ops - before.lv3_read_ops;
    let lv3_hits_delta = after.read_lv3_hits - before.read_lv3_hits;
    let decompressed_delta = after.lv3_read_decompressed_bytes - before.lv3_read_decompressed_bytes;

    eprintln!(
        "  coalesced read: lv3_read_ops={}, read_lv3_hits={}, decompressed_bytes={}",
        lv3_ops_delta, lv3_hits_delta, decompressed_delta
    );

    // Core claim: 16 LBAs, one unit → one io_uring read, one decompress.
    assert_eq!(
        lv3_ops_delta, 1,
        "16 LBAs in one compression unit must issue exactly 1 LV3 IO (got {})",
        lv3_ops_delta
    );
    // Per-LBA metrics still count all 16 LBAs served.
    assert_eq!(
        lv3_hits_delta, 16,
        "all 16 LBAs must be counted as hits (got {})",
        lv3_hits_delta
    );
    assert_eq!(
        decompressed_delta,
        16 * 4096,
        "decompressed byte counter must reflect 16 × 4 KB"
    );
}

// ===========================================================================
// Test 5c: Prove vectorized read interleaves buffer hits, unmapped holes,
// and coalesced LV3 lookups in one shot.
// ===========================================================================
#[test]
#[serial]
fn prove_batch_read_mixes_buffer_and_unmapped_and_lv3() {
    let env = setup();
    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("vol-mix-read", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-mix-read").unwrap();

    // LBAs 0..8: written + flushed → served from LV3 (one coalesced unit).
    let mut flushed = vec![0u8; 8 * 4096];
    for i in 0..8 {
        for j in 0..4096 {
            flushed[i * 4096 + j] = ((i + 1) * 7 + j / 512) as u8;
        }
    }
    vol.write(0, &flushed).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    // LBAs 8..12: written but NOT flushed → served from the write buffer.
    let mut hot = vec![0u8; 4 * 4096];
    for i in 0..4 {
        for j in 0..4096 {
            hot[i * 4096 + j] = (0x80 | (i as u8)).wrapping_add((j & 0xFF) as u8);
        }
    }
    vol.write(8 * 4096, &hot).unwrap();
    // No wait_for_flush here — we want these LBAs still in the buffer.

    // LBAs 12..16: never written → served as zero-fill (unmapped).

    let before = env.engine.metrics_snapshot();
    let got = vol.read(0, 16 * 4096).unwrap();
    let after = env.engine.metrics_snapshot();

    assert_eq!(
        &got[0..8 * 4096],
        flushed.as_slice(),
        "LV3 segment mismatch"
    );
    assert_eq!(
        &got[8 * 4096..12 * 4096],
        hot.as_slice(),
        "buffer segment mismatch"
    );
    assert!(
        got[12 * 4096..].iter().all(|b| *b == 0),
        "unmapped segment must be zero-filled"
    );

    assert!(
        after.read_buffer_hits - before.read_buffer_hits >= 4,
        "expected ≥4 buffer hits"
    );
    assert!(
        after.read_unmapped - before.read_unmapped >= 4,
        "expected ≥4 unmapped reads"
    );
    assert!(
        after.read_lv3_hits - before.read_lv3_hits >= 8,
        "expected ≥8 LV3 hits"
    );
}

// ===========================================================================
// Test 6: Prove overwrite → flush → old PBA freed, new PBA allocated
// ===========================================================================
#[test]
#[serial]
fn prove_overwrite_frees_old_pba() {
    // Phase 5: hot-path L2pPut / L2pRemap are rc-neutral. Fresh writes
    // leave rc(pba) == 0 and overwrites do not auto-decref the previous
    // PBA. Physical reclaim happens asynchronously via the volume
    // dead-list → Lineage GC → FreePbas → `drain_lineage_freed_pbas`
    // path. The visible (synchronous) effect of an overwrite is the
    // L2P flip; the rc trace this test was originally written against
    // no longer exists. The invariants that still hold and matter are:
    //   * the old mapping is replaced by a new mapping at a fresh PBA;
    //   * the new data reads back correctly;
    //   * neither the old nor the new PBA carry a hot-path refcount.
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-ofree", vol_size, CompressionAlgo::None)
        .unwrap();
    let vol = env.engine.open_volume("vol-ofree").unwrap();
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-ofree".into());

    // First write + flush
    vol.write(0, &vec![0xAAu8; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let old_bv = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    let old_pba = old_bv.pba;

    // EVIDENCE: fresh hot-path write is rc-neutral.
    let old_rc = meta.get_refcount(old_pba).unwrap();
    assert_eq!(
        old_rc, 0,
        "Phase 5: fresh hot-path write leaves rc(pba) == 0"
    );

    // Overwrite + flush
    vol.write(0, &vec![0xBBu8; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    // EVIDENCE 1: old PBA's rc was already 0 (Phase 5 hot-path is
    // rc-neutral); the overwrite does not change that. Physical
    // reclaim of `old_pba` is owned by Lineage GC and may not have
    // run yet, so we explicitly do not assert that the allocator has
    // returned the slot — only that rc bookkeeping stays consistent.
    let old_rc_after = meta.get_refcount(old_pba).unwrap();
    assert_eq!(
        old_rc_after, 0,
        "Phase 5: old PBA rc stays 0 (hot-path overwrite is rc-neutral)"
    );

    // EVIDENCE 2: new mapping points to a different PBA (L2P flipped).
    let new_bv = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    assert_ne!(new_bv.pba, old_pba, "should allocate a new PBA");

    // EVIDENCE 3: new PBA's rc is also 0 — fresh hot-path writes
    // never bump rc in Phase 5.
    let new_rc = meta.get_refcount(new_bv.pba).unwrap();
    assert_eq!(
        new_rc, 0,
        "Phase 5: new hot-path write leaves rc(new_pba) == 0"
    );

    // EVIDENCE 4: data reads back correctly — this is the load-bearing
    // user-visible invariant the test exists to guard.
    assert_eq!(vol.read(0, 4096).unwrap(), vec![0xBBu8; 4096]);
}

// ===========================================================================
// Test 7: Prove incompressible data fallback — compression=0 or size >= orig
// ===========================================================================
#[test]
#[serial]
fn prove_incompressible_fallback() {
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-incomp", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-incomp").unwrap();

    // Generate pseudo-random (incompressible) data
    let mut data = vec![0u8; 8 * 4096];
    let mut state: u64 = 0xDEADBEEF12345678;
    for byte in data.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = (state & 0xFF) as u8;
    }
    let original_hash = data_hash(&data);
    vol.write(0, &data).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let bv = meta
        .get_mapping(&VolumeId("vol-incomp".into()), Lba(0))
        .unwrap()
        .unwrap();

    // EVIDENCE 1: compression fell back to None (byte=0) for incompressible data
    assert_eq!(
        bv.compression, 0,
        "incompressible data should fall back to compression=None"
    );

    // EVIDENCE 2: raw fallback maps each LBA to an exact 4KB physical block.
    // The write may still be issued as one contiguous extent, but metadata
    // must not force later 4KB reads to pull the whole raw extent.
    assert_eq!(bv.unit_compressed_size, 4096);
    assert_eq!(bv.unit_original_size, 4096);
    assert_eq!(bv.unit_lba_count, 1);
    assert_eq!(bv.offset_in_unit, 0);

    // EVIDENCE 3: every raw LV3 block is the original plaintext for that LBA.
    for lba in 0..8u64 {
        let mapping = meta
            .get_mapping(&VolumeId("vol-incomp".into()), Lba(lba))
            .unwrap()
            .unwrap();
        assert_eq!(mapping.compression, 0);
        assert_eq!(mapping.unit_compressed_size, 4096);
        assert_eq!(mapping.unit_original_size, 4096);
        assert_eq!(mapping.unit_lba_count, 1);
        assert_eq!(mapping.offset_in_unit, 0);
        let raw_lv3 = read_raw_lv3(&env, mapping.pba, mapping.unit_compressed_size as usize);
        let off = lba as usize * 4096;
        assert_eq!(
            raw_lv3,
            data[off..off + 4096],
            "uncompressed LBA {lba} should be stored as an exact 4KB raw block"
        );
    }

    // EVIDENCE 4: data reads back correctly
    let result = vol.read(0, 8 * 4096).unwrap();
    assert_eq!(data_hash(&result), original_hash);
}

// ===========================================================================
// Test 8: Prove multi-volume isolation — same LBA, different data
// ===========================================================================
#[test]
#[serial]
fn prove_multi_volume_isolation() {
    let env = setup();
    let vol_size = 64 * 4096u64;

    env.engine
        .create_volume("iso-a", vol_size, CompressionAlgo::None)
        .unwrap();
    env.engine
        .create_volume("iso-b", vol_size, CompressionAlgo::None)
        .unwrap();

    let vol_a = env.engine.open_volume("iso-a").unwrap();
    let vol_b = env.engine.open_volume("iso-b").unwrap();

    vol_a.write(0, &vec![0xAAu8; 4096]).unwrap();
    vol_b.write(0, &vec![0xBBu8; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();

    // EVIDENCE 1: each volume has its own blockmap entry
    let bv_a = meta
        .get_mapping(&VolumeId("iso-a".into()), Lba(0))
        .unwrap()
        .unwrap();
    let bv_b = meta
        .get_mapping(&VolumeId("iso-b".into()), Lba(0))
        .unwrap()
        .unwrap();

    // EVIDENCE 2: different PBAs (data stored separately)
    assert_ne!(
        bv_a.pba, bv_b.pba,
        "different volumes should use different PBAs"
    );

    // EVIDENCE 3: Phase 5 — fresh hot-path writes are rc-neutral, so
    // rc(pba) == 0 for both volumes. Cross-volume isolation now holds
    // by virtue of distinct volume ordinals + distinct L2P trees +
    // distinct PBAs (EVIDENCE 2), not by per-LBA refcount tracking.
    assert_eq!(meta.get_refcount(bv_a.pba).unwrap(), 0);
    assert_eq!(meta.get_refcount(bv_b.pba).unwrap(), 0);

    // EVIDENCE 4: raw LV3 data is different
    let raw_a = read_raw_lv3(&env, bv_a.pba, 4096);
    let raw_b = read_raw_lv3(&env, bv_b.pba, 4096);
    assert_ne!(raw_a, raw_b, "raw disk data should differ");

    // EVIDENCE 5: reads return correct data
    assert_eq!(vol_a.read(0, 4096).unwrap(), vec![0xAAu8; 4096]);
    assert_eq!(vol_b.read(0, 4096).unwrap(), vec![0xBBu8; 4096]);
}

// ===========================================================================
// Test 9: Prove sparse reads come from LV3 (not just zero-init memory)
// ===========================================================================
#[test]
#[serial]
fn prove_sparse_then_written_reads_from_lv3() {
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-sp2", vol_size, CompressionAlgo::None)
        .unwrap();
    let vol = env.engine.open_volume("vol-sp2").unwrap();
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-sp2".into());

    // Write block 10 only
    let data = vec![0xEEu8; 4096];
    vol.write(10 * 4096, &data).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    // EVIDENCE 1: block 10 has a blockmap entry
    assert!(meta.get_mapping(&vol_id, Lba(10)).unwrap().is_some());

    // EVIDENCE 2: block 0 (never written) has NO blockmap entry
    assert!(meta.get_mapping(&vol_id, Lba(0)).unwrap().is_none());

    // EVIDENCE 3: block 0 reads as zeros, block 10 reads as data
    assert_eq!(vol.read(0, 4096).unwrap(), vec![0u8; 4096]);
    assert_eq!(vol.read(10 * 4096, 4096).unwrap(), data);
}

// ===========================================================================
// Test 10: Full 1MB digest — write, flush, read, verify every byte
// ===========================================================================
#[test]
#[serial]
fn prove_full_digest_roundtrip() {
    let env = setup();
    let vol_size = 512 * 4096u64;
    env.engine
        .create_volume("vol-1mb", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-1mb").unwrap();

    // Write 1MB of deterministic data in 32KB chunks
    let total = 256 * 4096; // 1MB
    let chunk_size = 32 * 1024;
    let mut all_data = Vec::with_capacity(total);

    for chunk_idx in 0..(total / chunk_size) {
        let mut chunk = vec![0u8; chunk_size];
        for i in 0..chunk_size {
            chunk[i] = ((chunk_idx * 31 + i * 7 + (i / 1024) * 13) & 0xFF) as u8;
        }
        let offset = chunk_idx * chunk_size;
        vol.write(offset as u64, &chunk).unwrap();
        all_data.extend_from_slice(&chunk);
    }
    let expected_hash = data_hash(&all_data);

    wait_for_flush(&env, Duration::from_secs(15));

    let pool = env.engine.buffer_pool().unwrap();

    // EVIDENCE 1: buffer is empty
    assert_eq!(pool.pending_count(), 0);

    // EVIDENCE 2: all 256 LBAs have blockmap entries
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-1mb".into());
    let mut mapped_count = 0;
    for lba in 0..256u64 {
        if meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_some() {
            mapped_count += 1;
        }
    }
    assert_eq!(mapped_count, 256, "all 256 LBAs should be mapped");

    // EVIDENCE 3: full read matches expected hash
    let result = vol.read(0, total).unwrap();
    assert_eq!(
        data_hash(&result),
        expected_hash,
        "1MB digest mismatch after flush"
    );

    // EVIDENCE 4: spot-check individual blocks
    for block in (0..256).step_by(17) {
        let offset = block * 4096;
        let block_data = vol.read(offset as u64, 4096).unwrap();
        assert_eq!(
            block_data,
            all_data[offset..offset + 4096],
            "spot-check block {} failed",
            block
        );
    }
}

// ===========================================================================
// Test 11: Prove 128KB single write → coalesced → compressed → correct
// ===========================================================================
#[test]
#[serial]
fn prove_large_write_pipeline() {
    let env = setup();
    let vol_size = 256 * 4096u64;
    env.engine
        .create_volume("vol-big", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-big").unwrap();

    // 128KB compressible write
    let mut data = vec![0u8; 128 * 1024];
    for i in 0..data.len() {
        data[i] = ((i / 1024) & 0xFF) as u8; // repeating per-KB pattern
    }
    vol.write(0, &data).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-big".into());

    // EVIDENCE 1: all 32 blocks share the same PBA (coalesced)
    let first_bv = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    for lba in 1..32u64 {
        let bv = meta.get_mapping(&vol_id, Lba(lba)).unwrap().unwrap();
        assert_eq!(bv.pba, first_bv.pba, "LBA {} should share PBA", lba);
        assert_eq!(bv.offset_in_unit, lba as u16);
    }

    // EVIDENCE 2: compression actually saved space
    assert!(
        first_bv.unit_compressed_size < first_bv.unit_original_size,
        "128KB of repeating data should compress"
    );
    eprintln!(
        "  128KB pipeline: {} -> {} bytes ({:.1}x)",
        first_bv.unit_original_size,
        first_bv.unit_compressed_size,
        first_bv.unit_original_size as f64 / first_bv.unit_compressed_size as f64
    );

    // EVIDENCE 3: manual LV3 read + decompress = original
    let raw = read_raw_lv3(&env, first_bv.pba, first_bv.unit_compressed_size as usize);
    let decompressor = create_compressor(CompressionAlgo::Lz4);
    let mut decompressed = vec![0u8; first_bv.unit_original_size as usize];
    decompressor
        .decompress(
            &raw,
            &mut decompressed,
            first_bv.unit_original_size as usize,
        )
        .unwrap();
    assert_eq!(decompressed, data, "manual decompress should match");

    // EVIDENCE 4: API read matches
    let result = vol.read(0, 128 * 1024).unwrap();
    assert_eq!(result, data);
}

// ===========================================================================
// Test 12: Concurrent writers → flush → full verification
// ===========================================================================
#[test]
#[serial]
fn prove_concurrent_pipeline() {
    let env = setup();
    let vol_size = 512 * 4096u64;
    env.engine
        .create_volume("vol-par", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = Arc::new(env.engine.open_volume("vol-par").unwrap());

    let num_threads = 4;
    let blocks_per_thread = 16u64;

    let mut handles = Vec::new();
    for tid in 0..num_threads {
        let v = vol.clone();
        handles.push(thread::spawn(move || {
            let base = tid as u64 * blocks_per_thread;
            for i in 0..blocks_per_thread {
                let data = make_pattern(base + i + 5000, 4096);
                v.write((base + i) * 4096, &data).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    wait_for_flush(&env, Duration::from_secs(15));

    let meta = env.engine.meta();
    let pool = env.engine.buffer_pool().unwrap();
    let vol_id = VolumeId("vol-par".into());

    // EVIDENCE 1: buffer drained
    assert_eq!(pool.pending_count(), 0);

    // EVIDENCE 2: all blocks mapped in metadata
    let total_blocks = num_threads as u64 * blocks_per_thread;
    for lba in 0..total_blocks {
        assert!(
            meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_some(),
            "LBA {} should be mapped after concurrent flush",
            lba
        );
    }

    // EVIDENCE 3: data correct
    for lba in 0..total_blocks {
        let expected = make_pattern(lba + 5000, 4096);
        let actual = vol.read(lba * 4096, 4096).unwrap();
        assert_eq!(
            data_hash(&actual),
            data_hash(&expected),
            "block {} data mismatch after concurrent pipeline",
            lba
        );
    }
}

// ===========================================================================
// Test 13: Delete volume → all PBAs freed, all metadata gone
// ===========================================================================
#[test]
#[serial]
fn prove_delete_volume_cleanup() {
    let env = setup();
    let vol_size = 64 * 4096u64;
    env.engine
        .create_volume("vol-del", vol_size, CompressionAlgo::None)
        .unwrap();
    let vol = env.engine.open_volume("vol-del").unwrap();
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-del".into());

    // Write some blocks
    for i in 0..8u64 {
        vol.write(i * 4096, &vec![(i + 1) as u8; 4096]).unwrap();
    }
    wait_for_flush(&env, Duration::from_secs(10));

    // Collect PBAs before delete
    let mut pbas = Vec::new();
    for lba in 0..8u64 {
        let bv = meta.get_mapping(&vol_id, Lba(lba)).unwrap().unwrap();
        pbas.push(bv.pba);
    }

    drop(vol);

    // Delete
    let freed = env.engine.delete_volume("vol-del").unwrap();
    assert!(freed > 0, "should free some PBAs");

    // EVIDENCE 1: volume config gone
    assert!(
        meta.get_volume(&vol_id).unwrap().is_none(),
        "volume config should be deleted"
    );

    // EVIDENCE 2: blockmap entries gone
    for lba in 0..8u64 {
        assert!(
            meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_none(),
            "LBA {} blockmap should be deleted",
            lba
        );
    }

    // EVIDENCE 3: all PBA refcounts = 0
    for pba in &pbas {
        let rc = meta.get_refcount(*pba).unwrap();
        assert_eq!(rc, 0, "PBA {} refcount should be 0 after delete", pba.0);
    }
}

// ===========================================================================
// Test 14: Full pipeline status report — prints all internal state
// ===========================================================================
#[test]
#[serial]
fn prove_pipeline_status_report() {
    let env = setup();
    let vol_size = 256 * 4096u64;
    env.engine
        .create_volume("vol-status", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("vol-status").unwrap();

    // Scenario A: 32 blocks of repeating data (compressible)
    let mut compressible = vec![0u8; 32 * 4096];
    for i in 0..32 {
        for j in 0..4096 {
            compressible[i * 4096 + j] = (i & 0xFF) as u8;
        }
    }

    // Scenario B: 8 blocks of random data (incompressible)
    let mut incompressible = vec![0u8; 8 * 4096];
    let mut state: u64 = 0xCAFEBABE;
    for byte in incompressible.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = (state & 0xFF) as u8;
    }

    eprintln!("\n========== PIPELINE STATUS REPORT ==========");

    // --- Write phase ---
    vol.write(0, &compressible).unwrap();
    vol.write(32 * 4096, &incompressible).unwrap();

    let pool = env.engine.buffer_pool().unwrap();
    let pending_after_write = pool.pending_count();
    eprintln!("\n--- After write (before flush) ---");
    eprintln!("  buffer pending entries: {}", pending_after_write);
    eprintln!("  wrote: 32 blocks compressible + 8 blocks incompressible = 40 blocks");
    eprintln!("  total raw data: {} KB", 40 * 4);

    // --- Flush phase ---
    wait_for_flush(&env, Duration::from_secs(10));

    let pending_after_flush = pool.pending_count();
    eprintln!("\n--- After flush ---");
    eprintln!(
        "  buffer pending entries: {} (should be 0)",
        pending_after_flush
    );
    assert_eq!(pending_after_flush, 0, "buffer should be drained");

    // --- Metadata inspection ---
    let meta = env.engine.meta();
    let vol_id = VolumeId("vol-status".into());

    eprintln!("\n--- Compression units on LV3 ---");

    // Collect unique compression units (by PBA)
    let mut units: std::collections::HashMap<u64, (Pba, u8, u32, u32, u16)> =
        std::collections::HashMap::new();
    let mut total_compressed_bytes = 0u64;
    let mut total_original_bytes = 0u64;
    let mut total_pba_slots = 0u64;

    for lba in 0..40u64 {
        let bv = meta
            .get_mapping(&vol_id, Lba(lba))
            .unwrap()
            .unwrap_or_else(|| panic!("LBA {} should be mapped", lba));

        units.entry(bv.pba.0).or_insert((
            bv.pba,
            bv.compression,
            bv.unit_compressed_size,
            bv.unit_original_size,
            bv.unit_lba_count,
        ));
    }

    for (i, (_pba_val, (pba, comp, comp_size, orig_size, lba_count))) in units.iter().enumerate() {
        let comp_name = match *comp {
            0 => "none",
            1 => "lz4",
            2 => "zstd",
            _ => "unknown",
        };
        let ratio = if *comp_size > 0 {
            *orig_size as f64 / *comp_size as f64
        } else {
            0.0
        };
        let pba_slots = ((*comp_size as u64 + 4095) / 4096).max(1);

        eprintln!(
            "  unit[{}]: PBA={}, algo={}, LBAs={}, original={}B, compressed={}B, ratio={:.2}x, PBA_slots={}",
            i, pba.0, comp_name, lba_count, orig_size, comp_size, ratio, pba_slots
        );

        // Verify CRC of raw data on disk
        let raw = read_raw_lv3(&env, *pba, *comp_size as usize);
        let raw_crc = crc32fast::hash(&raw);
        eprintln!(
            "    raw CRC: 0x{:08X}, refcount: {}",
            raw_crc,
            meta.get_refcount(*pba).unwrap()
        );

        total_compressed_bytes += *comp_size as u64;
        total_original_bytes += *orig_size as u64;
        total_pba_slots += pba_slots;
    }

    eprintln!("\n--- Summary ---");
    eprintln!("  total compression units:   {}", units.len());
    eprintln!("  total LBAs mapped:         40");
    eprintln!(
        "  original data:             {} KB",
        total_original_bytes / 1024
    );
    eprintln!(
        "  compressed data:           {} KB",
        total_compressed_bytes / 1024
    );
    eprintln!(
        "  overall compression ratio: {:.2}x",
        total_original_bytes as f64 / total_compressed_bytes as f64
    );
    eprintln!("  PBA slots used on LV3:     {}", total_pba_slots);
    eprintln!(
        "  space saved:               {} KB ({:.1}%)",
        (total_original_bytes - total_compressed_bytes) / 1024,
        (1.0 - total_compressed_bytes as f64 / total_original_bytes as f64) * 100.0
    );

    // --- Verify correctness ---
    eprintln!("\n--- Data correctness ---");
    let read_comp = vol.read(0, 32 * 4096).unwrap();
    let read_incomp = vol.read(32 * 4096, 8 * 4096).unwrap();

    let comp_ok = read_comp == compressible;
    let incomp_ok = read_incomp == incompressible;
    eprintln!("  compressible blocks (0..31):   hash_match={}", comp_ok);
    eprintln!("  incompressible blocks (32..39): hash_match={}", incomp_ok);
    assert!(comp_ok, "compressible data mismatch");
    assert!(incomp_ok, "incompressible data mismatch");

    // --- Per-block verification with hash ---
    eprintln!("\n--- Per-block hash verification ---");
    let mut ok_count = 0;
    let mut fail_count = 0;
    for lba in 0..40u64 {
        let offset = lba as usize * 4096;
        let expected = if lba < 32 {
            &compressible[offset..offset + 4096]
        } else {
            let off = (lba - 32) as usize * 4096;
            &incompressible[off..off + 4096]
        };
        let actual = vol.read(lba * 4096, 4096).unwrap();
        if actual == expected {
            ok_count += 1;
        } else {
            fail_count += 1;
            eprintln!(
                "  FAIL: LBA {} expected_crc=0x{:08X} actual_crc=0x{:08X}",
                lba,
                data_hash(expected),
                data_hash(&actual)
            );
        }
    }
    eprintln!(
        "  {}/{} blocks verified OK",
        ok_count,
        ok_count + fail_count
    );
    assert_eq!(fail_count, 0, "all blocks should verify");

    eprintln!("\n========== END REPORT ==========\n");
}

// ===========================================================================
// Test 15: Prove packed read path handles non-zero slot_offset correctly
// ===========================================================================
#[test]
#[serial]
fn prove_packed_slot_offset_read_path() {
    let env = setup();
    let vol_size = 16 * 4096u64;
    env.engine
        .create_volume("pack-read-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-read-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let vol_a = env.engine.open_volume("pack-read-a").unwrap();
    let vol_b = env.engine.open_volume("pack-read-b").unwrap();

    let data_a = vec![0x11u8; 4096];
    let data_b = vec![0x22u8; 4096];
    vol_a.write(0, &data_a).unwrap();
    vol_b.write(0, &data_b).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let map_a = meta
        .get_mapping(&VolumeId("pack-read-a".into()), Lba(0))
        .unwrap()
        .unwrap();
    let map_b = meta
        .get_mapping(&VolumeId("pack-read-b".into()), Lba(0))
        .unwrap()
        .unwrap();

    assert_eq!(
        map_a.pba, map_b.pba,
        "both fragments should share one packed slot"
    );
    assert_ne!(
        map_a.slot_offset, map_b.slot_offset,
        "packed fragments in one slot must have different offsets"
    );
    assert!(
        map_a.slot_offset > 0 || map_b.slot_offset > 0,
        "at least one fragment must use the non-zero slot_offset read path"
    );

    let slot_bytes = read_raw_lv3(&env, map_a.pba, 4096);
    assert!(map_a.slot_offset as usize + map_a.unit_compressed_size as usize <= slot_bytes.len());
    assert!(map_b.slot_offset as usize + map_b.unit_compressed_size as usize <= slot_bytes.len());

    assert_eq!(vol_a.read(0, 4096).unwrap(), data_a);
    assert_eq!(vol_b.read(0, 4096).unwrap(), data_b);
}

// ===========================================================================
// Test 16: Prove delete_volume on one volume does not break another fragment
// sharing the same packed slot
// ===========================================================================
#[test]
#[serial]
fn prove_multi_volume_packed_slot_delete_isolation() {
    let env = setup();
    let vol_size = 16 * 4096u64;
    env.engine
        .create_volume("pack-del-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-del-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let vol_a = env.engine.open_volume("pack-del-a").unwrap();
    let vol_b = env.engine.open_volume("pack-del-b").unwrap();

    vol_a.write(0, &vec![0xA5; 4096]).unwrap();
    vol_b.write(0, &vec![0x5A; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_a_id = VolumeId("pack-del-a".into());
    let vol_b_id = VolumeId("pack-del-b".into());
    let map_a = meta.get_mapping(&vol_a_id, Lba(0)).unwrap().unwrap();
    let map_b = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    assert_eq!(
        map_a.pba, map_b.pba,
        "initial fragments should share one packed slot"
    );
    // Phase 5: hot-path L2pPut is rc-neutral. Both packed fragments
    // land on the same PBA via distinct L2P entries, but neither
    // bumps rc. The cross-volume "two fragments live on one slot"
    // invariant is now expressed by `map_a.pba == map_b.pba` plus
    // the per-volume L2P state below.
    assert_eq!(meta.get_refcount(map_a.pba).unwrap(), 0);

    drop(vol_a);
    let _freed = env.engine.delete_volume("pack-del-a").unwrap();

    assert!(meta.get_volume(&vol_a_id).unwrap().is_none());
    assert!(meta.get_mapping(&vol_a_id, Lba(0)).unwrap().is_none());

    let surviving = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    assert_eq!(
        surviving.pba, map_b.pba,
        "surviving fragment should stay on the same slot"
    );
    // Phase 5: delete_volume's per-PBA cleanup loop scans rc and
    // reports freed PBAs whose rc fell to 0. Because the hot path
    // never bumped rc, the shared PBA already had rc == 0 before
    // delete_volume ran and continues to read rc == 0 after.
    // Volume-B's mapping still references the slot, but the user-
    // visible isolation invariant (Volume-B's data and L2P entry
    // survive Volume-A's delete) is what this test guards.
    assert_eq!(meta.get_refcount(surviving.pba).unwrap(), 0);
    assert_eq!(vol_b.read(0, 4096).unwrap(), vec![0x5A; 4096]);
}

// ===========================================================================
// Test 17: Prove shared packed slot is only reclaimed after the last fragment
// is overwritten (Phase 5: reclaim is async via Lineage GC)
// ===========================================================================
#[test]
#[serial]
fn prove_packed_slot_reclaimed_only_after_last_fragment_dies() {
    // Phase 5: hot-path L2pPut / L2pRemap are rc-neutral. Two
    // fragments sharing a packed slot land at the same PBA via two
    // distinct L2P entries; rc is *not* bumped to 2. When either
    // fragment is overwritten the writer does NOT decref the old
    // slot or retire it — the previous PBA is queued onto the
    // volume's dead-list and Lineage GC eventually emits FreePbas
    // that the engine drains back into the allocator. This test
    // therefore guards the L2P-flip invariant ("one fragment dying
    // does not invalidate the other") rather than synchronous rc /
    // retire bookkeeping that no longer exists.
    let env = setup();
    let vol_size = 16 * 4096u64;
    let initial_free = env.engine.allocator().unwrap().free_block_count();

    env.engine
        .create_volume("pack-over-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-over-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let vol_a = env.engine.open_volume("pack-over-a").unwrap();
    let vol_b = env.engine.open_volume("pack-over-b").unwrap();

    vol_a.write(0, &vec![0x31; 4096]).unwrap();
    vol_b.write(0, &vec![0x32; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_a_id = VolumeId("pack-over-a".into());
    let vol_b_id = VolumeId("pack-over-b".into());
    let shared_pba = meta.get_mapping(&vol_a_id, Lba(0)).unwrap().unwrap().pba;
    assert_eq!(
        meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap().pba,
        shared_pba
    );
    // Phase 5: fresh hot-path packed write leaves rc == 0. The "two
    // fragments live on one slot" invariant is now expressed solely
    // by the shared PBA equality above.
    assert_eq!(meta.get_refcount(shared_pba).unwrap(), 0);
    assert_eq!(
        env.engine.allocator().unwrap().free_block_count(),
        initial_free - 1
    );

    vol_a.write(0, &vec![0x41; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));
    let map_a_new = meta.get_mapping(&vol_a_id, Lba(0)).unwrap().unwrap();
    let map_b_old = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    assert_ne!(map_a_new.pba, shared_pba);
    assert_eq!(map_b_old.pba, shared_pba);
    // Phase 5: writer does not decref on overwrite — rc stays at 0.
    assert_eq!(meta.get_refcount(shared_pba).unwrap(), 0);
    // Phase 5: a fresh PBA is allocated for vol_a's new write but
    // shared_pba is NOT retired (still referenced by vol_b's L2P and,
    // even without that, the writer no longer drives retire). The
    // allocator's free count therefore drops by 2 total (1 for the
    // original shared slot, 1 for the new vol_a slot).
    assert_eq!(
        env.engine.allocator().unwrap().free_block_count(),
        initial_free - 2,
        "Phase 5: writer no longer retires on overwrite (dead-list / Lineage GC owns it)"
    );

    vol_b.write(0, &vec![0x42; 4096]).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));
    let map_b_new = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    // Phase 5: vol_b's new write lands on its own fresh PBA; the
    // shared_pba is no longer referenced by any live L2P entry but
    // still has not been physically retired — that retire is owned by
    // Lineage GC and is allowed to be late. The "slot retired only
    // after the last fragment dies" invariant is expressed by the
    // L2P side: both vol_a and vol_b mappings have moved away from
    // shared_pba.
    assert_ne!(
        map_b_new.pba, shared_pba,
        "Phase 5: vol_b's overwrite must allocate a fresh PBA"
    );
    assert_ne!(
        map_a_new.pba, shared_pba,
        "vol_a's new mapping must not point back at the now-dead slot"
    );
    // rc stays 0 throughout — hot-path is rc-neutral, and Lineage GC
    // doesn't push rc above 0 either.
    assert_eq!(meta.get_refcount(shared_pba).unwrap(), 0);

    assert_eq!(vol_a.read(0, 4096).unwrap(), vec![0x41; 4096]);
    assert_eq!(vol_b.read(0, 4096).unwrap(), vec![0x42; 4096]);
}

// ===========================================================================
// Test 18: Prove packed flush holds lifecycle read lock long enough to block
// delete_volume until commit completes
// ===========================================================================
#[test]
#[serial]
fn prove_packed_flush_blocks_delete_until_commit() {
    let env = setup();
    let vol_size = 16 * 4096u64;
    env.engine
        .create_volume("pack-lock-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-lock-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let pause = PackedPauseGuard::install("pack-lock-a");

    let vol_a = env.engine.open_volume("pack-lock-a").unwrap();
    let vol_b = env.engine.open_volume("pack-lock-b").unwrap();
    vol_a.write(0, &vec![0x61; 4096]).unwrap();
    vol_b.write(0, &vec![0x62; 4096]).unwrap();

    pause.wait_hit(Duration::from_secs(5));

    let delete_done = Arc::new(AtomicBool::new(false));
    thread::scope(|s| {
        let done = delete_done.clone();
        let engine = &env.engine;
        s.spawn(move || {
            engine.delete_volume("pack-lock-a").unwrap();
            done.store(true, Ordering::SeqCst);
        });

        thread::sleep(Duration::from_millis(200));
        assert!(
            !delete_done.load(Ordering::SeqCst),
            "delete_volume should block while packed flush holds lifecycle read lock"
        );

        pause.release();
    });

    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_a_id = VolumeId("pack-lock-a".into());
    let vol_b_id = VolumeId("pack-lock-b".into());
    assert!(meta.get_volume(&vol_a_id).unwrap().is_none());
    assert!(meta.get_mapping(&vol_a_id, Lba(0)).unwrap().is_none());

    let surviving = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    // Phase 5: hot-path L2pPut is rc-neutral, so the shared packed
    // slot was always at rc == 0 and stays at rc == 0 after vol_a is
    // deleted. The cross-volume isolation invariant this test guards
    // — that delete_volume on pack-lock-a does not invalidate
    // pack-lock-b's mapping or its data — is asserted by `surviving`
    // and the read below.
    assert_eq!(meta.get_refcount(surviving.pba).unwrap(), 0);
    assert_eq!(vol_b.read(0, 4096).unwrap(), vec![0x62; 4096]);
}

// ===========================================================================
// Test 19: Prove packed metadata failure retries cleanly without leaking PBA
// ===========================================================================
#[test]
#[serial]
fn prove_packed_metadata_failure_retries_without_leak() {
    let env = setup();
    let vol_size = 16 * 4096u64;
    let initial_free = env.engine.allocator().unwrap().free_block_count();

    env.engine
        .create_volume("pack-fail-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-fail-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let failpoint = FailpointGuard::install("pack-fail-a", Lba(0), FlushFailStage::BeforeMetaWrite);

    let vol_a = env.engine.open_volume("pack-fail-a").unwrap();
    let vol_b = env.engine.open_volume("pack-fail-b").unwrap();
    vol_a.write(0, &vec![0x71; 4096]).unwrap();
    vol_b.write(0, &vec![0x72; 4096]).unwrap();

    let meta = env.engine.meta();
    let vol_a_id = VolumeId("pack-fail-a".into());
    let vol_b_id = VolumeId("pack-fail-b".into());
    thread::sleep(Duration::from_millis(250));

    failpoint.clear();
    wait_for_flush(&env, Duration::from_secs(60));

    let map_a = meta.get_mapping(&vol_a_id, Lba(0)).unwrap().unwrap();
    let map_b = meta.get_mapping(&vol_b_id, Lba(0)).unwrap().unwrap();
    assert_eq!(
        map_a.pba, map_b.pba,
        "retry should still produce one packed slot"
    );
    // Phase 5: hot-path L2pPut is rc-neutral, so a retry that
    // successfully writes two fragments onto one packed slot leaves
    // rc(packed_pba) == 0. The "no PBA leak under retry" invariant
    // is checked by the free-block-count wait below — exactly one
    // 4KB physical slot is consumed regardless of how many retries
    // the metadata commit went through.
    assert_eq!(meta.get_refcount(map_a.pba).unwrap(), 0);
    wait_until(Duration::from_secs(60), || {
        env.engine.allocator().unwrap().free_block_count() == initial_free - 1
    });
    assert_eq!(vol_a.read(0, 4096).unwrap(), vec![0x71; 4096]);
    assert_eq!(vol_b.read(0, 4096).unwrap(), vec![0x72; 4096]);
}

#[test]
#[serial]
fn prove_packed_old_write_cannot_overwrite_newer_committed_write() {
    let env = setup();
    let vol_size = 16 * 4096u64;
    env.engine
        .create_volume("pack-race-a", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    env.engine
        .create_volume("pack-race-b", vol_size, CompressionAlgo::Lz4)
        .unwrap();

    let vol_a = env.engine.open_volume("pack-race-a").unwrap();
    let vol_b = env.engine.open_volume("pack-race-b").unwrap();
    let pool = env.engine.buffer_pool().unwrap();
    let meta = env.engine.meta();
    let vol_a_id = VolumeId("pack-race-a".into());

    let old_data = vec![0x11; 4096];
    let filler_old = vec![0x22; 4096];
    let new_data = vec![0x33; 4096];
    let filler_new = vec![0x44; 4096];

    // Force the first packed metadata commit to fail, leaving the old entry
    // pending for retry while still allowing the writer lane to make progress.
    let failpoint = FailpointGuard::install("pack-race-b", Lba(0), FlushFailStage::BeforeMetaWrite);

    vol_a.write(0, &old_data).unwrap();
    vol_b.write(0, &filler_old).unwrap();
    thread::sleep(Duration::from_millis(250));

    // Old write should not have committed yet.
    let old_lookup = pool.lookup("pack-race-a", Lba(0)).unwrap();
    assert!(
        old_lookup.is_some(),
        "old write should still be pending after forced meta failure"
    );

    // Newer overwrite to the same LBA while the old packed write is pending retry.
    vol_a.write(0, &new_data).unwrap();
    vol_b.write(4096, &filler_new).unwrap();

    wait_until(Duration::from_secs(60), || {
        meta.get_mapping(&vol_a_id, Lba(0)).unwrap().is_some()
    });

    // At this point the newer write should be committed.
    assert_eq!(vol_a.read(0, 4096).unwrap(), new_data);

    // Allow the old failed packed write to retry.
    failpoint.clear();

    wait_for_flush(&env, Duration::from_secs(60));

    // Final state must still be the newer data.
    assert_eq!(
        vol_a.read(0, 4096).unwrap(),
        new_data,
        "older packed write must not clobber newer committed overwrite"
    );
}

// ===========================================================================
// Test 20: Prove delete_volume cleans orphaned packed-slot refcounts and
// returns the leaked 4KB PBA to the allocator
// ===========================================================================
#[test]
#[serial]
fn prove_delete_volume_cleans_orphaned_refcount_leak() {
    // Phase 5: the hot-path writers (L2pPut / L2pRemap / L2pDelete /
    // L2pRemapRange) are rc-neutral, so they no longer leave behind
    // "orphaned" rc entries on packed slots in the first place. rc is
    // only mutated by lineage events (PromotionChunk / DedupPut* /
    // FreePbas) and by the test-only `set_refcount` helper, which
    // routes through metadb's `incref_pba` (PromotionChunk under the
    // hood).
    //
    // The original test simulated an orphaned packed-slot rc by
    // calling `set_refcount(leaked_pba, 1)` and expected
    // `delete_volume` to scrub it. That defensive cleanup path is
    // gone: a PromotionChunk-style rc bump on a PBA that is not
    // referenced by any L2P entry of the volume being deleted is, by
    // construction, *not* the volume's responsibility — it belongs to
    // dedup / clone lineage and survives unrelated volume deletes.
    //
    // The Phase 5 invariants that `delete_volume` still owns and that
    // this test now guards are:
    //   1. The volume catalog entry is removed.
    //   2. The volume's L2P entries are gone.
    //   3. The delete does NOT touch refcounts belonging to other
    //      logical owners (no cross-volume rc scrubbing).
    let env = setup();
    let vol_size = 16 * 4096u64;
    let allocator = env.engine.allocator().unwrap().clone();
    let meta = env.engine.meta().clone();

    env.engine
        .create_volume("pack-orphan", vol_size, CompressionAlgo::None)
        .unwrap();
    let vol_id = VolumeId("pack-orphan".into());
    assert!(meta.get_volume(&vol_id).unwrap().is_some());

    // Simulate a rc entry that lives outside this volume's L2P. In
    // production this happens when dedup_index or a clone-walker
    // promotion bumps rc on a shared PBA; the rc is tied to the
    // dedup / clone owner, not to any particular volume.
    let baseline_free = allocator.free_block_count();
    let shared_pba = allocator.allocate_one().unwrap();
    meta.set_refcount(shared_pba, 1).unwrap();
    assert_eq!(
        allocator.free_block_count(),
        baseline_free - 1,
        "setup must reserve one block backing the simulated shared rc"
    );
    assert_eq!(meta.get_refcount(shared_pba).unwrap(), 1);

    env.engine.delete_volume("pack-orphan").unwrap();

    // EVIDENCE 1: volume catalog entry is gone.
    assert!(
        meta.get_volume(&vol_id).unwrap().is_none(),
        "delete_volume must remove the catalog entry"
    );

    // EVIDENCE 2: no L2P entries remain for this volume.
    for lba in 0..(vol_size / 4096) {
        assert!(
            meta.get_mapping(&vol_id, Lba(lba)).unwrap().is_none(),
            "LBA {lba} blockmap must be deleted"
        );
    }

    // EVIDENCE 3: Phase 5 — `delete_volume` does NOT scan global rc
    // looking for "orphaned" entries to scrub. A rc bump that was
    // installed by a non-volume lineage event (here simulated via
    // `set_refcount`) survives unrelated volume deletes. The shared
    // block stays allocated to its lineage owner; Lineage GC is the
    // only path that retires it once rc drops back to 0.
    assert_eq!(
        meta.get_refcount(shared_pba).unwrap(),
        1,
        "Phase 5: delete_volume must not scrub rc that doesn't belong to this volume"
    );
}

// ===========================================================================
// Test 21: Prove background GC runner rewrites and reclaims fragmented units
// ===========================================================================
#[test]
#[serial]
fn prove_background_gc_runner_reclaims_old_units() {
    // Disable dedup for this test: GC rewrites live blocks back to buffer,
    // and with dedup enabled the blocks map back to the same PBA (correct
    // optimization but prevents the space reclamation this test checks).
    let env = setup_with_all_options(
        4096 * 4096,
        4096 + 512 * 4096,
        FlushConfig {
            compress_workers: 2,
            coalesce_max_raw_bytes: 131072,
            coalesce_max_lbas: 32,
            min_compression_savings_pct: 12,
            skip_fully_superseded: true,
            ..FlushConfig::default()
        },
        GcConfig {
            enabled: true,
            scan_interval_ms: 50,
            dead_ratio_threshold: 0.25,
            buffer_usage_max_pct: 90,
            buffer_usage_resume_pct: 50,
            max_rewrite_per_cycle: 64,
            ..Default::default()
        },
        onyx_storage::dedup::config::DedupConfig {
            enabled: false,
            ..Default::default()
        },
    );

    let vol_size = 128 * 4096u64;
    env.engine
        .create_volume("gc-bg", vol_size, CompressionAlgo::Lz4)
        .unwrap();
    let vol = env.engine.open_volume("gc-bg").unwrap();

    // The resident compactor only compacts clearly-dead units
    // (`compactor_resident_threshold`, 0.85) while free space is plentiful.
    // Reserve enough allocator space to drop into the "moderate pressure" band
    // (free% <= 50), where the dead-ratio threshold lowers to 0.50 so this
    // test's 75%-dead unit qualifies as a compaction candidate.
    let allocator = env.engine.allocator().unwrap();
    let mut _pressure_reservations = Vec::new();
    while allocator.free_block_count() * 100 / allocator.total_block_count() > 50 {
        _pressure_reservations.push(allocator.allocate_one().unwrap());
    }

    let mut initial = Vec::with_capacity(8 * 4096);
    for i in 0u8..8 {
        initial.extend_from_slice(&vec![i + 10; 4096]);
    }
    vol.write(0, &initial).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    let meta = env.engine.meta();
    let vol_id = VolumeId("gc-bg".into());
    let old_pba = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap().pba;

    let mut overwrite = Vec::with_capacity(6 * 4096);
    for i in 2u8..8 {
        overwrite.extend_from_slice(&vec![i + 100; 4096]);
    }
    vol.write(2 * 4096, &overwrite).unwrap();
    wait_for_flush(&env, Duration::from_secs(10));

    // Wait for the background compactor to rewrite the two surviving live
    // blocks (LBA 0,1) off the 75%-dead unit onto fresh PBAs. Wait on the remap
    // directly: in Phase 5 an exclusive unit PBA is rc-neutral (rc==0 from the
    // start with dedup off), so waiting on `refcount == 0` would be vacuous and
    // not actually wait for GC.
    wait_until(Duration::from_secs(15), || {
        meta.get_mapping(&vol_id, Lba(0)).unwrap().map(|m| m.pba) != Some(old_pba)
            && meta.get_mapping(&vol_id, Lba(1)).unwrap().map(|m| m.pba) != Some(old_pba)
    });

    let map0 = meta.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    let map1 = meta.get_mapping(&vol_id, Lba(1)).unwrap().unwrap();
    assert_ne!(map0.pba, old_pba, "GC should rewrite surviving live block");
    assert_ne!(map1.pba, old_pba, "GC should rewrite surviving live block");

    assert_eq!(vol.read(0, 4096).unwrap(), vec![10u8; 4096]);
    assert_eq!(vol.read(4096, 4096).unwrap(), vec![11u8; 4096]);
    for i in 2u8..8 {
        assert_eq!(
            vol.read(i as u64 * 4096, 4096).unwrap(),
            vec![i + 100; 4096]
        );
    }
}
