use onyx_storage::config::MetaConfig;
use onyx_storage::meta::schema::*;
use onyx_storage::meta::store::{DedupHitResult, MetaStore};
use onyx_storage::space::extent::Extent;
use onyx_storage::types::*;
use tempfile::tempdir;

// --- schema tests ---

#[test]
fn blockmap_key_roundtrip() {
    let lba = Lba(999);
    let key = encode_blockmap_key(lba);
    let decoded = decode_blockmap_key(&key).unwrap();
    assert_eq!(decoded, lba);
}

#[test]
fn blockmap_key_ordering() {
    let k1 = encode_blockmap_key(Lba(0));
    let k2 = encode_blockmap_key(Lba(1));
    let k3 = encode_blockmap_key(Lba(2));
    assert!(k1 < k2);
    assert!(k2 < k3);
}

#[test]
fn blockmap_value_roundtrip() {
    let v = BlockmapValue {
        pba: Pba(42),
        compression: 1,
        unit_compressed_size: 2048,
        unit_original_size: 4096,

        unit_lba_count: 1,

        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };
    let encoded = encode_blockmap_value(&v);
    let decoded = decode_blockmap_value(&encoded).unwrap();
    assert_eq!(decoded, v);
}

#[test]
fn zero_blockmap_value_roundtrip() {
    let v = BlockmapValue::zero();
    assert!(v.is_zero());
    assert_eq!(v.compressed_read_size(BLOCK_SIZE as usize), 0);
    assert_eq!(v.compressed_slice_range(), (0, 0));

    let encoded = encode_blockmap_value(&v);
    let decoded = decode_blockmap_value(&encoded).unwrap();
    assert_eq!(decoded, v);
    assert!(decoded.is_zero());
}

#[test]
fn physical_blocks_cover_multi_block_raw_units() {
    let raw_32k = BlockmapValue {
        pba: Pba(100),
        compression: 0,
        unit_compressed_size: BLOCK_SIZE * 8,
        unit_original_size: BLOCK_SIZE * 8,
        unit_lba_count: 8,
        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };

    assert_eq!(raw_32k.physical_blocks(BLOCK_SIZE), 8);
    assert_eq!(
        raw_32k.physical_pbas(BLOCK_SIZE).collect::<Vec<_>>(),
        (100..108).map(Pba).collect::<Vec<_>>()
    );
}

#[test]
fn blockmap_reference_checks_cover_tail_pbas_in_multi_block_units() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    let mapping = BlockmapValue {
        pba: Pba(100),
        compression: 1,
        unit_compressed_size: BLOCK_SIZE + 901,
        unit_original_size: BLOCK_SIZE * 3,
        unit_lba_count: 3,
        offset_in_unit: 0,
        crc32: 0x1234_5678,
        slot_offset: 0,
        flags: 0,
    };

    store
        .atomic_batch_write(&vol_id, &[(Lba(0), mapping)], 1)
        .unwrap();

    assert!(store.has_any_blockmap_ref(Pba(100)).unwrap());
    assert!(store.has_any_blockmap_ref(Pba(101)).unwrap());
    assert!(!store.has_any_blockmap_ref(Pba(102)).unwrap());
    assert_eq!(
        store
            .referenced_extents(&[(Pba(101), 1), (Pba(99), 3), (Pba(102), 1)])
            .unwrap(),
        vec![true, true, false],
    );
    assert_eq!(
        store.iter_allocated_blocks().unwrap(),
        vec![Pba(100), Pba(101)]
    );
}

#[test]
fn refcount_roundtrip() {
    let pba = Pba(12345);
    let key = encode_refcount_key(pba);
    assert_eq!(decode_refcount_key(&key), Some(pba));

    let val = encode_refcount_value(7);
    assert_eq!(decode_refcount_value(&val), Some(7));
}

// --- store tests ---

fn test_config(dir: &std::path::Path) -> MetaConfig {
    MetaConfig {
        path: Some(dir.to_path_buf()),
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
    }
}

fn test_volume() -> VolumeConfig {
    VolumeConfig {
        id: VolumeId("test-vol".into()),
        size_bytes: 1024 * 1024 * 1024,
        block_size: 4096,
        compression: CompressionAlgo::Lz4,
        created_at: 1700000000,
        zone_count: 4,
    }
}

/// Ensure the per-volume blockmap CF exists for tests that skip put_volume.
fn ensure_blockmap_cf(store: &MetaStore, vol_id: &str) {
    store.create_blockmap_cf(vol_id).unwrap();
}

#[test]
fn volume_crud() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let vol = test_volume();
    store.put_volume(&vol).unwrap();

    let loaded = store.get_volume(&vol.id).unwrap().unwrap();
    assert_eq!(loaded.id, vol.id);
    assert_eq!(loaded.size_bytes, vol.size_bytes);

    let volumes = store.list_volumes().unwrap();
    assert_eq!(volumes.len(), 1);

    store.delete_volume(&vol.id).unwrap();
    assert!(store.get_volume(&vol.id).unwrap().is_none());
}

#[test]
fn blockmap_crud() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    let val = BlockmapValue {
        pba: Pba(100),
        compression: 1,
        unit_compressed_size: 2048,
        unit_original_size: 4096,

        unit_lba_count: 1,

        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };

    store.put_mapping(&vol_id, Lba(0), &val).unwrap();
    let loaded = store.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    assert_eq!(loaded, val);

    assert!(store.get_mapping(&vol_id, Lba(1)).unwrap().is_none());

    store.delete_mapping(&vol_id, Lba(0)).unwrap();
    assert!(store.get_mapping(&vol_id, Lba(0)).unwrap().is_none());
}

#[test]
fn blockmap_range_query() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    for i in 0..10 {
        let val = BlockmapValue {
            pba: Pba(i * 10),
            compression: 1,
            unit_compressed_size: 4000,
            unit_original_size: 4096,

            unit_lba_count: 1,

            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.put_mapping(&vol_id, Lba(i), &val).unwrap();
    }

    let range = store.get_mappings_range(&vol_id, Lba(3), Lba(7)).unwrap();
    assert_eq!(range.len(), 4);
    assert_eq!(range[0].0, Lba(3));
    assert_eq!(range[3].0, Lba(6));
}

/// Phase 5: standalone increment_refcount / decrement_refcount were
/// retired; rc moves only via lineage events. The remaining surface
/// is the test-only seed helper, which routes through metadb's
/// `incref_pba` (PromotionChunk under the hood).
#[test]
fn refcount_seed_helper_round_trip() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    assert_eq!(store.get_refcount(Pba(42)).unwrap(), 0);
    store.set_refcount(Pba(42), 2).unwrap();
    assert_eq!(store.get_refcount(Pba(42)).unwrap(), 2);
    store.set_refcount(Pba(42), 0).unwrap();
    assert_eq!(store.get_refcount(Pba(42)).unwrap(), 0);
}

#[test]
fn atomic_write_mapping() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    let val = BlockmapValue {
        pba: Pba(50),
        compression: 0,
        unit_compressed_size: 4096,
        unit_original_size: 4096,

        unit_lba_count: 1,

        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };

    store.atomic_write_mapping(&vol_id, Lba(10), &val).unwrap();

    let loaded = store.get_mapping(&vol_id, Lba(10)).unwrap().unwrap();
    assert_eq!(loaded.pba, Pba(50));
    // Phase 5: hot-path L2pRemap is rc-neutral. PBA reclamation moves
    // to the dead-list / Lineage GC path; rc only tracks "shared via
    // dedup_index" / promotion-walker references.
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 0);
}

#[test]
fn atomic_remap() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    let old_val = BlockmapValue {
        pba: Pba(100),
        compression: 1,
        unit_compressed_size: 2000,
        unit_original_size: 4096,

        unit_lba_count: 1,

        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };
    store
        .atomic_write_mapping(&vol_id, Lba(5), &old_val)
        .unwrap();

    let new_val = BlockmapValue {
        pba: Pba(200),
        compression: 2,
        unit_compressed_size: 1500,
        unit_original_size: 4096,

        unit_lba_count: 1,

        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };
    store
        .atomic_remap(&vol_id, Lba(5), Some(Pba(100)), &new_val)
        .unwrap();

    let loaded = store.get_mapping(&vol_id, Lba(5)).unwrap().unwrap();
    assert_eq!(loaded.pba, Pba(200));
    // Phase 5: hot-path L2pRemap is rc-neutral. The mapping flip
    // succeeds but rc bookkeeping is owned by lineage events.
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 0);
}

/// Crash-recovery of an L2P remap committed via the metadb commit lane.
///
/// Post-Phase-D metadb has no WAL of its own — data-plane ops (`atomic_*`)
/// rely on the LV2 buffer ring + a metadb checkpoint to land on disk.
/// Standalone `MetaStore` (no engine, no buffer) has no buffer ring, so
/// the only path to durability is an explicit `sync_durable()` between
/// commit and drop — that drives a checkpoint that folds the in-memory
/// L2P state into manifest pages.
#[test]
fn checkpoint_recovery() {
    let dir = tempdir().unwrap();
    let vol_id = VolumeId("test-vol".into());

    {
        let store = MetaStore::open(&test_config(dir.path())).unwrap();
        ensure_blockmap_cf(&store, "test-vol");
        let val = BlockmapValue {
            pba: Pba(77),
            compression: 1,
            unit_compressed_size: 3000,
            unit_original_size: 4096,

            unit_lba_count: 1,

            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.atomic_write_mapping(&vol_id, Lba(42), &val).unwrap();
        store.sync_durable().unwrap();
    }

    {
        let store = MetaStore::open(&test_config(dir.path())).unwrap();
        let loaded = store.get_mapping(&vol_id, Lba(42)).unwrap().unwrap();
        assert_eq!(loaded.pba, Pba(77));
        // Hot-path L2pRemap is rc-neutral. The mapping flip survives the
        // checkpoint but rc bookkeeping is owned by lineage events.
        assert_eq!(store.get_refcount(Pba(77)).unwrap(), 0);
    }
}

#[test]
fn iter_refcounts() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    store.set_refcount(Pba(10), 1).unwrap();
    store.set_refcount(Pba(20), 2).unwrap();
    store.set_refcount(Pba(30), 1).unwrap();

    let refs = store.iter_refcounts().unwrap();
    assert_eq!(refs.len(), 3);
    assert_eq!(refs[0].0, Pba(10));
    assert_eq!(refs[1].0, Pba(20));
    assert_eq!(refs[2].0, Pba(30));
}

// --- regression tests ---

/// Fix #6: deleting a volume must clean up its blockmap and refcount entries.
#[test]
fn delete_volume_frees_blockmap_and_refcount() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let vol = test_volume();
    store.put_volume(&vol).unwrap();

    let vol_id = &vol.id;

    // Write several block mappings for this volume
    for i in 0..5 {
        let val = BlockmapValue {
            pba: Pba(100 + i),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,

            unit_lba_count: 1,

            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.atomic_write_mapping(vol_id, Lba(i), &val).unwrap();
    }

    // Phase 5: hot-path L2pRemap is rc-neutral, so fresh writes leave
    // rc(pba) == 0. delete_volume still surfaces every mapping as a
    // cleanup because the post-apply `multi_get_refcounts` filter
    // includes any PBA whose rc is 0.
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(104)).unwrap(), 0);

    // Delete volume
    let freed = store.delete_volume(&vol.id).unwrap();
    assert_eq!(freed, [Extent::new(Pba(100), 5)]);

    // Volume record gone
    assert!(store.get_volume(&vol.id).unwrap().is_none());

    // Blockmap entries gone
    assert!(store.get_mapping(vol_id, Lba(0)).unwrap().is_none());
    assert!(store.get_mapping(vol_id, Lba(4)).unwrap().is_none());

    // Refcount entries gone
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(104)).unwrap(), 0);

    // iter_refcounts should return nothing for these PBAs
    let refs = store.iter_refcounts().unwrap();
    assert!(refs.is_empty());
}

/// Delete a nonexistent volume returns empty freed list, no error.
#[test]
fn delete_nonexistent_volume() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let freed = store.delete_volume(&VolumeId("ghost".into())).unwrap();
    assert!(freed.is_empty());
}

/// get_volume for nonexistent -> None.
#[test]
fn get_nonexistent_volume() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    assert!(store
        .get_volume(&VolumeId("nope".into()))
        .unwrap()
        .is_none());
}

/// list_volumes on empty DB -> empty vec.
#[test]
fn list_volumes_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    assert!(store.list_volumes().unwrap().is_empty());
}

/// Multiple volumes can coexist.
#[test]
fn multiple_volumes() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    for i in 0..5 {
        let vol = VolumeConfig {
            id: VolumeId(format!("vol-{}", i)),
            size_bytes: (i + 1) * 1024 * 1024,
            block_size: 4096,
            compression: CompressionAlgo::Lz4,
            created_at: 1700000000 + i,
            zone_count: 4,
        };
        store.put_volume(&vol).unwrap();
    }

    let volumes = store.list_volumes().unwrap();
    assert_eq!(volumes.len(), 5);
}

/// Schema decode with wrong-length inputs -> None.
#[test]
fn schema_decode_bad_lengths() {
    assert!(decode_blockmap_key(&[0u8; 5]).is_none());
    assert!(decode_blockmap_key(&[0u8; 12]).is_none());
    assert!(decode_blockmap_value(&[0u8; 3]).is_none());
    assert!(decode_refcount_key(&[0u8; 3]).is_none());
    assert!(decode_refcount_value(&[0u8; 2]).is_none());
}

/// get_mapping for nonexistent key -> None.
#[test]
fn get_nonexistent_mapping() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    assert!(store.get_mapping(&vol_id, Lba(999)).unwrap().is_none());
}

/// Empty range query returns empty vec.
#[test]
fn range_query_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    let range = store.get_mappings_range(&vol_id, Lba(0), Lba(100)).unwrap();
    assert!(range.is_empty());
}

/// Phase 5: delete_volume with multiple LBAs pointing to the same PBA (dedup
/// scenario) is PBA **rc-neutral** — it drains the L2P mappings but does NOT
/// decref the (dedup-membership) refcount. A PBA whose rc stays > 0 is not
/// freed by delete; physical reclaim of a stale-positive dedup PBA is the
/// reclaim scan's job (docs/reclaim-architecture-map.md §3c). Mirrors the
/// metadb-side fix in commit 7c80fc1 (`b2_buffer_range_delete_drains_buffer`).
#[test]
fn delete_volume_shared_pba_refcount() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let vol = test_volume();
    store.put_volume(&vol).unwrap();
    let vol_id = &vol.id;

    // Simulate dedup: 3 LBAs all point to PBA 500, refcount = 3
    let shared_pba = Pba(500);
    store.set_refcount(shared_pba, 3).unwrap();
    for lba in 0..3u64 {
        let val = BlockmapValue {
            pba: shared_pba,
            compression: 1,
            unit_compressed_size: 2000,
            unit_original_size: 4096,

            unit_lba_count: 1,

            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.put_mapping(vol_id, Lba(lba), &val).unwrap();
    }

    let freed = store.delete_volume(&vol.id).unwrap();

    // Phase 5: rc-neutral delete. rc was seeded to 3 (simulating a
    // dedup-shared PBA); the rc-neutral delete leaves it at 3, so the PBA is
    // NOT freed and no cleanup payload is returned. (Pre-Phase-5 this
    // expected 3 - 3 = 0 with the PBA freed.)
    assert!(freed.is_empty());
    assert_eq!(store.get_refcount(shared_pba).unwrap(), 3);
}

/// Phase 5: delete_volume is PBA rc-neutral, so a shared PBA's refcount is
/// left untouched (not decremented by the volume's mapping count) and the PBA
/// stays live. PBA should NOT be freed.
#[test]
fn delete_volume_shared_pba_partial_decrement() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let vol = test_volume();
    store.put_volume(&vol).unwrap();
    let vol_id = &vol.id;

    // PBA 600 has refcount 5 (2 from this volume + 3 from another)
    let shared_pba = Pba(600);
    store.set_refcount(shared_pba, 5).unwrap();
    for lba in 0..2u64 {
        let val = BlockmapValue {
            pba: shared_pba,
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,

            unit_lba_count: 1,

            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.put_mapping(vol_id, Lba(lba), &val).unwrap();
    }

    let freed = store.delete_volume(&vol.id).unwrap();

    // Phase 5: rc-neutral delete. The 2 deleted mappings do NOT decref; rc
    // stays at the seeded 5, so the PBA is still live and no cleanup payload
    // is returned to the post-commit cleanup channel. (Pre-Phase-5 this
    // expected 5 - 2 = 3.)
    assert!(freed.is_empty());
    assert_eq!(store.get_refcount(shared_pba).unwrap(), 5);
}

/// Fix: volume ID too long is rejected at creation.
#[test]
fn reject_volume_id_too_long() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let long_name = "x".repeat(256); // 256 > MAX 255
    let vol = VolumeConfig {
        id: VolumeId(long_name),
        size_bytes: 1024 * 1024,
        block_size: 4096,
        compression: CompressionAlgo::None,
        created_at: 0,
        zone_count: 1,
    };
    assert!(store.put_volume(&vol).is_err());
}

/// Fix: empty volume ID is rejected.
#[test]
fn reject_volume_id_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let vol = VolumeConfig {
        id: VolumeId(String::new()),
        size_bytes: 1024 * 1024,
        block_size: 4096,
        compression: CompressionAlgo::None,
        created_at: 0,
        zone_count: 1,
    };
    assert!(store.put_volume(&vol).is_err());
}

/// Volume ID at exactly 255 bytes is accepted.
#[test]
fn accept_volume_id_max_length() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let name = "v".repeat(255);
    let vol = VolumeConfig {
        id: VolumeId(name),
        size_bytes: 1024 * 1024,
        block_size: 4096,
        compression: CompressionAlgo::None,
        created_at: 0,
        zone_count: 1,
    };
    assert!(store.put_volume(&vol).is_ok());
}

// --- multi_get_mappings tests ---

#[test]
fn multi_get_mappings_basic() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Write 5 mappings
    for i in 0..5u64 {
        let val = BlockmapValue {
            pba: Pba(100 + i),
            compression: 1,
            unit_compressed_size: 4000,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.put_mapping(&vol_id, Lba(i), &val).unwrap();
    }

    // Multi-get all 5
    let lbas: Vec<Lba> = (0..5).map(Lba).collect();
    let results = store.multi_get_mappings(&vol_id, &lbas).unwrap();
    assert_eq!(results.len(), 5);
    for (i, result) in results.iter().enumerate() {
        let val = result.as_ref().unwrap();
        assert_eq!(val.pba, Pba(100 + i as u64));
    }
}

#[test]
fn multi_get_mappings_with_gaps() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Only write LBA 0 and 2, skip 1 and 3
    for i in [0u64, 2] {
        let val = BlockmapValue {
            pba: Pba(100 + i),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        };
        store.put_mapping(&vol_id, Lba(i), &val).unwrap();
    }

    let lbas: Vec<Lba> = (0..4).map(Lba).collect();
    let results = store.multi_get_mappings(&vol_id, &lbas).unwrap();
    assert_eq!(results.len(), 4);
    assert!(results[0].is_some());
    assert!(results[1].is_none());
    assert!(results[2].is_some());
    assert!(results[3].is_none());
    assert_eq!(results[0].as_ref().unwrap().pba, Pba(100));
    assert_eq!(results[2].as_ref().unwrap().pba, Pba(102));
}

#[test]
fn multi_get_mappings_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());

    let results = store.multi_get_mappings(&vol_id, &[]).unwrap();
    assert!(results.is_empty());
}

// --- atomic_batch_write_multi tests ---

#[test]
fn atomic_batch_write_multi_single_unit() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    let batch_values = vec![
        (
            Lba(0),
            BlockmapValue {
                pba: Pba(200),
                compression: 1,
                unit_compressed_size: 2000,
                unit_original_size: 8192,
                unit_lba_count: 2,
                offset_in_unit: 0,
                crc32: 0,
                slot_offset: 0,
                flags: 0,
            },
        ),
        (
            Lba(1),
            BlockmapValue {
                pba: Pba(200),
                compression: 1,
                unit_compressed_size: 2000,
                unit_original_size: 8192,
                unit_lba_count: 2,
                offset_in_unit: 1,
                crc32: 0,
                slot_offset: 0,
                flags: 0,
            },
        ),
    ];
    let units = vec![(&vol_id, batch_values.as_slice(), 2u32)];

    store.atomic_batch_write_multi(&units).unwrap();

    let m0 = store.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    assert_eq!(m0.pba, Pba(200));
    assert_eq!(m0.offset_in_unit, 0);
    let m1 = store.get_mapping(&vol_id, Lba(1)).unwrap().unwrap();
    assert_eq!(m1.offset_in_unit, 1);
    // Phase 5: `new_refcount` argument is accepted for backward
    // compatibility but ignored; hot-path L2pRemap is rc-neutral.
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 0);
}

#[test]
fn atomic_batch_write_multi_two_units_different_pbas() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_a = VolumeId("vol-a".into());
    let vol_b = VolumeId("vol-b".into());
    ensure_blockmap_cf(&store, "vol-a");
    ensure_blockmap_cf(&store, "vol-b");

    let batch_a = vec![(
        Lba(0),
        BlockmapValue {
            pba: Pba(300),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];
    let batch_b = vec![(
        Lba(0),
        BlockmapValue {
            pba: Pba(400),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];
    let units = vec![
        (&vol_a, batch_a.as_slice(), 1u32),
        (&vol_b, batch_b.as_slice(), 1u32),
    ];
    store.atomic_batch_write_multi(&units).unwrap();

    assert_eq!(
        store.get_mapping(&vol_a, Lba(0)).unwrap().unwrap().pba,
        Pba(300)
    );
    assert_eq!(
        store.get_mapping(&vol_b, Lba(0)).unwrap().unwrap().pba,
        Pba(400)
    );
    // Phase 5: hot-path is rc-neutral; the `new_refcount` argument is
    // accepted but ignored.
    assert_eq!(store.get_refcount(Pba(300)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(400)).unwrap(), 0);
}

#[test]
fn atomic_batch_write_multi_with_decrements() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Write initial mapping at PBA 50 with refcount 3
    let initial = vec![(
        Lba(0),
        BlockmapValue {
            pba: Pba(50),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];
    store.atomic_batch_write(&vol_id, &initial, 3).unwrap();
    // Phase 5: hot-path is rc-neutral; seed rc explicitly so the
    // post-overwrite cleanup path has something to observe.
    store.set_refcount(Pba(50), 3).unwrap();
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 3);

    // Overwrite Lba(0) with new PBA 60. Phase 5 hot-path neither
    // increfs new nor decrefs old; the dead-list / Lineage GC path
    // owns retirement.
    let new_batch = vec![(
        Lba(0),
        BlockmapValue {
            pba: Pba(60),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];

    let units = vec![(&vol_id, new_batch.as_slice(), 1u32)];
    store.atomic_batch_write_multi(&units).unwrap();

    assert_eq!(
        store.get_mapping(&vol_id, Lba(0)).unwrap().unwrap().pba,
        Pba(60)
    );
    assert_eq!(store.get_refcount(Pba(60)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 3); // unchanged
}

#[test]
fn zero_mapping_does_not_refcount_pba_zero_and_can_be_overwritten() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    store
        .atomic_batch_write(&vol_id, &[(Lba(0), BlockmapValue::zero())], 0)
        .unwrap();
    let zero = store.get_mapping(&vol_id, Lba(0)).unwrap().unwrap();
    assert!(zero.is_zero());
    assert_eq!(store.get_refcount(Pba(0)).unwrap(), 0);
    assert_eq!(store.iter_allocated_blocks().unwrap(), Vec::new());

    let nonzero = BlockmapValue {
        pba: Pba(55),
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: 0x1234,
        slot_offset: 0,
        flags: 0,
    };
    let freed = store
        .atomic_batch_write(&vol_id, &[(Lba(0), nonzero)], 1)
        .unwrap();
    assert!(freed.is_empty());
    assert_eq!(store.get_refcount(Pba(0)).unwrap(), 0);
    // Phase 5: hot-path is rc-neutral; `new_refcount` is ignored.
    assert_eq!(store.get_refcount(Pba(55)).unwrap(), 0);

    let freed = store
        .atomic_batch_write(&vol_id, &[(Lba(0), BlockmapValue::zero())], 0)
        .unwrap();
    assert_eq!(store.get_refcount(Pba(55)).unwrap(), 0);
    // Phase 5: hot-path L2pRemap does not surface freed PBAs in the
    // adapter's cleanup map (apply returns `freed_pba: None`). PBA 55
    // is captured into the volume's dead-list by `record_dead` and
    // reclaimed via Lineage GC → `FreePbas` → `drain_lineage_freed_pbas`
    // (exercised by `delete_volume`'s post-apply rc=0 filter and by
    // background sweeps; no Lineage GC worker runs in this unit-test
    // context, so the cleanup map is empty here).
    assert!(freed.is_empty());
    assert_eq!(store.get_refcount(Pba(0)).unwrap(), 0);
}

#[test]
fn atomic_batch_write_multi_aggregates_decrements_across_units() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol_id = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Set up: Lba(0), Lba(10), Lba(20) all map to PBA 50 with refcount 3
    let bv50 = BlockmapValue {
        pba: Pba(50),
        compression: 0,
        unit_compressed_size: 4096,
        unit_original_size: 4096,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    };
    let initial = vec![(Lba(0), bv50), (Lba(10), bv50), (Lba(20), bv50)];
    store.atomic_batch_write(&vol_id, &initial, 3).unwrap();
    // Phase 5: seed rc explicitly because hot-path L2pRemap is
    // rc-neutral.
    store.set_refcount(Pba(50), 3).unwrap();
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 3);

    // Two units overwrite Lba(10) and Lba(20) to new PBAs. Phase 5:
    // hot path is rc-neutral, so PBA 50 is not auto-decremented by
    // the overwrite (eventual reclaim flows via dead-list / Lineage
    // GC).
    let batch_a = vec![(
        Lba(10),
        BlockmapValue {
            pba: Pba(70),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];
    let batch_b = vec![(
        Lba(20),
        BlockmapValue {
            pba: Pba(80),
            compression: 0,
            unit_compressed_size: 4096,
            unit_original_size: 4096,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: 0,
            slot_offset: 0,
            flags: 0,
        },
    )];

    let units = vec![
        (&vol_id, batch_a.as_slice(), 1u32),
        (&vol_id, batch_b.as_slice(), 1u32),
    ];
    store.atomic_batch_write_multi(&units).unwrap();

    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 3); // unchanged
    assert_eq!(store.get_refcount(Pba(70)).unwrap(), 0);
    assert_eq!(store.get_refcount(Pba(80)).unwrap(), 0);
}

#[test]
fn atomic_batch_write_multi_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    // Empty batch should be a no-op
    store.atomic_batch_write_multi(&[]).unwrap();
}

// --- atomic_batch_dedup_hits tests ---

fn make_bv(pba: u64, compressed: u32, lba_count: u16, offset: u16) -> BlockmapValue {
    BlockmapValue {
        pba: Pba(pba),
        compression: 0,
        unit_compressed_size: compressed,
        unit_original_size: 4096 * lba_count as u32,
        unit_lba_count: lba_count,
        offset_in_unit: offset,
        crc32: 0,
        slot_offset: 0,
        flags: 0,
    }
}

/// Create a unique ContentHash from a u8 seed.
fn test_hash(seed: u8) -> ContentHash {
    [seed; 8]
}

fn dedup_entry_from_blockmap(value: &BlockmapValue) -> DedupEntry {
    DedupEntry {
        pba: value.pba,
        slot_offset: value.slot_offset,
        compression: value.compression,
        unit_compressed_size: value.unit_compressed_size,
        unit_original_size: value.unit_original_size,
        unit_lba_count: value.unit_lba_count,
        offset_in_unit: value.offset_in_unit,
        crc32: value.crc32,
    }
}

/// Register forward dedup entries that the dedup hit path has already
/// verified against LV3 content.
fn register_dedup_entries(store: &MetaStore, pba: u64, hashes: &[ContentHash]) {
    let entries: Vec<(ContentHash, DedupEntry)> = hashes
        .iter()
        .map(|h| {
            (
                *h,
                DedupEntry {
                    pba: Pba(pba),
                    slot_offset: 0,
                    compression: 0,
                    unit_compressed_size: 4096,
                    unit_original_size: 4096,
                    unit_lba_count: 1,
                    offset_in_unit: 0,
                    crc32: 0,
                },
            )
        })
        .collect();
    store.put_dedup_entries(&entries).unwrap();
}

#[test]
fn put_dedup_entries_splits_large_batches() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();

    let mut entries = Vec::new();
    for idx in 0..2500u64 {
        let mut hash = [0u8; 8];
        hash[..8].copy_from_slice(&idx.to_be_bytes());
        entries.push((
            hash,
            DedupEntry {
                pba: Pba(10_000 + idx),
                slot_offset: 0,
                compression: 0,
                unit_compressed_size: 4096,
                unit_original_size: 4096,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: idx as u32,
            },
        ));
    }

    store.put_dedup_entries(&entries).unwrap();

    for (hash, expected) in [
        entries[0],
        entries[1023],
        entries[1024],
        entries[2047],
        entries[2048],
        entries[2499],
    ] {
        assert_eq!(store.get_dedup_entry(&hash).unwrap(), Some(expected));
    }

    let stats = store.memory_stats().unwrap();
    assert!(
        stats.wal_batch_bytes_max < 16 * 1024 * 1024,
        "dedup registration batches must stay below WAL_MAX_BODY"
    );
}

#[test]
fn batch_dedup_hits_basic() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Set up target PBA 100 with refcount 5
    store.set_refcount(Pba(100), 5).unwrap();
    let h = [test_hash(1), test_hash(2), test_hash(3)];
    register_dedup_entries(&store, 100, &h);

    // Three hits, no old mapping, all targeting PBA 100
    let hits = vec![
        (Lba(0), make_bv(100, 4096, 1, 0), h[0]),
        (Lba(1), make_bv(100, 4096, 1, 0), h[1]),
        (Lba(2), make_bv(100, 4096, 1, 0), h[2]),
    ];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    assert_eq!(results.len(), 3);
    for r in &results {
        match r {
            DedupHitResult::Accepted(None) => {}
            _ => panic!("expected Ok(None) for hit with no old mapping"),
        }
    }
    // Refcount should be 5 + 3 = 8
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 8);
    // Blockmap entries should be written
    assert!(store.get_mapping(&vol, Lba(0)).unwrap().is_some());
    assert!(store.get_mapping(&vol, Lba(1)).unwrap().is_some());
    assert!(store.get_mapping(&vol, Lba(2)).unwrap().is_some());
}

#[test]
fn batch_dedup_hits_rejected_target_freed() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // PBA 100 alive, PBA 200 freed (refcount 0)
    store.set_refcount(Pba(100), 2).unwrap();
    let h0 = test_hash(1);
    let h1 = test_hash(2);
    register_dedup_entries(&store, 100, &[h0]);
    register_dedup_entries(&store, 200, &[h1]);
    // Phase 5: `put_dedup_entries` (via DedupPut) bumps rc(target) by
    // 1. To model a *freed* PBA whose stale forward index hasn't been
    // cleaned yet, drive rc(200) back to 0 via FreePbas.
    store.set_refcount(Pba(200), 0).unwrap();

    let hits = vec![
        (Lba(0), make_bv(100, 4096, 1, 0), h0),
        (Lba(1), make_bv(200, 4096, 1, 0), h1),
    ];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    assert_eq!(results.len(), 2);
    match results[0] {
        DedupHitResult::Accepted(None) => {}
        _ => panic!("expected Ok(None) for PBA 100 hit"),
    }
    match results[1] {
        DedupHitResult::Rejected => {}
        _ => panic!("expected Rejected for freed PBA 200"),
    }
    // Phase 5: register +1, hit on 100 is rc-neutral L2pRemap → rc=3.
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 3);
    // PBA 200 should remain 0
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 0);
    // Only LBA 0 should have blockmap entry
    assert!(store.get_mapping(&vol, Lba(0)).unwrap().is_some());
    assert!(store.get_mapping(&vol, Lba(1)).unwrap().is_none());
}

#[test]
fn batch_dedup_hits_same_pba_refresh() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // LBA 5 already maps to PBA 100
    let existing = make_bv(100, 4096, 1, 0);
    store.atomic_write_mapping(&vol, Lba(5), &existing).unwrap();

    // Dedup hit targets the same PBA 100 → blockmap refresh, no
    // refcount change from the hit itself. Phase 5: capture rc_before
    // AFTER register_dedup_entries because `put_dedup_entries` issues
    // a `DedupPut` which now increfs by 1.
    let h = test_hash(1);
    register_dedup_entries(&store, 100, &[h]);
    let rc_before = store.get_refcount(Pba(100)).unwrap();
    let hits = vec![(Lba(5), make_bv(100, 4096, 1, 0), h)];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    match results[0] {
        DedupHitResult::Accepted(None) => {}
        _ => panic!("expected Accepted(None) for same-PBA hit"),
    }
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), rc_before);
}

#[test]
fn batch_dedup_hits_old_pba_decrement() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // LBA 5 maps to PBA 100 (refcount 3)
    let existing = make_bv(100, 4096, 1, 0);
    store.atomic_write_mapping(&vol, Lba(5), &existing).unwrap();
    store.set_refcount(Pba(100), 3).unwrap();
    // Target PBA 200 with refcount 5
    store.set_refcount(Pba(200), 5).unwrap();
    let h = test_hash(1);
    register_dedup_entries(&store, 200, &[h]); // Phase 5: rc(200) 5→6

    let hits = vec![(Lba(5), make_bv(200, 4096, 1, 0), h)];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    // Batched dedup hits return Accepted(None); old PBA info is in newly_zeroed
    match results[0] {
        DedupHitResult::Accepted(None) => {}
        _ => panic!("expected Accepted(None)"),
    }
    // PBA 200: set_refcount=5, register +1, L2pRemap rc-neutral = 6.
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 6);
    // Phase 5: L2pRemap is rc-neutral, so PBA 100 is NOT decremented
    // by the hit. Lineage GC handles eventual reclaim via dead-list.
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 3);
    // Blockmap should point to PBA 200 now
    let m = store.get_mapping(&vol, Lba(5)).unwrap().unwrap();
    assert_eq!(m.pba, Pba(200));
}

#[test]
fn batch_dedup_hits_multiple_same_target() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // All target PBA 100 with refcount 5, no old mappings
    store.set_refcount(Pba(100), 5).unwrap();
    let h = [test_hash(1), test_hash(2), test_hash(3)];
    register_dedup_entries(&store, 100, &h);
    let hits = vec![
        (Lba(10), make_bv(100, 4096, 1, 0), h[0]),
        (Lba(11), make_bv(100, 4096, 1, 0), h[1]),
        (Lba(12), make_bv(100, 4096, 1, 0), h[2]),
    ];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 8);
}

#[test]
fn batch_dedup_hits_multiple_decrement_same_old() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // 3 LBAs all map to PBA 100 (refcount 5)
    store.set_refcount(Pba(100), 5).unwrap();
    for i in 0..3 {
        let bv = make_bv(100, 4096, 1, 0);
        store.atomic_write_mapping(&vol, Lba(i), &bv).unwrap();
    }
    // Phase 5: atomic_write_mapping is rc-neutral, so the seed
    // set_refcount(100, 5) is still in effect here.
    store.set_refcount(Pba(100), 5).unwrap();
    // Target PBA 200 with refcount 10
    store.set_refcount(Pba(200), 10).unwrap();
    let h = [test_hash(1), test_hash(2), test_hash(3)];
    register_dedup_entries(&store, 200, &h); // Phase 5: rc(200) 10→13

    let hits = vec![
        (Lba(0), make_bv(200, 4096, 1, 0), h[0]),
        (Lba(1), make_bv(200, 4096, 1, 0), h[1]),
        (Lba(2), make_bv(200, 4096, 1, 0), h[2]),
    ];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    for r in &results {
        match r {
            DedupHitResult::Accepted(None) => {} // batched path returns None
            _ => panic!("expected Accepted(None) for overwrite hit"),
        }
    }
    // PBA 200: set=10, register +3, L2pRemap rc-neutral = 13.
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 13);
    // Phase 5: L2pRemap is rc-neutral; PBA 100 is NOT decremented by
    // the hits. Stays at the seeded value (5).
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 5);
}

#[test]
fn batch_dedup_hits_pba_is_both_target_and_old() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // LBA 5 maps to PBA 100 (refcount 3)
    store.set_refcount(Pba(100), 3).unwrap();
    store
        .atomic_write_mapping(&vol, Lba(5), &make_bv(100, 4096, 1, 0))
        .unwrap();
    store.set_refcount(Pba(100), 3).unwrap();

    // PBA 200 with refcount 5
    store.set_refcount(Pba(200), 5).unwrap();

    // Hit 1: LBA 5 maps 100→200 (decrement 100, increment 200)
    // Hit 2: LBA 6 (no old mapping) targets 100 (increment 100)
    let h0 = test_hash(1);
    let h1 = test_hash(2);
    register_dedup_entries(&store, 200, &[h0]);
    register_dedup_entries(&store, 100, &[h1]);
    let hits = vec![
        (Lba(5), make_bv(200, 4096, 1, 0), h0),
        (Lba(6), make_bv(100, 4096, 1, 0), h1),
    ];
    let (results, _newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &hits).unwrap();
    assert_eq!(results.len(), 2);
    // Phase 5: L2pRemap (hits) is rc-neutral. Only DedupPut increfs.
    // PBA 100: set=3, register(h1)→100 +1 = 4. Hits don't move rc.
    assert_eq!(store.get_refcount(Pba(100)).unwrap(), 4);
    // PBA 200: set=5, register(h0)→200 +1 = 6. Hits don't move rc.
    assert_eq!(store.get_refcount(Pba(200)).unwrap(), 6);
}

#[test]
fn batch_dedup_hits_empty() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");
    let (results, newly_zeroed) = store.atomic_batch_dedup_hits(&vol, &[]).unwrap();
    assert!(results.is_empty());
    assert!(newly_zeroed.is_empty());
}

#[test]
fn delete_dedup_index_if_matches_requires_full_mapping_match() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let hash = test_hash(42);
    let old_mapping = make_bv(100, 4096, 1, 0);
    let colliding_mapping = BlockmapValue {
        pba: Pba(200),
        crc32: 0xCAFE_BABE,
        ..old_mapping
    };

    store
        .put_dedup_entries(&[(hash, dedup_entry_from_blockmap(&colliding_mapping))])
        .unwrap();

    assert!(
        !store
            .delete_dedup_index_if_matches(&hash, &old_mapping)
            .unwrap(),
        "same 64-bit hash must not delete a different PBA/mapping"
    );
    assert_eq!(
        store.get_dedup_entry(&hash).unwrap(),
        Some(dedup_entry_from_blockmap(&colliding_mapping))
    );

    assert!(
        store
            .delete_dedup_index_if_matches(&hash, &colliding_mapping)
            .unwrap(),
        "matching hash plus matching PBA/mapping should delete the forward entry"
    );
    assert!(store.get_dedup_entry(&hash).unwrap().is_none());
}

// --- merge-based decrement tests for atomic_batch_write_packed ---

#[test]
fn batch_write_packed_merge_decrement() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Pre-existing: LBA 0,1 map to PBA 50 with refcount 5
    store.set_refcount(Pba(50), 5).unwrap();
    for i in 0..2 {
        store
            .atomic_write_mapping(&vol, Lba(i), &make_bv(50, 4096, 1, 0))
            .unwrap();
    }
    // Phase 5: atomic_write_mapping is rc-neutral; seed survives.
    store.set_refcount(Pba(50), 5).unwrap();

    // Write packed slot with PBA 300 containing LBA 0,1
    let batch = vec![
        (vol.clone(), Lba(0), make_bv(300, 2000, 2, 0)),
        (vol.clone(), Lba(1), make_bv(300, 2000, 2, 1)),
    ];
    let old_meta = store
        .atomic_batch_write_packed(&batch, Pba(300), 2)
        .unwrap();

    // Phase 5: hot-path L2pRemap is rc-neutral; PBA 50 is NOT
    // auto-decremented by the overwrite (Lineage GC handles eventual
    // reclaim).
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 5);
    // Phase 5: `new_refcount` arg is ignored; PBA 300 rc stays 0.
    assert_eq!(store.get_refcount(Pba(300)).unwrap(), 0);
    // No cleanup payload because PBA 50's rc is still > 0 in the
    // post-apply filter.
    assert!(old_meta.is_empty());
}

#[test]
fn batch_write_packed_merge_decrement_to_zero() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // PBA 50 with refcount 1, LBA 0 maps to it
    store.set_refcount(Pba(50), 1).unwrap();
    store
        .atomic_write_mapping(&vol, Lba(0), &make_bv(50, 4096, 1, 0))
        .unwrap();
    store.set_refcount(Pba(50), 1).unwrap();

    // Overwrite with PBA 300. Phase 5: hot-path is rc-neutral, so
    // PBA 50 is NOT auto-decremented. The seeded rc=1 persists until
    // Lineage GC retires it.
    let batch = vec![(vol.clone(), Lba(0), make_bv(300, 2000, 1, 0))];
    store
        .atomic_batch_write_packed(&batch, Pba(300), 1)
        .unwrap();

    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 1);
    // Phase 5: `new_refcount` is ignored; PBA 300 rc stays 0.
    assert_eq!(store.get_refcount(Pba(300)).unwrap(), 0);
}

// --- merge-based decrement tests for atomic_batch_write_multi ---

#[test]
fn batch_write_multi_merge_decrement_only() {
    let dir = tempdir().unwrap();
    let store = MetaStore::open(&test_config(dir.path())).unwrap();
    let vol = VolumeId("test-vol".into());
    ensure_blockmap_cf(&store, "test-vol");

    // Pre-existing: LBA 0 maps to PBA 50 (refcount 3)
    store.set_refcount(Pba(50), 3).unwrap();
    store
        .atomic_write_mapping(&vol, Lba(0), &make_bv(50, 4096, 1, 0))
        .unwrap();
    store.set_refcount(Pba(50), 3).unwrap();

    // Overwrite LBA 0 with PBA 400. Phase 5: hot-path L2pRemap is
    // rc-neutral; PBA 50 is NOT decremented and PBA 400 is NOT
    // increfed by the write.
    let batch_values = vec![(Lba(0), make_bv(400, 4096, 1, 0))];
    let units = vec![(&vol, batch_values.as_slice(), 1u32)];
    let old_meta = store.atomic_batch_write_multi(&units).unwrap();

    // PBA 50 still has its seeded rc=3, so no cleanup payload.
    assert!(old_meta.is_empty());
    assert_eq!(store.get_refcount(Pba(50)).unwrap(), 3);
    assert_eq!(store.get_refcount(Pba(400)).unwrap(), 0);
}
