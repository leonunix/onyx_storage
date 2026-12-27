use super::*;

#[test]
fn dedup_hit_cleanup_deduplicates_repeated_old_pbas() {
    let (meta, _pool, _lifecycle, _allocator, io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();
    let vol = VolumeId("flush-race".into());
    let old_pba = Pba(100);
    let new_pba = Pba(200);

    for lba in 0..3u64 {
        meta.put_mapping(
            &vol,
            Lba(lba),
            &BlockmapValue {
                pba: old_pba,
                compression: 0,
                unit_compressed_size: BLOCK_SIZE,
                unit_original_size: BLOCK_SIZE,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: 0,
                slot_offset: 0,
                flags: 0,
            },
        )
        .unwrap();
    }
    meta.set_refcount(old_pba, 3).unwrap();
    meta.set_refcount(new_pba, 8).unwrap();

    // Each LBA needs a forward dedup entry for the hit path.
    let hash_0: ContentHash = [0x01; 8];
    let hash_1: ContentHash = [0x02; 8];
    let hash_2: ContentHash = [0x03; 8];
    meta.put_dedup_entries(&[
        (
            hash_0,
            DedupEntry {
                pba: new_pba,
                slot_offset: 0,
                compression: 0,
                unit_compressed_size: BLOCK_SIZE,
                unit_original_size: BLOCK_SIZE,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: 0,
            },
        ),
        (
            hash_1,
            DedupEntry {
                pba: new_pba,
                slot_offset: 0,
                compression: 0,
                unit_compressed_size: BLOCK_SIZE,
                unit_original_size: BLOCK_SIZE,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: 0,
            },
        ),
        (
            hash_2,
            DedupEntry {
                pba: new_pba,
                slot_offset: 0,
                compression: 0,
                unit_compressed_size: BLOCK_SIZE,
                unit_original_size: BLOCK_SIZE,
                unit_lba_count: 1,
                offset_in_unit: 0,
                crc32: 0,
            },
        ),
    ])
    .unwrap();

    let (_results, newly_zeroed) = meta
        .atomic_batch_dedup_hits(
            &vol,
            &[
                (
                    Lba(0),
                    BlockmapValue {
                        pba: new_pba,
                        compression: 0,
                        unit_compressed_size: BLOCK_SIZE,
                        unit_original_size: BLOCK_SIZE,
                        unit_lba_count: 1,
                        offset_in_unit: 0,
                        crc32: 0,
                        slot_offset: 0,
                        flags: 0,
                    },
                    hash_0,
                ),
                (
                    Lba(1),
                    BlockmapValue {
                        pba: new_pba,
                        compression: 0,
                        unit_compressed_size: BLOCK_SIZE,
                        unit_original_size: BLOCK_SIZE,
                        unit_lba_count: 1,
                        offset_in_unit: 0,
                        crc32: 0,
                        slot_offset: 0,
                        flags: 0,
                    },
                    hash_1,
                ),
                (
                    Lba(2),
                    BlockmapValue {
                        pba: new_pba,
                        compression: 0,
                        unit_compressed_size: BLOCK_SIZE,
                        unit_original_size: BLOCK_SIZE,
                        unit_lba_count: 1,
                        offset_in_unit: 0,
                        crc32: 0,
                        slot_offset: 0,
                        flags: 0,
                    },
                    hash_2,
                ),
            ],
        )
        .unwrap();

    // All 3 hits replace old_pba mappings. old_pba had refcount=3, all 3
    // decremented → refcount=0 → newly_zeroed should contain old_pba.
    assert_eq!(newly_zeroed.len(), 1);
    assert!(newly_zeroed.contains_key(&old_pba));
}

#[test]
fn dedup_worker_cleanup_can_race_with_scanner_cleanup_on_same_dead_pba() {
    let (meta, _pool, _lifecycle, allocator, io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let pba = allocator.allocate_one_for_lane(0).unwrap();
    let payload = vec![0xAB; BLOCK_SIZE as usize];
    io_engine.write_blocks(pba, &payload).unwrap();
    let hash: ContentHash = crate::meta::schema::compute_content_hash(&payload);
    let old_mapping = BlockmapValue {
        pba,
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: crc32fast::hash(&payload),
        slot_offset: 0,
        flags: 0,
    };
    meta.put_dedup_entries(&[(
        hash,
        DedupEntry {
            pba,
            slot_offset: old_mapping.slot_offset,
            compression: old_mapping.compression,
            unit_compressed_size: old_mapping.unit_compressed_size,
            unit_original_size: old_mapping.unit_original_size,
            unit_lba_count: old_mapping.unit_lba_count,
            offset_in_unit: old_mapping.offset_in_unit,
            crc32: old_mapping.crc32,
        },
    )])
    .unwrap();
    // Phase 5: `WalOp::DedupPut` increfs the head PBA's rc by 1 to
    // represent the "shared via dedup_index" reference.
    assert_eq!(meta.get_refcount(pba).unwrap(), 1);

    let allocator_scanner = allocator.clone();
    let metrics_scanner = metrics.clone();
    let scanner_cleanup = RemapCleanup {
        mappings: vec![old_mapping],
        ..cleanup_for_pba(pba, 1)
    };
    let worker_cleanup = scanner_cleanup.clone();
    let (ready_tx, ready_rx) = bounded::<()>(1);
    let (resume_tx, resume_rx) = bounded::<()>(1);

    let scanner = thread::spawn(move || {
        ready_tx.send(()).unwrap();
        resume_rx.recv().unwrap();
        BufferFlusher::cleanup_dead_pba_post_commit(
            &test_lifecycle(&allocator_scanner, &metrics_scanner),
            scanner_cleanup,
            "dedup_scanner_cleanup",
        );
    });

    ready_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("scanner-style cleanup should reach allocator handoff");

    BufferFlusher::cleanup_dead_pba_post_commit(
        &test_lifecycle(&allocator, &metrics),
        worker_cleanup,
        "dedup_worker_hit_cleanup",
    );

    resume_tx.send(()).unwrap();
    scanner.join().unwrap();
    // `dedup_index` is a verified cache now: allocator cleanup must not
    // try to reconstruct hashes from the old PBA. Stale forward entries
    // are repaired by foreground compare-put or background scrub.
    assert!(
        allocator.is_retired(pba),
        "PBA should be retired after cleanup"
    );
    assert_eq!(
        meta.get_dedup_entry(&hash).unwrap(),
        Some(old_mapping.to_dedup_entry())
    );
}

#[test]
fn dedup_cleanup_does_not_reconstruct_old_pba_for_index_delete() {
    let (meta, _pool, _lifecycle, allocator, io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let pba = allocator.allocate_one_for_lane(0).unwrap();
    let payload = vec![0xCD; BLOCK_SIZE as usize];
    io_engine.write_blocks(pba, &payload).unwrap();
    let hash: ContentHash = crate::meta::schema::compute_content_hash(&payload);
    let mapping = BlockmapValue {
        pba,
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: 0xDEADBEEF,
        slot_offset: 0,
        flags: 0,
    };
    meta.put_dedup_entries(&[(hash, mapping.to_dedup_entry())])
        .unwrap();

    BufferFlusher::cleanup_dead_pba_post_commit(
        &test_lifecycle(&allocator, &metrics),
        RemapCleanup {
            mappings: vec![mapping],
            ..cleanup_for_pba(pba, 1)
        },
        "dedup_cleanup_reconstruct_failure_test",
    );

    assert!(
        meta.get_dedup_entry(&hash).unwrap().is_some(),
        "allocator cleanup must leave dedup_index hints to verified repair/scrub"
    );
    assert_eq!(
        metrics
            .dedup_cleanup_reconstruct_errors
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        allocator.is_retired(pba),
        "allocator cleanup should retire the PBA for GC reclaim"
    );
}

#[test]
fn retired_reclaimer_skips_allocator_free_when_live_blockmap_ref_remains() {
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let pba = allocator.allocate_one_for_lane(0).unwrap();
    let mapping = BlockmapValue {
        pba,
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: 0x1234_5678,
        slot_offset: 0,
        flags: 0,
    };
    let vol = VolumeId("flush-race".into());
    meta.atomic_batch_write(&vol, &[(Lba(1234), mapping)], 1)
        .unwrap();
    meta.set_refcount(pba, 0).unwrap();

    BufferFlusher::cleanup_dead_pba_post_commit(
        &test_lifecycle(&allocator, &metrics),
        RemapCleanup {
            mappings: vec![mapping],
            ..cleanup_for_pba(pba, 1)
        },
        "live_ref_guard_test",
    );

    assert!(
        !allocator.is_free(pba),
        "cleanup must not return a live-referenced PBA to the allocator"
    );
    assert!(
        allocator.is_retired(pba),
        "cleanup only retires the PBA; final verification belongs to GC"
    );
    assert_eq!(
        crate::gc::runner::GcRunner::reclaim_retired_extents(
            &metrics,
            &meta,
            &allocator,
            &test_lifecycle(&allocator, &metrics),
            16,
            &AtomicBool::new(true),
            None,
            None,
        ),
        0,
        "GC must refuse to reclaim while blockmap still references the PBA"
    );
    assert!(
        !allocator.is_free(pba),
        "live-referenced retired PBA must not be returned to allocator"
    );
}

#[test]
fn retired_reclaimer_batches_one_scan_and_frees_only_unreferenced() {
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    // Two rc==0 retired PBAs, kept non-adjacent by an allocated gap block so
    // the allocator does not coalesce them into one extent: one is still
    // referenced by a live blockmap entry, the other is not. Batched reclaim
    // must free exactly the unreferenced one, in a SINGLE all-volume scan.
    let referenced_pba = allocator.allocate_one_for_lane(0).unwrap();
    let _gap = allocator.allocate_one_for_lane(0).unwrap();
    let free_pba = allocator.allocate_one_for_lane(0).unwrap();
    assert_ne!(
        referenced_pba.0 + 1,
        free_pba.0,
        "test needs a non-adjacent gap"
    );

    let mapping = BlockmapValue {
        pba: referenced_pba,
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: 0x1234_5678,
        slot_offset: 0,
        flags: 0,
    };
    let vol = VolumeId("flush-race".into());
    meta.atomic_batch_write(&vol, &[(Lba(7), mapping)], 1)
        .unwrap();
    meta.set_refcount(referenced_pba, 0).unwrap();
    meta.set_refcount(free_pba, 0).unwrap();

    allocator.retire_one(referenced_pba).unwrap();
    allocator.retire_one(free_pba).unwrap();

    let scans_before = metrics
        .gc_reclaim_blockmap_scans
        .load(std::sync::atomic::Ordering::Relaxed);
    let reclaimed = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        None,
        None,
    );

    assert_eq!(
        reclaimed, 1,
        "only the unreferenced rc==0 extent is reclaimed"
    );
    assert!(
        allocator.is_free(free_pba),
        "unreferenced rc==0 PBA returned to allocator"
    );
    assert!(
        !allocator.is_free(referenced_pba) && allocator.is_retired(referenced_pba),
        "live-referenced PBA must stay retired, not freed"
    );
    assert_eq!(
        metrics
            .gc_reclaim_blockmap_scans
            .load(std::sync::atomic::Ordering::Relaxed)
            - scans_before,
        1,
        "all survivors checked in a single batched all-volume scan"
    );
}

#[test]
fn duplicate_dead_pba_cleanup_callers_without_shared_lock_double_free() {
    let (meta, _pool, _lifecycle, allocator, io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let pba = allocator.allocate_one_for_lane(0).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(3));

    let run_cleanup =
        |meta: Arc<MetaStore>, allocator: Arc<SpaceAllocator>, barrier: Arc<std::sync::Barrier>| {
            thread::spawn(move || {
                assert_eq!(meta.get_refcount(pba).unwrap(), 0);
                barrier.wait();
                allocator.free_one(pba)
            })
        };

    let t1 = run_cleanup(meta.clone(), allocator.clone(), barrier.clone());
    let t2 = run_cleanup(meta.clone(), allocator.clone(), barrier.clone());
    barrier.wait();

    let results = [t1.join().unwrap(), t2.join().unwrap()];
    let ok = results.iter().filter(|r| r.is_ok()).count();
    // The losing caller hits SpaceAllocator's post-hazard-wait
    // detection, which formats the error as "overlaps free extent
    // ... after hazard wait". Either phrase ("overlaps free extent"
    // or the older "already free") signals double-free was caught.
    let already_free = results
        .iter()
        .filter_map(|r| r.as_ref().err())
        .filter(|e| {
            let msg = e.to_string();
            msg.contains("already free") || msg.contains("overlaps free extent")
        })
        .count();

    assert_eq!(ok, 1, "exactly one cleanup caller should win the free");
    assert_eq!(
        already_free, 1,
        "the second cleanup caller should hit allocator already-free"
    );
}

#[test]
fn dedup_worker_batches_hits_across_units() {
    let (meta, pool, lifecycle, allocator, io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();
    pool.durable_seq_handle().store(u64::MAX, Ordering::Release);

    let source = vec![0x7Bu8; BLOCK_SIZE as usize];
    let hash: ContentHash = crate::meta::schema::compute_content_hash(&source);
    let target = BlockmapValue {
        pba: Pba(77),
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: crc32fast::hash(&source),
        slot_offset: 0,
        flags: 0,
    };
    meta.set_refcount(target.pba, 1).unwrap();
    meta.put_dedup_entries(&[(
        hash,
        DedupEntry {
            pba: target.pba,
            slot_offset: target.slot_offset,
            compression: target.compression,
            unit_compressed_size: target.unit_compressed_size,
            unit_original_size: target.unit_original_size,
            unit_lba_count: target.unit_lba_count,
            offset_in_unit: target.offset_in_unit,
            crc32: target.crc32,
        },
    )])
    .unwrap();

    let (dedup_tx, dedup_rx) = bounded::<CoalesceUnit>(128);
    let (miss_tx, miss_rx) = bounded::<CoalesceUnit>(128);
    let (done_tx, done_rx) = unbounded::<Vec<u64>>();
    let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
    let running = AtomicBool::new(true);

    for i in 0..8u64 {
        let lba = Lba(10_000 + i);
        pool.note_latest_lba_seq_for_test("flush-race", lba, i, 1);
        dedup_tx
            .send(CoalesceUnit {
                shard_idx: 0,
                vol_id: "flush-race".into(),
                start_lba: lba,
                lba_count: 1,
                raw_blocks: vec![crate::buffer::pipeline::RawBlockRef {
                    payload: crate::mem::payload::Payload::from(source.clone()),
                    offset: 0,
                    relocation_source: None,
                }],
                compression: CompressionAlgo::None,
                vol_created_at: 1,
                seq_lba_ranges: vec![(i, lba, 1)],
                dedup_skipped: false,
                block_hashes: None,
                dedup_stale_repairs: None,
                dedup_completion: None,
                coalesced_at: std::time::Instant::now(),
            })
            .unwrap();
    }
    drop(dedup_tx);

    let candidate = crate::dedup::CandidateCache::new(8, 64);
    let miss_route = MissRoute::Fixed(miss_tx.clone());
    let done_route = DoneRoute::Fixed(done_tx.clone());
    BufferFlusher::dedup_loop(
        0,
        &dedup_rx,
        &miss_route,
        &meta,
        &pool,
        &lifecycle,
        &allocator,
        &done_route,
        &running,
        100,
        0,
        &metrics,
        &cleanup_tx,
        &candidate,
        // No verify in this unit-test path: hits trust hash. Tests
        // that need verify should construct their own ReadPool.
        None,
        &[],
        1,
        8,
        None,
    );
    drop(miss_tx);

    assert!(
        miss_rx.is_empty(),
        "all duplicate blocks should be handled as metadata-only hits"
    );

    let mut done = Vec::new();
    while let Ok(seqs) = done_rx.try_recv() {
        done.extend(seqs);
    }
    done.sort_unstable();
    assert_eq!(done, (0u64..8).collect::<Vec<_>>());

    for i in 0..8u64 {
        let mapping = meta
            .get_mapping(&VolumeId("flush-race".into()), Lba(10_000 + i))
            .unwrap()
            .unwrap();
        assert_eq!(mapping.pba, target.pba);
    }

    let snap = metrics.snapshot();
    assert_eq!(snap.dedup_hits, 8);
    assert_eq!(snap.dedup_misses, 0);
    assert_eq!(snap.dedup_hit_commit_ops, 8);
    assert_eq!(
        meta.memory_stats().unwrap().commit_attempts,
        2,
        "setup: put_dedup_entries (set_refcount now routes via lifecycle journal, \
         not commit_ops); the 8 hits should share one commit"
    );
}

#[test]
fn dedup_worker_routes_relocation_self_hit_to_miss() {
    let (meta, pool, lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();
    pool.durable_seq_handle().store(u64::MAX, Ordering::Release);

    let source = vec![0x6Du8; BLOCK_SIZE as usize];
    let hash: ContentHash = crate::meta::schema::compute_content_hash(&source);
    let target = BlockmapValue {
        pba: Pba(88),
        compression: 0,
        unit_compressed_size: BLOCK_SIZE,
        unit_original_size: BLOCK_SIZE,
        unit_lba_count: 1,
        offset_in_unit: 0,
        crc32: crc32fast::hash(&source),
        slot_offset: 0,
        flags: 0,
    };
    meta.set_refcount(target.pba, 1).unwrap();
    meta.put_dedup_entries(&[(hash, target.to_dedup_entry())])
        .unwrap();

    let lba = Lba(20_000);
    pool.note_latest_lba_seq_for_test("flush-race", lba, 7, 1);
    let (dedup_tx, dedup_rx) = bounded::<CoalesceUnit>(4);
    let (miss_tx, miss_rx) = bounded::<CoalesceUnit>(4);
    let (done_tx, done_rx) = unbounded::<Vec<u64>>();
    let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
    dedup_tx
        .send(CoalesceUnit {
            shard_idx: 0,
            vol_id: "flush-race".into(),
            start_lba: lba,
            lba_count: 1,
            raw_blocks: vec![crate::buffer::pipeline::RawBlockRef {
                payload: crate::mem::payload::Payload::from(source),
                offset: 0,
                relocation_source: Some(crate::space::extent::Extent::new(target.pba, 1)),
            }],
            compression: CompressionAlgo::None,
            vol_created_at: 1,
            seq_lba_ranges: vec![(7, lba, 1)],
            dedup_skipped: false,
            block_hashes: None,
            dedup_stale_repairs: None,
            dedup_completion: None,
            coalesced_at: std::time::Instant::now(),
        })
        .unwrap();
    drop(dedup_tx);

    let running = AtomicBool::new(true);
    let candidate = crate::dedup::CandidateCache::new(1, 4);
    let miss_route = MissRoute::Fixed(miss_tx.clone());
    let done_route = DoneRoute::Fixed(done_tx.clone());
    BufferFlusher::dedup_loop(
        0,
        &dedup_rx,
        &miss_route,
        &meta,
        &pool,
        &lifecycle,
        &allocator,
        &done_route,
        &running,
        100,
        0,
        &metrics,
        &cleanup_tx,
        &candidate,
        None,
        &[],
        1,
        8,
        None,
    );
    drop(miss_tx);

    let miss = miss_rx
        .try_recv()
        .expect("self-hit must be routed to writer");
    assert_eq!(miss.start_lba, lba);
    assert_eq!(
        miss.raw_blocks[0].relocation_source.unwrap().start,
        target.pba
    );
    assert!(done_rx.is_empty());
    assert!(meta
        .get_mapping(&VolumeId("flush-race".into()), lba)
        .unwrap()
        .is_none());
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.dedup_hits, 0);
    assert_eq!(snapshot.dedup_misses, 1);
    assert_eq!(snapshot.gc_defrag_dedup_hits_rejected, 1);
}

#[test]
fn dedup_worker_keeps_unsplit_all_miss_on_direct_completion_path() {
    let (meta, pool, lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();
    let payload = crate::mem::payload::Payload::from(vec![0x5Au8; BLOCK_SIZE as usize * 2]);
    let unit = CoalesceUnit {
        shard_idx: 0,
        vol_id: "flush-race".into(),
        start_lba: Lba(42),
        lba_count: 2,
        raw_blocks: vec![
            crate::buffer::pipeline::RawBlockRef {
                payload: payload.clone(),
                offset: 0,
                relocation_source: None,
            },
            crate::buffer::pipeline::RawBlockRef {
                payload,
                offset: BLOCK_SIZE as usize,
                relocation_source: None,
            },
        ],
        compression: CompressionAlgo::None,
        vol_created_at: 1,
        seq_lba_ranges: vec![(7, Lba(42), 2)],
        dedup_skipped: false,
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    };

    let (dedup_tx, dedup_rx) = bounded::<CoalesceUnit>(4);
    let (miss_tx, miss_rx) = bounded::<CoalesceUnit>(4);
    let (done_tx, done_rx) = unbounded::<Vec<u64>>();
    let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
    dedup_tx.send(unit).unwrap();
    drop(dedup_tx);

    BufferFlusher::dedup_loop(
        0,
        &dedup_rx,
        &MissRoute::Fixed(miss_tx.clone()),
        &meta,
        &pool,
        &lifecycle,
        &allocator,
        &DoneRoute::Fixed(done_tx.clone()),
        &AtomicBool::new(true),
        100,
        0,
        &metrics,
        &cleanup_tx,
        &crate::dedup::CandidateCache::new(1, 16),
        None,
        &[],
        1,
        1,
        None,
    );
    drop(miss_tx);

    let miss = miss_rx
        .recv()
        .expect("all-miss unit must continue to compress");
    assert_eq!(miss.start_lba, Lba(42));
    assert_eq!(miss.lba_count, 2);
    assert!(miss.block_hashes.is_some());
    assert!(
        miss.dedup_completion.is_none(),
        "an unsplit all-miss unit must retain direct writer completion"
    );
    assert!(
        done_rx.is_empty(),
        "dedup must not complete a miss before write"
    );
}

/// A shared dedup pool worker (`DedupConfig::shared_pool`) processes units
/// from ANY shard on one channel — it must route a miss to the shard that
/// produced it (`MissRoute::Shared`, indexed by `unit.shard_idx`), and a
/// completion to that same shard's `coalesce_loop` feedback channel
/// (`DoneRoute::Shared`) rather than to whichever lane the worker happened
/// to be spawned for. A misrouted `done_tx` in particular is silent: the
/// wrong `coalesce_loop`'s local `in_flight` map simply doesn't contain the
/// seq, so the decrement is a no-op and the ORIGINAL shard's seq never
/// clears — see `DoneRoute`'s doc comment. This test feeds ONE `dedup_loop`
/// call a two-shard mixed batch and asserts both routes land on the correct
/// lane, not just any lane.
#[test]
fn dedup_worker_shared_pool_routes_miss_and_done_by_unit_shard_idx() {
    let (meta, pool, lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let (dedup_tx, dedup_rx) = bounded::<CoalesceUnit>(8);
    // Two independent "lanes", each with its own miss/done channel — this
    // is what `lane_compress_txs` / `lane_done_txs` would build in
    // `runtime.rs` for a real shared pool.
    let (miss_tx_0, miss_rx_0) = bounded::<CoalesceUnit>(4);
    let (miss_tx_1, miss_rx_1) = bounded::<CoalesceUnit>(4);
    let (done_tx_0, done_rx_0) = unbounded::<Vec<u64>>();
    let (done_tx_1, done_rx_1) = unbounded::<Vec<u64>>();
    let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
    let miss_route = MissRoute::Shared(Arc::<[Sender<CoalesceUnit>]>::from(vec![
        miss_tx_0, miss_tx_1,
    ]));
    let done_route = DoneRoute::Shared(Arc::<[Sender<Vec<u64>>]>::from(vec![
        done_tx_0, done_tx_1,
    ]));

    // Unit A (shard 0): an all-zero block on a volume that was never
    // created. `commit_prepared_zero_blocks`'s generation check (`meta
    // .get_volume` -> `Ok(None)`) takes the "dead generation" shortcut,
    // which marks the LBA a hit unconditionally without touching
    // metadb — the simplest way to force an all-hit (no-miss) unit so
    // `finish_prepared_dedup_unit` takes the `done_route.send(...)` path.
    let zero_payload = crate::mem::payload::Payload::from(vec![0u8; BLOCK_SIZE as usize]);
    let unit_a = CoalesceUnit {
        shard_idx: 0,
        vol_id: "shared-pool-route-test-a".into(),
        start_lba: Lba(1),
        lba_count: 1,
        raw_blocks: vec![crate::buffer::pipeline::RawBlockRef {
            payload: zero_payload,
            offset: 0,
            relocation_source: None,
        }],
        compression: CompressionAlgo::None,
        vol_created_at: 1,
        seq_lba_ranges: vec![(1, Lba(1), 1)],
        dedup_skipped: false,
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    };

    // Unit B (shard 1): a unique non-zero block with no dedup_index /
    // candidate-cache entry anywhere — a fresh miss, routed through the
    // unsplit all-miss path straight to `miss_route.send(unit)`.
    let miss_payload = crate::mem::payload::Payload::from(vec![0x7Cu8; BLOCK_SIZE as usize]);
    let unit_b = CoalesceUnit {
        shard_idx: 1,
        vol_id: "shared-pool-route-test-b".into(),
        start_lba: Lba(2),
        lba_count: 1,
        raw_blocks: vec![crate::buffer::pipeline::RawBlockRef {
            payload: miss_payload,
            offset: 0,
            relocation_source: None,
        }],
        compression: CompressionAlgo::None,
        vol_created_at: 1,
        seq_lba_ranges: vec![(2, Lba(2), 1)],
        dedup_skipped: false,
        block_hashes: None,
        dedup_stale_repairs: None,
        dedup_completion: None,
        coalesced_at: std::time::Instant::now(),
    };

    dedup_tx.send(unit_a).unwrap();
    dedup_tx.send(unit_b).unwrap();
    drop(dedup_tx);

    let candidate = crate::dedup::CandidateCache::new(1, 16);
    BufferFlusher::dedup_loop(
        // Worker's own captured index — in shared-pool mode this is the
        // pool worker_idx, deliberately NEITHER unit's true shard (0/1),
        // to prove routing follows `unit.shard_idx`, not this parameter.
        7,
        &dedup_rx,
        &miss_route,
        &meta,
        &pool,
        &lifecycle,
        &allocator,
        &done_route,
        &AtomicBool::new(true),
        100,
        0,
        &metrics,
        &cleanup_tx,
        &candidate,
        None,
        &[],
        1,
        1,
        None,
    );
    drop(miss_route);
    drop(done_route);

    // Unit A: hit, so it must complete on shard 0's done channel — not
    // shard 1's, and not as a miss on either compress lane.
    let done_a = done_rx_0
        .try_recv()
        .expect("shard 0's completion must land on shard 0's done channel");
    assert_eq!(done_a, vec![1u64]);
    assert!(
        done_rx_1.is_empty(),
        "shard 0's completion must not leak onto shard 1's done channel"
    );
    assert!(
        miss_rx_0.is_empty(),
        "shard 0's hit must not also appear as a miss anywhere"
    );

    // Unit B: miss, so it must be routed to shard 1's compress input —
    // not shard 0's.
    let miss_b = miss_rx_1
        .try_recv()
        .expect("shard 1's miss must land on shard 1's compress input");
    assert_eq!(miss_b.start_lba, Lba(2));
    assert_eq!(miss_b.shard_idx, 1);
    assert!(
        miss_rx_0.is_empty(),
        "shard 1's miss must not leak onto shard 0's compress input"
    );
    assert!(done_rx_0.try_recv().is_err());
}

// ---------- Stage-B: reclaim consumes the heat map ----------

/// A retired rc==0 extent whose region the heat map marks hot+fresh is
/// DEFERRED — the confirm scan is skipped entirely this cycle and the extent
/// stays retired. A later force-confirm cycle reclaims it regardless of heat.
#[test]
fn heat_hot_region_defers_reclaim_then_force_confirm_frees() {
    use std::sync::atomic::Ordering::Relaxed;
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    // An unreferenced rc==0 retired PBA that reclaim would normally free.
    let free_pba = allocator.allocate_one_for_lane(0).unwrap();
    meta.set_refcount(free_pba, 0).unwrap();
    allocator.retire_one(free_pba).unwrap();

    // Mark its region hot+fresh (epoch 1, count 1, age 0).
    let heat = crate::gc::HeatMap::new(allocator.total_block_count(), 64);
    heat.bump(free_pba);

    let scans_before = metrics.gc_reclaim_blockmap_scans.load(Relaxed);
    let ctx = crate::gc::runner::HeatReclaimCtx {
        heat: &heat,
        fresh_max_age: 1,
        force_confirm_interval: 1000, // not a forced cycle
        cycle: 1,
        yield_suppress_milli: 250,
        recalibrate_interval: 0,
        min_free_pct: 0,
    };
    let reclaimed = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        Some(ctx),
        None,
    );
    assert_eq!(reclaimed, 0, "hot+fresh region defers reclaim");
    assert!(
        allocator.is_retired(free_pba),
        "deferred extent stays retired"
    );
    assert!(!allocator.is_free(free_pba), "deferred extent not freed");
    assert_eq!(metrics.gc_heat_deferred_extents.load(Relaxed), 1);
    assert_eq!(metrics.gc_heat_scans_skipped.load(Relaxed), 1);
    assert_eq!(
        metrics.gc_reclaim_blockmap_scans.load(Relaxed),
        scans_before,
        "no confirm scan ran while everything was deferred"
    );

    // A force-confirm cycle (cycle % interval == 0) confirms regardless of heat.
    let ctx2 = crate::gc::runner::HeatReclaimCtx {
        heat: &heat,
        fresh_max_age: 1,
        force_confirm_interval: 4,
        cycle: 4,
        yield_suppress_milli: 250,
        recalibrate_interval: 0,
        min_free_pct: 0,
    };
    let reclaimed2 = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        Some(ctx2),
        None,
    );
    assert_eq!(
        reclaimed2, 1,
        "force-confirm cycle reclaims the deferred extent"
    );
    assert!(
        allocator.is_free(free_pba),
        "force-confirmed extent returned to allocator"
    );
    assert_eq!(metrics.gc_heat_force_confirm_passes.load(Relaxed), 1);
}

/// A retired rc==0 extent in a COLD (never-counted) region is not deferred:
/// reclaim confirms-by-scan and frees it, exactly as with heat off.
#[test]
fn heat_cold_region_confirms_and_frees() {
    use std::sync::atomic::Ordering::Relaxed;
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let free_pba = allocator.allocate_one_for_lane(0).unwrap();
    meta.set_refcount(free_pba, 0).unwrap();
    allocator.retire_one(free_pba).unwrap();

    // Heat map present but the covering bucket was never scanned (cold).
    let heat = crate::gc::HeatMap::new(allocator.total_block_count(), 64);
    let ctx = crate::gc::runner::HeatReclaimCtx {
        heat: &heat,
        fresh_max_age: 1,
        force_confirm_interval: 1000,
        cycle: 1,
        yield_suppress_milli: 250,
        recalibrate_interval: 0,
        min_free_pct: 0,
    };
    let reclaimed = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        Some(ctx),
        None,
    );
    assert_eq!(reclaimed, 1, "cold region is confirmed and freed");
    assert!(allocator.is_free(free_pba));
    assert_eq!(metrics.gc_heat_deferred_extents.load(Relaxed), 0);
    assert_eq!(metrics.gc_heat_confirmed_extents.load(Relaxed), 1);
    assert!(
        metrics.gc_reclaim_blockmap_scans.load(Relaxed) >= 1,
        "confirm scan ran for the cold extent"
    );
}

/// Yield gate: when a recent confirm scan was PRODUCTIVE (high measured yield),
/// deferral is suppressed — a hot+fresh retired extent is confirmed and freed
/// instead of deferred. This is the self-correction that avoids the discard-churn
/// over-deferral (the confirm scan was not wasted, so skipping it loses reclaim).
#[test]
fn heat_high_yield_suppresses_defer() {
    use std::sync::atomic::Ordering::Relaxed;
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let free_pba = allocator.allocate_one_for_lane(0).unwrap();
    meta.set_refcount(free_pba, 0).unwrap();
    allocator.retire_one(free_pba).unwrap();

    let heat = crate::gc::HeatMap::new(allocator.total_block_count(), 64);
    heat.bump(free_pba); // region hot+fresh — would normally defer
    heat.record_confirm_yield(8, 8); // a prior scan reclaimed everything it scanned
    assert!(heat.confirm_yield_milli().unwrap() >= 250);

    let ctx = crate::gc::runner::HeatReclaimCtx {
        heat: &heat,
        fresh_max_age: 1,
        force_confirm_interval: 1000, // not a forced cycle
        cycle: 1,
        yield_suppress_milli: 250,
        recalibrate_interval: 0, // isolate the yield path
        min_free_pct: 0,
    };
    let reclaimed = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        Some(ctx),
        None,
    );
    assert_eq!(
        reclaimed, 1,
        "high yield suppresses defer → hot extent confirmed + freed"
    );
    assert!(allocator.is_free(free_pba));
    assert_eq!(
        metrics.gc_heat_deferred_extents.load(Relaxed),
        0,
        "not deferred"
    );
    assert_eq!(
        metrics.gc_heat_defer_suppressed.load(Relaxed),
        1,
        "suppression recorded"
    );
}

/// Free-space pressure gate: under low free%, deferral is suppressed regardless
/// of heat or yield — reclaim is not delayed when space is tight.
#[test]
fn heat_pressure_suppresses_defer() {
    use std::sync::atomic::Ordering::Relaxed;
    let (meta, _pool, _lifecycle, allocator, _io_engine, metrics, _meta_dir, _buf_tmp, _data_tmp) =
        setup_flush_test_env();

    let free_pba = allocator.allocate_one_for_lane(0).unwrap();
    meta.set_refcount(free_pba, 0).unwrap();
    allocator.retire_one(free_pba).unwrap();

    let heat = crate::gc::HeatMap::new(allocator.total_block_count(), 64);
    heat.bump(free_pba); // hot+fresh

    // min_free_pct = 100 ⇒ free% (always ≤ 100) satisfies pressure ⇒ confirm-all.
    let ctx = crate::gc::runner::HeatReclaimCtx {
        heat: &heat,
        fresh_max_age: 1,
        force_confirm_interval: 1000,
        cycle: 1,
        yield_suppress_milli: 1001, // never suppress by yield
        recalibrate_interval: 0,
        min_free_pct: 100,
    };
    let reclaimed = crate::gc::runner::GcRunner::reclaim_retired_extents(
        &metrics,
        &meta,
        &allocator,
        &test_lifecycle(&allocator, &metrics),
        64,
        &AtomicBool::new(true),
        Some(ctx),
        None,
    );
    assert_eq!(reclaimed, 1, "pressure suppresses defer → freed");
    assert!(allocator.is_free(free_pba));
    assert_eq!(metrics.gc_heat_defer_suppressed.load(Relaxed), 1);
}

/// Setup for the hit-completer tests: a persistent dedup entry every unit's
/// first LBA hits, and `units` two-LBA units (LBA 0 = duplicate, LBA 1 =
/// unique) queued for one `dedup_loop` call.
fn async_hit_units(
    meta: &MetaStore,
    pool: &WriteBufferPool,
    base_lba: u64,
    first_seq: u64,
    units: u64,
) -> (Receiver<CoalesceUnit>, Vec<u8>) {
    let source = vec![0x5Du8; BLOCK_SIZE as usize];
    let hash: ContentHash = crate::meta::schema::compute_content_hash(&source);
    meta.set_refcount(Pba(91), 1).unwrap();
    meta.put_dedup_entries(&[(
        hash,
        DedupEntry {
            pba: Pba(91),
            slot_offset: 0,
            compression: 0,
            unit_compressed_size: BLOCK_SIZE,
            unit_original_size: BLOCK_SIZE,
            unit_lba_count: 1,
            offset_in_unit: 0,
            crc32: crc32fast::hash(&source),
        },
    )])
    .unwrap();
    let (tx, rx) = bounded::<CoalesceUnit>(units as usize + 1);
    for u in 0..units {
        let lba = Lba(base_lba + 2 * u);
        let seq = first_seq + u;
        pool.note_latest_lba_seq_for_test("flush-race", lba, seq, 1);
        pool.note_latest_lba_seq_for_test("flush-race", Lba(lba.0 + 1), seq, 1);
        let mut unique = vec![0u8; BLOCK_SIZE as usize];
        unique[..8].copy_from_slice(&(lba.0 + 0xABCD).to_le_bytes());
        unique[8] = 1;
        let mut payload = source.clone();
        payload.extend_from_slice(&unique);
        let payload = crate::mem::payload::Payload::from(payload);
        tx.send(CoalesceUnit {
            shard_idx: 0,
            vol_id: "flush-race".into(),
            start_lba: lba,
            lba_count: 2,
            raw_blocks: (0..2)
                .map(|i| crate::buffer::pipeline::RawBlockRef {
                    payload: payload.clone(),
                    offset: i * BLOCK_SIZE as usize,
                    relocation_source: None,
                })
                .collect(),
            compression: CompressionAlgo::None,
            vol_created_at: 1,
            seq_lba_ranges: vec![(seq, lba, 2)],
            dedup_skipped: false,
            block_hashes: None,
            dedup_stale_repairs: None,
            dedup_completion: None,
            coalesced_at: std::time::Instant::now(),
        })
        .unwrap();
    }
    drop(tx);
    (rx, source)
}

/// Answer every dedup-hit job on `jobs` with `answer(hit_count)`; returns the
/// hit count of each job in arrival order.
fn fake_hit_commit_worker(
    jobs: Receiver<writer::CommitJob>,
    answer: fn(usize) -> writer::DedupHitCommitResponse,
) -> std::thread::JoinHandle<Vec<usize>> {
    std::thread::spawn(move || {
        let mut sizes = Vec::new();
        while let Ok(job) = jobs.recv() {
            let writer::CommitJob::DedupHit(job) = job else {
                panic!("only dedup hit jobs expected");
            };
            sizes.push(job.hits.len());
            let _ = job.response_tx.send(answer(job.hits.len()));
        }
        sizes
    })
}

#[allow(clippy::too_many_arguments)]
fn run_dedup_worker_with_completer(
    batches: Vec<Receiver<CoalesceUnit>>,
    meta: &Arc<MetaStore>,
    pool: &Arc<WriteBufferPool>,
    lifecycle: &VolumeLifecycleManager,
    allocator: &SpaceAllocator,
    metrics: &Arc<EngineMetrics>,
    answer: fn(usize) -> writer::DedupHitCommitResponse,
) -> (Vec<CoalesceUnit>, Vec<u64>, Vec<usize>) {
    let (miss_tx, miss_rx) = bounded::<CoalesceUnit>(256);
    let (done_tx, done_rx) = unbounded::<Vec<u64>>();
    let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
    let (job_tx, job_rx) = unbounded::<writer::CommitJob>();
    let responder = fake_hit_commit_worker(job_rx, answer);
    let candidate = crate::dedup::CandidateCache::new(8, 64);
    let miss_route = MissRoute::Fixed(miss_tx.clone());
    let done_route = DoneRoute::Fixed(done_tx.clone());
    let (hit_tx, hit_rx) = bounded::<crate::buffer::flush::stages::hit_completer::HitHandoff>(16);
    let completer = {
        let miss_route = MissRoute::Fixed(miss_tx.clone());
        let done_route = DoneRoute::Fixed(done_tx.clone());
        let (pool, meta, metrics, candidate) =
            (pool.clone(), meta.clone(), metrics.clone(), candidate.clone());
        let cleanup_tx = cleanup_tx.clone();
        let job_tx = job_tx.clone();
        std::thread::spawn(move || {
            BufferFlusher::hit_completer_loop(
                &hit_rx, &miss_route, &done_route, &pool, &meta, &metrics, &cleanup_tx,
                &candidate, &[job_tx], 1,
            );
        })
    };
    for dedup_rx in batches {
        BufferFlusher::dedup_loop(
            0,
            &dedup_rx,
            &miss_route,
            meta,
            pool,
            lifecycle,
            allocator,
            &done_route,
            &AtomicBool::new(true),
            100,
            0,
            metrics,
            &cleanup_tx,
            &candidate,
            None,
            &[job_tx.clone()],
            1,
            8,
            Some(&hit_tx),
        );
    }
    drop(hit_tx);
    completer.join().unwrap();
    drop(job_tx);
    let job_sizes = responder.join().unwrap();
    drop(miss_route);
    drop(miss_tx);
    let misses: Vec<CoalesceUnit> = miss_rx.try_iter().collect();
    // Stand in for the writer: release every miss sub-unit's count.
    let mut done: Vec<u64> = done_rx.try_iter().flatten().collect();
    for unit in &misses {
        if let Some(seqs) = unit.dedup_completion.as_ref().and_then(|c| c.decrement()) {
            done.extend(seqs);
        }
    }
    done.extend(done_rx.try_iter().flatten());
    done.sort_unstable();
    (misses, done, job_sizes)
}

fn accept_all(n: usize) -> writer::DedupHitCommitResponse {
    writer::DedupHitCommitResponse::Committed {
        results: vec![DedupHitResult::Accepted(None); n],
        newly_zeroed: HashMap::new(),
    }
}

fn reject_all(n: usize) -> writer::DedupHitCommitResponse {
    writer::DedupHitCommitResponse::Committed {
        results: vec![DedupHitResult::Rejected; n],
        newly_zeroed: HashMap::new(),
    }
}

fn fail_all(_n: usize) -> writer::DedupHitCommitResponse {
    writer::DedupHitCommitResponse::Failed("injected".into())
}

#[test]
#[serial_test::serial(dedup_async_hit)]
fn async_hits_forward_misses_and_complete_each_unit_once() {
    let (meta, pool, lifecycle, allocator, _io, metrics, _d, _b, _t) = setup_flush_test_env();
    pool.durable_seq_handle().store(u64::MAX, Ordering::Release);
    let (rx, _) = async_hit_units(&meta, &pool, 40_000, 100, 4);
    crate::buffer::flush::set_dedup_async_hit_enabled(true);
    crate::buffer::flush::set_dedup_hit_batch(0, 0);
    let (late_before, txs_before) = {
        let (_, late, txs, _) = crate::buffer::flush::dedup_async_hit_stats();
        (late, txs)
    };
    let (misses, done, job_sizes) = run_dedup_worker_with_completer(
        vec![rx], &meta, &pool, &lifecycle, &allocator, &metrics, accept_all,
    );
    crate::buffer::flush::set_dedup_async_hit_enabled(
        crate::buffer::flush::stages::hit_completer::ASYNC_HIT_DEFAULT,
    );
    let (_, late_after, txs_after, _) = crate::buffer::flush::dedup_async_hit_stats();

    // One miss sub-unit per unit (LBA 1), each carrying the unit's completion.
    assert_eq!(misses.len(), 4);
    for unit in &misses {
        assert_eq!(unit.lba_count, 1);
        assert_eq!((unit.start_lba.0 - 40_000) % 2, 1, "only the unique LBA is a miss");
        assert!(unit.dedup_completion.is_some());
    }
    // Every unit's seq completes exactly once: placeholder + its miss.
    assert_eq!(done, vec![100, 101, 102, 103]);
    assert_eq!(job_sizes, vec![4], "one hand-off, one hit transaction");
    assert_eq!(late_after, late_before, "accepted hits leave no late misses");
    assert_eq!(txs_after - txs_before, 1);
}

#[test]
#[serial_test::serial(dedup_async_hit)]
fn async_hits_refused_by_the_commit_become_late_misses() {
    for answer in [reject_all as fn(usize) -> writer::DedupHitCommitResponse, fail_all] {
        let (meta, pool, lifecycle, allocator, _io, metrics, _d, _b, _t) = setup_flush_test_env();
        pool.durable_seq_handle().store(u64::MAX, Ordering::Release);
        let (rx, _) = async_hit_units(&meta, &pool, 41_000, 200, 3);
        crate::buffer::flush::set_dedup_async_hit_enabled(true);
        crate::buffer::flush::set_dedup_hit_batch(0, 0);
        let (_, late_before, _, _) = crate::buffer::flush::dedup_async_hit_stats();
        let (misses, done, _) = run_dedup_worker_with_completer(
            vec![rx], &meta, &pool, &lifecycle, &allocator, &metrics, answer,
        );
        crate::buffer::flush::set_dedup_async_hit_enabled(
            crate::buffer::flush::stages::hit_completer::ASYNC_HIT_DEFAULT,
        );
        let (_, late_after, _, _) = crate::buffer::flush::dedup_async_hit_stats();

        // Each unit: its unique LBA up front, its refused hit later.
        assert_eq!(misses.len(), 6);
        let mut lbas: Vec<u64> = misses.iter().map(|u| u.start_lba.0).collect();
        lbas.sort_unstable();
        assert_eq!(lbas, vec![41_000, 41_001, 41_002, 41_003, 41_004, 41_005]);
        assert_eq!(late_after - late_before, 3, "one late-miss sub-unit per unit");
        // Late misses share the unit's completion, so the seq still fires once.
        assert_eq!(done, vec![200, 201, 202]);
    }
}

#[test]
#[serial_test::serial(dedup_async_hit)]
fn hit_batching_merges_hand_offs_into_one_transaction() {
    let (meta, pool, lifecycle, allocator, _io, metrics, _d, _b, _t) = setup_flush_test_env();
    pool.durable_seq_handle().store(u64::MAX, Ordering::Release);
    crate::buffer::flush::set_dedup_async_hit_enabled(true);

    // Capped at 2 hits: whether the two hand-offs reach the completer
    // together or apart (timing), no transaction may carry more than 2.
    crate::buffer::flush::set_dedup_hit_batch(2, 0);
    let (rx_a, _) = async_hit_units(&meta, &pool, 42_000, 300, 2);
    let (rx_b, _) = async_hit_units(&meta, &pool, 42_100, 310, 2);
    let (_, done, job_sizes) = run_dedup_worker_with_completer(
        vec![rx_a, rx_b], &meta, &pool, &lifecycle, &allocator, &metrics, accept_all,
    );
    assert_eq!(job_sizes, vec![2, 2]);
    assert_eq!(done, vec![300, 301, 310, 311]);

    // Batched: both hand-offs land inside one wait window.
    crate::buffer::flush::set_dedup_hit_batch(512, 2_000_000);
    let (rx_a, _) = async_hit_units(&meta, &pool, 43_000, 400, 2);
    let (rx_b, _) = async_hit_units(&meta, &pool, 43_100, 410, 2);
    let (_, done, job_sizes) = run_dedup_worker_with_completer(
        vec![rx_a, rx_b], &meta, &pool, &lifecycle, &allocator, &metrics, accept_all,
    );
    crate::buffer::flush::set_dedup_hit_batch(0, 0);
    crate::buffer::flush::set_dedup_async_hit_enabled(
        crate::buffer::flush::stages::hit_completer::ASYNC_HIT_DEFAULT,
    );
    assert_eq!(job_sizes, vec![4], "the completer merged both hand-offs");
    assert_eq!(done, vec![400, 401, 410, 411]);
}

/// A batch parked on its hit commit must be finished once the commit has
/// answered, however busy the worker is. It carries misses too, and until they
/// are applied the buffer entries behind them pin the applied frontier — on the
/// box one parked batch with a single hit held the whole LV2 ring for seconds.
///
/// The worker never idles here (every unit is queued up front) and only one
/// batch ever parks, so neither the pipeline depth nor the idle timeout can
/// finish it: before the fix it came out last, after the channel disconnected.
#[test]
fn dedup_worker_finishes_an_answered_batch_while_more_work_is_queued() {
    // `true`: the commit accepts the hit. `false`: the commit worker drops the
    // job without an answer, which must release the batch just the same.
    for commit_answers in [true, false] {
        let (meta, pool, lifecycle, allocator, _io, metrics, _d, _b, _t) = setup_flush_test_env();
        pool.durable_seq_handle().store(u64::MAX, Ordering::Release);
        let (hit_rx, _) = async_hit_units(&meta, &pool, 50_000, 100, 1);
        // More than one worker batch of unique blocks behind the hit.
        const FRESH: u64 = 400;
        let (tx, rx) = bounded::<CoalesceUnit>(FRESH as usize + 1);
        tx.send(hit_rx.recv().unwrap()).unwrap();
        for i in 0..FRESH {
            let lba = Lba(60_000 + i);
            let mut block = vec![1u8; BLOCK_SIZE as usize];
            block[..8].copy_from_slice(&(lba.0 + 0xF00D).to_le_bytes());
            tx.send(CoalesceUnit {
                shard_idx: 0,
                vol_id: "flush-race".into(),
                start_lba: lba,
                lba_count: 1,
                raw_blocks: vec![crate::buffer::pipeline::RawBlockRef {
                    payload: crate::mem::payload::Payload::from(block),
                    offset: 0,
                    relocation_source: None,
                }],
                compression: CompressionAlgo::None,
                vol_created_at: 1,
                seq_lba_ranges: vec![(200 + i, lba, 1)],
                dedup_skipped: false,
                block_hashes: None,
                dedup_stale_repairs: None,
                dedup_completion: None,
                coalesced_at: std::time::Instant::now(),
            })
            .unwrap();
        }
        drop(tx);

        // One slot: the worker cannot run ahead of this test's drain below.
        let (miss_tx, miss_rx) = bounded::<CoalesceUnit>(1);
        let (done_tx, _done_rx) = unbounded::<Vec<u64>>();
        let (cleanup_tx, _cleanup_rx) = unbounded::<CleanupBatch>();
        let (job_tx, job_rx) = unbounded::<writer::CommitJob>();
        let (answered_tx, answered_rx) = bounded::<()>(1);
        let order: Vec<u64> = std::thread::scope(|scope| {
            scope.spawn(move || {
                let Ok(writer::CommitJob::DedupHit(job)) = job_rx.recv() else {
                    panic!("exactly one dedup hit job expected");
                };
                if commit_answers {
                    job.response_tx.send(accept_all(job.hits.len())).unwrap();
                }
                drop(job);
                answered_tx.send(()).unwrap();
            });
            scope.spawn(|| {
                let miss_tx = miss_tx;
                BufferFlusher::dedup_loop(
                    0,
                    &rx,
                    &MissRoute::Fixed(miss_tx),
                    &meta,
                    &pool,
                    &lifecycle,
                    &allocator,
                    &DoneRoute::Fixed(done_tx),
                    &AtomicBool::new(true),
                    100,
                    0,
                    &metrics,
                    &cleanup_tx,
                    &crate::dedup::CandidateCache::new(8, 64),
                    None,
                    &[job_tx],
                    1,
                    4,
                    None,
                );
            });
            // Nothing is drained until the answer is in.
            answered_rx.recv().unwrap();
            miss_rx.iter().map(|unit| unit.start_lba.0).collect()
        });

        // An accepted hit leaves its unit's unique LBA as the only miss. An
        // unanswered one is demoted, so the unit goes on whole.
        let parked = if commit_answers { 50_001 } else { 50_000 };
        let at = |lba: u64| order.iter().position(|got| *got == lba);
        let parked_at = at(parked).expect("the parked batch never left the dedup worker");
        let last_fresh = at(60_000 + FRESH - 1).expect("a fresh unit went missing");
        assert!(
            parked_at < last_fresh,
            "the parked batch waited for the worker to run dry (answers={commit_answers})"
        );
        assert_eq!(order.len() as u64, FRESH + 1);
    }
}
